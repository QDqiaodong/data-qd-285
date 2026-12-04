"""Cache SQLite range query results and invalidate by old and new membership.

Also provides fixed-view range exports (:meth:`RangeStore.export_ranges`),
offline edge mirrors (:class:`RangeMirror`) that stay readable while a new
manifest is being filled and switched in atomically, durable resumable
range-scan paging (:meth:`RangeStore.start_scan` and friends) whose fixed
views survive source writes inside a bounded retained-body quota, and a
single-host write-ownership handoff (:class:`RangeHandoff`) that moves a live
:class:`RangeStore` from one SQLite file to another without losing confirmed
writes, plus checked-range previews whose revision batches commit atomically
(:meth:`RangeStore.preview_patch` and :meth:`RangeStore.apply_patch`).
"""
import atexit
import hashlib
import json
import os
import re
import secrets
import shutil
import sqlite3
import tempfile
import threading
from contextlib import closing, contextmanager
from dataclasses import dataclass

INT64_MIN = -(2 ** 63)
INT64_MAX = 2 ** 63 - 1

MAX_WINDOWS = 16
MAX_EXPORT_ROWS = 4096
MAX_KEY_BYTES = 256
MAX_BODY_BYTES = 640 * 1024
MAX_EXPORT_TOTAL = 16 * 1024 * 1024

MIN_QUOTA = 1024 * 1024
MAX_QUOTA = 32 * 1024 * 1024

MAX_HISTORY_BYTES = 16 * 1024 * 1024
MAX_SCANS = 2
MAX_SCAN_ID_BYTES = 64
MAX_PAGE_SIZE = 128

PRIME_SLOTS = 8
MAX_PRIME_WIDTH = 4096
MAX_PRIME_ROWS = 512
MAX_PRIME_TOTAL = 2 * 1024 * 1024
MAX_PREFIX_LIMIT = 128
MAX_ORIGIN_BUDGET = 256

# Checked-patch preview and application limits.
MAX_PATCH_ROWS = 1024
MAX_PATCH_TOTAL = 8 * 1024 * 1024
MAX_PATCH_EDITS = 16
MAX_PATCH_EDIT_TOTAL = 4 * 1024 * 1024
MAX_PATCH_TICKETS = 2
# A prefix read that keeps losing its committed view to concurrent writes
# reselects a fresh view at most this many times before giving up.
MAX_PREFIX_RESELECTS = 8

# Handoff limits.
MAX_HANDOFF_ID_BYTES = 64
MAX_SEAL_BODY_BYTES = 1024 * 1024
_HEX_DIGITS = frozenset('0123456789abcdef')

# Sharded range store limits.
MIN_SHARDS = 2
MAX_SHARDS = 3
MAX_SHARD_NAME_LEN = 16
MAX_SHARD_EDITS = 16
MAX_SHARD_PUT_TOTAL = 4 * 1024 * 1024
MAX_SHARD_ROWS = 4096
MAX_SHARD_BODY_TOTAL = 16 * 1024 * 1024
MAX_SHARD_BATCHES = 64
MAX_SHARD_CLIENTS = 4
# A global read whose chosen view keeps losing to concurrent commits reselects
# a fresh committed view at most this many times before raising ShardReadBusy.
MAX_SHARD_RESELECTS = 8
_SHARD_NAME_RE = re.compile(r'^[a-z]{1,%d}$' % MAX_SHARD_NAME_LEN)


class ShardUnavailable(Exception):
    """Raised when an operation needs a shard whose SQLite file is missing.

    The missing shard is never treated as empty and no empty replacement file
    is created. ``shard`` names the missing shard.
    """

    def __init__(self, shard):
        super().__init__('shard %r is unavailable (missing database file)' % shard)
        self.shard = shard


class ShardReadBusy(Exception):
    """Raised when persistent concurrent commits prevent one consistent view.

    A single concurrent commit never causes this: the global read reselects a
    complete committed view. Only sustained contention exhausts the bounded
    number of reselects, and no partial or mixed result is ever returned.
    """


class HandoffOwnershipError(Exception):
    """Raised when a write or standby read violates the handoff ownership.

    ``state`` is the persisted role state that refused the call:
    ``'standby'`` for a target that has not been activated (also used for its
    blocked read entries) and ``'sealed'`` for a source whose write ownership
    has been permanently transferred away.
    """

    def __init__(self, state):
        super().__init__('handoff ownership state %r does not allow this operation' % state)
        self.state = state


class HandoffNotReady(Exception):
    """Raised when a target file has no durable handoff qualification yet."""


@dataclass(frozen=True)
class Page:
    rows: tuple
    hit: bool


@dataclass(frozen=True)
class PrefixResult:
    """The first ``limit`` rows of a prefix read plus budget accounting."""
    rows: tuple
    has_more: bool
    origin_rows: int


@dataclass(frozen=True)
class PatchPreview:
    """One checked view of a half-open rank interval.

    ``token`` identifies the ticket that keeps this view usable for one
    :meth:`RangeStore.apply_patch`; ``rows`` are the complete ``(key, rank,
    value)`` tuples of one committed view ordered by ``(rank, key)``.
    """
    token: str
    rows: tuple


class PatchBusy(Exception):
    """Raised when a patch ticket cannot be issued for the checked range."""


class PatchConflict(Exception):
    """Raised when concurrent writes invalidated the ticket's checked range."""


class PatchReserved(Exception):
    """Raised when a competing write is refused to keep a ticket valid."""


@dataclass(frozen=True)
class SealReceipt:
    """Proof that one seal attempt transferred write ownership durably."""
    handoff_id: str
    transferred_body_bytes: int


class PrefixBudgetExceeded(Exception):
    """Raised when the source-row budget cannot settle a prefix result.

    No partial prefix is returned. ``origin_rows`` reports the number of
    primary rows already billed for this call.
    """

    def __init__(self, origin_rows):
        super().__init__('prefix read needs more than the allowed %d source rows'
                         % origin_rows)
        self.origin_rows = origin_rows


class PrefixBusy(Exception):
    """Raised when concurrent commits keep invalidating the prefix view."""


class _ReselectPrefix(Exception):
    """Internal signal: a concurrent commit invalidated the prefix view."""

    def __init__(self, spent):
        super().__init__('prefix view changed; reselecting a committed view')
        self.spent = spent


@dataclass(frozen=True)
class RangeManifest:
    """Public description of one fixed-view export."""
    id: str
    windows: tuple
    rows: tuple


class MirrorCapacityError(Exception):
    """Raised when retained and required bodies cannot share the body quota."""


class OutsideCoverage(Exception):
    """Raised when a mirror query is not fully inside the active coverage."""


class ScanHistoryFull(Exception):
    """Raised when a source write would overflow the retained scan-body quota.

    No primary record, cache entry or scan state is changed when this is
    raised: the whole write transaction is rolled back.
    """

    def __init__(self, required_bytes, max_history_bytes):
        super().__init__('need %d retained body bytes but history quota is %d'
                         % (required_bytes, max_history_bytes))
        self.required_bytes = required_bytes
        self.max_history_bytes = max_history_bytes


def _is_int(value):
    return type(value) is int


def _validate_handoff_id(handoff_id):
    if not isinstance(handoff_id, str) or \
            not (1 <= len(handoff_id.encode('utf-8')) <= MAX_HANDOFF_ID_BYTES):
        raise ValueError(
            'handoff_id must be text of 1 to %d UTF-8 bytes' % MAX_HANDOFF_ID_BYTES)
    return handoff_id


def _normalize_windows(windows):
    if not isinstance(windows, (tuple, list)) or not (1 <= len(windows) <= MAX_WINDOWS):
        raise ValueError('expected between 1 and 16 half-open windows')
    parsed = []
    for window in windows:
        if not isinstance(window, (tuple, list)) or len(window) != 2:
            raise ValueError('each window must be a (start, stop) pair')
        lo, hi = window
        if not (_is_int(lo) and _is_int(hi)):
            raise ValueError('window endpoints must be integers (booleans are not allowed)')
        if not (INT64_MIN <= lo < hi <= INT64_MAX):
            raise ValueError('window endpoints must be signed 64-bit integers with start < stop')
        parsed.append((lo, hi))
    parsed.sort()
    merged = []
    for lo, hi in parsed:
        if merged and lo < merged[-1][1]:
            # Overlapping windows become one. Adjacent windows (lo == previous
            # hi) stay separate so real coverage gaps are not invented.
            if hi > merged[-1][1]:
                merged[-1] = (merged[-1][0], hi)
        else:
            merged.append((lo, hi))
    return tuple(merged)


def _manifest_id(windows, rows):
    payload = json.dumps([windows, rows], ensure_ascii=False,
                         separators=(',', ':')).encode('utf-8')
    return hashlib.sha256(payload).hexdigest()


def validate_manifest(manifest):
    """Validate a manifest received through a trusted channel.

    Returns ``(windows, rows, digest_sizes)``.  Raises ``ValueError`` on any
    structural or identity problem.
    """
    if not isinstance(manifest, RangeManifest):
        raise ValueError('manifest must be a RangeManifest')
    windows = manifest.windows
    if not isinstance(windows, tuple) or not (1 <= len(windows) <= MAX_WINDOWS):
        raise ValueError('manifest must carry 1 to 16 windows')
    normalized = []
    for window in windows:
        if not isinstance(window, tuple) or len(window) != 2:
            raise ValueError('each window must be a (start, stop) tuple')
        lo, hi = window
        if not (_is_int(lo) and _is_int(hi)):
            raise ValueError('window endpoints must be integers (booleans are not allowed)')
        if not (INT64_MIN <= lo < hi <= INT64_MAX):
            raise ValueError('window endpoints must be signed 64-bit integers with start < stop')
        if normalized and lo < normalized[-1][1]:
            raise ValueError('windows must be normalized: sorted and non-overlapping')
        normalized.append((lo, hi))
    windows = tuple(normalized)

    rows = manifest.rows
    if not isinstance(rows, tuple) or len(rows) > MAX_EXPORT_ROWS:
        raise ValueError('manifest must carry at most %d rows' % MAX_EXPORT_ROWS)
    digest_sizes = {}
    cumulative = 0
    previous = None
    for row in rows:
        if not isinstance(row, tuple) or len(row) != 4:
            raise ValueError('each row must be a (key, rank, digest, size) tuple')
        key, rank, digest, size = row
        if not isinstance(key, str) or not key or len(key.encode('utf-8')) > MAX_KEY_BYTES:
            raise ValueError('key must be text of at most %d UTF-8 bytes' % MAX_KEY_BYTES)
        if not _is_int(rank) or not (INT64_MIN <= rank <= INT64_MAX):
            raise ValueError('rank must be a signed 64-bit integer')
        if not isinstance(digest, str) or len(digest) != 64 or \
                any(ch not in _HEX_DIGITS for ch in digest):
            raise ValueError('digest must be 64 lowercase hex characters')
        if not _is_int(size) or size < 0 or size > MAX_BODY_BYTES:
            raise ValueError('size must be between 0 and %d bytes' % MAX_BODY_BYTES)
        if previous is not None and (rank, key) <= previous:
            raise ValueError('rows must be sorted by (rank, key) and keys must be unique')
        previous = (rank, key)
        if not any(lo <= rank < hi for lo, hi in windows):
            raise ValueError('row rank falls outside the manifest windows')
        if digest in digest_sizes:
            if digest_sizes[digest] != size:
                raise ValueError('same digest lists conflicting body sizes')
        else:
            digest_sizes[digest] = size
        cumulative += size
        if cumulative > MAX_EXPORT_TOTAL:
            raise ValueError('cumulative body bytes exceed %d' % MAX_EXPORT_TOTAL)

    expected = _manifest_id(windows, rows)
    if not isinstance(manifest.id, str) or manifest.id != expected:
        raise ValueError('manifest id does not match its windows and rows')
    return windows, rows, digest_sizes


class RangeExport:
    """A readable fixed-view export held independently of the source store."""

    _max_open = 2
    _open_count = 0
    _count_lock = threading.Lock()

    def __init__(self, manifest, snapshot_dir):
        self.manifest = manifest
        self._snapshot_dir = snapshot_dir
        self._db = sqlite3.connect(os.path.join(snapshot_dir, 'snapshot.db'))
        self._digests = frozenset(row[2] for row in manifest.rows)
        self._closed = False

    def read_body(self, digest):
        if self._closed:
            raise ValueError('export has been closed')
        if digest not in self._digests:
            raise KeyError(digest)
        row = self._db.execute('SELECT body FROM bodies WHERE digest=?', (digest,)).fetchone()
        return row[0]

    def close(self):
        if self._closed:
            return
        self._closed = True
        try:
            self._db.close()
        finally:
            shutil.rmtree(self._snapshot_dir, ignore_errors=True)
            with RangeExport._count_lock:
                RangeExport._open_count -= 1

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass


class RangeStore:
    def __init__(self, path, *, max_history_bytes=None):
        # None doubles as "argument omitted" because booleans are rejected
        # explicitly below and None is not a legal quota value.
        self.path = os.fspath(path)
        if max_history_bytes is not None:
            if not _is_int(max_history_bytes) or \
                    not (0 <= max_history_bytes <= MAX_HISTORY_BYTES):
                raise ValueError('max_history_bytes must be an integer between 0 and %d bytes'
                                 % MAX_HISTORY_BYTES)
        # Test seam: when set, called with a stage name from inside a write
        # transaction, after the primary mutation but before its commit.
        self.fault = None
        with self._write() as db:
            self._create_schema(db)
            stored = db.execute(
                "SELECT value FROM scan_meta WHERE key='max_history_bytes'").fetchone()
            if stored is None:
                if max_history_bytes is not None:
                    db.execute("INSERT INTO scan_meta(key,value) VALUES('max_history_bytes',?)",
                               (max_history_bytes,))
                    db.execute("INSERT INTO scan_meta(key,value) VALUES('next_view_seq',0)")
                self._quota = max_history_bytes
            else:
                configured = stored[0]
                if max_history_bytes is not None and max_history_bytes != configured:
                    raise ValueError(
                        'max_history_bytes must match the %d bytes configured when paging '
                        'was enabled on this store' % configured)
                self._quota = configured
            self._handoff_role = None
            self._handoff_state = None
            self._handoff_id = None
            row = db.execute(
                'SELECT handoff_id,role,state FROM handoff_state').fetchone()
            if row is not None:
                self._handoff_id, self._handoff_role, self._handoff_state = row

    @contextmanager
    def _write(self):
        with closing(sqlite3.connect(self.path, timeout=10)) as db, db:
            db.execute('BEGIN IMMEDIATE')
            yield db

    @staticmethod
    def _handoff_row(db):
        return db.execute(
            'SELECT handoff_id,role,state FROM handoff_state').fetchone()

    def _enforce_write_ownership(self, db):
        """Refuse writes on a sealed source or a not-yet-active target.

        Re-read inside the write transaction so the decision shares the exact
        commit boundary as the mutation: a seal flipping this file to
        ``sealed`` cannot be followed by a committed write in another
        connection, and a standby target can never commit primary rows.
        """
        row = self._handoff_row(db)
        if row is None:
            return
        _handoff_id, role, state = row
        if role == 'source' and state == 'sealed':
            raise HandoffOwnershipError('sealed')
        if role == 'target' and state != 'active':
            raise HandoffOwnershipError('standby')

    def _enforce_standby_read(self):
        """Standby targets must not expose their unactivated primary data.

        The cached role decides the fast path; when this instance still looks
        like a standby the persisted state is re-read so an activation
        committed by another process is observed without reopening.
        """
        if self._handoff_role != 'target':
            return
        if self._handoff_state == 'active':
            return
        with closing(sqlite3.connect(self.path, timeout=10)) as db:
            row = db.execute(
                'SELECT state FROM handoff_state WHERE role=?', ('target',)).fetchone()
        if row is None or row[0] != 'active':
            raise HandoffOwnershipError('standby')
        self._handoff_state = 'active'

    def activate_handoff(self, handoff_id):
        """Activate a prepared target file without touching the source file.

        Only the target database and its ordinary SQLite side files are
        needed, so the source file may already be gone. A target with no
        sealed-and-ready qualification raises :class:`HandoffNotReady`; the
        wrong id or a file that is not a handoff target raises
        :class:`ValueError`. Re-activation just confirms the existing result
        and never resets writes made after activation.
        """
        _validate_handoff_id(handoff_id)
        with self._write() as db:
            row = self._handoff_row(db)
            if row is None or row[1] != 'target':
                raise ValueError('this store is not a handoff target')
            stored_id, _role, state = row
            if stored_id != handoff_id:
                raise ValueError('handoff_id does not match this target')
            if state == 'active':
                return handoff_id
            if state != 'sealed':
                raise HandoffNotReady('target has no sealed handoff to activate')
            db.execute("UPDATE handoff_state SET state='active' WHERE handoff_id=?",
                       (handoff_id,))
        self._handoff_state = 'active'
        return handoff_id

    @staticmethod
    def _create_schema(db):
        db.execute('CREATE TABLE IF NOT EXISTS records (key TEXT PRIMARY KEY, '
                   'rank INTEGER NOT NULL, value TEXT NOT NULL)')
        db.execute('CREATE INDEX IF NOT EXISTS ordered_records ON records (rank, key)')
        db.execute('CREATE TABLE IF NOT EXISTS cached (lo INTEGER NOT NULL, hi INTEGER NOT NULL, '
                   'result TEXT NOT NULL, PRIMARY KEY (lo, hi))')
        db.execute('CREATE TABLE IF NOT EXISTS scan_meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL)')
        db.execute('CREATE TABLE IF NOT EXISTS scans (scan_id TEXT PRIMARY KEY, '
                   'start INTEGER NOT NULL, stop INTEGER NOT NULL, page_size INTEGER NOT NULL, '
                   'view_seq INTEGER NOT NULL, pos_idx INTEGER NOT NULL, '
                   'pending_token TEXT, last_token TEXT)')
        db.execute('CREATE TABLE IF NOT EXISTS scan_views (view_seq INTEGER NOT NULL, '
                   'row_idx INTEGER NOT NULL, rank INTEGER NOT NULL, key TEXT NOT NULL, '
                   'digest TEXT NOT NULL, size INTEGER NOT NULL, PRIMARY KEY (view_seq, row_idx))')
        db.execute('CREATE TABLE IF NOT EXISTS scan_page_rows (view_seq INTEGER NOT NULL, '
                   'row_idx INTEGER NOT NULL, token TEXT NOT NULL, '
                   'PRIMARY KEY (view_seq, row_idx))')
        db.execute('CREATE TABLE IF NOT EXISTS scan_bodies (digest TEXT PRIMARY KEY, '
                   'body BLOB NOT NULL, size INTEGER NOT NULL)')
        db.execute('CREATE TABLE IF NOT EXISTS record_digests (key TEXT PRIMARY KEY, '
                   'digest TEXT NOT NULL, size INTEGER NOT NULL)')
        # Bounded prefix warm-up. Each slot is one committed view of one
        # window; prime_gaps records every rank of that window that held no
        # row, so the slot proves emptiness as well as rows.
        db.execute('CREATE TABLE IF NOT EXISTS prime_slots (slot INTEGER PRIMARY KEY, '
                   'lo INTEGER NOT NULL, hi INTEGER NOT NULL)')
        db.execute('CREATE TABLE IF NOT EXISTS prime_rows (slot INTEGER NOT NULL, '
                   'rank INTEGER NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL, '
                   'PRIMARY KEY (slot, rank, key)) WITHOUT ROWID')
        db.execute('CREATE INDEX IF NOT EXISTS prime_rows_rank ON prime_rows (rank)')
        db.execute('CREATE TABLE IF NOT EXISTS prime_gaps (slot INTEGER NOT NULL, '
                   'lo INTEGER NOT NULL, hi INTEGER NOT NULL, '
                   'PRIMARY KEY (slot, lo, hi)) WITHOUT ROWID')
        # Bumped inside every successful mutating transaction. Prefix reads
        # compare it before and after a source probe to prove that all cached
        # evidence, rows and has_more belong to one committed state.
        db.execute("INSERT OR IGNORE INTO scan_meta(key,value) "
                   "VALUES('prime_commit_seq',0)")
        # Handoff bookkeeping. A participating database carries exactly one
        # row describing its role ('source' or 'target') and the persisted
        # state of that role. The remaining tables are only populated on the
        # standby target and hold the prepared baseline plus the seal delta.
        db.execute('CREATE TABLE IF NOT EXISTS handoff_state (handoff_id TEXT PRIMARY KEY, '
                   'role TEXT NOT NULL, state TEXT NOT NULL, '
                   'peer_path TEXT NOT NULL, detail TEXT)')
        db.execute('CREATE TABLE IF NOT EXISTS handoff_baseline (key TEXT PRIMARY KEY, '
                   'rank INTEGER NOT NULL, value TEXT NOT NULL)')
        db.execute('CREATE TABLE IF NOT EXISTS handoff_bodies (digest TEXT PRIMARY KEY, '
                   'body BLOB NOT NULL, size INTEGER NOT NULL)')
        db.execute('CREATE TABLE IF NOT EXISTS handoff_pending (op TEXT NOT NULL, key TEXT NOT NULL, '
                   'rank INTEGER, value TEXT, digest TEXT, size INTEGER, '
                   'PRIMARY KEY (op, key)) WITHOUT ROWID')
        # Checked revisions. A ticket pins one half-open rank interval and one
        # committed view of it; a competing primary write that changes a row
        # whose old or new rank falls inside that interval marks it invalid in
        # the same transaction as the mutation, or is refused outright while
        # the ticket is still valid. Applied tickets stay as completed records
        # so an identical resend confirms the original commit.
        db.execute('CREATE TABLE IF NOT EXISTS patch_tickets (token TEXT PRIMARY KEY, '
                   'lo INTEGER NOT NULL, hi INTEGER NOT NULL, state TEXT NOT NULL, '
                   'evicted INTEGER)')
        db.execute('CREATE INDEX IF NOT EXISTS patch_tickets_lo ON patch_tickets (lo)')
        db.execute('CREATE TABLE IF NOT EXISTS patch_edit_ops (token TEXT NOT NULL, '
                   'op TEXT NOT NULL, key TEXT NOT NULL, rank INTEGER, value TEXT, '
                   'PRIMARY KEY (token, key)) WITHOUT ROWID')

    @staticmethod
    def _body_info(value):
        body = value.encode('utf-8')
        return hashlib.sha256(body).hexdigest(), len(body)

    def _require_paging(self):
        if self._quota is None:
            raise ValueError('paging scans are not enabled on this store; pass max_history_bytes '
                             'when opening it for the first time')

    @staticmethod
    def _validate_scan_id(scan_id):
        if not isinstance(scan_id, str) or \
                not (1 <= len(scan_id.encode('utf-8')) <= MAX_SCAN_ID_BYTES):
            raise ValueError('scan_id must be text of 1 to %d UTF-8 bytes' % MAX_SCAN_ID_BYTES)

    # ---------------------------------------------------------- patch tickets

    @staticmethod
    def _validate_patch_range(start, stop):
        if not (_is_int(start) and _is_int(stop)):
            raise ValueError('range endpoints must be integers (booleans are not allowed)')
        if not (INT64_MIN <= start < stop <= INT64_MAX):
            raise ValueError('range requires increasing signed 64-bit integer endpoints')

    @staticmethod
    def _validate_key_value(key, value, value_limit):
        if not isinstance(key, str) or not key:
            raise ValueError('key must be non-empty text')
        if len(key.encode('utf-8')) > MAX_KEY_BYTES:
            raise ValueError('key exceeds %d UTF-8 bytes' % MAX_KEY_BYTES)
        if not isinstance(value, str):
            raise ValueError('value must be text')
        if len(value.encode('utf-8')) > value_limit:
            raise ValueError('body exceeds %d bytes' % value_limit)
        return len(value.encode('utf-8'))

    @staticmethod
    def _ticket_row(db, token):
        if not isinstance(token, str) or not token:
            raise ValueError('token must be a non-empty string')
        return db.execute(
            'SELECT lo,hi,state FROM patch_tickets WHERE token=?', (token,)).fetchone()

    @staticmethod
    def _parse_patch_edits(edits, lo, hi, total_limit):
        """Validate the edit list and every edit's key and target rank."""
        if not isinstance(edits, (tuple, list)) or not (1 <= len(edits) <= MAX_PATCH_EDITS):
            raise ValueError('edits must be a list or tuple of 1 to %d entries'
                             % MAX_PATCH_EDITS)
        ops = []
        seen = set()
        total = 0
        for edit in edits:
            if not isinstance(edit, (tuple, list)) or not edit:
                raise ValueError('each edit must be a tuple')
            op = edit[0]
            if op == 'put':
                if len(edit) != 4:
                    raise ValueError('a put edit must be (put, key, rank, value)')
                _op, key, rank, value = edit
                if not _is_int(rank) or not (lo <= rank < hi):
                    raise ValueError('put rank must be an integer inside the checked range')
                total += RangeStore._validate_key_value(key, value, MAX_BODY_BYTES)
                if total > total_limit:
                    raise ValueError('cumulative put bodies exceed %d bytes' % total_limit)
                ops.append(('put', key, rank, value))
            elif op == 'delete':
                if len(edit) != 2:
                    raise ValueError('a delete edit must be (delete, key)')
                key = edit[1]
                RangeStore._validate_key_value(key, '', MAX_BODY_BYTES)
                ops.append(('delete', key, None, None))
            else:
                raise ValueError("edit operation must be 'put' or 'delete'")
            if key in seen:
                raise ValueError('each edited key must be unique')
            seen.add(key)
        return ops

    @staticmethod
    def _check_patch_state(db, token, ops):
        """Identify the ticket and its conflict state before any range check.

        Returns either ``('replay', evicted)`` for a completed resend or
        ``('live', lo, hi)`` for a valid, unapplied ticket. A ticket invalidated
        by a competing write raises :class:`PatchConflict`.
        """
        row = RangeStore._ticket_row(db, token)
        if row is None:
            raise ValueError('unknown patch token')
        lo, hi, state = row
        if state == 'completed':
            stored = db.execute(
                'SELECT op,key,rank,value FROM patch_edit_ops WHERE token=?', (token,)).fetchall()
            current = {(op, key, rank, value) for op, key, rank, value in stored}
            requested = {(op, key, rank, value) for op, key, rank, value in ops}
            if current != requested:
                raise ValueError('this token was already applied with different edits')
            return 'replay', db.execute(
                'SELECT evicted FROM patch_tickets WHERE token=?', (token,)).fetchone()[0]
        if state != 'valid':
            raise PatchConflict()
        return 'live', lo, hi

    def _check_patch_scope(self, db, ops, lo, hi):
        """Refuse edits that would move a key into or out of the checked range.

        Primary keys are unique across the whole store, so an existing key
        outside ``[lo, hi)`` may never be put or deleted here.
        """
        for op, key, _rank, _value in ops:
            row = db.execute('SELECT rank FROM records WHERE key=?', (key,)).fetchone()
            if row is not None and not (lo <= row[0] < hi):
                raise ValueError('key %r already exists outside the checked range' % key)

    @staticmethod
    def _patch_after_state(ops):
        """Digests the whole batch keeps or installs as primary bodies."""
        return {hashlib.sha256(value.encode('utf-8')).hexdigest()
                for op, _key, _rank, value in ops if op == 'put'}

    def _patch_history_required(self, db, live_digests, touched_keys):
        """History quota for the batch's final live primary rows.

        The quota is computed from the whole post-batch view, never from
        per-edit deltas: a swap of two bodies leaves both digests live, so it
        must not be rejected just because sequential application would
        temporarily archive one of them. Bodies still needed by a scan and no
        longer carried by any final primary record are retained; bytes are
        counted once per distinct digest.
        """
        remaining = self._remaining_digests(db)
        if not remaining:
            return 0, {}
        live = set(live_digests)
        for key, digest in db.execute('SELECT key,digest FROM record_digests').fetchall():
            if key not in touched_keys:
                live.add(digest)
        history = {digest: size for digest, size in remaining.items()
                   if digest not in live}
        stored = {row[0] for row in db.execute('SELECT digest FROM scan_bodies')}
        missing = {digest: size for digest, size in history.items()
                   if digest not in stored}
        return sum(history.values()), missing

    @staticmethod
    def _patch_archive(db, missing, ops):
        """Retain missing scan bodies from the batch's pre-state or its own puts."""
        for digest, size in missing.items():
            source_rows = db.execute(
                'SELECT r.value FROM records r JOIN record_digests d ON d.key = r.key '
                'WHERE d.digest = ? LIMIT 1', (digest,)).fetchone()
            if source_rows is not None:
                body = source_rows[0].encode('utf-8')
            else:
                body = None
                for op, key, _rank, value in ops:
                    if op == 'put' and hashlib.sha256(
                            value.encode('utf-8')).hexdigest() == digest:
                        body = value.encode('utf-8')
                        break
                if body is None:
                    raise RuntimeError('retained patch body %s is no longer available'
                                       % digest)
            db.execute('INSERT OR IGNORE INTO scan_bodies(digest,body,size) VALUES (?,?,?)',
                       (digest, body, size))

    @staticmethod
    def _invalidate_tickets(db, old_rank, new_rank):
        """Permanently invalidate tickets whose checked range covers a touched rank."""
        ranks = (old_rank, new_rank) if old_rank != new_rank else (old_rank,)
        for rank in ranks:
            db.execute(
                "UPDATE patch_tickets SET state='invalid' WHERE state='valid' "
                'AND lo<=? AND hi>?', (rank, rank))

    @staticmethod
    def _reserve_patch_ranges(db, old_rank, new_rank):
        """Refuse a competing primary write while a valid ticket covers it.

        The check and the write share one IMMEDIATE transaction, so a
        competing writer either commits first and invalidates the ticket or is
        refused with :class:`PatchReserved` while every original row, scan and
        cache entry stays untouched.
        """
        ranks = (old_rank, new_rank) if old_rank != new_rank else (old_rank,)
        for rank in ranks:
            if db.execute(
                    "SELECT 1 FROM patch_tickets WHERE state='valid' "
                    'AND lo<=? AND hi>?', (rank, rank)).fetchone() is not None:
                raise PatchReserved()

    def preview_patch(self, start, stop):
        """Check one committed view of ``[start, stop)`` and issue a ticket.

        Returns a :class:`PatchPreview` whose ``rows`` are every complete
        ``(key, rank, value)`` tuple of that view ordered by ``(rank, key)``.
        The ticket is opaque and bound to this database file: it survives
        reopening this store but is unusable from any other file. At most two
        tickets are retained per database (completed ones included until
        closed), and a still-valid ticket interval may not overlap a new one;
        both situations raise :class:`PatchBusy`. The returned view holds no
        transaction, lock or scan budget afterwards.
        """
        # A standby target must never expose its unactivated primary rows.
        # A sealed source still owns its rows though it may no longer write,
        # so a checked view stays readable there. Only a valid ticket can
        # ever be turned into a primary write, and that path re-checks the
        # persisted write ownership inside its own write transaction.
        self._enforce_standby_read()
        self._validate_patch_range(start, stop)
        with self._write() as db:
            open_count = db.execute('SELECT COUNT(*) FROM patch_tickets').fetchone()[0]
            if open_count >= MAX_PATCH_TICKETS:
                raise PatchBusy('at most %d patch tickets may be retained'
                                % MAX_PATCH_TICKETS)
            overlap = db.execute(
                "SELECT 1 FROM patch_tickets WHERE state='valid' AND lo<? AND hi>?",
                (stop, start)).fetchone()
            if overlap is not None:
                raise PatchBusy('the checked range overlaps a still-valid ticket')
            rows = []
            total = 0
            for key, rank, value in db.execute(
                    'SELECT key,rank,value FROM records WHERE rank>=? AND rank<? '
                    'ORDER BY rank,key', (start, stop)):
                if len(rows) >= MAX_PATCH_ROWS:
                    raise ValueError('a checked range may contain at most %d rows'
                                     % MAX_PATCH_ROWS)
                self._validate_key_value(key, value, MAX_BODY_BYTES)
                total += len(value.encode('utf-8'))
                if total > MAX_PATCH_TOTAL:
                    raise ValueError('cumulative checked bodies exceed %d bytes'
                                     % MAX_PATCH_TOTAL)
                rows.append((key, rank, value))
            token = secrets.token_urlsafe(24)
            db.execute('INSERT INTO patch_tickets(token,lo,hi,state,evicted) '
                       "VALUES (?,?,?,'valid',NULL)", (token, start, stop))
        return PatchPreview(token, tuple(rows))

    def close_patch(self, token):
        """Close and release one ticket, valid or completed. Returns ``None``."""
        if not isinstance(token, str) or not token:
            raise ValueError('token must be a non-empty string')
        with self._write() as db:
            result = db.execute('DELETE FROM patch_tickets WHERE token=?',
                                (token,)).rowcount
            if result == 0:
                raise ValueError('unknown patch token')
            db.execute('DELETE FROM patch_edit_ops WHERE token=?', (token,))
        return None

    def apply_patch(self, token, edits):
        """Commit one batch of checked edits for a valid preview ticket.

        All edits commit together (primary rows, retained scan bodies, legacy
        window eviction, prime invalidation and ticket completion) or not at
        all. A completed ticket resends only the identical edit batch and
        returns its original eviction count. Illegal edits, a foreign ticket
        and edits outside the checked range raise ``ValueError``; a ticket
        invalidated by a competing write raises :class:`PatchConflict`.
        """
        self._enforce_standby_read()
        if not isinstance(token, str) or not token:
            raise ValueError('token must be a non-empty string')
        if not isinstance(edits, (tuple, list)) or not (1 <= len(edits) <= MAX_PATCH_EDITS):
            raise ValueError('edits must be a list or tuple of 1 to %d entries'
                             % MAX_PATCH_EDITS)
        with self._write() as db:
            self._enforce_write_ownership(db)
            # Format, then ticket identity, before any range judgement.
            probe = db.execute('SELECT lo,hi,state FROM patch_tickets WHERE token=?',
                               (token,)).fetchone()
            if probe is None:
                raise ValueError('unknown patch token')
            lo, hi = probe[0], probe[1]
            ops = self._parse_patch_edits(edits, lo, hi, MAX_PATCH_EDIT_TOTAL)
            outcome = self._check_patch_state(db, token, ops)
            if outcome[0] == 'replay':
                return outcome[1]
            self._check_patch_scope(db, ops, lo, hi)

            live_digests = self._patch_after_state(ops)
            touched_keys = {key for _op, key, _rank, _value in ops}
            missing = {}
            if self._quota is not None:
                self._backfill_digests(db)
                required, missing = self._patch_history_required(
                    db, live_digests, touched_keys)
                if required > self._quota:
                    raise ScanHistoryFull(required, self._quota)
            self._patch_archive(db, missing, ops)

            evicted = 0
            for op, key, rank, value in ops:
                old = db.execute('SELECT rank,value FROM records WHERE key=?',
                                 (key,)).fetchone()
                if op == 'delete':
                    if old is None:
                        continue
                    db.execute('DELETE FROM records WHERE key=?', (key,))
                    db.execute('DELETE FROM record_digests WHERE key=?', (key,))
                    evicted += self._evict(db, old[0], old[0])
                    self._invalidate_primes(db, old[0], old[0])
                    continue
                if old == (rank, value):
                    continue
                body = value.encode('utf-8')
                db.execute('INSERT INTO records VALUES (?,?,?) ON CONFLICT(key) DO UPDATE '
                           'SET rank=excluded.rank,value=excluded.value', (key, rank, value))
                db.execute('INSERT INTO record_digests(key,digest,size) VALUES (?,?,?) '
                           'ON CONFLICT(key) DO UPDATE SET digest=excluded.digest,'
                           'size=excluded.size',
                           (key, hashlib.sha256(body).hexdigest(), len(body)))
                old_rank = old[0] if old is not None else rank
                evicted += self._evict(db, old_rank, rank)
                self._invalidate_primes(db, old_rank, rank)
            self._gc_bodies(db)

            # Edits can only touch ranks inside this ticket's own interval and
            # no other valid ticket may overlap, so completing this ticket
            # never disturbs another usable one.
            db.execute('DELETE FROM patch_edit_ops WHERE token=?', (token,))
            db.executemany(
                'INSERT INTO patch_edit_ops(token,op,key,rank,value) VALUES (?,?,?,?,?)',
                [(token, op, key, rank, value) for op, key, rank, value in ops])
            db.execute("UPDATE patch_tickets SET state='completed', evicted=? "
                       'WHERE token=?', (evicted, token))
            self._bump_commit_seq(db)
            if self.fault is not None:
                self.fault('before_commit')
            return evicted

    @staticmethod
    def _backfill_digests(db):
        # Stores created before paging was enabled have no digest side table.
        # Normal writes keep it current, so this only fills the one-time gap.
        missing_keys = db.execute(
            'SELECT r.key, r.value FROM records r WHERE r.key NOT IN '
            '(SELECT key FROM record_digests)').fetchall()
        for key, value in missing_keys:
            body = value.encode('utf-8')
            db.execute('INSERT OR IGNORE INTO record_digests(key,digest,size) VALUES (?,?,?)',
                       (key, hashlib.sha256(body).hexdigest(), len(body)))

    def query(self, start, stop):
        self._enforce_standby_read()
        if type(start) is not int or type(stop) is not int or start >= stop:
            raise ValueError('range requires increasing integer endpoints')
        with self._write() as db:
            cached = db.execute('SELECT result FROM cached WHERE lo=? AND hi=?', (start, stop)).fetchone()
            if cached is not None:
                return Page(tuple(tuple(row) for row in json.loads(cached[0])), True)
            rows = tuple(db.execute('SELECT key,rank,value FROM records WHERE rank>=? AND rank<? '
                                    'ORDER BY rank,key', (start, stop)))
            db.execute('INSERT INTO cached VALUES (?,?,?)', (start, stop, json.dumps(rows)))
            return Page(rows, False)

    def put(self, key, rank, value):
        if not isinstance(key, str) or not key or type(rank) is not int or not isinstance(value, str):
            raise ValueError('required: text key, integer rank, text value')
        digest, size = self._body_info(value)
        with self._write() as db:
            self._enforce_write_ownership(db)
            old = db.execute('SELECT rank,value FROM records WHERE key=?', (key,)).fetchone()
            if old == (rank, value):
                return 0
            self._reserve_patch_ranges(db, old[0] if old is not None else rank, rank)
            missing = {}
            if self._quota is not None:
                required, missing = self._history_required(
                    db, frozenset((digest,)), except_key=key)
                if required > self._quota:
                    raise ScanHistoryFull(required, self._quota)
            # Retain bytes the scan views still need while the old primary row
            # is visible; the same transaction applies the mutation afterwards.
            self._archive_bodies(db, missing)
            db.execute('INSERT INTO records VALUES (?,?,?) ON CONFLICT(key) DO UPDATE '
                       'SET rank=excluded.rank,value=excluded.value', (key, rank, value))
            db.execute('INSERT INTO record_digests(key,digest,size) VALUES (?,?,?) '
                       'ON CONFLICT(key) DO UPDATE SET digest=excluded.digest,size=excluded.size',
                       (key, digest, size))
            # A body that has returned to a primary record no longer spends
            # history quota; drop its archived copy inside this transaction.
            self._gc_bodies(db)
            if self.fault is not None:
                self.fault('before_commit')
            old_rank = old[0] if old is not None else rank
            self._invalidate_primes(db, old_rank, rank)
            self._invalidate_tickets(db, old_rank, rank)
            self._bump_commit_seq(db)
            return self._evict(db, old_rank, rank)

    def delete(self, key):
        with self._write() as db:
            self._enforce_write_ownership(db)
            old = db.execute('SELECT rank FROM records WHERE key=?', (key,)).fetchone()
            if old is None:
                return 0
            self._reserve_patch_ranges(db, old[0], old[0])
            missing = {}
            if self._quota is not None:
                required, missing = self._history_required(db, frozenset(), except_key=key)
                if required > self._quota:
                    raise ScanHistoryFull(required, self._quota)
            self._archive_bodies(db, missing)
            db.execute('DELETE FROM records WHERE key=?', (key,))
            db.execute('DELETE FROM record_digests WHERE key=?', (key,))
            self._gc_bodies(db)
            if self.fault is not None:
                self.fault('before_commit')
            self._invalidate_primes(db, old[0], old[0])
            self._invalidate_tickets(db, old[0], old[0])
            self._bump_commit_seq(db)
            return self._evict(db, old[0], old[0])

    # ------------------------------------------------------------- prime slots

    def prime_prefix(self, slot, start, stop):
        """Warm one committed view of ``[start, stop)`` into ``slot``.

        Returns the number of source rows cached. The view covers every rank
        in the window, including ranks that currently hold no row. Reusing a
        slot replaces its whole window atomically; on failure the previous
        slot contents survive unchanged.
        """
        if not _is_int(slot) or not (0 <= slot < PRIME_SLOTS):
            raise ValueError('slot must be an integer between 0 and %d' % (PRIME_SLOTS - 1))
        if not (_is_int(start) and _is_int(stop)):
            raise ValueError('window endpoints must be integers (booleans are not allowed)')
        if not (INT64_MIN <= start < stop <= INT64_MAX):
            raise ValueError('window endpoints must be signed 64-bit integers with start < stop')
        if stop - start > MAX_PRIME_WIDTH:
            raise ValueError('a prime window may span at most %d integer ranks'
                             % MAX_PRIME_WIDTH)
        self._enforce_standby_read()
        with self._write() as db:
            rows = db.execute(
                'SELECT key,rank,value FROM records WHERE rank>=? AND rank<? '
                'ORDER BY rank,key', (start, stop)).fetchall()
            if len(rows) > MAX_PRIME_ROWS:
                raise ValueError('a prime window may contain at most %d rows' % MAX_PRIME_ROWS)
            total_body = 0
            present_ranks = set()
            for key, rank, value in rows:
                key_bytes = len(key.encode('utf-8'))
                if key_bytes > MAX_KEY_BYTES:
                    raise ValueError('a primed key exceeds %d UTF-8 bytes' % MAX_KEY_BYTES)
                body_size = len(value.encode('utf-8'))
                if body_size > MAX_BODY_BYTES:
                    raise ValueError('a primed body exceeds %d bytes' % MAX_BODY_BYTES)
                total_body += body_size
                if total_body > MAX_PRIME_TOTAL:
                    raise ValueError('cumulative primed bodies exceed %d bytes' % MAX_PRIME_TOTAL)
                present_ranks.add(rank)
            # Full replacement of the slot inside this one transaction; any
            # failure above raises before this point and leaves the old slot.
            db.execute('DELETE FROM prime_rows WHERE slot=?', (slot,))
            db.execute('DELETE FROM prime_gaps WHERE slot=?', (slot,))
            db.execute('DELETE FROM prime_slots WHERE slot=?', (slot,))
            db.execute('INSERT INTO prime_slots(slot,lo,hi) VALUES (?,?,?)',
                       (slot, start, stop))
            db.executemany('INSERT INTO prime_rows(slot,rank,key,value) VALUES (?,?,?,?)',
                           [(slot, rank, key, value) for key, rank, value in rows])
            # Ranks without a row become explicit empty-range proofs, stored
            # as merged half-open segments.
            gaps = []
            gap_start = start
            for rank in sorted(present_ranks):
                if rank > gap_start:
                    gaps.append((slot, gap_start, rank))
                gap_start = rank + 1
            if gap_start < stop:
                gaps.append((slot, gap_start, stop))
            db.executemany('INSERT INTO prime_gaps(slot,lo,hi) VALUES (?,?,?)', gaps)
            return len(rows)

    def query_prefix(self, start, stop, *, limit, max_origin_rows, before_origin=None):
        """Read the first rows of ``[start, stop)`` under a source-row budget.

        Fully primed ranks are served without touching the primary records.
        Ranks that lost their coverage are probed from the source, and every
        row fetched this way (including rows only used to prove ``has_more``
        and rows later discarded on a concurrent retry) is billed against
        ``max_origin_rows``. Raises :class:`PrefixBudgetExceeded` when the
        budget cannot settle the whole result, or :class:`PrefixBusy` when
        concurrent commits keep invalidating the chosen committed view.
        """
        if not (_is_int(start) and _is_int(stop)):
            raise ValueError('range endpoints must be integers (booleans are not allowed)')
        if not (INT64_MIN <= start < stop <= INT64_MAX):
            raise ValueError('range requires increasing signed 64-bit integer endpoints')
        if not _is_int(limit) or not (1 <= limit <= MAX_PREFIX_LIMIT):
            raise ValueError('limit must be an integer between 1 and %d' % MAX_PREFIX_LIMIT)
        if not _is_int(max_origin_rows) or not (0 <= max_origin_rows <= MAX_ORIGIN_BUDGET):
            raise ValueError('max_origin_rows must be an integer between 0 and %d'
                             % MAX_ORIGIN_BUDGET)
        if before_origin is not None and not callable(before_origin):
            raise ValueError('before_origin must be callable or None')
        self._enforce_standby_read()

        spent = 0
        attempts = 0
        while True:
            attempts += 1
            if attempts > MAX_PREFIX_RESELECTS + 1:
                raise PrefixBusy()
            view = self._load_prefix_view(start, stop)
            try:
                return self._run_prefix(view, limit, max_origin_rows, spent, before_origin)
            except _ReselectPrefix as reselect:
                # Another connection committed while this view was being
                # probed; keep the rows already billed and start over from a
                # fresh committed view.
                spent = reselect.spent

    def _load_prefix_view(self, start, stop):
        """Load one committed view of the prime evidence inside the window."""
        with closing(sqlite3.connect(self.path, timeout=10)) as db:
            db.execute('BEGIN')
            seq = db.execute(
                "SELECT value FROM scan_meta WHERE key='prime_commit_seq'").fetchone()[0]
            slot_rows = db.execute(
                'SELECT DISTINCT rank,key,value FROM prime_rows WHERE rank>=? AND rank<? '
                'ORDER BY rank,key', (start, stop)).fetchall()
            gaps = db.execute(
                'SELECT lo,hi FROM prime_gaps WHERE lo<? AND hi>? ORDER BY lo',
                (stop, start)).fetchall()
            db.commit()
        row_map = {}
        for rank, key, value in slot_rows:
            row_map.setdefault(rank, []).append((key, rank, value))
        # Merge every covered rank: explicit empty proofs plus ranks with rows.
        covered = list(self._merge_intervals(gaps, start, stop))
        covered.extend((rank, rank + 1) for rank in row_map)
        covered.sort()
        segments = []
        cursor = start
        for lo, hi in self._merge_intervals(covered, start, stop):
            if lo > cursor:
                segments.append({'kind': 'open', 'lo': cursor, 'hi': lo,
                                 'rows': (), 'pos': 0})
            cached_rows = tuple(row for rank in range(lo, hi)
                                for row in row_map.get(rank, ()))
            segments.append({'kind': 'cached', 'lo': lo, 'hi': hi,
                             'rows': cached_rows, 'pos': 0})
            cursor = hi
        if cursor < stop:
            segments.append({'kind': 'open', 'lo': cursor, 'hi': stop,
                             'rows': (), 'pos': 0})
        return {'seq': seq, 'segments': segments}

    @staticmethod
    def _merge_intervals(intervals, start, stop):
        merged = []
        for raw_lo, raw_hi in intervals:
            lo = max(raw_lo, start)
            hi = min(raw_hi, stop)
            if lo >= hi:
                continue
            if merged and lo <= merged[-1][1]:
                if hi > merged[-1][1]:
                    merged[-1] = (merged[-1][0], hi)
            else:
                merged.append((lo, hi))
        return merged

    def _run_prefix(self, view, limit, budget, spent, before_origin):
        # Remaining ordered segments; cached ones carry their confirmed rows
        # and a position cursor, open ones are source gaps still to probe.
        remaining = list(view['segments'])
        rows = []
        callback_done = False

        def probe(lo, hi, cap):
            """Fetch up to ``cap`` primary rows; return (rows, exhausted).

            ``exhausted`` is True only when the probe fetched below the cap,
            which proves the open interval holds no further rows. A full cap
            leaves the segment open even when the budget is now spent.
            """
            nonlocal spent, callback_done
            if cap <= 0:
                raise PrefixBudgetExceeded(spent)
            if not callback_done and before_origin is not None:
                # No read transaction or lock is held here, so the callback
                # may commit a write through another connection and wait on it.
                before_origin(lo, hi)
                callback_done = True
            with closing(sqlite3.connect(self.path, timeout=10,
                                         isolation_level=None)) as db:
                # One read transaction makes the sequence check and the row
                # fetch atomic: another connection cannot commit between them,
                # so the rows always match the selected committed view.
                db.execute('BEGIN')
                current = db.execute(
                    "SELECT value FROM scan_meta WHERE key='prime_commit_seq'").fetchone()[0]
                if current != view['seq']:
                    db.rollback()
                    raise _ReselectPrefix(spent)
                batch = db.execute(
                    'SELECT key,rank,value FROM records WHERE rank>=? AND rank<? '
                    'ORDER BY rank,key LIMIT ?', (lo, hi, cap)).fetchall()
                db.commit()
            spent += len(batch)
            return batch, len(batch) < cap

        # Phase 1: walk the ordered segments until `limit` rows are delivered.
        while remaining and len(rows) < limit:
            segment = remaining[0]
            if segment['kind'] == 'cached':
                cached_rows = segment['rows']
                pos = segment['pos']
                while pos < len(cached_rows) and len(rows) < limit:
                    rows.append(cached_rows[pos])
                    pos += 1
                segment['pos'] = pos
                if pos >= len(cached_rows):
                    remaining.pop(0)
                else:
                    # Limit reached with confirmed rows still buffered here.
                    break
                continue
            need = limit - len(rows)
            # One extra row, when affordable, proves has_more in one probe.
            cap = min(budget - spent, need + 1)
            batch, exhausted = probe(segment['lo'], segment['hi'], cap)
            take = min(need, len(batch))
            rows.extend(batch[:take])
            if len(rows) >= limit:
                if len(batch) > take:
                    # A confirmed row already sits beyond the delivered prefix.
                    return PrefixResult(tuple(rows), True, spent)
                if exhausted:
                    # The probe returned every row the interval holds (a short
                    # batch), so no further candidate can hide in it.
                    remaining.pop(0)
                # A full-cap batch with no extra witness leaves the segment
                # open; phase 2 must spend another probe to settle has_more.
                break
            # Prefix not yet full: a non-truncated probe settled the segment.
            if exhausted:
                remaining.pop(0)
            # A truncated probe that still did not fill the limit means the
            # budget is spent; the retained segment makes phase 2 raise rather
            # than returning a falsely complete answer.

        # Phase 2: decide has_more over every candidate still in the window.
        for segment in remaining:
            if segment['kind'] == 'cached':
                if segment['pos'] < len(segment['rows']):
                    return PrefixResult(tuple(rows), True, spent)
            else:
                remaining_budget = budget - spent
                if remaining_budget <= 0:
                    # The budget is spent: this gap cannot be settled, so a
                    # seemingly-complete answer must not be returned.
                    raise PrefixBudgetExceeded(spent)
                batch, _exhausted = probe(segment['lo'], segment['hi'],
                                          remaining_budget)
                if batch:
                    # Any confirmed row behind the prefix proves has_more.
                    return PrefixResult(tuple(rows), True, spent)
                # An empty batch with budget still available proves the whole
                # segment is empty at no row cost; continue to the next.
        return PrefixResult(tuple(rows), False, spent)

    @staticmethod
    def _remaining_digests(db):
        """Distinct bodies still needed by any scan.

        Dependencies are every view row at or past the cursor: not-yet-
        delivered rows plus the delivered-but-unacknowledged pending page
        (whose row indices still sit at the cursor).
        """
        return dict(db.execute(
            'SELECT DISTINCT v.digest, v.size FROM scan_views v '
            'JOIN scans s ON s.view_seq = v.view_seq WHERE v.row_idx >= s.pos_idx').fetchall())

    def _history_required(self, db, live_after_digests, except_key):
        """Bytes the write would have to retain, and the digests not yet stored.

        History quota covers only bodies the scans still need that no primary
        record carries after the write. ``live_after_digests`` are digests the
        write keeps or installs; every other surviving primary record (all
        keys except the one being written) keeps matching bodies for free.
        """
        remaining = self._remaining_digests(db)
        if not remaining:
            return 0, {}
        live = set(live_after_digests)
        live.update(row[0] for row in db.execute(
            'SELECT digest FROM record_digests WHERE key<>?', (except_key,)))
        history = {digest: size for digest, size in remaining.items()
                   if digest not in live}
        stored = {row[0] for row in db.execute('SELECT digest FROM scan_bodies')}
        missing = {digest: size for digest, size in history.items()
                   if digest not in stored}
        return sum(history.values()), missing

    @staticmethod
    def _archive_bodies(db, missing):
        # Copy the exact bytes out of the primary table while this write
        # transaction still sees the pre-commit records. Shared bodies are
        # inserted once and reused by every scan that needs them.
        for digest, size in missing.items():
            row = db.execute(
                'SELECT r.value FROM records r JOIN record_digests d ON d.key = r.key '
                'WHERE d.digest = ? LIMIT 1', (digest,)).fetchone()
            if row is None:
                if db.execute('SELECT 1 FROM scan_bodies WHERE digest=?', (digest,)).fetchone() is None:
                    raise RuntimeError('retained scan body %s is no longer available' % digest)
                continue
            body = row[0].encode('utf-8')
            db.execute('INSERT OR IGNORE INTO scan_bodies(digest,body,size) VALUES (?,?,?)',
                       (digest, body, size))

    @staticmethod
    def _gc_bodies(db):
        # Release history bytes that no scan depends on, and bytes that a
        # primary record carries again (they no longer spend history quota).
        db.execute('DELETE FROM scan_bodies WHERE digest NOT IN ('
                   'SELECT v.digest FROM scan_views v JOIN scans s ON s.view_seq = v.view_seq '
                   'WHERE v.row_idx >= s.pos_idx) OR digest IN '
                   '(SELECT digest FROM record_digests)')

    @staticmethod
    def _evict(db, old, new):
        return db.execute('DELETE FROM cached WHERE (lo<=? AND hi>?) OR (lo<=? AND hi>?)',
                          (old, old, new, new)).rowcount

    @staticmethod
    def _invalidate_primes(db, old_rank, new_rank):
        """Drop prime coverage for the ranks a committed write touched.

        Both the old and the new rank lose their coverage in every slot:
        affected slot windows shrink by deleting the matching gap segment and
        any cached rows at those ranks, while all other ranks of every slot
        remain valid. A same-rank rewrite (old_rank == new_rank) removes that
        rank once.
        """
        ranks = (old_rank, new_rank) if old_rank != new_rank else (old_rank,)
        for rank in ranks:
            db.execute('DELETE FROM prime_rows WHERE rank=?', (rank,))
            # Trim or split each gap segment covering the rank; every other
            # segment, including adjacent ones, is left untouched.
            for slot, lo, hi in db.execute(
                    'SELECT slot,lo,hi FROM prime_gaps WHERE lo<=? AND hi>?',
                    (rank, rank)).fetchall():
                db.execute('DELETE FROM prime_gaps WHERE slot=? AND lo=? AND hi=?',
                           (slot, lo, hi))
                if lo < rank:
                    db.execute('INSERT INTO prime_gaps(slot,lo,hi) VALUES (?,?,?)',
                               (slot, lo, rank))
                if rank + 1 < hi:
                    db.execute('INSERT INTO prime_gaps(slot,lo,hi) VALUES (?,?,?)',
                               (slot, rank + 1, hi))

    @staticmethod
    def _bump_commit_seq(db):
        db.execute("UPDATE scan_meta SET value=value+1 WHERE key='prime_commit_seq'")

    # ------------------------------------------------------------------ scans

    def start_scan(self, scan_id, start, stop, *, page_size):
        self._enforce_standby_read()
        self._require_paging()
        self._validate_scan_id(scan_id)
        if not (_is_int(start) and _is_int(stop)) or \
                not (INT64_MIN <= start < stop <= INT64_MAX):
            raise ValueError('scan endpoints must be increasing signed 64-bit integers')
        if not _is_int(page_size) or not (1 <= page_size <= MAX_PAGE_SIZE):
            raise ValueError('page_size must be an integer between 1 and %d' % MAX_PAGE_SIZE)
        with self._write() as db:
            existing = db.execute(
                'SELECT start,stop,page_size FROM scans WHERE scan_id=?', (scan_id,)).fetchone()
            if existing is not None:
                # Re-registering with the same parameters is idempotent and
                # never moves the cursor; conflicting ones are refused.
                if existing != (start, stop, page_size):
                    raise ValueError('scan_id is already registered with different parameters')
                return None
            if db.execute('SELECT COUNT(*) FROM scans').fetchone()[0] >= MAX_SCANS:
                raise ValueError('at most %d scans may be registered at once' % MAX_SCANS)
            self._backfill_digests(db)
            # The frozen view stores only (rank, key, body digest, size); the
            # bytes stay in primary records until a write actually removes them.
            rows = db.execute(
                'SELECT r.key, r.rank, d.digest, d.size FROM records r '
                'JOIN record_digests d ON d.key = r.key '
                'WHERE r.rank >= ? AND r.rank < ? ORDER BY r.rank, r.key',
                (start, stop)).fetchall()
            if len(rows) > MAX_EXPORT_ROWS:
                raise ValueError('a scan view may contain at most %d rows' % MAX_EXPORT_ROWS)
            cumulative = 0
            seen_bodies = set()
            for key, rank, digest, size in rows:
                if len(key.encode('utf-8')) > MAX_KEY_BYTES:
                    raise ValueError('scan key exceeds %d UTF-8 bytes' % MAX_KEY_BYTES)
                if size > MAX_BODY_BYTES:
                    raise ValueError('a single scan body exceeds %d bytes' % MAX_BODY_BYTES)
                if digest not in seen_bodies:
                    seen_bodies.add(digest)
                    cumulative += size
                    if cumulative > MAX_EXPORT_TOTAL:
                        raise ValueError('cumulative scan bodies exceed %d bytes' % MAX_EXPORT_TOTAL)
            view_seq = db.execute(
                "SELECT value FROM scan_meta WHERE key='next_view_seq'").fetchone()[0] + 1
            db.execute("UPDATE scan_meta SET value=? WHERE key='next_view_seq'", (view_seq,))
            db.executemany(
                'INSERT INTO scan_views(view_seq,row_idx,rank,key,digest,size) VALUES (?,?,?,?,?,?)',
                [(view_seq, idx, rank, key, digest, size)
                 for idx, (key, rank, digest, size) in enumerate(rows)])
            db.execute('INSERT INTO scans(scan_id,start,stop,page_size,view_seq,pos_idx,'
                       'pending_token,last_token) VALUES (?,?,?,?,?,0,NULL,NULL)',
                       (scan_id, start, stop, page_size, view_seq))
        return None

    def scan_page(self, scan_id):
        self._require_paging()
        self._validate_scan_id(scan_id)
        with self._write() as db:
            scan = db.execute(
                'SELECT view_seq,page_size,pos_idx,pending_token FROM scans WHERE scan_id=?',
                (scan_id,)).fetchone()
            if scan is None:
                raise ValueError('unknown scan_id: %r' % scan_id)
            view_seq, page_size, pos_idx, pending_token = scan
            if pending_token is not None:
                # The unacknowledged page is redelivered byte-for-byte, even
                # from another process after reopening the store.
                return pending_token, self._load_pending(db, view_seq, pending_token)
            total = db.execute('SELECT COUNT(*) FROM scan_views WHERE view_seq=?',
                               (view_seq,)).fetchone()[0]
            if pos_idx >= total:
                return None
            token = secrets.token_urlsafe(18)
            batch = db.execute(
                'SELECT row_idx,rank,key,digest FROM scan_views WHERE view_seq=? '
                'AND row_idx>=? ORDER BY row_idx LIMIT ?',
                (view_seq, pos_idx, page_size)).fetchall()
            db.executemany(
                'INSERT INTO scan_page_rows(view_seq,row_idx,token) VALUES (?,?,?)',
                [(view_seq, row_idx, token) for row_idx, _rank, _key, _digest in batch])
            db.execute('UPDATE scans SET pending_token=? WHERE scan_id=?', (token, scan_id))
            return token, self._assemble_rows(db, batch)

    def ack_scan(self, scan_id, token):
        self._require_paging()
        self._validate_scan_id(scan_id)
        if not isinstance(token, str) or not token:
            raise ValueError('token must be a non-empty string')
        with self._write() as db:
            scan = db.execute(
                'SELECT view_seq,pending_token,last_token FROM scans WHERE scan_id=?',
                (scan_id,)).fetchone()
            if scan is None:
                raise ValueError('unknown scan_id: %r' % scan_id)
            view_seq, pending_token, last_token = scan
            if token == pending_token:
                count = db.execute(
                    'SELECT COUNT(*) FROM scan_page_rows WHERE view_seq=? AND token=?',
                    (view_seq, token)).fetchone()[0]
                db.execute('DELETE FROM scan_page_rows WHERE view_seq=?', (view_seq,))
                db.execute('UPDATE scans SET pos_idx=pos_idx+?, pending_token=NULL, '
                           'last_token=? WHERE scan_id=?', (count, token, scan_id))
                self._gc_bodies(db)
                return True
            if token == last_token:
                # Re-sending the most recently acknowledged token never moves
                # the cursor, even after the next page has been delivered.
                return False
            raise ValueError('token does not match a pending or last-acknowledged page')

    def close_scan(self, scan_id):
        self._require_paging()
        self._validate_scan_id(scan_id)
        with self._write() as db:
            scan = db.execute('SELECT view_seq FROM scans WHERE scan_id=?', (scan_id,)).fetchone()
            if scan is None:
                raise ValueError('unknown scan_id: %r' % scan_id)
            view_seq = scan[0]
            db.execute('DELETE FROM scan_page_rows WHERE view_seq=?', (view_seq,))
            db.execute('DELETE FROM scan_views WHERE view_seq=?', (view_seq,))
            db.execute('DELETE FROM scans WHERE scan_id=?', (scan_id,))
            self._gc_bodies(db)
        return None

    def _load_pending(self, db, view_seq, token):
        batch = db.execute(
            'SELECT v.row_idx,v.rank,v.key,v.digest FROM scan_page_rows p '
            'JOIN scan_views v ON v.view_seq=p.view_seq AND v.row_idx=p.row_idx '
            'WHERE p.view_seq=? AND p.token=? ORDER BY v.row_idx',
            (view_seq, token)).fetchall()
        return self._assemble_rows(db, batch)

    def _assemble_rows(self, db, batch):
        rows = []
        for _row_idx, rank, key, digest in batch:
            live = db.execute('SELECT value FROM records WHERE key=?', (key,)).fetchone()
            if live is not None and hashlib.sha256(
                    live[0].encode('utf-8')).hexdigest() == digest:
                value = live[0]
            else:
                # The same bytes may still live under another primary key; the
                # write that removed the last copy archived them otherwise.
                any_live = db.execute(
                    'SELECT r.value FROM records r JOIN record_digests d ON d.key = r.key '
                    'WHERE d.digest = ? LIMIT 1', (digest,)).fetchone()
                if any_live is not None:
                    value = any_live[0]
                else:
                    value = db.execute('SELECT body FROM scan_bodies WHERE digest=?',
                                       (digest,)).fetchone()[0].decode('utf-8')
            rows.append((key, rank, value))
        return tuple(rows)

    def export_ranges(self, windows):
        """Export a fixed committed view of the given rank windows.

        The view is copied into a private snapshot store, so source writes on
        other connections keep committing while the export stays open and no
        export body bytes are held in Python memory.
        """
        self._enforce_standby_read()
        with RangeExport._count_lock:
            if RangeExport._open_count >= RangeExport._max_open:
                raise RuntimeError('at most two exports may remain open per process')
            RangeExport._open_count += 1
        snapshot_dir = None
        try:
            normalized = _normalize_windows(windows)
            snapshot_dir = tempfile.mkdtemp(prefix='range_export_')
            snapshot_path = os.path.join(snapshot_dir, 'snapshot.db')
            manifest = self._take_snapshot(normalized, snapshot_path)
            export = RangeExport(manifest, snapshot_dir)
        except BaseException:
            if snapshot_dir is not None:
                shutil.rmtree(snapshot_dir, ignore_errors=True)
            with RangeExport._count_lock:
                RangeExport._open_count -= 1
            raise
        return export

    def _take_snapshot(self, windows, snapshot_path):
        conditions = ' OR '.join(['(rank>=? AND rank<?)'] * len(windows))
        params = [endpoint for window in windows for endpoint in window]
        with closing(sqlite3.connect(snapshot_path, isolation_level=None)) as snapshot:
            snapshot.execute('PRAGMA journal_mode=DELETE')
            snapshot.execute('PRAGMA temp_store=MEMORY')
            snapshot.execute('CREATE TABLE bodies (digest TEXT PRIMARY KEY, body BLOB NOT NULL)')
            snapshot.execute('BEGIN')
            seen = set()
            rows = []
            cumulative = 0
            # One read transaction pins a single committed view; it ends as
            # soon as the copy finishes, well before export_ranges returns.
            with closing(sqlite3.connect(self.path, timeout=10,
                                         isolation_level=None)) as source:
                source.execute('BEGIN')
                cursor = source.execute(
                    'SELECT key,rank,value FROM records WHERE ' + conditions +
                    ' ORDER BY rank,key', params)
                for key, rank, value in cursor:
                    if len(rows) >= MAX_EXPORT_ROWS:
                        raise ValueError('an export may contain at most %d rows' % MAX_EXPORT_ROWS)
                    if len(key.encode('utf-8')) > MAX_KEY_BYTES:
                        raise ValueError('exported key exceeds %d UTF-8 bytes' % MAX_KEY_BYTES)
                    body = value.encode('utf-8')
                    size = len(body)
                    if size > MAX_BODY_BYTES:
                        raise ValueError('a single body exceeds %d bytes' % MAX_BODY_BYTES)
                    cumulative += size
                    if cumulative > MAX_EXPORT_TOTAL:
                        raise ValueError('cumulative export bodies exceed %d bytes' % MAX_EXPORT_TOTAL)
                    digest = hashlib.sha256(body).hexdigest()
                    rows.append((key, rank, digest, size))
                    if digest not in seen:
                        seen.add(digest)
                        snapshot.execute('INSERT INTO bodies (digest, body) VALUES (?,?)',
                                         (digest, body))
            snapshot.commit()
        rows = tuple(rows)
        manifest = RangeManifest(_manifest_id(windows, rows), windows, rows)
        return manifest


def _connect_owned(path):
    """A manual-transaction connection in the durable DELETE journal mode."""
    conn = sqlite3.connect(path, timeout=10, isolation_level=None)
    conn.execute('PRAGMA journal_mode=DELETE')
    conn.execute('PRAGMA temp_store=MEMORY')
    return conn


def _fsync_directory(path):
    directory = os.path.dirname(os.path.abspath(path)) or '.'
    handle = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(handle)
    finally:
        os.close(handle)


class RangeHandoff:
    """One write-ownership handoff between two SQLite files on one host.

    The lifecycle is :meth:`prepare` (one full committed copy into a standby
    target), :meth:`seal` (a short write pause plus a bounded delta transfer
    that revokes the source and qualifies the target) and
    :meth:`RangeStore.activate_handoff` on the target file, which needs no
    access to the source at all.
    """

    def __init__(self, source_path, target_path):
        self.source_path = os.path.abspath(os.fspath(source_path))
        self.target_path = os.path.abspath(os.fspath(target_path))
        if self.source_path == self.target_path:
            raise ValueError('source and target must be different file paths')
        # Test seam: when set, called with a stage name from inside seal().
        # 'after_source_seal' fires after the source flip is durably committed
        # but before the target is qualified to activate.
        self.fault = None

    def _fault(self, stage):
        if self.fault is not None:
            self.fault(stage)

    # ------------------------------------------------------------ registration
    @staticmethod
    def _state_row(conn):
        return conn.execute(
            'SELECT handoff_id,role,state,peer_path,detail FROM handoff_state'
        ).fetchone()

    def _open_registered(self, path, role, handoff_id, peer_path):
        conn = _connect_owned(path)
        try:
            RangeStore._create_schema(conn)
            row = self._state_row(conn)
        except BaseException:
            conn.close()
            raise
        if row is None or row[1] != role or row[0] != handoff_id or row[3] != peer_path:
            conn.close()
            raise ValueError(
                'handoff registration at %s does not match id=%r role=%r'
                % (path, handoff_id, role))
        return conn

    # ----------------------------------------------------------------- prepare
    def prepare(self, handoff_id):
        """Copy one committed view of all source primary records into target.

        The source keeps accepting normal writes afterwards. Re-sending the
        same id and paths never replaces the prepared copy or erases confirmed
        source writes; any conflicting registration or pre-existing target
        file raises ``ValueError``.
        """
        _validate_handoff_id(handoff_id)
        if not os.path.isfile(self.source_path):
            raise ValueError('source database does not exist: %s' % self.source_path)
        target_dir = os.path.dirname(self.target_path) or '.'
        if not os.path.isdir(target_dir):
            raise ValueError('target directory does not exist: %s' % target_dir)
        if os.path.exists(self.target_path):
            # The only acceptable pre-existing target is our own registered
            # standby from a previous prepare with the same id and paths.
            with closing(_connect_owned(self.target_path)) as target:
                RangeStore._create_schema(target)
                row = self._state_row(target)
                if row is None or row[1] != 'target' or row[0] != handoff_id \
                        or row[3] != self.source_path:
                    raise ValueError(
                        'target file already exists and is not the registered standby '
                        'for this handoff: %s' % self.target_path)
            self._assert_source_registration(handoff_id)
            return None

        if os.stat(self.source_path).st_dev != os.stat(target_dir).st_dev:
            raise ValueError('source and target must reside on the same local file system')

        with closing(_connect_owned(self.source_path)) as source:
            RangeStore._create_schema(source)
            row = self._state_row(source)
            if row is not None:
                if row[1] != 'source' or row[0] != handoff_id or \
                        row[3] != self.target_path:
                    raise ValueError('source already participates in a different handoff')
                # Registration survived but the target file is gone. Re-run the
                # copy; the registered id and paths are unchanged.
            else:
                source.execute('BEGIN IMMEDIATE')
                source.execute(
                    'INSERT INTO handoff_state(handoff_id,role,state,peer_path,detail) '
                    "VALUES (?, 'source', 'prepared', ?, NULL)",
                    (handoff_id, self.target_path))
                source.commit()
            self._copy_committed_view(source, handoff_id)
        return None

    def _assert_source_registration(self, handoff_id):
        with closing(_connect_owned(self.source_path)) as source:
            RangeStore._create_schema(source)
            row = self._state_row(source)
            if row is None or row[1] != 'source' or row[0] != handoff_id or \
                    row[3] != self.target_path:
                raise ValueError('source registration does not match this handoff')

    def _copy_committed_view(self, source, handoff_id):
        """Copy the full source view once, into an atomically renamed target."""
        fd, tmp_path = tempfile.mkstemp(
            prefix='.handoff-prepare-', dir=os.path.dirname(self.target_path))
        os.close(fd)
        target = None
        try:
            target = _connect_owned(tmp_path)
            RangeStore._create_schema(target)
            target.execute('BEGIN IMMEDIATE')
            target.execute(
                'INSERT INTO handoff_state(handoff_id,role,state,peer_path,detail) '
                "VALUES (?, 'target', 'standby', ?, NULL)",
                (handoff_id, self.source_path))
            source.execute('BEGIN')
            seen_bodies = set()
            row_count = 0
            cumulative = 0
            try:
                for key, rank, value in source.execute(
                        'SELECT key,rank,value FROM records ORDER BY rank,key'):
                    row_count += 1
                    if row_count > MAX_EXPORT_ROWS:
                        raise ValueError(
                            'a handoff view may contain at most %d rows' % MAX_EXPORT_ROWS)
                    if len(key.encode('utf-8')) > MAX_KEY_BYTES:
                        raise ValueError('handoff key exceeds %d UTF-8 bytes' % MAX_KEY_BYTES)
                    body = value.encode('utf-8')
                    size = len(body)
                    if size > MAX_BODY_BYTES:
                        raise ValueError('a single handoff body exceeds %d bytes' % MAX_BODY_BYTES)
                    cumulative += size
                    if cumulative > MAX_EXPORT_TOTAL:
                        raise ValueError(
                            'cumulative handoff bodies exceed %d bytes' % MAX_EXPORT_TOTAL)
                    digest = hashlib.sha256(body).hexdigest()
                    target.execute('INSERT INTO records(key,rank,value) VALUES (?,?,?)',
                                   (key, rank, value))
                    target.execute(
                        'INSERT INTO record_digests(key,digest,size) VALUES (?,?,?)',
                        (key, digest, size))
                    target.execute(
                        'INSERT INTO handoff_baseline(key,rank,value) VALUES (?,?,?)',
                        (key, rank, value))
                    if digest not in seen_bodies:
                        seen_bodies.add(digest)
                        target.execute(
                            'INSERT INTO handoff_bodies(digest,body,size) VALUES (?,?,?)',
                            (digest, body, size))
            finally:
                source.commit()
            target.commit()
            target.close()
            target = None
            os.replace(tmp_path, self.target_path)
            _fsync_directory(self.target_path)
        except BaseException:
            if target is not None:
                target.close()
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
            raise

    # -------------------------------------------------------------------- seal
    def seal(self, handoff_id, *, before_ready=None):
        """Revoke the source and durably qualify the target for activation.

        Only bodies missing from the prepared target move, and the body bytes
        read from the source side for this attempt are metered and capped at
        :data:`MAX_SEAL_BODY_BYTES`. Returns a :class:`SealReceipt`; re-sending
        an already completed seal returns the original receipt without
        re-importing anything.
        """
        _validate_handoff_id(handoff_id)
        if before_ready is not None and not callable(before_ready):
            raise ValueError('before_ready must be callable or None')
        if not os.path.isfile(self.target_path):
            raise ValueError('target database does not exist: %s' % self.target_path)

        with closing(self._open_registered(
                self.source_path, 'source', handoff_id, self.target_path)) as source, \
                closing(self._open_registered(
                    self.target_path, 'target', handoff_id,
                    self.source_path)) as target:
            source_row = self._state_row(source)
            target_row = self._state_row(target)
            if target_row[2] in ('sealed', 'active'):
                # Idempotent resend of a completed seal: no re-import, no
                # callback. Only finish a source flip that a crash interrupted.
                if source_row[2] != 'sealed':
                    source.execute('BEGIN IMMEDIATE')
                    source.execute(
                        "UPDATE handoff_state SET state='sealed' WHERE handoff_id=?",
                        (handoff_id,))
                    source.commit()
                return SealReceipt(handoff_id, json.loads(target_row[4])['transferred'])

            meter = _BodyMeter(MAX_SEAL_BODY_BYTES)
            # Stage A: a durable target-side delta against the current source
            # view. The target stays a non-activatable standby after this
            # commit. Locks are taken source-first, exactly like stage B.
            already = self._stage_pending(source, target, meter)
            if already is not None:
                # A concurrent attempt completed the whole seal while we waited
                # on the locks; report its receipt without a callback or import.
                return already
            # Real persistent storage has now been modified and the target is
            # still not qualified; this is the crash-injection window.
            if before_ready is not None:
                before_ready()

            # Stage B: pause source writes, reconcile any writes that landed
            # after stage A, flip the source, then qualify the target.
            source.execute('BEGIN IMMEDIATE')
            try:
                RangeStore._backfill_digests(source)
                target.execute('BEGIN IMMEDIATE')
                try:
                    fresh = self._state_row(target)
                    if fresh[2] in ('sealed', 'active'):
                        # Another attempt qualified the target while this one
                        # was waiting; keep its authoritative receipt.
                        target.rollback()
                        source.rollback()
                        return SealReceipt(
                            handoff_id, json.loads(fresh[4])['transferred'])
                    self._apply_pending(source, target, meter)
                    source.execute(
                        "UPDATE handoff_state SET state='sealed' WHERE handoff_id=?",
                        (handoff_id,))
                    source.commit()
                    # The source flip is now durable while the target is still
                    # a standby; an exit here leaves exactly that split state.
                    self._fault('after_source_seal')
                    self._finalize_target(target, handoff_id, meter.bytes)
                    target.commit()
                except BaseException:
                    target.rollback()
                    raise
            except BaseException:
                source.rollback()
                raise
        return SealReceipt(handoff_id, meter.bytes)

    def _stage_pending(self, source, target, meter):
        """Stage the current source-vs-baseline delta durably on the target.

        Stage A deliberately pauses no source writes: a legacy source first gets
        its one-time digest backfill, then the source is read under an ordinary
        read snapshot while the normal write path keeps committing. Only the
        target write lock is taken here. The short source write pause happens
        once, in stage B, to reconcile the last writes and flip ownership.
        Returns a :class:`SealReceipt` early when a concurrent attempt already
        finished the handoff, otherwise ``None``.
        """
        self._backfill_source(source)
        source.execute('BEGIN')
        try:
            target.execute('BEGIN IMMEDIATE')
            try:
                existing = self._state_row(target)
                if existing[2] in ('sealed', 'active'):
                    target.rollback()
                    source.rollback()
                    return SealReceipt(
                        existing[0], json.loads(existing[4])['transferred'])
                self._apply_pending(source, target, meter)
                target.commit()
            except BaseException:
                target.rollback()
                raise
        finally:
            # The early-return path above already ended the read transaction.
            if source.in_transaction:
                source.commit()
        return None

    @staticmethod
    def _backfill_source(source):
        # Legacy sources created before record_digests need the side table
        # filled once; modern sources have no missing rows, so this is a no-op.
        source.execute('BEGIN IMMEDIATE')
        try:
            RangeStore._backfill_digests(source)
            source.commit()
        except BaseException:
            source.rollback()
            raise

    def _apply_pending(self, source, target, meter):
        # Both connections already hold open transactions; this only computes
        # the diff against the prepared baseline and stages it on the target.
        current = {}
        for key, rank, value, digest, size in source.execute(
                'SELECT r.key, r.rank, r.value, d.digest, d.size '
                'FROM records r JOIN record_digests d ON d.key = r.key'):
            current[key] = (rank, value, digest, size)
        baseline = {key: (rank, value) for key, rank, value in target.execute(
            'SELECT key, rank, value FROM handoff_baseline')}
        available = {row[0] for row in target.execute(
            'SELECT digest FROM handoff_bodies').fetchall()}

        ops = []
        fetched = {}
        for key, (rank, value, digest, size) in current.items():
            old = baseline.get(key)
            if old is None or old != (rank, value):
                ops.append(('upsert', key, rank, value, digest, size))
                if digest not in available and digest not in fetched:
                    # Read while this source view (or the seal write lock)
                    # is held, so the bytes always match the digest above.
                    fetched[digest] = self._read_source_body(source, key)
        for key in baseline:
            if key not in current:
                ops.append(('delete', key, None, None, None, None))

        # A durable write happens on every attempt, even with an empty delta,
        # so before_ready always fires after real storage activity.
        target.execute('DELETE FROM handoff_pending')
        for op, key, rank, value, digest, size in ops:
            if op == 'upsert' and digest not in available:
                body = fetched[digest]
                meter.charge(len(body))
                target.execute(
                    'INSERT OR IGNORE INTO handoff_bodies(digest,body,size) '
                    'VALUES (?,?,?)', (digest, body, size))
                available.add(digest)
            target.execute(
                'INSERT INTO handoff_pending(op,key,rank,value,digest,size) '
                'VALUES (?,?,?,?,?,?)', (op, key, rank, value, digest, size))
        target.execute(
            'UPDATE handoff_state SET detail=? WHERE role=?',
            (json.dumps({'attempt_staged': len(ops)}), 'target'))

    @staticmethod
    def _read_source_body(source, key):
        row = source.execute('SELECT value FROM records WHERE key=?', (key,)).fetchone()
        if row is None:
            raise RuntimeError('source record %r vanished while sealing' % key)
        return row[0].encode('utf-8')

    @staticmethod
    def _finalize_target(target, handoff_id, transferred):
        """Rebuild primary records purely from target-side sealed data."""
        desired = {key: (rank, value)
                   for key, rank, value in target.execute(
                       'SELECT key,rank,value FROM handoff_baseline')}
        for op, key, rank, value in target.execute(
                'SELECT op,key,rank,value FROM handoff_pending').fetchall():
            if op == 'delete':
                desired.pop(key, None)
            else:
                desired[key] = (rank, value)
        target.execute('DELETE FROM records')
        target.execute('DELETE FROM record_digests')
        for key, (rank, value) in desired.items():
            body = value.encode('utf-8')
            target.execute('INSERT INTO records(key,rank,value) VALUES (?,?,?)',
                           (key, rank, value))
            target.execute(
                'INSERT INTO record_digests(key,digest,size) VALUES (?,?,?)',
                (key, hashlib.sha256(body).hexdigest(), len(body)))
        target.execute(
            "UPDATE handoff_state SET state='sealed', detail=? WHERE handoff_id=?",
            (json.dumps({'transferred': transferred}), handoff_id))


class _BodyMeter:
    """Meters body bytes moved from the source side during one seal attempt."""

    def __init__(self, limit):
        self.limit = limit
        self.bytes = 0

    def charge(self, size):
        # Distinct digests already staged on the target side are neither read
        # nor charged; only bodies actually fetched from the source reach here,
        # so reading the same body again in a later attempt bills again.
        self.bytes += size
        if self.bytes > self.limit:
            raise RuntimeError(
                'seal would transfer %d body bytes, exceeding the %d byte attempt limit'
                % (self.bytes, self.limit))


class RangeMirror:
    """Offline edge mirror with one active manifest and at most one pending."""

    def __init__(self, path, *, max_body_bytes):
        if not _is_int(max_body_bytes) or not (MIN_QUOTA <= max_body_bytes <= MAX_QUOTA):
            raise ValueError('max_body_bytes must be an integer between %d and %d bytes'
                             % (MIN_QUOTA, MAX_QUOTA))
        self.path = os.fspath(path)
        os.makedirs(self.path, exist_ok=True)
        self._db_path = os.path.join(self.path, 'mirror.sqlite3')
        # Test seam: when set, called with a stage name from inside publish.
        self.fault = None
        self._db = sqlite3.connect(self._db_path, timeout=10, isolation_level=None)
        self._db.execute('PRAGMA journal_mode=DELETE')
        self._db.execute('PRAGMA synchronous=FULL')
        self._db.execute('PRAGMA temp_store=MEMORY')
        self._create_schema()
        with self._txn() as db:
            stored = db.execute("SELECT value FROM meta WHERE key='quota'").fetchone()
            if stored is None:
                db.execute('INSERT INTO meta (key,value) VALUES (?,?)', ('quota', max_body_bytes))
                db.execute('INSERT INTO meta (key,value) VALUES (?,?)', ('active_id', None))
            elif int(stored[0]) != max_body_bytes:
                raise ValueError('max_body_bytes must match the quota used when this mirror was created')
        self._quota = max_body_bytes
        self._active_id = None
        self._active_manifest = None
        self._refresh_state()

    def _create_schema(self):
        self._db.execute('CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value BLOB)')
        self._db.execute('CREATE TABLE IF NOT EXISTS manifests (id TEXT PRIMARY KEY, '
                         'data TEXT NOT NULL, state TEXT NOT NULL)')
        self._db.execute('CREATE TABLE IF NOT EXISTS mrows (manifest_id TEXT NOT NULL, '
                         'rank INTEGER NOT NULL, key TEXT NOT NULL, digest TEXT NOT NULL, '
                         'size INTEGER NOT NULL)')
        self._db.execute('CREATE INDEX IF NOT EXISTS mrows_lookup '
                         'ON mrows (manifest_id, rank, key)')
        self._db.execute('CREATE TABLE IF NOT EXISTS mbodies (manifest_id TEXT NOT NULL, '
                         'digest TEXT NOT NULL, size INTEGER NOT NULL, '
                         'PRIMARY KEY (manifest_id, digest))')
        self._db.execute('CREATE TABLE IF NOT EXISTS bodies (digest TEXT PRIMARY KEY, '
                         'body BLOB NOT NULL, size INTEGER NOT NULL)')

    @contextmanager
    def _txn(self):
        db = self._db
        db.execute('BEGIN IMMEDIATE')
        try:
            yield db
        except BaseException:
            db.rollback()
            raise
        else:
            db.commit()

    def _fault(self, stage):
        if self.fault is not None:
            self.fault(stage)

    @staticmethod
    def _active_id_from(db):
        row = db.execute("SELECT value FROM meta WHERE key='active_id'").fetchone()
        return row[0] if row is not None else None

    def _refresh_state(self):
        self._active_id = self._active_id_from(self._db)
        self._active_manifest = None
        if self._active_id is not None:
            data = self._db.execute('SELECT data FROM manifests WHERE id=?',
                                    (self._active_id,)).fetchone()[0]
            payload = json.loads(data)
            self._active_manifest = RangeManifest(
                payload['id'],
                tuple(tuple(w) for w in payload['windows']),
                tuple(tuple(r) for r in payload['rows']))

    @property
    def active_id(self):
        return self._active_id

    def close(self):
        self._db.close()

    def begin(self, manifest, *, expected_active):
        windows, rows, digest_sizes = validate_manifest(manifest)
        with self._txn() as db:
            active_id = self._active_id_from(db)
            if active_id != expected_active:
                raise ValueError('expected_active does not match the current active manifest')
            pending = db.execute("SELECT id FROM manifests WHERE state='pending'").fetchone()
            if pending is not None:
                if pending[0] != manifest.id:
                    raise ValueError('another unpublished manifest is already in progress')
                present = {row[0] for row in db.execute('SELECT digest FROM bodies')}
                return tuple(sorted(set(digest_sizes) - present))
            if active_id == manifest.id:
                # The id is derived from the content, so the active manifest
                # already contains everything this one describes.
                return ()

            retained = dict(db.execute(
                'SELECT digest,size FROM mbodies WHERE manifest_id=?', (active_id,)).fetchall()) \
                if active_id is not None else {}
            union_sizes = dict(retained)
            for digest, size in digest_sizes.items():
                if digest in union_sizes:
                    if union_sizes[digest] != size:
                        raise ValueError('manifest size conflicts with a retained body')
                else:
                    union_sizes[digest] = size
            # Quota: every distinct physical body that must coexist, counted once.
            if sum(union_sizes.values()) > self._quota:
                raise MirrorCapacityError(
                    'need %d body bytes but quota is %d' % (sum(union_sizes.values()), self._quota))

            payload = json.dumps(
                {'id': manifest.id, 'windows': windows, 'rows': rows}, ensure_ascii=False)
            db.execute("INSERT INTO manifests (id,data,state) VALUES (?,?, 'pending')",
                       (manifest.id, payload))
            db.executemany('INSERT INTO mrows (manifest_id,rank,key,digest,size) '
                           'VALUES (?,?,?,?,?)',
                           [(manifest.id, rank, key, digest, size)
                            for key, rank, digest, size in rows])
            db.executemany('INSERT INTO mbodies (manifest_id,digest,size) VALUES (?,?,?)',
                           [(manifest.id, digest, size) for digest, size in digest_sizes.items()])
            present = {row[0] for row in db.execute('SELECT digest FROM bodies')}
            missing = tuple(sorted(set(digest_sizes) - present))
        self._refresh_state()
        return missing

    def accept_body(self, manifest_id, digest, body):
        if not isinstance(manifest_id, str) or not isinstance(digest, str):
            raise ValueError('manifest id and digest must be strings')
        if not isinstance(body, bytes):
            raise ValueError('body must be bytes')
        with self._txn() as db:
            pending = db.execute("SELECT id FROM manifests WHERE state='pending'").fetchone()
            if pending is None or pending[0] != manifest_id:
                raise ValueError('no unpublished manifest with this id')
            wanted = db.execute('SELECT size FROM mbodies WHERE manifest_id=? AND digest=?',
                                (manifest_id, digest)).fetchone()
            if wanted is None:
                raise ValueError('digest is not required by this manifest')
            size = wanted[0]
            if len(body) != size:
                raise ValueError('body length does not match the manifest')
            if hashlib.sha256(body).hexdigest() != digest:
                raise ValueError('body digest does not match the manifest')
            try:
                body.decode('utf-8')
            except UnicodeDecodeError:
                raise ValueError('body is not valid UTF-8')
            if db.execute('SELECT 1 FROM bodies WHERE digest=?', (digest,)).fetchone() is not None:
                return False
            db.execute('INSERT INTO bodies (digest,body,size) VALUES (?,?,?)',
                       (digest, body, size))
            return True

    def publish(self, manifest_id):
        if not isinstance(manifest_id, str):
            raise ValueError('manifest id must be a string')
        db = self._db
        db.execute('BEGIN IMMEDIATE')
        try:
            active_id = self._active_id_from(db)
            if active_id == manifest_id:
                db.rollback()
                return active_id
            pending = db.execute("SELECT id FROM manifests WHERE state='pending'").fetchone()
            if pending is None or pending[0] != manifest_id:
                raise ValueError('no unpublished manifest with this id')
            missing = db.execute(
                'SELECT digest FROM mbodies WHERE manifest_id=? AND digest NOT IN '
                '(SELECT digest FROM bodies)', (manifest_id,)).fetchall()
            if missing:
                raise ValueError('manifest is missing %d body/bodies' % len(missing))
            # The whole switch is one durable transaction: reopen sees either
            # the complete old version or the complete new one, never a mix.
            db.execute('DELETE FROM mrows WHERE manifest_id<>?', (manifest_id,))
            db.execute('DELETE FROM mbodies WHERE manifest_id<>?', (manifest_id,))
            db.execute('DELETE FROM manifests WHERE id<>?', (manifest_id,))
            db.execute("UPDATE manifests SET state='active' WHERE id=?", (manifest_id,))
            db.execute('DELETE FROM bodies WHERE digest NOT IN '
                       '(SELECT digest FROM mbodies WHERE manifest_id=?)', (manifest_id,))
            db.execute("UPDATE meta SET value=? WHERE key='active_id'", (manifest_id,))
            # Persistent state has now been written inside this transaction;
            # an exit here rolls the whole switch back on the next open.
            self._fault('publish_before_commit')
            db.commit()
        except BaseException:
            db.rollback()
            raise
        # Committed but publish() has not returned: an exit here leaves the
        # complete new version durably in place.
        self._fault('publish_after_commit')
        self._refresh_state()
        return manifest_id

    def cancel(self, manifest_id):
        if not isinstance(manifest_id, str):
            raise ValueError('manifest id must be a string')
        with self._txn() as db:
            pending = db.execute("SELECT id FROM manifests WHERE state='pending'").fetchone()
            if pending is None or pending[0] != manifest_id:
                raise ValueError('no unpublished manifest with this id')
            active_id = self._active_id_from(db)
            db.execute('DELETE FROM mrows WHERE manifest_id=?', (manifest_id,))
            db.execute('DELETE FROM mbodies WHERE manifest_id=?', (manifest_id,))
            db.execute('DELETE FROM manifests WHERE id=?', (manifest_id,))
            if active_id is not None:
                db.execute('DELETE FROM bodies WHERE digest NOT IN '
                           '(SELECT digest FROM mbodies WHERE manifest_id=?)', (active_id,))
            else:
                db.execute('DELETE FROM bodies')
        self._refresh_state()

    def query(self, start, stop):
        if not (_is_int(start) and _is_int(stop)) or \
                not (INT64_MIN <= start <= INT64_MAX and INT64_MIN <= stop <= INT64_MAX) \
                or start >= stop:
            raise ValueError('range requires increasing signed 64-bit integer endpoints')
        if self._active_manifest is None:
            raise OutsideCoverage('mirror has no active manifest')
        if not any(lo <= start and stop <= hi for lo, hi in self._active_manifest.windows):
            raise OutsideCoverage('range is not fully inside the active coverage')
        rows = self._db.execute(
            'SELECT m.key,m.rank,b.body FROM mrows m JOIN bodies b ON b.digest=m.digest '
            'WHERE m.manifest_id=? AND m.rank>=? AND m.rank<? ORDER BY m.rank,m.key',
            (self._active_id, start, stop)).fetchall()
        return tuple((key, rank, blob.decode('utf-8')) for key, rank, blob in rows)


# ===================================================================== shards

def _validate_shard_name(name, known=None):
    if not isinstance(name, str) or not _SHARD_NAME_RE.match(name):
        raise ValueError(
            'shard name must be 1 to %d ASCII lowercase letters' % MAX_SHARD_NAME_LEN)
    if known is not None and name not in known:
        raise ValueError('unknown shard name: %r' % name)
    return name


def _validate_shard_range(start, stop):
    if not (_is_int(start) and _is_int(stop)):
        raise ValueError('range endpoints must be integers (booleans are not allowed)')
    if not (INT64_MIN <= start < stop <= INT64_MAX):
        raise ValueError('range requires increasing signed 64-bit integer endpoints')


def _split_shard_key(key, shard_names):
    """Parse and validate a ``<shard>/<id>`` key against the configuration."""
    if not isinstance(key, str):
        raise ValueError('key must be text')
    if key.count('/') != 1:
        raise ValueError('key must have the form <shard>/<id> with exactly one slash')
    shard, ident = key.split('/')
    if not ident:
        raise ValueError('key id must be non-empty text')
    if not _SHARD_NAME_RE.match(shard):
        raise ValueError('key shard prefix must be 1 to %d ASCII lowercase letters'
                         % MAX_SHARD_NAME_LEN)
    if shard not in shard_names:
        raise ValueError('unknown key prefix (shard): %r' % shard)
    if len(key.encode('utf-8')) > MAX_KEY_BYTES:
        raise ValueError('key exceeds %d UTF-8 bytes' % MAX_KEY_BYTES)
    return shard, ident


def _pid_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _shard_open(path):
    """A manual-transaction SQLite connection using the durable DELETE journal."""
    conn = sqlite3.connect(path, timeout=10, isolation_level=None,
                           check_same_thread=False)
    conn.execute('PRAGMA journal_mode=DELETE')
    conn.execute('PRAGMA temp_store=MEMORY')
    return conn


def _shard_apply_staged(conn, batch_id, edits):
    """Apply one batch inside an already-open shard write transaction.

    Every primary mutation, legacy window eviction (old and new rank
    membership, matching :meth:`RangeStore.put`/:meth:`RangeStore.delete`) and
    the staging journal entry happen in this one transaction, so committing it
    publishes the whole shard slice and rolling it back leaves no trace.
    Returns the number of distinct cached windows evicted by actual changes.
    """
    evicted = 0
    for op, key, rank, value in edits:
        if op == 'delete':
            old = conn.execute('SELECT rank FROM records WHERE key=?', (key,)).fetchone()
            if old is None:
                # A delete of an absent key is a legal no-op and journals
                # nothing, so it never evicts and recovery never replays it.
                continue
            conn.execute('DELETE FROM records WHERE key=?', (key,))
            conn.execute('DELETE FROM record_digests WHERE key=?', (key,))
            evicted += RangeStore._evict(conn, old[0], old[0])
            conn.execute('INSERT INTO shard_journal(batch_id,op,key,rank,value,state) '
                         "VALUES (?,?,?,?,?,'staging')", (batch_id, 'delete', key, None, None))
            continue
        old = conn.execute('SELECT rank,value FROM records WHERE key=?', (key,)).fetchone()
        if old == (rank, value):
            # Writing identical rank and body is a legal no-op.
            continue
        body = value.encode('utf-8')
        conn.execute('INSERT INTO records VALUES (?,?,?) ON CONFLICT(key) DO UPDATE '
                     'SET rank=excluded.rank,value=excluded.value', (key, rank, value))
        conn.execute(
            'INSERT INTO record_digests(key,digest,size) VALUES (?,?,?) '
            'ON CONFLICT(key) DO UPDATE SET digest=excluded.digest,size=excluded.size',
            (key, hashlib.sha256(body).hexdigest(), len(body)))
        old_rank = old[0] if old is not None else rank
        evicted += RangeStore._evict(conn, old_rank, rank)
        conn.execute('INSERT INTO shard_journal(batch_id,op,key,rank,value,state) '
                     "VALUES (?,?,?,?,?,'staging')",
                     (batch_id, 'put', key, rank, value))
    return evicted


def _shard_capacity_ok(conn):
    """Check the post-staging per-shard row and cumulative-body limits."""
    rows = conn.execute('SELECT COUNT(*) FROM records').fetchone()[0]
    if rows > MAX_SHARD_ROWS:
        return False
    total = conn.execute(
        'SELECT COALESCE(SUM(size),0) FROM record_digests').fetchone()[0]
    return total <= MAX_SHARD_BODY_TOTAL


class ShardedRangeStore:
    """Several independent SQLite shard files with atomic cross-shard batches.

    Each shard is a plain :class:`RangeStore` database (``<shard>.sqlite3``)
    holding that shard's primary records and its own legacy window cache. A
    small coordinator database in the same directory fixes the shard set,
    tracks per-shard commit generations and open clients, and durably records
    every cross-shard batch so a process exit mid-publish is reconciled on the
    next open rather than leaving a half-published batch.
    """

    _COORDINATOR = 'coordinator.sqlite3'

    def __init__(self, path):
        self.path = os.path.abspath(os.fspath(path))
        self._coord_path = os.path.join(self.path, self._COORDINATOR)
        if not os.path.isfile(self._coord_path):
            raise ValueError('not a sharded range store directory: %s' % self.path)
        with closing(self._connect_coord()) as coord:
            row = coord.execute(
                "SELECT value FROM shard_meta WHERE key='shards'").fetchone()
            if row is None:
                raise ValueError(
                    'coordinator database is missing its shard configuration')
            self._shards = tuple(json.loads(row[0]))
        self._shard_paths = {
            name: os.path.join(self.path, '%s.sqlite3' % name) for name in self._shards}
        self._reconcile_pending(allow_missing=True)
        self._client_id = secrets.token_urlsafe(18)
        self._register_client()
        self._closed = False
        # Test seam: when set, called with a stage name from inside apply().
        # 'after_publish_decision' fires after the durable publish decision
        # but before the shard transactions commit, so an exit there exercises
        # reopen-driven completion of an already-decided cross-shard batch.
        self.fault = None
        atexit.register(self.close)

    def _fault(self, stage):
        if self.fault is not None:
            self.fault(stage)

    def _connect_coord(self):
        # Every public operation opens its own coordinator connection, exactly
        # like RangeStore opens one per call, so one ShardedRangeStore instance
        # is safe to share between threads; SQLite file locks order the calls.
        return _shard_open(self._coord_path)

    # ------------------------------------------------------------- lifecycle
    @classmethod
    def create(cls, path, shards):
        directory = os.path.abspath(os.fspath(path))
        if not isinstance(shards, (list, tuple)) or \
                not (MIN_SHARDS <= len(shards) <= MAX_SHARDS):
            raise ValueError('shards must be a list or tuple of %d to %d names'
                             % (MIN_SHARDS, MAX_SHARDS))
        names = []
        for name in shards:
            if not isinstance(name, str) or not _SHARD_NAME_RE.match(name):
                raise ValueError(
                    'shard name must be 1 to %d ASCII lowercase letters' % MAX_SHARD_NAME_LEN)
            if name in names:
                raise ValueError('shard names must be distinct: %r' % name)
            names.append(name)
        if os.path.exists(directory):
            if not os.path.isdir(directory) or os.listdir(directory):
                raise ValueError('sharded store must be created in an existing empty directory')
        else:
            raise ValueError('sharded store directory does not exist: %s' % directory)

        coord_path = os.path.join(directory, cls._COORDINATOR)
        with closing(_shard_open(coord_path)) as coord:
            cls._create_coordinator_schema(coord)
            if coord.execute('SELECT COUNT(*) FROM shards').fetchone()[0]:
                raise ValueError('sharded store already exists in %s' % directory)
            coord.execute('BEGIN IMMEDIATE')
            coord.executemany('INSERT INTO shards(name, ordinal, generation) VALUES (?,?,0)',
                              [(name, idx) for idx, name in enumerate(names)])
            coord.execute('INSERT INTO shard_meta(key,value) VALUES (?,?)',
                          ('shards', json.dumps(names)))
            coord.commit()
        store = None
        try:
            for name in names:
                shard_path = os.path.join(directory, '%s.sqlite3' % name)
                # Building a normal RangeStore creates the standard primary,
                # cache and side tables; the shard journal and local generation
                # are added in the same file afterwards.
                RangeStore(shard_path)
                with closing(_shard_open(shard_path)) as conn:
                    conn.execute('CREATE TABLE IF NOT EXISTS shard_journal ('
                                 'batch_id TEXT NOT NULL, op TEXT NOT NULL, key TEXT NOT NULL, '
                                 'rank INTEGER, value TEXT, state TEXT NOT NULL, '
                                 'PRIMARY KEY (batch_id, key)) WITHOUT ROWID')
                    conn.execute('CREATE TABLE IF NOT EXISTS shard_local_meta '
                                 '(key TEXT PRIMARY KEY, value INTEGER NOT NULL)')
                    conn.execute("INSERT OR IGNORE INTO shard_local_meta(key,value) "
                                 "VALUES('generation',0)")
            _fsync_directory(directory)
            store = cls(directory)
            return store
        except BaseException:
            if store is not None:
                store.close()
            raise

    @staticmethod
    def _create_coordinator_schema(conn):
        conn.execute('CREATE TABLE IF NOT EXISTS shards (name TEXT PRIMARY KEY, '
                     'ordinal INTEGER NOT NULL, generation INTEGER NOT NULL)')
        conn.execute('CREATE TABLE IF NOT EXISTS shard_meta (key TEXT PRIMARY KEY, value TEXT)')
        # The owner pid lets reopen distinguish a batch a live process is still
        # publishing from one whose process died mid-publish: only batches of
        # dead owners are reconciled, so a third shard can keep committing while
        # another process holds an unrelated batch open.
        conn.execute('CREATE TABLE IF NOT EXISTS batches (batch_id TEXT PRIMARY KEY, '
                     'state TEXT NOT NULL, edits TEXT NOT NULL, pid INTEGER NOT NULL)')
        conn.execute('CREATE TABLE IF NOT EXISTS shard_clients (client_id TEXT PRIMARY KEY, '
                     'pid INTEGER NOT NULL)')

    def _register_client(self):
        pid = os.getpid()
        with closing(self._connect_coord()) as coord:
            coord.execute('BEGIN IMMEDIATE')
            try:
                stale = [cid for cid, owner in coord.execute(
                    'SELECT client_id,pid FROM shard_clients').fetchall()
                    if not _pid_alive(owner)]
                coord.executemany('DELETE FROM shard_clients WHERE client_id=?',
                                  [(cid,) for cid in stale])
                active = coord.execute('SELECT COUNT(*) FROM shard_clients').fetchone()[0]
                if active >= MAX_SHARD_CLIENTS:
                    raise RuntimeError(
                        'at most %d processes may hold an open sharded store at once'
                        % MAX_SHARD_CLIENTS)
                coord.execute('INSERT INTO shard_clients(client_id,pid) VALUES (?,?)',
                              (self._client_id, pid))
            except BaseException:
                coord.rollback()
                raise
            else:
                coord.commit()

    def close(self):
        """Release this process's client slot. Idempotent and safe at exit."""
        if getattr(self, '_closed', True):
            return
        self._closed = True
        try:
            with closing(self._connect_coord()) as coord:
                coord.execute('DELETE FROM shard_clients WHERE client_id=?',
                              (self._client_id,))
        except sqlite3.Error:
            pass

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()

    # ------------------------------------------------------------- recovery
    def _reconcile_pending(self, *, allow_missing):
        with closing(self._connect_coord()) as coord:
            # Only non-terminal batches can belong to a process that died
            # mid-publish; committed and aborted rows are already settled and
            # must never be re-labelled or replayed.
            pending = coord.execute(
                "SELECT batch_id,state,edits,pid FROM batches "
                "WHERE state IN ('staging','publishing') ORDER BY rowid").fetchall()
            for batch_id, state, payload, owner_pid in pending:
                if _pid_alive(owner_pid):
                    # A live process still owns this batch (for example this
                    # process itself, or another process waiting in
                    # before_publish). Leave every one of its shard locks and
                    # rows exactly where they are.
                    continue
                edits = json.loads(payload)
                by_shard = {}
                for edit in edits:
                    shard, _ident = _split_shard_key(edit[1], frozenset(self._shards))
                    by_shard.setdefault(shard, []).append(edit)
                commit = state == 'publishing'
                try:
                    for shard, shard_edits in by_shard.items():
                        self._reconcile_shard(coord, batch_id, shard,
                                              shard_edits, commit=commit)
                except ShardUnavailable:
                    if allow_missing:
                        coord.commit()
                        continue
                    raise
                coord.execute(
                    "UPDATE batches SET state=? WHERE batch_id=?",
                    ('committed' if commit else 'aborted', batch_id))
                coord.commit()

    def _reconcile_shard(self, coord, batch_id, shard, shard_edits, *, commit):
        path = self._shard_paths[shard]
        if not os.path.isfile(path):
            # A missing shard cannot be reconciled; leave the batch row for a
            # later reopen after the file is restored.
            raise ShardUnavailable(shard)
        with closing(_shard_open(path)) as conn:
            journal = conn.execute(
                'SELECT state FROM shard_journal WHERE batch_id=? LIMIT 1',
                (batch_id,)).fetchone()
            already_committed = journal is not None and journal[0] == 'committed'
            if commit and not already_committed:
                conn.execute('BEGIN IMMEDIATE')
                _shard_apply_staged(conn, batch_id, shard_edits)
                conn.execute("UPDATE shard_journal SET state='committed' WHERE batch_id=?",
                             (batch_id,))
                conn.execute("UPDATE shard_local_meta SET value=value+1 "
                             "WHERE key='generation'")
                conn.commit()
            elif not commit and journal is not None and not already_committed:
                conn.execute('BEGIN IMMEDIATE')
                conn.execute('DELETE FROM shard_journal WHERE batch_id=?', (batch_id,))
                conn.commit()
            if already_committed or commit:
                # Another process's open may already have advanced the
                # coordinator generation; only catch it up when behind.
                local_gen = conn.execute(
                    "SELECT value FROM shard_local_meta WHERE key='generation'"
                ).fetchone()[0]
                coord_gen = coord.execute(
                    'SELECT generation FROM shards WHERE name=?', (shard,)).fetchone()[0]
                if local_gen > coord_gen:
                    coord.execute('UPDATE shards SET generation=? WHERE name=?',
                                  (local_gen, shard))

    # ---------------------------------------------------------------- writes
    def _require_shard_files(self, shards):
        for shard in shards:
            if not os.path.isfile(self._shard_paths[shard]):
                raise ShardUnavailable(shard)

    def _parse_edits(self, edits):
        if not isinstance(edits, (tuple, list)) or \
                not (1 <= len(edits) <= MAX_SHARD_EDITS):
            raise ValueError('edits must be a list or tuple of 1 to %d entries'
                             % MAX_SHARD_EDITS)
        known = frozenset(self._shards)
        parsed = []
        seen = set()
        put_bytes = 0
        touched_shards = set()
        for edit in edits:
            if not isinstance(edit, (tuple, list)) or not edit:
                raise ValueError('each edit must be a tuple')
            op = edit[0]
            if op == 'put':
                if len(edit) != 4:
                    raise ValueError('a put edit must be (put, key, rank, value)')
                _op, key, rank, value = edit
                if not _is_int(rank) or not (INT64_MIN <= rank <= INT64_MAX):
                    raise ValueError('rank must be a signed 64-bit integer')
                if not isinstance(value, str):
                    raise ValueError('value must be UTF-8 text')
                body = value.encode('utf-8')
                if len(body) > MAX_BODY_BYTES:
                    raise ValueError('a single body exceeds %d bytes' % MAX_BODY_BYTES)
                for line in value.split('\n'):
                    if len(line.encode('utf-8')) > MAX_BODY_BYTES:
                        raise ValueError('each body line must be at most %d bytes'
                                         % MAX_BODY_BYTES)
                shard, _ident = _split_shard_key(key, known)
                put_bytes += len(body)
                if put_bytes > MAX_SHARD_PUT_TOTAL:
                    raise ValueError('cumulative put bodies exceed %d bytes'
                                     % MAX_SHARD_PUT_TOTAL)
                parsed.append(('put', key, rank, value))
            elif op == 'delete':
                if len(edit) != 2:
                    raise ValueError('a delete edit must be (delete, key)')
                key = edit[1]
                shard, _ident = _split_shard_key(key, known)
                parsed.append(('delete', key, None, None))
            else:
                raise ValueError("edit operation must be 'put' or 'delete'")
            if key in seen:
                raise ValueError('each edited key must be unique within the batch')
            seen.add(key)
            touched_shards.add(shard)
        return parsed, touched_shards

    def apply(self, edits, *, before_publish=None):
        """Atomically publish one batch across every shard it touches.

        Returns ``{shard: evicted}`` for every shard the batch mentions, where
        ``evicted`` counts the distinct local cache windows actually evicted.
        All validation happens before any storage change, so illegal input
        leaves zero modifications. A hard process exit inside
        ``before_publish`` is reconciled on the next open: this batch stays
        unpublished while unrelated confirmed commits remain visible.
        """
        if before_publish is not None and not callable(before_publish):
            raise ValueError('before_publish must be callable or None')
        parsed, touched = self._parse_edits(edits)
        # A restored shard file may let an earlier interrupted batch finish
        # before this new batch takes any lock.
        self._reconcile_pending(allow_missing=True)
        self._require_shard_files(touched)

        by_shard = {name: [] for name in touched}
        for edit in parsed:
            shard, _ident = _split_shard_key(edit[1], frozenset(self._shards))
            by_shard[shard].append(edit)

        coord = self._connect_coord()
        connections = {}
        eviction = {}
        generations = {}
        batch_id = None
        try:
            coord.execute('BEGIN IMMEDIATE')
            used = coord.execute('SELECT COUNT(*) FROM batches').fetchone()[0]
            if used >= MAX_SHARD_BATCHES:
                raise ValueError('at most %d batch calls are retained per sharded store'
                                 % MAX_SHARD_BATCHES)
            batch_id = secrets.token_urlsafe(24)
            coord.execute(
                'INSERT INTO batches(batch_id,state,edits,pid) VALUES (?,?,?,?)',
                (batch_id, 'staging', json.dumps(parsed), os.getpid()))
            coord.commit()

            # Stage every shard slice in its own long-lived write transaction.
            # The rows stay invisible and the shard's cache stays hot until
            # commit; an unrelated third shard is never locked and keeps
            # accepting whole batches of its own.
            for shard, shard_edits in by_shard.items():
                conn = _shard_open(self._shard_paths[shard])
                connections[shard] = conn
                conn.execute('BEGIN IMMEDIATE')
                self._check_shard_generation(coord, shard, conn)
                eviction[shard] = _shard_apply_staged(conn, batch_id, shard_edits)
                # Judge the real post-batch working set inside this
                # transaction; exceeding either limit rolls the whole shard
                # slice back along with the rest of the batch.
                if not _shard_capacity_ok(conn):
                    raise ValueError(
                        'shard %r would exceed its %d-row or %d-byte body capacity'
                        % (shard, MAX_SHARD_ROWS, MAX_SHARD_BODY_TOTAL))

            changed = any(
                conn.execute('SELECT 1 FROM shard_journal WHERE batch_id=? LIMIT 1',
                             (batch_id,)).fetchone() is not None
                for conn in connections.values())
            if changed and before_publish is not None:
                # All shard writes are durable-pending but not visible, and no
                # coordinator decision has been made. The callback may run a
                # separate process that commits a batch on an untouched shard;
                # that shard's locks are not held here.
                before_publish()

            # Durable publish decision before any shard commit: if this process
            # dies from here on, the next open completes every shard slice.
            coord.execute('BEGIN IMMEDIATE')
            coord.execute("UPDATE batches SET state='publishing' WHERE batch_id=?",
                          (batch_id,))
            coord.commit()
            self._fault('after_publish_decision')

            for shard, conn in connections.items():
                conn.execute("UPDATE shard_journal SET state='committed' WHERE batch_id=?",
                             (batch_id,))
                conn.execute("UPDATE shard_local_meta SET value=value+1 "
                             "WHERE key='generation'")
                local_gen = conn.execute(
                    "SELECT value FROM shard_local_meta WHERE key='generation'").fetchone()[0]
                conn.commit()
                generations[shard] = local_gen
            # One coordinator transaction records every new generation and
            # closes the batch; a crash before it simply re-runs reconciliation
            # on the next open against the already-committed shard journals.
            coord.execute('BEGIN IMMEDIATE')
            for shard, local_gen in generations.items():
                coord.execute('UPDATE shards SET generation=? WHERE name=?',
                              (local_gen, shard))
            coord.execute("UPDATE batches SET state='committed' WHERE batch_id=?",
                          (batch_id,))
            coord.commit()
        except BaseException:
            for conn in connections.values():
                try:
                    conn.rollback()
                except sqlite3.Error:
                    pass
                try:
                    conn.close()
                except sqlite3.Error:
                    pass
            if batch_id is not None:
                try:
                    coord.execute('BEGIN IMMEDIATE')
                    coord.execute("UPDATE batches SET state='aborted' WHERE batch_id=?",
                                  (batch_id,))
                    coord.commit()
                except sqlite3.Error:
                    pass
            raise
        else:
            for conn in connections.values():
                conn.close()
        finally:
            coord.close()
        return {shard: eviction.get(shard, 0) for shard in touched}

    @staticmethod
    def _check_shard_generation(coord, shard, conn):
        """Refuse a swapped-in shard file whose history does not match."""
        local = conn.execute(
            "SELECT value FROM shard_local_meta WHERE key='generation'").fetchone()
        coord_row = coord.execute(
            'SELECT generation FROM shards WHERE name=?', (shard,)).fetchone()
        if local is None or coord_row is None or local[0] != coord_row[0]:
            raise ShardUnavailable(shard)

    # ---------------------------------------------------------------- reads
    def _open_range_store(self, shard):
        if not os.path.isfile(self._shard_paths[shard]):
            raise ShardUnavailable(shard)
        return RangeStore(self._shard_paths[shard])

    def query_shard(self, shard, start, stop):
        """Query one shard through its own legacy cache, returning a ``Page``.

        Windows with rows and empty windows are cached exactly like
        :meth:`RangeStore.query`; only windows actually touched by a later
        committed batch go cold. The global :meth:`query` path never touches
        this cache.
        """
        _validate_shard_name(shard, frozenset(self._shards))
        _validate_shard_range(start, stop)
        self._reconcile_pending(allow_missing=True)
        store = self._open_range_store(shard)
        return store.query(start, stop)

    def query(self, start, stop, *, after_first_read=None):
        """Return one globally consistent committed view of every shard.

        Rows are ``(key, rank, value)`` tuples ordered by ``(rank, key)`` with
        full ``<shard>/<id>`` keys. Each shard is read under a plain snapshot
        transaction (no write lock is held, so a concurrent ``apply`` can
        finish), and per-shard commit generations pin all slices to one
        committed state. A view invalidated by a concurrent commit is
        reselected; sustained contention raises :class:`ShardReadBusy`.
        """
        if after_first_read is not None and not callable(after_first_read):
            raise ValueError('after_first_read must be callable or None')
        _validate_shard_range(start, stop)
        self._reconcile_pending(allow_missing=True)
        self._require_shard_files(self._shards)
        # The user callback runs at most once per query even when the chosen
        # view is invalidated and a fresh one has to be selected; later
        # attempts simply pass the first-read point without calling again.
        invoked = False

        def one_shot(shard):
            nonlocal invoked
            if not invoked:
                invoked = True
                after_first_read(shard)

        callback = one_shot if after_first_read is not None else None
        attempts = 0
        while True:
            attempts += 1
            if attempts > MAX_SHARD_RESELECTS + 1:
                raise ShardReadBusy()
            view = self._read_view(start, stop, callback)
            if view is not None:
                return view

    def _read_view(self, start, stop, after_first_read):
        with closing(self._connect_coord()) as coord:
            coord_gens = dict(coord.execute('SELECT name,generation FROM shards'))
        all_rows = []
        callback_done = False
        for shard in self._shards:
            path = self._shard_paths[shard]
            if not os.path.isfile(path):
                raise ShardUnavailable(shard)
            with closing(_shard_open(path)) as conn:
                # A deferred read transaction takes no write lock, so a
                # concurrent batch committing this same shard is not blocked.
                conn.execute('BEGIN')
                local = conn.execute(
                    "SELECT value FROM shard_local_meta WHERE key='generation'").fetchone()
                if local is None or local[0] != coord_gens[shard]:
                    conn.rollback()
                    return None
                rows = conn.execute(
                    'SELECT key,rank,value FROM records WHERE rank>=? AND rank<? '
                    'ORDER BY rank,key', (start, stop)).fetchall()
                conn.rollback()
            all_rows.extend((key, rank, value) for key, rank, value in rows)
            if not callback_done and after_first_read is not None:
                # No transaction or lock survives past this point: the
                # callback may wait for a cross-shard apply to finish.
                after_first_read(shard)
                callback_done = True
        with closing(self._connect_coord()) as coord:
            current = dict(coord.execute('SELECT name,generation FROM shards'))
        if current != coord_gens:
            # At least one shard committed between the two coordinator reads;
            # the slices might never have coexisted, so reselect.
            return None
        all_rows.sort(key=lambda row: (row[1], row[0]))
        return tuple(all_rows)

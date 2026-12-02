"""Cache SQLite range query results and invalidate by old and new membership.

Also provides fixed-view range exports (:meth:`RangeStore.export_ranges`) and
offline edge mirrors (:class:`RangeMirror`) that stay readable while a new
manifest is being filled and switched in atomically.
"""
import hashlib
import json
import os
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
_HEX_DIGITS = frozenset('0123456789abcdef')


@dataclass(frozen=True)
class Page:
    rows: tuple
    hit: bool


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


def _is_int(value):
    return type(value) is int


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
    def __init__(self, path):
        self.path = path
        with self._write() as db:
            db.execute('CREATE TABLE IF NOT EXISTS records (key TEXT PRIMARY KEY, '
                       'rank INTEGER NOT NULL, value TEXT NOT NULL)')
            db.execute('CREATE INDEX IF NOT EXISTS ordered_records ON records (rank, key)')
            db.execute('CREATE TABLE IF NOT EXISTS cached (lo INTEGER NOT NULL, hi INTEGER NOT NULL, '
                       'result TEXT NOT NULL, PRIMARY KEY (lo, hi))')

    @contextmanager
    def _write(self):
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            db.execute('BEGIN IMMEDIATE')
            yield db

    def query(self, start, stop):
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
        with self._write() as db:
            old = db.execute('SELECT rank,value FROM records WHERE key=?', (key,)).fetchone()
            if old == (rank, value):
                return 0
            db.execute('INSERT INTO records VALUES (?,?,?) ON CONFLICT(key) DO UPDATE '
                       'SET rank=excluded.rank,value=excluded.value', (key, rank, value))
            return self._evict(db, old[0] if old is not None else rank, rank)

    def delete(self, key):
        with self._write() as db:
            old = db.execute('SELECT rank FROM records WHERE key=?', (key,)).fetchone()
            if old is None:
                return 0
            db.execute('DELETE FROM records WHERE key=?', (key,))
            return self._evict(db, old[0], old[0])

    @staticmethod
    def _evict(db, old, new):
        return db.execute('DELETE FROM cached WHERE (lo<=? AND hi>?) OR (lo<=? AND hi>?)',
                          (old, old, new, new)).rowcount

    def export_ranges(self, windows):
        """Export a fixed committed view of the given rank windows.

        The view is copied into a private snapshot store, so source writes on
        other connections keep committing while the export stays open and no
        export body bytes are held in Python memory.
        """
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

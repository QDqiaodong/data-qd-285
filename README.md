# Predicate-aware range result cache

`RangeStore.query(start, stop)` returns rows of a real SQLite table ordered by rank and key for a half-open range. It warms a durable result cache on a miss, including for empty results. `put` and `delete` calculate affected queries from old and new rank membership and evict those cache entries in the same transaction as the primary mutation. Reads and updates serialize cache work with a SQLite writer lock, so an entry cannot be refilled from a conflicting data snapshot. The API reports hits and the count of evictions.

The store owns its SQLite tables and all application writes must use this API. It targets small reusable query windows. Disk quota, cache replacement policies and general SQL dependency inference are outside the baseline. The tests use a real SQLite trigger to make eviction fail and check that the primary mutation rolls back as well. The demo uses synthetic rows and a temporary database.

Python 3.9+ and its standard library. No packages to install.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

```text
evicted=2 old=Page(rows=(), hit=False) new=Page(rows=(('ticket', 5, 'moved'),), hit=False) unrelated=Page(rows=(), hit=True)
```

## Fixed-view range exports and offline edge mirrors

`RangeStore.export_ranges(windows)` takes one committed snapshot of one to
sixteen half-open rank windows and returns a `RangeExport`. Overlapping windows
merge, adjacent windows stay separate so real gaps survive, and windows with no
rows remain as coverage promises. The snapshot is copied into a private
on-disk store inside the export, so the source database keeps accepting
commits from other connections while the export stays open and no exported
body bytes are held in Python memory. At most two exports stay open per
process; `close()` is idempotent.

```python
from range_cache import RangeStore

store = RangeStore('source.sqlite3')
export = store.export_ranges([(0, 10), (20, 30)])
manifest = export.manifest            # RangeManifest(id, windows, rows)
body = export.read_body(manifest.rows[0][2])   # bytes, by manifest digest
export.read_body('unknown-digest')    # KeyError
export.close()                        # manifest still readable; read_body -> ValueError
```

`RangeMirror(path, max_body_bytes=...)` is an offline edge node living in its
own state directory. It holds one active manifest plus at most one
unpublished manifest. Bodies shared with the active version (by SHA-256
digest) are reused rather than re-transmitted, and admission is rejected up
front with `MirrorCapacityError` when the retained and required bodies cannot
coexist inside the quota. Until `publish()` commits, every `query()` keeps
serving the old active version; the switch is one durable transaction, so a
process exit during publish leaves either the complete old or the complete
new version, never a mix.

```python
from range_cache import MirrorCapacityError, OutsideCoverage, RangeMirror

edge = RangeMirror('edge-state', max_body_bytes=2 * 1024 * 1024)
try:
    missing = edge.begin(manifest, expected_active=edge.active_id)
except MirrorCapacityError:
    raise   # old active version stays fully readable; no pending state
for digest in missing:
    edge.accept_body(manifest.id, digest, export.read_body(digest))
edge.publish(manifest.id)              # atomic switch, returns the active id

edge.query(0, 10)                       # rows fully inside a covered window
edge.query(20, 30)                      # () for a covered, empty window
try:
    edge.query(10, 20)                 # crosses a real coverage gap
except OutsideCoverage:
    pass
edge.cancel(manifest.id)               # abandon a pending fill; active version survives
```

Reopening the same directory resumes any unfinished manifest and keeps the
same quota. Re-accepting an already stored digest returns `False`; unknown
ids, foreign digests, wrong lengths, wrong digests and invalid UTF-8 raise
`ValueError` without touching stored progress.

```sh
.venv/bin/python -B -m unittest -v test_range_cache test_range_mirror
```

The mirror tests use `mirror_worker.py` as a separate-process entry point for
receiving a body and for injecting an exit inside the real `publish()` call
(before or after its durable commit), proving crash recovery and idempotent
retry from the actual API.

## Resumable range-scan paging with a history quota

Opening a store with `RangeStore(path, max_history_bytes=N)` enables durable,
resumable range scans. `N` is an integer from `0` to `16 MiB`; the choice is
saved in the source database, so a later reopen either omits the keyword (the
saved quota is reused) or passes the identical value. Passing a different value
raises `ValueError`, and a store that never configured paging keeps rejecting
the scan entry points. At most two scans may be registered at once.

`start_scan(scan_id, start, stop, *, page_size)` freezes one committed view of
the half-open rank interval, ordered by `(rank, key)`. `scan_page` returns at
most `page_size` rows as `(token, rows)`; one page at most is outstanding per
scan and the same `(token, rows)` is redelivered, including from another
process after reopening, until that token is acknowledged. `ack_scan` returns
`True` when it advances, `False` when the most recently acknowledged token is
re-sent, and raises `ValueError` for any other token. A scan must be closed
with `close_scan` even after it is exhausted.

Writes keep working while scans are open. Only bodies that some scan still
depends on and that no current primary record carries spend the history quota;
identical bytes needed by several keys or both scans count once. A write that
would overflow the quota raises `ScanHistoryFull` (with `required_bytes` and
`max_history_bytes`) and rolls back completely: primary records, the hot cache,
scan cursors and the redeliverable page all stay as they were.

```python
from range_cache import RangeStore, ScanHistoryFull

store = RangeStore('source.sqlite3', max_history_bytes=4096)
store.put('a', 5, 'apple')
store.put('b', 6, 'plum')

store.start_scan('indexer', 0, 10, page_size=100)
while True:
    page = store.scan_page('indexer')
    if page is None:          # the fixed view is fully consumed
        break
    token, rows = page        # redelivered verbatim until acknowledged
    process(rows)             # application work, possibly in another process
    store.ack_scan('indexer', token)   # durable cursor advance, returns True
store.close_scan('indexer')   # frees the registration slot and dependencies

# Re-sending the last acknowledged token is a safe no-op (returns False);
# any other token raises ValueError. Reopening the same directory and calling
# scan_page before ack redelivers the identical token and rows.

try:
    store.put('b', 20, 'new-body')
except ScanHistoryFull as full:
    full.required_bytes       # bytes the scan views would have to retain
    full.max_history_bytes    # the configured quota; nothing was changed
    retry_later()             # confirm some pages first, then retry the write
```

A scan view holds at most 4,096 rows, keys at most 256 UTF-8 bytes, one body at
most 640 KiB and at most 16 MiB of bodies counted per distinct body; exceeding
any limit raises `ValueError` without consuming a scan slot. The frozen view
stores row metadata and body digests, not the bytes themselves: bodies are
copied into the history store only when a committed write actually removes the
last primary copy that a scan still needs, so opening two scans over a large
live table adds negligible directory size. Paging scans do not use the
fixed-view export slots, and `export_ranges` views never count against the
history quota.

```sh
.venv/bin/python -B -m unittest -v test_scan_paging
```

`scan_worker.py` is the separate-process entry point used by those tests to
take and redeliver pages, acknowledge tokens, perform writes, and inject a real
failure inside a write transaction, proving that an unsuccessful write leaves
the primary records, hot cache and redeliverable pages intact after reopen.

## Bounded prime slots and real-time prefix reads under a source budget

`prime_prefix(slot, start, stop)` warms one committed view of a half-open rank
window (at most 4,096 integer ranks wide) into one of eight durable slots. The
view covers every rank of the window, including ranks that hold no row, so a
slot can later prove both rows and emptiness. A window holds at most 512 rows,
keys at most 256 UTF-8 bytes, one body at most 640 KiB and at most 2 MiB of
bodies counted per row. Reusing a slot replaces its whole window atomically; on
failure the previous slot is untouched, and slots survive reopening the store.
Different slots may overlap; an overlapping rank is delivered only once.

A successful `put` or `delete` removes prime coverage for the affected old and
new ranks in every slot, inside the same transaction as the primary mutation,
the legacy whole-window eviction and the scan constraints; every other rank of
every slot stays valid. A same-rank body rewrite only loses that one rank, and
a write that changes nothing keeps all coverage.

`query_prefix(start, stop, *, limit, max_origin_rows, before_origin=None)`
returns a `PrefixResult(rows, has_more, origin_rows)` with the first `limit`
rows ordered by `(rank, key)`. Fully covered ranks are served without reading
the primary records; uncovered ranks are probed from the source and every
fetched row is billed, including rows used only to prove `has_more` and rows
discarded after a concurrent retry. Proving that a segment holds no source row
costs no row fee. When the budget cannot settle the whole result, the call
raises `PrefixBudgetExceeded` (carrying the billed `origin_rows`) instead of
returning a partial-looking answer; `PrefixBusy` is raised when concurrent
commits keep invalidating the selected view. Prefix reads never prime a slot
or warm the legacy window cache.

```python
from range_cache import PrefixBudgetExceeded, RangeStore

store = RangeStore('source.sqlite3')
store.put('a', 4, 'old-a')
store.put('b', 6, 'bee')

store.prime_prefix(0, 0, 10)          # -> 2 rows cached, gap ranks proven empty
result = store.query_prefix(0, 20, limit=1, max_origin_rows=0)
result.rows                           # (('a', 4, 'old-a'),)
result.has_more                       # True, a later covered/proven row exists
result.origin_rows                    # 0, the primary table was never read

store.put('a', 11, 'new-a')           # ranks 4 and 11 lose prime coverage
try:
    store.query_prefix(0, 20, limit=1, max_origin_rows=0)
except PrefixBudgetExceeded as exceeded:
    exceeded.origin_rows              # 0: no source row was fetched
    result = store.query_prefix(0, 20, limit=1, max_origin_rows=4)

result.rows                           # (('b', 6, 'bee'),)
result.has_more                       # True
result.origin_rows                    # billed source rows for this call
```

`before_origin(start, stop)`, when given, is invoked once per selected view
just before the first source probe of that view, with the half-open interval
about to be probed. No read transaction or lock is held during the callback, so
it may commit a write through another connection and wait for that commit; the
prefix read then either keeps its still-valid committed view or reselects a
fresh one. A callback exception propagates unchanged.

```sh
.venv/bin/python -B -m unittest -v test_prefix_reads
```

`prefix_worker.py` is the separate-process entry point used by those tests to
commit a record move from inside a `before_origin` callback, proving that one
concurrent write completes while the read stays consistent with a single
committed view and bills only the rows it actually fetched.

## Checked range previews with atomic patch application

Maintainers often inspect one range of rows and then prepare a batch of
revisions for exactly that data, for example swapping the bodies two keys
reference and moving one of them to a new rank. `preview_patch(start, stop)`
returns a `PatchPreview(token, rows)` whose `rows` are every complete
`(key, rank, value)` tuple of one committed view ordered by `(rank, key)`;
empty intervals are valid. The endpoints are increasing signed 64-bit
integers (booleans rejected) and the interval is half-open. One check covers
at most 1,024 rows and 8 MiB of UTF-8 bodies; identical bodies found in
several rows are billed per row. Each row's key is limited to 256 UTF-8 bytes
and its body to 640 KiB. Crossing any limit raises `ValueError` without
issuing a ticket.

The returned `token` is an opaque non-empty string bound to that database
file: reopening the store keeps the ticket usable, but any other database
rejects it. A database retains at most two tickets — completed but unclosed
ones count too — and a still-valid ticket interval may not overlap a new one
(adjacent intervals are fine). Full slots or a valid overlap raise
`PatchBusy`. `close_patch(token)` releases either kind and returns `None`;
unknown, already-closed or foreign tokens raise `ValueError`. Checking a
range and closing a ticket neither warms the query cache nor spends any
prefix-scan budget, and no transaction or lock survives the call, so the
maintainer can decide offline while other services keep writing.

Any ordinary `put` or `delete` that actually changes a row whose old or new
rank falls inside a still-valid checked interval competes with it, including
an insert into a rank that held no row. This implementation resolves the
race by refusing the competing write: it raises `PatchReserved` from inside
the same commit transaction as the mutation, so the original rows, the scan
state and the cache are untouched. Unrelated writes outside the interval, a
write that changes nothing, and a rolled-back write leave the ticket valid.
Because an already-invalidated ticket is never revived — even if another
write later restores exactly the same content — a ticket is a one-shot
decision about a committed state. Existing and reopened `RangeStore`
instances all enforce this through the same transaction.

`apply_patch(token, edits)` commits one batch for a valid ticket. `edits`
holds 1 to 16 tuples, either `('put', key, rank, value)` or `('delete', key)`;
keys must be unique non-empty text, each body is limited to 640 KiB, all
`put` bodies together to 4 MiB, and every `put` rank must lie inside the
checked interval. Primary keys are unique across the whole store, so any
existing key that already sits outside the checked range is refused for both
operations; deleting a key absent from the whole store is a legal no-op.
Input format and ticket identity are checked first, then conflict state, and
only a valid unapplied ticket proceeds to the current-record scope check.
Illegal input, edits outside the range or a ticket issued by another database
raise `ValueError`; a ticket invalidated by a competing write raises
`PatchConflict`.

History quota is judged on the whole batch's final surviving primary rows
plus the bodies registered scans still need, never by applying edits one
at a time: a body swap keeps both bodies live and must not be rejected just
because sequential application would briefly archive one. Missing bodies
still needed by a scan are retained once per distinct UTF-8 digest, and an
overflow raises `ScanHistoryFull` with accurate `required_bytes` and the
configured quota. A same-rank body replacement counts as a real change. Success
evicts legacy cache windows by every actually changed old and new rank,
invalidates those ranks' prime coverage, and returns the number of distinct
evicted windows; other cached windows and uninvolved prime ranks survive. A
legal batch with no actual change still completes the ticket, returns `0` and
keeps every cache entry and prime rank. All of it — primary rows, retained
scan bodies, cache eviction, prime invalidation and ticket completion —
commits or rolls back as one SQLite transaction. Re-sending an identical
batch (the order of the list does not matter) returns the original eviction
count and confirms the original commit without re-executing it; different
edits through the same completed ticket raise `ValueError`. A failed range or
conflict check, a quota overflow or a failed SQLite write never consumes the
ticket, so the same preview and edits can be retried.

The standby-target `preview_patch` never reads primary rows and raises
`HandoffOwnershipError(state='standby')`; a standby target and a sealed
source refuse to apply revisions (`state='standby'` or `'sealed'`). Tickets
belong to the original database file and do not travel with a handoff.
Ordinary `query`, scans, exports, mirrors and write-ownership handoff keep
working unchanged. New exceptions are exported from `range_cache`.

```python
from range_cache import PatchConflict, PatchReserved, RangeStore

store = RangeStore('source.sqlite3', max_history_bytes=1024)
store.put('a', 1, 'apple')
store.put('b', 2, 'plum')
store.put('z', 30, 'outside')
store.query(0, 10)                     # warm the legacy window cache

preview = store.preview_patch(0, 10)
preview.rows                  # (('a', 1, 'apple'), ('b', 2, 'plum'))

try:
    store.put('phantom', 6, 'temp')    # competing insert inside the range
except PatchReserved:
    pass                               # refused; preview.token is still valid

store.put('z', 30, 'moved-on')         # outside the range, commits normally

evicted = store.apply_patch(preview.token,
                            [('put', 'a', 4, 'plum'), ('put', 'b', 2, 'apple')])
evicted                                # 1 or more distinct cached windows
store.query(0, 10).rows                # (('b', 2, 'apple'), ('a', 4, 'plum'))
# An identical resend returns the same eviction count; different edits
# through the completed ticket raise ValueError.
store.close_patch(preview.token)
```

A batch that would strand a body still needed by a registered scan raises
`ScanHistoryFull` (with `required_bytes` and `max_history_bytes`) instead, and
the ticket survives that rejection for a corrected retry. A competing write
that wins the race instead leaves the ticket permanently invalid: the next
`apply_patch` raises `PatchConflict`, even after another write restores the
original rows. Check a fresh preview in that case.

```sh
python3 -B patch_demo.py
python3 -B -m unittest -v test_range_patch
```

`patch_worker.py` is the separate-process entry point used by the tests to
preview and close tickets, run competing writes, apply batches, inject a
failure inside the real commit (raising after the primary rows are written but
before COMMIT), and exit the process from that same seam. That proves a
reopened store sees the complete pre-swap data, hot windows, prime coverage
and pending scan page, and that the same ticket then completes the batch
normally.

## Migrating write ownership between two SQLite files

`RangeHandoff(source_path, target_path)` hands a live `RangeStore` from one
SQLite file to a new, initially absent file on the same local file system. The
old callers keep using the same `put`/`delete` calls: the source stays writable
after the initial copy, loses ownership exactly at the durable seal, and the
target becomes the single writable store only after an explicit activation
that needs no access to the source at all.

- `prepare(handoff_id)` copies one committed view of every primary record into
  the target, which is created as a `standby`. The source keeps accepting
  normal writes; the standby rejects `put`/`delete` and every primary-data read
  (`query`, `query_prefix`, `prime_prefix`, `export_ranges`, `start_scan`) with
  `HandoffOwnershipError(state='standby')`. Re-sending the same id and paths is
  a safe no-op that never replaces the copy or erases confirmed source writes;
  a pre-existing unrelated target file or any mismatched registration raises
  `ValueError` and nothing is overwritten.
- `seal(handoff_id, *, before_ready=None)` revokes the source permanently and
  durably qualifies the target, without activating it. It never re-copies the
  prepared database: only bodies missing from the prepared target move, and
  bytes read from the source side during one attempt are metered and capped at
  1 MiB (`SealReceipt.transferred_body_bytes`; bodies already on the target are
  not billed, and repeated reads of the same body bill repeatedly). Rewrites,
  rank moves, inserts and deletes since `prepare` are all reflected; rolled-back
  writes never appear. Re-sending a completed seal returns the original receipt.
- `RangeStore(target_path).activate_handoff(handoff_id)` runs against the
  target file alone, so the source may already be gone. A target without a
  sealed qualification raises `HandoffNotReady`; a wrong id or a non-target
  file raises `ValueError`. Only primary records migrate: the target starts as
  a cold store with no cache, prime slots, scan progress or quota settings.

Ownership is enforced inside the same write transaction as the mutation and is
re-loaded on reopen, so a sealed source and a standby target reject every
`put`/`delete` (even no-op ones) with `HandoffOwnershipError` carrying
`state='sealed'` or `state='standby'`. The two stores are never writable at the
same time; during a seal they may briefly both refuse writes.

`before_ready` is an optional zero-argument test callback invoked once per
attempt, after durable storage has been modified but while the target is still
not activatable. A process that exits there leaves a recoverable state: a
reopened target still raises `HandoffNotReady`, the source is either still
writable or already sealed, and retrying `seal` from another process finishes
the handoff without recopying the whole database.

```python
from range_cache import (HandoffNotReady, HandoffOwnershipError,
                         RangeHandoff, RangeStore)

source_store = RangeStore('source.sqlite3')
source_store.put('a', 4, 'old-a')
source_store.put('b', 6, 'bee')

handoff = RangeHandoff('source.sqlite3', 'target.sqlite3')
handoff.prepare('move-1')                 # full copy; source stays writable
source_store.put('a', 11, 'new-a')        # confirmed write after the copy
source_store.delete('b')

# A crash inside before_ready leaves the target non-activatable; reopening and
# re-calling seal with the same id completes the handoff, and a second call
# returns the same receipt without re-importing.
receipt = handoff.seal('move-1')          # SealReceipt('move-1', transferred=...)
assert handoff.seal('move-1') == receipt

try:
    RangeStore('source.sqlite3').put('late', 12, 'late')
except HandoffOwnershipError as exc:
    exc.state                             # 'sealed'

# The source file can now be removed entirely.
target = RangeStore('target.sqlite3')
target.activate_handoff('move-1')         # returns 'move-1'; source not needed
target.query(0, 20).rows                  # (('a', 11, 'new-a'),)
```

A complete, runnable walkthrough (including a simulated `before_ready` crash,
the retry, taking the source offline and activating from the target alone) is
in `handoff_demo.py`; `handoff_worker.py` is the separate-process entry point
used by the tests to run seals, hard-exit inside the real crash windows and
drive cross-process writes, activation and ownership checks.

```sh
.venv/bin/python -B handoff_demo.py
.venv/bin/python -B -m unittest -v test_range_handoff
```



## Sharded range store with atomic cross-shard writes and consistent reads

`ShardedRangeStore.create(path, shards)` creates a sharded library inside an
existing, empty directory using two or three distinct shard names of one to
sixteen ASCII lowercase letters; the shard set is fixed afterwards and
`ShardedRangeStore(path)` reopens an existing one. Creating into a non-empty
directory or with an invalid configuration raises `ValueError` and never
overwrites an existing library. Each shard is an independent SQLite file,
`path/<shard>.sqlite3`, on the same machine and file system; a small
`coordinator.sqlite3` in the same directory holds the fixed shard set,
per-shard commit generations, open-client bookkeeping and the durable record
of every cross-shard batch. Ordinary standalone `RangeStore` files keep
working unchanged.

Keys are `<shard>/<id>` text with exactly one slash, a non-empty UTF-8 id and
a total length of at most 256 bytes; the prefix fixes the shard, so changing a
rank never moves the key between files. Ranks and range endpoints are signed
64-bit integers (booleans rejected); bodies are UTF-8 text whose lines are at
most 640 KiB.

`apply(edits, *, before_publish=None)` takes one to sixteen `('put', key,
rank, value)` or `('delete', key)` tuples with unique keys and at most 4 MiB
of put bodies; deleting an absent key or rewriting identical rank and body is
a legal no-op. All validation precedes any storage change, so an illegal
batch (including an unknown key prefix) makes zero modifications. Each shard
slice is staged inside its own write transaction, so the primary rows and the
shard's hot window cache stay unchanged and invisible until the publish
point; an unrelated third shard is never locked and can still commit whole
batches. The coordinator durably records the publish decision before any
shard transaction commits, and each shard then commits its primary mutation
and its legacy cache eviction together. The return value is
`{shard: evicted}` for every shard the batch mentions, counting the distinct
local cache windows actually evicted using the same old/new rank membership
rules as `RangeStore`. A failure rolls back every staged shard and drops no
hot cache; operating-system or SQLite write failures propagate rather than
being reported as success.

`before_publish()` is called once, without arguments, only for a batch with
real modifications, after every affected shard's database write has happened
but while the batch is still invisible. It may launch an independent process
and wait for that process to commit an `apply` that only touches an unrelated
third shard; that commit succeeds before the callback returns. A callback
exception propagates and the current batch is never published. Exiting the
process directly inside the callback needs no caller cleanup: on the next
open the abandoned staging batch is rolled back (the staged shard
transactions never committed, so the old primary records and hot caches
survive), while the third shard's confirmed commit stays visible. An exit
after the durable publish decision is instead completed on reopen, so a
decided batch can never stay half-applied. Only batches whose owning process
is dead are reconciled, so a live in-flight batch is never disturbed.

Two read paths are offered. `query_shard(shard, start, stop)` reads one shard
through its own legacy cache and returns the same `Page(rows, hit)` as
`RangeStore.query`, caching windows with rows and empty windows alike;
windows a later committed batch actually touches go cold, untouched windows
keep hitting. `query(start, stop, *, after_first_read=None)` is the
scheduler's whole-library read: it returns `(key, rank, value)` tuples from a
half-open interval, sorted by `(rank, key)` with full `<shard>/<id>` keys,
and never warms or evicts the per-shard caches. Each shard is read under a
plain snapshot transaction while per-shard commit generations pin all slices
to one committed state, so the result is always a state that really existed;
a commit landing mid-read simply reselects a complete view. The optional
`after_first_read(shard)` runs once after the first shard's candidate rows are
obtained, with no lock held, so it may wait for another process's cross-shard
`apply`; a single concurrent commit always still yields a complete old or new
view, while sustained contention may raise the public `ShardReadBusy` rather
than return a partial or mixed result.

A missing shard file is never treated as an empty shard and no replacement
database is created. Accessing that shard through `query_shard` or `apply`, or
requesting the whole library through `query`, raises the public
`ShardUnavailable`, whose `shard` attribute names the missing shard; a batch
that mentions it publishes nothing, including its legal edits on other
shards. With the metadata intact and only another shard missing, reads and
writes limited to the complete shards keep working, and restoring the file
exposes its original data again through the public entry points. At most four
processes may hold a library open with operations in flight, and each sharded
library retains at most 64 batch calls.

```python
from range_cache import ShardReadBusy, ShardUnavailable, ShardedRangeStore

store = ShardedRangeStore.create('ranges', ['east', 'north', 'west'])
store.apply([('put', 'east/a', 2, 'ea-old')])
store.apply([('put', 'west/b', 5, 'wb-old')])

# An atomic cross-shard batch; an unrelated shard may commit from inside the
# callback, even from a separate process.
def before_publish():
    other = ShardedRangeStore('ranges')
    other.apply([('put', 'north/n', 4, 'nn-live')])
    other.close()

store.apply([('put', 'east/a', 6, 'ea-new'),
             ('put', 'west/b', 1, 'wb-new')],
            before_publish=before_publish)

store.query_shard('east', 0, 8)          # Page with per-shard cache semantics
store.query(0, 8)                        # one consistent whole-library view

def after_first_read(shard):
    ...                                  # wait for a concurrent cross-shard apply
try:
    store.query(0, 8, after_first_read=after_first_read)
except ShardReadBusy:
    ...                                  # sustained contention only; retry later

try:
    store.query(0, 8)                    # after west.sqlite3 was moved away
except ShardUnavailable as unavailable:
    unavailable.shard                    # 'west'; east/north stay usable
```

```sh
python3 -B shard_demo.py
python3 -B shard_acceptance.py
python3 -B -m unittest -v test_sharded_store
```

`shard_worker.py` is the separate-process entry point used by the tests: it
commits batches through the real `apply` entry point, hard-exits inside
`before_publish` (after launching and waiting on a real third-shard commit)
or after the durable publish decision, holds a batch unpublished while a
global read runs, and reports `ShardUnavailable`/`ShardReadBusy`
structurally. The full project suite (`python3 -B -m unittest`) covers the new
sharded tests together with every pre-existing `RangeStore` regression.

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


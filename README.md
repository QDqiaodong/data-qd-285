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

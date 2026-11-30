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

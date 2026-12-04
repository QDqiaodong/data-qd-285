"""Runnable walkthrough of the sharded range store.

    python3 -B shard_demo.py

It creates a three-shard store, commits an atomic cross-shard batch (with an
unrelated third-shard commit happening inside before_publish), demonstrates
both read paths and their cache rules, then simulates a missing shard and
shows how ShardUnavailable keeps the surviving shards usable.
"""
import os
import tempfile
from pathlib import Path

from range_cache import ShardUnavailable, ShardedRangeStore


def main():
    with tempfile.TemporaryDirectory() as tmp:
        print('1) create east/north/west in', tmp)
        store = ShardedRangeStore.create(tmp, ['east', 'north', 'west'])
        store.apply([('put', 'east/a', 2, 'ea-old')])
        store.apply([('put', 'west/b', 5, 'wb-old')])
        store.apply([('put', 'north/n', 4, 'nn-old')])

        print('2) warm per-shard windows through query_shard')
        for window in ((0, 4), (4, 8)):
            page = store.query_shard('east', *window)
            assert not page.hit and store.query_shard('east', *window).hit

        print('3) atomic cross-shard apply; an unrelated shard commits inside '
              'before_publish')

        def before_publish():
            # A second instance may commit a batch that only touches a shard
            # the outer batch never locks.
            other = ShardedRangeStore(tmp)
            other.apply([('put', 'north/x', 3, 'third-shard')])
            other.close()

        evicted = store.apply(
            [('put', 'east/a', 6, 'ea-new'), ('put', 'west/b', 1, 'wb-new')],
            before_publish=before_publish)
        print('   eviction map:', evicted)

        print('4) per-shard read (cached Page semantics)')
        print('   east [0,8):', store.query_shard('east', 0, 8).rows)
        print('   west [0,8):', store.query_shard('west', 0, 8).rows)

        print('5) consistent global read ordered by (rank, key)')
        for row in store.query(0, 8):
            print('   ', row)

        print('6) simulate a missing shard file')
        west_path = Path(tmp) / 'west.sqlite3'
        held = Path(tmp) / 'west.held'
        os.rename(west_path, held)
        try:
            store.query(0, 8)
        except ShardUnavailable as exc:
            print('   global read reported missing shard:', exc.shard)
        try:
            store.query_shard('west', 0, 8)
        except ShardUnavailable as exc:
            print('   direct shard read reported missing shard:', exc.shard)
        # A surviving shard keeps serving reads and writes.
        print('   north still readable:', store.query_shard('north', 0, 8).rows)
        store.apply([('put', 'north/y', 7, 'still-writable')])
        print('   north still writable:', store.query_shard('north', 0, 8).rows)

        os.rename(held, west_path)
        print('7) after restoring the file, the original data is back '
              '(no empty database was created)')
        for row in store.query(0, 8):
            print('   ', row)
        store.close()


if __name__ == '__main__':
    main()

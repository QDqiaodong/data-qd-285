"""Subprocess entry point for the bounded prefix-read acceptance tests.

Usage:
  python3 -I prefix_worker.py move <db> <key> <old_rank> <new_rank> <body>

Commits one record move through the public RangeStore.put entry point and
prints one JSON object. A non-zero exit marks failure. The parent prefix read
invokes this from inside its before_origin callback and waits for exit, so the
move is durably committed while no prefix read transaction is held open.
"""
import json
import os
import sys

# This file lives in the trusted code directory; -I omits it from sys.path, so
# add it explicitly. The store path arrives only as an argument.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from range_cache import RangeStore


def main(argv):
    if len(argv) != 7 or argv[1] != 'move':
        print(__doc__, file=sys.stderr)
        return 1
    db_path, key = argv[2], argv[3]
    old_rank, new_rank = int(argv[4]), int(argv[5])
    body = argv[6]
    store = RangeStore(db_path)
    before = store.query(old_rank, old_rank + 1).rows
    evicted = store.put(key, new_rank, body)
    print(json.dumps({'evicted': evicted,
                      'before': before,
                      'after': store.query(new_rank, new_rank + 1).rows}))
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv))

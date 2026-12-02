"""Subprocess entry points for resumable scan paging acceptance tests.

Usage:
  python3 -I scan_worker.py page      <db> <quota> <scan_id> <start> <stop> <page_size>
  python3 -I scan_worker.py redeliver <db> <quota> <scan_id>
  python3 -I scan_worker.py ack       <db> <quota> <scan_id> <token>
  python3 -I scan_worker.py put       <db> <quota> <key> <rank> <value>
  python3 -I scan_worker.py faultput  <db> <quota> <key> <rank> <value>

"faultput" installs a real failure hook inside the write transaction (after
the primary mutation, before COMMIT) and attempts the put, proving that an
unsuccessful write rolls the whole store back to its pre-write state.
All output is one JSON object on stdout; non-zero exit marks failure.
"""
import json
import os
import sys

# This file lives in the trusted code directory; -I omits it from sys.path, so
# add it explicitly. Store paths arrive only as arguments.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from range_cache import RangeStore, ScanHistoryFull


def main(argv):
    if len(argv) < 5:
        print(__doc__, file=sys.stderr)
        return 1
    command = argv[1]
    db_path = argv[2]
    quota = int(argv[3])
    store = RangeStore(db_path, max_history_bytes=quota)

    if command == 'page':
        scan_id, start, stop, page_size = argv[4], int(argv[5]), int(argv[6]), int(argv[7])
        store.start_scan(scan_id, start, stop, page_size=page_size)
        result = store.scan_page(scan_id)
        if result is None:
            print(json.dumps({'exhausted': True}))
        else:
            token, rows = result
            print(json.dumps({'exhausted': False, 'token': token, 'rows': rows}))
        return 0

    if command == 'redeliver':
        result = store.scan_page(argv[4])
        if result is None:
            print(json.dumps({'exhausted': True}))
        else:
            token, rows = result
            print(json.dumps({'exhausted': False, 'token': token, 'rows': rows}))
        return 0

    if command == 'ack':
        scan_id, token = argv[4], argv[5]
        print(json.dumps({'advanced': store.ack_scan(scan_id, token)}))
        return 0

    if command == 'put':
        key, rank, value = argv[4], int(argv[5]), argv[6]
        try:
            evicted = store.put(key, rank, value)
        except ScanHistoryFull as exc:
            print(json.dumps({'full': True, 'required_bytes': exc.required_bytes,
                              'max_history_bytes': exc.max_history_bytes}))
        else:
            print(json.dumps({'full': False, 'evicted': evicted}))
        return 0

    if command == 'faultput':
        key, rank, value = argv[4], int(argv[5]), argv[6]

        def fault(stage):
            if stage == 'before_commit':
                raise RuntimeError('injected write failure')

        store.fault = fault
        try:
            store.put(key, rank, value)
        except RuntimeError as exc:
            print(json.dumps({'fault': True, 'error': str(exc)}))
            return 0
        print(json.dumps({'fault': False}), file=sys.stderr)
        return 1

    print('unknown command: %s' % command, file=sys.stderr)
    return 1


if __name__ == '__main__':
    sys.exit(main(sys.argv))

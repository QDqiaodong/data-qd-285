"""Subprocess entry points for checked-patch acceptance tests.

Usage:
  python3 -I patch_worker.py preview  <db> <start> <stop>
  python3 -I patch_worker.py close    <db> <token>
  python3 -I patch_worker.py put      <db> <key> <rank> <value>
  python3 -I patch_worker.py delete   <db> <key>
  python3 -I patch_worker.py apply    <db> <quota-or-dash> <token> <edits-json>
  python3 -I patch_worker.py apply-crash <db> <quota> <token> <edits-json>

Every command prints one JSON object on stdout and exits zero; expected
conflicts, reservations, quota and value errors are reported structurally.
"apply" wires `RangeStore.fault` to raise after the batch's primary rows have
been written but before the transaction commits, proving the whole commit
rolls back; "apply-crash" instead exits the process from that same real seam.
"""
import json
import os
import sys

# This file lives in the trusted code directory; -I omits it from sys.path, so
# add it explicitly. Store paths arrive only as arguments.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from range_cache import (PatchConflict, PatchReserved, RangeStore,
                         ScanHistoryFull)


def _describe(exc):
    if isinstance(exc, PatchConflict):
        return {'patch_conflict': True}
    if isinstance(exc, PatchReserved):
        return {'patch_reserved': True}
    if isinstance(exc, ScanHistoryFull):
        return {'full': True, 'required_bytes': exc.required_bytes,
                'max_history_bytes': exc.max_history_bytes}
    return {'value_error': str(exc)}


def _open(db_path, quota):
    if quota is None:
        return RangeStore(db_path)
    return RangeStore(db_path, max_history_bytes=quota)


def main(argv):
    if len(argv) < 3:
        print(__doc__, file=sys.stderr)
        return 1
    command, db_path = argv[1], argv[2]

    if command == 'preview':
        start, stop = int(argv[3]), int(argv[4])
        try:
            preview = RangeStore(db_path).preview_patch(start, stop)
        except Exception as exc:  # noqa: BLE001 - structured worker report
            print(json.dumps(_describe(exc)))
        else:
            print(json.dumps({'token': preview.token,
                              'rows': [list(row) for row in preview.rows]}))
        return 0

    if command == 'close':
        try:
            RangeStore(db_path).close_patch(argv[3])
        except Exception as exc:  # noqa: BLE001
            print(json.dumps(_describe(exc)))
        else:
            print(json.dumps({'closed': True}))
        return 0

    if command in ('apply', 'apply-crash'):
        quota = None if argv[3] == '-' else int(argv[3])
        token, edits = argv[4], json.loads(argv[5])
        store = _open(db_path, quota)
        if command == 'apply-crash':
            def crash(stage):
                if stage == 'before_commit':
                    # Primary rows, digests, retained bodies and the ticket
                    # update are written but uncommitted; abandoning the
                    # process rolls the whole transaction back.
                    os._exit(3)
            store.fault = crash
        else:
            def fail(stage):
                if stage == 'before_commit':
                    raise RuntimeError('injected patch failure')
            store.fault = fail
        try:
            print(json.dumps({'evicted': store.apply_patch(token, edits)}))
        except Exception as exc:  # noqa: BLE001
            print(json.dumps(_describe(exc)))
        return 0

    store = RangeStore(db_path)
    if command == 'put':
        key, rank, value = argv[3], int(argv[4]), argv[5]
        try:
            print(json.dumps({'ok': True, 'evicted': store.put(key, rank, value)}))
        except Exception as exc:  # noqa: BLE001
            print(json.dumps(_describe(exc)))
        return 0
    if command == 'delete':
        try:
            print(json.dumps({'ok': True, 'evicted': store.delete(argv[3])}))
        except Exception as exc:  # noqa: BLE001
            print(json.dumps(_describe(exc)))
        return 0
    print('unknown command: %s' % command, file=sys.stderr)
    return 1


if __name__ == '__main__':
    sys.exit(main(sys.argv))

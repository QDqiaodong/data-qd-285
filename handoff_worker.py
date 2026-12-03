"""Subprocess entry points for write-ownership handoff acceptance tests.

Usage:
  python3 -I handoff_worker.py seal        <source> <target> <handoff_id>
  python3 -I handoff_worker.py seal-crash  <source> <target> <handoff_id>
  python3 -I handoff_worker.py seal-crash2 <source> <target> <handoff_id>
  python3 -I handoff_worker.py activate    <db> <handoff_id>
  python3 -I handoff_worker.py put         <db> <key> <rank> <value>
  python3 -I handoff_worker.py delete      <db> <key>
  python3 -I handoff_worker.py query       <db> <start> <stop>

"seal-crash" exits the process with code 2 from inside the real seal() call,
in the before_ready window: after the attempt has already modified durable
storage but before the target has any activatable qualification.
"seal-crash2" exits after the source flip is durable but before the target is
qualified, exercising the other half of the recovery contract. Every other
command prints one JSON object on stdout and exits zero; ownership and
not-ready errors are reported as structured results rather than failures.
"""
import json
import os
import sys

# This file lives in the trusted code directory; -I omits it from sys.path, so
# add it explicitly. Database paths arrive only as arguments.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from range_cache import (HandoffNotReady, HandoffOwnershipError, RangeHandoff,
                         RangeStore)


def main(argv):
    if len(argv) < 2:
        print(__doc__, file=sys.stderr)
        return 1
    command = argv[1]

    if command in ('seal', 'seal-crash', 'seal-crash2'):
        source, target, handoff_id = argv[2], argv[3], argv[4]
        handoff = RangeHandoff(source, target)
        if command == 'seal-crash':
            def before_ready():
                # Hard exit while still inside seal(): stage A's target-side
                # changes are durable, but the target is not yet qualified and
                # the source may still hold write ownership.
                os._exit(2)
            handoff.seal(handoff_id, before_ready=before_ready)
            print(json.dumps({'returned': True}), file=sys.stderr)
            return 1
        if command == 'seal-crash2':
            def fault(stage):
                if stage == 'after_source_seal':
                    # The source sealed-state flip is already durable; the
                    # target connection still holds an uncommitted standby
                    # transaction that the process abandonment rolls back.
                    os._exit(2)
            handoff.fault = fault
            handoff.seal(handoff_id)
            print(json.dumps({'returned': True}), file=sys.stderr)
            return 1
        receipt = handoff.seal(handoff_id)
        print(json.dumps({'handoff_id': receipt.handoff_id,
                          'transferred_body_bytes': receipt.transferred_body_bytes}))
        return 0

    if command == 'activate':
        db_path, handoff_id = argv[2], argv[3]
        store = RangeStore(db_path)
        try:
            result = store.activate_handoff(handoff_id)
        except HandoffNotReady:
            print(json.dumps({'not_ready': True}))
        except ValueError as exc:
            print(json.dumps({'value_error': str(exc)}))
        else:
            print(json.dumps({'activated': result}))
        return 0

    if command == 'put':
        db_path, key, rank, value = argv[2], argv[3], int(argv[4]), argv[5]
        store = RangeStore(db_path)
        try:
            evicted = store.put(key, rank, value)
        except HandoffOwnershipError as exc:
            print(json.dumps({'ownership': exc.state}))
        else:
            print(json.dumps({'ok': True, 'evicted': evicted}))
        return 0

    if command == 'delete':
        db_path, key = argv[2], argv[3]
        store = RangeStore(db_path)
        try:
            evicted = store.delete(key)
        except HandoffOwnershipError as exc:
            print(json.dumps({'ownership': exc.state}))
        else:
            print(json.dumps({'ok': True, 'evicted': evicted}))
        return 0

    if command == 'query':
        db_path, start, stop = argv[2], int(argv[3]), int(argv[4])
        store = RangeStore(db_path)
        try:
            page = store.query(start, stop)
        except HandoffOwnershipError as exc:
            print(json.dumps({'ownership': exc.state}))
        else:
            print(json.dumps({'rows': page.rows, 'hit': page.hit}))
        return 0

    print('unknown command: %s' % command, file=sys.stderr)
    return 1


if __name__ == '__main__':
    sys.exit(main(sys.argv))

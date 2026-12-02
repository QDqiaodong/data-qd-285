"""Subprocess entry points for edge mirror crash/reopen acceptance tests.

Usage:
  python3 -I mirror_worker.py accept <mirror_dir> <quota> <manifest.json> <body.bin>
  python3 -I mirror_worker.py publish <mirror_dir> <quota> <manifest_id> [crash_stage]

crash_stage is "publish_before_commit" or "publish_after_commit": the matching
fault hook calls os._exit(2) while inside the real publish() call, after the
hook has already touched persistent state.
"""
import json
import os
import sys

# This file lives in the trusted code directory; -I omits it from sys.path, so
# add it explicitly. Mirror state/data directories arrive only as arguments.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from range_cache import RangeMirror


def main(argv):
    if len(argv) < 5:
        print(__doc__, file=sys.stderr)
        return 1
    command = argv[1]
    mirror_dir = argv[2]
    quota = int(argv[3])
    mirror = RangeMirror(mirror_dir, max_body_bytes=quota)

    if command == 'accept':
        with open(argv[4], encoding='utf-8') as handle:
            payload = json.load(handle)
        manifest_id = payload['id']
        digest = payload['digest']
        with open(argv[5], 'rb') as handle:
            body = handle.read()
        result = mirror.accept_body(manifest_id, digest, body)
        print('accepted' if result else 'duplicate')
        return 0

    if command == 'publish':
        manifest_id = argv[4]
        if len(argv) > 5:
            stage = argv[5]

            def fault(hit_stage):
                if hit_stage == stage:
                    # Hard exit while still inside publish(). before_commit
                    # fires after the switch's writes but before COMMIT (the
                    # next open rolls back to the old version); after_commit
                    # fires after COMMIT but before publish() returns (the new
                    # version is durably complete).
                    os._exit(2)

            mirror.fault = fault
        print(mirror.publish(manifest_id))
        return 0

    print('unknown command: %s' % command, file=sys.stderr)
    return 1


if __name__ == '__main__':
    sys.exit(main(sys.argv))

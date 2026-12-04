"""Subprocess entry points for the sharded range-store acceptance tests.

Usage:
  python3 -I shard_worker.py apply        <store_dir> <edits-json>
  python3 -I shard_worker.py apply-crash  <store_dir> <edits-json> <signal-file> <third-edits-json>
  python3 -I shard_worker.py publish-crash <store_dir> <edits-json>
  python3 -I shard_worker.py apply-wait   <store_dir> <edits-json> <signal-file>
  python3 -I shard_worker.py query        <store_dir> <start> <stop>
  python3 -I shard_worker.py query-shard  <store_dir> <shard> <start> <stop>

"apply" commits one batch through the public ShardedRangeStore.apply entry
point and prints the eviction map. "apply-crash" performs the same real call
but, from inside before_publish, first runs a separate process that commits
the given third-shard batch through the public apply entry point and waits
for that commit to succeed, then creates the signal file and hard-exits with
code 7. That proves the callback was really reached, that an unrelated shard
can still commit while the cross-shard batch is unpublished, and that no
caller cleanup is needed after the exit.
"apply-wait" blocks inside before_publish until the signal file exists, used
to hold a batch unpublished while another process performs a global read.

Every command prints one JSON object on stdout. Shard availability and busy
errors are reported structurally rather than as process failures.
"""
import json
import os
import subprocess
import sys

# This file lives in the trusted code directory; -I omits it from sys.path, so
# add it explicitly. Store paths arrive only as arguments.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from range_cache import (ShardReadBusy, ShardUnavailable, ShardedRangeStore)


def _describe(exc):
    if isinstance(exc, ShardUnavailable):
        return {'shard_unavailable': True, 'shard': exc.shard}
    if isinstance(exc, ShardReadBusy):
        return {'shard_read_busy': True}
    if isinstance(exc, ValueError):
        return {'value_error': str(exc)}
    return {'error': '%s: %s' % (type(exc).__name__, exc)}


def _edits(payload):
    edits = []
    for edit in json.loads(payload):
        if edit[0] == 'put':
            edits.append(('put', edit[1], int(edit[2]), edit[3]))
        else:
            edits.append(('delete', edit[1]))
    return edits


def main(argv):
    if len(argv) < 3:
        print(__doc__, file=sys.stderr)
        return 1
    command, store_dir = argv[1], argv[2]
    store = ShardedRangeStore(store_dir)

    if command == 'apply':
        try:
            result = store.apply(_edits(argv[3]))
        except Exception as exc:  # noqa: BLE001 - structured worker report
            print(json.dumps(_describe(exc)))
        else:
            print(json.dumps({'evicted': result}))
        return 0

    if command == 'apply-crash':
        signal_file = argv[4]
        third_edits = argv[5]

        def before_publish():
            # A genuinely independent process, launched and waited on from
            # inside the callback, commits a batch that only touches an
            # unrelated third shard. Its locks are not held by this batch.
            helper = subprocess.run(
                [sys.executable, '-I', os.path.abspath(__file__), 'apply',
                 store_dir, third_edits],
                capture_output=True, text=True, timeout=120)
            report = json.loads(helper.stdout)
            if helper.returncode != 0 or 'evicted' not in report:
                print(json.dumps({'third_shard_failed': report,
                                  'stderr': helper.stderr}))
                os._exit(8)
            # Proof that the real apply entry point reached the callback with
            # all shard writes staged but unpublished.
            with open(signal_file, 'w', encoding='utf-8') as handle:
                handle.write('reached')
            os._exit(7)

        try:
            store.apply(_edits(argv[3]), before_publish=before_publish)
        except Exception as exc:  # noqa: BLE001
            print(json.dumps(_describe(exc)))
        return 0

    if command == 'publish-crash':
        def fault(stage):
            if stage == 'after_publish_decision':
                # The durable publish decision is on disk but no shard has
                # committed; abandoning the process leaves exactly the split
                # state that reopen reconciliation must complete.
                os._exit(9)

        store.fault = fault
        try:
            store.apply(_edits(argv[3]))
        except Exception as exc:  # noqa: BLE001
            print(json.dumps(_describe(exc)))
        return 0

    if command == 'apply-wait':
        signal_file = argv[4]

        def before_publish():
            # Stay unpublished until the parent (running its global read)
            # signals that the competing commit may proceed.
            while not os.path.exists(signal_file):
                pass

        try:
            result = store.apply(_edits(argv[3]), before_publish=before_publish)
        except Exception as exc:  # noqa: BLE001
            print(json.dumps(_describe(exc)))
        else:
            print(json.dumps({'evicted': result}))
        return 0

    if command == 'query':
        start, stop = int(argv[3]), int(argv[4])
        try:
            rows = store.query(start, stop)
        except Exception as exc:  # noqa: BLE001
            print(json.dumps(_describe(exc)))
        else:
            print(json.dumps({'rows': [list(row) for row in rows]}))
        return 0

    if command == 'query-shard':
        shard, start, stop = argv[3], int(argv[4]), int(argv[5])
        try:
            page = store.query_shard(shard, start, stop)
        except Exception as exc:  # noqa: BLE001
            print(json.dumps(_describe(exc)))
        else:
            print(json.dumps({'rows': [list(row) for row in page.rows],
                              'hit': page.hit}))
        return 0

    print('unknown command: %s' % command, file=sys.stderr)
    return 1


if __name__ == '__main__':
    sys.exit(main(sys.argv))

"""Runnable end-to-end demonstration of a write-ownership handoff.

The handoff moves a live RangeStore from one SQLite file to another on the
same host: a full prepare copy, a bounded seal that revokes the source (here
retried after an injected before_ready crash), the source file being removed,
and finally activating the target using only its own files.

Run it with a temporary working directory:

    python3 -B handoff_demo.py
"""
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from range_cache import (HandoffNotReady, HandoffOwnershipError, RangeHandoff,
                         RangeStore, SealReceipt)


class DemoCrash(Exception):
    """Stands in for an independent process exiting inside before_ready."""


def main():
    workspace = tempfile.mkdtemp(prefix='handoff_demo_')
    try:
        source = os.path.join(workspace, 'source.sqlite3')
        target = os.path.join(workspace, 'target.sqlite3')
        handoff_id = 'move-demo'

        # 1. The live source keeps serving ordinary writes.
        source_store = RangeStore(source)
        source_store.put('a', 4, 'old-a')
        source_store.put('b', 6, 'bee')
        print('source before prepare :', source_store.query(0, 10).rows)

        # 2. prepare(): one full committed copy; the source stays writable.
        handoff = RangeHandoff(source, target)
        handoff.prepare(handoff_id)
        standby = RangeStore(target)
        try:
            standby.query(0, 10)
        except HandoffOwnershipError as exc:
            print('standby target read  : blocked, state=%r' % exc.state)

        # 3. Normal confirmed writes land on the source after the copy.
        source_store.put('a', 11, 'new-a')
        source_store.delete('b')
        source_store.put('c', 11, 'cee')

        # 4. First seal attempt "crashes" after durable staging but before the
        #    target is qualified. A real deployment would be another process
        #    exiting here; reopening must leave the target non-activatable.
        attempts = {'n': 0}

        def before_ready():
            attempts['n'] += 1
            raise DemoCrash('simulated process exit in the before_ready window')

        try:
            handoff.seal(handoff_id, before_ready=before_ready)
        except DemoCrash as exc:
            print('first seal attempt   : %s' % exc)
        try:
            RangeStore(target).activate_handoff(handoff_id)
        except HandoffNotReady:
            print('target after crash   : not ready yet')

        # 5. Retry the seal with the same id; only the small delta moves.
        receipt = handoff.seal(handoff_id)
        resent = handoff.seal(handoff_id)
        assert isinstance(receipt, SealReceipt) and receipt == resent
        print('seal receipt         : %r (resend is identical, no re-import)'
              % receipt)

        # 6. The source permanently lost write ownership.
        try:
            RangeStore(source).put('late', 12, 'late')
        except HandoffOwnershipError as exc:
            print('source write         : rejected, state=%r' % exc.state)

        # 7. Take the source file completely offline.
        for name in os.listdir(workspace):
            if name.startswith('source.sqlite3'):
                os.remove(os.path.join(workspace, name))
        print('source files present :',
              sorted(n for n in os.listdir(workspace) if n.startswith('source')))

        # 8. Activate using only the target and its ordinary SQLite files.
        active_store = RangeStore(target)
        returned_id = active_store.activate_handoff(handoff_id)
        rows = active_store.query(0, 20).rows
        print('activated target id  : %r' % returned_id)
        print('target cold query    :', rows)
        assert rows == (('a', 11, 'new-a'), ('c', 11, 'cee'))
        active_store.put('d', 5, 'dee')
        print('target accepts writes:', active_store.query(0, 10).rows)
        print('DEMO OK')
    finally:
        shutil.rmtree(workspace, ignore_errors=True)


if __name__ == '__main__':
    main()

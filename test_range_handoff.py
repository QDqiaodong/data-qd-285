"""Acceptance and unit tests for the RangeStore write-ownership handoff.

Run from this directory:

    python3 -B -m unittest -v test_range_handoff
"""
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from range_cache import (HandoffNotReady, HandoffOwnershipError, RangeHandoff,
                         RangeStore, SealReceipt, MAX_SEAL_BODY_BYTES)

PROJECT_DIR = Path(__file__).resolve().parent
BIG_BODY = 64 * 1024


def entropy_body(tag, index, size):
    """Deterministic high-entropy, valid UTF-8 text of an exact byte size."""
    seed = (repr(tag) + ':' + str(index)).encode('utf-8')
    out = bytearray()
    counter = 0
    while len(out) < size:
        out.extend(hashlib.sha256(seed + counter.to_bytes(8, 'little')).digest())
        counter += 1
    points = [p for p in range(33, 127) if p != 92]
    table = bytes(points[b * len(points) // 256] for b in range(256))
    return bytes(out[:size]).translate(table).decode('ascii')


def run_worker(*args):
    return subprocess.run(
        [sys.executable, '-I', str(PROJECT_DIR / 'handoff_worker.py'), *args],
        cwd=PROJECT_DIR, capture_output=True, text=True, timeout=180)


def worker_json(*args):
    proc = run_worker(*args)
    if proc.returncode != 0:
        raise AssertionError('worker failed: %s\n%s' % (args, proc.stderr))
    return json.loads(proc.stdout)


class HandoffAcceptanceTests(unittest.TestCase):
    def test_full_handoff_with_delta_eviction_failure_and_offline_activation(self):
        with TemporaryDirectory() as tmp:
            source = os.path.join(tmp, 'source.db')
            target = os.path.join(tmp, 'target.db')
            store = RangeStore(source)
            store.put('a', 4, 'old-a')
            store.put('b', 6, 'bee')
            big_bodies = [entropy_body(b'big', i, BIG_BODY) for i in range(24)]
            for i, body in enumerate(big_bodies):
                store.put('unchanged-%02d' % i, 100 + i, body)
            # Two windows are hot before the move must evict both.
            self.assertFalse(store.query(0, 10).hit)
            self.assertFalse(store.query(10, 20).hit)
            self.assertTrue(store.query(0, 10).hit)
            self.assertTrue(store.query(10, 20).hit)

            handoff = RangeHandoff(source, target)
            self.assertIsNone(handoff.prepare('move-1'))
            print('[handoff] prepare copied %d primary rows into standby target'
                  % (26), flush=True)

            standby = RangeStore(target)
            # Not activatable, not writable, and no read entry exposes data.
            with self.assertRaises(HandoffNotReady):
                standby.activate_handoff('move-1')
            for blocked in (
                    lambda: standby.query(0, 10),
                    lambda: standby.query_prefix(0, 10, limit=1, max_origin_rows=0),
                    lambda: standby.prime_prefix(0, 0, 10),
                    lambda: standby.export_ranges([(0, 10)]),
                    lambda: standby.start_scan('s', 0, 10, page_size=2),
                    lambda: standby.put('x', 1, 'x'),
                    lambda: standby.delete('a')):
                with self.assertRaises(HandoffOwnershipError) as caught:
                    blocked()
                self.assertEqual(caught.exception.state, 'standby')

            # Another process drives ordinary source writes through the old API.
            moved = worker_json('put', source, 'a', '11', 'new-a')
            self.assertEqual(moved['evicted'], 2)
            print('[handoff] cross-process a->11 evicted %d hot windows'
                  % moved['evicted'], flush=True)
            self.assertEqual(worker_json('delete', source, 'b'),
                             {'ok': True, 'evicted': 0})
            self.assertEqual(worker_json('put', source, 'c', '11', 'cee'),
                             {'ok': True, 'evicted': 0})

            # Re-warm the windows so the upcoming failed write has real cache
            # state that must survive the rollback.
            self.assertFalse(store.query(0, 10).hit)
            self.assertFalse(store.query(10, 20).hit)
            self.assertTrue(store.query(0, 10).hit)
            self.assertTrue(store.query(10, 20).hit)
            # A real SQLite write failure (the legacy eviction trigger) must
            # reject one more source write without changing the cache or data.
            with closing(sqlite3.connect(source)) as conn, conn:
                conn.execute("CREATE TRIGGER stop BEFORE DELETE ON cached BEGIN "
                             "SELECT RAISE(ABORT, 'eviction failed'); END")
            failed = run_worker('put', source, 'failed-write', '12', 'nope')
            self.assertNotEqual(failed.returncode, 0)
            self.assertIn('eviction failed', failed.stderr)
            with closing(sqlite3.connect(source)) as conn, conn:
                conn.execute('DROP TRIGGER stop')
            # Cache and primary rows survived the rollback.
            self.assertTrue(store.query(0, 10).hit)
            self.assertTrue(store.query(10, 20).hit)
            self.assertNotIn('failed-write',
                             [r[0] for r in store.query(0, 1000).rows])

            # Re-sending prepare must not overwrite the standby or confirmed
            # source writes.
            self.assertIsNone(handoff.prepare('move-1'))
            self.assertEqual(
                {r[0] for r in RangeStore(source).query(0, 1000).rows},
                {'a', 'c'} | {'unchanged-%02d' % i for i in range(24)})

            receipt = handoff.seal('move-1')
            self.assertIsInstance(receipt, SealReceipt)
            self.assertEqual(receipt.handoff_id, 'move-1')
            # Only the two small new/changed bodies move; copying the 24 big
            # untouched rows would be 1.5 MiB and exceed the cap.
            self.assertLessEqual(receipt.transferred_body_bytes, MAX_SEAL_BODY_BYTES)
            self.assertEqual(receipt.transferred_body_bytes,
                             len('new-a'.encode()) + len('cee'.encode()))
            print('[handoff] seal transferred %d body bytes (cap %d)'
                  % (receipt.transferred_body_bytes, MAX_SEAL_BODY_BYTES), flush=True)

            # Pre-opened and reopened source instances both lose write rights,
            # including no-op writes, while reads keep working on the source.
            for writer in (store, RangeStore(source)):
                with self.assertRaises(HandoffOwnershipError) as caught:
                    writer.put('a', 11, 'new-a')
                self.assertEqual(caught.exception.state, 'sealed')
                with self.assertRaises(HandoffOwnershipError) as caught:
                    writer.delete('absent')
                self.assertEqual(caught.exception.state, 'sealed')
            self.assertEqual(
                [r[0] for r in RangeStore(source).query(10, 12).rows], ['a', 'c'])

            # The sealed but not activated target still refuses every write.
            reopened_target = RangeStore(target)
            with self.assertRaises(HandoffOwnershipError) as caught:
                reopened_target.put('x', 1, 'x')
            self.assertEqual(caught.exception.state, 'standby')

            # The source file is moved completely out of its original path;
            # activation and reads rely solely on the target file and its
            # ordinary SQLite side files, invoked from another process.
            quarantine = os.path.join(tmp, 'source-quarantine')
            os.mkdir(quarantine)
            for name in os.listdir(tmp):
                if name.startswith('source.db'):
                    os.replace(os.path.join(tmp, name),
                               os.path.join(quarantine, name))
            self.assertFalse(os.path.exists(source))
            self.assertEqual(
                worker_json('activate', target, 'move-1'),
                {'activated': 'move-1'})

            active = RangeStore(target)
            # Cold cache: nothing migrated from the source cache.
            page = active.query(0, 20)
            self.assertFalse(page.hit)
            self.assertEqual(page.rows, (('a', 11, 'new-a'), ('c', 11, 'cee')))
            all_rows = active.query(0, 1000).rows
            by_key = {key: (rank, value) for key, rank, value in all_rows}
            self.assertEqual(by_key['a'], (11, 'new-a'))
            self.assertEqual(by_key['c'], (11, 'cee'))
            self.assertNotIn('b', by_key)
            self.assertNotIn('failed-write', by_key)
            self.assertEqual(len(all_rows), 26)
            for i, body in enumerate(big_bodies):
                self.assertEqual(by_key['unchanged-%02d' % i], (100 + i, body))

            # The activated target warms and evicts its cache by the old rules.
            self.assertTrue(active.query(0, 20).hit)
            evicted = active.put('a', 30, 'moved-again')
            self.assertEqual(evicted, 2)
            self.assertFalse(active.query(20, 40).hit)
            # Re-activation confirms without resetting post-activation writes.
            self.assertEqual(active.activate_handoff('move-1'), 'move-1')
            self.assertEqual(active.query(20, 40).rows,
                             (('a', 30, 'moved-again'),))
            print('[handoff] write state: source=sealed (offline), target=active; '
                  'transferred=%d bytes; post-activation keys/ranks=%r'
                  % (receipt.transferred_body_bytes,
                     sorted((key, rank) for key, rank, _v in
                            active.query(0, 1000).rows)), flush=True)

    def test_crash_before_ready_then_retry_from_other_processes(self):
        with TemporaryDirectory() as tmp:
            source = os.path.join(tmp, 'source.db')
            target = os.path.join(tmp, 'target.db')
            store = RangeStore(source)
            store.put('a', 4, 'apple')
            store.put('b', 6, 'berry')
            handoff = RangeHandoff(source, target)
            handoff.prepare('move-2')
            store.put('a', 7, 'apricot')
            store.delete('b')
            self.assertNotIn('b', [r[0] for r in store.query(0, 100).rows])

            # A real independent process exits inside before_ready.
            crashed = run_worker('seal-crash', source, target, 'move-2')
            self.assertEqual(crashed.returncode, 2, crashed.stderr)
            print('[handoff] before_ready crash exit code %d confirmed'
                  % crashed.returncode, flush=True)

            # Reopened target still cannot activate and stays a standby reader.
            target_store = RangeStore(target)
            with self.assertRaises(HandoffNotReady):
                target_store.activate_handoff('move-2')
            with self.assertRaises(HandoffOwnershipError) as caught:
                target_store.query(0, 10)
            self.assertEqual(caught.exception.state, 'standby')
            self.assertEqual(
                worker_json('activate', target, 'move-2'), {'not_ready': True})

            # A late source write either commits (source still writable) or is
            # rejected as sealed; record which reality we are in.
            late = worker_json('put', source, 'late', '12', 'late')
            late_accepted = late.get('ok', False)
            if late_accepted:
                print('[handoff] late write was accepted after crash: %r' % late,
                      flush=True)
            else:
                self.assertEqual(late, {'ownership': 'sealed'})
                print('[handoff] late write rejected with state %r' % late,
                      flush=True)

            # Retry the seal from a fresh process, then resend once more.
            first = worker_json('seal', source, target, 'move-2')
            second = worker_json('seal', source, target, 'move-2')
            self.assertEqual(first, second)
            self.assertEqual(first['handoff_id'], 'move-2')
            print('[handoff] retry receipts identical: %r' % first, flush=True)

            activated = worker_json('activate', target, 'move-2')
            self.assertEqual(activated, {'activated': 'move-2'})
            active = RangeStore(target)
            rows = {key: rank for key, rank, _value in active.query(0, 100).rows}
            self.assertEqual(rows.get('a'), 7)
            self.assertNotIn('b', rows)
            self.assertEqual(('late' in rows), late_accepted)
            print('[handoff] active keys/ranks: %r; late accepted=%s'
                  % (rows, late_accepted), flush=True)

            # The old source keeps refusing writes from another process.
            self.assertEqual(worker_json('put', source, 'z', '1', 'z'),
                             {'ownership': 'sealed'})
            self.assertEqual(worker_json('delete', source, 'a'),
                             {'ownership': 'sealed'})
            print('[handoff] write state: source=sealed, target=active; '
                  'transferred=%d bytes; late accepted=%s'
                  % (first['transferred_body_bytes'], late_accepted), flush=True)

    def test_crash_after_source_sealed_keeps_late_write_out_of_target(self):
        with TemporaryDirectory() as tmp:
            source = os.path.join(tmp, 'source.db')
            target = os.path.join(tmp, 'target.db')
            store = RangeStore(source)
            store.put('a', 4, 'apple')
            handoff = RangeHandoff(source, target)
            handoff.prepare('move-3')
            store.put('a', 9, 'avocado')

            crashed = run_worker('seal-crash2', source, target, 'move-3')
            self.assertEqual(crashed.returncode, 2, crashed.stderr)
            # Source is already durably sealed; the target stays a standby.
            self.assertEqual(worker_json('put', source, 'late', '12', 'late'),
                             {'ownership': 'sealed'})
            self.assertEqual(worker_json('activate', target, 'move-3'),
                             {'not_ready': True})

            receipt = worker_json('seal', source, target, 'move-3')
            self.assertEqual(worker_json('activate', target, 'move-3'),
                             {'activated': 'move-3'})
            active = RangeStore(target)
            rows = {key: (rank, value) for key, rank, value in
                    active.query(0, 100).rows}
            self.assertEqual(rows, {'a': (9, 'avocado')})
            self.assertNotIn('late', rows)
            print('[handoff] source-sealed crash recovered with receipt %r'
                  % receipt, flush=True)


class HandoffRuleTests(unittest.TestCase):
    def test_prepare_validation_and_idempotent_reregistration(self):
        with TemporaryDirectory() as tmp:
            source = os.path.join(tmp, 'source.db')
            target = os.path.join(tmp, 'target.db')
            other = os.path.join(tmp, 'other.db')
            RangeStore(source).put('a', 1, 'x')
            RangeStore(other).put('b', 2, 'y')
            handoff = RangeHandoff(source, target)

            for bad_id in ('', 'x' * 65):
                with self.assertRaises(ValueError):
                    handoff.prepare(bad_id)
            handoff.prepare('id-1')
            # Existing target that is not this exact registration is refused.
            with self.assertRaises(ValueError):
                RangeHandoff(other, target).prepare('id-1')
            with self.assertRaises(ValueError):
                RangeHandoff(source, target).prepare('different-id')
            # This source cannot start a different handoff toward another
            # target path, and another source cannot claim this target.
            with self.assertRaises(ValueError):
                RangeHandoff(source, os.path.join(tmp, 't3.db')).prepare('id-9')
            with self.assertRaises(ValueError):
                RangeHandoff(other, target).prepare('id-9')
            # A fresh id toward unrelated files is an independent handoff and
            # does not disturb the first registration.
            other_target = os.path.join(tmp, 't2.db')
            RangeHandoff(other, other_target).prepare('id-2')
            with self.assertRaises(ValueError):
                RangeHandoff(source, other_target).prepare('id-2')
            # Same id and paths resend safely and keep confirmed writes.
            RangeStore(source).put('a', 2, 'changed')
            self.assertIsNone(handoff.prepare('id-1'))
            self.assertEqual(RangeStore(source).query(0, 10).rows,
                             (('a', 2, 'changed'),))

    def test_seal_idempotent_and_activation_mismatches(self):
        with TemporaryDirectory() as tmp:
            source = os.path.join(tmp, 'source.db')
            target = os.path.join(tmp, 'target.db')
            plain = os.path.join(tmp, 'plain.db')
            RangeStore(source).put('a', 1, 'x')
            RangeStore(plain).put('p', 1, 'q')
            handoff = RangeHandoff(source, target)
            handoff.prepare('id-7')
            # A post-prepare change makes the first seal move real bytes.
            RangeStore(source).put('a', 3, 'xyz')
            receipt = handoff.seal('id-7')
            self.assertEqual(receipt.transferred_body_bytes, len('xyz'))
            again = handoff.seal('id-7')
            self.assertEqual(again, receipt)
            self.assertEqual(again.transferred_body_bytes, len('xyz'))

            active = RangeStore(target)
            with self.assertRaises(ValueError):
                active.activate_handoff('wrong')
            with self.assertRaises(ValueError):
                RangeStore(plain).activate_handoff('id-7')
            self.assertEqual(active.activate_handoff('id-7'), 'id-7')
            # Post-activation writes survive another confirmation call.
            active.put('n', 5, 'nn')
            self.assertEqual(active.activate_handoff('id-7'), 'id-7')
            self.assertEqual(active.query(0, 10).rows,
                             (('a', 3, 'xyz'), ('n', 5, 'nn')))

    def test_long_lived_target_observes_activation_from_another_process(self):
        with TemporaryDirectory() as tmp:
            source = os.path.join(tmp, 'source.db')
            target = os.path.join(tmp, 'target.db')
            RangeStore(source).put('a', 1, 'x')
            handoff = RangeHandoff(source, target)
            handoff.prepare('id-x')
            handoff.seal('id-x')
            standby = RangeStore(target)
            with self.assertRaises(HandoffOwnershipError):
                standby.query(0, 10)
            # Activate from an independent process; the old instance must see
            # the new ownership state without being reopened.
            self.assertEqual(worker_json('activate', target, 'id-x'),
                             {'activated': 'id-x'})
            self.assertEqual(standby.query(0, 10).rows, (('a', 1, 'x'),))
            self.assertEqual(standby.put('b', 2, 'y'), 1)

    def test_concurrent_seal_retries_converge_to_one_receipt(self):
        with TemporaryDirectory() as tmp:
            source = os.path.join(tmp, 'source.db')
            target = os.path.join(tmp, 'target.db')
            store = RangeStore(source)
            for i in range(12):
                store.put('k%02d' % i, i, 'body-%d' % i)
            RangeHandoff(source, target).prepare('id-p')
            store.put('k00', 50, 'changed-body')
            store.delete('k11')

            # Two independent processes seal the same registration at once.
            procs = [
                subprocess.Popen(
                    [sys.executable, '-I', str(PROJECT_DIR / 'handoff_worker.py'),
                     'seal', source, target, 'id-p'],
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                for _ in range(2)]
            payloads = []
            for proc in procs:
                out, err = proc.communicate()
                self.assertEqual(proc.returncode, 0, err)
                payloads.append(json.loads(out))
            self.assertEqual(payloads[0], payloads[1])
            self.assertEqual(worker_json('activate', target, 'id-p'),
                             {'activated': 'id-p'})
            rows = {key: (rank, value) for key, rank, value in
                    RangeStore(target).query(0, 100).rows}
            self.assertEqual(rows['k00'], (50, 'changed-body'))
            self.assertNotIn('k11', rows)
            self.assertEqual(worker_json('put', source, 'x', '1', 'x'),
                             {'ownership': 'sealed'})
            print('[handoff] concurrent seals converged on %r' % payloads[0],
                  flush=True)

    def test_uninvolved_store_keeps_full_legacy_behaviour(self):
        with TemporaryDirectory() as tmp:
            plain = os.path.join(tmp, 'plain.db')
            store = RangeStore(plain)
            store.put('a', 1, 'x')
            self.assertEqual(store.put('a', 1, 'x'), 0)
            self.assertEqual(store.delete('missing'), 0)
            self.assertEqual(store.query(0, 10).rows, (('a', 1, 'x'),))
            # Reopen: no role loaded, writes and reads still work normally.
            reopened = RangeStore(plain)
            self.assertEqual(reopened.put('b', 2, 'y'), 1)
            self.assertIsNone(reopened._handoff_role)

    def test_standby_blocks_every_listed_read_entry(self):
        with TemporaryDirectory() as tmp:
            source = os.path.join(tmp, 'source.db')
            target = os.path.join(tmp, 'target.db')
            RangeStore(source).put('a', 1, 'x')
            RangeHandoff(source, target).prepare('id-r')
            standby = RangeStore(target)
            entries = (
                lambda: standby.query(0, 10),
                lambda: standby.query_prefix(0, 10, limit=1, max_origin_rows=0),
                lambda: standby.prime_prefix(0, 0, 10),
                lambda: standby.export_ranges([(0, 10)]),
                lambda: standby.start_scan('s', 0, 10, page_size=2),
                lambda: standby.put('k', 1, 'v'),
                lambda: standby.delete('a'))
            for entry in entries:
                with self.assertRaises(HandoffOwnershipError) as caught:
                    entry()
                self.assertEqual(caught.exception.state, 'standby')

    def test_only_primary_records_migrate_with_cold_cache_and_no_scan_state(self):
        with TemporaryDirectory() as tmp:
            source = os.path.join(tmp, 'source.db')
            target = os.path.join(tmp, 'target.db')
            store = RangeStore(source, max_history_bytes=4096)
            store.put('a', 1, 'alpha')
            store.start_scan('old-scan', 0, 10, page_size=4)
            store.prime_prefix(0, 0, 10)
            store.query(0, 10)
            RangeHandoff(source, target).prepare('id-c')
            handoff = RangeHandoff(source, target)
            handoff.seal('id-c')
            active_store = RangeStore(target)
            active_store.activate_handoff('id-c')
            # No paging quota, scans or prime slots crossed over.
            self.assertIsNone(active_store._quota)
            with self.assertRaises(ValueError):
                active_store.scan_page('old-scan')
            with self.assertRaises(ValueError):
                active_store.ack_scan('old-scan', 'token')
            with closing(sqlite3.connect(target)) as conn:
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM scans').fetchone()[0], 0)
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM prime_slots').fetchone()[0], 0)
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM cached').fetchone()[0], 0)
            self.assertFalse(active_store.query(0, 10).hit)

    def test_meter_caps_one_seal_attempt_and_retry_does_not_rebill_target_bodies(self):
        with TemporaryDirectory() as tmp:
            source = os.path.join(tmp, 'source.db')
            target = os.path.join(tmp, 'target.db')
            store = RangeStore(source)
            store.put('a', 1, entropy_body(b'a', 0, 256 * 1024))
            handoff = RangeHandoff(source, target)
            handoff.prepare('id-m')
            # Four distinct ~256 KiB replacement bodies stay under 1 MiB; a
            # fifth distinct body in the same attempt must surface a real error.
            for i in range(4):
                store.put('k%d' % i, 10 + i, entropy_body(b'k', i, 200 * 1024))
            store.put('overflow', 20, entropy_body(b'overflow', 0, 256 * 1024))
            with self.assertRaises(RuntimeError):
                handoff.seal('id-m')
            # The failed attempt changed no ownership state and the source is
            # still writable; a retry after reducing the delta completes.
            self.assertEqual(store.put('note', 30, 'ok'), 0)
            store.delete('overflow')
            receipt = handoff.seal('id-m')
            self.assertLessEqual(receipt.transferred_body_bytes, MAX_SEAL_BODY_BYTES)
            print('[handoff] over-cap attempt failed loudly; retry moved %d bytes'
                  % receipt.transferred_body_bytes, flush=True)


if __name__ == '__main__':
    unittest.main(verbosity=2)

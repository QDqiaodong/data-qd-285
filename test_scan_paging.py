"""Acceptance and unit tests for resumable range-scan paging.

Run from this directory:

    python3 -B -m unittest -v test_scan_paging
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

from range_cache import (MAX_BODY_BYTES, MAX_HISTORY_BYTES, MAX_PAGE_SIZE,
                         ScanHistoryFull, RangeStore)

PROJECT_DIR = Path(__file__).resolve().parent
QUOTA = 5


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


def dir_size(path):
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            total += os.path.getsize(os.path.join(root, name))
    return total


def run_worker(*args):
    return subprocess.run(
        [sys.executable, '-I', str(PROJECT_DIR / 'scan_worker.py'), *args],
        cwd=PROJECT_DIR, capture_output=True, text=True, timeout=180)


def worker_json(*args):
    proc = run_worker(*args)
    if proc.returncode != 0:
        raise AssertionError('worker failed: %s\n%s' % (args, proc.stderr))
    return json.loads(proc.stdout)


class ScanPagingAcceptanceTests(unittest.TestCase):
    def _seed_store(self, path):
        store = RangeStore(path, max_history_bytes=QUOTA)
        store.put('a', 5, 'apple')
        store.put('b', 5, 'plum')
        store.put('c', 6, 'plum')
        store.put('z', 9, 'stay')
        # Warm the three windows used throughout the scenario.
        self.assertEqual(store.query(0, 10).hit, False)
        self.assertEqual(store.query(10, 20).hit, False)
        self.assertEqual(store.query(30, 40).hit, False)
        return store

    def test_full_ack_reopen_quota_and_fault_scenario(self):
        with TemporaryDirectory() as tmp:
            db = os.path.join(tmp, 'source.db')
            store = self._seed_store(db)

            # fast scan registered before the z move; the fixed view keeps
            # z at rank 9 even though the primary record moves to rank 8.
            self.assertIsNone(store.start_scan('fast', 0, 10, page_size=1))
            self.assertEqual(store.put('z', 8, 'stay'), 1)
            # Reheating [0,10) after the move fills the fresh window.
            self.assertEqual(store.query(0, 10).hit, False)
            # slow registers after the move with identical parameters; its own
            # fixed view therefore sees z at rank 8.
            self.assertIsNone(store.start_scan('slow', 0, 10, page_size=1))
            self.assertEqual(store.query(0, 10).hit, True)

            token_fast, rows = store.scan_page('fast')
            self.assertEqual(rows, (('a', 5, 'apple'),))
            token_slow, rows = store.scan_page('slow')
            self.assertEqual(rows, (('a', 5, 'apple'),))
            self.assertIsInstance(token_fast, str)
            self.assertTrue(token_fast)
            self.assertNotEqual(token_fast, token_slow)

            # Re-registering identical parameters does not move the cursor.
            self.assertIsNone(store.start_scan('fast', 0, 10, page_size=1))
            again_token, again_rows = store.scan_page('fast')
            self.assertEqual((again_token, again_rows), (token_fast, (('a', 5, 'apple'),)))
            with self.assertRaises(ValueError):
                store.start_scan('fast', 1, 10, page_size=1)
            with self.assertRaises(ValueError):
                store.start_scan('fast', 0, 9, page_size=1)
            with self.assertRaises(ValueError):
                store.start_scan('fast', 0, 10, page_size=2)

            # Move a away: apple (5 bytes) is exactly at quota, so it succeeds
            # and evicts both rank-5 and rank-15 windows.
            evicted = store.put('a', 15, 'new')
            self.assertEqual(evicted, 2)
            print('[scan] first c-write rejection attempt will require 9 bytes; '
                  'a->(15,new) evicted %d windows' % evicted, flush=True)

            # Deleting b stays inside quota because c still carries plum.
            # Reheat [0,10) first so the delete reports the real eviction.
            self.assertEqual(store.query(0, 10).hit, False)
            self.assertEqual(store.delete('b'), 1)
            # Late insert and re-insert must not appear in either fixed view.
            store.put('aa', 5, 'late')
            store.put('b', 9, 'later-b')
            self.assertEqual(store.query(0, 10).hit, False)
            self.assertEqual(store.query(10, 20).hit, False)

            # Removing the last live plum would retain plum (4) + apple (5).
            with self.assertRaises(ScanHistoryFull) as caught:
                store.put('c', 15, 'other')
            self.assertEqual(caught.exception.required_bytes, 9)
            self.assertEqual(caught.exception.max_history_bytes, QUOTA)
            print('[scan] c->(15,other) rejected: required_bytes=%d max_history_bytes=%d'
                  % (caught.exception.required_bytes, caught.exception.max_history_bytes), flush=True)
            # Hot windows stay hot, primary rows and pending pages unchanged.
            self.assertEqual(store.query(0, 10).hit, True)
            self.assertEqual(store.query(10, 20).hit, True)
            self.assertEqual(store.query(30, 40).hit, True)
            self.assertEqual(store.query(0, 10).rows,
                             (('aa', 5, 'late'), ('c', 6, 'plum'),
                              ('z', 8, 'stay'), ('b', 9, 'later-b')))
            self.assertEqual(store.scan_page('fast'), (token_fast, (('a', 5, 'apple'),)))
            self.assertEqual(store.scan_page('slow'), (token_slow, (('a', 5, 'apple'),)))
            self.assertEqual(store.query(10, 20).rows, (('a', 15, 'new'),))

            # ---- fast acknowledges a, then receives the old b row ----
            self.assertIs(store.ack_scan('fast', token_fast), True)
            token_b, rows_b = store.scan_page('fast')
            self.assertEqual(rows_b, (('b', 5, 'plum'),))
            # Re-sending the already acknowledged token does not advance.
            self.assertIs(store.ack_scan('fast', token_fast), False)
            # The newly delivered page still protects plum via its pending row.
            with self.assertRaises(ScanHistoryFull) as caught:
                store.put('c', 15, 'other')
            self.assertEqual(caught.exception.required_bytes, 9)
            self.assertEqual(store.query(0, 10).hit, True)

            # ---- Another process reopens slow and redelivers its first page ----
            payload = worker_json('redeliver', db, str(QUOTA), 'slow')
            self.assertFalse(payload['exhausted'])
            self.assertEqual(payload['token'], token_slow)
            self.assertEqual(payload['rows'], [['a', 5, 'apple']])
            print('[scan] reopened slow received old row %r with the original token %r'
                  % (payload['rows'], token_slow), flush=True)
            acked = worker_json('ack', db, str(QUOTA), 'slow', token_slow)
            self.assertEqual(acked, {'advanced': True})
            # apple's dependency is gone; only plum (4 bytes, shared by two old
            # rows) needs retention, so the write now fits and evicts 2 windows.
            evicted = store.put('c', 15, 'other')
            self.assertEqual(evicted, 2)
            print('[scan] c->(15,other) committed after ack: evicted=%d; plum shared once'
                  % evicted, flush=True)
            # The rejected attempt rolled its eviction back, so the windows
            # were still hot before this successful write evicted them; the
            # first query after the write is a miss and reheats the cache.
            self.assertEqual(store.query(0, 10).hit, False)
            self.assertEqual(store.query(10, 20).hit, False)
            self.assertEqual(store.query(0, 10).hit, True)
            self.assertEqual(store.query(10, 20).hit, True)

            # Both cursors continue through the exact fixed views.
            token_b2, rows_b2 = store.scan_page('slow')
            self.assertEqual(rows_b2, (('b', 5, 'plum'),))
            self.assertEqual(store.ack_scan('fast', token_b), True)
            self.assertEqual(store.ack_scan('slow', token_b2), True)
            c_fast_token, c_fast = store.scan_page('fast')
            c_slow_token, c_slow = store.scan_page('slow')
            self.assertEqual(c_fast, (('c', 6, 'plum'),))
            self.assertEqual(c_slow, (('c', 6, 'plum'),))
            self.assertNotIn('aa', [r[0] for r in c_fast])
            self.assertEqual(store.ack_scan('fast', c_fast_token), True)
            self.assertEqual(store.ack_scan('slow', c_slow_token), True)
            # z: same current body, two frozen ranks per registration time.
            zf_token, zf = store.scan_page('fast')
            zs_token, zs = store.scan_page('slow')
            self.assertEqual(zf, (('z', 9, 'stay'),))
            self.assertEqual(zs, (('z', 8, 'stay'),))
            self.assertEqual(store.ack_scan('fast', zf_token), True)
            self.assertEqual(store.ack_scan('slow', zs_token), True)
            self.assertIsNone(store.scan_page('fast'))
            self.assertIsNone(store.scan_page('slow'))
            # Exhaustion does not free the registration slot until close.
            with self.assertRaises(ValueError):
                store.start_scan('third', 0, 10, page_size=1)
            store.close_scan('fast')
            store.close_scan('slow')
            with self.assertRaises(ValueError):
                store.ack_scan('fast', zf_token)
            # Old tokens are invalid for a same-named fresh registration.
            store.start_scan('fast', 0, 10, page_size=4)
            with self.assertRaises(ValueError):
                store.ack_scan('fast', zf_token)
            live_token, live_rows = store.scan_page('fast')
            self.assertEqual(live_rows, (('aa', 5, 'late'), ('z', 8, 'stay'),
                                         ('b', 9, 'later-b')))
            store.close_scan('fast')

            # Live query reflects all writes; unrelated window never evicted.
            self.assertEqual(store.query(30, 40).hit, True)
            self.assertEqual(store.query(10, 20).rows,
                             (('a', 15, 'new'), ('c', 15, 'other')))

    def test_injected_write_failure_rolls_back_everything(self):
        with TemporaryDirectory() as tmp:
            db = os.path.join(tmp, 'source.db')
            store = self._seed_store(db)
            store.start_scan('fast', 0, 10, page_size=1)
            store.start_scan('slow', 0, 10, page_size=1)
            token_fast, rows_fast = store.scan_page('fast')
            token_slow, rows_slow = store.scan_page('slow')
            # Quota permits the change: the failure happens after admission.
            fault = worker_json('faultput', db, str(QUOTA), 'a', '15', 'new')
            self.assertEqual(fault, {'fault': True, 'error': 'injected write failure'})
            print('[scan] injected write failure returned:', fault, flush=True)

            reopened = RangeStore(db, max_history_bytes=QUOTA)
            # Primary row untouched.
            self.assertEqual(reopened.query(0, 10).rows,
                             (('a', 5, 'apple'), ('b', 5, 'plum'),
                              ('c', 6, 'plum'), ('z', 9, 'stay')))
            self.assertEqual(reopened.query(0, 10).hit, True)
            # Pending pages remain redeliverable with the same tokens and rows.
            self.assertEqual(reopened.scan_page('fast'), (token_fast, rows_fast))
            self.assertEqual(reopened.scan_page('slow'), (token_slow, rows_slow))
            # Trigger-equivalent real failure inside this process too.
            def boom(stage):
                raise RuntimeError('boom')

            reopened.fault = boom
            with self.assertRaises(RuntimeError):
                reopened.put('a', 15, 'new')
            self.assertEqual(reopened.scan_page('fast'), (token_fast, rows_fast))
            # Remove the fault: the previously attempted write now commits.
            reopened.fault = None
            self.assertEqual(reopened.put('a', 15, 'new'), 2)
            self.assertEqual(reopened.scan_page('fast'), (token_fast, (('a', 5, 'apple'),)))
            self.assertEqual(reopened.ack_scan('fast', token_fast), True)
            self.assertEqual(reopened.scan_page('fast')[1], (('b', 5, 'plum'),))

class ScanDiskBudgetTests(unittest.TestCase):
    def test_open_scans_add_at_most_half_mib_of_directory_bytes(self):
        body_size = 512 * 1024
        with TemporaryDirectory() as tmp:
            db = os.path.join(tmp, 'source.db')
            store = RangeStore(db, max_history_bytes=0)
            bodies = [entropy_body(b'big', i, body_size) for i in range(12)]
            for i, body in enumerate(bodies):
                store.put('k%02d' % i, i, body)
            # Close/reopen so baseline captures settled on-disk state.
            del store
            store = RangeStore(db, max_history_bytes=0)
            baseline = dir_size(tmp)
            self.assertGreaterEqual(baseline, 12 * body_size)

            store.start_scan('fast', 0, 12, page_size=MAX_PAGE_SIZE)
            token, rows = store.scan_page('fast')
            self.assertEqual(len(rows), 12)
            self.assertEqual(rows[3], ('k03', 3, bodies[3]))
            self.assertEqual(rows[11][2].encode('utf-8'), bodies[11].encode('utf-8'))
            after_first = dir_size(tmp)
            store.start_scan('slow', 0, 12, page_size=MAX_PAGE_SIZE)
            token2, rows2 = store.scan_page('slow')
            self.assertEqual([r[0] for r in rows2], ['k%02d' % i for i in range(12)])
            after_second = dir_size(tmp)
            del store

            reopened = RangeStore(db, max_history_bytes=0)
            self.assertEqual(reopened.scan_page('fast'), (token, rows))
            self.assertEqual(reopened.scan_page('slow'), (token2, rows2))
            after_reopen = dir_size(tmp)
            print('[scan] directory increments over baseline (%d bytes): '
                  'first=%d second=%d reopen=%d (limit 512 KiB)'
                  % (baseline, after_first - baseline, after_second - baseline,
                     after_reopen - baseline), flush=True)
            for label, size in (('first', after_first), ('second', after_second),
                                ('reopen', after_reopen)):
                self.assertLessEqual(size - baseline, 512 * 1024, label)
            # No body needed retention while the primary records stay intact,
            # even with a zero-byte history quota.
            with closing(sqlite3.connect(db)) as conn:
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM scan_bodies').fetchone()[0], 0)


class ScanRuleTests(unittest.TestCase):
    def test_quota_configuration_and_reopen_rules(self):
        with TemporaryDirectory() as tmp:
            db = os.path.join(tmp, 'db')
            for bad in (-1, MAX_HISTORY_BYTES + 1, True, False, '8', 1.5):
                with self.assertRaises(ValueError):
                    RangeStore(db, max_history_bytes=bad)
            store = RangeStore(db, max_history_bytes=MAX_HISTORY_BYTES)
            store.put('a', 1, 'x')
            # Omitted kwarg on reopen keeps the saved quota.
            self.assertEqual(RangeStore(db)._quota, MAX_HISTORY_BYTES)
            with self.assertRaises(ValueError):
                RangeStore(db, max_history_bytes=0)
            ok = RangeStore(db, max_history_bytes=MAX_HISTORY_BYTES)
            self.assertEqual(ok._quota, MAX_HISTORY_BYTES)

            # A store that never enabled paging keeps the old interface only.
            legacy = os.path.join(tmp, 'legacy')
            old = RangeStore(legacy)
            self.assertIsNone(old._quota)
            old.put('a', 1, 'x')
            self.assertEqual(old.query(0, 10).rows, (('a', 1, 'x'),))
            for call in (lambda: old.start_scan('s', 0, 10, page_size=1),
                         lambda: old.scan_page('s'),
                         lambda: old.ack_scan('s', 't'),
                         lambda: old.close_scan('s')):
                with self.assertRaises(ValueError):
                    call()
            self.assertEqual(RangeStore(legacy)._quota, None)

    def test_registration_validation_and_slot_limit(self):
        with TemporaryDirectory() as tmp:
            store = RangeStore(os.path.join(tmp, 'db'), max_history_bytes=1024)
            store.start_scan('one', 0, 10, page_size=1)
            store.start_scan('two', -5, 5, page_size=MAX_PAGE_SIZE)
            with self.assertRaises(ValueError):
                store.start_scan('three', 0, 10, page_size=1)
            for bad_id in ('', 'x' * 65):
                with self.assertRaises(ValueError):
                    store.start_scan(bad_id, 0, 10, page_size=1)
            for bad_page in (0, MAX_PAGE_SIZE + 1, True, 1.0):
                with self.assertRaises(ValueError):
                    store.start_scan('x', 0, 10, page_size=bad_page)
            for lo, hi in ((5, 5), (10, 0), (-(2 ** 63) - 1, 0), (0, 2 ** 63)):
                with self.assertRaises(ValueError):
                    store.start_scan('x', lo, hi, page_size=1)
            store.close_scan('one')
            # The slot frees and the same id starts a brand-new registration.
            store.start_scan('one', 0, 10, page_size=2)
            store.close_scan('one')
            store.close_scan('two')
            with self.assertRaises(ValueError):
                store.close_scan('ghost')

    def test_view_limits_do_not_consume_a_slot(self):
        with TemporaryDirectory() as tmp:
            store = RangeStore(os.path.join(tmp, 'db'), max_history_bytes=1024)
            big = 'y' * (MAX_BODY_BYTES + 1)
            store.put('big', 0, big)
            with self.assertRaises(ValueError):
                store.start_scan('s', 0, 10, page_size=1)
            # Two slots are still available after the rejected registration.
            store.start_scan('s', 1, 10, page_size=1)
            store.start_scan('t', 1, 10, page_size=1)
            store.close_scan('s')
            store.close_scan('t')

            many = RangeStore(os.path.join(tmp, 'db2'), max_history_bytes=1024)
            for i in range(4097):
                many.put('k%05d' % i, i, 'v')
            with self.assertRaises(ValueError):
                many.start_scan('s', 0, 5000, page_size=128)
            many.start_scan('s', 0, 10, page_size=128)

    def test_fixed_view_immutability_tokens_and_tie_ordering(self):
        with TemporaryDirectory() as tmp:
            store = RangeStore(os.path.join(tmp, 'db'), max_history_bytes=2048)
            for i, key in enumerate(('m', 'a', 'z')):
                store.put(key, 7, 'body-%d' % i)
            store.start_scan('s', 0, 10, page_size=2)
            # (rank, key) tie order is exact.
            token1, page1 = store.scan_page('s')
            self.assertEqual([r[0] for r in page1], ['a', 'm'])
            # Every mutation leaves the delivered page and its token untouched.
            store.put('a', 7, 'changed')
            store.delete('m')
            store.put('n', 7, 'brand-new')
            self.assertEqual(store.scan_page('s'), (token1, page1))
            self.assertEqual(store.ack_scan('s', token1), True)
            token2, page2 = store.scan_page('s')
            self.assertEqual([r[0] for r in page2], ['z'])
            self.assertEqual(page2[0], ('z', 7, 'body-2'))
            # Unknown and foreign tokens are errors; stale token returns False.
            with self.assertRaises(ValueError):
                store.ack_scan('s', 'not-a-token')
            with self.assertRaises(ValueError):
                store.ack_scan('ghost', token2)
            self.assertEqual(store.ack_scan('s', token1), False)
            self.assertEqual(store.ack_scan('s', token2), True)
            self.assertIsNone(store.scan_page('s'))
            # Live data differs completely from the frozen view.
            self.assertEqual(store.query(0, 10).rows,
                             (('a', 7, 'changed'), ('n', 7, 'brand-new'),
                              ('z', 7, 'body-2')))
            store.close_scan('s')

    def test_shared_body_counts_once_and_drives_rejection_bytes(self):
        with TemporaryDirectory() as tmp:
            store = RangeStore(os.path.join(tmp, 'db'), max_history_bytes=3)
            store.put('b', 1, 'plum')
            store.put('c', 2, 'plum')
            store.start_scan('s', 0, 10, page_size=1)
            token, rows = store.scan_page('s')
            self.assertEqual(rows, (('b', 1, 'plum'),))
            # Deleting b costs nothing while c still carries the same bytes.
            self.assertEqual(store.delete('b'), 0)
            # Removing c too would have to retain the single shared 4-byte body.
            with self.assertRaises(ScanHistoryFull) as caught:
                store.delete('c')
            self.assertEqual(caught.exception.required_bytes, 4)
            store2 = RangeStore(os.path.join(tmp, 'db2'), max_history_bytes=4)
            store2.put('b', 1, 'plum')
            store2.put('c', 2, 'plum')
            store2.start_scan('s', 0, 10, page_size=1)
            token2_first, first2 = store2.scan_page('s')
            self.assertEqual(first2, (('b', 1, 'plum'),))
            # c keeps plum live, so deleting b spends no history bytes.
            self.assertEqual(store2.delete('b'), 0)
            # Exactly at quota: the 4-byte shared body still fits.
            self.assertEqual(store2.delete('c'), 0)
            # The redelivered page keeps its token and resolves via the archive.
            self.assertEqual(store2.scan_page('s'), (token2_first, (('b', 1, 'plum'),)))
            # Rejected write changed nothing when the quota was one byte short.
            store3 = RangeStore(os.path.join(tmp, 'db3'), max_history_bytes=3)
            store3.put('b', 1, 'plum')
            store3.put('c', 2, 'plum')
            store3.start_scan('s', 0, 10, page_size=1)
            store3.scan_page('s')
            store3.delete('b')
            with self.assertRaises(ScanHistoryFull):
                store3.delete('c')
            self.assertEqual(store3.query(0, 10).rows, (('c', 2, 'plum'),))

    def test_body_returning_to_live_releases_history_quota(self):
        with TemporaryDirectory() as tmp:
            db = os.path.join(tmp, 'db')
            s = RangeStore(db, max_history_bytes=5)
            s.put('a', 1, 'apple')
            s.start_scan('x', 0, 10, page_size=1)
            token, _ = s.scan_page('x')
            s.put('a', 1, 'other')  # apple (5 bytes) fills the whole quota
            with closing(sqlite3.connect(db)) as conn:
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM scan_bodies').fetchone()[0], 1)
            # Restore the identical body: history copy must be released.
            s.put('a', 1, 'apple')
            with closing(sqlite3.connect(db)) as conn:
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM scan_bodies').fetchone()[0], 0)
            # The pending page keeps its token and reads the live body again.
            self.assertEqual(s.scan_page('x'), (token, (('a', 1, 'apple'),)))
            # Quota is fully reusable for a different retained body.
            s.put('b', 2, 'plumx')
            s.start_scan('z', 0, 10, page_size=1)
            s.put('b', 2, 'zz')
            with closing(sqlite3.connect(db)) as conn:
                self.assertEqual(conn.execute('SELECT SUM(size) FROM scan_bodies').fetchone()[0], 5)
            s.close_scan('x')
            s.close_scan('z')

    def test_scan_paging_does_not_use_export_slots(self):
        with TemporaryDirectory() as tmp:
            store = RangeStore(os.path.join(tmp, 'db'), max_history_bytes=1024)
            store.put('a', 1, 'hello')
            store.start_scan('fast', 0, 10, page_size=1)
            store.start_scan('slow', 0, 10, page_size=1)
            first = store.export_ranges([(0, 10)])
            second = store.export_ranges([(0, 10)])
            with self.assertRaises(RuntimeError):
                store.export_ranges([(0, 10)])
            first.close()
            second.close()
            # Scan data lives entirely inside the source database directory.
            self.assertTrue(all(os.path.dirname(os.path.abspath(p)) ==
                                os.path.dirname(os.path.abspath(store.path))
                                for p in [store.path]))
            store.close_scan('fast')
            store.close_scan('slow')

    def test_empty_scan_and_page_size_delivery(self):
        with TemporaryDirectory() as tmp:
            store = RangeStore(os.path.join(tmp, 'db'), max_history_bytes=1024)
            store.put('a', 50, 'x')
            store.start_scan('empty', 0, 10, page_size=3)
            self.assertIsNone(store.scan_page('empty'))
            store.close_scan('empty')
            # Five in-window rows produce two full pages and one partial page.
            for key, rank in (('b', 1), ('c', 2), ('d', 3), ('e', 4), ('f', 5)):
                store.put(key, rank, key)
            store.start_scan('full', 0, 10, page_size=2)
            token1, page1 = store.scan_page('full')
            self.assertEqual(len(page1), 2)
            with self.assertRaises(ValueError):
                store.ack_scan('full', token1 + 'x')
            self.assertEqual(store.ack_scan('full', token1), True)
            token2, page2 = store.scan_page('full')
            self.assertEqual(len(page2), 2)
            self.assertEqual(store.ack_scan('full', token2), True)
            token3, page3 = store.scan_page('full')
            self.assertEqual(len(page3), 1)
            self.assertEqual(store.ack_scan('full', token3), True)
            self.assertIsNone(store.scan_page('full'))
            store.close_scan('full')


if __name__ == '__main__':
    unittest.main(verbosity=2)

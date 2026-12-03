"""Acceptance and unit tests for checked-patch previews and atomic application.

Run from this directory:

    python3 -B -m unittest -v test_range_patch
"""
import json
import os
import sqlite3
import subprocess
import sys
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from range_cache import (MAX_BODY_BYTES, MAX_PATCH_ROWS, HandoffOwnershipError,
                         PatchBusy, PatchConflict, PatchPreview, PatchReserved,
                         PrefixBudgetExceeded, RangeHandoff, RangeStore,
                         ScanHistoryFull)

PROJECT_DIR = Path(__file__).resolve().parent
QUOTA = 0


def run_worker(*args):
    return subprocess.run(
        [sys.executable, '-I', str(PROJECT_DIR / 'patch_worker.py'), *args],
        cwd=PROJECT_DIR, capture_output=True, text=True, timeout=180)


def worker_json(*args):
    proc = run_worker(*args)
    if proc.returncode != 0:
        raise AssertionError('worker failed: %s\n%s' % (args, proc.stderr))
    return json.loads(proc.stdout)


def edits_payload(*edits):
    return json.dumps([list(edit) for edit in edits])


class PatchAcceptanceTests(unittest.TestCase):
    def _seed(self, path):
        store = RangeStore(path, max_history_bytes=QUOTA)
        store.put('a', 1, 'apple')
        store.put('b', 2, 'plum')
        store.put('z', 30, 'outside')
        return store

    def test_scenario_one_competition_conflict_and_reserved_writes(self):
        """2-process competing insert, identical restore, unrelated writes."""
        with TemporaryDirectory() as tmp:
            db = os.path.join(tmp, 'source.db')
            store = self._seed(db)
            # Heat a window so a rolled-back competing write must leave it hot.
            self.assertIs(store.query(0, 10).hit, False)

            preview = store.preview_patch(0, 10)
            self.assertIsInstance(preview, PatchPreview)
            self.assertTrue(preview.token)
            self.assertEqual(preview.rows, (('a', 1, 'apple'), ('b', 2, 'plum')))
            # Another process sees the same overlap rule.
            self.assertEqual(worker_json('preview', db, '5', '15')['value_error'],
                             'the checked range overlaps a still-valid ticket')

            # A separate process tries to insert a brand-new rank inside the
            # checked view. Depending on the strategy this is either refused
            # outright or commits and permanently invalidates the ticket.
            competing = worker_json('put', db, 'phantom', '6', 'temp')
            if competing.get('patch_reserved'):
                outcome = 'reserved'
                self.assertEqual(worker_json('delete', db, 'phantom'),
                                 {'ok': True, 'evicted': 0})
            else:
                outcome = 'committed'
                self.assertEqual(worker_json('delete', db, 'phantom'),
                                 {'ok': True, 'evicted': 1})
            print('[patch] competing insert from another process ->', outcome, flush=True)

            # Even though the current rows now match the checked view exactly,
            # a committed competing write must not revive the ticket.
            if outcome == 'committed':
                with self.assertRaises(PatchConflict):
                    store.apply_patch(preview.token, [('put', 'a', 1, 'apple')])
                # A fresh preview over the identical view works normally.
                fresh = store.preview_patch(0, 10)
                self.assertEqual(fresh.rows, preview.rows)
                self.assertIsNone(store.close_patch(fresh.token))
            else:
                self.assertEqual(store.apply_patch(preview.token,
                                                   [('put', 'a', 1, 'apple')]), 0)
            # Either way the ticket is now closed out of the two-slot budget.
            self.assertIsNone(store.close_patch(preview.token))

            # Another process may still update the out-of-range key z and
            # rewrite the in-range rows with their original values.
            self.assertEqual(worker_json('put', db, 'z', '30', 'z-updated'),
                             {'ok': True, 'evicted': 0})
            self.assertEqual(worker_json('put', db, 'a', '1', 'apple'),
                             {'ok': True, 'evicted': 0})
            self.assertEqual(store.query(30, 40).rows, (('z', 30, 'z-updated'),))

            # The global key z may not be silently moved into the range: a
            # fresh checked view still refuses it as a foreign existing key.
            checked = store.preview_patch(0, 10)
            with self.assertRaises(ValueError):
                store.apply_patch(checked.token, [('put', 'z', 6, 'outside')])
            # A rejected batch does not consume the ticket.
            self.assertEqual(store.apply_patch(checked.token,
                                               [('put', 'b', 2, 'plum')]), 0)
            store.close_patch(checked.token)
            self.assertEqual(store.query(0, 10).rows,
                             (('a', 1, 'apple'), ('b', 2, 'plum')))

    def test_scenario_one_trigger_rollback_still_works(self):
        with TemporaryDirectory() as tmp:
            db = os.path.join(tmp, 'db')
            store = RangeStore(db)
            store.put('a', 4, 'old')
            store.query(0, 10)
            with closing(sqlite3.connect(db)) as conn, conn:
                conn.execute("CREATE TRIGGER stop BEFORE DELETE ON cached BEGIN "
                             "SELECT RAISE(ABORT, 'eviction failed'); END")
            with self.assertRaisesRegex(sqlite3.IntegrityError, 'eviction failed'):
                store.put('a', 12, 'new')
            self.assertEqual(store.query(0, 10).hit, True)
            self.assertEqual(store.query(0, 10).rows, (('a', 4, 'old'),))
            with closing(sqlite3.connect(db)) as conn, conn:
                conn.execute('DROP TRIGGER stop')
            # With a live ticket the same competing write is refused up front
            # and changes nothing at all.
            preview = store.preview_patch(0, 20)
            with self.assertRaises(PatchReserved):
                store.put('a', 12, 'new')
            self.assertEqual(store.query(0, 10).rows, (('a', 4, 'old'),))
            self.assertEqual(store.query(0, 10).hit, True)
            store.close_patch(preview.token)
            self.assertEqual(store.put('a', 12, 'new'), 1)

    def test_scenario_two_quota_swap_evictions_and_scan_handoff(self):
        with TemporaryDirectory() as tmp:
            db = os.path.join(tmp, 'source.db')
            store = self._seed(db)
            self.assertIsNone(store.start_scan('indexer', 0, 3, page_size=1))
            token_a, rows_a = store.scan_page('indexer')
            self.assertEqual(rows_a, (('a', 1, 'apple'),))
            self.assertEqual(store.prime_prefix(0, 0, 10), 2)
            for window in ((0, 3), (3, 10), (0, 10), (20, 40)):
                self.assertIs(store.query(*window).hit, False)
                self.assertIs(store.query(*window).hit, True)

            preview = store.preview_patch(0, 10)
            self.assertEqual(preview.rows, (('a', 1, 'apple'), ('b', 2, 'plum')))

            # Only moving a onto plum would strand a's unique 5-byte apple body
            # for the scan; the zero-byte quota refuses it before any change.
            with self.assertRaises(ScanHistoryFull) as caught:
                store.apply_patch(preview.token, [('put', 'a', 4, 'plum')])
            self.assertEqual(caught.exception.required_bytes, 5)
            self.assertEqual(caught.exception.max_history_bytes, QUOTA)
            print('[patch] single-edit quota rejection: required_bytes=%d quota=%d'
                  % (caught.exception.required_bytes, caught.exception.max_history_bytes),
                  flush=True)
            self.assertEqual(store.query(0, 10).hit, True)
            self.assertEqual(store.scan_page('indexer'), (token_a, rows_a))

            evicted = store.apply_patch(preview.token,
                                        [('put', 'a', 4, 'plum'), ('put', 'b', 2, 'apple')])
            self.assertEqual(evicted, 3)
            print('[patch] accepted swap evicted %d windows' % evicted, flush=True)

            # Exactly the in-range windows lost coverage; [20,40) still hits.
            for window, hit in (((0, 3), False), ((3, 10), False), ((0, 10), False),
                                ((20, 40), True)):
                self.assertIs(store.query(*window).hit, hit, window)
            self.assertEqual(store.query(20, 40).rows, (('z', 30, 'outside'),))

            # Prime coverage for ranks no write touched still proves emptiness
            # without reading a single primary row.
            proven = store.query_prefix(5, 10, limit=1, max_origin_rows=0)
            self.assertEqual(proven.rows, ())
            self.assertEqual(proven.origin_rows, 0)
            self.assertIs(proven.has_more, False)
            # Ranks whose rows moved or changed lost their coverage, so a
            # zero-budget read that would need them is refused, not guessed.
            with self.assertRaises(PrefixBudgetExceeded) as caught_prefix:
                store.query_prefix(0, 10, limit=1, max_origin_rows=0)
            print('[patch] unaffected prime ranks read with 0 source rows: %r'
                  % (proven.rows,), flush=True)

            # A reopened scan keeps its fixed view and still needs the old
            # bodies, which the batch retained instead of stranding them.
            reopened = RangeStore(db, max_history_bytes=QUOTA)
            self.assertEqual(reopened.scan_page('indexer'), (token_a, rows_a))
            self.assertEqual(reopened.ack_scan('indexer', token_a), True)
            token_b, rows_b = reopened.scan_page('indexer')
            self.assertEqual(rows_b, (('b', 2, 'plum'),))
            print('[patch] reopened scan redelivered %r then %r'
                  % (rows_a, rows_b), flush=True)

            live = reopened.query(0, 15)
            self.assertEqual(live.rows, (('b', 2, 'apple'), ('a', 4, 'plum')))
            self.assertIs(live.hit, False)
            print('[patch] live rows after commit:', live.rows, flush=True)
            reopened.close_scan('indexer')

    def test_scenario_three_crash_inside_apply_then_resume(self):
        with TemporaryDirectory() as tmp:
            db = os.path.join(tmp, 'source.db')
            store = self._seed(db)
            self.assertIsNone(store.start_scan('indexer', 0, 3, page_size=1))
            token_a, rows_a = store.scan_page('indexer')
            store.prime_prefix(0, 0, 10)
            for window in ((0, 3), (3, 10), (0, 10), (20, 40)):
                store.query(*window)
                self.assertIs(store.query(*window).hit, True)
            preview = store.preview_patch(0, 10)

            payload = edits_payload(('put', 'a', 4, 'plum'), ('put', 'b', 2, 'apple'))
            crash = run_worker('apply-crash', db, str(QUOTA), preview.token, payload)
            self.assertEqual(crash.returncode, 3)
            print('[patch] apply-crash exited with', crash.returncode, flush=True)

            reopened = RangeStore(db, max_history_bytes=QUOTA)
            self.assertEqual(reopened.query(0, 10).rows,
                             (('a', 1, 'apple'), ('b', 2, 'plum')))
            self.assertIs(reopened.query(0, 10).hit, True)
            self.assertIs(reopened.query(3, 10).hit, True)
            self.assertIs(reopened.query(20, 40).hit, True)
            # Primed [0,10) still covers the original rows with no fresh probe.
            result = reopened.query_prefix(0, 10, limit=1, max_origin_rows=0)
            self.assertEqual(result.rows, (('a', 1, 'apple'),))
            self.assertEqual(result.origin_rows, 0)
            self.assertEqual(reopened.scan_page('indexer'), (token_a, rows_a))

            evicted = reopened.apply_patch(preview.token,
                                          [('put', 'a', 4, 'plum'), ('put', 'b', 2, 'apple')])
            self.assertEqual(evicted, 3)

            # Reheat the affected windows, then resend in reverse order.
            for window in ((0, 3), (3, 10), (0, 10)):
                self.assertIs(reopened.query(*window).hit, False)
            self.assertEqual(reopened.apply_patch(
                preview.token,
                [('put', 'b', 2, 'apple'), ('put', 'a', 4, 'plum')]), 3)
            for window in ((0, 3), (3, 10), (0, 10)):
                self.assertIs(reopened.query(*window).hit, True)
            # Different edits through the same completed ticket are refused.
            with self.assertRaises(ValueError):
                reopened.apply_patch(preview.token, [('put', 'a', 4, 'apple')])
            reopened.close_patch(preview.token)
            with self.assertRaises(ValueError):
                reopened.apply_patch(preview.token, [('put', 'a', 4, 'plum')])
            with self.assertRaises(ValueError):
                reopened.close_patch(preview.token)
            reopened.close_scan('indexer')

    def test_scenario_three_injected_failure_keeps_ticket(self):
        with TemporaryDirectory() as tmp:
            db = os.path.join(tmp, 'db')
            store = self._seed(db)
            preview = store.preview_patch(0, 10)
            payload = edits_payload(('put', 'a', 4, 'plum'), ('put', 'b', 2, 'apple'))
            proc = run_worker('apply', db, '-', preview.token, payload)
            failure = json.loads(proc.stdout)
            self.assertEqual(failure, {'value_error': 'injected patch failure'})
            reopened = RangeStore(db)
            self.assertEqual(reopened.query(0, 10).rows,
                             (('a', 1, 'apple'), ('b', 2, 'plum')))
            self.assertIs(reopened.query(0, 10).hit, True)
            self.assertEqual(reopened.apply_patch(
                preview.token,
                [('put', 'a', 4, 'plum'), ('put', 'b', 2, 'apple')]), 1)
            self.assertEqual(reopened.query(0, 10).rows,
                             (('b', 2, 'apple'), ('a', 4, 'plum')))


class PatchRuleTests(unittest.TestCase):
    def test_preview_limits_tickets_and_busy_overlaps(self):
        with TemporaryDirectory() as tmp:
            db = os.path.join(tmp, 'db')
            store = RangeStore(db)
            store.put('a', 1, 'apple')
            # Booleans, reversed and out-of-range endpoints are invalid.
            for lo, hi in ((True, 10), (0, False), (5, 5), (10, 0), (-(2 ** 63) - 1, 0),
                           (0, 2 ** 63)):
                with self.assertRaises(ValueError):
                    store.preview_patch(lo, hi)
            # Adjacent tickets do not conflict, and completing one never
            # disturbs the other. Two retained tickets count even when both
            # are completed, until each is closed.
            first = store.preview_patch(0, 10)
            second = store.preview_patch(10, 20)
            with self.assertRaises(PatchBusy):
                store.preview_patch(5, 15)
            self.assertIsNone(store.close_patch(first.token))
            reused = store.preview_patch(0, 10)
            self.assertEqual(reused.rows, (('a', 1, 'apple'),))
            self.assertEqual(store.apply_patch(reused.token, [('put', 'a', 1, 'apple')]), 0)
            self.assertEqual(store.apply_patch(second.token, [('put', 'p', 12, 'x')]), 0)
            self.assertEqual(store.query(10, 20).rows, (('p', 12, 'x'),))
            with self.assertRaises(PatchBusy):
                store.preview_patch(30, 40)
            with self.assertRaises(ValueError):
                store.apply_patch(second.token, [('put', 'p', 12, 'y')])
            # Closing the completed adjacent ticket frees a slot without
            # touching the completed reused one.
            self.assertIsNone(store.close_patch(second.token))
            with self.assertRaises(ValueError):
                store.close_patch(first.token)
            with self.assertRaises(ValueError):
                store.close_patch('not-a-ticket')
            # Empty intervals can be checked and patched into existence.
            empty = store.preview_patch(25, 30)
            self.assertEqual(empty.rows, ())
            self.assertEqual(store.apply_patch(empty.token, [('put', 'n', 26, 'new')]), 0)
            self.assertEqual(store.query(25, 30).rows, (('n', 26, 'new'),))
            store.close_patch(reused.token)
            store.close_patch(empty.token)

    def test_preview_row_and_body_limits_do_not_issue_a_ticket(self):
        with TemporaryDirectory() as tmp:
            store = RangeStore(os.path.join(tmp, 'db'))
            for i in range(MAX_PATCH_ROWS + 1):
                store.put('k%05d' % i, i, 'v')
            with self.assertRaises(ValueError):
                store.preview_patch(0, MAX_PATCH_ROWS + 1)
            # No ticket was consumed by the over-row preview: the same range
            # still fits in two valid slots after the failed attempt.
            first = store.preview_patch(0, MAX_PATCH_ROWS // 2)
            second = store.preview_patch(MAX_PATCH_ROWS // 2, MAX_PATCH_ROWS)
            with self.assertRaises(PatchBusy):
                store.preview_patch(0, MAX_PATCH_ROWS)
            store.close_patch(first.token)
            store.close_patch(second.token)

            body_store = RangeStore(os.path.join(tmp, 'bodies'))
            # 14 × 320 KiB = 4.4 MiB of row bodies fits the 8 MiB check quota,
            # and repeated identical UTF-8 each count per row.
            body = 'x' * (MAX_BODY_BYTES // 2)
            for i in range(14):
                body_store.put('b%02d' % i, i * 2, body)
            self.assertEqual(len(body_store.preview_patch(0, 28).rows), 14)
            too_much = RangeStore(os.path.join(tmp, 'too-much'))
            for i in range(28):
                too_much.put('b%02d' % i, i * 2, body)
            with self.assertRaises(ValueError):
                too_much.preview_patch(0, 56)
            # A failed oversized check does not occupy either ticket slot.
            self.assertEqual(len(too_much.preview_patch(0, 28).rows), 14)

    def test_edit_validation_and_foreign_keys(self):
        with TemporaryDirectory() as tmp:
            db = os.path.join(tmp, 'db')
            store = RangeStore(db)
            store.put('a', 1, 'apple')
            store.put('z', 30, 'outside')
            preview = store.preview_patch(0, 10)
            token = preview.token
            bad_batches = (
                [],
                [('put', 'a', 1, 'apple')] * 17,
                [('put', 'a', 1, 'apple'), ('put', 'a', 2, 'apple')],
                [('put', '', 1, 'x')],
                [('put', 'a', True, 'x')],
                [('put', 'a', 1, 10)],
                [('delete',)],
                [('delete', '')],
                [('move', 'a')],
                [('put', 'zz', 11, 'x')],
                [('put', 'z', 1, 'x')],
                [('delete', 'z')],
                'not-a-list',
                [('put', 'a', 1, 'x' * (MAX_BODY_BYTES + 1))],
            )
            for edits in bad_batches:
                with self.assertRaises(ValueError, msg=repr(edits)):
                    store.apply_patch(token, edits)
            # Deleting a key absent from the whole store is a legal no-op.
            self.assertEqual(store.apply_patch(token, [('delete', 'ghost')]), 0)
            self.assertEqual(store.apply_patch(token, [('delete', 'ghost')]), 0)
            # The same edits are a resend; different edits are refused.
            with self.assertRaises(ValueError):
                store.apply_patch(token, [('put', 'a', 1, 'apple'),
                                          ('delete', 'ghost')])
            store.close_patch(token)

    def test_foreign_ticket_is_rejected(self):
        with TemporaryDirectory() as tmp:
            left = os.path.join(tmp, 'left.db')
            right = os.path.join(tmp, 'right.db')
            store = RangeStore(left)
            store.put('a', 1, 'apple')
            preview = store.preview_patch(0, 10)
            other = RangeStore(right)
            other.put('a', 1, 'apple')
            with self.assertRaises(ValueError):
                other.apply_patch(preview.token, [('put', 'a', 1, 'apple')])
            with self.assertRaises(ValueError):
                other.close_patch(preview.token)
            self.assertEqual(store.apply_patch(preview.token, [('put', 'a', 1, 'apple')]), 0)

    def test_tickets_survive_reopen_and_do_not_cross_handoff(self):
        with TemporaryDirectory() as tmp:
            source = os.path.join(tmp, 'source.db')
            target = os.path.join(tmp, 'target.db')
            store = RangeStore(source)
            store.put('a', 1, 'apple')
            preview = store.preview_patch(0, 10)
            handoff = RangeHandoff(source, target)
            handoff.prepare('move-p')
            standby = RangeStore(target)
            with self.assertRaises(HandoffOwnershipError) as caught:
                standby.preview_patch(0, 10)
            self.assertEqual(caught.exception.state, 'standby')
            # The source still owns the checked rows and its ticket.
            reopened = RangeStore(source)
            with self.assertRaises(PatchBusy):
                reopened.preview_patch(0, 5)
            self.assertEqual(reopened.apply_patch(preview.token, [('put', 'a', 1, 'apple')]), 0)

            handoff.seal('move-p')
            sealed = RangeStore(source)
            # A sealed source still serves its checked view, but may not patch.
            checked = sealed.preview_patch(0, 10)
            self.assertEqual(checked.rows, (('a', 1, 'apple'),))
            with self.assertRaises(HandoffOwnershipError) as caught:
                sealed.apply_patch(checked.token, [('put', 'a', 1, 'apple')])
            self.assertEqual(caught.exception.state, 'sealed')
            # Tickets are per-database: the target never sees the source token.
            target_store = RangeStore(target)
            with self.assertRaises(HandoffOwnershipError) as caught:
                target_store.apply_patch(preview.token, [('put', 'a', 1, 'apple')])
            self.assertEqual(caught.exception.state, 'standby')
            target_store.activate_handoff('move-p')
            fresh = target_store.preview_patch(0, 10)
            self.assertEqual(fresh.rows, (('a', 1, 'apple'),))
            with self.assertRaises(ValueError):
                target_store.apply_patch(preview.token, [('put', 'a', 1, 'apple')])
            self.assertEqual(target_store.apply_patch(fresh.token, [('put', 'a', 1, 'x')]), 0)


if __name__ == '__main__':
    unittest.main(verbosity=2)

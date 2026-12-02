"""Acceptance and unit tests for bounded prime slots and real-time prefix reads.

Run from this directory:

    python3 -B -m unittest -v test_prefix_reads
"""
import os
import sqlite3
import subprocess
import sys
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from range_cache import (MAX_BODY_BYTES, MAX_KEY_BYTES, MAX_PRIME_ROWS,
                         MAX_PRIME_WIDTH, PrefixBudgetExceeded, PrefixBusy,
                         RangeStore)

PROJECT_DIR = Path(__file__).resolve().parent


def run_worker(*args):
    return subprocess.run(
        [sys.executable, '-I', str(PROJECT_DIR / 'prefix_worker.py'), *args],
        cwd=PROJECT_DIR, capture_output=True, text=True, timeout=120)


def seed(store):
    store.put('a', 4, 'old-a')
    store.put('b', 6, 'bee')
    store.put('x', 12, 'ex')
    store.put('y', 18, 'why')


def build_initial_state(path):
    store = RangeStore(path)
    seed(store)
    # Two overlapping prime slots; [0,10) and [5,8) share ranks 5,6,7.
    assert store.prime_prefix(0, 0, 10) == 2
    assert store.prime_prefix(1, 5, 8) == 1
    # Warm the legacy whole-window cache as well.
    assert store.query(0, 10).hit is False
    assert store.query(10, 20).hit is False
    return store


class PrimePrefixAcceptanceTests(unittest.TestCase):
    def test_invalidation_reopen_failure_and_replacement_scenario(self):
        with TemporaryDirectory() as tmp:
            db = os.path.join(tmp, 'db')
            store = build_initial_state(db)

            # Zero budget: the primed ranks alone deliver the first row and
            # prove has_more even though [10,20) contains uncovered gaps.
            result = store.query_prefix(0, 20, limit=1, max_origin_rows=0)
            self.assertEqual(result.rows, (('a', 4, 'old-a'),))
            self.assertIs(result.has_more, True)
            self.assertEqual(result.origin_rows, 0)
            print('[prime] zero-budget first row before move:', result.rows,
                  'has_more=%s origin_rows=%d' % (result.has_more, result.origin_rows),
                  flush=True)

            # Moving a evicts exactly the two legacy hot windows.
            self.assertEqual(store.put('a', 11, 'new-a'), 2)
            # Ranks 4 and 11 lost prime coverage everywhere; with no budget the
            # gap cannot be probed and zero source rows are billed.
            with self.assertRaises(PrefixBudgetExceeded) as caught:
                store.query_prefix(0, 20, limit=1, max_origin_rows=0)
            self.assertEqual(caught.exception.origin_rows, 0)

            del store
            reopened = RangeStore(db)
            # The untouched ranks of both slots survive reopen: [5,10) still
            # proves b at rank 6 and emptiness at 7,8,9 with zero source rows.
            result = reopened.query_prefix(5, 10, limit=4, max_origin_rows=0)
            self.assertEqual(result.rows, (('b', 6, 'bee'),))
            self.assertIs(result.has_more, False)
            self.assertEqual(result.origin_rows, 0)
            # A fully covered, now-empty range returns an empty prefix.
            empty = reopened.query_prefix(7, 10, limit=4, max_origin_rows=0)
            self.assertEqual(empty.rows, ())
            self.assertIs(empty.has_more, False)
            self.assertEqual(empty.origin_rows, 0)
            print('[prime] after reopen, retained coverage reads:',
                  result.rows, 'and empty [7,10):', empty.rows, flush=True)

            # A no-op write (identical rank and body) preserves coverage.
            self.assertEqual(reopened.put('b', 6, 'bee'), 0)
            again = reopened.query_prefix(5, 10, limit=4, max_origin_rows=0)
            self.assertEqual(again.rows, (('b', 6, 'bee'),))
            self.assertIs(again.has_more, False)

            # The a move evicted both legacy windows; reheat them so the
            # rollback scenario below can prove they stay hot.
            self.assertIs(reopened.query(0, 10).hit, False)
            self.assertIs(reopened.query(10, 20).hit, False)
            self.assertIs(reopened.query(0, 10).hit, True)
            self.assertIs(reopened.query(10, 20).hit, True)

            # A real transaction failure (eviction DELETE aborting) must roll
            # the whole delete back, including prime invalidation.
            with closing(sqlite3.connect(db)) as conn, conn:
                conn.execute("CREATE TRIGGER stop_prime BEFORE DELETE ON prime_rows BEGIN "
                             "SELECT RAISE(ABORT, 'prime eviction failed'); END")
            with self.assertRaisesRegex(sqlite3.IntegrityError, 'prime eviction failed'):
                reopened.delete('b')
            with closing(sqlite3.connect(db)) as conn, conn:
                conn.execute('DROP TRIGGER stop_prime')
            # The rolled-back delete changed nothing: zero-budget coverage and
            # the legacy hot windows are both still intact.
            self.assertIs(reopened.query(0, 10).hit, True)
            self.assertIs(reopened.query(10, 20).hit, True)

            del reopened
            reopened = RangeStore(db)
            kept = reopened.query_prefix(5, 10, limit=4, max_origin_rows=0)
            self.assertEqual(kept.rows, (('b', 6, 'bee'),))
            self.assertIs(kept.has_more, False)
            # The legacy hot windows also survive the reopen.
            self.assertIs(reopened.query(0, 10).hit, True)
            self.assertIs(reopened.query(10, 20).hit, True)

            # A real delete removes b: neither slot may serve rank 6 anymore,
            # but the adjacent empty proofs stay readable.
            self.assertEqual(reopened.delete('b'), 1)
            with self.assertRaises(PrefixBudgetExceeded) as caught:
                reopened.query_prefix(5, 10, limit=4, max_origin_rows=0)
            self.assertEqual(caught.exception.origin_rows, 0)
            still_empty = reopened.query_prefix(7, 10, limit=4, max_origin_rows=0)
            self.assertEqual(still_empty.rows, ())
            self.assertIs(still_empty.has_more, False)

            # Re-priming restores the gap, then replacing a slot shrinks its
            # coverage to the new window.
            reopened.prime_prefix(0, 0, 10)
            fixed = reopened.query_prefix(5, 10, limit=4, max_origin_rows=0)
            self.assertEqual(fixed.rows, ())
            self.assertIs(fixed.has_more, False)
            reopened.prime_prefix(1, 0, 3)
            # Ranks 5..7 were only covered by slot 1 besides slot 0; slot 0
            # still covers them, so this replacement alone must not break them.
            still = reopened.query_prefix(7, 10, limit=4, max_origin_rows=0)
            self.assertIs(still.has_more, False)
            # Now replace slot 0 with a window that does not reach rank 7:
            # ranks 7..9 lose every slot and become unreadable at zero budget.
            reopened.prime_prefix(0, 0, 5)
            with self.assertRaises(PrefixBudgetExceeded):
                reopened.query_prefix(7, 10, limit=4, max_origin_rows=0)

    def test_overlapping_slots_do_not_duplicate_rows(self):
        with TemporaryDirectory() as tmp:
            store = RangeStore(os.path.join(tmp, 'db'))
            # Same-rank, multi-key fixture; the limit-th row lies on this rank.
            for key in ('k1', 'k2', 'k3', 'k4'):
                store.put(key, 7, 'body-' + key)
            store.put('tail', 9, 'tail')
            self.assertEqual(store.prime_prefix(0, 0, 10), 5)
            self.assertEqual(store.prime_prefix(1, 5, 8), 4)
            result = store.query_prefix(0, 10, limit=3, max_origin_rows=0)
            # Exact key ordering at the shared rank, no duplicated delivery.
            self.assertEqual(result.rows,
                             (('k1', 7, 'body-k1'), ('k2', 7, 'body-k2'),
                              ('k3', 7, 'body-k3')))
            self.assertIs(result.has_more, True)
            self.assertEqual(result.origin_rows, 0)
            full = store.query_prefix(0, 10, limit=128, max_origin_rows=0)
            self.assertEqual([row[0] for row in full.rows],
                             ['k1', 'k2', 'k3', 'k4', 'tail'])
            self.assertIs(full.has_more, False)
            print('[prime] overlapping slots key order:',
                  [row[0] for row in full.rows], flush=True)


class PrefixBudgetRuleTests(unittest.TestCase):
    def test_budget_accounting_and_origin_proofs(self):
        with TemporaryDirectory() as tmp:
            store = RangeStore(os.path.join(tmp, 'db'))
            seed(store)
            store.prime_prefix(0, 0, 10)
            # Rank 12 is uncovered; one source row proves the prefix and the
            # later confirmed row proves has_more.
            result = store.query_prefix(0, 20, limit=2, max_origin_rows=2)
            self.assertEqual([row[0] for row in result.rows], ['a', 'b'])
            self.assertIs(result.has_more, True)
            self.assertEqual(result.origin_rows, 2)
            # One source row already proves has_more (any confirmed row after
            # the prefix), so a single row of budget settles this read.
            one = store.query_prefix(0, 20, limit=2, max_origin_rows=1)
            self.assertEqual([row[0] for row in one.rows], ['a', 'b'])
            self.assertIs(one.has_more, True)
            self.assertEqual(one.origin_rows, 1)
            # Zero budget never probes the source at all: the open tail cannot
            # be settled and no apparently-complete answer is returned.
            with self.assertRaises(PrefixBudgetExceeded) as caught:
                store.query_prefix(0, 20, limit=2, max_origin_rows=0)
            self.assertEqual(caught.exception.origin_rows, 0)
            # Proving emptiness costs no row fees when coverage is complete.
            empty = store.query_prefix(7, 9, limit=4, max_origin_rows=0)
            self.assertEqual(empty.rows, ())
            self.assertIs(empty.has_more, False)
            # Prefix reads neither prime slots nor warm the legacy cache.
            with closing(sqlite3.connect(store.path)) as conn:
                self.assertEqual(conn.execute(
                    'SELECT COUNT(*) FROM cached').fetchone()[0], 0)
            # has_more=False over an uncovered tail needs the whole tail
            # excluded; x and y are the two remaining source rows.
            tail = store.query_prefix(10, 20, limit=1, max_origin_rows=2)
            self.assertEqual(tail.rows, (('x', 12, 'ex'),))
            self.assertIs(tail.has_more, True)
            self.assertEqual(tail.origin_rows, 2)
            # Asking for everything with one row of budget: the single billed
            # row is the whole prefix, but has_more cannot be settled and no
            # apparently-complete answer is returned.
            with self.assertRaises(PrefixBudgetExceeded) as caught:
                store.query_prefix(10, 20, limit=128, max_origin_rows=1)
            self.assertEqual(caught.exception.origin_rows, 1)
            # Proving has_more=False needs one unit of headroom: a cap above
            # the real row count lets an under-full batch prove exhaustion.
            enough = store.query_prefix(10, 20, limit=128, max_origin_rows=3)
            self.assertEqual([row[0] for row in enough.rows], ['x', 'y'])
            self.assertIs(enough.has_more, False)
            self.assertEqual(enough.origin_rows, 2)

    def test_same_rank_body_rewrite_only_drops_that_rank(self):
        with TemporaryDirectory() as tmp:
            store = RangeStore(os.path.join(tmp, 'db'))
            seed(store)
            store.prime_prefix(0, 0, 10)
            store.put('b', 6, 'changed-bee')  # same rank, new body
            # Rank 6 is gone from coverage; rank 4 and the empty ranks remain.
            self.assertEqual(
                store.query_prefix(0, 5, limit=4, max_origin_rows=0).rows,
                (('a', 4, 'old-a'),))
            self.assertEqual(
                store.query_prefix(7, 10, limit=4, max_origin_rows=0).rows, ())
            with self.assertRaises(PrefixBudgetExceeded):
                store.query_prefix(5, 7, limit=4, max_origin_rows=0)
            # A fresh probe returns the new body from one billed source row;
            # has_more still needs the empty tail rank excluded at no row cost.
            result = store.query_prefix(5, 7, limit=4, max_origin_rows=2)
            self.assertEqual(result.rows, (('b', 6, 'changed-bee'),))
            self.assertIs(result.has_more, False)
            self.assertEqual(result.origin_rows, 1)
            # With the budget exactly spent on the one required row, the empty
            # tail gap cannot be settled and no partial answer is returned.
            with self.assertRaises(PrefixBudgetExceeded) as caught:
                store.query_prefix(5, 7, limit=4, max_origin_rows=1)
            self.assertEqual(caught.exception.origin_rows, 1)

    def test_validation_and_prime_limits(self):
        with TemporaryDirectory() as tmp:
            store = RangeStore(os.path.join(tmp, 'db'))
            for bad_slot in (-1, 8, True, 1.0):
                with self.assertRaises(ValueError):
                    store.prime_prefix(bad_slot, 0, 10)
            for bad in ((0, 0), (10, 0), (-(2 ** 63) - 1, 0), (0, 2 ** 63),
                        (True, 5), (0, False)):
                with self.assertRaises(ValueError):
                    store.prime_prefix(0, *bad)
            with self.assertRaises(ValueError):
                store.prime_prefix(0, 0, MAX_PRIME_WIDTH + 1)
            for i in range(MAX_PRIME_ROWS + 1):
                store.put('k%04d' % i, i, 'v')
            with self.assertRaises(ValueError):
                store.prime_prefix(0, 0, MAX_PRIME_ROWS + 1)
            # The failed prime created no slot at all.
            with closing(sqlite3.connect(store.path)) as conn:
                self.assertEqual(conn.execute(
                    'SELECT COUNT(*) FROM prime_slots').fetchone()[0], 0)
            big_key = 'k' * (MAX_KEY_BYTES + 1)
            store.put(big_key, 1000, 'v')
            with self.assertRaises(ValueError):
                store.prime_prefix(1, 1000, 1001)
            store.put('big', 2000, 'x' * (MAX_BODY_BYTES + 1))
            with self.assertRaises(ValueError):
                store.prime_prefix(1, 2000, 2001)

            for bad in ((0, 0), (True, 5), (5, 4)):
                with self.assertRaises(ValueError):
                    store.query_prefix(*bad, limit=1, max_origin_rows=0)
            for bad_limit in (0, 129, True, 2.0):
                with self.assertRaises(ValueError):
                    store.query_prefix(0, 10, limit=bad_limit, max_origin_rows=0)
            for bad_budget in (-1, 257, False, 1.5):
                with self.assertRaises(ValueError):
                    store.query_prefix(0, 10, limit=1, max_origin_rows=bad_budget)
            with self.assertRaises(ValueError):
                store.query_prefix(0, 10, limit=1, max_origin_rows=0,
                                   before_origin='nope')

    def test_failed_prime_keeps_the_old_slot(self):
        with TemporaryDirectory() as tmp:
            db = os.path.join(tmp, 'db')
            store = RangeStore(db)
            store.put('a', 1, 'x')
            self.assertEqual(store.prime_prefix(0, 0, 10), 1)
            # A real transaction failure inside the slot replacement aborts
            # the whole transaction, restoring the old slot. The trigger fires
            # on prime_gaps, which is written after the old rows were deleted.
            with closing(sqlite3.connect(db)) as conn, conn:
                conn.execute("CREATE TRIGGER stop_prime BEFORE INSERT ON prime_gaps BEGIN "
                             "SELECT RAISE(ABORT, 'prime replace failed'); END")
            with self.assertRaisesRegex(sqlite3.IntegrityError, 'prime replace failed'):
                store.prime_prefix(0, 0, 10)
            with closing(sqlite3.connect(db)) as conn, conn:
                conn.execute('DROP TRIGGER stop_prime')
            # The old slot still serves its full committed view at zero
            # budget, including the gap proofs, after reopen.
            old = store.query_prefix(0, 10, limit=4, max_origin_rows=0)
            self.assertEqual(old.rows, (('a', 1, 'x'),))
            self.assertIs(old.has_more, False)
            del store
            reopened = RangeStore(db).query_prefix(0, 10, limit=4, max_origin_rows=0)
            self.assertEqual(reopened.rows, (('a', 1, 'x'),))
            self.assertIs(reopened.has_more, False)


class ConcurrentPrefixTests(unittest.TestCase):
    def test_callback_commit_keeps_one_consistent_view(self):
        with TemporaryDirectory() as tmp:
            db = os.path.join(tmp, 'db')
            store = build_initial_state(db)
            calls = []

            def before_origin(lo, hi):
                calls.append((lo, hi))
                # Another process performs the same a move through the public
                # API and exits only after its commit is durable.
                proc = run_worker('move', db, 'a', '4', '11', 'new-a')
                self.assertEqual(proc.returncode, 0, proc.stderr)

            result = store.query_prefix(0, 20, limit=3, max_origin_rows=3,
                                        before_origin=before_origin)
            # The callback fires at least once, always over the first gap.
            self.assertGreaterEqual(len(calls), 1)
            self.assertEqual(calls[0], (10, 20))
            old_view = (('a', 4, 'old-a'), ('b', 6, 'bee'), ('x', 12, 'ex'))
            new_view = (('b', 6, 'bee'), ('a', 11, 'new-a'), ('x', 12, 'ex'))
            self.assertIn(result.rows, (old_view, new_view))
            self.assertIs(result.has_more, True)
            # Old view needs 2 origin rows (x then y); the new view needs 3;
            # retries after reselection bill discarded rows as well, so only
            # the per-call total budget is a hard upper bound.
            self.assertGreaterEqual(result.origin_rows, 2)
            self.assertLessEqual(result.origin_rows, 3)
            print('[prime] concurrent read order:',
                  [(row[0], row[1]) for row in result.rows],
                  'origin_rows=%d' % result.origin_rows, flush=True)

            # A fresh request observes the committed move.
            fresh = RangeStore(db).query_prefix(0, 20, limit=4, max_origin_rows=4)
            self.assertEqual([(row[0], row[1]) for row in fresh.rows],
                             [('b', 6), ('a', 11), ('x', 12), ('y', 18)])
            self.assertEqual(fresh.rows[1], ('a', 11, 'new-a'))

            # The failed low-budget read raises explicitly and changes no
            # coverage; adding budget lets the same prefix be read again.
            with self.assertRaises(PrefixBudgetExceeded) as caught:
                store.query_prefix(0, 20, limit=3, max_origin_rows=1)
            self.assertGreaterEqual(caught.exception.origin_rows, 1)
            recovered = store.query_prefix(0, 20, limit=3, max_origin_rows=4)
            self.assertEqual([(row[0], row[1]) for row in recovered.rows],
                             [('b', 6), ('a', 11), ('x', 12)])
            self.assertIs(recovered.has_more, True)

    def test_callback_commit_may_keep_the_old_committed_view(self):
        with TemporaryDirectory() as tmp:
            db = os.path.join(tmp, 'db')
            store = RangeStore(db)
            seed(store)
            store.prime_prefix(0, 0, 10)
            calls = []

            def before_origin(lo, hi):
                calls.append((lo, hi))
                # A concurrent commit moves a into the unprimed tail.
                proc = run_worker('move', db, 'a', '4', '11', 'new-a')
                self.assertEqual(proc.returncode, 0, proc.stderr)

            # limit=3: the cached prefix holds two rows (a, b), so the source
            # probe needs one more plus the has_more witness. The read settles
            # on one committed view; the worker's move is idempotent, so a
            # possible reselection callback re-runs it as a sequence-preserving
            # no-op and the second probe sees the fresh view.
            result = store.query_prefix(0, 20, limit=3, max_origin_rows=4,
                                        before_origin=before_origin)
            self.assertGreaterEqual(len(calls), 1)
            self.assertEqual(calls[0], (10, 20))
            old_view = (('a', 4, 'old-a'), ('b', 6, 'bee'), ('x', 12, 'ex'))
            new_view = (('b', 6, 'bee'), ('a', 11, 'new-a'), ('x', 12, 'ex'))
            self.assertIn(result.rows, (old_view, new_view))
            self.assertIs(result.has_more, True)
            # The old view needs 2 origin rows (x, y); the new view needs 3,
            # and discarded rows from a reselect attempt are billed separately.
            self.assertGreaterEqual(result.origin_rows, 2)
            self.assertLessEqual(result.origin_rows, 4)
            print('[prime] old committed view retained:',
                  [(row[0], row[1]) for row in result.rows],
                  'origin_rows=%d' % result.origin_rows, flush=True)
            # The next request is a fresh view and observes the committed move.
            fresh = RangeStore(db).query_prefix(0, 20, limit=4, max_origin_rows=4)
            self.assertEqual([(row[0], row[1]) for row in fresh.rows],
                             [('b', 6), ('a', 11), ('x', 12), ('y', 18)])

    def test_callback_without_conflicting_commit_keeps_the_old_view(self):
        with TemporaryDirectory() as tmp:
            db = os.path.join(tmp, 'db')
            store = RangeStore(db)
            seed(store)
            store.prime_prefix(0, 0, 10)
            calls = []

            def before_origin(lo, hi):
                calls.append((lo, hi))
                # The callback does real work and even opens a transaction,
                # but commits nothing that changes the store view, so the
                # selected committed view stays valid and is retained.
                with closing(sqlite3.connect(db, timeout=10)) as conn, conn:
                    conn.execute('CREATE TABLE IF NOT EXISTS side_signal (n INTEGER)')
                    conn.execute('INSERT INTO side_signal VALUES (1)')

            result = store.query_prefix(0, 20, limit=3, max_origin_rows=2,
                                        before_origin=before_origin)
            self.assertEqual(calls, [(10, 20)])
            # One capped source probe delivers x and the y witness together,
            # settling the whole read on the single original view.
            self.assertEqual(result.rows,
                             (('a', 4, 'old-a'), ('b', 6, 'bee'), ('x', 12, 'ex')))
            self.assertIs(result.has_more, True)
            self.assertEqual(result.origin_rows, 2)
            print('[prime] old committed view retained with non-conflicting '
                  'callback:', [(row[0], row[1]) for row in result.rows],
                  'origin_rows=%d' % result.origin_rows, flush=True)

    def test_persistent_conflict_raises_prefix_busy(self):
        with TemporaryDirectory() as tmp:
            store = RangeStore(os.path.join(tmp, 'db'))
            seed(store)
            # No prime coverage at all; a large limit forces several capped
            # source probes, each of which rechecks the committed view.
            attempts = {'n': 0}

            def before_origin(lo, hi):
                attempts['n'] += 1
                # Commit a real sequence advance on a separate connection
                # before every source probe so the selected view is stale.
                with closing(sqlite3.connect(store.path, timeout=10)) as conn, conn:
                    conn.execute("UPDATE scan_meta SET value=value+1 "
                                 "WHERE key='prime_commit_seq'")

            with self.assertRaises(PrefixBusy):
                store.query_prefix(0, 20, limit=128, max_origin_rows=16,
                                   before_origin=before_origin)
            self.assertGreater(attempts['n'], 1)

    def test_callback_exception_propagates_unchanged(self):
        with TemporaryDirectory() as tmp:
            store = RangeStore(os.path.join(tmp, 'db'))
            seed(store)

            def boom(lo, hi):
                raise RuntimeError('callback failure')

            with self.assertRaisesRegex(RuntimeError, 'callback failure'):
                store.query_prefix(0, 20, limit=1, max_origin_rows=4,
                                   before_origin=boom)


if __name__ == '__main__':
    unittest.main(verbosity=2)

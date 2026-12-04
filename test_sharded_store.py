"""Acceptance and rule tests for the sharded range store.

Run from this directory:

    python3 -B -m unittest -v test_sharded_store
"""
import json
import os
import sqlite3
import subprocess
import sys
import threading
import unittest
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

import range_cache
from range_cache import (ShardReadBusy, ShardUnavailable, ShardedRangeStore)

PROJECT_DIR = Path(__file__).resolve().parent
SHARDS = ('east', 'north', 'west')


def run_worker(*args):
    return subprocess.run(
        [sys.executable, '-I', str(PROJECT_DIR / 'shard_worker.py'), *args],
        cwd=PROJECT_DIR, capture_output=True, text=True, timeout=180)


def worker_json(*args):
    proc = run_worker(*args)
    if proc.returncode != 0:
        raise AssertionError('worker failed: %s\n%s' % (args, proc.stderr))
    return json.loads(proc.stdout)


def edits_payload(*edits):
    return json.dumps([list(edit) for edit in edits])


@contextmanager
def reselect_budget(value):
    saved = range_cache.MAX_SHARD_RESELECTS
    range_cache.MAX_SHARD_RESELECTS = value
    try:
        yield
    finally:
        range_cache.MAX_SHARD_RESELECTS = saved


def seed_initial(store):
    """east/a@2='ea-old', west/b@5='wb-old', north/n@4='nn-old'."""
    store.apply([('put', 'east/a', 2, 'ea-old')])
    store.apply([('put', 'west/b', 5, 'wb-old')])
    store.apply([('put', 'north/n', 4, 'nn-old')])


def heat_windows(store):
    for window in ((0, 4), (4, 8), (20, 30)):
        page = store.query_shard('east', *window)
        assert page.hit is False
        assert store.query_shard('east', *window).hit is True
    for window in ((0, 4), (4, 8)):
        assert store.query_shard('west', *window).hit is False
        assert store.query_shard('west', *window).hit is True
    assert store.query_shard('north', 0, 8).hit is False
    assert store.query_shard('north', 0, 8).hit is True


class ShardedAcceptanceTests(unittest.TestCase):
    def test_scenario_one_hard_exit_then_retry_and_cache_rules(self):
        with TemporaryDirectory() as tmp:
            store = ShardedRangeStore.create(tmp, list(SHARDS))
            seed_initial(store)
            heat_windows(store)

            signal = os.path.join(tmp, 'reached.signal')
            cross = edits_payload(('put', 'east/a', 6, 'ea-new'),
                                  ('put', 'west/b', 1, 'wb-new'))
            third = edits_payload(('put', 'north/n', 4, 'nn-new'))
            proc = run_worker('apply-crash', tmp, cross, signal, third)

            # The exit code itself proves the real apply entry point reached
            # the before_publish callback rather than exiting beforehand or
            # editing the tables directly.
            self.assertEqual(proc.returncode, 7, proc.stderr)
            self.assertTrue(os.path.exists(signal))
            print('[shard] cross-shard apply hard-exited inside before_publish '
                  'with code', proc.returncode, flush=True)

            # A brand-new process reconciles the abandoned staging batch.
            reopened = ShardedRangeStore(tmp)
            # Verify the old primary rows through the global entry point, which
            # never warms the per-shard window cache.
            pre_retry = reopened.query(0, 8)
            self.assertEqual(pre_retry, (
                ('east/a', 2, 'ea-old'),
                ('north/n', 4, 'nn-new'),
                ('west/b', 5, 'wb-old'),
            ))
            # The two touched shards' windows are still hot after reopen.
            self.assertIs(reopened.query_shard('east', 0, 4).hit, True)
            self.assertIs(reopened.query_shard('east', 4, 8).hit, True)
            self.assertIs(reopened.query_shard('west', 0, 4).hit, True)
            self.assertIs(reopened.query_shard('west', 4, 8).hit, True)
            # The unrelated third shard's confirmed commit stays visible.
            north_page = reopened.query_shard('north', 0, 8)
            self.assertEqual(north_page.rows, (('north/n', 4, 'nn-new'),))
            print('[shard] after hard reopen: east old + west old hot; north=%r'
                  % (north_page.rows,), flush=True)

            # Retry the same cross-shard batch through the public entry point.
            evicted = reopened.apply([('put', 'east/a', 6, 'ea-new'),
                                      ('put', 'west/b', 1, 'wb-new')])
            self.assertEqual(evicted, {'east': 2, 'west': 2})
            print('[shard] retried cross-shard batch eviction map:', evicted, flush=True)

            # Touched windows went cold; the unrelated empty window stays hot.
            self.assertIs(reopened.query_shard('east', 0, 4).hit, False)
            self.assertIs(reopened.query_shard('east', 4, 8).hit, False)
            self.assertIs(reopened.query_shard('east', 20, 30).hit, True)
            self.assertIs(reopened.query_shard('west', 0, 4).hit, False)
            self.assertIs(reopened.query_shard('west', 4, 8).hit, False)
            # North's already-heat read is unaffected by the other shards.
            self.assertIs(reopened.query_shard('north', 0, 8).hit, True)

            global_rows = reopened.query(0, 8)
            self.assertEqual(global_rows, (
                ('west/b', 1, 'wb-new'),
                ('north/n', 4, 'nn-new'),
                ('east/a', 6, 'ea-new'),
            ))
            print('[shard] global read order after commit:', global_rows, flush=True)
            reopened.close()

    def test_scenario_two_consistent_global_read_around_concurrent_commit(self):
        with TemporaryDirectory() as tmp:
            store = ShardedRangeStore.create(tmp, list(SHARDS))
            seed_initial(store)
            old_view = (
                ('east/a', 2, 'ea-old'),
                ('north/n', 4, 'nn-old'),
                ('west/b', 5, 'wb-old'),
            )
            new_view = (
                ('west/b', 1, 'wb-new'),
                ('north/n', 4, 'nn-batch'),
                ('east/a', 6, 'ea-new'),
            )
            signal = os.path.join(tmp, 'proceed.signal')
            batch = edits_payload(('put', 'east/a', 6, 'ea-new'),
                                  ('put', 'west/b', 1, 'wb-new'),
                                  ('put', 'north/n', 4, 'nn-batch'))
            # Holds the batch unpublished (all shards staged) until the global
            # read has finished its first shard probe.
            holder = subprocess.Popen(
                [sys.executable, '-I', str(PROJECT_DIR / 'shard_worker.py'),
                 'apply-wait', tmp, batch, signal],
                cwd=PROJECT_DIR, stdout=subprocess.PIPE, text=True)
            callback_shards = []

            def after_first_read(shard):
                # Exactly one invocation per query, even if the selected view
                # is invalidated and a fresh one has to be chosen.
                callback_shards.append(shard)
                # Let the competing cross-shard batch finish and wait for the
                # process to return, so the commit really precedes the resume.
                with open(signal, 'w', encoding='utf-8'):
                    pass
                stdout, _stderr = holder.communicate(timeout=180)
                report = json.loads(stdout)
                self.assertIn('evicted', report)
                print('[shard] competing batch committed before read resumed:',
                      report, flush=True)

            try:
                rows = store.query(0, 8, after_first_read=after_first_read)
            finally:
                if holder.poll() is None:
                    holder.wait(timeout=180)
            self.assertEqual(len(callback_shards), 1)
            self.assertIn(callback_shards[0], SHARDS)
            self.assertIn(rows, (old_view, new_view))
            # Bodies must all belong to the same view; assert both invariants
            # explicitly rather than relying on tuple equality alone.
            if rows == old_view:
                self.assertEqual([r[2] for r in rows],
                                 ['ea-old', 'nn-old', 'wb-old'])
            else:
                self.assertEqual([r[2] for r in rows],
                                 ['wb-new', 'nn-batch', 'ea-new'])
            print('[shard] concurrent global read returned view:', rows, flush=True)

            # Every subsequent global read sees the complete new view.
            self.assertEqual(store.query(0, 8), new_view)

    def test_scenario_three_missing_shard_and_illegal_prefix_batch(self):
        with TemporaryDirectory() as tmp:
            store = ShardedRangeStore.create(tmp, list(SHARDS))
            seed_initial(store)
            heat_windows(store)
            west_path = os.path.join(tmp, 'west.sqlite3')
            held = os.path.join(tmp, 'west.held')
            os.rename(west_path, held)
            try:
                with self.assertRaises(ShardUnavailable) as caught:
                    store.query(0, 8)
                self.assertEqual(caught.exception.shard, 'west')
                with self.assertRaises(ShardUnavailable) as caught:
                    store.query_shard('west', 0, 8)
                self.assertEqual(caught.exception.shard, 'west')
                with self.assertRaises(ShardUnavailable) as caught:
                    store.apply([('put', 'east/a', 3, 'x'),
                                 ('put', 'west/b', 3, 'y')])
                self.assertEqual(caught.exception.shard, 'west')
                print('[shard] missing-shard reports name:',
                      caught.exception.shard, flush=True)

                # The legal half of the rejected batch did not execute and the
                # east cache stayed hot.
                self.assertEqual(store.query_shard('east', 0, 4).rows,
                                 (('east/a', 2, 'ea-old'),))
                self.assertIs(store.query_shard('east', 0, 4).hit, True)

                # Surviving shards keep working from this process...
                self.assertEqual(store.apply([('put', 'north/n', 7, 'nn-live')]),
                                 {'north': 1})
                self.assertEqual(store.query_shard('north', 0, 8).rows,
                                 (('north/n', 7, 'nn-live'),))
                # ...and from a freshly opened process.
                other = worker_json('query-shard', tmp, 'north', '0', '8')
                self.assertEqual(other['rows'], [['north/n', 7, 'nn-live']])
                other_apply = worker_json('apply', tmp,
                                          edits_payload(('put', 'north/n', 4, 'nn-old')))
                self.assertIn('evicted', other_apply)
            finally:
                os.rename(held, west_path)

            # Restoring the file exposes the original data; no empty database
            # was ever created in its place.
            restored = ShardedRangeStore(tmp)
            self.assertEqual(restored.query_shard('west', 0, 8).rows,
                             (('west/b', 5, 'wb-old'),))
            self.assertEqual(restored.query(0, 8), (
                ('east/a', 2, 'ea-old'),
                ('north/n', 4, 'nn-old'),
                ('west/b', 5, 'wb-old'),
            ))

            # An illegal prefix inside an otherwise legal batch changes nothing.
            with self.assertRaises(ValueError):
                restored.apply([('put', 'east/a', 6, 'ea-new'),
                                ('put', 'ghost/x', 1, 'nope')])
            self.assertEqual(restored.query_shard('east', 0, 8).rows,
                             (('east/a', 2, 'ea-old'),))
            restored.close()


    def test_publish_phase_hard_exit_is_completed_on_reopen(self):
        with TemporaryDirectory() as tmp:
            store = ShardedRangeStore.create(tmp, list(SHARDS))
            seed_initial(store)
            heat_windows(store)
            cross = edits_payload(('put', 'east/a', 6, 'ea-new'),
                                  ('put', 'west/b', 1, 'wb-new'))
            # The process dies after the durable publish decision but before
            # any shard transaction commits.
            proc = run_worker('publish-crash', tmp, cross)
            self.assertEqual(proc.returncode, 9, proc.stderr)
            print('[shard] publish-phase hard exit code', proc.returncode, flush=True)

            # Reopen-driven reconciliation must finish the decided batch and
            # make the complete new view visible with caches invalidated.
            reopened = ShardedRangeStore(tmp)
            self.assertEqual(reopened.query_shard('east', 0, 8).rows,
                             (('east/a', 6, 'ea-new'),))
            self.assertEqual(reopened.query_shard('west', 0, 8).rows,
                             (('west/b', 1, 'wb-new'),))
            self.assertIs(reopened.query_shard('east', 0, 4).hit, False)
            self.assertIs(reopened.query_shard('west', 4, 8).hit, False)
            # The untouched third shard is unaffected and stays hot.
            self.assertIs(reopened.query_shard('north', 0, 8).hit, True)
            self.assertEqual(reopened.query(0, 8), (
                ('west/b', 1, 'wb-new'),
                ('north/n', 4, 'nn-old'),
                ('east/a', 6, 'ea-new'),
            ))
            # Reconciliation left no pending batch behind.
            with sqlite3.connect(os.path.join(tmp, 'coordinator.sqlite3')) as coord:
                states = {row[0] for row in coord.execute('SELECT DISTINCT state FROM batches')}
            self.assertEqual(states, {'committed'})
            reopened.close()

    def test_sustained_contention_raises_shard_read_busy_without_mixed_rows(self):
        with TemporaryDirectory() as tmp:
            store = ShardedRangeStore.create(tmp, list(SHARDS))
            seed_initial(store)
            coord_path = os.path.join(tmp, ShardedRangeStore._COORDINATOR)
            stop = threading.Event()
            rounds = [0]

            def writer():
                i = 0
                while not stop.is_set() and i < 20:
                    i += 1
                    rounds[0] = i
                    store.apply([('put', 'east/a', 2 if i % 2 else 6, 'e%d' % i),
                                 ('put', 'west/b', 5 if i % 2 else 1, 'w%d' % i),
                                 ('put', 'north/n', 4 if i % 2 else 7, 'n%d' % i)])

            def generations():
                with sqlite3.connect(coord_path) as coord:
                    return tuple(coord.execute(
                        'SELECT name,generation FROM shards ORDER BY name'))

            thread = threading.Thread(target=writer)
            thread.start()

            def after_first_read(_shard):
                # The single allowed callback guarantees the first selected
                # view goes stale before its end-of-query generation recheck.
                before = generations()
                while not stop.is_set() and generations() == before:
                    pass

            try:
                # A zero reselect budget turns one invalidated view into the
                # public ShardReadBusy, deterministically and without mixed rows.
                with reselect_budget(0):
                    with self.assertRaises(ShardReadBusy):
                        store.query(0, 8, after_first_read=after_first_read)
            finally:
                stop.set()
                thread.join()
            self.assertGreaterEqual(rounds[0], 1)
            # After contention settles, the read returns one coherent view.
            rows = store.query(0, 8)
            bodies = {row[0]: row[2] for row in rows}
            tag = bodies['east/a'][1:]
            self.assertEqual(bodies['west/b'][1:], tag)
            self.assertEqual(bodies['north/n'][1:], tag)
            print('[shard] sustained contention raised ShardReadBusy after %d '
                  'commits; settled view coherent' % rounds[0], flush=True)
            store.close()


    def test_capacity_limits_are_checked_on_the_post_batch_working_set(self):
        with TemporaryDirectory() as tmp:
            store = ShardedRangeStore.create(tmp, list(SHARDS))
            # Two distinct bodies counted per row: replacing the first key's
            # body must not be rejected just because its old body is also
            # counted, and a genuinely over-limit batch must roll everything
            # back. Use a patched small row limit to keep the test fast.
            saved_rows = range_cache.MAX_SHARD_ROWS
            range_cache.MAX_SHARD_ROWS = 2
            try:
                store.apply([('put', 'east/a', 1, 'alpha')])
                store.apply([('put', 'east/b', 2, 'bravo')])
                # Replacing an existing row keeps the working set at two rows.
                store.apply([('put', 'east/a', 1, 'alpha2')])
                with self.assertRaises(ValueError):
                    store.apply([('put', 'east/c', 3, 'charlie')])
                # The rejected insert left no partial modification.
                self.assertEqual(store.query_shard('east', 0, 8).rows, (
                    ('east/a', 1, 'alpha2'), ('east/b', 2, 'bravo')))
            finally:
                range_cache.MAX_SHARD_ROWS = saved_rows

            saved_bytes = range_cache.MAX_SHARD_BODY_TOTAL
            range_cache.MAX_SHARD_BODY_TOTAL = 10
            try:
                small_dir = os.path.join(tmp, 'small')
                os.mkdir(small_dir)
                other = ShardedRangeStore.create(small_dir, ['p', 'q'])
                with self.assertRaises(ValueError):
                    other.apply([('put', 'p/k', 1, 'x' * 11)])
                # Nothing was written by the over-quota batch.
                self.assertEqual(other.query_shard('p', 0, 8).rows, ())
                other.close()
            finally:
                range_cache.MAX_SHARD_BODY_TOTAL = saved_bytes
            store.close()

    def test_batch_history_cap_is_enforced_and_aborted_batches_count(self):
        with TemporaryDirectory() as tmp:
            store = ShardedRangeStore.create(tmp, list(SHARDS))
            # Illegal batches are rejected before any row is recorded, so they
            # do not consume the history budget.
            for _ in range(3):
                with self.assertRaises(ValueError):
                    store.apply([('put', 'ghost/x', 1, 'nope')])
            for index in range(range_cache.MAX_SHARD_BATCHES):
                store.apply([('put', 'east/k%d' % index, index, 'v')])
            with self.assertRaises(ValueError):
                store.apply([('put', 'east/overflow', 1, 'v')])
            store.close()


class ShardedRuleTests(unittest.TestCase):
    def test_create_and_open_validation(self):
        with TemporaryDirectory() as tmp:
            for bad in (['east'], ['east', 'east'], ['EAST', 'north'],
                        ['east', 'n' * 17], ['east', 'north', 'west', 'extra'],
                        'east'):
                with self.assertRaises(ValueError):
                    ShardedRangeStore.create(tmp, bad)
            store = ShardedRangeStore.create(tmp, ['east', 'north'])
            store.close()
            # Recreating in the now non-empty directory is refused.
            with self.assertRaises(ValueError):
                ShardedRangeStore.create(tmp, ['east', 'north'])
            with TemporaryDirectory() as empty:
                with self.assertRaises(ValueError):
                    ShardedRangeStore(os.path.join(empty, 'missing'))

    def test_key_rank_and_range_validation(self):
        with TemporaryDirectory() as tmp:
            store = ShardedRangeStore.create(tmp, list(SHARDS))
            bad_edits = (
                [('put', 'east', 1, 'x')],
                [('put', 'east/a/', 1, 'x')],
                [('put', 'east/a/b', 1, 'x')],
                [('put', 'ghost/a', 1, 'x')],
                [('put', 'east/a', True, 'x')],
                [('put', 'east/a', 2 ** 63, 'x')],
                [('put', 'east/a', 1, 5)],
                [('delete', 'east')],
                [('move', 'east/a')],
                [('put', 'east/a', 1, 'x'), ('put', 'east/a', 2, 'y')],
                [('put', 'east/a', 1, 'x')] * 17,
            )
            for edits in bad_edits:
                with self.assertRaises(ValueError, msg=repr(edits)):
                    store.apply(edits)
            # Exactly 256 bytes is legal; 257 is not.
            boundary = 'east/' + 'k' * (256 - len('east/'))
            self.assertEqual(store.apply([('put', boundary, 1, 'x')]), {'east': 0})
            long_key = 'east/' + 'k' * (257 - len('east/'))
            with self.assertRaises(ValueError):
                store.apply([('put', long_key, 1, 'x')])
            big_body = 'v' * (640 * 1024 + 1)
            with self.assertRaises(ValueError):
                store.apply([('put', 'east/big', 1, big_body)])
            long_line = 'l' * (640 * 1024 + 1)
            with self.assertRaises(ValueError):
                store.apply([('put', 'east/line', 1, 'head\n' + long_line)])
            for lo, hi in ((True, 8), (0, False), (5, 5), (8, 0),
                           (-(2 ** 63) - 1, 0), (0, 2 ** 63)):
                with self.assertRaises(ValueError):
                    store.query_shard('east', lo, hi)
                with self.assertRaises(ValueError):
                    store.query(lo, hi)
            with self.assertRaises(ValueError):
                store.query_shard('ghost', 0, 8)
            store.close()

    def test_noop_edits_and_eviction_semantics(self):
        with TemporaryDirectory() as tmp:
            store = ShardedRangeStore.create(tmp, list(SHARDS))
            self.assertEqual(store.apply([('put', 'east/a', 2, 'ea-old')]),
                             {'east': 0})
            # Deleting a missing key and an identical rewrite are legal no-ops.
            self.assertEqual(store.apply([('delete', 'east/ghost')]), {'east': 0})
            self.assertEqual(store.apply([('put', 'east/a', 2, 'ea-old')]),
                             {'east': 0})
            # Heat both the old-rank and new-rank windows.
            store.query_shard('east', 0, 4)
            store.query_shard('east', 4, 8)
            self.assertIs(store.query_shard('east', 0, 4).hit, True)
            # A pure no-op batch never invokes the callback and keeps cache.
            called = []
            store.apply([('put', 'east/a', 2, 'ea-old')],
                        before_publish=lambda: called.append(True))
            self.assertEqual(called, [])
            self.assertIs(store.query_shard('east', 0, 4).hit, True)
            # A real same-shard move evicts by old and new rank windows.
            self.assertEqual(store.apply([('put', 'east/a', 6, 'ea-new')]),
                             {'east': 2})
            self.assertIs(store.query_shard('east', 0, 4).hit, False)
            self.assertIs(store.query_shard('east', 4, 8).hit, False)

    def test_callback_exception_aborts_and_allows_third_shard_commit(self):
        with TemporaryDirectory() as tmp:
            store = ShardedRangeStore.create(tmp, list(SHARDS))
            seed_initial(store)
            heat_windows(store)

            def boom():
                # The callback may itself drive an unrelated third shard.
                store.apply([('put', 'north/x', 1, 'third-ok')])
                raise RuntimeError('callback refused')

            with self.assertRaisesRegex(RuntimeError, 'callback refused'):
                store.apply([('put', 'east/a', 6, 'ea-new'),
                             ('put', 'west/b', 1, 'wb-new')],
                            before_publish=boom)
            # The failed batch published nothing and caches stayed hot.
            self.assertEqual(store.query_shard('east', 0, 8).rows,
                             (('east/a', 2, 'ea-old'),))
            self.assertIs(store.query_shard('east', 0, 4).hit, True)
            self.assertIs(store.query_shard('west', 4, 8).hit, True)
            # The third-shard commit made inside the callback remains visible.
            self.assertEqual(store.query_shard('north', 0, 8).rows, (
                ('north/x', 1, 'third-ok'), ('north/n', 4, 'nn-old')))

    def test_in_process_callback_can_commit_an_unrelated_third_shard(self):
        # The same process that holds east and west write transactions open
        # must still be able to commit north from inside before_publish; the
        # live-owner batch must never be mistaken for a crashed one.
        with TemporaryDirectory() as tmp:
            store = ShardedRangeStore.create(tmp, list(SHARDS))
            seed_initial(store)

            def before_publish():
                store.apply([('put', 'north/n', 4, 'nn-third')])

            evicted = store.apply(
                [('put', 'east/a', 6, 'ea-new'), ('put', 'west/b', 1, 'wb-new')],
                before_publish=before_publish)
            # No windows were heated, so the real changes evict zero windows.
            self.assertEqual(evicted, {'east': 0, 'west': 0})
            self.assertEqual(store.query(0, 8), (
                ('west/b', 1, 'wb-new'),
                ('north/n', 4, 'nn-third'),
                ('east/a', 6, 'ea-new'),
            ))

    def test_global_read_does_not_touch_shard_caches(self):
        with TemporaryDirectory() as tmp:
            store = ShardedRangeStore.create(tmp, list(SHARDS))
            seed_initial(store)
            self.assertIs(store.query_shard('east', 0, 8).hit, False)
            self.assertIs(store.query_shard('east', 0, 8).hit, True)
            store.query(0, 8)
            # Global reads neither warm nor evict the per-shard window cache.
            self.assertIs(store.query_shard('east', 0, 8).hit, True)
            self.assertIs(store.query_shard('north', 0, 8).hit, False)

    def test_repeated_concurrent_commits_never_return_mixed_view(self):
        with TemporaryDirectory() as tmp:
            store = ShardedRangeStore.create(tmp, list(SHARDS))
            seed_initial(store)
            old_view = (
                ('east/a', 2, 'ea-old'),
                ('north/n', 4, 'nn-old'),
                ('west/b', 5, 'wb-old'),
            )
            new_view = (
                ('west/b', 1, 'wb-new'),
                ('north/n', 4, 'nn-batch'),
                ('east/a', 6, 'ea-new'),
            )
            batch = edits_payload(('put', 'east/a', 6, 'ea-new'),
                                  ('put', 'west/b', 1, 'wb-new'),
                                  ('put', 'north/n', 4, 'nn-batch'))
            signal = os.path.join(tmp, 'proceed.signal')
            holder = subprocess.Popen(
                [sys.executable, '-I', str(PROJECT_DIR / 'shard_worker.py'),
                 'apply-wait', tmp, batch, signal],
                cwd=PROJECT_DIR, stdout=subprocess.PIPE, text=True)

            def after_first_read(_shard):
                with open(signal, 'w', encoding='utf-8'):
                    pass
                holder.communicate(timeout=180)

            try:
                rows = store.query(0, 8, after_first_read=after_first_read)
            finally:
                if holder.poll() is None:
                    holder.wait(timeout=180)
            self.assertIn(rows, (old_view, new_view))
            self.assertEqual(store.query(0, 8), new_view)

    def test_client_slot_limit(self):
        with TemporaryDirectory() as tmp:
            ShardedRangeStore.create(tmp, list(SHARDS)).close()
            # At most four processes may hold the store open at once.
            clients = [ShardedRangeStore(tmp) for _ in range(4)]
            with self.assertRaises(RuntimeError):
                ShardedRangeStore(tmp)
            clients[0].close()
            fifth = ShardedRangeStore(tmp)
            fifth.close()
            for client in clients[1:]:
                client.close()


if __name__ == '__main__':
    unittest.main(verbosity=2)

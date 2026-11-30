import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import exercise
from range_cache import Page, RangeStore


class RangeCacheTests(unittest.TestCase):
    def test_moving_record_evicts_both_ranges_including_cached_empty(self):
        with TemporaryDirectory() as tmp:
            self.assertEqual(exercise(Path(tmp) / 'db'),
                             (2, (Page((), False), Page((('ticket', 5, 'moved'),), False), Page((), True))))

    def test_failed_invalidation_rolls_back_primary_mutation(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'db'
            store = RangeStore(path)
            store.put('a', 4, 'old')
            store.query(0, 10)
            with closing(sqlite3.connect(path)) as conn, conn:
                conn.execute("CREATE TRIGGER stop BEFORE DELETE ON cached BEGIN "
                             "SELECT RAISE(ABORT, 'eviction failed'); END")
            with self.assertRaisesRegex(sqlite3.IntegrityError, 'eviction failed'):
                store.put('a', 12, 'new')
            self.assertEqual(store.query(0, 10), Page((('a', 4, 'old'),), True))
            self.assertEqual(store.query(10, 20), Page((), False))
            with closing(sqlite3.connect(path)) as conn, conn:
                conn.execute('DROP TRIGGER stop')
            self.assertEqual(store.delete('a'), 1)
            self.assertEqual(store.query(0, 10), Page((), False))

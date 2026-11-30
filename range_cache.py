"""Cache SQLite range query results and invalidate by old and new membership."""
import json
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass


@dataclass(frozen=True)
class Page:
    rows: tuple
    hit: bool


class RangeStore:
    def __init__(self, path):
        self.path = path
        with self._write() as db:
            db.execute('CREATE TABLE IF NOT EXISTS records (key TEXT PRIMARY KEY, '
                       'rank INTEGER NOT NULL, value TEXT NOT NULL)')
            db.execute('CREATE INDEX IF NOT EXISTS ordered_records ON records (rank, key)')
            db.execute('CREATE TABLE IF NOT EXISTS cached (lo INTEGER NOT NULL, hi INTEGER NOT NULL, '
                       'result TEXT NOT NULL, PRIMARY KEY (lo, hi))')

    @contextmanager
    def _write(self):
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            db.execute('BEGIN IMMEDIATE')
            yield db

    def query(self, start, stop):
        if type(start) is not int or type(stop) is not int or start >= stop:
            raise ValueError('range requires increasing integer endpoints')
        with self._write() as db:
            cached = db.execute('SELECT result FROM cached WHERE lo=? AND hi=?', (start, stop)).fetchone()
            if cached is not None:
                return Page(tuple(tuple(row) for row in json.loads(cached[0])), True)
            rows = tuple(db.execute('SELECT key,rank,value FROM records WHERE rank>=? AND rank<? '
                                    'ORDER BY rank,key', (start, stop)))
            db.execute('INSERT INTO cached VALUES (?,?,?)', (start, stop, json.dumps(rows)))
            return Page(rows, False)

    def put(self, key, rank, value):
        if not isinstance(key, str) or not key or type(rank) is not int or not isinstance(value, str):
            raise ValueError('required: text key, integer rank, text value')
        with self._write() as db:
            old = db.execute('SELECT rank,value FROM records WHERE key=?', (key,)).fetchone()
            if old == (rank, value):
                return 0
            db.execute('INSERT INTO records VALUES (?,?,?) ON CONFLICT(key) DO UPDATE '
                       'SET rank=excluded.rank,value=excluded.value', (key, rank, value))
            return self._evict(db, old[0] if old is not None else rank, rank)

    def delete(self, key):
        with self._write() as db:
            old = db.execute('SELECT rank FROM records WHERE key=?', (key,)).fetchone()
            if old is None:
                return 0
            db.execute('DELETE FROM records WHERE key=?', (key,))
            return self._evict(db, old[0], old[0])

    @staticmethod
    def _evict(db, old, new):
        return db.execute('DELETE FROM cached WHERE (lo<=? AND hi>?) OR (lo<=? AND hi>?)',
                          (old, old, new, new)).rowcount

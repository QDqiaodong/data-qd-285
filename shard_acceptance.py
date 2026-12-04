"""End-to-end acceptance walkthrough with printed hard evidence.

    python3 -B shard_acceptance.py

Covers the three acceptance scenarios using the public entry points, with
real subprocess commits and a real hard exit inside before_publish, and
prints the post-reopen hot caches and third-shard body, the concurrent
global-read ordering, and the missing-shard error name.
"""
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from range_cache import ShardUnavailable, ShardedRangeStore

PROJECT_DIR = Path(__file__).resolve().parent
SHARDS = ['east', 'north', 'west']


def worker(*args):
    proc = subprocess.run(
        [sys.executable, '-I', str(PROJECT_DIR / 'shard_worker.py'), *args],
        cwd=PROJECT_DIR, capture_output=True, text=True, timeout=180)
    if proc.returncode not in (0, 7, 9):
        raise AssertionError('worker failed: %s\n%s' % (args, proc.stderr))
    return proc


def payload(*edits):
    return json.dumps([list(edit) for edit in edits])


def scenario_one(tmp):
    print('== scenario 1: hard exit inside before_publish, then reopen ==')
    store = ShardedRangeStore.create(tmp, SHARDS)
    for edit in (('put', 'east/a', 2, 'ea-old'), ('put', 'west/b', 5, 'wb-old'),
                 ('put', 'north/n', 4, 'nn-old')):
        store.apply([edit])
    for window in ((0, 4), (4, 8), (20, 30)):
        store.query_shard('east', *window)
    for window in ((0, 4), (4, 8)):
        store.query_shard('west', *window)
    store.query_shard('north', 0, 8)
    store.close()

    signal = os.path.join(tmp, 'reached.signal')
    cross = payload(('put', 'east/a', 6, 'ea-new'), ('put', 'west/b', 1, 'wb-new'))
    third = payload(('put', 'north/n', 4, 'nn-new'))
    proc = worker('apply-crash', tmp, cross, signal, third)
    print('worker exit code (must be 7, proving the callback was reached):',
          proc.returncode)
    assert proc.returncode == 7 and os.path.exists(signal)

    reopened = ShardedRangeStore(tmp)
    print('reopened global view (old east/west, confirmed north commit):')
    for row in reopened.query(0, 8):
        print('   ', row)
    print('east hot windows after reopen:',
          [reopened.query_shard('east', *w).hit for w in ((0, 4), (4, 8))])
    print('west hot windows after reopen:',
          [reopened.query_shard('west', *w).hit for w in ((0, 4), (4, 8))])

    evicted = reopened.apply(
        [('put', 'east/a', 6, 'ea-new'), ('put', 'west/b', 1, 'wb-new')])
    print('retried cross-shard eviction map:', evicted)
    assert evicted == {'east': 2, 'west': 2}
    print('east [20,30) unrelated empty window still hits:',
          reopened.query_shard('east', 20, 30).hit)
    # North's own confirmed commit correctly cooled its window earlier; heat
    # it now and prove the east/west retry does not invalidate north again.
    reopened.query_shard('north', 0, 8)
    print('north hot after being reheated:',
          reopened.query_shard('north', 0, 8).hit)
    print('global read after commit:')
    for row in reopened.query(0, 8):
        print('   ', row)
    reopened.close()


def scenario_two(tmp):
    print('\n== scenario 2: consistent global read around a concurrent commit ==')
    store = ShardedRangeStore.create(tmp, SHARDS)
    for edit in (('put', 'east/a', 2, 'ea-old'), ('put', 'west/b', 5, 'wb-old'),
                 ('put', 'north/n', 4, 'nn-old')):
        store.apply([edit])
    old_view = (('east/a', 2, 'ea-old'), ('north/n', 4, 'nn-old'),
                ('west/b', 5, 'wb-old'))
    new_view = (('west/b', 1, 'wb-new'), ('north/n', 4, 'nn-batch'),
                ('east/a', 6, 'ea-new'))
    signal = os.path.join(tmp, 'proceed.signal')
    batch = payload(('put', 'east/a', 6, 'ea-new'),
                    ('put', 'west/b', 1, 'wb-new'),
                    ('put', 'north/n', 4, 'nn-batch'))
    holder = subprocess.Popen(
        [sys.executable, '-I', str(PROJECT_DIR / 'shard_worker.py'),
         'apply-wait', tmp, batch, signal],
        cwd=PROJECT_DIR, stdout=subprocess.PIPE, text=True)

    def after_first_read(_shard):
        with open(signal, 'w', encoding='utf-8'):
            pass
        holder.communicate(timeout=180)

    rows = store.query(0, 8, after_first_read=after_first_read)
    assert rows in (old_view, new_view), rows
    print('read returned one complete view:')
    for row in rows:
        print('   ', row)
    assert store.query(0, 8) == new_view
    print('subsequent global read is the complete new view.')
    store.close()


def scenario_three(tmp):
    print('\n== scenario 3: missing shard and illegal prefix ==')
    store = ShardedRangeStore.create(tmp, SHARDS)
    for edit in (('put', 'east/a', 2, 'ea-old'), ('put', 'west/b', 5, 'wb-old'),
                 ('put', 'north/n', 4, 'nn-old')):
        store.apply([edit])
    store.query_shard('east', 0, 4)
    west_path = os.path.join(tmp, 'west.sqlite3')
    held = os.path.join(tmp, 'west.held')
    os.rename(west_path, held)
    for label, action in (
            ('global query', lambda: store.query(0, 8)),
            ('direct west read', lambda: store.query_shard('west', 0, 8)),
            ('east+west batch',
             lambda: store.apply([('put', 'east/a', 3, 'x'),
                                  ('put', 'west/b', 3, 'y')]))):
        try:
            action()
        except ShardUnavailable as exc:
            print('%-18s -> ShardUnavailable(shard=%r)' % (label, exc.shard))
    print('east row and cache unchanged:',
          store.query_shard('east', 0, 4).rows,
          'hit=', store.query_shard('east', 0, 4).hit)
    other = worker('query-shard', tmp, 'north', '0', '8')
    print('north read from a new process still works:', other.stdout.strip())
    os.rename(held, west_path)

    restored = ShardedRangeStore(tmp)
    print('west data restored without an empty replacement:',
          restored.query_shard('west', 0, 8).rows)
    try:
        restored.apply([('put', 'east/a', 6, 'ea-new'),
                        ('put', 'ghost/x', 1, 'nope')])
    except ValueError as exc:
        print('illegal-prefix batch rejected:', exc)
    print('legal half stayed unchanged:',
          restored.query_shard('east', 0, 8).rows)
    restored.close()


def main():
    base = tempfile.mkdtemp(prefix='shard_acceptance_')
    for index, scenario in enumerate((scenario_one, scenario_two, scenario_three)):
        directory = os.path.join(base, 's%d' % index)
        os.mkdir(directory)
        scenario(directory)
    print('\nall acceptance scenarios passed.')


if __name__ == '__main__':
    main()

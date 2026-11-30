from pathlib import Path
from tempfile import TemporaryDirectory

from range_cache import Page, RangeStore


def exercise(path):
    store = RangeStore(path)
    store.put('ticket', 3, 'ready')
    windows = ((0, 5), (5, 10), (10, 20))
    cold = tuple(store.query(*window) for window in windows)
    assert cold == (Page((('ticket', 3, 'ready'),), False), Page((), False), Page((), False))
    warmed = RangeStore(path)
    assert all(warmed.query(*window).hit for window in windows)
    evicted = warmed.put('ticket', 5, 'moved')
    after = tuple(store.query(*window) for window in windows)
    assert after == (Page((), False), Page((('ticket', 5, 'moved'),), False), Page((), True))
    return evicted, after


if __name__ == '__main__':
    with TemporaryDirectory() as tmp:
        evicted, results = exercise(Path(tmp) / 'ranges.db')
        assert evicted == 2
        print(f'evicted={evicted} old={results[0]} new={results[1]} unrelated={results[2]}')

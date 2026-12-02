"""Acceptance and unit tests for fixed-view range exports and offline mirrors.

Run from this directory:

    python3 -B -m unittest -v test_range_mirror
"""
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import tracemalloc
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from range_cache import (MAX_EXPORT_ROWS, MAX_BODY_BYTES,
                         MAX_KEY_BYTES, MirrorCapacityError, OutsideCoverage,
                         RangeManifest, RangeMirror, RangeStore,
                         validate_manifest)

PROJECT_DIR = Path(__file__).resolve().parent
CHUNK = 600 * 1024
EXCL = 64 * 1024
QUOTA = 6 * 1024 * 1024 + 256 * 1024
DISK_BUDGET = int(7.5 * 1024 * 1024)
WINDOWS = ((0, 20), (20, 30))
# Windows used by the source-side test: the rank-15 record lies in a genuine
# gap, so a coverage promise for an empty window and gap rejection coexist.
GAPPED_WINDOWS = ((0, 10), (20, 30))


def entropy_body(tag, index, size):
    """Deterministic high-entropy, valid UTF-8 text of an exact byte size.

    Output uses 93 printable ASCII characters (backslash excluded), so each
    character is one UTF-8 byte and distinct fixtures stay distinct.
    """
    seed = (repr(tag) + ':' + str(index)).encode('utf-8')
    out = bytearray()
    counter = 0
    while len(out) < size:
        out.extend(hashlib.sha256(seed + counter.to_bytes(8, 'little')).digest())
        counter += 1
    # Map into 93 printable ASCII code points ('!'..'~', 94 total),
    # excluding backslash ('\\' == 92) so blobs never contain an escape.
    points = [p for p in range(33, 127) if p != 92]
    table = bytes(points[b * len(points) // 256] for b in range(256))
    return bytes(out[:size]).translate(table).decode('ascii')

def sha256_hex(data):
    if isinstance(data, str):
        data = data.encode('utf-8')
    return hashlib.sha256(data).hexdigest()


def dir_size(path):
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            total += os.path.getsize(os.path.join(root, name))
    return total


def fill_mirror(mirror, export, max_dir=None):
    missing = mirror.begin(export.manifest, expected_active=mirror.active_id)
    sent = 0
    for digest in missing:
        body = export.read_body(digest)
        assert mirror.accept_body(export.manifest.id, digest, body) is True
        sent += len(body)
        if max_dir is not None:
            assert dir_size(mirror.path) <= max_dir
    mirror.publish(export.manifest.id)
    if max_dir is not None:
        assert dir_size(mirror.path) <= max_dir
    return missing, sent


def run_worker(*args):
    return subprocess.run(
        [sys.executable, '-I', str(PROJECT_DIR / 'mirror_worker.py'), *args],
        cwd=PROJECT_DIR, capture_output=True, text=True, timeout=120)


class SourceExportTests(unittest.TestCase):
    def _build_old_store(self, tmp):
        shared = [entropy_body(b'shared', i, CHUNK) for i in range(10)]
        store = RangeStore(os.path.join(tmp, 'source.db'))
        for i, body in enumerate(shared):
            store.put('s%02d' % i, i, body)
        store.put('old-exclusive', 5, entropy_body(b'old-exclusive', 0, EXCL))
        # Source record at rank 15, inside neither requested window.
        store.put('outside-record', 15, 'not-for-export')
        return store, shared

    def test_fixed_view_export_snapshot_memory_and_offline_coverage(self):
        with TemporaryDirectory() as tmp:
            store, shared = self._build_old_store(tmp)
            old_export = store.export_ranges(GAPPED_WINDOWS)
            old_manifest = old_export.manifest
            # Empty window stays in the normalized windows as a coverage promise.
            self.assertEqual(old_manifest.windows, ((0, 10), (20, 30)))
            # Ten shared rows (ranks 0..9) plus the rank-11 exclusive row;
            # the rank-15 record is outside every window.
            self.assertEqual(len(old_manifest.rows), 11)
            self.assertTrue(all(row[1] < 10 or row[1] >= 20 for row in old_manifest.rows))
            self.assertEqual(old_manifest.id, hashlib.sha256(
                json.dumps([old_manifest.windows, old_manifest.rows],
                           ensure_ascii=False, separators=(',', ':')).encode()).hexdigest())

            # Publish the old view onto edge A.
            edge = RangeMirror(os.path.join(tmp, 'edgeA'), max_body_bytes=8 * 1024 * 1024)
            missing, _ = fill_mirror(edge, old_export)
            # Ten shared bodies plus the old-exclusive body.
            self.assertEqual(len(missing), 11)

            # Covered empty range vs. a query crossing the real gap/rank 15.
            self.assertEqual(edge.query(20, 30), ())
            # The rank-15 source record sits in the genuine gap [10, 20);
            # any range inside or crossing the gap is outside coverage.
            with self.assertRaises(OutsideCoverage):
                edge.query(10, 20)
            with self.assertRaises(OutsideCoverage):
                edge.query(5, 25)
            print('[1] old version: covered empty window query(20,30)=(); '
                  'gap-crossing query(10,20) raises OutsideCoverage', flush=True)

            # Move a record into the formerly empty window, swap big bodies
            # between keys and add a brand new body.
            store.put('s00', 25, shared[0])
            store.put('s01', 1, shared[2])
            store.put('s02', 2, shared[1])
            new_body = entropy_body(b'new-body', 0, EXCL)
            store.put('new', 7, new_body)

            new_export = store.export_ranges(GAPPED_WINDOWS)
            new_manifest = new_export.manifest

            # Keep mutating after the new export was taken.
            store.put('s03', 3, 'changed-after-new-export')
            store.delete('s04')

            # Old export still serves the bytes of its own fixed view.
            old_s03_digest = next(r[2] for r in old_manifest.rows if r[0] == 's03')
            self.assertEqual(old_export.read_body(old_s03_digest), shared[3].encode())
            changed_digest = sha256_hex(b'changed-after-new-export')
            with self.assertRaises(KeyError):
                old_export.read_body(changed_digest)
            with self.assertRaises(KeyError):
                new_export.read_body(changed_digest)

            # New manifest matches exactly the view frozen at export time.
            new_rows = {(key, rank): digest for key, rank, digest, _size in new_manifest.rows}
            self.assertEqual(new_rows[('s00', 25)], sha256_hex(shared[0]))
            self.assertEqual(new_rows[('s01', 1)], sha256_hex(shared[2]))
            self.assertEqual(new_rows[('s02', 2)], sha256_hex(shared[1]))
            self.assertEqual(new_rows[('new', 7)], sha256_hex(new_body))
            # s03/s04 still reflect the frozen view, not later mutations.
            self.assertEqual(new_rows[('s03', 3)], sha256_hex(shared[3]))
            self.assertIn(('s04', 4), new_rows)
            self.assertEqual(new_export.read_body(new_rows[('new', 7)]), new_body.encode())
            # Nothing outside the windows leaked into either view.
            self.assertNotIn('outside-record', [r[0] for r in new_manifest.rows])

            # Memory budget: both exports stay open while another connection
            # commits; returned bytes are not retained by the caller.
            import gc
            gc.collect()
            tracemalloc.start()
            start_current, _ = tracemalloc.get_traced_memory()
            other = sqlite3.connect(store.path, timeout=10)
            with other:
                other.execute("INSERT INTO records VALUES ('other-conn', 8, 'moved-elsewhere')")
            other.close()
            old_export.read_body(old_s03_digest)
            new_export.read_body(new_rows[('s03', 3)])
            _current, peak = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            peak_delta = peak - start_current
            self.assertLessEqual(peak_delta, 4 * 1024 * 1024)
            print('[1] source-side tracemalloc peak increment while two exports '
                  'stay open: %.1f KiB (limit 4096 KiB)' % (peak_delta / 1024), flush=True)

            # Closing the old export invalidates its handle only.
            old_export.close()
            with self.assertRaises(ValueError):
                old_export.read_body(old_s03_digest)
            old_export.close()  # idempotent
            self.assertIsNotNone(old_export.manifest)
            self.assertEqual(new_export.read_body(new_rows[('s03', 3)]), shared[3].encode())
            new_export.close()
            with self.assertRaises(ValueError):
                new_export.read_body(new_rows[('s03', 3)])

    def test_window_normalization_and_endpoint_rules(self):
        with TemporaryDirectory() as tmp:
            store = RangeStore(os.path.join(tmp, 'db'))
            # Overlapping windows merge; adjacent windows keep their boundary.
            export = store.export_ranges([(0, 10), (10, 20), (5, 15), (30, 40)])
            self.assertEqual(export.manifest.windows, ((0, 20), (30, 40)))
            adjacent = store.export_ranges([(0, 10), (10, 20)])
            self.assertEqual(adjacent.manifest.windows, ((0, 10), (10, 20)))
            export.close()
            adjacent.close()
            for bad in ([], [(0, 10)] * 17, [(True, 5)], [('0', 5)],
                        [(0, 0)], [(5, 4)], [(-(2 ** 63) - 1, 0)],
                        [(0, 2 ** 63)], [5], [(0, 10, 20)]):
                with self.assertRaises(ValueError):
                    store.export_ranges(bad)

    def test_export_limits_leave_store_and_cache_untouched(self):
        with TemporaryDirectory() as tmp:
            store = RangeStore(os.path.join(tmp, 'db'))
            # Row cap.
            for i in range(MAX_EXPORT_ROWS + 1):
                store.put('k%05d' % i, i, 'v')
            before = store.query(0, MAX_EXPORT_ROWS + 2)
            with self.assertRaises(ValueError):
                store.export_ranges([(0, MAX_EXPORT_ROWS + 2)])
            after = store.query(0, MAX_EXPORT_ROWS + 2)
            self.assertTrue(after.hit)
            self.assertEqual(after.rows, before.rows)

            # Single body cap.
            store.put('big', 100000, 'x' * (MAX_BODY_BYTES + 1))
            with self.assertRaises(ValueError):
                store.export_ranges([(100000, 100001)])
            # Key cap.
            store.put('k' * (MAX_KEY_BYTES + 1), 200000, 'v')
            with self.assertRaises(ValueError):
                store.export_ranges([(200000, 200001)])
            # Cumulative body cap: 26 bodies of 640 KiB exceed 16 MiB per-row.
            for i in range(26):
                store.put('bulk%02d' % i, 300000 + i, 'y' * MAX_BODY_BYTES)
            with self.assertRaises(ValueError):
                store.export_ranges([(300000, 300100)])
            # A view within every limit still works after the failures.
            ok = store.export_ranges([(300000, 300001)])
            self.assertEqual(len(ok.manifest.rows), 1)
            ok.close()
            # Failed exports free their slot and remove their temp directories.
            again = store.export_ranges([(0, 1)])
            one_more = store.export_ranges([(0, 1)])
            with self.assertRaises(RuntimeError):
                store.export_ranges([(0, 1)])
            again.close()
            one_more.close()
            leftovers = [name for name in os.listdir(tempfile.gettempdir())
                         if name.startswith('range_export_')]
            self.assertEqual(leftovers, [])

    def test_at_most_two_open_exports_and_unknown_digest(self):
        with TemporaryDirectory() as tmp:
            store = RangeStore(os.path.join(tmp, 'db'))
            store.put('a', 1, 'hello')
            first = store.export_ranges([(0, 10)])
            second = store.export_ranges([(0, 10)])
            with self.assertRaises(RuntimeError):
                store.export_ranges([(0, 10)])
            with self.assertRaises(KeyError):
                first.read_body(sha256_hex(b'never-exported'))
            second.close()
            # A slot frees up after close.
            third = store.export_ranges([(0, 10)])
            self.assertEqual(third.read_body(sha256_hex(b'hello')), b'hello')
            # Manifest stays readable after close; only read_body is refused.
            self.assertIsNotNone(first.manifest)
            first.close()
            third.close()

    def test_empty_windows_and_zero_byte_body_are_promised(self):
        with TemporaryDirectory() as tmp:
            store = RangeStore(os.path.join(tmp, 'db'))
            store.put('empty-text', 5, '')
            export = store.export_ranges([(0, 10), (40, 50)])
            self.assertEqual(export.manifest.windows, ((0, 10), (40, 50)))
            digest = export.manifest.rows[0][2]
            self.assertEqual(export.manifest.rows[0][3], 0)
            self.assertEqual(export.read_body(digest), b'')
            # The window without rows still exists as a coverage promise.
            edge = RangeMirror(os.path.join(tmp, 'edge'), max_body_bytes=QUOTA)
            fill_mirror(edge, export)
            self.assertEqual(edge.query(40, 50), ())
            self.assertEqual(edge.query(0, 10), (('empty-text', 5, ''),))
            export.close()


def _build_sync_fixture(tmp):
    """Shared 6 MiB bodies plus per-version exclusives; same content moves keys."""
    shared = [entropy_body(b'shared', i, CHUNK) for i in range(10)]
    old_excl = entropy_body(b'old-exclusive', 0, EXCL)
    t_excl1 = entropy_body(b'target-exclusive-1', 0, EXCL)
    t_excl2 = entropy_body(b'target-exclusive-2', 0, EXCL)
    b_only = [entropy_body(b'b-only', i, CHUNK) for i in range(10)]

    old_store = RangeStore(os.path.join(tmp, 'old.db'))
    for i, body in enumerate(shared):
        old_store.put('oldk%02d' % i, 1 + i, body)  # ranks 1..10
    old_store.put('old-excl', 11, old_excl)

    target_store = RangeStore(os.path.join(tmp, 'target.db'))
    order = [7, 3, 9, 0, 5, 2, 8, 1, 6, 4]  # same bodies, reshuffled keys/ranks
    for i, body_index in enumerate(order):
        target_store.put('newk%02d' % i, 2 + i, shared[body_index])
    target_store.put('t-excl1', 12, t_excl1)
    target_store.put('t-excl2', 25, t_excl2)  # lands in the empty second window

    b_store = RangeStore(os.path.join(tmp, 'b.db'))
    for i, body in enumerate(b_only):
        b_store.put('bk%02d' % i, 1 + i, body)

    # Keep at most two exports open at once: snapshot the old and target
    # views first; edge B's view is taken after one slot frees below.
    old_export = old_store.export_ranges(WINDOWS)
    target_export = target_store.export_ranges(WINDOWS)
    return {
        'shared': shared, 'old_excl': old_excl,
        't_excl1': t_excl1, 't_excl2': t_excl2, 'b_only': b_only,
        'b_store': b_store,
        'old': old_export, 'target': target_export,
    }


class MirrorSyncTests(unittest.TestCase):
    def test_dedup_admission_disk_budget_and_capacity_rejection(self):
        with TemporaryDirectory() as tmp:
            fx = _build_sync_fixture(tmp)
            b_export = None
            try:
                edge_a = RangeMirror(os.path.join(tmp, 'edgeA'), max_body_bytes=QUOTA)
                edge_b = RangeMirror(os.path.join(tmp, 'edgeB'), max_body_bytes=QUOTA)
                fill_mirror(edge_a, fx['old'], DISK_BUDGET)
                # Edge A's old view is complete: free that export slot and use
                # it for edge B's own active view while target stays open.
                fx['old'].close()
                b_export = fx['b_store'].export_ranges(WINDOWS)
                fill_mirror(edge_b, b_export, DISK_BUDGET)
                self.assertLessEqual(dir_size(edge_a.path), DISK_BUDGET)

                target = fx['target'].manifest
                # A: only the two target-exclusive bodies may be requested; the
                # 6 MiB shared content is reused from the active version.
                missing_a = edge_a.begin(target, expected_active=fx['old'].manifest.id)
                self.assertEqual(set(missing_a),
                                 {sha256_hex(fx['t_excl1']), sha256_hex(fx['t_excl2'])})
                self.assertLessEqual(dir_size(edge_a.path), DISK_BUDGET)
                sent_bytes = 0
                for digest in missing_a:
                    body = fx['target'].read_body(digest)
                    self.assertIs(edge_a.accept_body(target.id, digest, body), True)
                    sent_bytes += len(body)
                    self.assertLessEqual(dir_size(edge_a.path), DISK_BUDGET)
                self.assertEqual(sent_bytes, 2 * EXCL)
                # Re-sending a reusable body is a no-op duplicate.
                shared_digest = sha256_hex(fx['shared'][0])
                self.assertIs(
                    edge_a.accept_body(target.id, shared_digest,
                                       fx['shared'][0].encode('utf-8')), False)
                edge_a.publish(target.id)
                self.assertLessEqual(dir_size(edge_a.path), DISK_BUDGET)
                print('[2] edge A target transfer: requested digests=%d, bytes actually '
                      'sent=%d (6 MiB shared bodies never re-sent)'
                      % (len(missing_a), sent_bytes), flush=True)

                # Reopen: pending/active state and the directory stay in budget.
                edge_a.close()
                edge_a = RangeMirror(os.path.join(tmp, 'edgeA'), max_body_bytes=QUOTA)
                self.assertEqual(edge_a.active_id, target.id)
                self.assertLessEqual(dir_size(edge_a.path), DISK_BUDGET)
                rows_0_20 = edge_a.query(0, 20)
                self.assertEqual([r[0] for r in rows_0_20],
                                 ['newk%02d' % i for i in range(10)] + ['t-excl1'])
                self.assertEqual(edge_a.query(20, 30),
                                 (('t-excl2', 25, fx['t_excl2']),))

                # B: admitting the target on top of its own 6 MiB active set
                # needs 12 MiB + 128 KiB and must fail before any pending state.
                need = 6 * 1024 * 1024 + 10 * CHUNK + 2 * EXCL
                self.assertGreater(need, QUOTA)
                with self.assertRaises(MirrorCapacityError):
                    edge_b.begin(target, expected_active=b_export.manifest.id)
                self.assertEqual(edge_b.active_id, b_export.manifest.id)
                # Old active version still fully readable; nothing pending.
                self.assertEqual(len(edge_b.query(0, 20)), 10)
                with self.assertRaises(ValueError):
                    edge_b.cancel(target.id)
                print('[2] edge B begin() rejected with MirrorCapacityError '
                      '(would need %d bytes; quota %d); old version still readable'
                      % (need, QUOTA), flush=True)
                self.assertLessEqual(dir_size(edge_b.path), DISK_BUDGET)
            finally:
                fx['target'].close()
                if b_export is not None:
                    b_export.close()


class MirrorCrashAndReopenTests(unittest.TestCase):
    def _open_edge(self, tmp, name='edgeA'):
        return RangeMirror(os.path.join(tmp, name), max_body_bytes=QUOTA)

    def test_process_exit_cancel_fault_injection_and_offline_retry(self):
        with TemporaryDirectory() as tmp:
            data_dir = os.path.join(tmp, 'payloads')
            os.makedirs(data_dir)
            fx = _build_sync_fixture(tmp)
            try:
                edge = self._open_edge(tmp)
                fill_mirror(edge, fx['old'])
                target = fx['target'].manifest
                missing = edge.begin(target, expected_active=fx['old'].manifest.id)
                self.assertEqual(set(missing),
                                 {sha256_hex(fx['t_excl1']), sha256_hex(fx['t_excl2'])})
                # Queries during the whole fill keep serving the old version.
                self.assertEqual([r[0] for r in edge.query(0, 20)][:1], ['oldk00'])

                def write_payload(digest, body):
                    meta = os.path.join(data_dir, digest + '.json')
                    blob = os.path.join(data_dir, digest + '.bin')
                    with open(meta, 'w', encoding='utf-8') as handle:
                        json.dump({'id': target.id, 'digest': digest}, handle)
                    with open(blob, 'wb') as handle:
                        handle.write(body.encode('utf-8'))
                    return meta, blob

                d1, b1 = write_payload(sha256_hex(fx['t_excl1']), fx['t_excl1'])
                d2, b2 = write_payload(sha256_hex(fx['t_excl2']), fx['t_excl2'])

                # One body is accepted in a separate process which then exits.
                proc = run_worker('accept', edge.path, str(QUOTA), d1, b1)
                self.assertEqual(proc.returncode, 0, proc.stderr)
                self.assertEqual(proc.stdout.strip(), 'accepted')
                edge.close()

                # Reopen: old version still fully readable offline.
                edge = self._open_edge(tmp)
                self.assertEqual(edge.active_id, fx['old'].manifest.id)
                self.assertEqual(len(edge.query(0, 20)), 11)
                print('[3] after accept-process exit and reopen: old active '
                      'version still has %d rows; pending target retained'
                      % len(edge.query(0, 20)), flush=True)

                # Re-sending the confirmed body changes no progress.
                self.assertIs(edge.accept_body(target.id, sha256_hex(fx['t_excl1']),
                                               fx['t_excl1'].encode()), False)
                # Corrupt copy of the other body is rejected, progress intact.
                corrupt = bytearray(fx['t_excl2'].encode())
                corrupt[0] ^= 0x01
                with self.assertRaises(ValueError):
                    edge.accept_body(target.id, sha256_hex(fx['t_excl2']), bytes(corrupt))
                with self.assertRaises(ValueError):
                    edge.publish(target.id)

                # Cancel: old version stays complete and released bodies must
                # be fetched again on the next attempt.
                edge.cancel(target.id)
                self.assertEqual(len(edge.query(0, 20)), 11)
                again = edge.begin(target, expected_active=fx['old'].manifest.id)
                self.assertEqual(set(again),
                                 {sha256_hex(fx['t_excl1']), sha256_hex(fx['t_excl2'])})

                # Re-accept the released body from a separate process again.
                proc = run_worker('accept', edge.path, str(QUOTA), d1, b1)
                self.assertEqual(proc.returncode, 0, proc.stderr)
                self.assertEqual(proc.stdout.strip(), 'accepted')
                self.assertIs(edge.accept_body(target.id, sha256_hex(fx['t_excl2']),
                                               fx['t_excl2'].encode()), True)

                # ---- Fault branch 1: crash before the switch commits ----
                edge.close()
                pre_commit_dir = os.path.join(tmp, 'crash_before_commit')
                shutil.copytree(edge.path, pre_commit_dir)
                proc = run_worker('publish', pre_commit_dir, str(QUOTA),
                                  target.id, 'publish_before_commit')
                self.assertEqual(proc.returncode, 2, proc.stderr)
                reopened = RangeMirror(pre_commit_dir, max_body_bytes=QUOTA)
                self.assertEqual(reopened.active_id, fx['old'].manifest.id)
                self.assertEqual(len(reopened.query(0, 20)), 11)
                # The complete target survived and can be published on retry.
                self.assertEqual(reopened.publish(target.id), target.id)
                self._assert_new_version(reopened, fx)

                # ---- Fault branch 2: crash after commit, before return ----
                post_commit_dir = os.path.join(tmp, 'crash_after_commit')
                shutil.copytree(edge.path, post_commit_dir)
                proc = run_worker('publish', post_commit_dir, str(QUOTA),
                                  target.id, 'publish_after_commit')
                self.assertEqual(proc.returncode, 2, proc.stderr)
                reopened2 = RangeMirror(post_commit_dir, max_body_bytes=QUOTA)
                self.assertEqual(reopened2.active_id, target.id)
                # Idempotent confirmation with the original id.
                self.assertEqual(reopened2.publish(target.id), target.id)
                self._assert_new_version(reopened2, fx)
                print('[3] crash-before-commit reopened to complete old version and '
                      'retried; crash-after-commit reopened to complete new version and '
                      'confirmed idempotently', flush=True)

                # Fully offline checks on the normal edge as well.
                edge = self._open_edge(tmp)
                self.assertEqual(edge.publish(target.id), target.id)
                self._assert_new_version(edge, fx)
                # Old exclusive row is gone; gap still rejects; duplicate
                # publish keeps the same id.
                self.assertNotIn('old-excl', [r[0] for r in edge.query(0, 20)])
                with self.assertRaises(OutsideCoverage):
                    edge.query(15, 25)
                self.assertEqual(edge.publish(target.id), target.id)
            finally:
                fx['old'].close()
                fx['target'].close()

    def _assert_new_version(self, edge, fx):
        rows = edge.query(0, 20)
        keys = [row[0] for row in rows]
        self.assertEqual(keys, ['newk%02d' % i for i in range(10)] + ['t-excl1'])
        self.assertEqual(rows, tuple(sorted(rows, key=lambda r: (r[1], r[0]))))
        # Moved record now appears in the formerly empty window.
        moved = edge.query(20, 30)
        self.assertEqual(moved, (('t-excl2', 25, fx['t_excl2']),))
        # Bodies round-trip to the exact source bytes.
        values = {row[0]: row[2] for row in rows}
        self.assertEqual(values['t-excl1'], fx['t_excl1'])
        shared_by_digest = {sha256_hex(body): body for body in fx['shared']}
        for row in rows:
            if row[0].startswith('newk'):
                self.assertEqual(row[2], shared_by_digest[sha256_hex(row[2])])
        print('[3] offline new version: %d rows sorted, moved key t-excl2 now at '
              'rank 25, old rows removed, gap query still OutsideCoverage'
              % (len(rows) + 1), flush=True)


class MirrorRuleTests(unittest.TestCase):
    def test_quota_validation_and_stable_reopen_quota(self):
        with TemporaryDirectory() as tmp:
            for bad in (0, 1024 * 1024 - 1, 32 * 1024 * 1024 + 1, True, '8'):
                with self.assertRaises(ValueError):
                    RangeMirror(os.path.join(tmp, 'm'), max_body_bytes=bad)
            edge = RangeMirror(os.path.join(tmp, 'm'), max_body_bytes=2 * 1024 * 1024)
            edge.close()
            with self.assertRaises(ValueError):
                RangeMirror(os.path.join(tmp, 'm'), max_body_bytes=3 * 1024 * 1024)
            ok = RangeMirror(os.path.join(tmp, 'm'), max_body_bytes=2 * 1024 * 1024)
            self.assertIsNone(ok.active_id)

    def test_begin_conflicts_and_rebegin_returns_remaining(self):
        with TemporaryDirectory() as tmp:
            store = RangeStore(os.path.join(tmp, 'src'))
            store.put('a', 1, 'alpha')
            export = store.export_ranges([(0, 10)])
            other_store = RangeStore(os.path.join(tmp, 'src2'))
            other_store.put('b', 1, 'beta')
            other = other_store.export_ranges([(0, 10)])
            edge = RangeMirror(os.path.join(tmp, 'edge'), max_body_bytes=QUOTA)
            with self.assertRaises(ValueError):
                edge.begin(export.manifest, expected_active='nope')
            missing = edge.begin(export.manifest, expected_active=None)
            self.assertEqual(missing, (sha256_hex(b'alpha'),))
            # A different manifest cannot start while one is pending.
            with self.assertRaises(ValueError):
                edge.begin(other.manifest, expected_active=None)
            # Re-begin the same manifest returns what is still missing.
            self.assertEqual(edge.begin(export.manifest, expected_active=None),
                             (sha256_hex(b'alpha'),))
            edge.accept_body(export.manifest.id, sha256_hex(b'alpha'), b'alpha')
            self.assertEqual(edge.begin(export.manifest, expected_active=None), ())
            edge.publish(export.manifest.id)
            # expected_active must match the now-active id.
            with self.assertRaises(ValueError):
                edge.begin(other.manifest, expected_active=None)
            export.close()
            other.close()

    def test_accept_and_publish_reject_wrong_identifiers_and_corruption(self):
        with TemporaryDirectory() as tmp:
            store = RangeStore(os.path.join(tmp, 'src'))
            store.put('a', 1, 'alpha')
            export = store.export_ranges([(0, 10)])
            edge = RangeMirror(os.path.join(tmp, 'edge'), max_body_bytes=QUOTA)
            edge.begin(export.manifest, expected_active=None)
            digest = sha256_hex(b'alpha')
            with self.assertRaises(ValueError):
                edge.accept_body('wrong-id', digest, b'alpha')
            with self.assertRaises(ValueError):
                edge.accept_body(export.manifest.id, sha256_hex(b'beta'), b'beta')
            with self.assertRaises(ValueError):
                edge.accept_body(export.manifest.id, digest, b'alphb')  # bad digest
            with self.assertRaises(ValueError):
                edge.accept_body(export.manifest.id, digest, b'alph')   # bad length
            with self.assertRaises(ValueError):
                edge.accept_body(export.manifest.id, digest, 'alpha')   # not bytes
            # Incomplete publish fails; nothing switched.
            with self.assertRaises(ValueError):
                edge.publish(export.manifest.id)
            with self.assertRaises(ValueError):
                edge.publish('wrong-id')
            with self.assertRaises(ValueError):
                edge.cancel('wrong-id')
            self.assertIsNone(edge.active_id)
            export.close()

    def test_query_coverage_endpoints_and_empty_window(self):
        with TemporaryDirectory() as tmp:
            store = RangeStore(os.path.join(tmp, 'src'))
            store.put('a', 5, 'alpha')
            export = store.export_ranges([(0, 10), (20, 30)])
            edge = RangeMirror(os.path.join(tmp, 'edge'), max_body_bytes=QUOTA)
            with self.assertRaises(OutsideCoverage):
                edge.query(0, 10)
            fill_mirror(edge, export)
            self.assertEqual(edge.query(0, 10), (('a', 5, 'alpha'),))
            self.assertEqual(edge.query(20, 30), ())
            with self.assertRaises(OutsideCoverage):
                edge.query(5, 25)
            with self.assertRaises(OutsideCoverage):
                edge.query(10, 20)
            with self.assertRaises(OutsideCoverage):
                edge.query(-1, 10)
            for bad in ((True, 5), (5, 4), (0, 0), ('0', 5), (0, 2 ** 63)):
                with self.assertRaises(ValueError):
                    edge.query(*bad)
            # Booleans are not integers for quota or endpoint purposes.
            with self.assertRaises(ValueError):
                edge.query(False, 5)
            export.close()

    def test_manifest_identity_and_validation_rules(self):
        good = RangeManifest(
            hashlib.sha256(json.dumps(
                [((0, 10),), ()], ensure_ascii=False, separators=(',', ':')).encode()
            ).hexdigest(),
            ((0, 10),), ())
        validate_manifest(good)
        with self.assertRaises(ValueError):
            validate_manifest(RangeManifest('deadbeef', ((0, 10),), ()))
        rows = (('k', 5, 'a' * 64, 1),)
        bad_id = RangeManifest('0' * 64, ((0, 10),), rows)
        with self.assertRaises(ValueError):
            validate_manifest(bad_id)
        # Unsorted rows, bad digests, out-of-window ranks are all rejected.
        valid_digest = 'a' * 64
        with self.assertRaises(ValueError):
            validate_manifest(RangeManifest('x', ((0, 10),),
                                            (('b', 1, valid_digest, 0),
                                             ('a', 1, valid_digest, 0))))
        with self.assertRaises(ValueError):
            validate_manifest(RangeManifest('x', ((0, 10),),
                                            (('a', 1, 'ZZ', 0),)))
        with self.assertRaises(ValueError):
            validate_manifest(RangeManifest('x', ((0, 10),),
                                            (('a', 11, valid_digest, 0),)))


if __name__ == '__main__':
    unittest.main(verbosity=2)

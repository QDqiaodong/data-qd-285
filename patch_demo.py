"""Runnable walkthrough for checked-patch previews and atomic application.

    python3 -B patch_demo.py
"""
import os
import tempfile

from range_cache import PatchBusy, PatchConflict, PatchReserved, RangeStore


def main():
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, 'ranges.db')
        store = RangeStore(path, max_history_bytes=1024)
        store.put('a', 1, 'apple')
        store.put('b', 2, 'plum')
        store.put('z', 30, 'outside')
        store.query(0, 10)                     # warm the legacy window cache

        # 1. Check the range. rows is the complete checked view.
        preview = store.preview_patch(0, 10)
        print('checked %r -> %r' % (preview.rows, preview.token[:8] + '...'))

        # 2. A competing write to an in-range rank is refused while the
        #    ticket is valid, so the checked decision stays sound.
        try:
            store.put('phantom', 6, 'temp')
        except PatchReserved:
            print('competing insert refused; ticket still valid')

        # 3. Out-of-range writes still commit normally.
        print('out-of-range put evicted %d window(s)' % store.put('z', 30, 'moved-on'))

        # 4. Apply the batch. Both bodies stay live, so the swap is accepted
        #    and only the checked windows lose their cached result.
        evicted = store.apply_patch(
            preview.token,
            [('put', 'a', 4, 'plum'), ('put', 'b', 2, 'apple')])
        print('applied swap; evicted %d window(s)' % evicted)
        print('live rows: %r' % (store.query(0, 10).rows,))

        # 5. Resending the identical batch only confirms the original commit.
        print('resend evicted %d window(s)' % store.apply_patch(
            preview.token,
            [('put', 'a', 4, 'plum'), ('put', 'b', 2, 'apple')]))
        store.close_patch(preview.token)


if __name__ == '__main__':
    main()

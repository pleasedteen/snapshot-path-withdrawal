"""snapshelf 修订稿（字节范围改底图）端到端测试。

覆盖需求逐条对应：
1. 原素材移走后仍能凭库内底图开稿/续写；
2. 从已有版本开修订稿，按字节范围修改；
3. 两个进程改同一稿的不同位置，两处修改都保留；
4. 写入确认后再覆盖同一段，该段以后一次写入为准（含跨进程）；
5. 封版前只能恢复旧版，封版后新旧两版按各自版本号恢复；
6. 撤回仍以开稿受理时间为界；
7. 32 MiB 底图累计改写 1 MiB、写入进程全部 SIGKILL 后，重开库到首笔
   续写确认 ≤ 5 秒，已确认修改不丢；
8. 封版并回收后库（含工作文件）逻辑长度 ≤ 48 MiB，硬链接只计一次。

运行（在项目根目录）：
    python3 -m unittest tests.test_revisions -v
    python3 -I run_tests.py        # 发现并运行 tests/ 下全部 test_*.py（含本模块）
"""

from __future__ import annotations

import io
import multiprocessing as mp
import os
import shutil
import tempfile
import time
import unittest
from contextlib import redirect_stdout

from snapshelf import (
    DraftNotFound,
    DraftStateError,
    InvalidByteRange,
    SnapshotLibrary,
    SnapShelfError,
)
from snapshelf.storage import object_abs_path

from tests import _claude_rev_workers as rw


MiB = 1024 * 1024


def write_file(path: str, content: bytes) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as fh:
        fh.write(content)


def read_file(path: str) -> bytes:
    with open(path, "rb") as fh:
        return fh.read()


def make_image(size: int, seed: int = 1) -> bytes:
    """确定性图案底图（分块平铺，避免逐字节 Python 生成大对象）。"""

    tile = bytes((i * 31 + seed * 17) & 0xFF for i in range(1 << 16))
    repeats = (size + len(tile) - 1) // len(tile)
    return (tile * repeats)[:size]


def apply_ranges(base: bytes, ranges: list[tuple[int, bytes]]) -> bytes:
    buf = bytearray(base)
    for offset, data in ranges:  # 按确认顺序叠加，重叠后写覆盖
        buf[offset : offset + len(data)] = data
    return bytes(buf)


def wait_for_file(path: str, timeout: float = 60.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if os.path.exists(path):
            return True
        time.sleep(0.02)
    return False


def logical_size_dedup_hardlinks(root: str) -> int:
    """库树逻辑长度合计；同一 inode（硬链接）只计一次。"""

    total = 0
    seen: set[tuple[int, int]] = set()
    for dirpath, _dirs, names in os.walk(root):
        for name in names:
            path = os.path.join(dirpath, name)
            try:
                st = os.stat(path)
            except FileNotFoundError:
                continue
            key = (st.st_dev, st.st_ino)
            if key in seen:
                continue
            seen.add(key)
            total += st.st_size
    return total


class RevisionDraftTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="snapshelf-rev-test-")
        self.libdir = os.path.join(self.tmp, "library")
        self.src = os.path.join(self.tmp, "source")
        os.makedirs(self.src)
        self.lib = SnapshotLibrary(self.libdir, stale_age=0.5)

    def tearDown(self) -> None:
        self.lib.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _backup_base(self, size: int = 4096, rel: str = "art/base.img",
                     extra: dict[str, bytes] | None = None) -> tuple[int, bytes]:
        base = make_image(size)
        write_file(os.path.join(self.src, rel), base)
        for erel, data in (extra or {"notes.txt": b"hello-notes"}).items():
            write_file(os.path.join(self.src, erel), data)
        result = self.lib.backup_directory(self.src)
        return result.version, base

    # -------------------------------------------------------------- #
    # 1+2. 原素材移走后，仍能从已有版本开稿并按字节范围修订
    # -------------------------------------------------------------- #
    def test_revise_after_source_moved_away(self) -> None:
        version, base = self._backup_base(size=8192)
        # 原素材整体移走（不是删除库）：后续修订只能依赖库里的底图对象。
        moved = os.path.join(self.tmp, "source-moved")
        shutil.move(self.src, moved)
        self.assertFalse(os.path.exists(self.src))

        draft = self.lib.open_draft(version, "art/base.img")
        self.assertEqual(draft.base_version, version)
        self.assertEqual(draft.relpath, "art/base.img")
        self.assertEqual(draft.size, len(base))
        self.assertEqual(draft.state, "open")
        self.assertGreater(draft.job_id, 0)

        ack = draft.write(128, b"PATCH-A")
        self.assertEqual(int(ack), ack.seq)          # ack 本身即补丁序号
        self.assertTrue(ack.committed)
        draft.write(4096, b"PATCH-B" * 4)

        expected = apply_ranges(base, [
            (128, b"PATCH-A"),
            (4096, b"PATCH-B" * 4),
        ])
        self.assertEqual(draft.read(), expected)
        self.assertEqual(draft.read(128, 7), b"PATCH-A")

        new_version = int(draft.seal())
        self.assertEqual(new_version, version + 1)
        dest_old = os.path.join(self.tmp, "old")
        dest_new = os.path.join(self.tmp, "new")
        self.lib.restore_version(version, dest_old)
        self.lib.restore_version(new_version, dest_new)
        self.assertEqual(read_file(os.path.join(dest_old, "art/base.img")), base)
        self.assertEqual(
            read_file(os.path.join(dest_new, "art/base.img")), expected
        )
        # 同版本其他文件原样保留。
        self.assertEqual(
            read_file(os.path.join(dest_new, "notes.txt")), b"hello-notes"
        )

    def test_byte_range_writes_and_last_write_wins_same_segment(self) -> None:
        _v, base = self._backup_base(size=4096, extra={})
        draft = self.lib.open_draft(1, "art/base.img")

        # 同一区段：第一次写入确认后，再覆盖；最终以后一次写入为准。
        ack1 = draft.write(100, b"A" * 32)
        self.assertTrue(ack1.committed)
        self.assertEqual(draft.read(100, 32), b"A" * 32)
        ack2 = draft.write(100, b"B" * 32)
        self.assertGreater(int(ack2), int(ack1))
        self.assertEqual(draft.read(100, 32), b"B" * 32)

        # 部分重叠覆盖：只有相交字节被新补丁替换。
        draft.write(110, b"ZZZZ")
        window = draft.read(100, 16)
        self.assertEqual(window, b"B" * 10 + b"ZZZZ" + b"B" * 2)

        expected = bytearray(base)
        expected[100:132] = b"B" * 32
        expected[110:114] = b"ZZZZ"
        self.assertEqual(draft.read(), bytes(expected))
        self.assertEqual(draft.patch_count, 3)

    # -------------------------------------------------------------- #
    # 3. 两个进程改同一稿的不同位置：两处修改都保留
    # -------------------------------------------------------------- #
    def test_two_processes_disjoint_ranges_both_kept(self) -> None:
        size = 256 * 1024
        _v, base = self._backup_base(size=size)
        draft = self.lib.open_draft(1, "art/base.img")
        did = draft.id

        ranges_a = [(off, f"A-{off:06d}-".encode() * 4)
                    for off in (0, 4096, 8192, 12288)]
        ranges_b = [(off, f"B-{off:06d}-".encode() * 4)
                    for off in (65536, 69632, 73728, 77824)]
        # 规整成等长 32 字节段，避免越界。
        ranges_a = [(off, data[:32].ljust(32, b"a")) for off, data in ranges_a]
        ranges_b = [(off, data[:32].ljust(32, b"b")) for off, data in ranges_b]

        ctx = mp.get_context("spawn")
        p1 = ctx.Process(target=rw.write_ranges, args=(self.libdir, did, ranges_a))
        p2 = ctx.Process(target=rw.write_ranges, args=(self.libdir, did, ranges_b))
        p1.start()
        p2.start()
        p1.join(30)
        p2.join(30)
        self.assertEqual(p1.exitcode, 0)
        self.assertEqual(p2.exitcode, 0)

        # 主进程重开句柄后，两处修改都在，且互不影响。
        reopened = self.lib.get_draft(did)
        all_ranges = ranges_a + ranges_b
        self.assertEqual(reopened.patch_count, 8)
        self.assertEqual(reopened.read(), apply_ranges(base, all_ranges))
        for off, data in all_ranges:
            self.assertEqual(reopened.read(off, len(data)), data)

        new_v = int(reopened.seal())
        dest = os.path.join(self.tmp, "multi")
        self.lib.restore_version(new_v, dest)
        self.assertEqual(
            read_file(os.path.join(dest, "art/base.img")),
            apply_ranges(base, all_ranges),
        )

    # -------------------------------------------------------------- #
    # 4. 确认后再覆盖同一段；同段以后一次写入为准（含跨进程）
    # -------------------------------------------------------------- #
    def test_same_segment_overwrite_across_processes_after_ack(self) -> None:
        _v, base = self._backup_base(size=65536, extra={})
        draft = self.lib.open_draft(1, "art/base.img")
        did = draft.id
        off = 2048
        data_a = b"SEGMENT-A-" + b"a" * 22   # 32 字节
        data_b = b"SEGMENT-B-" + b"b" * 22
        self.assertEqual(len(data_a), len(data_b))

        ctx = mp.get_context("spawn")
        ready_a = os.path.join(self.tmp, "ready-a")
        p_a = ctx.Process(
            target=rw.write_one_range,
            args=(self.libdir, did, off, data_a, ready_a),
        )
        p_a.start()
        self.assertTrue(wait_for_file(ready_a), "A 进程未完成确认")
        p_a.join(20)
        self.assertEqual(p_a.exitcode, 0)
        # A 的确认已落库后，B 才覆盖同一段。
        self.assertEqual(self.lib.get_draft(did).read(off, 32), data_a)

        ready_b = os.path.join(self.tmp, "ready-b")
        p_b = ctx.Process(
            target=rw.write_one_range,
            args=(self.libdir, did, off, data_b, ready_b),
        )
        p_b.start()
        self.assertTrue(wait_for_file(ready_b), "B 进程未完成确认")
        p_b.join(20)
        self.assertEqual(p_b.exitcode, 0)

        self.assertEqual(self.lib.get_draft(did).read(off, 32), data_b)
        sealed = int(self.lib.get_draft(did).seal())
        dest = os.path.join(self.tmp, "seg")
        self.lib.restore_version(sealed, dest)
        img = read_file(os.path.join(dest, "art/base.img"))
        self.assertEqual(img[off : off + 32], data_b)
        # 其余字节仍是原底图。
        self.assertEqual(img[:off], base[:off])
        self.assertEqual(img[off + 32 :], base[off + 32 :])

    def test_concurrent_same_segment_never_interleaves(self) -> None:
        _v, base = self._backup_base(size=65536, extra={})
        draft = self.lib.open_draft(1, "art/base.img")
        did = draft.id
        off = 4096
        payload_a = bytes([0xA1]) * 128
        payload_b = bytes([0xB2]) * 128
        ctx = mp.get_context("spawn")
        procs = [
            ctx.Process(target=rw.write_ranges,
                        args=(self.libdir, did, [(off, payload_a)])),
            ctx.Process(target=rw.write_ranges,
                        args=(self.libdir, did, [(off, payload_b)])),
        ]
        for p in procs:
            p.start()
        for p in procs:
            p.join(30)
            self.assertEqual(p.exitcode, 0)
        segment = self.lib.get_draft(did).read(off, 128)
        # 整段来自某一次完整写入（补丁是单条 BLOB、整段应用），绝不拼接。
        self.assertIn(segment, (payload_a, payload_b))

    # -------------------------------------------------------------- #
    # 5. 封版前后的可恢复版本边界
    # -------------------------------------------------------------- #
    def test_only_old_version_restorable_before_seal(self) -> None:
        v1, base = self._backup_base(size=4096)
        draft = self.lib.open_draft(v1, "art/base.img")
        draft.write(0, b"REV" + b"x" * 10)

        # 封版前：版本序列里只有旧版；草稿 id 不是版本号。
        self.assertEqual([v.version for v in self.lib.list_versions()], [v1])
        with self.assertRaises(SnapShelfError):
            self.lib.restore_version(999, os.path.join(self.tmp, "nope"))
        # 旧版仍按原版本号恢复，内容是未改底图。
        dest_old = os.path.join(self.tmp, "old-before-seal")
        self.lib.restore_version(v1, dest_old)
        self.assertEqual(read_file(os.path.join(dest_old, "art/base.img")), base)

        new_v = int(draft.seal())
        self.assertGreater(new_v, v1)
        self.assertEqual(
            [v.version for v in self.lib.list_versions()], [v1, new_v]
        )
        # 封版后：新旧两版都能按各自原版本号恢复，内容各自正确。
        dest_a = os.path.join(self.tmp, "restore-v1")
        dest_b = os.path.join(self.tmp, "restore-vnew")
        self.lib.restore_version(v1, dest_a)
        self.lib.restore_version(new_v, dest_b)
        self.assertEqual(read_file(os.path.join(dest_a, "art/base.img")), base)
        revised = apply_ranges(base, [(0, b"REV" + b"x" * 10)])
        self.assertEqual(read_file(os.path.join(dest_b, "art/base.img")), revised)

    def test_multiple_drafts_seal_to_distinct_versions(self) -> None:
        v1, base = self._backup_base(size=8192, extra={})
        d1 = self.lib.open_draft(v1, "art/base.img")
        d2 = self.lib.open_draft(v1, "art/base.img")
        d1.write(0, b"FIRST" + b"1" * 27)
        d2.write(1024, b"SECOND" + b"2" * 26)
        nv1 = int(d1.seal())
        nv2 = int(d2.seal())
        self.assertEqual((nv1, nv2), (2, 3))
        self.assertEqual([v.version for v in self.lib.list_versions()], [1, 2, 3])

        expected_1 = apply_ranges(base, [(0, b"FIRST" + b"1" * 27)])
        expected_2 = apply_ranges(base, [(1024, b"SECOND" + b"2" * 26)])
        d1d = os.path.join(self.tmp, "d1")
        d2d = os.path.join(self.tmp, "d2")
        self.lib.restore_version(nv1, d1d)
        self.lib.restore_version(nv2, d2d)
        self.assertEqual(read_file(os.path.join(d1d, "art/base.img")), expected_1)
        self.assertEqual(read_file(os.path.join(d2d, "art/base.img")), expected_2)
        # v1 原样。
        d0 = os.path.join(self.tmp, "d0")
        self.lib.restore_version(v1, d0)
        self.assertEqual(read_file(os.path.join(d0, "art/base.img")), base)

    # -------------------------------------------------------------- #
    # 6. 撤回仍以开稿受理时间为界
    # -------------------------------------------------------------- #
    def test_withdraw_after_open_hides_revised_path_in_sealed_version(self) -> None:
        v1, base = self._backup_base(size=4096)
        draft = self.lib.open_draft(v1, "art/base.img")
        open_seq = draft.job_id
        # 开稿受理之后撤回同一路径（与"撤回前受理的备份被隐藏"同构）。
        w = self.lib.withdraw("art/base.img")
        self.assertGreaterEqual(w.seq, open_seq)
        draft.write(0, b"AFTER-WITHDRAW")

        new_v = int(draft.seal())
        rels_new = {f.relpath for f in self.lib.list_files(new_v)}
        rels_old = {f.relpath for f in self.lib.list_files(v1)}
        self.assertNotIn("art/base.img", rels_new)
        self.assertNotIn("art/base.img", rels_old)
        self.assertIn("notes.txt", rels_new)

        dest = os.path.join(self.tmp, "withdrawn-rev")
        self.lib.restore_version(new_v, dest)
        self.assertFalse(os.path.exists(os.path.join(dest, "art/base.img")))
        self.assertTrue(os.path.exists(os.path.join(dest, "notes.txt")))

    def test_withdraw_before_open_does_not_bound_new_revision(self) -> None:
        # 撤回先于开稿受理：新稿封版出的新版本以开稿时间为界，
        # 同路径修订件照常可见、可恢复（对应"撤回之后受理的备份照常可见"）。
        v1, base = self._backup_base(size=4096)
        w = self.lib.withdraw("art/base.img")
        self.assertEqual(
            {f.relpath for f in self.lib.list_files(v1)}, {"notes.txt"}
        )

        draft = self.lib.open_draft(v1, "art/base.img")
        self.assertGreater(draft.job_id, w.seq)
        draft.write(0, b"NEW-REVISION!!")
        new_v = int(draft.seal())
        rels = {f.relpath for f in self.lib.list_files(new_v)}
        self.assertIn("art/base.img", rels)

        dest = os.path.join(self.tmp, "post-withdraw-rev")
        self.lib.restore_version(new_v, dest)
        img = read_file(os.path.join(dest, "art/base.img"))
        patch = b"NEW-REVISION!!"
        self.assertEqual(img[: len(patch)], patch)
        self.assertEqual(img[len(patch) :], base[len(patch) :])

    def test_withdraw_other_path_does_not_touch_draft_image(self) -> None:
        v1, _base = self._backup_base(size=4096)
        draft = self.lib.open_draft(v1, "art/base.img")
        draft.write(0, b"KEEP-IMAGE")
        self.lib.withdraw("notes.txt")
        new_v = int(draft.seal())
        rels = {f.relpath for f in self.lib.list_files(new_v)}
        self.assertEqual(rels, {"art/base.img"})
        dest = os.path.join(self.tmp, "other-withdraw")
        self.lib.restore_version(new_v, dest)
        self.assertEqual(
            read_file(os.path.join(dest, "art/base.img"))[:10], b"KEEP-IMAGE"
        )
        self.assertFalse(os.path.exists(os.path.join(dest, "notes.txt")))

    # -------------------------------------------------------------- #
    # 7. 输入校验 / 状态机 / 持久化
    # -------------------------------------------------------------- #
    def test_invalid_byte_ranges_rejected_atomically(self) -> None:
        _v, _base = self._backup_base(size=1024, extra={})
        draft = self.lib.open_draft(1, "art/base.img")
        for bad_offset, bad_data in [
            (-1, b"x"),
            (1024, b"x"),          # 起点恰在末尾，1 字节越界
            (1000, b"x" * 30),     # 越界 6 字节
            (0, b"x" * 1025),
        ]:
            with self.assertRaises(InvalidByteRange):
                draft.write(bad_offset, bad_data)
        self.assertEqual(draft.patch_count, 0)
        # 合法写入不受影响。
        ack = draft.write(10, b"ok")
        self.assertTrue(ack.committed)
        self.assertEqual(draft.patch_count, 1)
        self.assertEqual(draft.read(10, 2), b"ok")

    def test_draft_state_machine_and_missing(self) -> None:
        _v, _base = self._backup_base(size=1024, extra={})
        with self.assertRaises(DraftNotFound):
            self.lib.get_draft(9999)
        with self.assertRaises(DraftNotFound):
            self.lib.write_draft(9999, 0, b"x")

        draft = self.lib.open_draft(1, "art/base.img")
        draft.write(0, b"x")
        draft.abort()
        self.assertEqual(self.lib.draft_info(draft.id).state, "aborted")
        with self.assertRaises(DraftStateError):
            draft.write(1, b"y")
        with self.assertRaises(DraftStateError):
            draft.seal()

        draft2 = self.lib.open_draft(1, "art/base.img")
        draft2.write(0, b"z")
        draft2.seal()
        with self.assertRaises(DraftStateError):
            draft2.write(1, b"w")
        # 重复封版幂等返回同一版本号。
        self.assertEqual(int(draft2.seal()), 2)
        states = {d.state for d in self.lib.list_drafts()}
        self.assertEqual(states, {"aborted", "sealed"})

    def test_confirmed_patches_survive_reopen(self) -> None:
        _v, base = self._backup_base(size=16384, extra={})
        draft = self.lib.open_draft(1, "art/base.img")
        ranges = [(100, b"alpha"), (5000, b"beta" * 8), (16000, b"omega")]
        for off, data in ranges:
            draft.write(off, data)
        did = draft.id
        self.lib.close()

        lib2 = SnapshotLibrary(self.libdir, auto_reap=False)
        try:
            d2 = lib2.get_draft(did)
            self.assertEqual(d2.state, "open")
            self.assertEqual(d2.read(), apply_ranges(base, ranges))
            # 重开后续写并封版。
            d2.write(2000, b"continuation")
            new_v = int(d2.seal())
        finally:
            lib2.close()

        lib3 = SnapshotLibrary(self.libdir, auto_reap=False)
        try:
            dest = os.path.join(self.tmp, "reopen-seal")
            lib3.restore_version(new_v, dest)
            expected = apply_ranges(base, ranges + [(2000, b"continuation")])
            self.assertEqual(read_file(os.path.join(dest, "art/base.img")), expected)
        finally:
            lib3.close()

    # -------------------------------------------------------------- #
    # 8. 回收必须保留未封版稿与已封版修订的底图对象
    # -------------------------------------------------------------- #
    def test_gc_preserves_draft_base_even_when_withdrawn_in_base_version(self) -> None:
        v1, _base = self._backup_base(size=8192)
        # 撤回先于开稿：底图在 v1 已不可见，普通可达性不再引用其对象。
        self.lib.withdraw("art/base.img")

        draft = self.lib.open_draft(v1, "art/base.img")
        self.assertGreater(draft.job_id, self.lib.list_withdrawals()[-1].seq)
        base_sha = self.lib.draft_info(draft.id).base_sha256
        base_obj = object_abs_path(self.libdir, base_sha)
        self.assertTrue(os.path.exists(base_obj))

        # 未封版稿仍钉住底图：GC 不能删它。
        report = self.lib.garbage_collect()
        self.assertTrue(os.path.exists(base_obj), "在途修订稿的底图不能被回收")
        self.assertEqual(report.deleted_objects, 0)

        draft.write(0, b"still-alive")
        new_v = int(draft.seal())
        self.lib.garbage_collect()
        self.assertTrue(os.path.exists(base_obj), "已封版修订依赖的底图不能被回收")

        dest = os.path.join(self.tmp, "gc-rev")
        self.lib.restore_version(new_v, dest)
        img = read_file(os.path.join(dest, "art/base.img"))
        self.assertEqual(img[:11], b"still-alive")

    def test_corrupted_base_reports_through_revision_restore(self) -> None:
        v1, _base = self._backup_base(size=4096, extra={})
        draft = self.lib.open_draft(v1, "art/base.img")
        draft.write(0, b"PATCH")
        new_v = int(draft.seal())
        base_sha = self.lib.draft_info(draft.id).base_sha256
        base_obj = object_abs_path(self.libdir, base_sha)
        # 同尺寸破坏底图字节。
        with open(base_obj, "r+b") as fh:
            fh.seek(10)
            fh.write(b"BROKEN!!!!")

        from snapshelf import PayloadCorrupted

        dest = os.path.join(self.tmp, "corrupt-rev")
        with self.assertRaises(PayloadCorrupted) as ctx:
            self.lib.restore_version(new_v, dest)
        self.assertTrue(any(item[0] == "art/base.img" for item in ctx.exception.corrupted))
        self.assertFalse(os.path.exists(dest), "损坏时不得交付半成品")
        # 不引用该底图的旧版本其他文件场景：v1 同样引用坏对象，也应拒绝。
        with self.assertRaises(PayloadCorrupted):
            self.lib.restore_version(v1, os.path.join(self.tmp, "corrupt-v1"))


class RevisionPerformanceSpaceTestCase(unittest.TestCase):
    """32 MiB 底图 / 1 MiB 累计改写 / SIGKILL / 5 秒 / 48 MiB 预算。"""

    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="snapshelf-rev-perf-")
        self.libdir = os.path.join(self.tmp, "library")
        self.src = os.path.join(self.tmp, "source")
        os.makedirs(self.src)
        self.lib = SnapshotLibrary(self.libdir, stale_age=0.5)
        self.procs: list[mp.Process] = []

    def tearDown(self) -> None:
        for p in self.procs:
            if p.is_alive():
                p.kill()
                p.join(5)
        self.lib.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _build_32mib_base(self) -> tuple[int, bytes]:
        size = 32 * MiB
        base = make_image(size, seed=7)
        write_file(os.path.join(self.src, "base.img"), base)
        write_file(os.path.join(self.src, "extra.txt"), b"extra")
        result = self.lib.backup_directory(self.src)
        return result.version, base

    def test_kill_all_writers_reopen_continuation_under_5s(self) -> None:
        n_proc = 4
        ranges_per_proc = 4
        chunk = (1 * MiB) // (n_proc * ranges_per_proc)  # 64 KiB
        self.assertEqual(chunk * n_proc * ranges_per_proc, 1 * MiB)

        version, base = self._build_32mib_base()
        # 原素材移走，确认续写完全不依赖源目录。
        shutil.move(self.src, os.path.join(self.tmp, "source-moved"))

        draft = self.lib.open_draft(version, "base.img")
        did = draft.id
        expected = bytearray(base)

        ctx = mp.get_context("spawn")
        seg = 0
        for pi in range(n_proc):
            ranges: list[tuple[int, bytes]] = []
            ready = os.path.join(self.tmp, f"ready-{pi}")
            for _ri in range(ranges_per_proc):
                offset = seg * chunk
                data = make_image(chunk, seed=100 + seg)  # 每段确定性图案
                ranges.append((offset, data))
                expected[offset : offset + chunk] = data
                seg += 1
            p = ctx.Process(
                target=rw.write_ranges_then_park,
                args=(self.libdir, did, ranges, ready),
            )
            p.start()
            self.procs.append(p)
            self.assertTrue(
                wait_for_file(ready, timeout=90), f"writer {pi} 未完成确认"
            )

        # 所有写入进程全部强退。
        for p in self.procs:
            p.kill()
        for p in self.procs:
            p.join(15)
            self.assertNotEqual(p.exitcode, 0, "夹具进程应被 SIGKILL")
            self.assertEqual(p.exitcode, -9)
        self.procs.clear()

        # 等孤儿心跳超过短阈值，模拟重开时的崩溃清理路径。
        time.sleep(0.8)

        # 从重新开库到首笔续写确认计时（含开库构造与句柄重挂载）。
        t0 = time.monotonic()
        lib2 = SnapshotLibrary(self.libdir, stale_age=0.5)
        try:
            d2 = lib2.get_draft(did)
            cont_offset = seg * chunk  # 1 MiB 处
            cont_data = b"CONTINUATION-ACK-" * 800  # 14400 字节
            ack = d2.write(cont_offset, cont_data)
            elapsed = time.monotonic() - t0
            self.assertTrue(ack.committed)
            self.assertLess(
                elapsed, 5.0,
                f"重开→首笔续写确认耗时 {elapsed:.3f}s，超过 5s 预算",
            )
            print(f"\n[perf] 重开→首笔续写确认 {elapsed*1000:.1f} ms")
            expected[cont_offset : cont_offset + len(cont_data)] = cont_data

            # 先前确认的 1 MiB 修改 + 续写一笔，全部不丢。
            self.assertEqual(d2.read(), bytes(expected))

            new_v = int(d2.seal())
            dest_old = os.path.join(self.tmp, "restore-old")
            dest_new = os.path.join(self.tmp, "restore-new")
            lib2.restore_version(version, dest_old)
            lib2.restore_version(new_v, dest_new)
            self.assertEqual(
                read_file(os.path.join(dest_old, "base.img")), base
            )
            self.assertEqual(
                read_file(os.path.join(dest_new, "base.img")), bytes(expected)
            )
        finally:
            lib2.close()

    def test_seal_and_gc_library_within_48mib_counting_hardlinks_once(self) -> None:
        version, base = self._build_32mib_base()
        draft = self.lib.open_draft(version, "base.img")

        # 累计改写 1 MiB：8 段、每段 128 KiB，散布在底图各处。
        total_written = 0
        expected = bytearray(base)
        for i in range(8):
            offset = i * (3 * MiB) + 12345  # 散布、非对齐
            data = make_image(128 * 1024, seed=200 + i)
            draft.write(offset, data)
            expected[offset : offset + len(data)] = data
            total_written += len(data)
        self.assertEqual(total_written, 1 * MiB)

        new_v = int(draft.seal())
        report = self.lib.garbage_collect()
        self.assertGreaterEqual(report.reachable_objects, 2)

        size = logical_size_dedup_hardlinks(self.libdir)
        print(
            f"\n[space] 封版回收后库逻辑长度 {size} B = {size / MiB:.2f} MiB "
            f"（上限 48 MiB）"
        )
        self.assertLessEqual(size, 48 * MiB)

        # 物理上 32 MiB 级对象只能有底图一份（修订没有整图副本）。
        big_objects = []
        objects_dir = os.path.join(self.libdir, "objects")
        for dp, _d, names in os.walk(objects_dir):
            for name in names:
                p = os.path.join(dp, name)
                if os.path.isfile(p) and os.path.getsize(p) == 32 * MiB:
                    big_objects.append(p)
        self.assertEqual(len(big_objects), 1)

        # 硬链接去重计数自检：给底图对象造一个硬链接到工作文件区，
        # 计数仍应只算一次 inode（且总量依旧远低于上限）。
        link_dir = os.path.join(self.libdir, "drafts")
        os.makedirs(link_dir, exist_ok=True)
        os.link(big_objects[0], os.path.join(link_dir, "base-hardlink.img"))
        size_with_link = logical_size_dedup_hardlinks(self.libdir)
        self.assertEqual(size_with_link, size)  # 同一 inode 不重复计

        # 封版后新旧两版按各自版本号恢复且内容正确。
        dest_old = os.path.join(self.tmp, "space-old")
        dest_new = os.path.join(self.tmp, "space-new")
        self.lib.restore_version(version, dest_old)
        self.lib.restore_version(new_v, dest_new)
        self.assertEqual(read_file(os.path.join(dest_old, "base.img")), base)
        self.assertEqual(
            read_file(os.path.join(dest_new, "base.img")), bytes(expected)
        )


class RevisionCliTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="snapshelf-rev-cli-")
        self.libdir = os.path.join(self.tmp, "library")
        self.src = os.path.join(self.tmp, "source")
        os.makedirs(self.src)
        write_file(os.path.join(self.src, "base.img"), b"X" * 4096)
        from snapshelf.cli import main as cli_main

        self.cli_main = cli_main
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                cli_main(["--lib", self.libdir, "backup", self.src]), 0
            )

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_cli_draft_open_write_seal_list(self) -> None:
        from snapshelf.cli import main as cli_main

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main([
                "--lib", self.libdir, "draft-open",
                "--version", "1", "--path", "base.img",
            ])
        self.assertEqual(rc, 0)
        self.assertIn("draft=1", buf.getvalue())

        data_file = os.path.join(self.tmp, "patch.bin")
        write_file(data_file, b"CLI-PATCH")
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main([
                "--lib", self.libdir, "draft-write",
                "--draft", "1", "--offset", "16", "--data-file", data_file,
            ])
        self.assertEqual(rc, 0)
        self.assertIn("确认", buf.getvalue())

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["--lib", self.libdir, "drafts"])
        self.assertEqual(rc, 0)
        self.assertIn("base.img", buf.getvalue())

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["--lib", self.libdir, "draft-seal", "--draft", "1"])
        self.assertEqual(rc, 0)
        self.assertIn("新版本 v2", buf.getvalue())

        dest = os.path.join(self.tmp, "cli-restore")
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main([
                "--lib", self.libdir, "restore",
                "--version", "2", "--dest", dest,
            ])
        self.assertEqual(rc, 0)
        img = read_file(os.path.join(dest, "base.img"))
        self.assertEqual(img[16:25], b"CLI-PATCH")


if __name__ == "__main__":
    unittest.main(verbosity=2)

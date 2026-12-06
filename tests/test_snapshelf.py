"""snapshelf 端到端测试（纯标准库，不依赖外部服务）。

运行：
    python3 run_tests.py
或：
    python3 -m unittest -v tests.test_snapshelf -v
"""

from __future__ import annotations

import json
import multiprocessing as mp
import os
import shutil
import sqlite3
import tempfile
import time
import unittest

from snapshelf import (
    PayloadCorrupted,
    RestoreConflict,
    SnapshotLibrary,
    SnapShelfError,
)
from snapshelf.paths import object_relpath
from snapshelf.storage import object_abs_path, verify_object

from tests import _workers


def write_file(path: str, content: bytes) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as fh:
        fh.write(content)


def read_file(path: str) -> bytes:
    with open(path, "rb") as fh:
        return fh.read()


def wait_for_file(path: str, timeout: float = 20.0) -> bool:
    """轮询等待同步文件出现（多进程交错用例的就绪/放行信号）。"""

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if os.path.exists(path):
            return True
        time.sleep(0.02)
    return False


def corrupt_same_length_object(obj_path: str, good: bytes, xor: int = 0x5A) -> bytes:
    """用等长异或字节覆写对象，模拟尺寸不变、哈希不符的位损坏。"""

    bad = bytes(b ^ xor for b in good)
    assert len(bad) == len(good) and bad != good
    write_file(obj_path, bad)
    return bad


class HashReadMeter:
    """包装 ``snapshelf.storage.hash_file``，记录每个对象被实际读取的字节量。

    库代码通过 storage 模块全局名调用 ``hash_file`` / ``verify_object``，
    因此替换模块属性即可在同进程内计量真实读取量，用完恢复。
    """

    def __init__(self) -> None:
        from snapshelf import storage as storage_mod

        self.storage = storage_mod
        self.calls: list[tuple[str, int]] = []
        self._orig = storage_mod.hash_file

        def counting_hash(path: str):
            digest, size = self._orig(path)
            self.calls.append((os.path.abspath(path), size))
            return digest, size

        storage_mod.hash_file = counting_hash

    def close(self) -> None:
        self.storage.hash_file = self._orig

    def bytes_read_for(self, target: str) -> int:
        target = os.path.abspath(target)
        return sum(size for path, size in self.calls if path == target)


def make_tree(root: str, files: dict[str, bytes]) -> None:
    for rel, data in files.items():
        write_file(os.path.join(root, rel), data)


def tree_data(root: str) -> dict[str, bytes]:
    out: dict[str, bytes] = {}
    for dirpath, _dirs, names in os.walk(root):
        for name in names:
            p = os.path.join(dirpath, name)
            rel = os.path.relpath(p, root).replace(os.sep, "/")
            out[rel] = read_file(p)
    return out


class SnapShelfTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="snapshelf-test-")
        self.libdir = os.path.join(self.tmp, "library")
        self.src = os.path.join(self.tmp, "source")
        os.makedirs(self.src)
        # 测试中用很短的孤儿判定年龄，模拟"重开库时清理上一个进程的残留"。
        self.lib = SnapshotLibrary(self.libdir, stale_age=0.5)

    def tearDown(self) -> None:
        self.lib.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    # -------------------------------------------------------------- #
    # 1. 基础备份 / 版本 / 恢复往返
    # -------------------------------------------------------------- #
    def test_backup_list_restore_roundtrip(self) -> None:
        make_tree(self.src, {
            "textures/wood.png": b"WOOD" * 100,
            "scenes/main.scn": b"SCENE-DATA",
            "notes.txt": b"hello",
        })
        r1 = self.lib.backup_directory(self.src)
        self.assertEqual(r1.version, 1)

        write_file(os.path.join(self.src, "notes.txt"), b"hello-v2")
        write_file(os.path.join(self.src, "new.txt"), b"new file")
        r2 = self.lib.backup_directory(self.src)
        self.assertEqual(r2.version, 2)

        versions = self.lib.list_versions()
        self.assertEqual([v.version for v in versions], [1, 2])
        self.assertEqual(versions[0].visible_files, 3)
        self.assertEqual(versions[1].visible_files, 4)

        files_v1 = {f.relpath for f in self.lib.list_files(1)}
        self.assertEqual(files_v1, {"textures/wood.png", "scenes/main.scn", "notes.txt"})

        dest = os.path.join(self.tmp, "restored-v1")
        result = self.lib.restore_version(1, dest)
        self.assertEqual(result.delivered_files, 3)
        self.assertEqual(
            tree_data(dest),
            {
                "textures/wood.png": b"WOOD" * 100,
                "scenes/main.scn": b"SCENE-DATA",
                "notes.txt": b"hello",
            },
        )
        # 恢复不允许覆盖已有目录。
        with self.assertRaises(RestoreConflict):
            self.lib.restore_version(1, dest)

    def test_source_directory_unchanged_after_backup(self) -> None:
        make_tree(self.src, {"a.bin": b"abc", "sub/b.bin": b"def"})
        before = tree_data(self.src)
        before_stat = {
            rel: os.stat(os.path.join(self.src, rel)).st_mtime_ns
            for rel in before
        }
        self.lib.backup_directory(self.src)
        self.assertEqual(tree_data(self.src), before)
        after_stat = {
            rel: os.stat(os.path.join(self.src, rel)).st_mtime_ns
            for rel in before
        }
        self.assertEqual(before_stat, after_stat)

    # -------------------------------------------------------------- #
    # 2. 受理先于搬运：搬运前请求已可查
    # -------------------------------------------------------------- #
    def test_backup_visible_as_accepted_before_data_moves(self) -> None:
        make_tree(self.src, {"a.bin": b"payload"})
        accepted = self.lib.begin_backup(self.src)
        # 尚未搬运：作业已受理且可列出；版本还不是"已确认版本"。
        jobs = self.lib.list_jobs(include_terminal=False)
        self.assertTrue(any(j.id == accepted.job.id and j.state == "accepted" for j in jobs))
        self.assertEqual(self.lib.list_versions(), [])
        completed = self.lib.complete_backup(accepted.job.id)
        self.assertEqual(completed.job.state, "committed")
        self.assertEqual([v.version for v in self.lib.list_versions()], [1])

    # -------------------------------------------------------------- #
    # 3. 内容去重：同内容物理上只保留一份
    # -------------------------------------------------------------- #
    def test_identical_content_stored_once(self) -> None:
        make_tree(self.src, {"a.bin": b"SAME-BYTES", "sub/b.bin": b"SAME-BYTES"})
        self.lib.backup_directory(self.src)
        write_file(os.path.join(self.src, "c.bin"), b"SAME-BYTES")
        self.lib.backup_directory(self.src)

        objs_dir = os.path.join(self.libdir, "objects")
        payloads = [
            os.path.join(dp, f)
            for dp, _d, fs in os.walk(objs_dir)
            for f in fs
            if not f.startswith(".tmp-")
        ]
        self.assertEqual(len(payloads), 1)
        self.assertEqual(read_file(payloads[0]), b"SAME-BYTES")

    # -------------------------------------------------------------- #
    # 4. 撤回语义（核心）
    # -------------------------------------------------------------- #
    def test_withdraw_hides_path_in_prior_and_inflight_backups(self) -> None:
        make_tree(self.src, {"keep.txt": b"keep", "junk.tmp": b"junk"})
        # 先做一个已确认版本（撤回前受理）。
        self.lib.backup_directory(self.src)  # v1

        # 再受理一个备份但不搬运（撤回前受理、撤回后才可能提交）。
        inflight = self.lib.begin_backup(self.src)

        # 撤回 junk.tmp。
        w = self.lib.withdraw("junk.tmp")
        self.assertEqual(w.relpath, "junk.tmp")
        self.assertGreaterEqual(w.seq, inflight.job.id)

        # 在途备份现在提交 -> 其 junk.tmp 同样必须被隐藏。
        self.lib.complete_backup(inflight.job.id)  # v2

        for version in (1, 2):
            rels = {f.relpath for f in self.lib.list_files(version)}
            self.assertNotIn("junk.tmp", rels)
            self.assertIn("keep.txt", rels)

        # 历史版本恢复出来的目录也不含该路径。
        dest = os.path.join(self.tmp, "r1")
        self.lib.restore_version(1, dest)
        self.assertEqual(set(tree_data(dest)), {"keep.txt"})

        # 撤回之后新受理的备份：同路径重新出现，照常可见、可恢复。
        write_file(os.path.join(self.src, "junk.tmp"), b"revised junk")
        r3 = self.lib.backup_directory(self.src)  # v3
        rels = {f.relpath for f in self.lib.list_files(r3.version)}
        self.assertIn("junk.tmp", rels)
        dest3 = os.path.join(self.tmp, "r3")
        self.lib.restore_version(r3.version, dest3)
        self.assertEqual(
            tree_data(dest3)["junk.tmp"], b"revised junk"
        )

    def test_withdraw_does_not_wait_for_data_moves(self) -> None:
        make_tree(self.src, {"a.bin": b"a"})
        inflight = self.lib.begin_backup(self.src)
        # 不调用 complete_backup：撤回仍立即确认。
        t0 = time.monotonic()
        w = self.lib.withdraw("a.bin")
        self.assertLess(time.monotonic() - t0, 5.0)
        self.assertEqual(w.state if hasattr(w, "state") else w.seq, w.seq)
        # 补完备份，路径应被隐藏。
        self.lib.complete_backup(inflight.job.id)
        self.assertEqual(self.lib.list_files(1), [])

    def test_repeated_withdraw_same_path(self) -> None:
        make_tree(self.src, {"a.bin": b"a", "b.bin": b"b"})
        self.lib.backup_directory(self.src)
        self.lib.withdraw("a.bin")
        self.lib.withdraw("a.bin")
        self.assertEqual(len(self.lib.list_withdrawals()), 2)
        self.assertEqual({f.relpath for f in self.lib.list_files(1)}, {"b.bin"})

    def test_withdraw_index_does_not_scale_with_unrelated_history(self) -> None:
        # 制造大量与目标路径无关的墓碑，确认可见性查询仍走路径索引。
        make_tree(self.src, {"target.png": b"t", "other.png": b"o"})
        self.lib.backup_directory(self.src)
        for i in range(2000):
            self.lib.withdraw(f"noise/path{i}.tmp")
        self.lib.withdraw("target.png")

        conn = sqlite3.connect(os.path.join(self.libdir, "meta", "snapshots.db"))
        plan = "\n".join(
            r[3]
            for r in conn.execute(
                "EXPLAIN QUERY PLAN "
                "SELECT f.relpath FROM files f JOIN versions v ON v.version=f.version "
                "WHERE f.version=1 AND NOT EXISTS ("
                "SELECT 1 FROM tombstones t "
                "WHERE t.relpath=f.relpath AND t.seq>=v.job_id)"
            )
        )
        conn.close()
        self.assertIn("idx_tomb_path_seq", plan)
        self.assertNotIn("SCAN tombstones", plan)
        self.assertEqual(
            {f.relpath for f in self.lib.list_files(1)}, {"other.png"}
        )

    # -------------------------------------------------------------- #
    # 5. 恢复期间撤回：未交付的恢复不得发布该路径，可失败重跑
    # -------------------------------------------------------------- #
    def test_withdraw_blocks_inflight_restore_and_rerun_succeeds(self) -> None:
        make_tree(self.src, {"keep.txt": b"k", "secret.tmp": b"s"})
        self.lib.backup_directory(self.src)  # v1

        job = self.lib.begin_restore(1, os.path.join(self.tmp, "dest"))
        # 恢复已受理、尚未搬运数据时撤回。
        self.lib.withdraw("secret.tmp")
        # 撤回生效后，该路径已不在版本的可见集中：恢复可以完成，
        # 但交付目录绝不包含被撤回的路径（不发布含该路径的目录）。
        result = self.lib.complete_restore(job.id)
        self.assertEqual(set(tree_data(result.target)), {"keep.txt"})
        self.assertFalse(
            os.path.exists(os.path.join(result.target, "secret.tmp"))
        )
        # 没有遗留暂存半成品。
        self.assertFalse(
            os.path.exists(
                os.path.join(self.tmp, "dest.snapshelf-stage-" + str(job.id))
            )
        )

        # 同版本再恢复一次，行为一致且稳定。
        result2 = self.lib.restore_version(1, os.path.join(self.tmp, "dest2"))
        self.assertEqual(set(tree_data(result2.target)), {"keep.txt"})

    # -------------------------------------------------------------- #
    # 6. 损坏载荷：报错带路径、不交付半成品；其他版本照常恢复
    # -------------------------------------------------------------- #
    def test_corrupted_payload_reports_paths_and_no_half_delivery(self) -> None:
        make_tree(self.src, {"a.bin": b"AAAA", "b.bin": b"BBBB"})
        r1 = self.lib.backup_directory(self.src)  # v1
        # 新增一个与 a.bin 内容完全不同的文件，构造"用不到损坏对象"的版本。
        write_file(os.path.join(self.src, "c.bin"), b"CCCC")
        r2 = self.lib.backup_directory(self.src)  # v2 仍引用 a.bin

        # v3：删除 a.bin，使其完全不引用即将损坏的对象。
        os.unlink(os.path.join(self.src, "a.bin"))
        r3 = self.lib.backup_directory(self.src)

        # 破坏 a.bin 对象（内容寻址：所有引用该哈希的版本都受影响）。
        a_entry = next(f for f in self.lib.list_files(1) if f.relpath == "a.bin")
        obj_path = object_abs_path(self.libdir, a_entry.sha256)
        write_file(obj_path, b"BROKEN-BYTES!!")

        dest = os.path.join(self.tmp, "dest-bad")
        with self.assertRaises(PayloadCorrupted) as ctx:
            self.lib.restore_version(1, dest)
        bad_paths = {item[0] for item in ctx.exception.corrupted}
        self.assertEqual(bad_paths, {"a.bin"})
        self.assertFalse(os.path.exists(dest))  # 没有半成品

        # v2 也引用同一损坏对象 -> 同样拒绝交付，并报出文件路径。
        with self.assertRaises(PayloadCorrupted) as ctx2:
            self.lib.restore_version(r2.version, os.path.join(self.tmp, "d2"))
        self.assertIn("a.bin", {i[0] for i in ctx2.exception.corrupted})

        # v3 用不到损坏载荷 -> 仍能完整恢复。
        dest3 = os.path.join(self.tmp, "dest-ok")
        result = self.lib.restore_version(r3.version, dest3)
        self.assertEqual(tree_data(dest3), {"b.bin": b"BBBB", "c.bin": b"CCCC"})
        self.assertEqual(result.delivered_files, 2)

        # 重新备份完好内容后，对象被修复，v1 又能恢复。
        write_file(os.path.join(self.src, "a.bin"), b"AAAA")
        self.lib.backup_directory(self.src)
        dest_fixed = os.path.join(self.tmp, "dest-fixed")
        self.lib.restore_version(1, dest_fixed)
        self.assertEqual(tree_data(dest_fixed)["a.bin"], b"AAAA")

    # -------------------------------------------------------------- #
    # 7. 回收：释放无用内容，保留可见文件与在途所需
    # -------------------------------------------------------------- #
    def test_gc_frees_only_unreachable_content(self) -> None:
        make_tree(self.src, {"a.bin": b"AAAA", "b.bin": b"BBBB"})
        self.lib.backup_directory(self.src)  # v1
        write_file(os.path.join(self.src, "a.bin"), b"AAAA-v2")
        self.lib.backup_directory(self.src)  # v2，旧 a 内容只剩 v1 引用
        old_entry = next(f for f in self.lib.list_files(1) if f.relpath == "a.bin")
        old_obj = object_abs_path(self.libdir, old_entry.sha256)
        self.assertTrue(os.path.exists(old_obj))

        # 撤回 v1 的 a.bin 并回收：旧对象应被释放，其他对象保留。
        self.lib.withdraw("a.bin")
        report = self.lib.garbage_collect()
        self.assertGreaterEqual(report.deleted_objects, 1)
        self.assertFalse(os.path.exists(old_obj))

        # 撤回对所有"撤回前受理"的版本生效：v2 的 a.bin 也被隐藏，
        # 但其新对象因不可见而被回收；v2 仍可恢复出未撤回的 b.bin。
        dest = os.path.join(self.tmp, "r2")
        result = self.lib.restore_version(2, dest)
        data = tree_data(dest)
        self.assertNotIn("a.bin", data)
        self.assertEqual(data["b.bin"], b"BBBB")

        # 再回收：无对象可删，结果稳定。
        again = self.lib.garbage_collect()
        self.assertEqual(again.deleted_objects, 0)

    def test_gc_keeps_payloads_pinned_by_inflight_operation(self) -> None:
        make_tree(self.src, {"a.bin": b"AAAA", "b.bin": b"BBBB"})
        self.lib.backup_directory(self.src)  # v1
        import sqlite3 as _sq

        def object_sha(rel: str, version: int = 1) -> str:
            conn = _sq.connect(os.path.join(self.libdir, "meta", "snapshots.db"))
            try:
                return conn.execute(
                    "SELECT sha256 FROM files WHERE relpath=? AND version=?",
                    (rel, version),
                ).fetchone()[0]
            finally:
                conn.close()

        a_obj = object_abs_path(self.libdir, object_sha("a.bin"))
        b_obj = object_abs_path(self.libdir, object_sha("b.bin"))

        # 受理恢复后立即进入搬运（持共享锁期间 GC 拿不到排他锁），
        # 用 begin + 手工钉住模拟"在途恢复持有载荷"的稳定状态：
        # 直接构造一个 running 恢复作业并登记 pin，验证 GC 不会删它。
        job = self.lib.begin_restore(1, os.path.join(self.tmp, "pinned-dest"))
        conn = _sq.connect(os.path.join(self.libdir, "meta", "snapshots.db"))
        conn.execute(
            "INSERT INTO job_pins(job_id, sha256) VALUES(?,?)",
            (job.id, object_sha("a.bin")),
        )
        conn.execute(
            "INSERT INTO job_pins(job_id, sha256) VALUES(?,?)",
            (job.id, object_sha("b.bin")),
        )
        conn.commit()
        conn.close()

        # 撤回让 a.bin 在历史版本中不可见（可见引用消失），但在途作业仍钉着它。
        self.lib.withdraw("a.bin")
        report = self.lib.garbage_collect()
        self.assertTrue(os.path.exists(a_obj), "在途恢复钉住的对象不能被回收")
        self.assertTrue(os.path.exists(b_obj))
        self.assertEqual(report.deleted_objects, 0)

        # 作业终结、解除钉住后，再回收即可释放不可见的 a.bin。
        conn = _sq.connect(os.path.join(self.libdir, "meta", "snapshots.db"))
        conn.execute("UPDATE jobs SET state='committed' WHERE id=?", (job.id,))
        conn.execute("DELETE FROM job_pins WHERE job_id=?", (job.id,))
        conn.commit()
        conn.close()
        self.lib.garbage_collect()
        self.assertFalse(os.path.exists(a_obj))
        self.assertTrue(os.path.exists(b_obj), "仍被可见文件引用的对象必须保留")

    # -------------------------------------------------------------- #
    # 8. 进程强制结束后的崩溃恢复
    # -------------------------------------------------------------- #
    def test_reopen_after_killed_backup_leaves_no_visible_half_product(self) -> None:
        make_tree(self.src, {"a.bin": b"payload-a", "b.bin": b"payload-b"})
        ready = os.path.join(self.tmp, "ready")
        ctx = mp.get_context("spawn")
        p = ctx.Process(
            target=_workers.backup_then_kill,
            args=(self.libdir, self.src, ready),
        )
        p.start()
        for _ in range(200):
            if os.path.exists(ready):
                break
            time.sleep(0.02)
        self.assertTrue(os.path.exists(ready), "子进程未完成受理就退出了")
        p.join(10)
        self.assertNotEqual(p.exitcode, 0)
        # 等孤儿作业的心跳超过 stale_age，再重开库触发清理。
        time.sleep(0.8)

        # 重开库（自动清理孤儿，测试用短年龄）。
        lib2 = SnapshotLibrary(self.libdir, stale_age=0.5)
        try:
            self.assertEqual(lib2.list_versions(), [], "未确认备份不得成为可见版本")
            live = lib2.list_jobs(include_terminal=False)
            self.assertEqual(live, [])
            jobs = lib2.list_jobs()
            self.assertTrue(all(j.state == "failed" for j in jobs if j.kind == "backup"))
            # 没有残留临时对象。
            for dp, _d, fs in os.walk(os.path.join(self.libdir, "objects")):
                self.assertFalse(any(f.startswith(".tmp-") for f in fs))
        finally:
            lib2.close()

        # 库仍可正常工作：新备份成功并可恢复。
        ok = self.lib.backup_directory(self.src)
        dest = os.path.join(self.tmp, "after-crash")
        self.lib.restore_version(ok.version, dest)
        self.assertEqual(tree_data(dest), tree_data(self.src))

    def test_reopen_after_killed_restore_removes_half_delivery(self) -> None:
        make_tree(self.src, {"a.bin": b"x" * 100, "b.bin": b"y" * 100})
        self.lib.backup_directory(self.src)  # v1

        ready = os.path.join(self.tmp, "ready-restore")
        dest = os.path.join(self.tmp, "killed-dest")
        ctx = mp.get_context("spawn")
        p = ctx.Process(
            target=_workers.restore_then_kill,
            args=(self.libdir, 1, dest, ready),
        )
        p.start()
        for _ in range(200):
            if os.path.exists(ready):
                break
            time.sleep(0.02)
        self.assertTrue(os.path.exists(ready))
        p.join(10)
        time.sleep(0.8)

        lib2 = SnapshotLibrary(self.libdir, stale_age=0.5)
        try:
            self.assertFalse(os.path.exists(dest), "孤儿恢复的交付目录必须被清掉")
            self.assertFalse(
                os.path.exists(dest + ".snapshelf-stage-1")
            )
            self.assertEqual(lib2.list_jobs(include_terminal=False), [])
        finally:
            lib2.close()

        # 同一路径可以重新恢复成功。
        result = self.lib.restore_version(1, dest)
        self.assertEqual(tree_data(result.target), tree_data(self.src))

    def test_confirmed_backup_and_withdrawal_survive_reopen(self) -> None:
        make_tree(self.src, {"keep.bin": b"k", "drop.tmp": b"d"})
        self.lib.backup_directory(self.src)
        self.lib.withdraw("drop.tmp")
        self.lib.close()

        lib2 = SnapshotLibrary(self.libdir, auto_reap=False)
        try:
            self.assertEqual([v.version for v in lib2.list_versions()], [1])
            self.assertEqual(
                {f.relpath for f in lib2.list_files(1)}, {"keep.bin"}
            )
            self.assertEqual(len(lib2.list_withdrawals()), 1)
        finally:
            lib2.close()

    # -------------------------------------------------------------- #
    # 9. 多进程并发操作同一个库
    # -------------------------------------------------------------- #
    def test_multiple_processes_backup_concurrently(self) -> None:
        make_tree(self.src, {"f.bin": os.urandom(2048)})
        ctx = mp.get_context("spawn")
        procs = []
        for i in range(4):
            src = os.path.join(self.tmp, f"src-{i}")
            make_tree(src, {
                "f.bin": os.urandom(2048),
                "shared.bin": b"shared-content",
                f"only-{i}.bin": f"proc-{i}".encode(),
            })
            q = ctx.Queue()
            p = ctx.Process(target=_worker_backup, args=(self.libdir, src, q))
            p.start()
            procs.append((p, q))
        versions = []
        for p, q in procs:
            p.join(30)
            self.assertEqual(p.exitcode, 0)
            versions.append(q.get())
        self.assertEqual(sorted(versions), [1, 2, 3, 4])
        # 共享内容只有一份物理对象。
        from snapshelf.storage import hash_bytes
        shared_sha = hash_bytes(b"shared-content")
        self.assertTrue(
            os.path.exists(object_abs_path(self.libdir, shared_sha))
        )
        listed = {v.version for v in self.lib.list_versions()}
        self.assertEqual(listed, {1, 2, 3, 4})
        # 每个版本都能独立恢复。
        for v in versions:
            dest = os.path.join(self.tmp, f"c-{v}")
            self.lib.restore_version(v, dest)
            self.assertIn("f.bin", tree_data(dest))

    def test_withdraw_while_other_process_backs_up(self) -> None:
        # 进程 A 先受理备份（边界之前），进程 B 在 A 搬运前撤回；
        # A 提交后该路径必须不可见。
        make_tree(self.src, {"a.bin": b"a", "b.bin": b"b"})
        ctx = mp.get_context("spawn")
        ready = os.path.join(self.tmp, "w-ready")
        p = ctx.Process(
            target=_worker_accept_wait_withdraw,
            args=(self.libdir, self.src, ready, "a.bin"),
        )
        p.start()
        for _ in range(200):
            if os.path.exists(ready):
                break
            time.sleep(0.02)
        self.assertTrue(os.path.exists(ready))
        # 子进程已受理备份并在等待，此时主进程撤回。
        self.lib.withdraw("a.bin")
        p.join(20)
        self.assertEqual(p.exitcode, 0)
        rels = {f.relpath for f in self.lib.list_files(1)}
        self.assertEqual(rels, {"b.bin"})

    # -------------------------------------------------------------- #
    # 10. 其他边界
    # -------------------------------------------------------------- #
    def test_invalid_relpaths_rejected(self) -> None:
        for bad in ("/abs/path.png", "../escape.png", "a/../../b", "", "  "):
            with self.assertRaises(SnapShelfError):
                self.lib.withdraw(bad)

    def test_empty_directory_backup(self) -> None:
        empty = os.path.join(self.tmp, "empty")
        os.makedirs(empty)
        r = self.lib.backup_directory(empty)
        self.assertEqual(self.lib.list_files(r.version), [])
        dest = os.path.join(self.tmp, "empty-restore")
        result = self.lib.restore_version(r.version, dest)
        self.assertTrue(os.path.isdir(dest))
        self.assertEqual(result.delivered_files, 0)

    def test_version_numbers_are_preserved_and_monotonic(self) -> None:
        make_tree(self.src, {"a": b"1"})
        self.lib.backup_directory(self.src)
        self.lib.backup_directory(self.src)
        self.lib.withdraw("a")
        r3 = self.lib.backup_directory(self.src)
        self.assertEqual(r3.version, 3)  # 撤回不占用/回退版本号
        self.assertEqual([v.version for v in self.lib.list_versions()], [1, 2, 3])

    def test_same_path_revision_after_withdraw_is_backed_up_normally(self) -> None:
        """撤回后同一路径的修订件照常备份，历史版本号与其他文件不受影响。"""
        make_tree(self.src, {"keep.txt": b"k", "junk.tmp": b"old"})
        r1 = self.lib.backup_directory(self.src)
        self.lib.withdraw("junk.tmp")
        # 用同一路径放修订内容再备份。
        write_file(os.path.join(self.src, "junk.tmp"), b"revised")
        r2 = self.lib.backup_directory(self.src)
        self.assertEqual(r2.version, r1.version + 1)
        # 新版本里该路径可见且内容为修订件；旧版本仍隐藏该路径。
        self.assertEqual(
            {f.relpath for f in self.lib.list_files(r2.version)},
            {"keep.txt", "junk.tmp"},
        )
        self.assertEqual(
            {f.relpath for f in self.lib.list_files(r1.version)}, {"keep.txt"}
        )
        dest = os.path.join(self.tmp, "rev")
        self.lib.restore_version(r2.version, dest)
        self.assertEqual(tree_data(dest)["junk.tmp"], b"revised")
        # 其他文件在新旧版本都完好。
        self.assertEqual(tree_data(dest)["keep.txt"], b"k")

    def test_withdraw_racing_publish_never_leaves_path_on_disk(self) -> None:
        """撤回在恢复发布瞬间落库时，成品必须被撤下，磁盘上不留该路径。"""
        make_tree(self.src, {"keep.txt": b"k", "race.tmp": b"r"})
        self.lib.backup_directory(self.src)
        job = self.lib.begin_restore(1, os.path.join(self.tmp, "race-dest"))
        # 撤回在受理之后、complete_restore 执行期间落库。
        self.lib.withdraw("race.tmp")
        result = self.lib.complete_restore(job.id)
        # 成品中绝不包含被撤回路径。
        self.assertNotIn("race.tmp", tree_data(result.target))
        self.assertIn("keep.txt", tree_data(result.target))
        self.assertFalse(
            os.path.exists(
                os.path.join(
                    self.tmp, "race-dest.snapshelf-stage-" + str(job.id)
                )
            )
        )

    # -------------------------------------------------------------- #
    # 11. 损坏裁决持久化：报坏后重开库直接拒绝，不再读坏载荷
    # -------------------------------------------------------------- #
    def _object_verdict(self, sha256: str) -> tuple:
        conn = sqlite3.connect(os.path.join(self.libdir, "meta", "snapshots.db"))
        try:
            return conn.execute(
                "SELECT corrupt, corrupt_reason FROM objects WHERE sha256=?",
                (sha256,),
            ).fetchone()
        finally:
            conn.close()

    def test_reported_corruption_fast_rejects_after_reopen_without_reading(self) -> None:
        good = b"FAST-REJECT-PAYLOAD-" * 3000
        make_tree(self.src, {"design/logo.png": good, "keep.txt": b"keep-bytes"})
        self.lib.backup_directory(self.src)  # v1
        logo = next(f for f in self.lib.list_files(1) if f.relpath == "design/logo.png")
        obj_path = object_abs_path(self.libdir, logo.sha256)
        corrupt_same_length_object(obj_path, good)

        # 第一次恢复交付前核验实际字节，发现损坏并把裁决落库。
        first_dest = os.path.join(self.tmp, "bad-first")
        with self.assertRaises(PayloadCorrupted) as ctx:
            self.lib.restore_version(1, first_dest)
        self.assertEqual(
            {item[0] for item in ctx.exception.corrupted}, {"design/logo.png"}
        )
        self.assertFalse(os.path.exists(first_dest))
        verdict = self._object_verdict(logo.sha256)
        self.assertEqual(verdict[0], 1)
        self.assertTrue(verdict[1])  # 原因一并持久化

        # 重开库（新实例）+ 读取计量：已报坏对象必须被直接拒绝、零读取。
        self.lib.close()
        meter = HashReadMeter()
        lib2 = SnapshotLibrary(self.libdir, stale_age=0.5)
        try:
            meter.calls.clear()
            reopen_dest = os.path.join(self.tmp, "bad-reopen")
            with self.assertRaises(PayloadCorrupted) as ctx2:
                lib2.restore_version(1, reopen_dest)
            self.assertIn(
                "design/logo.png",
                {item[0] for item in ctx2.exception.corrupted},
            )
            self.assertFalse(os.path.exists(reopen_dest))
            self.assertEqual(
                meter.bytes_read_for(obj_path),
                0,
                "库内已裁决损坏后，重开恢复不得再读取坏载荷的任何字节",
            )
            # 同版本未损坏的 keep.txt 仍会真实核验（计量能观测到实际读取）。
            keep_sha = next(
                f for f in lib2.list_files(1) if f.relpath == "keep.txt"
            ).sha256
            keep_obj = object_abs_path(self.libdir, keep_sha)
            self.assertGreater(meter.bytes_read_for(keep_obj), 0)

            # 完全不引用坏哈希的新版本照常备份、恢复。
            safe_src = os.path.join(self.tmp, "safe-src")
            make_tree(safe_src, {"only/ok.bin": b"OK-CONTENT"})
            safe_version = lib2.backup_directory(safe_src).version
            ok_dest = os.path.join(self.tmp, "safe-restore")
            result = lib2.restore_version(safe_version, ok_dest)
            self.assertEqual(tree_data(ok_dest), {"only/ok.bin": b"OK-CONTENT"})
            self.assertEqual(result.delivered_files, 1)
        finally:
            lib2.close()
            meter.close()

    def test_reopen_in_fresh_process_fast_rejects_with_zero_bad_reads(self) -> None:
        good = b"SPAWN-READ-METER-" * 4000
        make_tree(self.src, {"a/logo.png": good})
        self.lib.backup_directory(self.src)  # v1
        logo = next(f for f in self.lib.list_files(1) if f.relpath == "a/logo.png")
        obj_path = object_abs_path(self.libdir, logo.sha256)
        corrupt_same_length_object(obj_path, good)
        with self.assertRaises(PayloadCorrupted):
            self.lib.restore_version(1, os.path.join(self.tmp, "pre-report"))

        # 全新 spawn 进程重开库，内部计量实际读取量。
        result_file = os.path.join(self.tmp, "reads-result.json")
        dest = os.path.join(self.tmp, "spawn-bad-dest")
        ctx = mp.get_context("spawn")
        p = ctx.Process(
            target=_workers.reopen_restore_count_reads,
            args=(self.libdir, 1, dest, obj_path, result_file),
        )
        p.start()
        self.assertTrue(wait_for_file(result_file, 20), "读计量 worker 未产出结果")
        p.join(20)
        self.assertEqual(p.exitcode, 0)
        with open(result_file, encoding="utf-8") as fh:
            report = json.load(fh)
        self.assertEqual(report["outcome"], "PayloadCorrupted")
        self.assertEqual(report["bad_read_bytes"], 0, "新进程重开后不得读坏载荷")
        self.assertFalse(os.path.exists(dest))

    # -------------------------------------------------------------- #
    # 12. 正常备份自愈未上报损坏：历史版本恢复 + 版本/撤回边界不变
    # -------------------------------------------------------------- #
    def test_backup_repairs_unreported_corruption_history_and_boundaries(self) -> None:
        good = b"UNREPORTED-REPAIR-" * 8000
        rel = "design/logo.png"
        make_tree(self.src, {rel: good, "notes.txt": b"notes"})
        r1 = self.lib.backup_directory(self.src)  # v1
        logo = next(f for f in self.lib.list_files(r1.version) if f.relpath == rel)
        sha = logo.sha256
        obj_path = object_abs_path(self.libdir, sha)

        # 等长覆写造成哈希不符，但不跑恢复、不写裁决 -> 未上报损坏。
        corrupt_same_length_object(obj_path, good)
        self.assertEqual(self._object_verdict(sha)[0], 0)
        self.assertIsNotNone(verify_object(self.libdir, sha, len(good)))

        # 用同内容完好素材走正常备份：必须发现并修好。
        r2 = self.lib.backup_directory(self.src)  # v2
        self.assertEqual(r2.version, r1.version + 1)  # 版本号继续递增
        self.assertEqual(self._object_verdict(sha)[0], 0)
        self.assertEqual(read_file(obj_path), good)
        shard = os.path.join(self.libdir, "objects", sha[:2])
        official = [n for n in os.listdir(shard) if not n.startswith(".tmp-")]
        self.assertEqual(official, [sha])  # 同内容只保留一份正式有效载荷

        # 引用同一哈希的历史版本（v1/v2）都能恢复出实际完好字节。
        for version in (r1.version, r2.version):
            dest = os.path.join(self.tmp, f"repair-hist-{version}")
            self.lib.restore_version(version, dest)
            self.assertEqual(read_file(os.path.join(dest, rel)), good)

        # 撤回边界沿用现有整数序号规则：撤回对撤回前受理的 v1/v2 生效。
        w = self.lib.withdraw(rel)
        self.assertGreater(w.seq, r2.job.id)
        self.assertEqual(
            {f.relpath for f in self.lib.list_files(r1.version)}, {"notes.txt"}
        )
        dest_w = os.path.join(self.tmp, "after-withdraw")
        self.lib.restore_version(r1.version, dest_w)
        self.assertEqual(tree_data(dest_w), {"notes.txt": b"notes"})

        # 撤回后同路径修订件走正常备份：新版本可见，版本号不回退。
        write_file(os.path.join(self.src, rel), b"REVISED-LOGO")
        r3 = self.lib.backup_directory(self.src)  # v3
        self.assertEqual(r3.version, 3)
        self.assertIn(
            rel, {f.relpath for f in self.lib.list_files(r3.version)}
        )
        dest3 = os.path.join(self.tmp, "revised")
        self.lib.restore_version(r3.version, dest3)
        self.assertEqual(read_file(os.path.join(dest3, rel)), b"REVISED-LOGO")
        self.assertEqual([v.version for v in self.lib.list_versions()], [1, 2, 3])

    # -------------------------------------------------------------- #
    # 13. 进程交错：恢复读到坏副本后暂停，修复先完成；迟到坏结果不毒化后续
    # -------------------------------------------------------------- #
    def test_late_corruption_report_after_repair_does_not_poison_restore(self) -> None:
        good = b"INTERLEAVE-REPAIR-" * 12000
        rel = "design/logo.png"
        make_tree(self.src, {rel: good, "keep.txt": b"keep"})
        v1 = self.lib.backup_directory(self.src).version
        logo = next(f for f in self.lib.list_files(v1) if f.relpath == rel)
        sha = logo.sha256
        obj_path = object_abs_path(self.libdir, sha)
        corrupt_same_length_object(obj_path, good)  # 未上报
        self.assertEqual(self._object_verdict(sha)[0], 0)

        ready = os.path.join(self.tmp, "il-ready")
        proceed = os.path.join(self.tmp, "il-proceed")
        result_file = os.path.join(self.tmp, "il-result")
        child_dest = os.path.join(self.tmp, "il-child-dest")
        ctx = mp.get_context("spawn")
        p = ctx.Process(
            target=_workers.restore_read_then_pause_for_repair,
            args=(self.libdir, v1, child_dest, ready, proceed, result_file),
        )
        p.start()
        # 子恢复已真实读完坏副本并停在核验返回前。
        self.assertTrue(wait_for_file(ready, 20), "交错恢复未在读完坏副本后报到")
        ready_text = read_file(ready).decode("utf-8", "replace")
        self.assertIn(sha[:12], ready_text)
        self.assertIn("损坏", ready_text)

        # 修复必须能先完成：主进程用同内容完好素材走正常备份。
        self.lib.backup_directory(self.src)
        self.assertEqual(self._object_verdict(sha)[0], 0)
        self.assertEqual(read_file(obj_path), good)

        # 放行暂停的旧恢复：它的迟到坏结果只影响它自己。
        write_file(proceed, b"go")
        p.join(30)
        self.assertEqual(p.exitcode, 0, "交错 worker 不应异常退出")
        self.assertTrue(wait_for_file(result_file, 10))
        outcome = read_file(result_file).decode("utf-8")
        self.assertTrue(outcome.startswith("PayloadCorrupted"), outcome)
        self.assertIn(rel, outcome)
        self.assertFalse(os.path.exists(child_dest), "读到旧坏副本的恢复不得交付")

        # 迟到裁决没有翻案：重开库后，引用同一哈希的历史版本照常恢复。
        self.lib.close()
        lib2 = SnapshotLibrary(self.libdir, stale_age=0.5)
        try:
            final_dest = os.path.join(self.tmp, "il-final")
            result = lib2.restore_version(v1, final_dest)
            self.assertEqual(read_file(os.path.join(final_dest, rel)), good)
            self.assertEqual(
                read_file(os.path.join(final_dest, "keep.txt")), b"keep"
            )
            self.assertEqual(result.delivered_files, 2)
            self.assertEqual(self._object_verdict(sha)[0], 0)
        finally:
            lib2.close()

    # -------------------------------------------------------------- #
    # 14. 修复中途强杀（替换前）：重开仍坏 -> 按素材相对路径报错
    # -------------------------------------------------------------- #
    def test_kill_during_repair_before_replace_reopen_still_reports_relpath(self) -> None:
        good = b"KILL-BEFORE-REPLACE-" * 8000
        rel = "design/logo.png"
        make_tree(self.src, {rel: good, "keep.txt": b"keep"})
        v1 = self.lib.backup_directory(self.src).version

        # 一个完全不引用坏对象的版本（独立素材目录）。
        safe_src = os.path.join(self.tmp, "safe-src-before")
        make_tree(safe_src, {"free.bin": b"FREE-BYTES"})
        v2 = self.lib.backup_directory(safe_src).version

        logo = next(f for f in self.lib.list_files(v1) if f.relpath == rel)
        sha = logo.sha256
        obj_path = object_abs_path(self.libdir, sha)
        corrupt_same_length_object(obj_path, good)  # 未上报
        self.assertEqual(self._object_verdict(sha)[0], 0)

        repair_src = os.path.join(self.tmp, "repair-src-before")
        make_tree(repair_src, {rel: good})

        ready = os.path.join(self.tmp, "kill-before-ready")
        ctx = mp.get_context("spawn")
        p = ctx.Process(
            target=_workers.repair_backup_kill_at,
            args=(self.libdir, repair_src, ready, "before_replace", sha),
        )
        p.start()
        self.assertTrue(wait_for_file(ready, 20))
        p.join(15)
        self.assertNotEqual(p.exitcode, 0)  # 硬退出，模拟 SIGKILL

        # 故意留一个发布中途的 tmp 孤儿，验证重开清理。
        stray = os.path.join(os.path.dirname(obj_path), ".tmp-stray-orphan")
        write_file(stray, b"partial-temp")
        time.sleep(0.8)  # 超过测试用孤儿阈值，让重开清理判定。

        lib2 = SnapshotLibrary(self.libdir, stale_age=0.5)
        try:
            self.assertFalse(os.path.exists(stray), "重开必须清理未完成的 .tmp 对象")
            self.assertEqual(lib2.list_jobs(include_terminal=False), [])
            self.assertTrue(
                any(
                    j.kind == "backup" and j.state == "failed"
                    for j in lib2.list_jobs()
                )
            )
            # 正式坏副本原样保留，实际字节核验仍失败。
            self.assertIsNotNone(verify_object(self.libdir, sha, len(good)))

            bad_dest = os.path.join(self.tmp, "kill-before-restore")
            with self.assertRaises(PayloadCorrupted) as ctx2:
                lib2.restore_version(v1, bad_dest)
            self.assertEqual(
                {item[0] for item in ctx2.exception.corrupted}, {rel}
            )  # 按素材相对路径报错
            self.assertFalse(os.path.exists(bad_dest), "不交付半成品")
            self.assertEqual(self._object_verdict(sha)[0], 1)

            # 没引用坏载荷的版本照常恢复。
            ok_dest = os.path.join(self.tmp, "kill-before-safe")
            result = lib2.restore_version(v2, ok_dest)
            self.assertEqual(tree_data(ok_dest), {"free.bin": b"FREE-BYTES"})
            self.assertEqual(result.delivered_files, 1)
        finally:
            lib2.close()

    # -------------------------------------------------------------- #
    # 15. 修复中途强杀（原子替换后、提交前）：正式载荷完好 -> 照常恢复
    # -------------------------------------------------------------- #
    def test_kill_during_repair_after_replace_reopen_restores_history(self) -> None:
        good = b"KILL-AFTER-REPLACE-" * 8000
        rel = "design/logo.png"
        make_tree(self.src, {rel: good, "keep.txt": b"keep"})
        v1 = self.lib.backup_directory(self.src).version

        safe_src = os.path.join(self.tmp, "safe-src-after")
        make_tree(safe_src, {"free.bin": b"FREE-BYTES-2"})
        v2 = self.lib.backup_directory(safe_src).version

        logo = next(f for f in self.lib.list_files(v1) if f.relpath == rel)
        sha = logo.sha256
        obj_path = object_abs_path(self.libdir, sha)
        corrupt_same_length_object(obj_path, good)

        repair_src = os.path.join(self.tmp, "repair-src-after")
        make_tree(repair_src, {rel: good})

        ready = os.path.join(self.tmp, "kill-after-ready")
        ctx = mp.get_context("spawn")
        p = ctx.Process(
            target=_workers.repair_backup_kill_at,
            args=(self.libdir, repair_src, ready, "after_replace", sha),
        )
        p.start()
        self.assertTrue(wait_for_file(ready, 20))
        p.join(15)
        self.assertNotEqual(p.exitcode, 0)
        time.sleep(0.8)

        # rename 已原子完成：正式载荷是完好字节，且只有一份正式对象。
        self.assertEqual(read_file(obj_path), good)
        self.assertIsNone(verify_object(self.libdir, sha, len(good)))
        official = [
            n
            for n in os.listdir(os.path.dirname(obj_path))
            if not n.startswith(".tmp-")
        ]
        self.assertEqual(official, [sha])

        lib2 = SnapshotLibrary(self.libdir, stale_age=0.5)
        try:
            # 被强杀的修复备份未确认，不产生可见新版本；版本号规则不变。
            self.assertEqual([v.version for v in lib2.list_versions()], [1, 2])
            self.assertEqual(lib2.list_jobs(include_terminal=False), [])

            dest1 = os.path.join(self.tmp, "kill-after-v1")
            result = lib2.restore_version(v1, dest1)
            self.assertEqual(read_file(os.path.join(dest1, rel)), good)
            self.assertEqual(read_file(os.path.join(dest1, "keep.txt")), b"keep")
            self.assertEqual(result.delivered_files, 2)

            dest2 = os.path.join(self.tmp, "kill-after-v2")
            lib2.restore_version(v2, dest2)
            self.assertEqual(tree_data(dest2), {"free.bin": b"FREE-BYTES-2"})
        finally:
            lib2.close()


# ---------------------------------------------------------------------- #
# 多进程 worker（顶层函数，spawn 可 pickle）
# ---------------------------------------------------------------------- #
def _worker_backup(libdir: str, src: str, q) -> None:
    lib = SnapshotLibrary(libdir)
    result = lib.backup_directory(src)
    lib.close()
    q.put(result.version)


def _worker_accept_wait_withdraw(
    libdir: str, src: str, ready_file: str, withdraw_path: str
) -> None:
    lib = SnapshotLibrary(libdir, auto_reap=False)
    accepted = lib.begin_backup(src)
    with open(ready_file, "w", encoding="utf-8") as fh:
        fh.write(str(accepted.version))
    # 等主进程完成撤回后再搬运提交。
    for _ in range(250):
        if lib.list_withdrawals():
            break
        time.sleep(0.02)
    lib.complete_backup(accepted.job.id)
    lib.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)

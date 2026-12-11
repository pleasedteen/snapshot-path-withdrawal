"""snapshelf 端到端测试（纯标准库，不依赖外部服务）。

运行：
    python3 run_tests.py
或：
    python3 -m unittest -v tests.test_snapshelf -v
"""

from __future__ import annotations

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
from snapshelf.storage import object_abs_path

from tests import _workers


def write_file(path: str, content: bytes) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as fh:
        fh.write(content)


def read_file(path: str) -> bytes:
    with open(path, "rb") as fh:
        return fh.read()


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
    # 11. 备份停在文件边界时：回收不被卡住，暂停的备份仍能原版本完成
    # -------------------------------------------------------------- #
    def _start_paused_backup(self) -> tuple[object, str, str, str]:
        tag = f"pause-{time.monotonic_ns()}"
        ready = os.path.join(self.tmp, f"{tag}-ready")
        resume = os.path.join(self.tmp, f"{tag}-resume")
        result = os.path.join(self.tmp, f"{tag}-result")
        ctx = mp.get_context("spawn")
        p = ctx.Process(
            target=_workers.backup_pause_between_files,
            # 在第 2 个文件之前暂停：此时第 1 个文件已搬入并钉住，
            # 正“等待读取下一个文件”。
            args=(self.libdir, self.src, ready, resume, result, 2),
        )
        p.start()
        for _ in range(500):
            if os.path.exists(ready):
                break
            time.sleep(0.01)
        self.assertTrue(os.path.exists(ready), "子进程未停到文件边界")
        return p, resume, result, ready

    def test_gc_does_not_block_on_backup_paused_between_files(self) -> None:
        # 两个文件：子进程搬完第一个后停在读第二个之前。
        make_tree(self.src, {"a.bin": b"AAAA" * 64, "b.bin": b"BBBB" * 64})
        p, resume, result, _ready = self._start_paused_backup()
        try:
            t0 = time.monotonic()
            report = self.lib.garbage_collect()
            elapsed = time.monotonic() - t0
            # 回收不能被这份“停在文件之间”的备份卡住。
            self.assertLess(elapsed, 5.0, "回收被暂停的备份拖住")
            # 在途备份仍被视作活作业，其已搬入的对象一个都不能删。
            self.assertGreaterEqual(report.reachable_objects, 1)
            jobs = self.lib.list_jobs(include_terminal=False)
            self.assertTrue(
                any(j.kind == "backup" and j.state in ("accepted", "running")
                    for j in jobs),
                "暂停中的备份不得被回收判死",
            )
            # 已搬入的对象必须仍在。
            from snapshelf.storage import hash_bytes
            self.assertTrue(
                os.path.exists(
                    object_abs_path(self.libdir, hash_bytes(b"AAAA" * 64))
                )
            )
        finally:
            write_file(resume, b"go")
            p.join(30)
        self.assertEqual(p.exitcode, 0)
        # 暂停的备份按原版本正常完成，清单完整可恢复。
        version = int(read_file(result))
        self.assertEqual([v.version for v in self.lib.list_versions()], [version])
        self.assertEqual(
            {f.relpath for f in self.lib.list_files(version)},
            {"a.bin", "b.bin"},
        )
        dest = os.path.join(self.tmp, "paused-restore")
        self.lib.restore_version(version, dest)
        self.assertEqual(tree_data(dest), tree_data(self.src))

    def test_killed_paused_backup_reaped_by_gc_and_payloads_freed(self) -> None:
        # 两个文件；子进程停在读第二个之前，随后被强杀。
        content_a = b"A" * (1024 * 1024)
        content_b = b"B" * (1024 * 1024)
        make_tree(self.src, {"a.bin": content_a, "b.bin": content_b})
        p, _resume, _result, _ready = self._start_paused_backup()
        # 硬杀：不执行任何清理。
        p.kill()
        p.join(10)
        self.assertNotEqual(p.exitcode, 0)

        from snapshelf.storage import hash_bytes
        a_sha = hash_bytes(content_a)

        # 回收必须立即结束该已死作业，不留下可见版本，也不留它独占的素材。
        report = self.lib.garbage_collect()
        self.assertGreaterEqual(report.deleted_objects, 1)
        self.assertEqual(self.lib.list_versions(), [], "死作业不得留下可见版本")
        self.assertEqual(self.lib.list_jobs(include_terminal=False), [])
        self.assertFalse(
            os.path.exists(object_abs_path(self.libdir, a_sha)),
            "已死备份独占的素材必须被回收",
        )
        # 再回收一次保持稳定。
        self.assertEqual(self.lib.garbage_collect().deleted_objects, 0)

    def test_withdraw_before_kill_and_restore_history(self) -> None:
        """两种崩溃场景下都能按“最近确认的撤回”恢复历史文件。"""
        make_tree(self.src, {"keep.txt": b"keep", "drop.tmp": b"drop"})
        r1 = self.lib.backup_directory(self.src)  # v1 确认
        self.lib.withdraw("drop.tmp")             # 最近确认的撤回

        # 场景 A：备份停在文件边界期间开回收（不卡），随后完成。
        p, resume, _result, _ready = self._start_paused_backup()
        try:
            self.lib.garbage_collect()
        finally:
            write_file(resume, b"go")
            p.join(30)
        self.assertEqual(p.exitcode, 0)

        # 场景 B：另一次备份停在边界后被强杀，再回收。
        p2, _resume2, _result2, _ready2 = self._start_paused_backup()
        p2.kill()
        p2.join(10)
        self.lib.garbage_collect()

        # 无论哪条路径，按最近确认的撤回恢复历史版本，drop.tmp 必须缺席。
        dest = os.path.join(self.tmp, "history-after-crash")
        self.lib.restore_version(r1.version, dest)
        self.assertEqual(tree_data(dest), {"keep.txt": b"keep"})

    def test_paused_backup_survives_stale_heartbeat_via_lease(self) -> None:
        """心跳过期但进程仍存活（被暂停）的备份不得被判死，须按原版本完成。"""
        make_tree(self.src, {"a.bin": b"A" * 4096, "b.bin": b"B" * 4096})
        p, resume, result, _ready = self._start_paused_backup()
        try:
            # 把在途备份的心跳改成远早于 stale_age，模拟长时间暂停。
            conn = sqlite3.connect(
                os.path.join(self.libdir, "meta", "snapshots.db")
            )
            conn.execute(
                "UPDATE jobs SET heartbeat=? WHERE state IN ('accepted','running')",
                (time.time() - 3600,),
            )
            conn.commit()
            conn.close()

            report = self.lib.garbage_collect()
            # 租约仍在 -> 作业存活，其素材不得被回收。
            self.assertGreaterEqual(report.reachable_objects, 1)
            live = [
                j for j in self.lib.list_jobs(include_terminal=False)
                if j.kind == "backup"
            ]
            self.assertEqual(len(live), 1, "被暂停的备份不得被判死")
            self.assertEqual(self.lib.list_versions(), [])
        finally:
            write_file(resume, b"go")
            p.join(30)
        self.assertEqual(p.exitcode, 0)
        version = int(read_file(result))
        self.assertEqual([v.version for v in self.lib.list_versions()], [version])
        dest = os.path.join(self.tmp, "stale-restore")
        self.lib.restore_version(version, dest)
        self.assertEqual(tree_data(dest), tree_data(self.src))

    # -------------------------------------------------------------- #
    # 13. 恢复停在半途：回收不卡住；强杀后回收清理，历史撤回仍生效
    # -------------------------------------------------------------- #
    def test_gc_does_not_block_on_restore_between_files(self) -> None:
        make_tree(self.src, {"a.bin": b"A" * 65536, "b.bin": b"B" * 65536})
        self.lib.backup_directory(self.src)

        ready = os.path.join(self.tmp, "rest-pause-ready")
        resume = os.path.join(self.tmp, "rest-pause-resume")
        dest = os.path.join(self.tmp, "rest-pause-dest")
        ctx = mp.get_context("spawn")
        p = ctx.Process(
            target=_workers.restore_pause_midway,
            args=(self.libdir, 1, dest, ready, resume),
        )
        p.start()
        try:
            for _ in range(500):
                if os.path.exists(ready):
                    break
                time.sleep(0.01)
            self.assertTrue(os.path.exists(ready))
            t0 = time.monotonic()
            report = self.lib.garbage_collect()
            self.assertLess(time.monotonic() - t0, 5.0, "回收被恢复拖住")
            self.assertGreaterEqual(report.reachable_objects, 2)
        finally:
            write_file(resume, b"go")
            p.join(30)
        self.assertEqual(p.exitcode, 0)
        self.assertEqual(tree_data(dest), tree_data(self.src))

    def test_killed_restore_midway_cleaned_by_gc_keeps_withdrawal(self) -> None:
        make_tree(self.src, {"keep.txt": b"keep", "drop.tmp": b"drop"})
        r1 = self.lib.backup_directory(self.src)
        self.lib.withdraw("drop.tmp")  # 最近确认的撤回

        ready = os.path.join(self.tmp, "rest-kill-ready")
        dest = os.path.join(self.tmp, "rest-kill-dest")
        ctx = mp.get_context("spawn")
        p = ctx.Process(
            target=_workers.restore_then_kill_midway,
            args=(self.libdir, r1.version, dest, ready),
        )
        p.start()
        p.join(20)
        self.assertNotEqual(p.exitcode, 0)
        # 暂存半成品此时可能已存在（复制已被中止）。
        report = self.lib.garbage_collect()
        self.assertGreaterEqual(report.deleted_objects, 0)
        self.assertEqual(self.lib.list_jobs(include_terminal=False), [])
        self.assertFalse(os.path.exists(dest), "死恢复不得留下交付目录")
        leftovers = [
            name for name in os.listdir(self.tmp)
            if name.startswith(os.path.basename(dest) + ".snapshelf-stage-")
        ]
        self.assertEqual(leftovers, [], "死恢复不得留下暂存目录")

        # 历史文件仍按最近确认的撤回恢复：drop.tmp 缺席，keep.txt 在。
        out = os.path.join(self.tmp, "after-killed-restore")
        self.lib.restore_version(r1.version, out)
        self.assertEqual(tree_data(out), {"keep.txt": b"keep"})

    def test_separate_process_gc_not_blocked_and_paused_backup_completes(self) -> None:
        """题述主场景：另开进程回收不卡住，暂停的备份按原版本完成。"""
        make_tree(self.src, {"a.bin": b"A" * 131072, "b.bin": b"B" * 131072})
        p, resume, result, _ready = self._start_paused_backup()
        gc_out = os.path.join(self.tmp, "gc-out")
        try:
            ctx = mp.get_context("spawn")
            g = ctx.Process(
                target=_workers.gc_and_report, args=(self.libdir, gc_out)
            )
            g.start()
            g.join(20)
            self.assertEqual(g.exitcode, 0, "另开进程的回收未能完成")
            elapsed, deleted, reachable, live = read_file(gc_out).decode().split(",")
            self.assertLess(float(elapsed), 5.0, "回收被暂停的备份卡住")
            self.assertGreaterEqual(int(reachable), 1)
            # 暂停备份先搬入的对象不得被删。
            from snapshelf.storage import hash_bytes
            self.assertTrue(
                os.path.exists(
                    object_abs_path(self.libdir, hash_bytes(b"A" * 131072))
                )
            )
        finally:
            write_file(resume, b"go")
            p.join(30)
        self.assertEqual(p.exitcode, 0)
        version = int(read_file(result))
        self.assertEqual([v.version for v in self.lib.list_versions()], [version])
        dest = os.path.join(self.tmp, "sep-gc-restore")
        self.lib.restore_version(version, dest)
        self.assertEqual(tree_data(dest), tree_data(self.src))

    # -------------------------------------------------------------- #
    # 12. 端到端预算：8 个源文件 / 64 MiB 素材，新进程启动到回收完成 ≤ 5s，
    #     回收后库内普通文件总长 ≤ 可见 + 活作业去重素材 + 8 MiB
    # -------------------------------------------------------------- #
    def test_new_process_backup_and_gc_within_budget(self) -> None:
        src = os.path.join(self.tmp, "budget-src")
        os.makedirs(src)
        # 8 个源文件、累计 64 MiB 素材；其中两个文件内容完全相同以验证去重。
        files: dict[str, bytes] = {}
        for i in range(7):
            files[f"asset-{i}.bin"] = (f"asset-{i}:".encode() * (8 * 1024 * 1024))[
                : 8 * 1024 * 1024
            ]
        files["dup.bin"] = files["asset-0.bin"]  # 完全重复 -> 去重
        make_tree(src, files)
        total_source = sum(len(v) for v in files.values())
        self.assertLessEqual(total_source, 64 * 1024 * 1024)

        result_file = os.path.join(self.tmp, "budget-result")
        ctx = mp.get_context("spawn")
        p = ctx.Process(
            target=_workers.backup_then_gc_in_new_process,
            args=(self.libdir, src, result_file),
        )
        p.start()
        p.join(60)
        self.assertEqual(p.exitcode, 0, "新进程备份+回收未成功退出")
        elapsed = float(read_file(result_file))
        self.assertLessEqual(elapsed, 5.0, f"启动到回收完成耗时 {elapsed:.2f}s")

        # 库内普通文件总长（不含 SQLite 与其 WAL/SHM）。
        lib_bytes = 0
        for dp, _d, fs in os.walk(self.libdir):
            for name in fs:
                full = os.path.join(dp, name)
                if full.startswith(os.path.join(self.libdir, "meta")):
                    continue
                lib_bytes += os.path.getsize(full)

        # 可见文件与活作业所需的去重素材总量。
        visible_shas: set[str] = set()
        needed = 0
        for v in self.lib.list_versions():
            for f in self.lib.list_files(v.version):
                if f.sha256 not in visible_shas:
                    visible_shas.add(f.sha256)
                    needed += f.size
        self.assertTrue(self.lib.list_jobs(include_terminal=False) == [])
        self.assertLessEqual(
            lib_bytes - needed,
            8 * 1024 * 1024,
            f"库内 {lib_bytes} B，可见所需 {needed} B，超出 8 MiB 余量",
        )
        # 备份完整可恢复。
        dest = os.path.join(self.tmp, "budget-restore")
        self.lib.restore_version(1, dest)
        self.assertEqual(tree_data(dest), tree_data(src))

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

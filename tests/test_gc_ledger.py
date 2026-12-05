"""回收台账（gc_deletions）与强杀恢复的端到端测试。

覆盖任务要求：

* 正常完成的回收也能用作业号查询，区分"实际删除"与"处理前就缺失"；
* 释放字节只按实际删掉的载荷文件当时的长度计算；
* 回收进程被真实 SIGKILL 后，重开库补记中断前已发生的删除；
* 反复重开 / 反复查询结果稳定、绝不重复计数；
* 另一个已开库进程先把相同内容重新备份后，旧账仍准确、新备份可恢复，
  有可见引用的对象不会被对账误删或计入释放；
* 查询只走 SQLite 台账，不扫描对象目录。

运行：
    python3 -I -m unittest tests.test_gc_ledger -v
或随全套：
    python3 -I run_tests.py
"""

from __future__ import annotations

import contextlib
import io
import multiprocessing as mp
import os
import shutil
import sqlite3
import tempfile
import time
import unittest
from unittest import mock

from snapshelf import SnapshotLibrary, SnapShelfError
from snapshelf.cli import main as cli_main
from snapshelf.storage import hash_file, object_abs_path, publish_object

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


def wait_for_file(path: str, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if os.path.exists(path):
            return
        time.sleep(0.02)
    raise AssertionError(f"等待文件超时: {path}")


def read_text_file(path: str, timeout: float = 20.0) -> str:
    wait_for_file(path, timeout)
    with open(path, "r", encoding="utf-8") as fh:
        return fh.read().strip()


class GcLedgerTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="snapshelf-gc-ledger-")
        self.libdir = os.path.join(self.tmp, "library")
        self.src = os.path.join(self.tmp, "source")
        os.makedirs(self.src)
        self.db = os.path.join(self.libdir, "meta", "snapshots.db")
        # 短孤儿年龄：强杀夹具后 sleep 即可触发重开对账。
        self.lib = SnapshotLibrary(self.libdir, stale_age=0.5)

    def tearDown(self) -> None:
        self.lib.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _raw_conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db, timeout=30.0)
        conn.row_factory = sqlite3.Row
        return conn

    # -------------------------------------------------------------- #
    # 1. 正常完成的回收：作业号查询 + 两类对象区分 + 按当时长度计费
    # -------------------------------------------------------------- #
    def test_completed_gc_report_distinguishes_deleted_and_missing(self) -> None:
        make_tree(self.src, {
            "keep.bin": b"KEEP-" * 200,
            "dead1.bin": b"D" * 5000,
            "dead2.bin": b"E" * 1234,
        })
        self.lib.backup_directory(self.src)  # v1

        sha1 = self._raw_conn().execute(
            "SELECT sha256 FROM files WHERE relpath='dead1.bin'"
        ).fetchone()[0]
        sha2 = self._raw_conn().execute(
            "SELECT sha256 FROM files WHERE relpath='dead2.bin'"
        ).fetchone()[0]
        p1 = object_abs_path(self.libdir, sha1)
        p2 = object_abs_path(self.libdir, sha2)

        self.lib.withdraw("dead1.bin")
        self.lib.withdraw("dead2.bin")

        # dead1 的载荷文件在回收前被追加篡改：计费必须用删除当时的实际长度，
        # 而不是 objects.size 登记的 5000。
        with open(p1, "ab") as fh:
            fh.write(b"TAMPERED-EXTRA")
        actual_len_at_delete = os.path.getsize(p1)
        self.assertEqual(actual_len_at_delete, 5000 + len(b"TAMPERED-EXTRA"))

        # dead2 的载荷在回收处理前就已缺失（但 objects 登记行还在）。
        os.unlink(p2)

        report = self.lib.garbage_collect()
        self.assertGreater(report.job_id, 0)
        self.assertEqual(report.deleted_objects, 1)
        self.assertEqual(report.missing_objects, 1)
        self.assertEqual(report.freed_bytes, actual_len_at_delete)

        detail = self.lib.get_gc_report(report.job_id)
        self.assertEqual(detail.state, "committed")
        self.assertEqual(detail.deleted_objects, 1)
        self.assertEqual(detail.missing_objects, 1)
        self.assertEqual(detail.freed_bytes, actual_len_at_delete)

        deleted = {r.sha256: r for r in detail.deleted}
        missing = {r.sha256: r for r in detail.missing}
        self.assertEqual(set(deleted), {sha1})
        self.assertEqual(set(missing), {sha2})
        self.assertEqual(deleted[sha1].size, actual_len_at_delete)
        self.assertIn("dead1.bin", deleted[sha1].relpaths)
        self.assertIn("dead2.bin", missing[sha2].relpaths)
        # 缺失对象的登记长度不得进入释放字节。
        self.assertNotEqual(missing[sha2].size, 0)

        # 文件系统事实与账目一致。
        self.assertFalse(os.path.exists(p1))
        self.assertFalse(os.path.exists(p2))
        keep_sha = self._raw_conn().execute(
            "SELECT sha256 FROM files WHERE relpath='keep.bin'"
        ).fetchone()[0]
        self.assertTrue(os.path.exists(object_abs_path(self.libdir, keep_sha)))

        # 历史结果稳定：同实例重复查询相等；新实例（模拟值班重开）查询相等。
        self.assertEqual(self.lib.get_gc_report(report.job_id), detail)
        reopened = SnapshotLibrary(self.libdir, auto_reap=False)
        try:
            self.assertEqual(reopened.get_gc_report(report.job_id), detail)
            self.assertEqual(
                [r.job_id for r in reopened.list_gc_reports()], [report.job_id]
            )
        finally:
            reopened.close()

        # 再回收一次：没有新的删除，旧账原封不动。
        again = self.lib.garbage_collect()
        self.assertEqual(again.deleted_objects, 0)
        self.assertEqual(again.freed_bytes, 0)
        self.assertEqual(self.lib.get_gc_report(report.job_id), detail)

    # -------------------------------------------------------------- #
    # 2. 两阶段回收：已有作业号可查；终态作业不可重复执行
    # -------------------------------------------------------------- #
    def test_begin_complete_gc_two_phase_and_terminal_guard(self) -> None:
        job = self.lib.begin_gc()
        self.assertEqual(job.kind, "gc")
        self.assertEqual(job.state, "accepted")
        # 受理后立即可通过作业号查到（此时台账为空、状态 accepted）。
        early = self.lib.get_gc_report(job.id)
        self.assertEqual(early.job_id, job.id)
        self.assertEqual(early.state, "accepted")
        self.assertEqual(early.deleted_objects, 0)

        report = self.lib.complete_gc(job.id)
        self.assertEqual(report.job_id, job.id)
        self.assertEqual(self.lib.get_gc_report(job.id).state, "committed")

        with self.assertRaises(SnapShelfError):
            self.lib.complete_gc(job.id)

    # -------------------------------------------------------------- #
    # 3. 对账闭合 pending 意图的三个分支，且幂等、能识别同内容重发布
    # -------------------------------------------------------------- #
    def test_reconcile_pending_intents_repub_identity_idempotent(self) -> None:
        files = {
            "h1.bin": b"H1-CONTENT-" * 100,
            "h2.bin": b"H2-CONTENT-" * 100,
            "h3.bin": b"H3-CONTENT-" * 100,
        }
        make_tree(self.src, files)
        self.lib.backup_directory(self.src)  # v1，三个对象都已登记

        def sha_of(rel: str) -> str:
            conn = self._raw_conn()
            try:
                return conn.execute(
                    "SELECT sha256 FROM files WHERE relpath=?", (rel,)
                ).fetchone()[0]
            finally:
                conn.close()

        sha1, sha2, sha3 = sha_of("h1.bin"), sha_of("h2.bin"), sha_of("h3.bin")
        p1 = object_abs_path(self.libdir, sha1)
        p2 = object_abs_path(self.libdir, sha2)
        p3 = object_abs_path(self.libdir, sha3)

        # 一个在"写了 pending 意图后被强杀"的回收作业 J。
        job = self.lib.begin_gc()
        jid = job.id
        conn = self._raw_conn()
        now = time.time()
        try:
            conn.execute(
                "UPDATE jobs SET state='running', heartbeat=0 WHERE id=?", (jid,)
            )
            for sha, path in ((sha1, p1), (sha2, p2), (sha3, p3)):
                st = os.stat(path)
                conn.execute(
                    "INSERT INTO gc_deletions(gc_job_id, sha256, outcome, size,"
                    " inode, mtime_ns, created_at, updated_at)"
                    " VALUES(?,?, 'pending', ?, ?, ?, ?, ?)",
                    (jid, sha, st.st_size, st.st_ino, st.st_mtime_ns, now, now),
                )
            conn.commit()
        finally:
            conn.close()

        # 分支 A（h1）：J 的 unlink 已发生，随后另一个进程用相同内容重新
        # 发布了同哈希对象（路径复活，但文件身份不同）。
        os.unlink(p1)
        publish_object(self.libdir, os.path.join(self.src, "h1.bin"), sha1)
        self.assertNotEqual(os.stat(p1).st_mtime_ns,
                            os.stat(p2).st_mtime_ns)  # 身份确实不同源

        # 分支 B（h2）：意图已写但 unlink 尚未执行，原文件身份不变。
        # 分支 C（h3）：unlink 已发生且没有重新发布。
        os.unlink(p3)

        # 重开清理（max_age=0 让心跳为 0 的孤儿立即满足过期条件）。
        reaped = self.lib.reap_stale_jobs(max_age=0.0)
        self.assertEqual(reaped, [jid])

        report = self.lib.get_gc_report(jid)
        self.assertEqual(report.state, "failed")
        self.assertEqual(report.pending_objects, 0)
        self.assertEqual(report.deleted_objects, 2)
        self.assertEqual(report.not_deleted_objects, 1)
        self.assertEqual(report.missing_objects, 0)

        final = {r.sha256: r for r in report.deleted + report.not_deleted}
        self.assertEqual(final[sha1].outcome, "deleted")
        self.assertEqual(final[sha1].size, len(files["h1.bin"]))
        self.assertEqual(final[sha3].outcome, "deleted")
        self.assertEqual(final[sha3].size, len(files["h3.bin"]))
        self.assertEqual(final[sha2].outcome, "not_deleted")
        self.assertEqual(final[sha2].size, len(files["h2.bin"]))
        # 释放只含真正删掉的 h1/h3（h1 的旧副本），不含未删的 h2。
        self.assertEqual(
            report.freed_bytes, len(files["h1.bin"]) + len(files["h3.bin"])
        )

        # 新发布的 h1 与从未被删的 h2 都必须完好保留；h3 路径保持删除。
        self.assertEqual(read_file(p1), files["h1.bin"])
        self.assertEqual(read_file(p2), files["h2.bin"])
        self.assertFalse(os.path.exists(p3))
        conn = self._raw_conn()
        try:
            self.assertIsNone(
                conn.execute("SELECT 1 FROM objects WHERE sha256=?", (sha3,))
                .fetchone()
            )
            # h1 被重新发布后 objects 登记行仍在（对账不得误删）。
            self.assertIsNotNone(
                conn.execute("SELECT 1 FROM objects WHERE sha256=?", (sha1,))
                .fetchone()
            )
        finally:
            conn.close()

        # 幂等：再次清理没有新动作，查询结果逐字段稳定。
        self.assertEqual(self.lib.reap_stale_jobs(max_age=0.0), [])
        self.assertEqual(self.lib.get_gc_report(jid), report)
        reopened = SnapshotLibrary(self.libdir, stale_age=0.5)
        try:
            self.assertEqual(reopened.get_gc_report(jid), report)
            self.assertEqual(reopened.reap_stale_jobs(), [])
            self.assertEqual(reopened.get_gc_report(jid), report)
        finally:
            reopened.close()

    # -------------------------------------------------------------- #
    # 3b. 强杀后立刻以默认（长）孤儿阈值重开：pending 仍须当场补账，
    #     不依赖 sleep 超过 stale_age
    # -------------------------------------------------------------- #
    def test_immediate_reopen_reconciles_pending_without_stale_wait(self) -> None:
        data = b"IMMEDIATE-REOPEN-" * 100
        make_tree(self.src, {"x.bin": data})
        self.lib.backup_directory(self.src)
        conn = self._raw_conn()
        sha = conn.execute(
            "SELECT sha256 FROM files WHERE relpath='x.bin'"
        ).fetchone()[0]
        conn.close()
        path = object_abs_path(self.libdir, sha)
        st = os.stat(path)

        job = self.lib.begin_gc()
        jid = job.id  # 心跳新鲜（未超过任何孤儿阈值）
        conn = self._raw_conn()
        now = time.time()
        try:
            # 模拟"pending 意图已落库、unlink 已执行、deleted 终态未及写入"
            # 时被 SIGKILL：直接删掉文件并留下 pending 行，心跳保持受理时间。
            conn.execute(
                "INSERT INTO gc_deletions(gc_job_id, sha256, outcome, size,"
                " inode, mtime_ns, created_at, updated_at)"
                " VALUES(?,?, 'pending', ?, ?, ?, ?, ?)",
                (jid, sha, st.st_size, st.st_ino, st.st_mtime_ns, now, now),
            )
            conn.commit()
        finally:
            conn.close()
        os.unlink(path)

        # 用 30s 孤儿阈值立即重开：过期扫描不会选中 J，但 pending 兜底
        # 对账必须补记删除并把作业终结为 failed。
        lib2 = SnapshotLibrary(self.libdir, stale_age=30.0)
        try:
            report = lib2.get_gc_report(jid)
            self.assertEqual(report.state, "failed")
            self.assertEqual(report.deleted_objects, 1)
            self.assertEqual(report.pending_objects, 0)
            self.assertEqual(report.freed_bytes, len(data))
            self.assertEqual(report.deleted[0].size, st.st_size)
            self.assertFalse(os.path.exists(path))
            # 再次重开/清理：幂等，账目不变。
            lib3 = SnapshotLibrary(self.libdir, stale_age=30.0)
            try:
                self.assertEqual(lib3.reap_stale_jobs(), [])
                self.assertEqual(lib3.get_gc_report(jid), report)
            finally:
                lib3.close()
        finally:
            lib2.close()

    # -------------------------------------------------------------- #
    # 3d. 边界强杀（台账全终态、作业仍 running、心跳新鲜）后立即以长阈值
    #     重开：running 回收孤儿也要被当场终结，不依赖 stale_age 等待
    # -------------------------------------------------------------- #
    def test_running_gc_boundary_kill_finalized_on_immediate_reopen(self) -> None:
        g1 = b"G1-PAYLOAD-" * 500
        g2 = b"G2-PAYLOAD-" * 600
        make_tree(self.src, {"g1.bin": g1, "g2.bin": g2, "keep.bin": b"K"})
        self.lib.backup_directory(self.src)
        self.lib.withdraw("g1.bin")
        self.lib.withdraw("g2.bin")

        conn = self._raw_conn()
        try:
            shas = [
                r[0]
                for r in conn.execute(
                    "SELECT DISTINCT sha256 FROM files"
                    " WHERE relpath IN ('g1.bin','g2.bin') ORDER BY sha256"
                ).fetchall()
            ]
        finally:
            conn.close()
        self.assertEqual(len(shas), 2)

        job = self.lib.begin_gc()
        jid = job.id
        # 模拟 SIGKILL 落在第 2 个对象完整记账后的迭代边界：
        # 作业已置 running 且心跳新鲜，两个对象经真实处理函数删除、
        # 台账落 deleted，但最后的 committed 事务永远没有执行。
        conn = self.lib._new_conn()
        try:
            self.lib._mark(conn, jid, "running")
            for sha in shas:
                row = conn.execute(
                    "SELECT size FROM objects WHERE sha256=?", (sha,)
                ).fetchone()
                record = self.lib._gc_process_object(
                    conn, jid, sha, int(row["size"])
                )
                self.assertEqual(record.outcome, "deleted")
            self.lib._heartbeat(conn, jid)
        finally:
            conn.close()
        for sha in shas:
            self.assertFalse(os.path.exists(object_abs_path(self.libdir, sha)))

        # 不 sleep、用 30s 孤儿阈值立即重开：running 孤儿当场终结为 failed。
        lib2 = SnapshotLibrary(self.libdir, stale_age=30.0)
        try:
            report = lib2.get_gc_report(jid)
            self.assertEqual(report.state, "failed")
            self.assertEqual(report.deleted_objects, 2)
            self.assertEqual(report.pending_objects, 0)
            self.assertEqual(report.freed_bytes, len(g1) + len(g2))
            # 幂等：再次清理无动作，查询结果稳定。
            self.assertEqual(lib2.reap_stale_jobs(), [])
            self.assertEqual(lib2.get_gc_report(jid), report)
        finally:
            lib2.close()

    # -------------------------------------------------------------- #
    # 3c. 查询只读 SQLite 台账：不得扫描对象目录或 stat 载荷
    # -------------------------------------------------------------- #
    def test_gc_query_does_not_scan_object_directory(self) -> None:
        make_tree(self.src, {"a.bin": b"AAAA", "b.bin": b"BBBB"})
        self.lib.backup_directory(self.src)
        self.lib.withdraw("a.bin")
        gc = self.lib.garbage_collect()

        def _forbidden(*_args, **_kwargs):
            raise AssertionError("回收查询触发了对象目录/文件系统扫描")

        with mock.patch("snapshelf.library.os.walk", side_effect=_forbidden), \
             mock.patch("snapshelf.library.os.stat", side_effect=_forbidden), \
             mock.patch("snapshelf.library.os.path.exists", side_effect=_forbidden):
            report = self.lib.get_gc_report(gc.job_id)
            listed = self.lib.list_gc_objects(gc.job_id)
            reports = self.lib.list_gc_reports()
        self.assertEqual(report.deleted_objects, 1)
        self.assertEqual(len(listed), 1)
        self.assertEqual([r.job_id for r in reports], [gc.job_id])

    # -------------------------------------------------------------- #
    # 4. 端到端强杀夹具：SIGKILL 中断回收 -> 同内容被另一已开库进程
    #    先备份 -> 重开补账 -> 旧账准确、新备份可恢复、计数不重复
    # -------------------------------------------------------------- #
    def test_killed_gc_reconcile_republish_stable_within_budget(self) -> None:
        # 40 个内容互不相同的对象：夹具通过 on_object 回调在精确处理完
        # 第 2 个对象的迭代边界发送真实 SIGKILL，候选数远大于 2，
        # 因此杀死点确定地落在回收途中（作业仍为 running、台账恰有 2 条
        # 终态 deleted），不依赖轮询时序。
        payloads: dict[str, bytes] = {}
        for i in range(40):
            rel = f"dir{i % 5}/payload-{i:03d}.bin"
            payloads[rel] = f"gc-payload-{i:03d}-".encode() * (20 + i)
        make_tree(self.src, payloads)
        v1 = self.lib.backup_directory(self.src).version
        self.assertEqual(v1, 1)
        # 撤回全部路径：v1 的 40 个对象全部成为回收候选。
        for rel in payloads:
            self.lib.withdraw(rel)

        ctx = mp.get_context("spawn")
        rep_ready = os.path.join(self.tmp, "rep-opened")
        rep_go = os.path.join(self.tmp, "rep-go")
        rep_done = os.path.join(self.tmp, "rep-done")
        gc_ready = os.path.join(self.tmp, "gc-ready")

        # 另一个进程先打开库实例并待命（"另一个已开库的进程"），
        # 等主进程在 GC 被杀后发 go 信号，再备份相同内容。
        republisher = ctx.Process(
            target=_workers.republish_same_content,
            args=(self.libdir, self.src, rep_ready, rep_go, rep_done),
        )
        killer = ctx.Process(
            target=_workers.gc_kill_after_deleted,
            args=(self.libdir, gc_ready, 2),
        )
        republisher.start()
        try:
            wait_for_file(rep_ready, timeout=20)

            killer.start()
            jid = int(read_text_file(gc_ready, timeout=20))
            killer.join(20)
            self.assertEqual(
                killer.exitcode, -9,
                "回收子进程必须被真实 SIGKILL 结束（exitcode=-9）",
            )

            # 确定性夹具在第 2 个对象完整记账后的回调点自杀：
            # 杀死瞬间台账恰好有 2 条终态 deleted，作业仍停在 running。
            conn = self._raw_conn()
            try:
                job_state = conn.execute(
                    "SELECT state FROM jobs WHERE id=?", (jid,)
                ).fetchone()[0]
                snap = {
                    r["sha256"]: (r["outcome"], r["size"])
                    for r in conn.execute(
                        "SELECT sha256, outcome, size FROM gc_deletions"
                        " WHERE gc_job_id=?",
                        (jid,),
                    ).fetchall()
                }
            finally:
                conn.close()
            self.assertEqual(job_state, "running")
            self.assertEqual(len(snap), 2)
            self.assertTrue(all(outcome == "deleted" for outcome, _s in snap.values()))

            # 等孤儿心跳超过短阈值，再让"另一个已开库进程"重新备份相同内容。
            time.sleep(1.0)
            write_file(rep_go, b"go")
            v2 = int(read_text_file(rep_done, timeout=25))
            republisher.join(20)
            self.assertEqual(republisher.exitcode, 0)
            self.assertGreater(v2, v1)

            # 重开库：构造时自动 reap + 对账中断的 GC 作业。
            lib2 = SnapshotLibrary(self.libdir, stale_age=0.5)
            try:
                report = lib2.get_gc_report(jid)
                self.assertEqual(report.state, "failed")
                self.assertEqual(report.pending_objects, 0)

                final_by_sha = {
                    r.sha256: r
                    for r in report.deleted
                    + report.missing
                    + report.not_deleted
                }
                # 台账中的每个条目都被闭合到唯一终态，无丢失、无重复。
                self.assertEqual(set(final_by_sha), set(snap))
                for sha, (outcome, size) in snap.items():
                    if outcome == "deleted":
                        self.assertEqual(final_by_sha[sha].outcome, "deleted")
                        self.assertEqual(final_by_sha[sha].size, size)

                # 释放字节 == 所有实际删除条目"删除当时长度"之和；
                # 本夹具无篡改，该长度等于源文件内容长度。
                sha_to_size: dict[str, int] = {}
                for rel in payloads:
                    sha, size = hash_file(os.path.join(self.src, rel))
                    sha_to_size[sha] = size
                self.assertEqual(
                    report.freed_bytes,
                    sum(r.size for r in report.deleted),
                )
                for rec in report.deleted:
                    self.assertEqual(rec.size, sha_to_size[rec.sha256])

                # 历史结果稳定：同实例重复查询一致。
                self.assertEqual(lib2.get_gc_report(jid), report)
            finally:
                lib2.close()

            # 再次重开：对账幂等，账目逐字段不变。
            lib3 = SnapshotLibrary(self.libdir, stale_age=0.5)
            try:
                self.assertEqual(lib3.reap_stale_jobs(), [])
                self.assertEqual(lib3.get_gc_report(jid), report)
            finally:
                lib3.close()

            # 新备份（v2）仍能完整恢复：相同内容已由另一进程重新发布。
            dest = os.path.join(self.tmp, "restored-after-kill")
            result = self.lib.restore_version(v2, dest)
            self.assertEqual(result.delivered_files, len(payloads))
            self.assertEqual(tree_data(dest), payloads)

            # v2 让全部对象重新有可见引用：新回收一个都不能删，旧账不变。
            fresh_gc = self.lib.garbage_collect()
            self.assertEqual(fresh_gc.deleted_objects, 0)
            self.assertEqual(fresh_gc.freed_bytes, 0)
            self.assertEqual(self.lib.get_gc_report(jid), report)

            # CLI 也能按作业号查到这份稳定旧账。
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = cli_main(["--lib", self.libdir, "gc-show", "--job", str(jid)])
            self.assertEqual(rc, 0)
            out = buf.getvalue()
            self.assertIn(f"回收作业 #{jid}", out)
            self.assertIn("实际删除", out)
        finally:
            for proc in (killer, republisher):
                if proc.is_alive():
                    proc.terminate()
                    proc.join(5)

    # -------------------------------------------------------------- #
    # 5. 查询边界：不存在的作业 / 非回收作业给出明确错误
    # -------------------------------------------------------------- #
    def test_gc_report_lookup_errors(self) -> None:
        with self.assertRaises(SnapShelfError):
            self.lib.get_gc_report(999999)
        backup = self.lib.backup_directory(self.src)
        with self.assertRaises(SnapShelfError):
            self.lib.get_gc_report(backup.job.id)

    # -------------------------------------------------------------- #
    # 6. CLI：gc 输出作业号，gc-jobs / gc-show 可按号查账
    # -------------------------------------------------------------- #
    def test_cli_gc_jobs_and_show(self) -> None:
        make_tree(self.src, {"a.bin": b"AAAA", "b.bin": b"BBBB"})
        self.lib.backup_directory(self.src)
        self.lib.withdraw("a.bin")
        gc = self.lib.garbage_collect()
        self.assertEqual(gc.deleted_objects, 1)

        # gc-show 按已有作业号查询旧账，输出被删路径与分类。
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main([
                "--lib", self.libdir, "gc-show", "--job", str(gc.job_id)
            ])
        self.assertEqual(rc, 0)
        show_out = buf.getvalue()
        self.assertIn(f"回收作业 #{gc.job_id}", show_out)
        self.assertIn("实际删除", show_out)
        self.assertIn("a.bin", show_out)

        # gc-jobs 列出全部回收作业摘要。
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["--lib", self.libdir, "gc-jobs"])
        self.assertEqual(rc, 0)
        self.assertIn(f"#{gc.job_id}", buf.getvalue())

        # 直接跑 CLI gc 会受理一个新作业并打印其作业号；此时已无对象可删。
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["--lib", self.libdir, "gc"])
        self.assertEqual(rc, 0)
        gc_out = buf.getvalue()
        self.assertIn("回收完成（作业 #", gc_out)
        self.assertIn("删除 0 个对象", gc_out)


if __name__ == "__main__":
    unittest.main(verbosity=2)

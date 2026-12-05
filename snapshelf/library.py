"""snapshelf 核心库：备份 / 版本列表 / 恢复 / 撤回 / 回收。

并发与崩溃模型（一图流）
========================

* 每个操作先在 SQLite 里落一条 ``accepted`` 作业并 **提交** —— 这就是
  "受理"。受理发生在搬运任何数据之前，且立即可被其他进程通过
  :meth:`SnapshotLibrary.list_jobs` 看到。
* 作业 id 全库单调递增，兼任"受理序号"。撤回墓碑的 ``seq`` 直接采用
  撤回作业 id，因此"撤回生效边界"就是一个可比较的整数。
* 文件级 fcntl 锁：备份/恢复搬运持共享锁（可并发），回收与启动清理持
  排他锁。进程被强杀时内核自动释放锁。
* 有效载荷内容寻址（SHA-256），同内容物理上只存一份，临时文件 + 原子
  重命名发布，崩溃只留 tmp 孤儿，重开库时清理。
"""

from __future__ import annotations

import os
import shutil
import sqlite3
import time
from contextlib import contextmanager
from typing import Iterator

from . import db as dbmod
from . import storage
from .errors import (
    InvalidPath,
    LibraryClosed,
    PayloadCorrupted,
    RestoreConflict,
    SnapShelfError,
)
from .locking import LibraryLock
from .models import (
    BackupResult,
    FileEntry,
    GcJobReport,
    GcObjectRecord,
    GcReport,
    Job,
    RestoreResult,
    VersionInfo,
    WithdrawalInfo,
)
from .paths import iter_regular_files, normalize_relpath, relpath_to_fs

# 恢复暂存目录里放置的作业标记，崩溃清理据此辨认自己人，避免误删用户目录。
_MARKER_PREFIX = ".snapshelf-restore-job-"


class SnapshotLibrary:
    """本地快照库。多个进程可同时对同一个库目录打开实例。"""

    def __init__(
        self,
        root: str,
        *,
        create: bool = True,
        lock_timeout: float = 60.0,
        stale_age: float = 30.0,
        auto_reap: bool = True,
    ):
        self.root = os.path.abspath(root)
        self._lock_timeout = lock_timeout
        # 心跳超过该年龄的在途作业视为被强制结束的孤儿。
        self.stale_age = stale_age
        self._closed = False

        if create:
            os.makedirs(os.path.join(self.root, "meta"), exist_ok=True)
            os.makedirs(os.path.join(self.root, "objects"), exist_ok=True)
        elif not os.path.isdir(self.root):
            raise FileNotFoundError(f"快照库目录不存在: {self.root}")

        self._lock = LibraryLock(os.path.join(self.root, "meta", "lock"))
        conn = dbmod.connect(self._db_path)
        try:
            dbmod.initialize(conn)
        finally:
            conn.close()

        if auto_reap:
            # 启动时排他清理上一个进程残留的孤儿作业与半成品。
            self.reap_stale_jobs()

    # ------------------------------------------------------------------ #
    # 基础设施
    # ------------------------------------------------------------------ #

    @property
    def _db_path(self) -> str:
        return dbmod.db_path_for(self.root)

    def _require_open(self) -> None:
        if self._closed:
            raise LibraryClosed("快照库已关闭")

    def close(self) -> None:
        self._closed = True

    def __enter__(self) -> "SnapshotLibrary":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        """短事务：BEGIN IMMEDIATE，异常回滚。连接随用随开，线程安全。"""
        self._require_open()
        conn = dbmod.connect(self._db_path)
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _new_conn(self) -> sqlite3.Connection:
        self._require_open()
        return dbmod.connect(self._db_path)

    def _row_to_job(self, row: sqlite3.Row) -> Job:
        return Job(
            id=row["id"],
            kind=row["kind"],
            state=row["state"],
            version=row["version"],
            detail=row["detail"],
            created_at=row["created_at"],
            heartbeat=row["heartbeat"],
        )

    def _get_job(self, job_id: int) -> Job:
        conn = self._new_conn()
        try:
            row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        finally:
            conn.close()
        if row is None:
            raise SnapShelfError(f"作业不存在: {job_id}")
        return self._row_to_job(row)

    def _create_job(
        self,
        kind: str,
        *,
        version: int | None = None,
        detail: str = "",
        conn: sqlite3.Connection | None = None,
    ) -> tuple[int, float]:
        """插入一条 accepted 作业。可复用外部事务连接。"""
        ts = dbmod.now()
        params = (kind, "accepted", version, detail, ts, ts)
        if conn is None:
            with self._tx() as c:
                cur = c.execute(
                    "INSERT INTO jobs(kind,state,version,detail,created_at,heartbeat)"
                    " VALUES(?,?,?,?,?,?)",
                    params,
                )
                return cur.lastrowid, ts
        cur = conn.execute(
            "INSERT INTO jobs(kind,state,version,detail,created_at,heartbeat)"
            " VALUES(?,?,?,?,?,?)",
            params,
        )
        return cur.lastrowid, ts

    def _mark(self, conn: sqlite3.Connection, job_id: int, state: str) -> None:
        conn.execute(
            "UPDATE jobs SET state=?, heartbeat=? WHERE id=?",
            (state, dbmod.now(), job_id),
        )

    def _heartbeat(self, conn: sqlite3.Connection, job_id: int) -> None:
        conn.execute(
            "UPDATE jobs SET state='running', heartbeat=? WHERE id=?",
            (dbmod.now(), job_id),
        )

    def _fail_job(self, job_id: int) -> None:
        """异常路径上尽力把作业标记失败并解除钉住，绝不抛出次生异常。"""
        try:
            conn = self._new_conn()
            try:
                conn.execute("UPDATE jobs SET state='failed', heartbeat=? WHERE id=?",
                             (dbmod.now(), job_id))
                conn.execute("DELETE FROM job_pins WHERE job_id=?", (job_id,))
            finally:
                conn.close()
        except Exception:
            pass

    # ------------------------------------------------------------------ #
    # 备份（两阶段：先受理，后搬运）
    # ------------------------------------------------------------------ #

    def begin_backup(self, source_dir: str) -> BackupResult:
        """受理一次备份：分配版本号并持久化，此时尚未搬运任何数据。

        源目录在整个备份期间只读，不会被修改。
        """
        self._require_open()
        source_dir = os.path.abspath(source_dir)
        if not os.path.isdir(source_dir):
            raise FileNotFoundError(f"源目录不存在或不是目录: {source_dir}")

        with self._tx() as conn:
            job_id, ts = self._create_job("backup", detail=source_dir, conn=conn)
            cur = conn.execute(
                "INSERT INTO versions(job_id, source, created_at) VALUES(?,?,?)",
                (job_id, source_dir, ts),
            )
            version = cur.lastrowid
            # 把版本号回填到作业行，complete_backup 才能从作业取版本。
            conn.execute(
                "UPDATE jobs SET version=? WHERE id=?", (version, job_id)
            )
            job = Job(job_id, "backup", "accepted", version, source_dir, ts, ts)
        return BackupResult(job=job, version=version)

    def complete_backup(self, job_id: int) -> BackupResult:
        """执行已受理备份的数据搬运并提交清单。"""
        self._require_open()
        job = self._get_job(job_id)
        if job.kind != "backup":
            raise SnapShelfError(f"作业 {job_id} 不是备份作业")
        if job.terminal:
            raise SnapShelfError(f"备份作业 {job_id} 已终结（{job.state}）")
        source_dir = job.detail
        version = job.version
        assert version is not None

        # 共享锁：多个备份/恢复可并发；阻止回收在此期间删对象。
        with self._lock.shared(self._lock_timeout):
            conn = self._new_conn()
            try:
                self._mark(conn, job_id, "running")
                entries: list[tuple[int, str, str, int]] = []
                for rel, abs_path in iter_regular_files(source_dir):
                    # 提交前再次确认源文件仍在（备份期间源目录理论上不变）。
                    if not os.path.isfile(abs_path):
                        continue
                    sha, size = storage.hash_file(abs_path)
                    conn.execute(
                        "INSERT OR IGNORE INTO job_pins(job_id, sha256) VALUES(?,?)",
                        (job_id, sha),
                    )
                    # 若该对象曾被判定损坏，则用这次的完好源文件修复它。
                    row = conn.execute(
                        "SELECT corrupt FROM objects WHERE sha256=?", (sha,)
                    ).fetchone()
                    if row is not None and row["corrupt"]:
                        storage.remove_object(self.root, sha)
                    storage.publish_object(self.root, abs_path, sha)
                    conn.execute(
                        "INSERT INTO objects(sha256,size,corrupt,created_at)"
                        " VALUES(?,?,0,?) ON CONFLICT(sha256) DO UPDATE SET"
                        " corrupt=0, size=excluded.size",
                        (sha, size, dbmod.now()),
                    )
                    entries.append((version, rel, sha, size))
                    self._heartbeat(conn, job_id)

                # 清单与终结状态在一个事务里原子提交。
                conn.execute("BEGIN IMMEDIATE")
                conn.executemany(
                    "INSERT OR REPLACE INTO files(version,relpath,sha256,size)"
                    " VALUES(?,?,?,?)",
                    entries,
                )
                self._mark(conn, job_id, "committed")
                conn.execute("DELETE FROM job_pins WHERE job_id=?", (job_id,))
                conn.commit()
            except BaseException:
                self._fail_job(job_id)
                raise
            finally:
                conn.close()

        return BackupResult(job=self._get_job(job_id), version=version)

    def backup_directory(self, source_dir: str) -> BackupResult:
        """便捷方法：受理 + 搬运一次完成，返回已确认备份。"""
        accepted = self.begin_backup(source_dir)
        return self.complete_backup(accepted.job.id)

    # ------------------------------------------------------------------ #
    # 恢复（两阶段；先核验全部载荷，再原子交付，绝不给半成品）
    # ------------------------------------------------------------------ #

    def begin_restore(self, version: int, dest_dir: str) -> Job:
        """受理一次恢复。``dest_dir`` 必须是尚不存在的新目录。"""
        self._require_open()
        dest_dir = os.path.abspath(dest_dir)
        conn = self._new_conn()
        try:
            row = conn.execute(
                "SELECT v.version FROM versions v JOIN jobs j ON j.id=v.job_id"
                " WHERE v.version=? AND j.state='committed'",
                (version,),
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            raise SnapShelfError(f"没有已确认的版本 {version}")
        if os.path.exists(dest_dir):
            raise RestoreConflict(f"恢复目标已存在，恢复只交付到新目录: {dest_dir}")
        parent = os.path.dirname(dest_dir)
        if not os.path.isdir(parent):
            raise FileNotFoundError(f"恢复目标的父目录不存在: {parent}")

        job_id, ts = self._create_job("restore", version=version, detail=dest_dir)
        return Job(job_id, "restore", "accepted", version, dest_dir, ts, ts)

    def _has_delivery_conflict(
        self, conn: sqlite3.Connection, job_id: int, relpaths: list[str]
    ) -> list[str]:
        """返回本作业交付路径中，被"受理之后生效的撤回"命中的路径。

        走 ``idx_tomb_path_seq`` 索引，只访问这些路径自己的墓碑。
        """
        if not relpaths:
            return []
        conflicts: list[str] = []
        chunk = 500
        for i in range(0, len(relpaths), chunk):
            batch = relpaths[i : i + chunk]
            sql = (
                "SELECT DISTINCT relpath FROM tombstones WHERE seq>=? AND relpath IN ("
                + dbmod.placeholders(len(batch))
                + ")"
            )
            rows = conn.execute(sql, [job_id, *batch]).fetchall()
            conflicts.extend(r["relpath"] for r in rows)
        return conflicts

    def _build_stage(self, conn, job_id: int, version: int, stage: str) -> list[str]:
        """按当前可见集构建（或重建）恢复暂存目录，返回交付的相对路径列表。"""
        if os.path.exists(stage):
            shutil.rmtree(stage)
        os.makedirs(stage)
        with open(
            os.path.join(stage, f"{_MARKER_PREFIX}{job_id}"), "w", encoding="utf-8"
        ) as fh:
            fh.write(str(job_id))
        rows = conn.execute(dbmod.VISIBLE_FILES_SQL, (version,)).fetchall()
        relpaths = [r["relpath"] for r in rows]
        for r in rows:
            src_obj = storage.object_abs_path(self.root, r["sha256"])
            out_path = relpath_to_fs(r["relpath"], stage)
            os.makedirs(os.path.dirname(out_path), exist_ok=True)
            shutil.copyfile(src_obj, out_path)
            self._heartbeat(conn, job_id)
        return relpaths

    def complete_restore(self, job_id: int) -> RestoreResult:
        self._require_open()
        job = self._get_job(job_id)
        if job.kind != "restore":
            raise SnapShelfError(f"作业 {job_id} 不是恢复作业")
        if job.terminal:
            raise SnapShelfError(f"恢复作业 {job_id} 已终结（{job.state}）")
        version = job.version
        dest = job.detail
        assert version is not None

        if os.path.exists(dest):
            raise RestoreConflict(f"恢复目标已存在: {dest}（可处理后重跑该作业）")

        with self._lock.shared(self._lock_timeout):
            conn = self._new_conn()
            stage = f"{dest}.snapshelf-stage-{job_id}"
            try:
                self._mark(conn, job_id, "running")
                rows = conn.execute(
                    dbmod.VISIBLE_FILES_SQL, (version,)
                ).fetchall()

                # 钉住本次需要的全部对象。
                for r in rows:
                    conn.execute(
                        "INSERT OR IGNORE INTO job_pins(job_id,sha256) VALUES(?,?)",
                        (job_id, r["sha256"]),
                    )

                # 1) 受理后生效的撤回：本作业不得交付这些路径，直接失败可重跑。
                relpaths = [r["relpath"] for r in rows]
                conflicts = self._has_delivery_conflict(conn, job_id, relpaths)
                if conflicts:
                    self._fail_job(job_id)
                    raise SnapShelfError(
                        "恢复被撤回拦截，以下路径在该恢复受理后已撤回，"
                        f"不会交付半成品: {sorted(set(conflicts))}"
                    )

                # 2) 先核验全部所需载荷，任一损坏都不创建任何交付内容。
                corrupted: list[tuple] = []
                for r in rows:
                    reason = storage.verify_object(self.root, r["sha256"], r["size"])
                    if reason is not None:
                        conn.execute(
                            "UPDATE objects SET corrupt=1 WHERE sha256=?",
                            (r["sha256"],),
                        )
                        corrupted.append(
                            (r["relpath"], version, r["sha256"], reason)
                        )
                if corrupted:
                    self._fail_job(job_id)
                    detail = "; ".join(
                        f"{rel}(v{ver},{sha[:12]}…): {why}"
                        for rel, ver, sha, why in corrupted
                    )
                    raise PayloadCorrupted(
                        f"版本 {version} 的有效载荷损坏，未交付任何文件 -> {detail}",
                        corrupted,
                    )

                # 3) 构建暂存目录（对用户不可见为成品）。
                relpaths = self._build_stage(conn, job_id, version, stage)

                # 4) 交付前核验撤回边界与目标占用。
                conflicts = self._has_delivery_conflict(conn, job_id, relpaths)
                if conflicts:
                    shutil.rmtree(stage, ignore_errors=True)
                    self._fail_job(job_id)
                    raise SnapShelfError(
                        "恢复交付前被撤回拦截，未发布目录: "
                        f"{sorted(set(conflicts))}"
                    )
                if os.path.exists(dest):
                    shutil.rmtree(stage, ignore_errors=True)
                    self._fail_job(job_id)
                    raise RestoreConflict(f"恢复目标在恢复期间被创建: {dest}")

                # 5) 原子重命名发布，并循环消除"检查通过后、重命名前撤回落库"
                #    的竞态窗口：发布后发现新撤回就撤下成品、按最新可见集
                #    重建暂存后重试，保证撤回生效后绝不留下含该路径的成品。
                conflicts = []
                for _ in range(3):
                    os.replace(stage, dest)
                    conflicts = self._has_delivery_conflict(conn, job_id, relpaths)
                    if not conflicts:
                        break
                    self._remove_owned_dest(dest, job_id)
                    relpaths = self._build_stage(conn, job_id, version, stage)
                if conflicts:
                    shutil.rmtree(stage, ignore_errors=True)
                    self._fail_job(job_id)
                    raise SnapShelfError(
                        "恢复发布瞬间被撤回拦截，已撤回交付目录，可重跑: "
                        f"{sorted(set(conflicts))}"
                    )

                # 6) 成功：移除作业标记，原子提交终结状态。
                marker_final = os.path.join(dest, f"{_MARKER_PREFIX}{job_id}")
                try:
                    os.unlink(marker_final)
                except FileNotFoundError:
                    pass
                conn.execute("BEGIN IMMEDIATE")
                self._mark(conn, job_id, "committed")
                conn.execute("DELETE FROM job_pins WHERE job_id=?", (job_id,))
                conn.commit()
            except BaseException:
                shutil.rmtree(stage, ignore_errors=True)
                # 仅当目标目录带着本作业标记时才清理，绝不误删用户目录。
                self._remove_owned_dest(dest, job_id)
                self._fail_job(job_id)
                raise
            finally:
                conn.close()

        return RestoreResult(
            job=self._get_job(job_id),
            version=version,
            target=dest,
            delivered_files=len(relpaths),
        )

    @staticmethod
    def _remove_owned_dest(dest: str, job_id: int) -> None:
        marker = os.path.join(dest, f"{_MARKER_PREFIX}{job_id}")
        if os.path.isdir(dest) and os.path.isfile(marker):
            shutil.rmtree(dest, ignore_errors=True)

    def restore_version(self, version: int, dest_dir: str) -> RestoreResult:
        """便捷方法：受理 + 交付一次完成。"""
        job = self.begin_restore(version, dest_dir)
        return self.complete_restore(job.id)

    # ------------------------------------------------------------------ #
    # 撤回（不等待任何搬运；索引判定，与无关历史量无关）
    # ------------------------------------------------------------------ #

    def withdraw(self, relpath: str) -> WithdrawalInfo:
        """撤回相对路径。生效后该路径在所有"撤回前受理"的备份中不可见。

        操作与数据搬运完全解耦：不需要文件锁，确认不等待备份/恢复完成。
        """
        self._require_open()
        rel = normalize_relpath(relpath)
        with self._tx() as conn:
            job_id, ts = self._create_job("withdraw", detail=rel, conn=conn)
            # seq 直接采用作业 id：受理序号即撤回边界，全库单调。
            conn.execute(
                "INSERT INTO tombstones(seq,job_id,relpath,created_at)"
                " VALUES(?,?,?,?)",
                (job_id, job_id, rel, ts),
            )
            self._mark(conn, job_id, "committed")
        return WithdrawalInfo(seq=job_id, job_id=job_id, relpath=rel, created_at=ts)

    # ------------------------------------------------------------------ #
    # 回收（排他；只释放"不可见且无在途钉住"的对象）
    #
    # 每个被处理的对象在 gc_deletions 台账里留一条按作业号归档的账目：
    # 删除意图（含删除当时 stat 到的长度与文件身份）先于 unlink 落库，
    # 因此即使进程在任意时刻被 SIGKILL，重开后也能凭台账补记已发生的
    # 删除，且重复重开/查询不会重复计数。查询只读本表与 files 清单，
    # 不扫描对象目录。
    # ------------------------------------------------------------------ #

    def begin_gc(self) -> Job:
        """受理一次回收并返回作业（作业号即后续查询凭据）。

        受理先落库并提交；此时尚未计算可达集、未删除任何对象。
        配合 :meth:`complete_gc` 可在"受理后、删除中"注入强杀夹具。
        """
        self._require_open()
        job_id, ts = self._create_job("gc")
        return Job(job_id, "gc", "accepted", None, "", ts, ts)

    def complete_gc(
        self,
        job_id: int,
        *,
        on_object=None,
    ) -> GcReport:
        """执行已受理回收：计算可达集，逐对象删除并记账。

        :param on_object: 可选回调 ``on_object(done, total, record)``，
            每个候选对象处理完（台账已落终态）后调用，可用于进度展示或
            强杀夹具在精确迭代点注入 SIGKILL。
        """
        self._require_open()
        job = self._get_job(job_id)
        if job.kind != "gc":
            raise SnapShelfError(f"作业 {job_id} 不是回收作业")
        if job.terminal:
            raise SnapShelfError(f"回收作业 {job_id} 已终结（{job.state}）")

        with self._lock.exclusive(self._lock_timeout):
            conn = self._new_conn()
            records: list[GcObjectRecord] = []
            reachable_count = 0
            pinned_count = 0
            try:
                self._mark(conn, job_id, "running")
                visible = {
                    r["sha256"]
                    for r in conn.execute(dbmod.REACHABLE_VISIBLE_SQL).fetchall()
                }
                pinned = {
                    r["sha256"]
                    for r in conn.execute(dbmod.REACHABLE_PINNED_SQL).fetchall()
                }
                reachable = visible | pinned
                pinned_count = len(pinned)
                reachable_count = len(reachable)
                # 固定顺序，让台账与崩溃现场可复现、历史结果稳定。
                all_objects = conn.execute(
                    "SELECT sha256, size FROM objects ORDER BY sha256"
                ).fetchall()
                candidates = [
                    row for row in all_objects if row["sha256"] not in reachable
                ]
                total_candidates = len(candidates)
                for done, row in enumerate(candidates, start=1):
                    sha = row["sha256"]
                    record = self._gc_process_object(
                        conn, job_id, sha, int(row["size"] or 0)
                    )
                    records.append(record)
                    # 长回收期间持续续心跳，避免被重开清理误判为孤儿。
                    self._heartbeat(conn, job_id)
                    if on_object is not None:
                        on_object(done, total_candidates, record)

                conn.execute("BEGIN IMMEDIATE")
                self._mark(conn, job_id, "committed")
                conn.commit()
            except BaseException:
                self._fail_job(job_id)
                raise
            finally:
                conn.close()

        deleted = [r for r in records if r.outcome == "deleted"]
        missing = [r for r in records if r.outcome == "missing"]
        not_deleted = [r for r in records if r.outcome == "not_deleted"]
        return GcReport(
            deleted_objects=len(deleted),
            freed_bytes=sum(r.size for r in deleted),
            live_jobs=pinned_count,
            reachable_objects=reachable_count,
            job_id=job_id,
            missing_objects=len(missing),
            not_deleted_objects=len(not_deleted),
            records=tuple(records),
        )

    def garbage_collect(self, *, on_object=None) -> GcReport:
        """便捷方法：受理 + 执行一次回收，返回带作业号与逐对象账目的报告。

        ``on_object`` 透传给 :meth:`complete_gc` 的逐对象进度回调。
        """
        job = self.begin_gc()
        return self.complete_gc(job.id, on_object=on_object)

    def _gc_process_object(
        self,
        conn: sqlite3.Connection,
        job_id: int,
        sha: str,
        catalog_size: int,
    ) -> GcObjectRecord:
        """处理单个候选对象：stat -> 写 pending 意图 -> unlink -> 落终态。

        每一步台账写入都自动提交（连接为 autocommit），SIGKILL 后
        至多留下一条 ``pending``，由 :meth:`_reconcile_gc_job` 闭合。
        """
        path = storage.object_abs_path(self.root, sha)
        ts = dbmod.now()
        try:
            st = os.stat(path)
        except FileNotFoundError:
            # 处理前文件就已缺失：与"实际删除"严格区分，不产生释放字节。
            conn.execute(
                "INSERT INTO gc_deletions(gc_job_id, sha256, outcome, size,"
                " inode, mtime_ns, created_at, updated_at)"
                " VALUES(?,?, 'missing', ?, NULL, NULL, ?, ?)"
                " ON CONFLICT(gc_job_id, sha256) DO UPDATE SET"
                " outcome='missing', size=excluded.size,"
                " inode=NULL, mtime_ns=NULL, updated_at=excluded.updated_at",
                (job_id, sha, catalog_size, ts, ts),
            )
            # 台账登记行已过期（文件早已不在），顺手清掉目录登记。
            conn.execute("DELETE FROM objects WHERE sha256=?", (sha,))
            return GcObjectRecord(sha256=sha, outcome="missing", size=catalog_size)

        # 实际存在：以删除"当时"stat 到的长度与文件身份作为账目依据。
        size = int(st.st_size)
        conn.execute(
            "INSERT INTO gc_deletions(gc_job_id, sha256, outcome, size,"
            " inode, mtime_ns, created_at, updated_at)"
            " VALUES(?,?, 'pending', ?, ?, ?, ?, ?)"
            " ON CONFLICT(gc_job_id, sha256) DO UPDATE SET"
            " outcome='pending', size=excluded.size,"
            " inode=excluded.inode, mtime_ns=excluded.mtime_ns,"
            " updated_at=excluded.updated_at",
            (job_id, sha, size, st.st_ino, st.st_mtime_ns, ts, ts),
        )

        # 真正的删除动作。unlink 是原子系统调用；它与终态落库之间的窗口
        # （含进程在此刻被 SIGKILL）由重开对账凭 pending 意图闭合。
        os.unlink(path)

        # 先清对象登记行，再把台账置为 deleted；两步之间崩溃同样可对账。
        conn.execute("DELETE FROM objects WHERE sha256=?", (sha,))
        conn.execute(
            "UPDATE gc_deletions SET outcome='deleted', size=?, updated_at=?"
            " WHERE gc_job_id=? AND sha256=?",
            (size, dbmod.now(), job_id, sha),
        )
        return GcObjectRecord(
            sha256=sha,
            outcome="deleted",
            size=size,
            inode=st.st_ino,
            mtime_ns=st.st_mtime_ns,
        )

    def _reconcile_gc_job(
        self, conn: sqlite3.Connection, job: Job
    ) -> list[GcObjectRecord]:
        """闭合一个中断回收作业遗留的 ``pending`` 台账条目（幂等）。

        判定规则只依赖台账里删除前记录的文件身份与当前路径状态：

        * 路径已不存在            -> 本作业的 unlink 已发生，补记 ``deleted``，
          字节取删除前测量的当时长度；
        * 路径存在且 inode/mtime 与意图一致 -> 原文件从未被 unlink，
          记 ``not_deleted``，不计释放；
        * 路径存在但身份不同      -> 原对象已被本作业删除，同哈希内容被另一个
          已开库进程重新发布（内容寻址下同路径同哈希）；旧账仍记
          ``deleted``，且新文件/新登记行绝不触碰。

        已终态的条目（deleted/missing/not_deleted）一律不再改写，
        因此反复重开、反复对账都不会重复计数。
        """
        rows = conn.execute(
            "SELECT sha256, outcome, size, inode, mtime_ns"
            " FROM gc_deletions WHERE gc_job_id=? ORDER BY sha256",
            (job.id,),
        ).fetchall()
        resolved: list[GcObjectRecord] = []
        now = dbmod.now()
        for row in rows:
            if row["outcome"] != "pending":
                continue
            sha = row["sha256"]
            recorded_size = int(row["size"] or 0)
            path = storage.object_abs_path(self.root, sha)
            try:
                st = os.stat(path)
            except FileNotFoundError:
                outcome = "deleted"
            else:
                same_identity = (
                    row["inode"] is not None
                    and row["mtime_ns"] is not None
                    and st.st_ino == row["inode"]
                    and st.st_mtime_ns == row["mtime_ns"]
                )
                outcome = "not_deleted" if same_identity else "deleted"

            conn.execute(
                "UPDATE gc_deletions SET outcome=?, size=?, updated_at=?"
                " WHERE gc_job_id=? AND sha256=?",
                (outcome, recorded_size, now, job.id, sha),
            )
            if outcome == "deleted":
                # 路径确实没了才清残留登记行；若已被新备份重新发布，
                # objects 行属于新备份，必须保留。
                if not os.path.exists(path):
                    conn.execute(
                        "DELETE FROM objects WHERE sha256=?", (sha,)
                    )
            resolved.append(
                GcObjectRecord(
                    sha256=sha,
                    outcome=outcome,
                    size=recorded_size,
                    inode=row["inode"],
                    mtime_ns=row["mtime_ns"],
                )
            )
        return resolved

    def reconcile_gc_jobs(self, max_age: float | None = None) -> list[int]:
        """显式对账心跳过期的在途回收作业，返回被对账的作业号。

        重开库时 :meth:`reap_stale_jobs` 已自动调用同一逻辑；本方法供
        值班流程或测试在不重开实例时手动补记。幂等：已终结作业不再处理。
        """
        self._require_open()
        if max_age is None:
            max_age = self.stale_age
        cutoff = time.time() - max_age
        reconciled: list[int] = []
        with self._lock.exclusive(self._lock_timeout):
            conn = self._new_conn()
            try:
                rows = conn.execute(
                    "SELECT * FROM jobs WHERE kind='gc' AND"
                    " state IN ('accepted','running') AND heartbeat < ?"
                    " ORDER BY id",
                    (cutoff,),
                ).fetchall()
                for row in rows:
                    job = self._row_to_job(row)
                    self._reconcile_gc_job(conn, job)
                    conn.execute(
                        "UPDATE jobs SET state='failed', heartbeat=? WHERE id=?",
                        (dbmod.now(), job.id),
                    )
                    conn.execute(
                        "DELETE FROM job_pins WHERE job_id=?", (job.id,)
                    )
                    reconciled.append(job.id)
            finally:
                conn.close()
        return reconciled

    def _gc_records_for_job(
        self, conn: sqlite3.Connection, job_id: int
    ) -> tuple[GcObjectRecord, ...]:
        """从台账读取一个回收作业的全部对象条目（纯 SQL，不碰文件系统）。"""
        rows = conn.execute(
            "SELECT sha256, outcome, size, inode, mtime_ns"
            " FROM gc_deletions WHERE gc_job_id=? ORDER BY sha256",
            (job_id,),
        ).fetchall()
        shas = [r["sha256"] for r in rows]
        paths_by_sha: dict[str, list[str]] = {}
        for i in range(0, len(shas), 500):
            batch = shas[i : i + 500]
            sql = (
                "SELECT DISTINCT sha256, relpath FROM files"
                " WHERE sha256 IN (" + dbmod.placeholders(len(batch)) + ")"
                " ORDER BY relpath"
            )
            for pr in conn.execute(sql, batch).fetchall():
                paths_by_sha.setdefault(pr["sha256"], []).append(pr["relpath"])
        return tuple(
            GcObjectRecord(
                sha256=r["sha256"],
                outcome=r["outcome"],
                size=int(r["size"] or 0),
                inode=r["inode"],
                mtime_ns=r["mtime_ns"],
                relpaths=tuple(paths_by_sha.get(r["sha256"], ())),
            )
            for r in rows
        )

    def get_gc_report(self, job_id: int) -> GcJobReport:
        """按**已有作业号**查询一次回收的账目（正常完成与被强杀中断皆可）。

        返回的 :class:`GcJobReport` 完全由 SQLite 台账构成：区分
        ``deleted``（实际删除，字节按删除当时文件长度）与
        ``missing``（处理前就缺失）等类别；查询不扫描对象目录，
        历史结果稳定，可反复查询。
        """
        self._require_open()
        conn = self._new_conn()
        try:
            job_row = conn.execute(
                "SELECT * FROM jobs WHERE id=?", (job_id,)
            ).fetchone()
            if job_row is None:
                raise SnapShelfError(f"作业不存在: {job_id}")
            if job_row["kind"] != "gc":
                raise SnapShelfError(
                    f"作业 {job_id} 不是回收作业（kind={job_row['kind']}）"
                )
            records = self._gc_records_for_job(conn, job_id)
        finally:
            conn.close()

        deleted = tuple(r for r in records if r.outcome == "deleted")
        missing = tuple(r for r in records if r.outcome == "missing")
        not_deleted = tuple(r for r in records if r.outcome == "not_deleted")
        pending = tuple(r for r in records if r.outcome == "pending")
        return GcJobReport(
            job_id=job_id,
            state=job_row["state"],
            deleted_objects=len(deleted),
            missing_objects=len(missing),
            not_deleted_objects=len(not_deleted),
            pending_objects=len(pending),
            freed_bytes=sum(r.size for r in deleted),
            deleted=deleted,
            missing=missing,
            not_deleted=not_deleted,
            pending=pending,
            created_at=job_row["created_at"],
            heartbeat=job_row["heartbeat"],
        )

    #: 语义别名，便于按"回收作业报告"直觉调用。
    gc_report = get_gc_report
    get_gc_job_report = get_gc_report
    gc_job_report = get_gc_report

    def list_gc_reports(self) -> list[GcJobReport]:
        """列出所有回收作业（含已完成与中断后已对账的）的稳定账目。"""
        self._require_open()
        conn = self._new_conn()
        try:
            ids = [
                r["id"]
                for r in conn.execute(
                    "SELECT id FROM jobs WHERE kind='gc' ORDER BY id"
                ).fetchall()
            ]
        finally:
            conn.close()
        return [self.get_gc_report(job_id) for job_id in ids]

    def list_gc_objects(self, job_id: int) -> list[GcObjectRecord]:
        """列出某个回收作业台账中的全部对象条目（含各类 outcome）。"""
        self._require_open()
        conn = self._new_conn()
        try:
            kind_row = conn.execute(
                "SELECT kind FROM jobs WHERE id=?", (job_id,)
            ).fetchone()
            if kind_row is None:
                raise SnapShelfError(f"作业不存在: {job_id}")
            if kind_row["kind"] != "gc":
                raise SnapShelfError(
                    f"作业 {job_id} 不是回收作业（kind={kind_row['kind']}）"
                )
            return list(self._gc_records_for_job(conn, job_id))
        finally:
            conn.close()

    #: 直觉别名：按作业号取回收对象记录。
    list_gc_records = list_gc_objects

    # ------------------------------------------------------------------ #
    # 崩溃清理：把心跳过期的在途作业按孤儿处理，不留可见半成品
    # ------------------------------------------------------------------ #

    def reap_stale_jobs(self, max_age: float | None = None) -> list[int]:
        """清理心跳过期的在途作业（默认按 ``stale_age``）。

        - 备份孤儿：标记失败、解除钉住，未提交清单天然不可见；
        - 恢复孤儿：删除暂存目录，以及带本作业标记的交付目录（半成品）；
        - 回收孤儿：把 ``gc_deletions`` 中遗留的 pending 意图对账闭合，
          补记强杀前已发生的删除（幂等，不重复计数）；
        - 清理未完成的对象临时文件。
        全程持排他锁，与一切搬运互斥。
        """
        self._require_open()
        if max_age is None:
            max_age = self.stale_age
        cutoff = time.time() - max_age
        reaped: list[int] = []

        with self._lock.exclusive(self._lock_timeout):
            conn = self._new_conn()
            try:
                rows = conn.execute(
                    "SELECT * FROM jobs WHERE state IN ('accepted','running')"
                    " AND heartbeat < ? ORDER BY id",
                    (cutoff,),
                ).fetchall()
                for row in rows:
                    job = self._row_to_job(row)
                    if job.kind == "restore":
                        stage = f"{job.detail}.snapshelf-stage-{job.id}"
                        shutil.rmtree(stage, ignore_errors=True)
                        self._remove_owned_dest(job.detail, job.id)
                    elif job.kind == "gc":
                        # 补记中断回收在被杀前已发生的删除，闭合 pending 台账。
                        self._reconcile_gc_job(conn, job)
                    conn.execute(
                        "UPDATE jobs SET state='failed', heartbeat=? WHERE id=?",
                        (dbmod.now(), job.id),
                    )
                    conn.execute(
                        "DELETE FROM job_pins WHERE job_id=?", (job.id,)
                    )
                    reaped.append(job.id)

                # 额外兜底：仍带 pending 台账条目的回收作业，其删除循环在
                # 整个执行期间持有本排他锁；我们能拿到锁，说明那个回收进程
                # 已正常结束（条目应已终态）或被强杀。因此即使心跳尚未超过
                # stale_age（例如强杀后立刻以默认阈值重开），也要闭合 pending
                # 账目并把作业终结为 failed，保证"重开后补记中断前删除"
                # 不依赖等待孤儿超时。已在上面过期循环中处理过的作业不会再
                # 出现在这里（其 pending 已闭合、状态已是 failed）。
                pending_jobs = conn.execute(
                    "SELECT DISTINCT j.* FROM jobs j"
                    " JOIN gc_deletions g ON g.gc_job_id = j.id"
                    " WHERE g.outcome='pending'"
                    " AND j.state IN ('accepted','running') ORDER BY j.id"
                ).fetchall()
                for prow in pending_jobs:
                    pjob = self._row_to_job(prow)
                    self._reconcile_gc_job(conn, pjob)
                    # 带 pending 条目的回收一定身处持排他锁的删除循环中；
                    # 本进程此刻已拿到排他锁，说明那个回收进程已死或已结束，
                    # 可直接把作业终结为 failed（不依赖 stale_age 等待）。
                    conn.execute(
                        "UPDATE jobs SET state='failed', heartbeat=? WHERE id=?",
                        (dbmod.now(), pjob.id),
                    )
                    conn.execute(
                        "DELETE FROM job_pins WHERE job_id=?", (pjob.id,)
                    )
                    if pjob.id not in reaped:
                        reaped.append(pjob.id)

                # 再兜底：所有仍处于 running 的回收作业。complete_gc 是在拿到
                # 排他锁之后才把作业置为 running，且删除循环全程持有该锁；
                # 本清理此刻已持有排他锁，说明这些 running 回收在任何进程中
                # 都已不在执行（正常结束会提交为 committed，异常会置 failed）。
                # 因此即使心跳很新（强杀后立刻以默认 stale_age 重开、未等待
                # 孤儿超时），也直接对账并终结为 failed，补记账目。
                running_gcs = conn.execute(
                    "SELECT * FROM jobs WHERE kind='gc' AND state='running'"
                    " ORDER BY id"
                ).fetchall()
                for row in running_gcs:
                    job = self._row_to_job(row)
                    self._reconcile_gc_job(conn, job)
                    conn.execute(
                        "UPDATE jobs SET state='failed', heartbeat=? WHERE id=?",
                        (dbmod.now(), job.id),
                    )
                    conn.execute(
                        "DELETE FROM job_pins WHERE job_id=?", (job.id,)
                    )
                    if job.id not in reaped:
                        reaped.append(job.id)

                storage.clean_tmp_objects(self.root)
            finally:
                conn.close()
        return reaped

    # ------------------------------------------------------------------ #
    # 查询
    # ------------------------------------------------------------------ #

    def list_versions(self) -> list[VersionInfo]:
        """列出已确认版本（accepted 但未提交的版本不对外呈现）。"""
        self._require_open()
        conn = self._new_conn()
        try:
            rows = conn.execute(
                """
                SELECT v.version, v.job_id, v.created_at, v.source,
                       (SELECT COUNT(*) FROM files f WHERE f.version=v.version)
                           AS total_files,
                       (SELECT COUNT(*) FROM files f
                         WHERE f.version=v.version AND NOT EXISTS (
                           SELECT 1 FROM tombstones t
                           WHERE t.relpath=f.relpath AND t.seq>=v.job_id))
                           AS visible_files,
                       (SELECT COALESCE(SUM(f.size),0) FROM files f
                         WHERE f.version=v.version AND NOT EXISTS (
                           SELECT 1 FROM tombstones t
                           WHERE t.relpath=f.relpath AND t.seq>=v.job_id))
                           AS visible_bytes
                FROM versions v JOIN jobs j ON j.id=v.job_id
                WHERE j.state='committed'
                ORDER BY v.version
                """
            ).fetchall()
        finally:
            conn.close()
        return [
            VersionInfo(
                version=r["version"],
                job_id=r["job_id"],
                created_at=r["created_at"],
                source=r["source"],
                total_files=r["total_files"],
                visible_files=r["visible_files"],
                hidden_files=r["total_files"] - r["visible_files"],
                visible_bytes=r["visible_bytes"],
            )
            for r in rows
        ]

    def list_files(self, version: int) -> list[FileEntry]:
        """列出某版本当前可见的文件（撤回命中的条目不列出）。"""
        self._require_open()
        conn = self._new_conn()
        try:
            rows = conn.execute(dbmod.VISIBLE_FILES_SQL, (version,)).fetchall()
        finally:
            conn.close()
        return [
            FileEntry(
                version=r["version"],
                relpath=r["relpath"],
                sha256=r["sha256"],
                size=r["size"],
            )
            for r in rows
        ]

    def list_withdrawals(self) -> list[WithdrawalInfo]:
        self._require_open()
        conn = self._new_conn()
        try:
            rows = conn.execute(
                "SELECT * FROM tombstones ORDER BY seq"
            ).fetchall()
        finally:
            conn.close()
        return [
            WithdrawalInfo(
                seq=r["seq"],
                job_id=r["job_id"],
                relpath=r["relpath"],
                created_at=r["created_at"],
            )
            for r in rows
        ]

    def list_jobs(self, *, include_terminal: bool = True) -> list[Job]:
        """列出作业。受理后、搬运前即可在此看到 accepted 作业。"""
        self._require_open()
        conn = self._new_conn()
        try:
            if include_terminal:
                rows = conn.execute("SELECT * FROM jobs ORDER BY id").fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM jobs WHERE state IN ('accepted','running')"
                    " ORDER BY id"
                ).fetchall()
        finally:
            conn.close()
        return [self._row_to_job(r) for r in rows]

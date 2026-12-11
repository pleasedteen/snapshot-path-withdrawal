"""snapshelf 核心库：备份 / 版本列表 / 恢复 / 撤回 / 回收。

并发与崩溃模型（一图流）
========================

* 每个操作先在 SQLite 里落一条 ``accepted`` 作业并 **提交** —— 这就是
  "受理"。受理发生在搬运任何数据之前，且立即可被其他进程通过
  :meth:`SnapshotLibrary.list_jobs` 看到。
* 作业 id 全库单调递增，兼任"受理序号"。撤回墓碑的 ``seq`` 直接采用
  撤回作业 id，因此"撤回生效边界"就是一个可比较的整数。
* 文件级 fcntl 锁：备份/恢复搬运持共享锁（可并发），回收与启动清理持
  排他锁。进程被强杀时内核自动释放锁。备份只在"发布单个对象"的瞬间
  短暂持共享锁，停在两个文件之间等待时绝不占锁。
* 在途作业租约（``meta/jobs/<id>.lock`` 上的 flock）：受理作业的进程在
  存活期间持有；被 SIGKILL/SIGTERM 即由内核释放，被 SIGSTOP 暂停则继续
  持有。回收据此立即分辨"已死"与"仍在跑"，无需等待心跳过期。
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
from .locking import (
    LibraryLock,
    job_lease_path,
    release_job_lease,
    try_acquire_job_lease,
)
from .models import (
    BackupResult,
    FileEntry,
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
        # 本进程当前持有的在途作业租约锁（job_id -> fd），close 时统一释放。
        self._lease_fds: dict[int, int] = {}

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
        for job_id in list(self._lease_fds):
            self._release_job_lease(job_id)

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

    def _ensure_job_lease(self, job_id: int) -> bool:
        """尽力为本进程取得某在途作业的租约锁；返回是否由本进程持有。

        租约锁由内核随进程存活维持：进程被 ``SIGKILL``/``SIGTERM`` 即释放，
        被 ``SIGSTOP`` 暂停则继续持有。回收进程据此无需等待心跳过期即可
        区分“已死”与“仍在跑/被暂停”的作业。
        """

        if job_id in self._lease_fds:
            return True
        fd = try_acquire_job_lease(job_lease_path(self.root, job_id))
        if fd is None:
            return False
        self._lease_fds[job_id] = fd
        return True

    def _release_job_lease(self, job_id: int) -> None:
        fd = self._lease_fds.pop(job_id, None)
        if fd is not None:
            release_job_lease(fd)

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
            # 受理即取得租约：作业行一旦对其他进程可见，其存活状态就由内核
            # 锁如实反映，回收可立即分辨“已死”与“仍在跑”。
            self._ensure_job_lease(job_id)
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

        # 在途租约：本进程存活期间持有；被强杀后由回收进程立即接管。
        self._ensure_job_lease(job_id)
        try:
            self._copy_backup(job_id, version, source_dir)
        finally:
            self._release_job_lease(job_id)

        return BackupResult(job=self._get_job(job_id), version=version)

    def _copy_backup(self, job_id: int, version: int, source_dir: str) -> None:
        """备份的数据搬运。每搬一个文件仅短暂持共享锁，绝不跨文件长持。"""

        conn = self._new_conn()
        try:
            self._mark(conn, job_id, "running")
            entries: list[tuple[int, str, str, int]] = []
            for rel, abs_path in iter_regular_files(source_dir):
                # 提交前再次确认源文件仍在（备份期间源目录理论上不变）。
                if not os.path.isfile(abs_path):
                    continue
                # 哈希在锁外计算；"钉住 -> 发布 -> 登记"整体在共享锁临界区内
                # 完成，使回收的排他快照绝不会卡在中间而误删刚发布的对象。
                sha, size = storage.hash_file(abs_path)
                with self._lock.shared(self._lock_timeout):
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

            # 清单与终结状态在一个事务里原子提交；此时仍持共享锁，保证回收
            # 计算“可见 ∪ 钉住”的快照时，不会在“解除钉住”与“清单可见”之间
            # 看到两不相交的中间态而误删即将可见的对象。
            with self._lock.shared(self._lock_timeout):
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

        with self._tx() as conn:
            job_id, ts = self._create_job(
                "restore", version=version, detail=dest_dir, conn=conn
            )
            # 受理与租约同事务完成：作业一提交就已持有内核租约，回收不会在
            # “已可见但尚未持锁”的窗口里把它误判为孤儿。
            self._ensure_job_lease(job_id)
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

        self._ensure_job_lease(job_id)
        try:
            return self._run_restore(job_id, version, dest)
        finally:
            self._release_job_lease(job_id)

    def _run_restore(self, job_id: int, version: int, dest: str) -> RestoreResult:
        conn = self._new_conn()
        stage = f"{dest}.snapshelf-stage-{job_id}"
        relpaths: list[str] = []
        try:
            self._mark(conn, job_id, "running")
            rows = conn.execute(
                dbmod.VISIBLE_FILES_SQL, (version,)
            ).fetchall()

            # 钉住本次需要的全部对象。钉住动作在共享锁内完成，确保与回收的
            # 快照互斥：回收绝不会在看到钉住之前删掉恢复即将读取的对象。
            with self._lock.shared(self._lock_timeout):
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
    # ------------------------------------------------------------------ #

    def garbage_collect(self) -> GcReport:
        self._require_open()
        # 受理先落库，持锁前其他进程即可看到回收请求。
        job_id, _ = self._create_job("gc")
        with self._lock.exclusive(self._lock_timeout):
            # 先结束租约已失效（进程被强杀/正常退出）的备份与恢复作业：
            # 未提交清单天然不可见，其独占素材随钉住解除而可回收。
            self._reap_dead_jobs()

            conn = self._new_conn()
            try:
                self._mark(conn, job_id, "running")
                # 在排他锁下取一致快照：此后不再有备份/恢复搬运发布对象。
                self._snapshot_objects(conn)
                visible = {
                    r["sha256"]
                    for r in conn.execute(dbmod.REACHABLE_VISIBLE_SQL).fetchall()
                }
                pinned = {
                    r["sha256"]
                    for r in conn.execute(dbmod.REACHABLE_PINNED_SQL).fetchall()
                }
                reachable = visible | pinned
                all_objects = conn.execute(
                    "SELECT sha256, size FROM objects"
                ).fetchall()
                deleted = 0
                freed = 0
                for row in all_objects:
                    if row["sha256"] in reachable:
                        continue
                    storage.remove_object(self.root, row["sha256"])
                    conn.execute(
                        "DELETE FROM objects WHERE sha256=?", (row["sha256"],)
                    )
                    deleted += 1
                    freed += row["size"]
                # 清扫对象目录里没有数据库登记行的游离文件与 .tmp- 半成品，
                # 保证库内普通文件总长只由“可见文件 + 活作业所需素材”决定。
                storage.purge_unregistered_objects(
                    self.root, self._registered_shas(conn)
                )
                conn.execute("BEGIN IMMEDIATE")
                self._mark(conn, job_id, "committed")
                conn.commit()
            except BaseException:
                self._fail_job(job_id)
                raise
            finally:
                conn.close()
        return GcReport(
            deleted_objects=deleted,
            freed_bytes=freed,
            live_jobs=len(pinned),
            reachable_objects=len(reachable),
        )

    @staticmethod
    def _registered_shas(conn: sqlite3.Connection) -> set[str]:
        return {r["sha256"] for r in conn.execute("SELECT sha256 FROM objects")}

    def _snapshot_objects(self, conn: sqlite3.Connection) -> None:
        """把对象目录里尚未登记的有效载荷补登记为对象。

        正常路径下对象在发布时就已登记；此处兜底处理“发布成功但登记前被
        强退”的极窄窗口，避免把仍被在途钉住的素材误判为游离文件清扫。
        """

        objects_root = os.path.join(self.root, "objects")
        if not os.path.isdir(objects_root):
            return
        for dirpath, _dirnames, filenames in os.walk(objects_root):
            for name in filenames:
                if name.startswith(".tmp-") or len(name) != 64:
                    continue
                try:
                    int(name, 16)
                except ValueError:
                    continue
                if conn.execute(
                    "SELECT 1 FROM objects WHERE sha256=?", (name,)
                ).fetchone():
                    continue
                try:
                    size = os.path.getsize(os.path.join(dirpath, name))
                except OSError:
                    continue
                conn.execute(
                    "INSERT INTO objects(sha256,size,corrupt,created_at)"
                    " VALUES(?,?,0,?)",
                    (name, size, dbmod.now()),
                )

    # ------------------------------------------------------------------ #
    # 崩溃清理：把心跳过期的在途作业按孤儿处理，不留可见半成品
    # ------------------------------------------------------------------ #

    def reap_stale_jobs(self, max_age: float | None = None) -> list[int]:
        """清理心跳过期的在途作业（默认按 ``stale_age``）。

        与 :meth:`garbage_collect` 一致，先按内核租约判定并结束已死作业，
        再按心跳兜底处理（例如租约文件被外部删除的情况）。

        - 备份孤儿：标记失败、解除钉住，未提交清单天然不可见；
        - 恢复孤儿：删除暂存目录，以及带本作业标记的交付目录（半成品）；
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
                reaped.extend(self._finish_jobs(conn, self._dead_job_rows(conn)))
                # 心跳兜底：只处理没有内核租约的作业类型（gc 等）。备份/恢复
                # 的存活状态完全由租约决定——被 SIGSTOP 暂停但进程仍在的
                # 备份即便心跳变旧也绝不能被判死，它仍须按原版本完成。
                rows = conn.execute(
                    "SELECT * FROM jobs WHERE state IN ('accepted','running')"
                    " AND kind IN ('withdraw','gc') AND heartbeat < ? ORDER BY id",
                    (cutoff,),
                ).fetchall()
                known = set(reaped)
                reaped.extend(
                    self._finish_jobs(
                        conn, [r for r in rows if r["id"] not in known]
                    )
                )
                storage.clean_tmp_objects(self.root)
            finally:
                conn.close()
        return reaped

    def _dead_job_rows(self, conn: sqlite3.Connection) -> list[sqlite3.Row]:
        """返回租约已失效（持有进程已退出/被强杀）的在途作业行。

        租约由内核 flock 维护：进程被 ``SIGKILL``/``SIGTERM`` 即释放，
        仍存活（哪怕被 ``SIGSTOP`` 暂停）则不会被回收。
        """

        rows = conn.execute(
            "SELECT * FROM jobs WHERE state IN ('accepted','running')"
            " AND kind IN ('backup','restore') ORDER BY id"
        ).fetchall()
        dead: list[sqlite3.Row] = []
        for row in rows:
            if row["id"] in self._lease_fds:
                continue  # 本进程正在执行该作业，当然仍然存活。
            fd = try_acquire_job_lease(
                job_lease_path(self.root, row["id"])
            )
            if fd is None:
                continue  # 其他存活进程仍持有租约，作业仍在跑。
            release_job_lease(fd)
            dead.append(row)
        return dead

    def _finish_jobs(
        self, conn: sqlite3.Connection, rows: list[sqlite3.Row]
    ) -> list[int]:
        """把给定作业结束为 failed，并清掉其独占的半成品与钉住。"""

        done: list[int] = []
        for row in rows:
            job = self._row_to_job(row)
            if job.kind == "restore":
                stage = f"{job.detail}.snapshelf-stage-{job.id}"
                shutil.rmtree(stage, ignore_errors=True)
                self._remove_owned_dest(job.detail, job.id)
            conn.execute(
                "UPDATE jobs SET state='failed', heartbeat=? WHERE id=?",
                (dbmod.now(), job.id),
            )
            conn.execute("DELETE FROM job_pins WHERE job_id=?", (job.id,))
            done.append(job.id)
        return done

    def _reap_dead_jobs(self) -> list[int]:
        """在回收的排他锁内调用：立即结束租约失效的在途作业。"""

        conn = self._new_conn()
        try:
            return self._finish_jobs(conn, self._dead_job_rows(conn))
        finally:
            conn.close()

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

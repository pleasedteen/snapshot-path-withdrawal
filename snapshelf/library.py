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
from . import delivery, storage
from .errors import (
    InvalidPath,
    LibraryBusy,
    LibraryClosed,
    PayloadCorrupted,
    RestoreConflict,
    SnapShelfError,
)
from .locking import LibraryLock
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

# 恢复暂存目录后缀：``{dest}{_STAGE_SUFFIX}{job_id}``，与目标目录同级，
# 保证最后一次 rename 是同文件系统内的原子操作。
_STAGE_SUFFIX = ".snapshelf-stage-"

# 重开库时的启动清理只做短等待：若另一个进程正持有共享锁搬运（例如搬运
# 被测试/操作员暂停），不应让一次普通 CLI（如 withdraw）在构造库时卡在
# 排他锁上；本轮跳过孤儿清理即可——强杀进程的锁由内核立即释放，下一次
# 重开仍会完成清理。
_STARTUP_REAP_LOCK_TIMEOUT = 0.5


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
            # 启动时排他清理上一个进程残留的孤儿作业与半成品。锁等待刻意很短：
            # 若有活进程正在搬运（持有共享锁），本轮跳过清理，绝不阻塞普通命令。
            try:
                self.reap_stale_jobs(lock_timeout=_STARTUP_REAP_LOCK_TIMEOUT)
            except LibraryBusy:
                pass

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

    def _checkpoint(self, name: str) -> None:
        """协作检查点：生产路径为空操作；交错/强杀验证的 worker 可覆盖它，
        在"暂存完成待发布"或"已发布待提交"处暂停或硬退出，以确定性地制造
        撤回与交付的交错。"""
        return None

    @staticmethod
    def _stage_remove_rel(stage: str, relpath: str) -> None:
        """从暂存目录删除一个已被撤回命中的文件，并清掉变空的父目录；
        绝不删除暂存根目录本身（全部文件都被撤回时仍要发布空目录）。"""
        path = relpath_to_fs(relpath, stage)
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        parent = os.path.dirname(path)
        while parent and parent != os.path.abspath(stage):
            try:
                os.rmdir(parent)
            except OSError:
                break
            parent = os.path.dirname(parent)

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

    def _build_stage(
        self, conn: sqlite3.Connection, job_id: int, stage: str, rows: list[sqlite3.Row]
    ) -> list[str]:
        """按给定清单行构建（或重建）恢复暂存目录，返回交付的相对路径列表。

        暂存树内**不放任何内部标记文件**：作业归属与崩溃对账由库内
        ``meta/restore-receipts/{job_id}.json`` 凭据承担，因此素材即使与
        内部标记同名也按原名交付，不会发生标记覆盖/误删素材。
        """
        if os.path.exists(stage):
            shutil.rmtree(stage)
        os.makedirs(stage)
        relpaths: list[str] = []
        for r in rows:
            src_obj = storage.object_abs_path(self.root, r["sha256"])
            out_path = relpath_to_fs(r["relpath"], stage)
            os.makedirs(os.path.dirname(out_path), exist_ok=True)
            shutil.copyfile(src_obj, out_path)
            relpaths.append(r["relpath"])
            self._heartbeat(conn, job_id)
        return relpaths

    def complete_restore(self, job_id: int) -> RestoreResult:
        """执行已受理恢复的载荷核验、暂存与原子交付。

        撤回/交付的线性化规则（与 :meth:`withdraw` 的 ``BEGIN IMMEDIATE``
        写事务互斥）：

        * 撤回事务先提交 → 发布屏障复核到新墓碑，在改名**之前**把命中路径
          从暂存树剔除。被撤回文件永远不会出现在目标目录，连一瞬间都不会；
          恢复仍以"撤回后的最新可见集"成功交付。
        * 发布屏障（含不覆盖改名与作业提交）先完成 → 之后的撤回只改变库内
          可见性，已交付的成品目录原样保留，重开库也不被清理。

        发布使用 ``renameat2(RENAME_NOREPLACE)``：恢复期间被其他进程/用户
        后来创建的同名目标（哪怕是空目录）不会被覆盖。
        """
        self._require_open()
        job = self._get_job(job_id)
        if job.kind != "restore":
            raise SnapShelfError(f"作业 {job_id} 不是恢复作业")
        if job.terminal:
            raise SnapShelfError(f"恢复作业 {job_id} 已终结（{job.state}）")
        version = job.version
        dest = job.detail
        assert version is not None

        # 快速预检（受理后可能已经过去很久；权威判定在发布屏障内）。
        if os.path.lexists(dest):
            raise RestoreConflict(f"恢复目标已存在: {dest}（恢复只交付到全新目录）")

        stage = f"{dest}{_STAGE_SUFFIX}{job_id}"
        final_relpaths: list[str] = []
        published = False

        with self._lock.shared(self._lock_timeout):
            conn = self._new_conn()
            try:
                self._mark(conn, job_id, "running")
                rows = conn.execute(
                    dbmod.VISIBLE_FILES_SQL, (version,)
                ).fetchall()

                # 钉住本次清单需要的全部对象。
                for r in rows:
                    conn.execute(
                        "INSERT OR IGNORE INTO job_pins(job_id,sha256) VALUES(?,?)",
                        (job_id, r["sha256"]),
                    )

                # 受理后、本次搬运前已确认的撤回（墓碑 seq >= 本恢复作业 id）：
                # 这些路径不进入核验与暂存，直接按最新可见集交付。
                relpaths = [r["relpath"] for r in rows]
                early_conflicts = set(
                    self._has_delivery_conflict(conn, job_id, relpaths)
                )
                candidate_rows = [
                    r for r in rows if r["relpath"] not in early_conflicts
                ]

                # 先核验全部交付候选载荷，任一损坏都在创建输出前抛错。
                corrupted: list[tuple] = []
                for r in candidate_rows:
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

                # 构建暂存目录（对用户不可见为成品；树内无内部标记）。
                final_relpaths = self._build_stage(
                    conn, job_id, stage, candidate_rows
                )

                # 交错验证检查点：此刻暂存已完整、尚未进入发布屏障。测试可
                # 在此暂停（共享锁仍持有），另一进程仍可经正常 CLI 撤回。
                self._checkpoint("restore_after_stage")

                # 发布屏障：一个 IMMEDIATE 写事务把"撤回边界复核 → 目标占用
                # 复核 → 凭据落盘 → 原子不覆盖发布 → 作业终结"串成线性化点。
                # withdraw 同样使用 BEGIN IMMEDIATE，故两者不可能交错于
                # "复核之后、改名之前"。
                barrier = self._new_conn()
                try:
                    barrier.execute("BEGIN IMMEDIATE")

                    new_conflicts = self._has_delivery_conflict(
                        barrier, job_id, final_relpaths
                    )
                    if new_conflicts:
                        # 撤回先于屏障确认：发布前剔除，目标中永不出现该路径。
                        conflict_set = set(new_conflicts)
                        for rel in new_conflicts:
                            self._stage_remove_rel(stage, rel)
                        final_relpaths = [
                            p for p in final_relpaths if p not in conflict_set
                        ]

                    if os.path.lexists(dest):
                        barrier.rollback()
                        raise RestoreConflict(
                            f"恢复目标在交付前已存在（可能被其他进程创建，"
                            f"含空目录），不予覆盖: {dest}"
                        )

                    # 交付凭据写在库内 meta，不在成品树中；强杀于发布后、
                    # 提交前时，重开库可据此识别并保留成品。
                    by_rel = {r["relpath"]: r for r in candidate_rows}
                    receipt_files = []
                    for rel in final_relpaths:
                        r = by_rel[rel]
                        receipt_files.append(
                            {
                                "relpath": rel,
                                "sha256": r["sha256"],
                                "size": r["size"],
                            }
                        )
                    delivery.write_receipt(
                        self.root,
                        job_id,
                        {
                            "job_id": job_id,
                            "kind": "restore",
                            "dest": dest,
                            "version": version,
                            "file_count": len(final_relpaths),
                            "files": receipt_files,
                            "created_at": dbmod.now(),
                        },
                    )

                    # 原子、不覆盖发布（renameat2 NOREPLACE；空目标也 EEXIST）。
                    try:
                        delivery.atomic_publish_directory(stage, dest)
                    except FileExistsError as exc:
                        barrier.rollback()
                        raise RestoreConflict(
                            f"恢复目标在发布瞬间已存在，未覆盖: {dest}"
                        ) from exc
                    published = True

                    # 交错/强杀检查点：成品已原子落盘，作业尚未提交。
                    # 覆盖该钩子的验证 worker 可在此 os._exit 模拟 SIGKILL。
                    self._checkpoint("restore_after_publish")

                    barrier.execute(
                        "UPDATE jobs SET state='committed', heartbeat=? WHERE id=?",
                        (dbmod.now(), job_id),
                    )
                    barrier.execute(
                        "DELETE FROM job_pins WHERE job_id=?", (job_id,)
                    )
                    barrier.commit()
                finally:
                    barrier.close()

                # 正常提交后凭据已完成使命；删除失败也无妨（reap 只处理
                # 非终结作业，残留凭据不会影响任何已交付成品）。
                delivery.remove_receipt(self.root, job_id)
            except BaseException:
                # 发布未成功：stage 是本作业自己的暂存，清理安全。
                shutil.rmtree(stage, ignore_errors=True)
                if not published:
                    # dest 只有在 rename 成功后才可能是本作业的成品；
                    # 未发布时 dest 若存在必属用户/其他进程，绝不删除。
                    delivery.remove_receipt(self.root, job_id)
                self._fail_job(job_id)
                raise
            finally:
                conn.close()

        # 报告文件数以成品目录实际普通文件数为准，保证"报告与实际一致"
        # （素材与内部标记同名等任何情况都不会多报/少报）。
        actual_files = delivery.count_regular_files(dest)
        return RestoreResult(
            job=self._get_job(job_id),
            version=version,
            target=dest,
            delivered_files=actual_files,
        )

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
            conn = self._new_conn()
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

    # ------------------------------------------------------------------ #
    # 崩溃清理：把心跳过期的在途作业按孤儿处理
    # ------------------------------------------------------------------ #

    def reap_stale_jobs(
        self,
        max_age: float | None = None,
        *,
        lock_timeout: float | None = None,
    ) -> list[int]:
        """清理心跳过期的在途作业（默认按 ``stale_age``）。

        对恢复孤儿区分两种现场（凭库内交付凭据
        ``meta/restore-receipts/{job_id}.json`` + 成品目录对账）：

        - **已交付**（发布改名已完成、作业尚未提交即被强杀）：凭据与目录
          内容（路径/尺寸/SHA-256）一致 → 把作业对账为 ``committed``、解除
          钉住，**保留成品目录**，作业状态与目录内容一致；
        - **未交付**：删除本次暂存目录与凭据，作业标记 ``failed``。目标
          ``detail`` 若已存在，只可能是用户/其他进程后来创建的同名目录
          （发布走 NOREPLACE，本作业未成功改名就不会拥有它），**一律保留**。

        备份/撤回/回收孤儿：标记失败、解除钉住（未提交清单天然不可见）；
        最后清理未完成的对象临时文件。清理持排他锁，与一切搬运互斥；
        ``lock_timeout`` 可缩短（启动清理用），抢不到锁时抛
        :class:`LibraryBusy`，由调用方决定是否跳过本轮。

        返回所有被处理的孤儿作业 id（含对账为已交付者）。
        """
        self._require_open()
        if max_age is None:
            max_age = self.stale_age
        if lock_timeout is None:
            lock_timeout = self._lock_timeout
        cutoff = time.time() - max_age
        processed: list[int] = []

        with self._lock.exclusive(lock_timeout):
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
                        self._recover_stale_restore(conn, job)
                    else:
                        conn.execute(
                            "UPDATE jobs SET state='failed', heartbeat=? WHERE id=?",
                            (dbmod.now(), job.id),
                        )
                        conn.execute(
                            "DELETE FROM job_pins WHERE job_id=?", (job.id,)
                        )
                    processed.append(job.id)
                storage.clean_tmp_objects(self.root)
                delivery.clean_tmp_receipts(self.root)
            finally:
                conn.close()
        return processed

    def _recover_stale_restore(
        self, conn: sqlite3.Connection, job: Job
    ) -> str:
        """处理一个过期恢复作业的现场，返回 ``'committed'`` 或 ``'failed'``。"""
        dest = job.detail
        stage = f"{dest}{_STAGE_SUFFIX}{job.id}"
        receipt = delivery.read_receipt(self.root, job.id)

        delivered = False
        if receipt is not None and os.path.isdir(dest):
            ok, _problems = delivery.verify_receipt(dest, receipt)
            delivered = ok

        if delivered:
            # 成品已完整发布且与凭据一致：识别为已交付，保留目录与内容，
            # 把作业结果（状态）与目录实际内容对齐。
            shutil.rmtree(stage, ignore_errors=True)  # 正常发布后 stage 已改名消失
            delivery.remove_receipt(self.root, job.id)
            conn.execute(
                "UPDATE jobs SET state='committed', heartbeat=? WHERE id=?",
                (dbmod.now(), job.id),
            )
            conn.execute(
                "DELETE FROM job_pins WHERE job_id=?", (job.id,)
            )
            return "committed"

        # 未交付：只清理"本次暂存"和本作业凭据。dest 不在此删除——
        # 它可能是强杀后用户创建的同名目录（哪怕为空），必须保留。
        shutil.rmtree(stage, ignore_errors=True)
        delivery.remove_receipt(self.root, job.id)
        conn.execute(
            "UPDATE jobs SET state='failed', heartbeat=? WHERE id=?",
            (dbmod.now(), job.id),
        )
        conn.execute(
            "DELETE FROM job_pins WHERE job_id=?", (job.id,)
        )
        return "failed"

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

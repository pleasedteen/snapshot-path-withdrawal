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
                    # 正常备份即损坏自愈入口：核验正式对象的实际字节。
                    # 已存在且完好 -> 去重保留（同内容只有一份正式载荷）；
                    # 缺失 / 已登记损坏 / 未上报的字节损坏 -> 用本次完好源
                    # 文件经临时文件 + 原子 replace 修好，引用同一哈希的历史
                    # 版本随即恢复可用。版本号与撤回边界沿用既有规则。
                    storage.publish_object(self.root, abs_path, sha, size)
                    conn.execute(
                        "INSERT INTO objects(sha256,size,corrupt,corrupt_reason,"
                        "corrupt_at,created_at) VALUES(?,?,0,'',NULL,?)"
                        " ON CONFLICT(sha256) DO UPDATE SET"
                        " corrupt=0, corrupt_reason='', corrupt_at=NULL,"
                        " size=excluded.size",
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

    def _record_object_corruption(
        self,
        conn: sqlite3.Connection,
        sha256_hex: str,
        expected_size: int,
        reason: str,
    ) -> bool:
        """把一次实测到的载荷损坏登记进 ``objects``。

        关键的迟到裁决防护：恢复可能在核验时读到坏副本后被暂停（或调度
        延迟），而在此期间另一个进程已用同内容完好素材走完正常备份、把
        正式对象原子替换修复。登记前必须重新核验当前正式字节：

        - 当前仍坏 -> 写入 ``corrupt=1`` 与原因，返回 ``True``；
        - 当前已完好 -> 说明本次读到的是旧坏副本，绝不把已修复对象重新
          标坏，反而把库内裁决校正为完好，返回 ``False``。

        这样迟到的坏结果最多让本次恢复失败，不会污染后续恢复。
        """

        current_reason = storage.verify_object(self.root, sha256_hex, expected_size)
        ts = dbmod.now()
        if current_reason is None:
            conn.execute(
                "UPDATE objects SET corrupt=0, corrupt_reason='', corrupt_at=? "
                "WHERE sha256=?",
                (ts, sha256_hex),
            )
            return False
        conn.execute(
            "INSERT INTO objects(sha256,size,corrupt,corrupt_reason,corrupt_at,"
            "created_at) VALUES(?,?,1,?,?,?)"
            " ON CONFLICT(sha256) DO UPDATE SET corrupt=1,"
            " corrupt_reason=excluded.corrupt_reason,"
            " corrupt_at=excluded.corrupt_at",
            (sha256_hex, expected_size, current_reason or reason, ts, ts),
        )
        return True

    def _build_stage(
        self, conn: sqlite3.Connection, job_id: int, version: int, stage: str
    ) -> list[tuple[str, str, int]]:
        """按当前可见集构建（或重建）恢复暂存目录。

        复制后逐个核验暂存副本的实际字节（SHA-256 + 尺寸与清单一致），
        保证"交付前核验实际字节"；返回 ``(relpath, sha256, size)`` 列表。
        """
        if os.path.exists(stage):
            shutil.rmtree(stage)
        os.makedirs(stage)
        with open(
            os.path.join(stage, f"{_MARKER_PREFIX}{job_id}"), "w", encoding="utf-8"
        ) as fh:
            fh.write(str(job_id))
        rows = conn.execute(dbmod.VISIBLE_FILES_SQL, (version,)).fetchall()
        entries: list[tuple[str, str, int]] = []
        for r in rows:
            src_obj = storage.object_abs_path(self.root, r["sha256"])
            out_path = relpath_to_fs(r["relpath"], stage)
            os.makedirs(os.path.dirname(out_path), exist_ok=True)
            shutil.copyfile(src_obj, out_path)
            # 交付前核验实际字节：暂存副本必须与清单登记的哈希/尺寸一致。
            actual_sha, actual_size = storage.hash_file(out_path)
            if actual_sha != r["sha256"] or actual_size != r["size"]:
                raise PayloadCorrupted(
                    f"版本 {version} 恢复暂存文件字节核验失败，未发布任何目录: "
                    f"{r['relpath']}",
                    [
                        (
                            r["relpath"],
                            version,
                            r["sha256"],
                            f"暂存副本核验不符（期望 {r['size']}B/"
                            f"{r['sha256'][:12]}…，实际 {actual_size}B/"
                            f"{actual_sha[:12]}…）",
                        )
                    ],
                )
            entries.append((r["relpath"], r["sha256"], r["size"]))
            self._heartbeat(conn, job_id)
        return entries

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

                # 2) 核验全部所需载荷，任一损坏都不创建任何交付内容。
                #    库内已裁决损坏的对象直接按登记原因拒绝——重开库后也
                #    不会再打开/读取坏载荷；只有未登记的对象才真实读字节。
                needed_shas = list({r["sha256"] for r in rows})
                verdicts: dict[str, sqlite3.Row] = {}
                for i in range(0, len(needed_shas), 500):
                    batch = needed_shas[i : i + 500]
                    placeholders = dbmod.placeholders(len(batch))
                    for vr in conn.execute(
                        "SELECT sha256, corrupt, corrupt_reason FROM objects"
                        f" WHERE sha256 IN ({placeholders})",
                        batch,
                    ):
                        verdicts[vr["sha256"]] = vr

                corrupted: list[tuple] = []
                for r in rows:
                    verdict = verdicts.get(r["sha256"])
                    if verdict is not None and verdict["corrupt"]:
                        why = (
                            verdict["corrupt_reason"]
                            or "库内已登记该载荷损坏（重开后直接拒绝，未读取坏载荷）"
                        )
                        corrupted.append(
                            (r["relpath"], version, r["sha256"], why)
                        )
                        continue
                    reason = storage.verify_object(
                        self.root, r["sha256"], r["size"]
                    )
                    if reason is None:
                        continue
                    # 实测损坏：登记前复核当前字节，挡住"旧读取 + 迟到裁决"
                    # 覆盖先行完成的正常备份修复。
                    still_bad = self._record_object_corruption(
                        conn, r["sha256"], r["size"], reason
                    )
                    if still_bad:
                        recorded = conn.execute(
                            "SELECT corrupt_reason FROM objects WHERE sha256=?",
                            (r["sha256"],),
                        ).fetchone()
                        why = (
                            recorded["corrupt_reason"]
                            if recorded is not None and recorded["corrupt_reason"]
                            else reason
                        )
                    else:
                        why = (
                            f"{reason}；但登记前复核发现该对象已被同内容完好"
                            "备份修复，本次为读到旧坏副本的迟到结果，未写入损坏标记"
                        )
                    corrupted.append(
                        (r["relpath"], version, r["sha256"], why)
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

                # 3) 构建暂存目录并逐个核验副本实际字节（对用户不可见为成品）。
                entries = self._build_stage(conn, job_id, version, stage)
                relpaths = [item[0] for item in entries]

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
                    entries = self._build_stage(conn, job_id, version, stage)
                    relpaths = [item[0] for item in entries]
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
            delivered_files=len(entries),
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
    # 崩溃清理：把心跳过期的在途作业按孤儿处理，不留可见半成品
    # ------------------------------------------------------------------ #

    def reap_stale_jobs(self, max_age: float | None = None) -> list[int]:
        """清理心跳过期的在途作业（默认按 ``stale_age``）。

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
                    conn.execute(
                        "UPDATE jobs SET state='failed', heartbeat=? WHERE id=?",
                        (dbmod.now(), job.id),
                    )
                    conn.execute(
                        "DELETE FROM job_pins WHERE job_id=?", (job.id,)
                    )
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

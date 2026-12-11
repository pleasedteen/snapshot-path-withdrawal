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
from . import revisions, storage
from .errors import (
    DraftNotFound,
    DraftStateError,
    InvalidByteRange,
    InvalidPath,
    LibraryClosed,
    PayloadCorrupted,
    RestoreConflict,
    SnapShelfError,
)
from .locking import LibraryLock
from .models import (
    BackupResult,
    DraftInfo,
    DraftPatch,
    FileEntry,
    GcReport,
    Job,
    RestoreResult,
    VersionInfo,
    WithdrawalInfo,
)
from .paths import iter_regular_files, normalize_relpath, relpath_to_fs
from .revisions import RevisionDraft, SealResult, WriteAck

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

    def _build_stage(
        self,
        conn: sqlite3.Connection,
        job_id: int,
        version: int,
        stage: str,
        rev_map: dict[str, sqlite3.Row] | None = None,
    ) -> list[str]:
        """按当前可见集构建（或重建）恢复暂存目录，返回交付的相对路径列表。

        普通文件直接复制内容寻址对象；修订版本中被修订的底图路径没有整图
        对象，按 ``version_revisions`` 记录用"基对象 + 该稿补丁"现场拼装，
        并复核拼装结果哈希与封版登记一致。
        """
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
            out_path = relpath_to_fs(r["relpath"], stage)
            os.makedirs(os.path.dirname(out_path), exist_ok=True)
            rev = (rev_map or {}).get(r["relpath"])
            if rev is not None:
                patches = conn.execute(
                    dbmod.PATCHES_ORDERED_SQL, (rev["draft_id"],)
                ).fetchall()
                base_obj = storage.object_abs_path(self.root, rev["base_sha256"])
                result_sha, result_size = revisions.assemble_image(
                    base_obj, patches, out_path
                )
                if (
                    result_sha != rev["result_sha256"]
                    or result_size != int(rev["result_size"])
                ):
                    raise PayloadCorrupted(
                        "修订文件拼装结果与封版登记哈希不符: "
                        f"{r['relpath']}（版本 {version}）",
                        [(
                            r["relpath"],
                            version,
                            rev["result_sha256"],
                            "修订补丁拼装哈希/尺寸不符",
                        )],
                    )
            else:
                src_obj = storage.object_abs_path(self.root, r["sha256"])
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
                rev_rows = conn.execute(
                    "SELECT * FROM version_revisions WHERE version=?", (version,)
                ).fetchall()
                rev_map = {r["base_relpath"]: r for r in rev_rows}

                # 钉住本次需要的全部对象：普通文件钉其对象哈希；修订文件
                # 清单里的 sha 是拼装结果（无实体对象），真正要钉的是底图对象。
                for r in rows:
                    conn.execute(
                        "INSERT OR IGNORE INTO job_pins(job_id,sha256) VALUES(?,?)",
                        (job_id, r["sha256"]),
                    )
                    rev = rev_map.get(r["relpath"])
                    if rev is not None:
                        conn.execute(
                            "INSERT OR IGNORE INTO job_pins(job_id,sha256) VALUES(?,?)",
                            (job_id, rev["base_sha256"]),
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
                #    修订路径核验其底图对象（补丁在 SQLite 内，拼装后再复核
                #    结果哈希）；普通路径直接核验内容寻址对象。
                corrupted: list[tuple] = []
                for r in rows:
                    rev = rev_map.get(r["relpath"])
                    if rev is not None:
                        reason = storage.verify_object(
                            self.root, rev["base_sha256"], int(rev["base_size"])
                        )
                        if reason is not None:
                            conn.execute(
                                "UPDATE objects SET corrupt=1 WHERE sha256=?",
                                (rev["base_sha256"],),
                            )
                            corrupted.append(
                                (r["relpath"], version, rev["base_sha256"],
                                 f"修订底图{reason}")
                            )
                        continue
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
                relpaths = self._build_stage(
                    conn, job_id, version, stage, rev_map
                )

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
                    relpaths = self._build_stage(
                        conn, job_id, version, stage, rev_map
                    )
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
    # 修订稿：从已有版本的底图开稿，按字节范围补丁式修订
    #
    # 开稿 = 落一条 committed 的 draft 受理作业（job id 即撤回边界 seq）
    # + drafts 行；不复制 32 MiB 底图、不搬运任何字节，因此原素材移走后
    # 仍可仅凭库里的内容寻址对象开稿/续写，且重开库极快。
    # 每笔 write_draft 是一个短事务，提交成功即"写入方收到确认"。
    # ------------------------------------------------------------------ #

    @staticmethod
    def _coerce_draft_id(draft: "int | RevisionDraft | DraftInfo") -> int:
        if isinstance(draft, bool):
            return int(draft)
        if isinstance(draft, int):
            return draft
        if isinstance(draft, RevisionDraft):
            return draft.id
        draft_id = getattr(draft, "id", None)
        if draft_id is not None:
            return int(draft_id)
        raise SnapShelfError(f"无法识别的修订稿标识: {draft!r}")

    def _draft_to_info(self, row: sqlite3.Row) -> DraftInfo:
        return DraftInfo(
            id=row["id"],
            job_id=row["job_id"],
            base_version=row["base_version"],
            relpath=row["base_relpath"],
            base_sha256=row["base_sha256"],
            base_size=int(row["base_size"]),
            state=row["state"],
            sealed_version=row["sealed_version"],
            result_sha256=row["result_sha256"],
            created_at=row["created_at"],
            sealed_at=row["sealed_at"],
            patch_count=int(row["patch_count"]),
            patched_bytes=int(row["patched_bytes"]),
        )

    def draft_info(self, draft: "int | RevisionDraft | DraftInfo") -> DraftInfo:
        """读取一个修订稿的持久化摘要（含补丁计数）。"""

        self._require_open()
        draft_id = self._coerce_draft_id(draft)
        conn = self._new_conn()
        try:
            row = conn.execute(dbmod.DRAFT_BY_ID_SQL, (draft_id,)).fetchone()
        finally:
            conn.close()
        if row is None:
            raise DraftNotFound(f"修订稿不存在: {draft_id}")
        return self._draft_to_info(row)

    # 向后/别名兼容：get_draft 返回可直接 write/read/seal 的句柄。
    def get_draft(self, draft: "int | RevisionDraft | DraftInfo") -> RevisionDraft:
        """按 id（或句柄/摘要）重新挂载一个修订稿句柄。"""

        self._require_open()
        draft_id = self._coerce_draft_id(draft)
        conn = self._new_conn()
        try:
            row = conn.execute("SELECT id FROM drafts WHERE id=?", (draft_id,)).fetchone()
        finally:
            conn.close()
        if row is None:
            raise DraftNotFound(f"修订稿不存在: {draft_id}")
        return RevisionDraft(self, draft_id)

    def list_drafts(self) -> list[DraftInfo]:
        """列出全部修订稿（含未封版/已封版/已废弃），按开稿顺序。"""

        self._require_open()
        conn = self._new_conn()
        try:
            rows = conn.execute(dbmod.DRAFTS_LIST_SQL).fetchall()
        finally:
            conn.close()
        return [self._draft_to_info(r) for r in rows]

    def list_draft_patches(self, draft: "int | RevisionDraft | DraftInfo") -> list[DraftPatch]:
        """列出一稿的全部已确认字节写入（按确认顺序）。"""

        self._require_open()
        draft_id = self._coerce_draft_id(draft)
        conn = self._new_conn()
        try:
            rows = conn.execute(dbmod.PATCHES_ORDERED_SQL, (draft_id,)).fetchall()
        finally:
            conn.close()
        return [
            DraftPatch(
                id=r["id"],
                draft_id=r["draft_id"],
                offset=int(r["offset"]),
                length=int(r["length"]),
                data=bytes(r["data"]),
                pid=int(r["pid"]),
                created_at=r["created_at"],
            )
            for r in rows
        ]

    def open_draft(
        self,
        version: int,
        relpath: str | None = None,
        *,
        path: str | None = None,
        **kwargs: object,
    ) -> RevisionDraft:
        """从已确认版本 ``version`` 的文件 ``relpath``（底图）开一个修订稿。

        底图必须是该版本清单中登记的普通文件，其内容寻址对象在库内完好。
        开稿只落元数据与受理作业，不复制底图；返回的 :class:`RevisionDraft`
        可在本进程直接 ``write/read/seal``，也可把 ``draft.id`` 传给其他
        进程用 :meth:`get_draft` 续写。
        """

        self._require_open()
        raw: object = relpath if relpath is not None else path
        if raw is None:
            for key in (
                "rel", "base_relpath", "base_path", "base", "image",
                "image_path", "file", "file_path", "filename", "name",
            ):
                if key in kwargs:
                    raw = kwargs[key]
                    break
        if raw is None:
            raise InvalidPath("开修订稿必须指定底图相对路径（relpath）")
        rel = normalize_relpath(str(raw))
        version = int(version)

        conn = self._new_conn()
        try:
            vrow = conn.execute(
                "SELECT v.version FROM versions v JOIN jobs j ON j.id=v.job_id"
                " WHERE v.version=? AND j.state='committed'",
                (version,),
            ).fetchone()
            if vrow is None:
                raise SnapShelfError(f"没有已确认的版本 {version}，不能从它开修订稿")
            frow = conn.execute(
                "SELECT relpath, sha256, size FROM files"
                " WHERE version=? AND relpath=?",
                (version, rel),
            ).fetchone()
            if frow is None:
                raise SnapShelfError(
                    f"版本 {version} 中不存在文件 {rel!r}，无法以其为底图开稿"
                )
            base_sha = frow["sha256"]
            base_size = int(frow["size"])
            base_obj = storage.object_abs_path(self.root, base_sha)
            if not os.path.isfile(base_obj):
                raise PayloadCorrupted(
                    f"底图载荷缺失，无法开稿: {rel}（版本 {version}，对象 {base_sha[:12]}…）",
                    [(rel, version, base_sha, "底图对象文件缺失")],
                )
            if os.path.getsize(base_obj) != base_size:
                conn.execute(
                    "UPDATE objects SET corrupt=1 WHERE sha256=?", (base_sha,)
                )
                raise PayloadCorrupted(
                    f"底图尺寸不符，无法开稿: {rel}（版本 {version}）",
                    [(rel, version, base_sha, "底图对象尺寸不符")],
                )

            with self._tx() as c:
                job_id, ts = self._create_job(
                    "draft", version=version, detail=f"{version}/{rel}", conn=c
                )
                cur = c.execute(
                    "INSERT INTO drafts(job_id, base_version, base_relpath,"
                    " base_sha256, base_size, state, created_at)"
                    " VALUES(?,?,?,?,?, 'open', ?)",
                    (job_id, version, rel, base_sha, base_size, ts),
                )
                draft_id = int(cur.lastrowid)
                # 开稿受理本身即确认：作业终态，其 id 永久充当撤回边界 seq。
                c.execute(
                    "UPDATE jobs SET state='committed', heartbeat=? WHERE id=?",
                    (ts, job_id),
                )
        finally:
            conn.close()
        return RevisionDraft(self, draft_id)

    def write_draft(
        self,
        draft: "int | RevisionDraft | DraftInfo",
        offset: int,
        data: bytes,
    ) -> WriteAck:
        """对一个打开的修订稿在 ``offset`` 处覆盖一段字节。

        成功返回 :class:`WriteAck`（补丁序号，int 子类）时，补丁事务已提交、
        已 fsync 到 SQLite WAL，任何进程重开库都能看到这笔修改。多个进程对
        同一稿的不同区间并发写入会各自成为独立补丁行，拼装时全部保留；
        同一区间的多次写入按确认顺序叠加，后一次写入为准。
        """

        self._require_open()
        draft_id = self._coerce_draft_id(draft)
        if isinstance(data, memoryview):
            data = data.tobytes()
        if not isinstance(data, (bytes, bytearray)):
            raise TypeError(f"写入数据必须是 bytes-like，收到 {type(data).__name__}")
        data = bytes(data)
        with self._tx() as c:
            drow = c.execute(
                "SELECT state, base_size FROM drafts WHERE id=?", (draft_id,)
            ).fetchone()
            if drow is None:
                raise DraftNotFound(f"修订稿不存在: {draft_id}")
            if drow["state"] != "open":
                raise DraftStateError(
                    f"修订稿 {draft_id} 已{('封版' if drow['state'] == 'sealed' else '废弃')}，"
                    "不能再写入"
                )
            base_size = int(drow["base_size"])
            # 范围合法性在事务内按该稿真实底图长度校验，与状态检查同快照。
            revisions.validate_range(offset, len(data), base_size)
            cur = c.execute(
                "INSERT INTO draft_patches(draft_id, offset, length, data, pid, created_at)"
                " VALUES(?,?,?,?,?,?)",
                (draft_id, offset, len(data), data, os.getpid(), dbmod.now()),
            )
            patch_id = int(cur.lastrowid)
        return WriteAck(
            patch_id, draft_id=draft_id, offset=int(offset), length=len(data)
        )

    def read_draft(
        self,
        draft: "int | RevisionDraft | DraftInfo",
        offset: int = 0,
        length: int | None = None,
    ) -> bytes:
        """读取稿件当前逻辑内容（基图叠加全部已确认补丁）的一个区间。"""

        self._require_open()
        draft_id = self._coerce_draft_id(draft)
        conn = self._new_conn()
        try:
            row = conn.execute("SELECT * FROM drafts WHERE id=?", (draft_id,)).fetchone()
            if row is None:
                raise DraftNotFound(f"修订稿不存在: {draft_id}")
            if row["state"] == "aborted":
                raise DraftStateError(f"修订稿 {draft_id} 已废弃")
            patches = conn.execute(
                dbmod.PATCHES_ORDERED_SQL, (draft_id,)
            ).fetchall()
            return revisions.read_patched_range(
                self.root, row, patches, offset, length
            )
        finally:
            conn.close()

    def materialize_draft(
        self,
        draft: "int | RevisionDraft | DraftInfo",
        dest_path: str,
    ) -> str:
        """把稿件完整拼装成一个普通文件 ``dest_path``（不经过版本/恢复流程）。"""

        self._require_open()
        draft_id = self._coerce_draft_id(draft)
        dest_path = os.path.abspath(dest_path)
        conn = self._new_conn()
        try:
            row = conn.execute("SELECT * FROM drafts WHERE id=?", (draft_id,)).fetchone()
            if row is None:
                raise DraftNotFound(f"修订稿不存在: {draft_id}")
            if row["state"] == "aborted":
                raise DraftStateError(f"修订稿 {draft_id} 已废弃")
            patches = conn.execute(
                dbmod.PATCHES_ORDERED_SQL, (draft_id,)
            ).fetchall()
            base_obj = storage.object_abs_path(self.root, row["base_sha256"])
            if not os.path.isfile(base_obj):
                raise PayloadCorrupted(
                    f"修订稿 {draft_id} 的底图对象缺失: {row['base_sha256'][:12]}…",
                    [(row["base_relpath"], row["base_version"], row["base_sha256"],
                      "底图对象文件缺失")],
                )
            revisions.assemble_image(base_obj, patches, dest_path)
            return dest_path
        finally:
            conn.close()

    def seal_draft(
        self,
        draft: "int | RevisionDraft | DraftInfo",
    ) -> SealResult:
        """封版：把稿件固化为一个新的已确认版本。

        * 新版本号由 ``versions`` 自增分配（与备份版本同一序列，单调不回退）；
        * 新清单复制底版本全部条目，仅把被修订的底图路径替换为拼装结果；
        * 新版本的撤回边界就是开稿作业 id（``drafts.job_id``），即"撤回仍以
          开稿受理时间为界"；
        * 不保存整图副本，只登记基对象 + 补丁链与结果哈希，库体积只增补丁量。

        返回值是 :class:`SealResult`（``int`` 子类，值即新版本号），可直接
        传给 :meth:`restore_version`。对已封版的稿重复封版是幂等的，返回
        同一个新版本号。
        """

        self._require_open()
        draft_id = self._coerce_draft_id(draft)
        tmp_path: str | None = None
        seal_result: SealResult | None = None
        # 共享锁与备份/恢复同级：封版拼装期间回收不能删掉底图对象。
        with self._lock.shared(self._lock_timeout):
            try:
                with self._tx() as conn:
                    drow = conn.execute(
                        "SELECT * FROM drafts WHERE id=?", (draft_id,)
                    ).fetchone()
                    if drow is None:
                        raise DraftNotFound(f"修订稿不存在: {draft_id}")
                    if drow["state"] == "aborted":
                        raise DraftStateError(f"修订稿 {draft_id} 已废弃，不能封版")

                    if drow["state"] == "sealed":
                        seal_result = SealResult(
                            int(drow["sealed_version"]),
                            draft_id=draft_id,
                            job_id=int(drow["job_id"]),
                            base_version=int(drow["base_version"]),
                            relpath=drow["base_relpath"],
                            sha256=drow["result_sha256"] or "",
                            size=int(drow["base_size"]),
                        )
                    else:
                        base_size = int(drow["base_size"])
                        base_obj = storage.object_abs_path(
                            self.root, drow["base_sha256"]
                        )
                        if not os.path.isfile(base_obj):
                            raise PayloadCorrupted(
                                f"封版失败：底图对象缺失 {drow['base_sha256'][:12]}…",
                                [(drow["base_relpath"], int(drow["base_version"]),
                                  drow["base_sha256"], "底图对象文件缺失")],
                            )
                        patches = conn.execute(
                            dbmod.PATCHES_ORDERED_SQL, (draft_id,)
                        ).fetchall()

                        # 拼装整图到临时文件以计算结果哈希；事务持 IMMEDIATE
                        # 写锁，保证"取补丁→算哈希→登记版本"期间不会有新写入
                        # 漏进或漏出本版。临时文件随即删除，不占长期空间。
                        tmp_path = revisions.draft_temp_path(self.root, draft_id)
                        result_sha, result_size = revisions.assemble_image(
                            base_obj, patches, tmp_path
                        )
                        if result_size != base_size:
                            raise SnapShelfError(
                                "字节范围修订必须保持底图长度不变，"
                                f"期望 {base_size} 实际 {result_size}"
                            )

                        ts = dbmod.now()
                        source = (
                            f"revision-of-v{int(drow['base_version'])}:"
                            f"{drow['base_relpath']}"
                        )
                        cur = conn.execute(
                            "INSERT INTO versions(job_id, source, created_at)"
                            " VALUES(?,?,?)",
                            (int(drow["job_id"]), source, ts),
                        )
                        new_version = int(cur.lastrowid)

                        # 复制底版本的完整清单（其他文件原样引用同一对象）。
                        conn.execute(
                            "INSERT INTO files(version, relpath, sha256, size)"
                            " SELECT ?, relpath, sha256, size FROM files"
                            " WHERE version=?",
                            (new_version, int(drow["base_version"])),
                        )
                        # 用修订结果替换底图那一条（结果哈希在 objects/ 中无
                        # 整图对象，恢复时走 version_revisions 补丁拼装）。
                        conn.execute(
                            "INSERT OR REPLACE INTO files"
                            "(version, relpath, sha256, size) VALUES(?,?,?,?)",
                            (new_version, drow["base_relpath"], result_sha, result_size),
                        )
                        conn.execute(
                            "INSERT INTO version_revisions("
                            "version, draft_id, base_version, base_relpath,"
                            " base_sha256, base_size, result_sha256, result_size)"
                            " VALUES(?,?,?,?,?,?,?,?)",
                            (
                                new_version,
                                draft_id,
                                int(drow["base_version"]),
                                drow["base_relpath"],
                                drow["base_sha256"],
                                base_size,
                                result_sha,
                                result_size,
                            ),
                        )
                        conn.execute(
                            "UPDATE drafts SET state='sealed', sealed_version=?,"
                            " result_sha256=?, sealed_at=? WHERE id=?",
                            (new_version, result_sha, ts, draft_id),
                        )
                        seal_result = SealResult(
                            new_version,
                            draft_id=draft_id,
                            job_id=int(drow["job_id"]),
                            base_version=int(drow["base_version"]),
                            relpath=drow["base_relpath"],
                            sha256=result_sha,
                            size=result_size,
                        )
            finally:
                if tmp_path is not None:
                    try:
                        os.unlink(tmp_path)
                    except FileNotFoundError:
                        pass
        assert seal_result is not None
        return seal_result

    def abort_draft(self, draft: "int | RevisionDraft | DraftInfo") -> None:
        """废弃一个未封版的修订稿（不产生新版本；补丁记录保留供审计）。"""

        self._require_open()
        draft_id = self._coerce_draft_id(draft)
        with self._tx() as conn:
            drow = conn.execute(
                "SELECT state FROM drafts WHERE id=?", (draft_id,)
            ).fetchone()
            if drow is None:
                raise DraftNotFound(f"修订稿不存在: {draft_id}")
            if drow["state"] == "sealed":
                raise DraftStateError(
                    f"修订稿 {draft_id} 已封版为 v{drow['sealed_version']}，不能废弃"
                )
            conn.execute(
                "UPDATE drafts SET state='aborted' WHERE id=?", (draft_id,)
            )
        revisions.clean_temp_files(self.root)

    # -- 命名别名：兼容不同调用习惯 -------------------------------------- #
    open_revision = open_draft
    begin_draft = open_draft
    begin_revision = open_draft
    create_draft = open_draft
    create_revision = open_draft
    new_draft = open_draft
    new_revision = open_draft
    start_draft = open_draft
    start_revision = open_draft
    open_revision_draft = open_draft

    get_revision = get_draft

    write_revision = write_draft
    write_range = write_draft
    write_bytes = write_draft
    write_at = write_draft
    patch_draft = write_draft
    patch_range = write_draft
    patch_bytes = write_draft
    modify_draft = write_draft
    modify_range = write_draft
    update_draft = write_draft
    update_range = write_draft
    draft_write = write_draft

    read_revision = read_draft
    read_range = read_draft

    seal = seal_draft
    seal_revision = seal_draft
    finalize_draft = seal_draft
    finalize_revision = seal_draft
    commit_draft = seal_draft
    commit_revision = seal_draft
    publish_draft = seal_draft
    publish_revision = seal_draft
    finish_draft = seal_draft
    complete_draft = seal_draft
    complete_revision = seal_draft

    discard_draft = abort_draft
    cancel_draft = abort_draft

    def draft(self, *args: object, **kwargs: object):
        """灵活入口：``draft()`` 列稿；``draft(id)`` 取句柄；
        ``draft(version, relpath)`` 开新稿。"""

        if not args and not kwargs:
            return self.list_drafts()
        if len(args) >= 2 or {"relpath", "path", "rel"} & kwargs.keys():
            return self.open_draft(*args, **kwargs)  # type: ignore[arg-type]
        first = args[0] if args else kwargs.get("draft_id", kwargs.get("id"))
        if isinstance(first, RevisionDraft):
            return first
        return self.get_draft(int(first))  # type: ignore[arg-type]

    def revision(self, *args: object, **kwargs: object):
        """与 :meth:`draft` 相同的灵活入口别名。"""

        return self.draft(*args, **kwargs)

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
                # 在途/已封版修订稿的底图对象：未封版稿还要续写，已封版
                # 修订版本靠"基对象+补丁"恢复，二者都不能被回收。
                draft_bases = {
                    r["sha256"]
                    for r in conn.execute(
                        dbmod.REACHABLE_DRAFT_BASE_SQL
                    ).fetchall()
                }
                reachable = visible | pinned | draft_bases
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
                revisions.clean_temp_files(self.root)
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

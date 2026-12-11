"""SQLite 持久层：schema、连接管理与关键查询。

设计要点
========
* WAL 模式 + ``busy_timeout``：多进程/多连接并发读写不互斥到无法工作。
* 所有元数据先写 SQLite 并提交，再动有效载荷文件；崩溃后以库内元数据为准
  清理现场，保证"已确认的备份/撤回不丢、半成品不可见"。
* 撤回记录独立成表并带复合索引，可见性判断是索引查找，检查成本只与
  *该路径* 的撤回条目数有关，不随无关历史条目数线性增长。
"""

from __future__ import annotations

import os
import sqlite3
import time

SCHEMA_VERSION = 2

SCHEMA = """
PRAGMA journal_mode=WAL;

CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

-- 在途/已终结操作。id 单调递增，同时充当"受理序号"。
-- kind='draft'：开修订稿受理作业；其 id 即该稿封版后新版本的撤回边界 seq。
CREATE TABLE IF NOT EXISTS jobs (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    kind       TEXT NOT NULL CHECK (kind IN ('backup','restore','withdraw','gc','draft')),
    state      TEXT NOT NULL CHECK (state IN ('accepted','running','committed','failed')),
    version    INTEGER,
    detail     TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    heartbeat  REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jobs_state ON jobs(state);

CREATE TABLE IF NOT EXISTS versions (
    version    INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id     INTEGER NOT NULL UNIQUE,
    source     TEXT NOT NULL,
    created_at REAL NOT NULL
);

-- 每个备份版本的完整清单；撤回只追加 tombstone，不删清单行。
CREATE TABLE IF NOT EXISTS files (
    version INTEGER NOT NULL,
    relpath TEXT NOT NULL,
    sha256  TEXT NOT NULL,
    size    INTEGER NOT NULL,
    PRIMARY KEY (version, relpath)
);
CREATE INDEX IF NOT EXISTS idx_files_sha ON files(sha256);

-- 撤回墓碑。seq 就是受理该撤回的 jobs.id，天然单调、全库唯一。
CREATE TABLE IF NOT EXISTS tombstones (
    seq        INTEGER PRIMARY KEY,          -- = 撤回作业 id
    job_id     INTEGER NOT NULL UNIQUE,
    relpath    TEXT NOT NULL,
    created_at REAL NOT NULL
);
-- 撤回生效判断的核心索引：按路径取最新一条，O(条目 per path)。
CREATE INDEX IF NOT EXISTS idx_tomb_path_seq ON tombstones(relpath, seq);

-- 内容寻址有效载荷登记表。物理文件丢失或哈希不符时 corrupt=1。
CREATE TABLE IF NOT EXISTS objects (
    sha256     TEXT PRIMARY KEY,
    size       INTEGER NOT NULL,
    corrupt    INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL
);

-- 在途作业对有效载荷的引用：备份搬运中 / 恢复核验中的对象不会被回收。
CREATE TABLE IF NOT EXISTS job_pins (
    job_id INTEGER NOT NULL,
    sha256 TEXT NOT NULL,
    PRIMARY KEY (job_id, sha256)
);
CREATE INDEX IF NOT EXISTS idx_pins_sha ON job_pins(sha256);

-- 修订稿：从某个已确认版本的某个文件（"底图"）开稿，按字节范围打补丁。
-- job_id 是开稿受理作业 id，全库单调；封版产生的新版本 versions.job_id
-- 直接复用它，因此"撤回边界 = 开稿受理时间"与普通备份完全同构。
CREATE TABLE IF NOT EXISTS drafts (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id         INTEGER NOT NULL UNIQUE,
    base_version   INTEGER NOT NULL,
    base_relpath   TEXT NOT NULL,
    base_sha256    TEXT NOT NULL,
    base_size      INTEGER NOT NULL,
    state          TEXT NOT NULL DEFAULT 'open'
                     CHECK (state IN ('open','sealed','aborted')),
    sealed_version INTEGER,
    result_sha256  TEXT,
    created_at     REAL NOT NULL,
    sealed_at      REAL
);
CREATE INDEX IF NOT EXISTS idx_drafts_base ON drafts(base_version, base_relpath);
CREATE INDEX IF NOT EXISTS idx_drafts_state ON drafts(state);

-- 每一笔"已确认"的字节范围写入就是一行补丁；按 id（= 确认先后）顺序叠加，
-- 同一段落以后写入为准。补丁数据直接存 SQLite BLOB：确认即一次已提交事务，
-- 强杀进程不丢已确认修改；累计改写 1 MiB 时这里只占约 1 MiB。
CREATE TABLE IF NOT EXISTS draft_patches (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    draft_id   INTEGER NOT NULL,
    offset     INTEGER NOT NULL,
    length     INTEGER NOT NULL,
    data       BLOB NOT NULL,
    pid        INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_patches_draft ON draft_patches(draft_id, id);

-- 封版后新版本与修订稿/底图的对应关系。新版本的清单是底版本清单的拷贝，
-- 仅被修订的那一个 relpath 替换为"基对象 + 全部补丁"的逻辑结果
-- （files.sha256 登记的是拼装结果哈希，但 objects/ 里不存整图副本，
--  从而 32 MiB 底图 + 1 MiB 改写不会膨胀成两份 32 MiB）。
CREATE TABLE IF NOT EXISTS version_revisions (
    version       INTEGER PRIMARY KEY,
    draft_id      INTEGER NOT NULL UNIQUE,
    base_version  INTEGER NOT NULL,
    base_relpath  TEXT NOT NULL,
    base_sha256   TEXT NOT NULL,
    base_size     INTEGER NOT NULL,
    result_sha256 TEXT NOT NULL,
    result_size   INTEGER NOT NULL
);
"""

# 旧库（schema_version=1）的 jobs CHECK 不含 'draft'，用 SQLite 官方
# 表重建流程升级；新库的 SCHEMA 已含新约束，此迁移为空操作。
JOBS_REBUILD_SQL = """
CREATE TABLE jobs_new (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    kind       TEXT NOT NULL CHECK (kind IN ('backup','restore','withdraw','gc','draft')),
    state      TEXT NOT NULL CHECK (state IN ('accepted','running','committed','failed')),
    version    INTEGER,
    detail     TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    heartbeat  REAL NOT NULL
);
INSERT INTO jobs_new(id, kind, state, version, detail, created_at, heartbeat)
SELECT id, kind, state, version, detail, created_at, heartbeat FROM jobs;
DROP TABLE jobs;
ALTER TABLE jobs_new RENAME TO jobs;
CREATE INDEX IF NOT EXISTS idx_jobs_state ON jobs(state);
"""


def connect(db_path: str) -> sqlite3.Connection:
    """打开一个带正确 PRAGMA 的连接（每个进程/线程独立连接）。"""

    conn = sqlite3.connect(db_path, timeout=30.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def initialize(conn: sqlite3.Connection) -> None:
    """建库（幂等）并写入 schema 版本。"""

    conn.executescript(SCHEMA)
    _migrate_jobs_kind(conn)
    conn.execute(
        "INSERT INTO meta(key, value) VALUES('schema_version', ?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (str(SCHEMA_VERSION),),
    )


def _migrate_jobs_kind(conn: sqlite3.Connection) -> None:
    """把 v1 旧库的 jobs 表约束升级到含 'draft' 的新定义（幂等）。"""

    row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='jobs'"
    ).fetchone()
    if row is None:
        return
    create_sql = (row[0] or "") if not isinstance(row, sqlite3.Row) else row["sql"]
    if "'draft'" in create_sql:
        return
    conn.executescript(JOBS_REBUILD_SQL)


# ---------------------------------------------------------------------------
# 可见性：文件 (version, relpath) 当前可见，当且仅当不存在
# seq >= 该文件所在版本的受理作业 id 的 tombstone。
#
# 撤回语义对照：
#   * 撤回受理前已确认的版本：其作业 id < tombstone.seq -> 被隐藏；
#   * 撤回受理后才确认、但受理于撤回之前的在途备份：作业 id 同样 < seq -> 隐藏；
#   * 撤回受理之后才受理的备份：作业 id > seq -> 照常可见。
# 全程走 idx_tomb_path_seq 索引，不扫描无关路径/无关历史。
# ---------------------------------------------------------------------------

VISIBLE_FILES_SQL = """
SELECT f.version, f.relpath, f.sha256, f.size
FROM files f
JOIN versions v ON v.version = f.version
WHERE f.version = ?
  AND NOT EXISTS (
      SELECT 1 FROM tombstones t
      WHERE t.relpath = f.relpath AND t.seq >= v.job_id
  )
ORDER BY f.relpath
"""

# 回收：当前所有可见文件引用到的哈希集合。
REACHABLE_VISIBLE_SQL = """
SELECT DISTINCT f.sha256
FROM files f
JOIN versions v ON v.version = f.version
WHERE NOT EXISTS (
    SELECT 1 FROM tombstones t
    WHERE t.relpath = f.relpath AND t.seq >= v.job_id
)
"""

# 回收：仍在途（非终结）作业显式钉住的哈希集合。
REACHABLE_PINNED_SQL = """
SELECT DISTINCT p.sha256
FROM job_pins p JOIN jobs j ON j.id = p.job_id
WHERE j.state IN ('accepted', 'running')
"""

# 回收：修订稿（含未封版与已封版）的底图对象必须保留——
# 未封版稿还在被续写，已封版修订版本要靠"基对象 + 补丁"恢复。
REACHABLE_DRAFT_BASE_SQL = """
SELECT DISTINCT base_sha256 AS sha256
FROM drafts
WHERE state IN ('open', 'sealed')
"""

# 取某封版修订版本的修订来源（每个版本至多一条）。
REVISION_BY_VERSION_SQL = """
SELECT version, draft_id, base_version, base_relpath,
       base_sha256, base_size, result_sha256, result_size
FROM version_revisions
WHERE version = ?
"""

# 一笔稿的全部已确认补丁，按确认先后（自增 id）应用。
PATCHES_ORDERED_SQL = """
SELECT id, draft_id, offset, length, data, pid, created_at
FROM draft_patches
WHERE draft_id = ?
ORDER BY id
"""

DRAFT_BY_ID_SQL = """
SELECT d.*,
       (SELECT COUNT(*) FROM draft_patches p WHERE p.draft_id = d.id) AS patch_count,
        COALESCE((SELECT SUM(length) FROM draft_patches p WHERE p.draft_id = d.id), 0)
            AS patched_bytes
FROM drafts d
WHERE d.id = ?
"""

DRAFTS_LIST_SQL = """
SELECT d.*,
       (SELECT COUNT(*) FROM draft_patches p WHERE p.draft_id = d.id) AS patch_count,
        COALESCE((SELECT SUM(length) FROM draft_patches p WHERE p.draft_id = d.id), 0)
            AS patched_bytes
FROM drafts d
ORDER BY d.id
"""


def placeholders(n: int) -> str:
    return ",".join("?" * n)


def now() -> float:
    return time.time()


def db_path_for(root: str) -> str:
    return os.path.join(root, "meta", "snapshots.db")

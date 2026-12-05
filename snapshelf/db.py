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

SCHEMA_VERSION = 1

SCHEMA = """
PRAGMA journal_mode=WAL;

CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

-- 在途/已终结操作。id 单调递增，同时充当"受理序号"。
CREATE TABLE IF NOT EXISTS jobs (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    kind       TEXT NOT NULL CHECK (kind IN ('backup','restore','withdraw','gc')),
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

-- 回收台账：每个回收作业对每个候选对象的处理账目，按 (作业, 对象) 唯一。
--
-- 状态机（每条目独立持久化，SIGKILL 也留痕）：
--   pending     删除意图已落库（含删除前 stat 到的长度与文件身份），
--               尚未确认 unlink；崩溃后由重开对账闭合；
--   deleted     该作业确实删掉了载荷文件；size = 删除当时的文件长度，
--               是释放字节的唯一计入来源；
--   missing     处理到该对象时文件在处理前就已缺失；size 仅为登记长度；
--   not_deleted 中断后对账确认原文件仍在（unlink 未发生），不计释放。
--
-- inode/mtime_ns 是删除前文件身份：崩溃后同路径若出现"身份不同"的文件，
-- 说明原对象已被本作业删除、随后被另一个已开库进程用相同内容重新发布，
-- 旧账仍记本作业 deleted，且新文件绝不能被对账误删。
CREATE TABLE IF NOT EXISTS gc_deletions (
    gc_job_id  INTEGER NOT NULL,
    sha256     TEXT NOT NULL,
    outcome    TEXT NOT NULL CHECK (
        outcome IN ('pending', 'deleted', 'missing', 'not_deleted')
    ),
    size       INTEGER NOT NULL DEFAULT 0,
    inode      INTEGER,
    mtime_ns   INTEGER,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY (gc_job_id, sha256)
);
CREATE INDEX IF NOT EXISTS idx_gc_deletions_job ON gc_deletions(gc_job_id);
CREATE INDEX IF NOT EXISTS idx_gc_deletions_sha ON gc_deletions(sha256);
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
    conn.execute(
        "INSERT INTO meta(key, value) VALUES('schema_version', ?) "
        "ON CONFLICT(key) DO NOTHING",
        (str(SCHEMA_VERSION),),
    )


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


def placeholders(n: int) -> str:
    return ",".join("?" * n)


def now() -> float:
    return time.time()


def db_path_for(root: str) -> str:
    return os.path.join(root, "meta", "snapshots.db")

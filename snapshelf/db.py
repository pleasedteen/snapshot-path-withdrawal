"""SQLite 持久层：schema、连接管理与关键查询。

设计要点
========
* WAL 模式 + ``busy_timeout``：多进程/多连接并发读写不互斥到无法工作；
  只读事务（如盘点）持有快照期间，写事务仍可继续提交，互不阻塞。
* 所有元数据先写 SQLite 并提交，再动有效载荷文件；崩溃后以库内元数据为准
  清理现场，保证"已确认的备份/撤回不丢、半成品不可见"。
* 清单按**增量**存储：``files`` 的每一行是"相对前一已确认版本"的一条变化
  （新增/修订，或 ``sha256 IS NULL`` 的删除标记）。相邻版本只改一个文件时，
  每版只落一行，长路径场景下库体积与 WAL 都保持极小。
* 撤回记录独立成表并带复合索引，可见性判断是索引查找，检查成本只与
  *该路径* 的撤回条目数有关，不随无关历史条目数线性增长。
"""

from __future__ import annotations

import os
import sqlite3
import time
from bisect import bisect_left
from typing import Iterable, Iterator

SCHEMA_VERSION = 2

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

-- 增量清单：每行是 (version, relpath) 处相对前一已确认版本的一条变化。
-- sha256 为 NULL 表示该路径自该版本起被删除（删除标记）。
-- 某版本的完整清单 = 按版本序应用全部 <= 该版本的变化后，未被删除的条目集。
CREATE TABLE IF NOT EXISTS files (
    version INTEGER NOT NULL,
    relpath TEXT NOT NULL,
    sha256  TEXT,
    size    INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (version, relpath)
);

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

-- 在途作业对有效载荷的引用：恢复核验中的对象不会被回收。
CREATE TABLE IF NOT EXISTS job_pins (
    job_id INTEGER NOT NULL,
    sha256 TEXT NOT NULL,
    PRIMARY KEY (job_id, sha256)
);
CREATE INDEX IF NOT EXISTS idx_pins_sha ON job_pins(sha256);
"""


def connect(db_path: str) -> sqlite3.Connection:
    """打开一个带正确 PRAGMA 的连接（每个进程/线程独立连接）。

    小页面（1 KiB）必须先于 ``journal_mode`` 设置，且只对新库生效：
    清单增量与作业记录都是小行，小页面能显著压低 WAL 帧体积，让
    "盘点读事务长时间在线"期间库及其工作文件的表观尺寸保持很低。
    """

    conn = sqlite3.connect(db_path, timeout=30.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA page_size=1024")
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
# 清单解析：files 表存增量，某版本的完整清单按版本序应用变化得到。
# ---------------------------------------------------------------------------

# 解析某版本的完整清单（不含撤回可见性过滤）：
# 每个路径取 <= 该版本的最大一条变化，sha256 为 NULL 的是删除标记。
RESOLVED_MANIFEST_SQL = """
SELECT f.relpath, f.sha256, f.size
FROM files f
JOIN (
    SELECT relpath, MAX(version) AS mv
    FROM files WHERE version <= ? GROUP BY relpath
) h ON h.relpath = f.relpath AND h.mv = f.version
WHERE f.sha256 IS NOT NULL
"""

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

# 某版本"当前可见"的完整清单：先解析增量，再按该版本的受理作业 id 过滤墓碑。
# 两个参数都是版本号（解析上界、可见性基准）。
VISIBLE_FILES_SQL = """
SELECT f.version, f.relpath, f.sha256, f.size
FROM files f
JOIN (
    SELECT relpath, MAX(version) AS mv
    FROM files WHERE version <= ? GROUP BY relpath
) h ON h.relpath = f.relpath AND h.mv = f.version
JOIN versions v ON v.version = ?
WHERE f.sha256 IS NOT NULL
  AND NOT EXISTS (
      SELECT 1 FROM tombstones t
      WHERE t.relpath = f.relpath AND t.seq >= v.job_id
  )
ORDER BY f.relpath
"""

# 已确认版本（accepted 但未提交的版本不对外呈现），按版本号升序。
COMMITTED_VERSIONS_SQL = """
SELECT v.version, v.job_id, v.created_at, v.source
FROM versions v JOIN jobs j ON j.id = v.job_id
WHERE j.state = 'committed'
ORDER BY v.version
"""

# 全部增量行（files 行只在"提交清单"事务里写入，故必然属于已确认版本）。
ALL_DELTAS_SQL = "SELECT version, relpath, sha256, size FROM files ORDER BY version"

# 全部墓碑，按受理序号升序。
ALL_TOMBSTONES_SQL = "SELECT relpath, seq FROM tombstones ORDER BY seq"

# 提交清单前必须等待的前驱：版本号更小、但备份作业仍在途（accepted/running）。
# 增量清单的正确性依赖"按版本号顺序提交"：前驱的增量未落库前，
# 本版本的基线清单无从谈起。failed 的前驱不写增量，天然不阻塞。
INFLIGHT_PREDECESSORS_SQL = """
SELECT v.version FROM versions v JOIN jobs j ON j.id = v.job_id
WHERE v.version < ? AND j.state IN ('accepted', 'running')
ORDER BY v.version
"""

# 回收：仍在途（非终结）作业显式钉住的哈希集合。
REACHABLE_PINNED_SQL = """
SELECT DISTINCT p.sha256
FROM job_pins p JOIN jobs j ON j.id = p.job_id
WHERE j.state IN ('accepted', 'running')
"""


def iter_manifests(
    versions: Iterable[int], delta_rows: Iterable[sqlite3.Row]
) -> Iterator[tuple[int, dict]]:
    """按版本序逐个解析清单，产出 ``(version, manifest)``。

    ``manifest`` 为 ``{relpath: (sha256, size)}``。产出的字典随迭代被
    原地更新，调用方若需保留某个版本的状态须自行拷贝。
    """

    by_version: dict[int, list[sqlite3.Row]] = {}
    for row in delta_rows:
        by_version.setdefault(row["version"], []).append(row)
    manifest: dict[str, tuple[str, int]] = {}
    for version in versions:
        for row in by_version.get(version, ()):
            if row["sha256"] is None:
                manifest.pop(row["relpath"], None)
            else:
                manifest[row["relpath"]] = (row["sha256"], row["size"])
        yield version, manifest


def is_hidden(tomb_seqs: list[int] | None, job_id: int) -> bool:
    """该路径是否对"受理作业 id 为 job_id 的版本"隐藏。

    ``tomb_seqs`` 是该路径全部墓碑的升序受理序号列表；存在
    ``seq >= job_id`` 的墓碑即隐藏（二分判定，与无关历史量无关）。
    """

    if not tomb_seqs:
        return False
    return bisect_left(tomb_seqs, job_id) < len(tomb_seqs)


def placeholders(n: int) -> str:
    return ",".join("?" * n)


def now() -> float:
    return time.time()


def db_path_for(root: str) -> str:
    return os.path.join(root, "meta", "snapshots.db")

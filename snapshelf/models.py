"""snapshelf 的对外数据模型（纯数据，不持有连接）。"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class Job:
    """一次在途操作（备份 / 恢复 / 撤回 / 回收）。"""

    id: int
    kind: str  # 'backup' | 'restore' | 'withdraw' | 'gc'
    state: str  # 'accepted' | 'running' | 'committed' | 'failed'
    version: int | None
    detail: str
    created_at: float
    heartbeat: float

    @property
    def terminal(self) -> bool:
        return self.state in ("committed", "failed")


@dataclass(frozen=True)
class VersionInfo:
    """一个已确认备份版本的摘要。"""

    version: int
    job_id: int
    created_at: float
    source: str
    total_files: int          # 清单条目数（含被撤回隐藏的条目）
    visible_files: int        # 当前仍可见的条目数
    hidden_files: int         # 已被撤回隐藏的条目数
    visible_bytes: int        # 当前可见条目的总字节数


@dataclass(frozen=True)
class FileEntry:
    """版本清单中的一个文件（仅列当前可见条目）。"""

    version: int
    relpath: str
    sha256: str
    size: int


@dataclass(frozen=True)
class WithdrawalInfo:
    """一条撤回记录（tombstone）。"""

    seq: int
    job_id: int
    relpath: str
    created_at: float


@dataclass(frozen=True)
class GcObjectRecord:
    """回收账目中的单个对象条目（``gc_deletions`` 的一行，查询结果）。

    ``outcome`` 取值：

    * ``deleted``     —— 该回收作业确实执行了 unlink；``size`` 是删除前
      ``stat`` 到的载荷文件当时长度，计入释放字节；
    * ``missing``     —— 处理到该对象时载荷文件在处理前就已不存在；
      ``size`` 仅为库里登记的长度，**不计入**释放；
    * ``not_deleted`` —— 中断时只写下了删除意图、unlink 尚未发生
      （重开对账确认原文件仍在）；不计入释放。
    """

    sha256: str
    outcome: str
    size: int
    inode: int | None = None
    mtime_ns: int | None = None
    relpaths: tuple[str, ...] = ()


@dataclass(frozen=True)
class GcJobReport:
    """按作业号查询到的一次回收的完整、稳定账目。

    数据全部来自 SQLite 台账，查询不扫描对象目录；作业终结/对账完成后
    重复查询与重复重开都得到同一份结果。
    """

    job_id: int
    state: str  # jobs.state: accepted | running | committed | failed
    deleted_objects: int
    missing_objects: int
    not_deleted_objects: int
    pending_objects: int
    freed_bytes: int  # 仅统计 outcome == 'deleted' 条目在删除当时的文件长度
    deleted: tuple[GcObjectRecord, ...]
    missing: tuple[GcObjectRecord, ...]
    not_deleted: tuple[GcObjectRecord, ...]
    pending: tuple[GcObjectRecord, ...]
    created_at: float
    heartbeat: float


@dataclass(frozen=True)
class GcReport:
    """一次回收的结果（``garbage_collect`` / ``complete_gc`` 的即时返回）。"""

    deleted_objects: int
    freed_bytes: int
    live_jobs: int
    reachable_objects: int
    job_id: int = 0
    missing_objects: int = 0
    not_deleted_objects: int = 0
    records: tuple[GcObjectRecord, ...] = ()


@dataclass(frozen=True)
class BackupResult:
    """一次备份的结果。"""

    job: Job
    version: int


@dataclass(frozen=True)
class RestoreResult:
    """一次恢复的结果。"""

    job: Job
    version: int
    target: str
    delivered_files: int

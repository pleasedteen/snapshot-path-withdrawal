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
class GcReport:
    """回收结果。"""

    deleted_objects: int
    freed_bytes: int
    live_jobs: int
    reachable_objects: int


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

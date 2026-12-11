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


@dataclass(frozen=True)
class DraftInfo:
    """一个修订稿（从已有版本的某个底图文件开稿）的摘要。"""

    id: int
    job_id: int              # 开稿受理作业 id，即撤回边界 seq
    base_version: int        # 底图所在的已确认版本号
    relpath: str             # 底图在版本清单中的相对路径
    base_sha256: str         # 底图内容寻址对象哈希
    base_size: int           # 底图字节数（补丁只在该长度内改写）
    state: str               # 'open' | 'sealed' | 'aborted'
    sealed_version: int | None  # 封版后生成的新版本号
    result_sha256: str | None   # 封版时整图（基图+补丁）的 SHA-256
    created_at: float
    sealed_at: float | None
    patch_count: int = 0
    patched_bytes: int = 0   # 全部已确认写入的载荷字节累计（含重叠）


@dataclass(frozen=True)
class DraftPatch:
    """一笔已确认的字节范围写入（补丁）。"""

    id: int
    draft_id: int
    offset: int
    length: int
    data: bytes
    pid: int
    created_at: float

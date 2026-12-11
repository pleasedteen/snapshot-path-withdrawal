"""snapshelf：面向制图工作站的本地内容寻址多进程安全快照库。"""

from .errors import (
    DraftError,
    DraftNotFound,
    DraftStateError,
    InvalidByteRange,
    InvalidPath,
    LibraryBusy,
    LibraryClosed,
    PayloadCorrupted,
    RestoreConflict,
    SnapShelfError,
)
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
from .library import SnapshotLibrary
from .revisions import Draft, Revision, RevisionDraft, SealResult, WriteAck

__all__ = [
    "SnapshotLibrary",
    "SnapShelfError",
    "LibraryBusy",
    "LibraryClosed",
    "PayloadCorrupted",
    "RestoreConflict",
    "InvalidPath",
    "BackupResult",
    "RestoreResult",
    "VersionInfo",
    "FileEntry",
    "WithdrawalInfo",
    "GcReport",
    "Job",
    # 修订稿（字节范围补丁）
    "RevisionDraft",
    "Revision",
    "Draft",
    "DraftInfo",
    "DraftPatch",
    "WriteAck",
    "SealResult",
    "DraftError",
    "DraftNotFound",
    "DraftStateError",
    "InvalidByteRange",
]

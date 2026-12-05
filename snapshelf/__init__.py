"""snapshelf：面向制图工作站的本地内容寻址快照库。"""

from .errors import (
    InvalidPath,
    LibraryBusy,
    LibraryClosed,
    PayloadCorrupted,
    RestoreConflict,
    SnapShelfError,
)
from .models import (
    BackupResult,
    FileEntry,
    GcJobReport,
    GcObjectRecord,
    GcReport,
    Job,
    RestoreResult,
    VersionInfo,
    WithdrawalInfo,
)
from .library import SnapshotLibrary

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
    "GcJobReport",
    "GcObjectRecord",
    "Job",
]

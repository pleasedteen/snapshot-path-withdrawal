"""兼容模块：修订稿实现位于 :mod:`snapshelf.revisions`（复数）。

部分调用方可能按单数名导入，这里直接再导出全部公开名字。
"""

from .revisions import (  # noqa: F401
    Draft,
    Revision,
    RevisionDraft,
    SealResult,
    WriteAck,
    apply_patches,
    assemble_image,
    clean_temp_files,
    drafts_dir,
    read_patched_range,
    validate_range,
)

__all__ = [
    "RevisionDraft",
    "Revision",
    "Draft",
    "WriteAck",
    "SealResult",
    "apply_patches",
    "assemble_image",
    "read_patched_range",
    "validate_range",
    "clean_temp_files",
    "drafts_dir",
]

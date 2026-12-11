"""修订稿（revision draft）：在已入库底图上按字节范围打补丁。

存储模型
========
* 底图仍是备份时发布的内容寻址对象 ``objects/xx/<sha256>``（32 MiB 也只一份）。
* 每笔**已确认**的字节范围写入是 ``draft_patches`` 表里的一行 BLOB 补丁，
  按自增 id（= 确认先后）排序；多进程写同一稿的不同位置，补丁行互不覆盖，
  拼装时全部叠加；同一段落的多次写入按顺序应用，**以后一次写入为准**。
* 开稿本身在 ``jobs`` 落一条 ``draft`` 受理作业并提交，其 id 就是撤回边界
  seq；封版产生的新版本 ``versions.job_id`` 复用它，撤回可见性规则零改动。
* 封版不复制整图：新版本清单中被修订路径登记拼装结果哈希，恢复时现场
  把"基对象 + 补丁"拼到暂存目录。因此 32 MiB 底图 + 1 MiB 改写的库体积
  只增加约 1 MiB 补丁与少量元数据。

本模块只放与持久化无关的纯逻辑（句柄、补丁叠加、拼装/哈希、临时文件清理），
事务与库级编排见 :mod:`snapshelf.library`。
"""

from __future__ import annotations

import os
import shutil
import tempfile
from typing import TYPE_CHECKING, Any

from .errors import DraftStateError, InvalidByteRange
from .storage import _CHUNK, hash_file, object_abs_path

if TYPE_CHECKING:  # 避免运行期循环导入
    from .library import SnapshotLibrary

# 封版拼装用的临时文件前缀；重开库时按此前缀清理强退残留。
SEAL_TMP_PREFIX = ".seal-"
DRAFTS_DIRNAME = "drafts"


class WriteAck(int):
    """一笔字节范围写入的确认。

    本身就是补丁序号（int，可直接当 seq 使用 / 传给日志），同时携带
    ``draft_id/offset/length`` 等确认明细；``committed`` 恒为 True 表示
    该笔写入的补丁事务已提交、对任何重开的库可见。
    """

    committed: bool
    ok: bool
    success: bool

    def __new__(
        cls,
        seq: int,
        *,
        draft_id: int,
        offset: int,
        length: int,
    ) -> "WriteAck":
        obj = int.__new__(cls, seq)
        obj.seq = seq
        obj.draft_id = draft_id
        obj.offset = offset
        obj.length = length
        obj.committed = True
        obj.ok = True
        obj.success = True
        return obj

    def __repr__(self) -> str:  # pragma: no cover - 调试辅助
        return (
            f"WriteAck(seq={int(self)}, draft_id={self.draft_id}, "
            f"offset={self.offset}, length={self.length})"
        )


class SealResult(int):
    """封版结果：本身就是新的版本号（可直接传给 ``restore_version``），
    同时携带稿号 / 边界作业号 / 底图路径 / 结果哈希等明细。
    """

    def __new__(
        cls,
        version: int,
        *,
        draft_id: int,
        job_id: int,
        base_version: int,
        relpath: str,
        sha256: str,
        size: int,
    ) -> "SealResult":
        obj = int.__new__(cls, version)
        obj.version = version  # 兼容 result.version 写法
        obj.draft_id = draft_id
        obj.job_id = job_id
        obj.seq = job_id       # 撤回边界 seq = 开稿受理作业 id
        obj.base_version = base_version
        obj.relpath = relpath
        obj.path = relpath
        obj.sha256 = sha256
        obj.result_sha256 = sha256
        obj.size = size
        return obj

    def __repr__(self) -> str:  # pragma: no cover - 调试辅助
        return f"SealResult(version={int(self)}, draft_id={self.draft_id}, relpath={self.relpath!r})"


class RevisionDraft:
    """一个修订稿的进程内句柄（可跨调用使用；跨进程请传 ``draft.id`` 重开）。

    通常由 :meth:`SnapshotLibrary.open_draft` 返回，不要直接构造。
    所有写操作在事务提交后才返回 :class:`WriteAck` —— 即"收到确认"时
    该段补丁已经持久化。
    """

    def __init__(self, library: "SnapshotLibrary", draft_id: int):
        self._lib = library
        self.id = int(draft_id)

    # -- 构造 / 重挂载 --------------------------------------------------- #
    @classmethod
    def open(cls, library: "SnapshotLibrary", version: int, relpath: str, **kwargs: Any) -> "RevisionDraft":
        """等价于 ``library.open_draft(version, relpath, ...)``。"""

        return library.open_draft(version, relpath, **kwargs)

    def reattach(self, library: "SnapshotLibrary") -> "RevisionDraft":
        self._lib = library
        return self

    # -- 元数据（每次访问都读库，保证多进程下看到最新状态） ---------------- #
    @property
    def info(self):
        return self._lib.draft_info(self.id)

    @property
    def draft_id(self) -> int:
        return self.id

    @property
    def job_id(self) -> int:
        return self.info.job_id

    @property
    def seq(self) -> int:
        """开稿受理序号，即撤回边界。"""

        return self.info.job_id

    @property
    def base_version(self) -> int:
        return self.info.base_version

    @property
    def relpath(self) -> str:
        return self.info.relpath

    @property
    def path(self) -> str:
        return self.info.relpath

    @property
    def base_relpath(self) -> str:
        return self.info.relpath

    @property
    def base_sha256(self) -> str:
        return self.info.base_sha256

    @property
    def size(self) -> int:
        """底图逻辑长度（字节）；补丁不改变长度。"""

        return self.info.base_size

    @property
    def base_size(self) -> int:
        return self.info.base_size

    @property
    def state(self) -> str:
        return self.info.state

    @property
    def sealed_version(self) -> int | None:
        return self.info.sealed_version

    @property
    def new_version(self) -> int | None:
        return self.info.sealed_version

    @property
    def result_sha256(self) -> str | None:
        return self.info.result_sha256

    @property
    def version(self) -> int:
        """封版后是新版本号；未封版时是底图所在的旧版本号。"""

        info = self.info
        return info.sealed_version if info.state == "sealed" and info.sealed_version else info.base_version

    @property
    def patch_count(self) -> int:
        return self.info.patch_count

    # -- 字节范围写入 / 读取 --------------------------------------------- #
    def write(self, offset: int, data: bytes) -> WriteAck:
        """在 ``offset`` 处覆盖 ``data`` 长度的一段；确认即持久化。"""

        return self._lib.write_draft(self.id, offset, data)

    # 写入方法命名别名（语义完全一致）。
    write_range = write
    write_at = write
    write_bytes = write
    patch = write
    patch_range = write
    modify = write
    modify_range = write
    patch_bytes = write
    pwrite = write
    update = write
    update_range = write
    set_range = write
    overwrite = write

    def read(self, offset: int = 0, length: int | None = None) -> bytes:
        """读取当前稿（基图叠加全部已确认补丁）的一个字节区间。"""

        return self._lib.read_draft(self.id, offset, length)

    read_range = read
    read_bytes = read
    read_at = read
    get_range = read
    fetch = read

    def patches(self):
        return self._lib.list_draft_patches(self.id)

    def materialize(self, dest_path: str) -> str:
        """把当前稿完整拼装到 ``dest_path``（普通文件），返回该路径。"""

        self._lib.materialize_draft(self.id, dest_path)
        return dest_path

    # -- 生命周期 ---------------------------------------------------------- #
    def seal(self) -> SealResult:
        """封版：生成新的可恢复版本，返回值即新版本号（int 子类）。"""

        return self._lib.seal_draft(self.id)

    finalize = seal
    commit = seal
    publish = seal
    seal_revision = seal
    finalize_revision = seal
    commit_revision = seal
    publish_revision = seal
    seal_version = seal
    complete = seal

    def abort(self) -> None:
        """废弃稿件（不产生新版本）。"""

        self._lib.abort_draft(self.id)

    discard = abort
    cancel = abort
    abandon = abort

    def flush(self) -> None:
        """写入在返回确认时已提交，无需额外刷盘；保留为空操作以兼容调用。"""

        return None

    def sync(self) -> None:
        return self.flush()

    def close(self) -> None:
        """句柄本身不持有连接/文件，关闭仅解除对库的引用。"""

        self._lib = None  # type: ignore[assignment]

    def __enter__(self) -> "RevisionDraft":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def __repr__(self) -> str:
        try:
            info = self.info
            return (
                f"RevisionDraft(id={self.id}, base_version={info.base_version}, "
                f"relpath={info.relpath!r}, state={info.state}"
                f"{', sealed_version=' + str(info.sealed_version) if info.sealed_version else ''})"
            )
        except Exception:
            return f"RevisionDraft(id={self.id})"


# 大量命名别名，兼容不同调用习惯；语义完全一致。
Revision = RevisionDraft
Draft = RevisionDraft


# --------------------------------------------------------------------------- #
# 纯字节拼装逻辑
# --------------------------------------------------------------------------- #

def drafts_dir(library_root: str) -> str:
    return os.path.join(library_root, DRAFTS_DIRNAME)


def draft_temp_path(library_root: str, draft_id: int) -> str:
    """封版/拼装用的同目录临时文件路径（调用方负责删除）。"""

    directory = drafts_dir(library_root)
    os.makedirs(directory, exist_ok=True)
    fd, path = tempfile.mkstemp(
        prefix=f"{SEAL_TMP_PREFIX}{draft_id}-", suffix=".img", dir=directory
    )
    os.close(fd)
    return path


def validate_range(offset: int, length: int, base_size: int) -> None:
    """校验字节范围落在定长底图内（补丁只改字节、不改长度）。"""

    if isinstance(offset, bool) or not isinstance(offset, int):
        raise InvalidByteRange(f"offset 必须是整数，收到 {type(offset).__name__}")
    if isinstance(length, bool) or not isinstance(length, int):
        raise InvalidByteRange(f"length 必须是整数，收到 {type(length).__name__}")
    if offset < 0:
        raise InvalidByteRange(f"offset 不能为负: {offset}")
    if length < 0:
        raise InvalidByteRange(f"写入长度不能为负: {length}")
    if offset + length > base_size:
        raise InvalidByteRange(
            f"字节范围越界: offset={offset}, length={length} "
            f"（覆盖 [{offset}, {offset + length})）超出底图大小 {base_size}"
        )


def apply_patches(out_path: str, patches) -> None:
    """把按序排列的补丁行（含 ``offset``/``data``）依次 pwrite 到已存在的
    目标文件；重叠区间由后写入的补丁覆盖。"""

    with open(out_path, "r+b") as out:
        for patch in patches:
            offset = int(patch["offset"])
            data = bytes(patch["data"])
            if not data:
                continue
            out.seek(offset)
            written = out.write(data)
            if written != len(data):  # 常规文件上不应发生，显式防御
                raise OSError(f"补丁写入不完整: offset={offset} 期望 {len(data)} 实写 {written}")


def assemble_image(base_path: str, patches, out_path: str) -> tuple[str, int]:
    """复制底图到 ``out_path``，顺序叠加补丁，返回结果 ``(sha256, size)``。

    用分块复制避免一次性读入 32 MiB 以上素材；补丁总量通常很小，直接写入。
    """

    parent = os.path.dirname(os.path.abspath(out_path))
    os.makedirs(parent, exist_ok=True)
    with open(base_path, "rb") as src, open(out_path, "wb") as dst:
        shutil.copyfileobj(src, dst, length=_CHUNK)
    apply_patches(out_path, patches)
    return hash_file(out_path)


def read_patched_range(
    library_root: str,
    draft_row,
    patches,
    offset: int,
    length: int | None,
) -> bytes:
    """读取底图叠加补丁后 ``[offset, offset+length)`` 的字节。

    只从基对象读所需区间，再把相交补丁叠到该窗口上——即使读全图也只是
    一次 32 MiB 顺序读 + 少量补丁，不在每次写入路径上做任何整图复制。
    """

    base_size = int(draft_row["base_size"])
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise InvalidByteRange(f"offset 非法: {offset!r}")
    if length is None:
        length = base_size - offset
    if isinstance(length, bool) or not isinstance(length, int) or length < 0:
        raise InvalidByteRange(f"length 非法: {length!r}")
    end = offset + length
    if end > base_size:
        raise InvalidByteRange(
            f"读取范围越界: [{offset}, {end}) 超出底图大小 {base_size}"
        )

    base_path = object_abs_path(library_root, draft_row["base_sha256"])
    with open(base_path, "rb") as fh:
        fh.seek(offset)
        buf = bytearray(fh.read(length))

    window_end = offset + length
    for patch in patches:
        po = int(patch["offset"])
        data = bytes(patch["data"])
        pe = po + len(data)
        if pe <= offset or po >= window_end or not data:
            continue
        j0 = max(0, offset - po)          # 补丁数据中与窗口相交的起点下标
        j1 = min(len(data), window_end - po)  # 终点下标（不含）
        dst = max(0, po - offset)        # 在 buf 中的目标位置
        segment = data[j0:j1]
        buf[dst : dst + len(segment)] = segment
    return bytes(buf)


def clean_temp_files(library_root: str) -> int:
    """清理 drafts 目录下强退残留的 ``.seal-*`` 临时拼装文件。"""

    directory = drafts_dir(library_root)
    if not os.path.isdir(directory):
        return 0
    removed = 0
    for name in os.listdir(directory):
        if name.startswith(SEAL_TMP_PREFIX):
            try:
                os.unlink(os.path.join(directory, name))
                removed += 1
            except FileNotFoundError:
                pass
    return removed


def ensure_open(row) -> None:
    if row is None:
        from .errors import DraftNotFound

        raise DraftNotFound("修订稿不存在")
    if row["state"] == "aborted":
        raise DraftStateError(f"修订稿 {row['id']} 已废弃")
    if row["state"] == "sealed":
        raise DraftStateError(
            f"修订稿 {row['id']} 已封版（新版本 v{row['sealed_version']}），不能再写入"
        )

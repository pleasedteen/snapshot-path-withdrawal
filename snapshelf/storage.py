"""内容寻址有效载荷（payload）的落盘、去重发布与核验。"""

from __future__ import annotations

import hashlib
import os
import tempfile

from .paths import object_relpath

_CHUNK = 1024 * 1024


def hash_file(path: str) -> tuple[str, int]:
    """流式计算普通文件的 SHA-256 与字节数（避免一次性读入大素材）。"""

    digest = hashlib.sha256()
    size = 0
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(_CHUNK)
            if not chunk:
                break
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def hash_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def object_abs_path(library_root: str, sha256_hex: str) -> str:
    return os.path.join(library_root, object_relpath(sha256_hex))


def atomic_publish(source_path: str, final_path: str) -> None:
    """把 ``source_path`` 流式拷贝到 ``final_path`` 同目录的临时文件，
    落盘 fsync 后用一次 ``os.replace`` 原子发布到正式路径。

    目标若已存在（哪怕是坏副本）也会被原子替换；任何失败都清理临时文件，
    绝不会在正式路径上留下半个对象。进程被强杀时：要么还停留在 tmp 阶段
    （正式对象原样保留），要么 rename 已完成（正式对象完好）。
    """

    directory = os.path.dirname(final_path)
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".tmp-", dir=directory)
    try:
        with os.fdopen(fd, "wb") as out, open(source_path, "rb") as src:
            while True:
                chunk = src.read(_CHUNK)
                if not chunk:
                    break
                out.write(chunk)
            out.flush()
            os.fsync(out.fileno())
        os.replace(tmp, final_path)
    except BaseException:
        # 任何失败（含进程被 kill 前的异常）都清理临时文件。
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass
        raise


def publish_object(
    library_root: str,
    source_path: str,
    sha256_hex: str,
    expected_size: int | None = None,
) -> str:
    """确保正式对象与源文件内容一致（内容寻址：路径名即哈希）。

    返回 ``"kept"`` 表示正式对象已存在且实际字节核验通过（同内容物理上
    只保留一份，零搬运）；返回 ``"repaired"`` 表示正式对象缺失或损坏
    （无论是否已在库内登记），已用本次完好源文件原子替换修复。

    这是"用同内容的完好素材走正常备份即可自愈"的落点：备份时对已存在
    的正式对象也要核验实际字节，不能因为路径存在就跳过——路径存在不代表
    字节完好（位腐烂/截断/外部覆写都可能让 ``objects/xx/<hash>`` 变坏）。
    """

    final = object_abs_path(library_root, sha256_hex)
    if os.path.isfile(final):
        reason = verify_object(library_root, sha256_hex, expected_size)
        if reason is None:
            return "kept"
    atomic_publish(source_path, final)
    return "repaired"


def verify_object(
    library_root: str, sha256_hex: str, expected_size: int | None
) -> str | None:
    """核验对象是否存在且内容哈希（与可选尺寸）匹配。

    返回 ``None`` 表示完好；否则返回原因字符串（缺失 / 尺寸不符 / 哈希不符）。
    会真实流式读取对象字节——恢复交付前的实际字节核验走这里。
    """

    path = object_abs_path(library_root, sha256_hex)
    if not os.path.isfile(path):
        return "对象文件缺失"
    actual, size = hash_file(path)
    if expected_size is not None and size != expected_size:
        return f"对象尺寸不符（期望 {expected_size}，实际 {size}）"
    if actual != sha256_hex:
        return "对象哈希不符（内容损坏）"
    return None


def remove_object(library_root: str, sha256_hex: str) -> None:
    path = object_abs_path(library_root, sha256_hex)
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass


def clean_tmp_objects(library_root: str) -> int:
    """清理 objects 目录下所有未完成发布的 ``.tmp-*`` 临时文件。"""

    removed = 0
    objects_root = os.path.join(library_root, "objects")
    if not os.path.isdir(objects_root):
        return 0
    for dirpath, _dirnames, filenames in os.walk(objects_root):
        for name in filenames:
            if name.startswith(".tmp-"):
                try:
                    os.unlink(os.path.join(dirpath, name))
                    removed += 1
                except FileNotFoundError:
                    pass
    return removed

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


def publish_object(library_root: str, source_path: str, sha256_hex: str) -> None:
    """把源文件原子发布为对象。

    同哈希对象物理上只保留一份：目标已存在即跳过（内容寻址，同名即同内容）。
    写入走同目录临时文件 + ``os.replace``，崩溃只会留下 tmp 孤儿，绝不会出现
    半个正式对象。
    """

    final = object_abs_path(library_root, sha256_hex)
    if os.path.exists(final):
        return
    os.makedirs(os.path.dirname(final), exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".tmp-", dir=os.path.dirname(final))
    try:
        with os.fdopen(fd, "wb") as out, open(source_path, "rb") as src:
            while True:
                chunk = src.read(_CHUNK)
                if not chunk:
                    break
                out.write(chunk)
            out.flush()
            os.fsync(out.fileno())
        os.replace(tmp, final)
    except BaseException:
        # 任何失败（含进程被 kill 前的异常）都清理临时文件。
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass
        raise


def verify_object(library_root: str, sha256_hex: str, expected_size: int) -> str | None:
    """核验对象是否存在且内容哈希匹配。

    返回 ``None`` 表示完好；否则返回原因字符串（缺失 / 尺寸不符 / 哈希不符）。
    """

    path = object_abs_path(library_root, sha256_hex)
    if not os.path.isfile(path):
        return "对象文件缺失"
    actual, size = hash_file(path)
    if size != expected_size:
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


def purge_unregistered_objects(
    library_root: str, registered: set[str]
) -> int:
    """删除对象目录里任何不属于 ``registered`` 的普通文件。

    覆盖两类残留：被强退时留下的 ``.tmp-*`` 半成品，以及名字不合法的
    游离文件。调用方必须在库级排他锁内、且以当前登记表快照为 ``registered``
    调用，才能保证只清理真正不可达的内容。

    返回删除的条目数。
    """

    removed = 0
    objects_root = os.path.join(library_root, "objects")
    if not os.path.isdir(objects_root):
        return 0
    for dirpath, _dirnames, filenames in os.walk(objects_root):
        for name in filenames:
            if name in registered:
                continue
            try:
                os.unlink(os.path.join(dirpath, name))
                removed += 1
            except FileNotFoundError:
                pass
    return removed

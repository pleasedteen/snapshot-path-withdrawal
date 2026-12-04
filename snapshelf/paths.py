"""相对路径规范化与有效载荷存储路径工具。"""

from __future__ import annotations

import os

from .errors import InvalidPath

# 单条相对路径允许的最大长度，防止异常输入。
_MAX_PATH_LEN = 4096


def normalize_relpath(path: str) -> str:
    """把用户给定的相对路径规范化为 POSIX 风格、以 ``/`` 分隔的形式。

    - 不允许绝对路径；
    - 不允许出现 ``..`` 段；
    - 统一使用 ``/`` 作为分隔符（快照与宿主操作系统无关）；
    - 去掉首尾斜杠与 ``.`` 段。
    """

    if not isinstance(path, str) or not path.strip():
        raise InvalidPath(f"相对路径不能为空: {path!r}")
    if len(path) > _MAX_PATH_LEN:
        raise InvalidPath(f"相对路径过长: {path[:60]!r}...")
    if path.startswith("/") or path.startswith("\\"):
        raise InvalidPath(f"必须是相对路径: {path!r}")

    # Windows 风格反斜杠也视作分隔符，统一成 POSIX 形式。
    unified = path.replace("\\", "/")
    parts: list[str] = []
    for raw in unified.split("/"):
        if raw in ("", "."):
            continue
        if raw == "..":
            raise InvalidPath(f"相对路径不能包含 '..': {path!r}")
        if "\x00" in raw:
            raise InvalidPath(f"相对路径包含非法字符: {path!r}")
        parts.append(raw)
    if not parts:
        raise InvalidPath(f"相对路径没有有效组成部分: {path!r}")
    return "/".join(parts)


def relpath_to_fs(relpath: str, root: str) -> str:
    """把库内 POSIX 相对路径映射到 ``root`` 下的宿主文件系统路径。"""

    return os.path.join(root, *relpath.split("/"))


def object_relpath(sha256_hex: str) -> str:
    """按哈希前两位分片，避免单目录条目过多。"""

    return os.path.join("objects", sha256_hex[:2], sha256_hex)


def iter_regular_files(root: str):
    """遍历 ``root`` 下的普通文件，产出 ``(POSIX 相对路径, 绝对路径)``。

    目录、符号链接、设备文件等非常规文件一律跳过（只备份普通文件）。
    """

    root = os.path.abspath(root)
    for dirpath, dirnames, filenames in os.walk(root):
        # 排序让备份顺序确定，便于测试与排查。
        dirnames.sort()
        filenames.sort()
        for name in filenames:
            abs_path = os.path.join(dirpath, name)
            if os.path.islink(abs_path) or not os.path.isfile(abs_path):
                continue
            rel = os.path.relpath(abs_path, root).replace(os.sep, "/")
            yield rel, abs_path

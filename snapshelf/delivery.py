"""恢复交付的原子发布与交付凭据（delivery receipt）。

正确性模型
==========

* 暂存目录 ``{dest}.snapshelf-stage-{job_id}`` 与目标目录 ``dest`` 位于同一
  父目录（同一文件系统），发布用 Linux ``renameat2(RENAME_NOREPLACE)`` 做
  **原子且不覆盖**的改名：目标一旦已存在（哪怕只是另一个进程刚创建的空
  目录），发布直接失败并返回 ``EEXIST``，绝不会覆盖用户目录。
* 交付凭据写在库内 ``meta/restore-receipts/{job_id}.json``，**不在成品
  目录树内**，因此：
  - 不可能与任何素材相对路径同名（旧实现把作业标记写进暂存树根，素材若
    同名会被标记覆盖/误删，导致报告文件数与实际不一致）；
  - 强杀发生在"发布成功、作业尚未提交"的窗口时，凭据已落盘，重开库的
    孤儿清理可以凭它核验成品目录并把作业对账为已交付，而不是删掉成品。
"""

from __future__ import annotations

import errno
import json
import os
import tempfile
from typing import Any

from .storage import hash_file

_RECEIPT_DIRNAME = os.path.join("meta", "restore-receipts")


def receipts_dir(library_root: str) -> str:
    return os.path.join(library_root, _RECEIPT_DIRNAME)


def receipt_path(library_root: str, job_id: int) -> str:
    return os.path.join(receipts_dir(library_root), f"{job_id}.json")


def write_receipt(library_root: str, job_id: int, receipt: dict[str, Any]) -> str:
    """原子写入交付凭据（同目录临时文件 + rename），并 fsync 落盘。"""

    directory = receipts_dir(library_root)
    os.makedirs(directory, exist_ok=True)
    final = receipt_path(library_root, job_id)
    fd, tmp = tempfile.mkstemp(prefix=".receipt-", suffix=".tmp", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(receipt, fh, ensure_ascii=False, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, final)
        _fsync_dir(directory)
    except BaseException:
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass
        raise
    return final


def read_receipt(library_root: str, job_id: int) -> dict[str, Any] | None:
    path = receipt_path(library_root, job_id)
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return None
    if not isinstance(data, dict):
        return None
    return data


def remove_receipt(library_root: str, job_id: int) -> None:
    try:
        os.unlink(receipt_path(library_root, job_id))
    except FileNotFoundError:
        pass
    except OSError:
        pass


def clean_tmp_receipts(library_root: str) -> int:
    """清理凭据目录下发布半途遗留的临时文件（SIGKILL 可能绕过写入方清理）。"""

    directory = receipts_dir(library_root)
    if not os.path.isdir(directory):
        return 0
    removed = 0
    for name in os.listdir(directory):
        if name.startswith(".receipt-") and name.endswith(".tmp"):
            try:
                os.unlink(os.path.join(directory, name))
                removed += 1
            except FileNotFoundError:
                pass
            except OSError:
                pass
    return removed


def _fsync_dir(directory: str) -> None:
    """尽量 fsync 目录，保证 rename 持久化（某些平台/文件系统不支持则忽略）。"""

    try:
        fd = os.open(directory, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def atomic_publish_directory(stage: str, dest: str) -> None:
    """把 ``stage`` 原子发布为 ``dest``，且绝不覆盖已存在的目标。

    Linux 上优先使用 ``renameat2(RENAME_NOREPLACE)``：改名与"目标不存在"
    检查是同一个内核操作，彻底消除"检查后、改名前另一进程创建目标（含空
    目录）"的竞态。不支持的平台退化为 ``lexists`` 检查 + ``os.rename``。

    目标已存在时抛 ``FileExistsError``（``errno.EEXIST``）。
    """

    if os.name == "posix" and hasattr(os, "uname"):
        try:
            import ctypes
            import ctypes.util

            libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
            renameat2 = libc.renameat2
            renameat2.argtypes = [
                ctypes.c_int,
                ctypes.c_char_p,
                ctypes.c_int,
                ctypes.c_char_p,
                ctypes.c_uint,
            ]
            renameat2.restype = ctypes.c_int
            AT_FDCWD = -100
            RENAME_NOREPLACE = 1
            rc = renameat2(
                AT_FDCWD,
                os.fsencode(stage),
                AT_FDCWD,
                os.fsencode(dest),
                RENAME_NOREPLACE,
            )
            if rc == 0:
                return
            err = ctypes.get_errno()
            if err == errno.ENOSYS:
                # 内核/ libc 不支持 renameat2，走可移植回退。
                pass
            else:
                raise FileExistsError(err, os.strerror(err), dest)
        except FileExistsError:
            raise
        except (OSError, AttributeError):
            # ctypes 不可用等异常情况走回退。
            pass

    # 可移植回退：检查与改名之间仍有理论窗口，但在本项目目标平台（Linux）
    # 上永远走上面的 renameat2 路径。
    if os.path.lexists(dest):
        raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), dest)
    os.rename(stage, dest)


def iter_regular_files(root: str):
    """产出 ``root`` 下普通文件的 ``(POSIX 相对路径, 绝对路径, 大小, sha256)``。"""

    for dirpath, _dirnames, filenames in os.walk(root):
        for name in sorted(filenames):
            abs_path = os.path.join(dirpath, name)
            if os.path.islink(abs_path) or not os.path.isfile(abs_path):
                continue
            rel = os.path.relpath(abs_path, root).replace(os.sep, "/")
            sha, size = hash_file(abs_path)
            yield rel, abs_path, size, sha


def count_regular_files(root: str) -> int:
    """统计目录树中的普通文件数（不把目录/符号链接计入）。"""

    count = 0
    for dirpath, _dirnames, filenames in os.walk(root):
        for name in filenames:
            path = os.path.join(dirpath, name)
            try:
                if os.path.isfile(path) and not os.path.islink(path):
                    count += 1
            except OSError:
                continue
    return count


def verify_receipt(dest: str, receipt: dict[str, Any]) -> tuple[bool, list[str]]:
    """核验已发布目录与交付凭据一致。

    比对文件相对路径集合、尺寸与 SHA-256。返回 ``(是否一致, 问题描述列表)``。
    """

    problems: list[str] = []
    expected = {
        str(item["relpath"]): (int(item["size"]), str(item["sha256"]))
        for item in receipt.get("files", [])
    }
    actual: dict[str, tuple[int, str]] = {}
    if os.path.isdir(dest):
        for rel, _abs, size, sha in iter_regular_files(dest):
            actual[rel] = (size, sha)

    if set(actual) != set(expected):
        missing = sorted(set(expected) - set(actual))
        extra = sorted(set(actual) - set(expected))
        if missing:
            problems.append(f"成品缺少凭据登记的文件: {missing}")
        if extra:
            problems.append(f"成品出现凭据未登记的文件: {extra}")

    for rel in sorted(set(actual) & set(expected)):
        size, sha = actual[rel]
        exp_size, exp_sha = expected[rel]
        if size != exp_size:
            problems.append(f"{rel} 尺寸不符（凭据 {exp_size}，实际 {size}）")
        elif sha != exp_sha:
            problems.append(f"{rel} 哈希不符（凭据 {exp_sha[:12]}…，实际 {sha[:12]}…）")

    if int(receipt.get("file_count", -1)) != len(expected):
        problems.append(
            f"凭据 file_count={receipt.get('file_count')} 与清单条目 {len(expected)} 不一致"
        )
    return not problems, problems

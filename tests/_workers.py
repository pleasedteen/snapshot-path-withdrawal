"""多进程测试用的顶层 worker（spawn 要求函数可 pickle，必须放在模块顶层）。

这些 worker 会在完成"受理"后、搬运数据前硬退出（os._exit），
模拟进程被 SIGKILL 强制结束，不执行任何 finally / atexit。
"""

from __future__ import annotations

import json
import os
import sys
import time

# 允许 spawn 出来的子进程导入工作区里的 snapshelf。
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from snapshelf import SnapshotLibrary  # noqa: E402
import snapshelf.storage as storage  # noqa: E402


def backup_then_kill(library_root: str, source_dir: str, ready_file: str) -> None:
    lib = SnapshotLibrary(library_root, auto_reap=False)
    accepted = lib.begin_backup(source_dir)
    # 受理已落盘：写出版本号通知主进程，然后立刻硬退出（不搬运）。
    with open(ready_file, "w", encoding="utf-8") as fh:
        fh.write(str(accepted.version))
    fh = None  # noqa: F841
    time.sleep(0.05)
    os._exit(9)


def restore_then_kill(
    library_root: str, version: int, dest_dir: str, ready_file: str
) -> None:
    lib = SnapshotLibrary(library_root, auto_reap=False)
    job = lib.begin_restore(version, dest_dir)
    with open(ready_file, "w", encoding="utf-8") as fh:
        fh.write(str(job.id))
    time.sleep(0.05)
    os._exit(9)


def concurrent_backup(library_root: str, source_dir: str, tag: str) -> int:
    """供多进程并发备份使用：返回新建的版本号。"""
    lib = SnapshotLibrary(library_root)
    result = lib.backup_directory(source_dir)
    lib.close()
    return result.version


def _write_file(path: str, content: str) -> None:
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(content)
        fh.flush()
        os.fsync(fh.fileno())


def restore_read_then_pause_for_repair(
    library_root: str,
    version: int,
    dest_dir: str,
    ready_file: str,
    proceed_file: str,
    result_file: str,
) -> None:
    """交错用 worker：恢复真实读完坏副本后在核验返回前暂停。

    通过包装 ``snapshelf.storage.verify_object`` 制造同步点（包装发生在
    子进程内，不影响主进程）：底层核验已真实读取坏载荷并得到坏结果，
    此时写 ready 并等待主进程完成"同内容完好素材的正常备份修复"，
    然后才放行迟到的坏结果。结果写入 result_file，worker 自身正常退出。
    """

    real_verify = storage.verify_object

    def paused_verify(root: str, sha256_hex: str, expected_size) -> str | None:
        reason = real_verify(root, sha256_hex, expected_size)
        # 通知主进程：坏副本已被实际读完（reason 非 None 即确证读到坏字节）。
        _write_file(ready_file, f"{sha256_hex}\t{reason or 'ok'}")
        # 暂停，直到主进程把修复备份走完（proceed 文件出现）。
        for _ in range(1000):
            if os.path.exists(proceed_file):
                break
            time.sleep(0.02)
        return reason

    storage.verify_object = paused_verify

    lib = SnapshotLibrary(library_root, stale_age=0.5)
    outcome = "ok"
    try:
        lib.restore_version(version, dest_dir)
    except Exception as exc:  # noqa: BLE001 - 测试需要把任何结果回传主进程
        outcome = f"{type(exc).__name__}:{getattr(exc, 'corrupted', exc)}"
    finally:
        lib.close()
    _write_file(result_file, outcome)


def reopen_restore_count_reads(
    library_root: str,
    version: int,
    dest_dir: str,
    bad_object_path: str,
    result_file: str,
) -> None:
    """重开库的全新进程：计量恢复过程中对各对象的实际读取字节数。

    库内已有 ``corrupt=1`` 裁决时，恢复必须直接拒绝且完全不打开坏载荷；
    用包装 ``hash_file`` 记录每个被哈希读取的路径与字节量来验证。
    """

    reads: list[tuple[str, int]] = []
    real_hash = storage.hash_file

    def counting_hash(path: str):
        digest, size = real_hash(path)
        reads.append((os.path.abspath(path), size))
        return digest, size

    storage.hash_file = counting_hash

    lib = SnapshotLibrary(library_root, stale_age=0.5)
    outcome = "ok"
    try:
        lib.restore_version(version, dest_dir)
    except Exception as exc:  # noqa: BLE001
        outcome = type(exc).__name__
    finally:
        lib.close()

    bad_abs = os.path.abspath(bad_object_path)
    bad_read_bytes = sum(n for path, n in reads if path == bad_abs)
    with open(result_file, "w", encoding="utf-8") as fh:
        json.dump(
            {
                "outcome": outcome,
                "bad_read_bytes": bad_read_bytes,
                "reads": reads,
            },
            fh,
        )


def repair_backup_kill_at(
    library_root: str,
    source_dir: str,
    ready_file: str,
    point: str,
    target_sha: str = "",
) -> None:
    """修复备份进行到指定原子边界时硬退出（等价 SIGKILL，无 finally）。

    point="before_replace"：目标对象的临时发布刚被拦截、正式坏副本尚未被
        替换时 ``os._exit``；
    point="after_replace"：完好字节已通过 ``os.replace`` 原子替换正式对象、
        但备份清单/objects 裁决尚未提交时 ``os._exit``。
    """

    real_publish = storage.atomic_publish

    def kill_wrap(source_path: str, final_path: str) -> None:
        if target_sha and target_sha not in final_path:
            real_publish(source_path, final_path)
            return
        if point == "before_replace":
            _write_file(ready_file, "before_replace")
            time.sleep(0.05)
            os._exit(9)
        if point == "after_replace":
            real_publish(source_path, final_path)  # 原子替换已完成
            _write_file(ready_file, "after_replace")
            time.sleep(0.05)
            os._exit(9)
        raise ValueError(f"unknown kill point: {point}")

    storage.atomic_publish = kill_wrap
    lib = SnapshotLibrary(library_root, auto_reap=False)
    # 正常备份入口：修复逻辑就发生在这条标准路径里。
    lib.backup_directory(source_dir)
    lib.close()

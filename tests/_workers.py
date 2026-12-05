"""多进程测试用的顶层 worker（spawn 要求函数可 pickle，必须放在模块顶层）。

这些 worker 会在完成"受理"后、搬运数据前硬退出（os._exit），
模拟进程被 SIGKILL 强制结束，不执行任何 finally / atexit。
"""

from __future__ import annotations

import os
import signal
import sys
import time

# 允许 spawn 出来的子进程导入工作区里的 snapshelf。
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from snapshelf import SnapshotLibrary  # noqa: E402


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


def gc_kill_after_deleted(
    library_root: str,
    ready_file: str,
    kill_after: int = 2,
    poll_timeout: float = 20.0,  # 保留参数以兼容旧调用；确定性夹具不再轮询
) -> None:
    """强杀夹具：真实执行 ``complete_gc``，在精确处理完 ``kill_after`` 个
    对象（台账已落终态）的回调点，对自己发送 ``SIGKILL``。

    与 ``backup_then_kill`` 一样不执行任何 finally / atexit；这是真正的
    SIGKILL（父进程看到 exitcode=-9），内核释放 fcntl 锁，已提交的
    gc_deletions 台账行保留。作业号在受理后立即写入 ready 文件，
    供主进程按号查询。kill 点位于对象迭代边界；pending 意图窗口的
    对账分支由 tests.test_gc_ledger 中的确定性用例覆盖。
    """
    lib = SnapshotLibrary(library_root, auto_reap=False, stale_age=0.5)
    job = lib.begin_gc()
    with open(ready_file, "w", encoding="utf-8") as fh:
        fh.write(str(job.id))

    def _kill_at_boundary(done: int, total: int, record) -> None:
        if done >= kill_after:
            # 回调运行在 complete_gc 的删除循环内：此刻前 kill_after 个
            # 对象均已 unlink 且台账终态已提交。
            os.kill(os.getpid(), signal.SIGKILL)

    # 正常情况下回调会直接 SIGKILL 本进程，不会返回。
    lib.complete_gc(job.id, on_object=_kill_at_boundary)
    # 候选对象少于 kill_after 时 GC 会正常完成：夹具语义不成立，硬退出。
    os._exit(4)


def republish_same_content(
    library_root: str,
    source_dir: str,
    opened_file: str,
    go_file: str,
    done_file: str,
) -> None:
    """“另一个已开库的进程”：先打开库实例并报备，等待 go 信号后，
    用同一份源目录重新备份（内容寻址下会重新发布被旧 GC 删掉的同哈希对象）。
    """
    lib = SnapshotLibrary(library_root, auto_reap=False)
    with open(opened_file, "w", encoding="utf-8") as fh:
        fh.write("opened")
    for _ in range(1000):  # 最多等 20s
        if os.path.exists(go_file):
            break
        time.sleep(0.02)
    else:
        os._exit(3)
    result = lib.backup_directory(source_dir)
    with open(done_file, "w", encoding="utf-8") as fh:
        fh.write(str(result.version))
    lib.close()

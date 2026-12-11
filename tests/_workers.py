"""多进程测试用的顶层 worker（spawn 要求函数可 pickle，必须放在模块顶层）。

这些 worker 会在完成"受理"后、搬运数据前硬退出（os._exit），
模拟进程被 SIGKILL 强制结束，不执行任何 finally / atexit。
"""

from __future__ import annotations

import os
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


def backup_then_gc_in_new_process(
    library_root: str,
    source_dir: str,
    result_file: str,
) -> None:
    """新进程：打开库 -> 备份整个源目录 -> 回收，记录耗时与库体积。

    这是题述“从空库起步、新进程从启动到回收完成”的端到端计时路径。
    不创建额外对象：完整走库的公开 API。
    """

    import time

    t0 = time.monotonic()
    lib = SnapshotLibrary(library_root)
    try:
        lib.backup_directory(source_dir)
        lib.garbage_collect()
    finally:
        lib.close()
    elapsed = time.monotonic() - t0
    with open(result_file, "w", encoding="utf-8") as fh:
        fh.write(f"{elapsed:.6f}")


def restore_pause_midway(
    library_root: str,
    version: int,
    dest_dir: str,
    ready_file: str,
    resume_file: str,
) -> None:
    """执行一次真实恢复，在“已复制部分文件”后暂停，等待 resume_file。"""

    import shutil

    lib = SnapshotLibrary(library_root, auto_reap=False)
    job = lib.begin_restore(version, dest_dir)
    real_copy = shutil.copyfile
    copies = {"n": 0}

    def paused_copy(src, dst, *a, **kw):
        result = real_copy(src, dst, *a, **kw)
        copies["n"] += 1
        if copies["n"] == 1:
            _write_text(ready_file, str(job.id))
            _wait_for(resume_file)
        return result

    shutil.copyfile = paused_copy
    try:
        lib.complete_restore(job.id)
    finally:
        shutil.copyfile = real_copy
        lib.close()


def restore_then_kill_midway(
    library_root: str, version: int, dest_dir: str, ready_file: str
) -> None:
    """执行恢复并在“已复制部分文件”后硬退出，留下暂存半成品。"""

    import shutil

    lib = SnapshotLibrary(library_root, auto_reap=False)
    job = lib.begin_restore(version, dest_dir)
    real_copy = shutil.copyfile
    copies = {"n": 0}

    def killing_copy(src, dst, *a, **kw):
        result = real_copy(src, dst, *a, **kw)
        copies["n"] += 1
        if copies["n"] == 1:
            _write_text(ready_file, str(job.id))
            time.sleep(0.05)
            os._exit(9)
        return result

    shutil.copyfile = killing_copy
    lib.complete_restore(job.id)


def gc_and_report(
    library_root: str, result_file: str
) -> None:
    """在独立进程里执行一次回收，写出耗时（秒）与报告字段。"""

    import time

    t0 = time.monotonic()
    lib = SnapshotLibrary(library_root)
    try:
        report = lib.garbage_collect()
    finally:
        lib.close()
    elapsed = time.monotonic() - t0
    with open(result_file, "w", encoding="utf-8") as fh:
        fh.write(
            f"{elapsed:.6f},{report.deleted_objects},"
            f"{report.reachable_objects},{report.live_jobs}"
        )


def backup_pause_between_files(
    library_root: str,
    source_dir: str,
    ready_file: str,
    resume_file: str,
    result_file: str,
    pause_before_index: int = 1,
) -> None:
    """执行一次真实备份，在“已搬入部分素材、正等待读取下一个文件”处暂停。

    实现方式是给 ``storage.hash_file`` 装一个计数包装：第 ``pause_before_index``
    次调用时（此时前序文件对象已发布、钉住已登记），写出 ``ready_file`` 并
    阻塞等待 ``resume_file`` 出现，然后才真正读取该文件。恢复后继续正常
    备份，把版本号写入 ``result_file``。
    """

    from snapshelf import storage

    lib = SnapshotLibrary(library_root, auto_reap=False)
    accepted = lib.begin_backup(source_dir)
    real_hash = storage.hash_file
    calls = {"n": 0}

    def paused_hash(path: str):
        calls["n"] += 1
        if calls["n"] == pause_before_index:
            _write_text(ready_file, str(accepted.version))
            _wait_for(resume_file)
        return real_hash(path)

    storage.hash_file = paused_hash
    try:
        lib.complete_backup(accepted.job.id)
    finally:
        storage.hash_file = real_hash
    _write_text(result_file, str(accepted.version))
    lib.close()


def _write_text(path: str, text: str) -> None:
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(text)


def _wait_for(path: str) -> None:
    for _ in range(3000):
        if os.path.exists(path):
            return
        time.sleep(0.01)
    raise RuntimeError(f"等待文件超时: {path}")

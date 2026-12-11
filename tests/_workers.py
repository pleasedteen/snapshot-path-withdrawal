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


def inventory_reader(library_root: str, ready_file: str, log_file: str) -> None:
    """盘点程序：在同一个 SQLite 只读事务里反复查询已确认版本号。

    事务快照在首次查询时建立（主进程保证此刻只有首版已确认），之后
    无论前台提交多少新版本、落多少撤回，本事务都只能看到首版。
    每轮查询结果追加到日志文件，供主进程在校验后 SIGKILL 本进程。
    """
    import sqlite3

    db_path = os.path.join(library_root, "meta", "snapshots.db")
    conn = sqlite3.connect(db_path, timeout=30.0, isolation_level=None)
    conn.execute("PRAGMA busy_timeout=30000")
    query = (
        "SELECT v.version FROM versions v JOIN jobs j ON j.id=v.job_id"
        " WHERE j.state='committed' ORDER BY v.version"
    )
    conn.execute("BEGIN")
    first = [row[0] for row in conn.execute(query)]
    with open(ready_file, "w", encoding="utf-8") as fh:
        fh.write(",".join(map(str, first)))
    with open(log_file, "a", encoding="utf-8") as log:
        while True:
            seen = [row[0] for row in conn.execute(query)]
            log.write(",".join(map(str, seen)) + "\n")
            log.flush()
            time.sleep(0.05)

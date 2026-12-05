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


# ---------------------------------------------------------------------- #
# 交错 / 强杀恢复验证专用 worker
# ---------------------------------------------------------------------- #

def _wait_for_file(path: str, timeout: float = 60.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if os.path.exists(path):
            return True
        time.sleep(0.02)
    return os.path.exists(path)


def _write_json(path: str, payload: dict) -> None:
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False)


class CheckpointRestoreLibrary(SnapshotLibrary):
    """在恢复的确定性检查点上暂停或硬退出的库。

    - ``restore_after_stage``：暂存目录已完整构建、尚未进入发布屏障。
      此时仍持有恢复的共享库锁，正好模拟"搬运暂停"。
    - ``restore_after_publish``：已原子改名发布、作业尚未提交。
    """

    def __init__(
        self,
        library_root: str,
        *,
        ready_file: str,
        continue_file: str | None = None,
        kill_point: str | None = None,
        **kwargs,
    ):
        kwargs.setdefault("auto_reap", False)
        super().__init__(library_root, **kwargs)
        self._ready_file = ready_file
        self._continue_file = continue_file
        self._kill_point = kill_point
        self.restore_job_id: int | None = None

    def _emit_ready(self) -> None:
        try:
            with open(self._ready_file, "w", encoding="utf-8") as fh:
                fh.write(str(self.restore_job_id or ""))
        except OSError:
            pass

    def _checkpoint(self, name: str) -> None:
        if name == "restore_after_stage":
            self._emit_ready()
            if self._kill_point == "stage":
                # 模拟搬运/发布前被 SIGKILL：暂存留在磁盘上。
                time.sleep(0.05)
                os._exit(9)
            if self._continue_file is not None:
                _wait_for_file(self._continue_file)
        elif name == "restore_after_publish":
            self._emit_ready()
            if self._kill_point == "publish":
                # 模拟"成品已发布、作业提交前"被 SIGKILL。
                time.sleep(0.05)
                os._exit(9)


def restore_pause_worker(
    library_root: str,
    version: int,
    dest_dir: str,
    ready_file: str,
    continue_file: str,
    result_file: str,
) -> None:
    """受理并执行恢复，在暂存完成后暂停等待 continue 文件，再完成交付。

    结果（成功计数或异常类型）写入 ``result_file``，进程始终以 0 退出，
    便于主测试断言交错后的真实结局。
    """
    lib = CheckpointRestoreLibrary(
        library_root, ready_file=ready_file, continue_file=continue_file
    )
    job = lib.begin_restore(version, dest_dir)
    lib.restore_job_id = job.id
    try:
        result = lib.complete_restore(job.id)
        _write_json(
            result_file,
            {
                "ok": True,
                "job_id": job.id,
                "delivered": result.delivered_files,
                "target": result.target,
            },
        )
    except BaseException as exc:  # noqa: BLE001 - 测试需要捕获并回传结局
        _write_json(
            result_file,
            {
                "ok": False,
                "job_id": job.id,
                "error": type(exc).__name__,
                "message": str(exc),
            },
        )
    finally:
        lib.close()


def restore_kill_at_stage_worker(
    library_root: str, version: int, dest_dir: str, ready_file: str
) -> None:
    """恢复暂存完成后立即硬退出（未发布）。"""
    lib = CheckpointRestoreLibrary(
        library_root, ready_file=ready_file, kill_point="stage"
    )
    job = lib.begin_restore(version, dest_dir)
    lib.restore_job_id = job.id
    lib.complete_restore(job.id)  # 不会返回


def restore_kill_after_publish_worker(
    library_root: str, version: int, dest_dir: str, ready_file: str
) -> None:
    """成品已原子发布、作业提交前立即硬退出（已交付未对账）。"""
    lib = CheckpointRestoreLibrary(
        library_root, ready_file=ready_file, kill_point="publish"
    )
    job = lib.begin_restore(version, dest_dir)
    lib.restore_job_id = job.id
    lib.complete_restore(job.id)  # 不会返回

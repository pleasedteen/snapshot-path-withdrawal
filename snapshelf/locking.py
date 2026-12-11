"""库级文件锁（fcntl 共享/排他锁，进程死亡由内核自动释放）。"""

from __future__ import annotations

import errno
import fcntl
import os
import time
from contextlib import contextmanager

from .errors import LibraryBusy


def job_lease_path(library_root: str, job_id: int) -> str:
    """在途作业租约锁文件路径（位于 ``meta/jobs`` 下）。"""

    return os.path.join(library_root, "meta", "jobs", f"{job_id}.lock")


def try_acquire_job_lease(path: str) -> int | None:
    """非阻塞地取得某在途作业的租约锁；被其他进程持有时返回 ``None``。

    进程被 ``SIGKILL``/``SIGSTOP`` 时内核维护该锁：被强杀即自动释放，
    从而可被回收进程立即判定为孤儿；仍存活（哪怕被暂停）则不会释放。
    """

    os.makedirs(os.path.dirname(path), exist_ok=True)
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        os.close(fd)
        if exc.errno in (errno.EAGAIN, errno.EACCES):
            return None
        raise
    return fd


def release_job_lease(fd: int) -> None:
    try:
        fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


class LibraryLock:
    """封装 ``meta/lock`` 上的 BSD 锁。

    - 共享锁（``LOCK_SH``）：备份搬运、恢复搬运阶段持有，多个进程可并发；
    - 排他锁（``LOCK_EX``）：回收、启动清理时持有，期间阻止有效载荷增删；
    - 进程被 ``SIGKILL`` 等强制结束时，内核自动释放锁，不会死锁。
    """

    def __init__(self, lock_path: str):
        self._path = lock_path
        self._fd: int | None = None

    def _acquire_blocking(self, fd: int, exclusive: bool, timeout: float) -> None:
        flag = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            try:
                fcntl.flock(fd, flag | fcntl.LOCK_NB)
                return
            except OSError as exc:
                if exc.errno not in (errno.EAGAIN, errno.EACCES):
                    raise
                if time.monotonic() >= deadline:
                    os.close(fd)
                    raise LibraryBusy(
                        f"等待库{'排他' if exclusive else '共享'}锁超时（{timeout}s），"
                        "可能有回收正在进行"
                    ) from exc
                time.sleep(0.02)

    @contextmanager
    def shared(self, timeout: float = 60.0):
        fd = os.open(self._path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            self._acquire_blocking(fd, exclusive=False, timeout=timeout)
            try:
                yield
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)

    @contextmanager
    def exclusive(self, timeout: float = 60.0):
        fd = os.open(self._path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            self._acquire_blocking(fd, exclusive=True, timeout=timeout)
            try:
                yield
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)

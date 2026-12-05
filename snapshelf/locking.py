"""库级文件锁（fcntl 共享/排他锁，进程死亡由内核自动释放）。"""

from __future__ import annotations

import errno
import fcntl
import os
import time
from contextlib import contextmanager

from .errors import LibraryBusy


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
                    # 不在此关闭 fd：fd 由调用方的上下文管理器统一关闭，
                    # 否则外层 finally 会二次 close 并抛出 EBADF 掩盖本异常。
                    raise LibraryBusy(
                        f"等待库{'排他' if exclusive else '共享'}锁超时（{timeout}s），"
                        "可能有回收或搬运正在进行"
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

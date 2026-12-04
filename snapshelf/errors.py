"""snapshelf 异常类型。"""

from __future__ import annotations


class SnapShelfError(Exception):
    """所有快照库错误的基类。"""


class LibraryBusy(SnapShelfError):
    """在限定时间内无法取得库级文件锁（另一个进程正独占库，例如回收）。"""


class RestoreConflict(SnapShelfError):
    """恢复目标目录已存在；恢复只允许交付到全新目录。"""


class PayloadCorrupted(SnapShelfError):
    """恢复所需的有效载荷缺失或与登记的哈希不符。

    :param corrupted: 受影响的 ``(相对路径, 版本号, 对象哈希, 原因)`` 列表
    """

    def __init__(self, message: str, corrupted: list[tuple]):
        super().__init__(message)
        self.corrupted = corrupted


class LibraryClosed(SnapShelfError):
    """库已关闭，不能再执行操作。"""


class InvalidPath(SnapShelfError):
    """相对路径不合法（绝对路径、包含 ``..``、空路径等）。"""

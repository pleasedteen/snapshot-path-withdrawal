"""修订稿多进程测试用的顶层 worker（spawn 要求可 pickle，必须在模块顶层）。

这些 worker 全部通过公开的 ``SnapshotLibrary`` / ``RevisionDraft`` API
操作同一个库与同一个稿，用于验证：
* 多进程并发写同一稿的不同区间，修改互不丢失；
* 同一区间的写入按确认顺序后写覆盖；
* 写入进程被 SIGKILL 强退后，已确认补丁在重开库后完整保留。
"""

from __future__ import annotations

import os
import sys
import time

# 允许 spawn 出来的子进程导入工作区里的 snapshelf。
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from snapshelf import SnapshotLibrary  # noqa: E402


def write_ranges(libdir: str, draft_id: int, ranges: list[tuple[int, bytes]]) -> None:
    """打开库与稿，依次写入若干 ``(offset, data)`` 区间后正常退出。"""

    lib = SnapshotLibrary(libdir)
    try:
        draft = lib.get_draft(draft_id)
        for offset, data in ranges:
            ack = draft.write(offset, data)
            if not int(ack) >= 0:  # 确认序号合法即可
                raise RuntimeError("write ack invalid")
    finally:
        lib.close()


def write_one_range(
    libdir: str,
    draft_id: int,
    offset: int,
    data: bytes,
    ready_file: str,
) -> None:
    """写一笔并把确认结果写入 ready 文件，然后正常退出。"""

    lib = SnapshotLibrary(libdir)
    try:
        draft = lib.get_draft(draft_id)
        ack = draft.write(offset, data)
        with open(ready_file, "w", encoding="utf-8") as fh:
            fh.write(f"{int(ack)}\n")
    finally:
        lib.close()


def write_ranges_then_park(
    libdir: str,
    draft_id: int,
    ranges: list[tuple[int, bytes]],
    ready_file: str,
) -> None:
    """写完所有区间、落 ready 标记后挂起，等待父进程 SIGKILL。

    与 ``tests/_workers.py`` 的崩溃夹具一致：不执行任何 finally / atexit，
    真实模拟写入进程被强制结束。每笔写入都已独立提交，属于"先前确认的修改"。
    """

    lib = SnapshotLibrary(libdir, stale_age=0.5)
    draft = lib.get_draft(draft_id)
    for offset, data in ranges:
        draft.write(offset, data)
    with open(ready_file, "w", encoding="utf-8") as fh:
        fh.write(f"{len(ranges)}\n")
    while True:
        time.sleep(1)


def write_same_range_twice_in_two_processes(
    libdir: str,
    draft_id: int,
    offset: int,
    data_a: bytes,
    data_b: bytes,
    ready_a: str,
    ready_b: str,
) -> None:
    """占位：实际同区间串行覆盖用例由两个 ``write_one_range`` 进程编排。"""

    raise NotImplementedError

#!/usr/bin/env python3
"""回收台账强杀验收：只跑 tests.test_gc_ledger（含真实 SIGKILL 夹具）。

在项目根目录执行：

    python3 -I acceptance_gc_ledger.py

预算 80 秒；全部通过时打印“验收通过”，否则以非零码退出。
本脚本是任务要求的“本地强杀夹具验收”入口；全套测试仍用 run_tests.py。
"""

from __future__ import annotations

import os
import sys
import time
import unittest

_PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

BUDGET_SECONDS = 80.0


def main() -> int:
    start = time.monotonic()
    suite = unittest.TestLoader().loadTestsFromName("tests.test_gc_ledger")
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    elapsed = time.monotonic() - start

    print("\n" + "=" * 72)
    print(
        f"回收台账验收：运行 {result.testsRun} 个用例 | "
        f"失败 {len(result.failures)} | 错误 {len(result.errors)} | "
        f"跳过 {len(result.skipped)} | 耗时 {elapsed:.1f}s"
        f"（预算 {BUDGET_SECONDS:.0f}s）"
    )
    ok = result.wasSuccessful() and elapsed <= BUDGET_SECONDS
    if ok:
        print("验收通过：强杀中断的回收可按作业号查账，删除/缺失可区分，")
        print("字节按删除当时长度计量，重开补账幂等，同内容重备份不影响旧账与恢复。")
    elif elapsed > BUDGET_SECONDS:
        print(f"验收超时：耗时 {elapsed:.1f}s 超过预算 {BUDGET_SECONDS:.0f}s")
    else:
        print("验收未通过：请查看上面的失败/错误输出。")
    print("=" * 72)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())

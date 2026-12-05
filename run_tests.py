#!/usr/bin/env python3
"""snapshelf 测试入口：纯标准库、无外部服务、结果可读。

用法（在项目根目录执行）：
    python3 run_tests.py
隔离模式（忽略环境变量与工作目录中的同名模块）：
    python3 -I run_tests.py
"""

from __future__ import annotations

import os
import sys
import time
import unittest

# 隔离模式（python3 -I）不会自动把脚本目录加入 sys.path，这里显式补上，
# 保证从任意工作目录、无论是否 -I 都能导入项目内的 snapshelf 与 tests。
_PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)


def main() -> int:
    start = time.monotonic()
    loader = unittest.TestLoader()
    # 发现 tests/ 下全部 test_*.py（含回收台账强杀夹具与后续新增用例）；
    # tests 是带 __init__.py 的包，top_level_dir 指向项目根以保证包名导入。
    suite = loader.discover(
        os.path.join(_PROJECT_ROOT, "tests"),
        pattern="test_*.py",
        top_level_dir=_PROJECT_ROOT,
    )
    runner = unittest.TextTestRunner(verbosity=2, descriptions=True)
    result = runner.run(suite)
    elapsed = time.monotonic() - start

    print("\n" + "=" * 68)
    print(
        f"运行 {result.testsRun} 个测试 | "
        f"失败 {len(result.failures)} | 错误 {len(result.errors)} | "
        f"跳过 {len(result.skipped)} | 耗时 {elapsed:.1f}s（预算 80s）"
    )
    print("=" * 68)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(main())

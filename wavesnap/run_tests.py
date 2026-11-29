#!/usr/bin/env python3
"""测试运行器：在 -I（隔离模式）下手动注入项目路径后运行全部测试。

用法：python3 -I run_tests.py
"""

import os
import sys
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))


def main():
    t0 = time.time()
    loader = unittest.TestLoader()
    suite = unittest.TestSuite()
    for module in ("tests.test_wavesnap", "tests.test_readpin"):
        suite.addTests(loader.loadTestsFromName(module))
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    elapsed = time.time() - t0
    print("\n总耗时 %.1f 秒（预算 80 秒）" % elapsed)
    if elapsed > 80:
        print("警告：测试耗时超过 80 秒预算")
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())

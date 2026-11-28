#!/usr/bin/env bash
# 一条命令运行全部测试，输出可读结果；全程本地夹具 + 嵌入式存储。
# 使用 -I 隔离模式，避免工作目录中的同名模块污染导入。
set -euo pipefail
cd "$(dirname "$0")"
exec python3 -I run_tests.py

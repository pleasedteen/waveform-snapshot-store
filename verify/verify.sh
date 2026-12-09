#!/usr/bin/env bash
# 一条本地命令验证题目全部要求（预算 80 秒）。
# -I 隔离模式：忽略环境变量注入的 sys.path，避免同名模块污染。
set -euo pipefail
exec python3 -I /workspace/verify/verify_scenario.py

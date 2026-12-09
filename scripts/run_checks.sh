#!/usr/bin/env bash
# 一键运行端到端自检（自动拉起临时服务并演练强杀重启恢复）
set -euo pipefail
cd "$(dirname "$0")/.."
exec python3 -I tests/scenario_test.py "$@"

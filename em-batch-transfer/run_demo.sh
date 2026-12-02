#!/usr/bin/env bash
# 一键复跑端到端演示：自动选端口、重建 data/demo，全程断言并打印核对结果。
set -euo pipefail
cd "$(dirname "$0")"
exec python3 demo/demo.py --ephemeral "$@"

#!/usr/bin/env bash
# 一键复跑端到端演示：自动选端口、重建 data/demo*，全程断言并打印核对结果。
# 1) demo/demo.py          原调拨 + 预约/核销体系演示
# 2) demo/demo_packages.py 可追溯电镜结果包发布/领取/撤回演示（本次新增）
set -euo pipefail
cd "$(dirname "$0")"

echo "########## 演示 1/2：联批调拨 + 预约核销 ##########"
python3 demo/demo.py --ephemeral "$@"

echo
echo "########## 演示 2/2：可追溯电镜结果包 ##########"
python3 demo/demo_packages.py

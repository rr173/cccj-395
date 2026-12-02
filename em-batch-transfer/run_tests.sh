#!/usr/bin/env bash
# 可复跑测试：纯 Python 标准库，无需 pip 安装任何依赖。
set -euo pipefail
cd "$(dirname "$0")"

echo "== Python =="
python3 --version
echo "== 单元/接口测试（真实 HTTP + 真实 SQLite，含子进程端到端演示） =="
# 发现 tests/test_*.py；tests 目录会被加入 sys.path，测试内以 _util 导入公共设施
exec python3 -m unittest discover -s tests -p 'test_*.py' -v "$@"

#!/usr/bin/env bash
# 停止 scripts/start_all.sh 启动的全部服务。
set -euo pipefail
cd "$(dirname "$0")/.."

stop_pidfile() {
  local name="$1"
  local pidfile="data/run/${name}.pid"
  if [ -f "$pidfile" ]; then
    local pid; pid="$(cat "$pidfile")"
    if kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
      for _ in $(seq 1 20); do kill -0 "$pid" 2>/dev/null || break; sleep 0.25; done
      kill -KILL "$pid" 2>/dev/null || true
      echo "stopped ${name} pid=${pid}"
    fi
    rm -f "$pidfile"
  fi
}

stop_pidfile operator
stop_pidfile station_S3
stop_pidfile station_S2
stop_pidfile station_S1

# 兜底：清理可能残留的本项目服务进程（仅匹配 emalliance 模块）
pkill -f "emalliance.station_server" 2>/dev/null || true
pkill -f "emalliance.operator_server" 2>/dev/null || true
echo "已全部停止。"

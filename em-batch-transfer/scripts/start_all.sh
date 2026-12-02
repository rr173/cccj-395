#!/usr/bin/env bash
# 按 config/stations.json 的固定端口手工启动三个站端服务和运营员。
# 日志在 data/logs/，PID 在 data/run/。停止用 scripts/stop_all.sh。
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data/stations data/operator data/logs data/run

CONFIG=config/stations.json

start_station() {
  local sid="$1"
  if [ -f "data/run/station_${sid}.pid" ] && kill -0 "$(cat "data/run/station_${sid}.pid")" 2>/dev/null; then
    echo "station ${sid} 已在运行 (pid=$(cat "data/run/station_${sid}.pid"))"
    return
  fi
  PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}" \
    nohup python3 -u -m emalliance.station_server --config "$CONFIG" --station-id "$sid" \
    > "data/logs/station_${sid}.log" 2>&1 &
  echo $! > "data/run/station_${sid}.pid"
  echo "started station ${sid} pid=$! log=data/logs/station_${sid}.log"
}

start_operator() {
  if [ -f data/run/operator.pid ] && kill -0 "$(cat data/run/operator.pid)" 2>/dev/null; then
    echo "operator 已在运行 (pid=$(cat data/run/operator.pid))"
    return
  fi
  PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}" \
    nohup python3 -u -m emalliance.operator_server --config "$CONFIG" \
    --port 8200 --db data/operator.db > data/logs/operator.log 2>&1 &
  echo $! > data/run/operator.pid
  echo "started operator pid=$! log=data/logs/operator.log"
}

start_station S1
start_station S2
start_station S3
sleep 1
start_operator

echo
echo "等待健康检查..."
for i in $(seq 1 30); do
  ok=1
  for url in http://127.0.0.1:8101/api/health http://127.0.0.1:8102/api/health \
             http://127.0.0.1:8103/api/health http://127.0.0.1:8200/api/health; do
    curl -fsS "$url" >/dev/null 2>&1 || ok=0
  done
  [ "$ok" = 1 ] && break
  sleep 0.5
done

curl -s http://127.0.0.1:8200/api/health; echo
echo "全部启动完成。示例："
echo "  python3 -m emalliance.ctl station-account --url http://127.0.0.1:8101"
echo "  python3 -m emalliance.ctl order-create --operator http://127.0.0.1:8200 \\"
echo "    --id T-MANUAL-1 --rows S1:S2:100,S2:S3:100"
echo "  python3 -m emalliance.ctl order-advance --operator http://127.0.0.1:8200 --id T-MANUAL-1"

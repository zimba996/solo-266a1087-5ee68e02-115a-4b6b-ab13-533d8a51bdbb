#!/usr/bin/env bash
# 本地（无 Docker）启动 1 发端 + 3 收端，unicast 模式，便于手动 curl 联调。
# 用法: bash scripts/local_dev.sh start | stop | logs
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export PYTHONPATH="$ROOT"
LOG_DIR=/tmp/udp_nc_logs
mkdir -p "$LOG_DIR"
TARGETS='{"r1":["127.0.0.1",5001],"r2":["127.0.0.1",5002],"r3":["127.0.0.1",5003]}'
BASE_URLS='{"r1":"http://127.0.0.1:8001","r2":"http://127.0.0.1:8002","r3":"http://127.0.0.1:8003"}'

start() {
  for rid in r1 r2 r3; do
    local n="${rid#r}"
    RECEIVER_ID="$rid" UDP_MODE=unicast UDP_PORT="500$n" SEND_BIND_PORT="510$n" \
      SENDER_REPLY=127.0.0.1:5005 UNICAST_TARGETS="$TARGETS" \
      python3 -m uvicorn app.receiver:app --host 127.0.0.1 --port "800$n" \
      --log-level warning >"$LOG_DIR/$rid.log" 2>&1 &
  done
  UDP_MODE=unicast SEND_BIND_PORT=5005 RECEIVER_BASE_URLS="$BASE_URLS" \
    UNICAST_TARGETS="$TARGETS" \
    python3 -m uvicorn app.sender:app --host 127.0.0.1 --port 8000 \
    --log-level warning >"$LOG_DIR/sender.log" 2>&1 &
  sleep 3
  curl -s http://127.0.0.1:8000/health && echo
}

stop() {
  # 只按精确命令行匹配本脚本启动的 uvicorn 进程
  for pid in $(pgrep -f "uvicorn app\.(sender|receiver):app" || true); do
    kill "$pid" 2>/dev/null || true
  done
  sleep 1
  for pid in $(pgrep -f "uvicorn app\.(sender|receiver):app" || true); do
    kill -9 "$pid" 2>/dev/null || true
  done
  echo stopped
}

case "${1:-start}" in
  start) start ;;
  stop) stop ;;
  logs) tail -f "$LOG_DIR"/*.log ;;
  *) echo "用法: $0 start|stop|logs"; exit 1 ;;
esac

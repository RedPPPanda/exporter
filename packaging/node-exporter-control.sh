#!/usr/bin/env bash
set -euo pipefail

APP_NAME="node-metrics-exporter"
BASE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEFAULT_BIN="$BASE_DIR/node-metrics-exporter-linux-amd64"
DEFAULT_CONFIG="$BASE_DIR/configs/node.yaml"
if [[ ! -x "$DEFAULT_BIN" && -x "$BASE_DIR/../dist/node-metrics-exporter-linux-amd64" ]]; then
  DEFAULT_BIN="$BASE_DIR/../dist/node-metrics-exporter-linux-amd64"
fi
if [[ ! -f "$DEFAULT_CONFIG" && -f "$BASE_DIR/../configs/node.yaml" ]]; then
  DEFAULT_CONFIG="$BASE_DIR/../configs/node.yaml"
fi
BIN="${BIN:-$DEFAULT_BIN}"
CONFIG="${CONFIG:-$DEFAULT_CONFIG}"
RUN_DIR="${RUN_DIR:-$BASE_DIR/run}"
LOG_DIR="${LOG_DIR:-$BASE_DIR/logs}"
PID_FILE="${PID_FILE:-$RUN_DIR/${APP_NAME}.pid}"
LOG_FILE="${LOG_FILE:-$LOG_DIR/${APP_NAME}.log}"

usage() {
  cat <<EOF
Usage: $0 {start|stop|restart|status|logs}

Environment overrides:
  BIN=$BIN
  CONFIG=$CONFIG
  RUN_DIR=$RUN_DIR
  LOG_DIR=$LOG_DIR
  PID_FILE=$PID_FILE
  LOG_FILE=$LOG_FILE
EOF
}

is_running() {
  [[ -f "$PID_FILE" ]] || return 1
  local pid
  pid="$(cat "$PID_FILE" 2>/dev/null || true)"
  [[ -n "$pid" ]] || return 1
  kill -0 "$pid" 2>/dev/null
}

start() {
  if is_running; then
    echo "$APP_NAME is already running, pid=$(cat "$PID_FILE")"
    return 0
  fi
  if [[ ! -x "$BIN" ]]; then
    echo "binary not found or not executable: $BIN" >&2
    exit 1
  fi
  if [[ ! -f "$CONFIG" ]]; then
    echo "config not found: $CONFIG" >&2
    exit 1
  fi

  mkdir -p "$RUN_DIR" "$LOG_DIR"
  nohup "$BIN" --config "$CONFIG" >>"$LOG_FILE" 2>&1 &
  local pid=$!
  echo "$pid" >"$PID_FILE"
  sleep 0.2

  if is_running; then
    echo "$APP_NAME started, pid=$pid"
    echo "log: $LOG_FILE"
  else
    echo "$APP_NAME failed to start, see log: $LOG_FILE" >&2
    rm -f "$PID_FILE"
    exit 1
  fi
}

stop() {
  if ! is_running; then
    echo "$APP_NAME is not running"
    rm -f "$PID_FILE"
    return 0
  fi

  local pid
  pid="$(cat "$PID_FILE")"
  echo "stopping $APP_NAME, pid=$pid"
  kill "$pid" 2>/dev/null || true

  for _ in $(seq 1 30); do
    if ! kill -0 "$pid" 2>/dev/null; then
      rm -f "$PID_FILE"
      echo "$APP_NAME stopped"
      return 0
    fi
    sleep 1
  done

  echo "process did not exit after 30s, killing pid=$pid"
  kill -9 "$pid" 2>/dev/null || true
  rm -f "$PID_FILE"
  echo "$APP_NAME killed"
}

status() {
  if is_running; then
    echo "$APP_NAME is running, pid=$(cat "$PID_FILE")"
    echo "bin: $BIN"
    echo "config: $CONFIG"
    echo "log: $LOG_FILE"
  else
    echo "$APP_NAME is not running"
  fi
}

logs() {
  mkdir -p "$LOG_DIR"
  touch "$LOG_FILE"
  tail -f "$LOG_FILE"
}

case "${1:-}" in
  start)
    start
    ;;
  stop)
    stop
    ;;
  restart)
    stop
    start
    ;;
  status)
    status
    ;;
  logs)
    logs
    ;;
  *)
    usage
    exit 1
    ;;
esac

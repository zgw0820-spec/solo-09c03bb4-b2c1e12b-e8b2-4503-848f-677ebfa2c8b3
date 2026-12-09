#!/usr/bin/env bash
# 在前台/后台启动同一个 uvicorn 服务进程（本地开发用；容器内由 CMD 启动）。
set -euo pipefail
cd "$(dirname "$0")/.."

PY=.venv/bin/python
[ -x "$PY" ] || PY=python3

export WAVE_DATA="${WAVE_DATA:-$(pwd)/data/sample.bin}"
export WAVE_CHUNK_SIZE="${WAVE_CHUNK_SIZE:-65536}"
export WAVE_OPT_CHUNK_SIZE="${WAVE_OPT_CHUNK_SIZE:-2097152}"
export WAVE_OPTIMIZATION_ENABLED="${WAVE_OPTIMIZATION_ENABLED:-0}"
export WAVE_INTERLEAVE_DELAY="${WAVE_INTERLEAVE_DELAY:-0.05}"
export WAVE_INTENT_LOG="${WAVE_INTENT_LOG:-$(pwd)/traces/intent.log}"
export WAVE_HOST="${WAVE_HOST:-127.0.0.1}"
export WAVE_PORT="${WAVE_PORT:-8000}"

mkdir -p traces
case "${1:-run}" in
  run)
    exec "$PY" -m uvicorn app.server:app --host "$WAVE_HOST" --port "$WAVE_PORT" --workers 1
    ;;
  start)
    nohup "$PY" -m uvicorn app.server:app --host "$WAVE_HOST" --port "$WAVE_PORT" \
      --workers 1 > traces/server.out 2>&1 &
    echo $! > traces/server.pid
    echo "started pid=$(cat traces/server.pid), log=traces/server.out"
    ;;
  stop)
    [ -f traces/server.pid ] && kill "$(cat traces/server.pid)" && rm -f traces/server.pid || true
    ;;
  *)
    echo "usage: $0 [run|start|stop]" >&2
    exit 2
    ;;
esac

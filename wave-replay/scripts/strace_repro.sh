#!/usr/bin/env bash
# 用 strace 跟踪同一服务进程，复现两路读取如何错用同一文件偏移。
# 本机未安装 strace 时，使用解包在 $STRACE_LIB 旁的用户态二进制。
set -euo pipefail
cd "$(dirname "$0")/.."

PORT="${PORT:-8012}"
STRACE_BIN="${STRACE:-$(command -v strace || true)}"
if [ -z "${STRACE_BIN:-}" ] || [ ! -x "${STRACE_BIN:-/nonexistent}" ]; then
  STRACE_BIN=/tmp/tools/usr/bin/strace
  export LD_LIBRARY_PATH="/tmp/tools/usr/lib/x86_64-linux-gnu:${LD_LIBRARY_PATH:-}"
fi
[ -x "$STRACE_BIN" ] || { echo "找不到 strace（设置 STRACE/STRACE_LIB）" >&2; exit 1; }

PY=.venv/bin/python
[ -x "$PY" ] || PY=python3
[ -f data/sample.bin ] || "$PY" scripts/make_sample.py

rm -f traces/strace.out.* traces/intent-strace.log traces/phase.ts traces/strace-report.json
export WAVE_DATA="$PWD/data/sample.bin"
export WAVE_CHUNK_SIZE=65536
export WAVE_INTERLEAVE_DELAY=0.05
export WAVE_INTENT_LOG="$PWD/traces/intent-strace.log"
export PHASE_FILE="$PWD/traces/phase.ts"

setsid "$STRACE_BIN" -ff -ttt -yy -e trace=lseek,pread64,read,openat,close \
  -o traces/strace.out "$PY" -m uvicorn app.server:app \
  --host 127.0.0.1 --port "$PORT" --workers 1 > traces/strace-server.out 2>&1 &
SPID=$!
trap 'kill -TERM -"$SPID" 2>/dev/null || true' EXIT

for _ in $(seq 1 100); do
  curl -sf "http://127.0.0.1:$PORT/healthz" >/dev/null && break
  sleep 0.1
done

"$PY" tests/strace_client.py "http://127.0.0.1:$PORT"

kill -TERM -"$SPID" 2>/dev/null || true
wait "$SPID" 2>/dev/null || true
trap - EXIT

ls -1 traces/strace.out.* | head
"$PY" tests/analyze_trace.py \
  --prefix traces/strace.out \
  --phases traces/phase.ts \
  --intent traces/intent-strace.log \
  --sample data/sample.bin \
  --report traces/strace-report.json

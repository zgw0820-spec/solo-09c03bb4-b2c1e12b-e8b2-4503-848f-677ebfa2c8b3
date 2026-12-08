"""FastAPI 本地录波供数服务。

只支持「指定起止字节的单段 HTTP Range」，提供：
  GET  /wave?start=&end=&lane=   或   Range: bytes=start-end
  POST /mode                     启用修复 / 回退原读法
  POST /requests/{id}/pause|resume
  GET  /state                    PID、句柄数、取段校验结果
全程只有一个服务进程，模式切换不重启进程。
"""

from __future__ import annotations

import json
import os
import time
import asyncio
import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from .control import BUGGY, FIXED, Registry
from .sample import expected_bytes
from .store import WaveStore

log = logging.getLogger("wave")

CHUNK_SIZE = int(os.environ.get("WAVE_CHUNK_SIZE", "65536"))
DATA_PATH = os.environ.get("WAVE_DATA", "/data/sample.bin")
INTERLEAVE_DELAY = float(os.environ.get("WAVE_INTERLEAVE_DELAY", "0.05"))
INTENT_LOG = os.environ.get("WAVE_INTENT_LOG", "")


def _open_intent_log():
    if not INTENT_LOG:
        return None
    f = open(INTENT_LOG, "a", buffering=1, encoding="utf-8")
    return f


@asynccontextmanager
async def lifespan(app: FastAPI):
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    store = WaveStore(DATA_PATH, interleave_delay=INTERLEAVE_DELAY)
    registry = Registry()
    intent_f = _open_intent_log()
    app.state.store = store
    app.state.registry = registry
    app.state.intent_f = intent_f
    app.state.chunk_size = CHUNK_SIZE
    log.info(
        "service ready pid=%d chunk_size=%d interleave_delay=%.3f mode=%s",
        os.getpid(), CHUNK_SIZE, INTERLEAVE_DELAY, registry.mode,
    )
    try:
        yield
    finally:
        store.close()
        if intent_f:
            intent_f.close()


app = FastAPI(title="wave-replay", lifespan=lifespan)


def log_intent(app: FastAPI, rid: str, lane: str, kind: str, op: str,
               offset: int, n: int, idx: int) -> None:
    """记录每次读系统调用的「意图」，供与 strace 日志按时间对齐分析。"""
    f = getattr(app.state, "intent_f", None)
    if f is None:
        return
    f.write(json.dumps({
        "ts": time.time(), "rid": rid, "lane": lane,
        "kind": kind, "op": op, "offset": offset, "n": n, "chunk": idx,
    }, ensure_ascii=False) + "\n")


# ---------------------------------------------------------------- Range 解析

class RangeError(Exception):
    def __init__(self, status: int, detail: str):
        super().__init__(detail)
        self.status = status
        self.detail = detail


def parse_single_range(raw: str, size: int) -> tuple[int, int]:
    """只接受 bytes=start-end 形式的单段，多段/后缀范围一律拒绝。"""
    if not raw.startswith("bytes="):
        raise RangeError(400, "仅支持 bytes= 单位的 Range")
    spec = raw[len("bytes="):].strip()
    if "," in spec:
        raise RangeError(400, "仅支持单段 Range，不支持多段")
    if spec.startswith("-") or spec.endswith("-"):
        raise RangeError(400, "仅支持显式起止字节 bytes=start-end")
    parts = [p.strip() for p in spec.split("-")]
    if len(parts) != 2 or not parts[0].isdigit() or not parts[1].isdigit():
        raise RangeError(400, f"无法解析 Range: {raw!r}")
    start, end = int(parts[0]), int(parts[1])
    if start > end:
        raise RangeError(400, "Range 起始字节大于结束字节")
    if start >= size:
        raise RangeError(416, f"起始字节 {start} 超出文件大小 {size}")
    if end >= size:
        raise RangeError(416, f"结束字节 {end} 超出文件大小 {size - 1}")
    return start, end + 1  # 转为左闭右开


def resolve_range(request: Request, store: WaveStore) -> tuple[int, int]:
    q_start = request.query_params.get("start")
    q_end = request.query_params.get("end")
    if q_start is not None or q_end is not None:
        if q_start is None or q_end is None or not q_start.isdigit() or not q_end.isdigit():
            raise RangeError(400, "查询参数需要同时提供整数 start 与 end（闭区间）")
        start, end_inclusive = int(q_start), int(q_end)
        if start > end_inclusive or end_inclusive >= store.size or start < 0:
            raise RangeError(416, f"区间 [{start},{end_inclusive}] 超出文件 [0,{store.size - 1}]")
        return start, end_inclusive + 1
    raw = request.headers.get("range")
    if raw is None:
        raise RangeError(400, "缺少 Range: bytes=start-end 请求头或 start/end 查询参数")
    return parse_single_range(raw, store.size)


# ------------------------------------------------------------------ 流式取段

async def segment_stream(request: Request, rec, start: int, end: int):
    store: WaveStore = request.app.state.store
    registry: Registry = request.app.state.registry
    chunk_size = request.app.state.chunk_size
    rid, lane = rec.request_id, rec.lane
    pos, idx = start, 0
    try:
        while pos < end:
            # 暂停闸门：暂停的一路保持在途连接，不继续取数
            while registry.is_paused(rid):
                rec.state = "paused"
                if not rec.pause_hit:
                    rec.pause_hit = True
                await asyncio.sleep(0.1)
            if rec.state == "paused":
                rec.state = "running"

            n = min(chunk_size, end - pos)

            # 选择本块读法：
            # 1) 已固定的请求粘性使用 fixed（回退也不改在途请求）
            # 2) 原读法请求，仅当已发前缀全部正确且全局已切 fixed 时，
            #    从当前进度升级为 fixed 接着发完
            if rec.reader_kind == FIXED:
                kind = FIXED
            elif registry.current_mode() == FIXED and rec.bad_chunks == 0:
                rec.reader_kind = FIXED
                rec.upgraded = True
                kind = FIXED
            else:
                kind = BUGGY

            if kind == FIXED:
                log_intent(request.app, rid, lane, kind, "pread", pos, n, idx)
                buf = await store.read_fixed(pos, n)
            else:
                log_intent(request.app, rid, lane, kind, "lseek", pos, n, idx)
                log_intent(request.app, rid, lane, kind, "read", pos, n, idx)
                buf = await store.read_buggy(pos, n)

            ok = buf == expected_bytes(pos, len(buf))
            rec.chunks_sent += 1
            rec.bytes_sent += len(buf)
            if not ok:
                rec.bad_chunks += 1
                if rec.first_bad_at is None:
                    rec.first_bad_at = pos
            pos += len(buf)
            idx += 1
            yield buf
            if len(buf) < n:  # 读到短块，收尾
                break
        rec.state = "done" if rec.bad_chunks == 0 else "error"
    except asyncio.CancelledError:
        rec.state = "disconnected"
        raise
    except Exception:  # noqa: BLE001 - 任何异常都登记后交回 ASGI
        logging.getLogger("wave").exception("stream failed rid=%s", rid)
        rec.state = "error"
        raise
    finally:
        rec.finished_at = time.time()
        registry.paused.discard(rid)


# ---------------------------------------------------------------------- 路由

@app.get("/healthz")
async def healthz():
    return {"ok": True}


@app.get("/meta")
async def meta(request: Request):
    store: WaveStore = request.app.state.store
    sidecar = Path(store.path + ".json")
    info = {}
    if sidecar.exists():
        info = json.loads(sidecar.read_text(encoding="utf-8"))
    return {
        "path": store.path,
        "size": store.size,
        "fd": store.fd,
        "chunk_size": request.app.state.chunk_size,
        "interleave_delay": store.interleave_delay,
        "sidecar": info,
    }


@app.get("/state")
async def state(request: Request):
    store: WaveStore = request.app.state.store
    registry: Registry = request.app.state.registry
    snap = registry.snapshot()
    snap["pid"] = os.getpid()
    snap["recording_handle_count"] = store.recording_handle_count()
    snap["total_fd_count"] = store.total_fd_count()
    snap["recording_path"] = store.path
    return snap


@app.post("/mode")
async def set_mode(request: Request):
    registry: Registry = request.app.state.registry
    body = await request.body()
    try:
        payload = json.loads(body or b"{}")
        mode = payload["mode"]
    except (json.JSONDecodeError, KeyError):
        return JSONResponse(status_code=400, content={"detail": "需要 JSON body: {\"mode\": \"buggy|fixed\"}"})
    try:
        old = registry.set_mode(mode)
    except ValueError as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})
    return {"old_mode": old, "mode": registry.current_mode(), "pid": os.getpid()}


@app.post("/requests/{request_id}/pause")
async def pause_request(request_id: str, request: Request):
    registry: Registry = request.app.state.registry
    if not registry.pause(request_id):
        return JSONResponse(status_code=404, content={"detail": f"未知请求 {request_id}"})
    return {"request_id": request_id, "paused": True}


@app.post("/requests/{request_id}/resume")
async def resume_request(request_id: str, request: Request):
    registry: Registry = request.app.state.registry
    registry.resume(request_id)
    return {"request_id": request_id, "paused": False}


@app.get("/wave")
async def get_wave(request: Request):
    store: WaveStore = request.app.state.store
    registry: Registry = request.app.state.registry
    try:
        start, end = resolve_range(request, store)
    except RangeError as exc:
        return JSONResponse(status_code=exc.status, content={"detail": exc.detail})

    lane = request.query_params.get("lane", "default")
    rec = registry.create(lane=lane, start=start, end=end)
    length = end - start
    headers = {
        "Accept-Ranges": "bytes",
        "Content-Range": f"bytes {start}-{end - 1}/{store.size}",
        "Content-Length": str(length),
        "X-Request-Id": rec.request_id,
        "X-Reader-Kind-At-Start": rec.reader_kind,
    }
    return StreamingResponse(
        segment_stream(request, rec, start, end),
        status_code=206,
        media_type="application/octet-stream",
        headers=headers,
    )


# 静态页面最后挂载，避免覆盖 API 路由
_WEB_DIR = Path(__file__).resolve().parent.parent / "web"
app.mount("/", StaticFiles(directory=str(_WEB_DIR), html=True), name="web")

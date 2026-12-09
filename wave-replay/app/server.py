"""FastAPI 本地录波供数服务。

只支持「指定起止字节的单段 HTTP Range」，提供：
  GET  /wave?start=&end=&lane=   或   Range: bytes=start-end
  POST /mode                     读法开关：buggy（lseek+read）/ fixed（pread）
  POST /optimization             回放优化流水线开关（legacy 原校验 / optimized）
  POST /requests/{id}/pause|resume
  GET  /requests/{id}            单请求阶段与逐块耗时
  GET  /state                    PID、句柄数、模式、优化开关、每请求阶段/校验结果
全程只有一个服务进程，所有开关切换均不重启进程。
"""

from __future__ import annotations

import json
import os
import time
import asyncio
import logging
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from .control import (
    BUGGY,
    FIXED,
    PIPELINE_LEGACY,
    PIPELINE_OPTIMIZED,
    PHASE_DONE,
    PHASE_DISCONNECTED,
    PHASE_ERROR,
    PHASE_PAUSED,
    PHASE_READING,
    PHASE_SENDING,
    PHASE_VERIFYING,
    Registry,
    RequestRecord,
)
from .sample import expected_bytes
from .store import WaveStore

log = logging.getLogger("wave")

# legacy 流水线（关闭优化后的新请求）沿用的原分块大小
CHUNK_SIZE = int(os.environ.get("WAVE_CHUNK_SIZE", "65536"))
# optimized 流水线（开启优化后的新请求）使用的 2 MiB 分块
OPT_CHUNK_SIZE = int(os.environ.get("WAVE_OPT_CHUNK_SIZE", str(2 * 1024 * 1024)))
OPT_DEFAULT = os.environ.get("WAVE_OPTIMIZATION_ENABLED", "0").lower() in (
    "1", "true", "yes", "on",
)
INTERLEAVE_DELAY = float(os.environ.get("WAVE_INTERLEAVE_DELAY", "0.05"))
INTENT_LOG = os.environ.get("WAVE_INTENT_LOG", "")


def _resolve_data_path() -> str:
    """WAVE_DATA 优先；未设置时容器用 /data/sample.bin，本地裸跑回退随仓样例。"""
    env_path = os.environ.get("WAVE_DATA")
    if env_path:
        return env_path
    container_path = "/data/sample.bin"
    if Path(container_path).exists():
        return container_path
    return str(Path(__file__).resolve().parent.parent / "data" / "sample.bin")


DATA_PATH = _resolve_data_path()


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
    registry = Registry(
        optimization_enabled=OPT_DEFAULT,
        optimized_chunk_size=OPT_CHUNK_SIZE,
        legacy_chunk_size=CHUNK_SIZE,
    )
    intent_f = _open_intent_log()
    app.state.store = store
    app.state.registry = registry
    app.state.intent_f = intent_f
    app.state.chunk_size = CHUNK_SIZE
    app.state.opt_chunk_size = OPT_CHUNK_SIZE
    log.info(
        "service ready pid=%d chunk_size=%d opt_chunk_size=%d opt_default=%s "
        "interleave_delay=%.3f reader_mode=%s optimization=%s",
        os.getpid(), CHUNK_SIZE, OPT_CHUNK_SIZE, OPT_DEFAULT,
        INTERLEAVE_DELAY, registry.mode, registry.optimization_mode(),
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


def verify_block_sync(buf: bytes, pos: int) -> bool:
    """块校验（与 app.sample 规则一致）；optimized 流水线在线程池中执行。"""
    return buf == expected_bytes(pos, len(buf))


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

def choose_reader_kind(rec: RequestRecord, registry: Registry) -> str:
    """本块读法选择（规则与基线完全一致）：

    1) 已固定的请求粘性使用 fixed（回退也不改在途请求）；
    2) buggy 请求仅当「已发/已校验前缀全部正确」且全局已切 fixed 时，
       从当前进度升级 fixed 续发；
    3) 否则沿用 buggy。
    """
    if rec.reader_kind == FIXED:
        return FIXED
    if registry.current_mode() == FIXED and rec.bad_chunks == 0:
        rec.reader_kind = FIXED
        rec.upgraded = True
        return FIXED
    return BUGGY


async def read_one_block(request: Request, rec: RequestRecord, store: WaveStore,
                         registry: Registry, pos: int, n: int, idx: int
                         ) -> tuple[bytes, str, float]:
    """按读法取一块，返回 (buf, kind, read_ms)。计时由调用方记账。"""
    kind = choose_reader_kind(rec, registry)
    t0 = time.perf_counter()
    if kind == FIXED:
        log_intent(request.app, rec.request_id, rec.lane, kind, "pread", pos, n, idx)
        buf = await store.read_fixed(pos, n)
    else:
        log_intent(request.app, rec.request_id, rec.lane, kind, "lseek", pos, n, idx)
        log_intent(request.app, rec.request_id, rec.lane, kind, "read", pos, n, idx)
        buf = await store.read_buggy(pos, n)
    read_ms = (time.perf_counter() - t0) * 1000.0
    return buf, kind, read_ms


async def segment_stream(request: Request, rec: RequestRecord, start: int, end: int):
    store: WaveStore = request.app.state.store
    registry: Registry = request.app.state.registry
    rid, lane = rec.request_id, rec.lane
    optimized = rec.pipeline == PIPELINE_OPTIMIZED
    pos, idx = start, 0
    try:
        while pos < end:
            if optimized:
                # 块前闸门：暂停发生在两块之间时在此等待；Event 由
                # POST /pause clear、POST /resume set。
                gate = rec.gate
                assert gate is not None
                await gate.wait()
                if rec.state == PHASE_PAUSED:
                    rec.state = "running"
            else:
                # legacy 原闸门：轮询暂停集合（保持基线 0.1s 节奏）。
                while registry.is_paused(rid):
                    rec.state = PHASE_PAUSED
                    if not rec.pause_hit:
                        rec.pause_hit = True
                    await asyncio.sleep(0.1)
                if rec.state == PHASE_PAUSED:
                    rec.state = "running"

            n = min(rec.chunk_size, end - pos)
            entry = rec.start_block(idx, pos, n) if optimized else None
            rec.set_phase(PHASE_READING)

            if optimized:
                # 优化流水线：读取阶段计时聚合；对原 buggy 共享句柄读法在
                # 极端交错下可能出现的短读/空读（共享偏移被另一路读到 EOF）
                # 做有限次整块重读（每次都按本块绝对位置重新 lseek/pread），
                # 保证单段 Range 声明的 Content-Length 完整收尾。最终块仍按
                # 其实际内容校验，错块记账与首错偏移规则不变。
                read_ms_total = 0.0
                read_attempts = 0
                buf = b""
                while True:
                    buf, _kind, read_ms = await read_one_block(
                        request, rec, store, registry, pos, n, idx)
                    read_ms_total += read_ms
                    read_attempts += 1
                    if len(buf) >= n or read_attempts >= 4:
                        break
                    log.warning(
                        "short block read rid=%s lane=%s pos=%d want=%d got=%d "
                        "attempt=%d; re-reading block",
                        rid, lane, pos, n, len(buf), read_attempts)
                    await asyncio.sleep(0.01)
                rec.last_read_ms = read_ms_total
                rec.read_total_ms += read_ms_total
                if entry is not None:
                    entry["read_ms"] = round(read_ms_total, 3)
                    entry["read_attempts"] = read_attempts
            else:
                # legacy：与基线一致的单次读取与记账。
                buf, _kind, read_ms = await read_one_block(
                    request, rec, store, registry, pos, n, idx)
                rec.last_read_ms = read_ms
                rec.read_total_ms += read_ms

            # ---- 校验阶段（两条流水线的差异就在这里）----
            rec.set_phase(PHASE_VERIFYING)
            if entry is not None:
                entry["verify_started_at"] = time.time()
            t_verify = time.perf_counter()
            if optimized:
                # 优化：2MiB 整块 fmix 校验是纯 CPU 重活（本机约 1.2s），
                # 丢到线程池，事件循环仍可立即处理暂停回执。
                loop = asyncio.get_running_loop()
                ok = await loop.run_in_executor(None, verify_block_sync, buf, pos)
            else:
                # 原校验方式：同步在事件循环内执行，整块校验期间暂停请求
                # 只能排队——这正是「等服务校验完一整块才收到回执」的根因。
                ok = verify_block_sync(buf, pos)
            verify_ms = (time.perf_counter() - t_verify) * 1000.0
            rec.last_verify_ms = verify_ms
            rec.verify_total_ms += verify_ms
            if entry is not None:
                entry["verify_ms"] = round(verify_ms, 3)
                entry["verify_ended_at"] = time.time()

            # 错块统计与首个错块偏移：规则照旧，校验完成即记账。
            if not ok:
                rec.bad_chunks += 1
                if rec.first_bad_at is None:
                    rec.first_bad_at = pos
            if entry is not None:
                entry["bad"] = not ok

            if optimized:
                # 暂停若在读取/校验期间到达：本块已校验完毕，但按需求
                # 持有不发，停在原位等恢复；暂停回执在此之前早已由
                # POST /pause 独立返回。
                gate = rec.gate
                assert gate is not None
                if not gate.is_set():
                    rec.state = PHASE_PAUSED
                    rec.set_phase(PHASE_PAUSED)
                    rec.pause_hit = True
                    entry["held"] = True
                    await gate.wait()
                    rec.state = "running"
                    rec.set_phase(PHASE_SENDING)
                else:
                    rec.set_phase(PHASE_SENDING)

                # 已发进度只在真正发送时前进，保证暂停确认后
                # bytes_sent/chunks_sent 停在原位。
                rec.chunks_sent += 1
                rec.bytes_sent += len(buf)
                entry["sent_at"] = time.time()
                yield buf
            else:
                # legacy：与基线完全一致的记账/发送顺序。
                rec.chunks_sent += 1
                rec.bytes_sent += len(buf)
                rec.set_phase(PHASE_SENDING)
                yield buf

            pos += len(buf)
            idx += 1
            if len(buf) < n:  # 读到短块，收尾
                break
        rec.state = "done" if rec.bad_chunks == 0 else "error"
        rec.set_phase(rec.state)
    except asyncio.CancelledError:
        rec.state = PHASE_DISCONNECTED
        rec.set_phase(PHASE_DISCONNECTED)
        raise
    except Exception:  # noqa: BLE001 - 任何异常都登记后交回 ASGI
        logging.getLogger("wave").exception("stream failed rid=%s", rid)
        rec.state = PHASE_ERROR
        rec.set_phase(PHASE_ERROR)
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
    registry: Registry = request.app.state.registry
    sidecar = Path(store.path + ".json")
    info: dict[str, Any] = {}
    if sidecar.exists():
        info = json.loads(sidecar.read_text(encoding="utf-8"))
    return {
        "path": store.path,
        "size": store.size,
        "fd": store.fd,
        "chunk_size": request.app.state.chunk_size,
        "optimized_chunk_size": request.app.state.opt_chunk_size,
        "optimization_enabled": registry.optimization_enabled,
        "optimization": registry.optimization_mode(),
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

    # 兼容：也允许通过 /mode 的 mode 字段切换优化流水线
    opt_on_aliases = {"optimized", "on", "opt", "enabled", "true"}
    opt_off_aliases = {"legacy", "off", "original", "disabled", "false"}
    if isinstance(mode, str) and mode.lower() in opt_on_aliases | opt_off_aliases:
        enabled = mode.lower() in opt_on_aliases
        old_opt = registry.set_optimization(enabled)
        return {
            "old_mode": registry.current_mode(),
            "mode": registry.current_mode(),
            "optimization_enabled": enabled,
            "optimization": registry.optimization_mode(),
            "old_optimization_enabled": old_opt,
            "pid": os.getpid(),
        }

    try:
        old = registry.set_mode(mode)
    except ValueError as exc:
        return JSONResponse(status_code=400, content={"detail": str(exc)})
    return {
        "old_mode": old,
        "mode": registry.current_mode(),
        "optimization_enabled": registry.optimization_enabled,
        "optimization": registry.optimization_mode(),
        "pid": os.getpid(),
    }


async def _set_optimization(request: Request) -> JSONResponse | dict:
    registry: Registry = request.app.state.registry
    body = await request.body()
    try:
        payload = json.loads(body or b"{}")
    except json.JSONDecodeError:
        return JSONResponse(status_code=400,
                            content={"detail": "需要 JSON body: {\"enabled\": true|false}"})
    if "enabled" in payload:
        if not isinstance(payload["enabled"], bool):
            return JSONResponse(status_code=400,
                                content={"detail": "enabled 必须是 JSON 布尔值 true 或 false"})
        enabled = payload["enabled"]
    elif "optimized" in payload:
        if not isinstance(payload["optimized"], bool):
            return JSONResponse(status_code=400,
                                content={"detail": "optimized 必须是 JSON 布尔值 true 或 false"})
        enabled = payload["optimized"]
    elif "mode" in payload:
        m = str(payload["mode"]).lower()
        if m in ("optimized", "on", "opt", "true", "1"):
            enabled = True
        elif m in ("legacy", "off", "original", "false", "0"):
            enabled = False
        else:
            return JSONResponse(status_code=400,
                                content={"detail": f"未知优化模式 {payload['mode']!r}"})
    else:
        return JSONResponse(status_code=400,
                            content={"detail": "需要 {\"enabled\": true|false} 或 {\"mode\": \"optimized|legacy\"}"})
    old = registry.set_optimization(enabled)
    log.info("optimization switched %s -> %s (pid=%d)", old, enabled, os.getpid())
    return {
        "enabled": enabled,
        "optimization": registry.optimization_mode(),
        "old_enabled": old,
        "optimized_chunk_size": registry.optimized_chunk_size,
        "legacy_chunk_size": registry.legacy_chunk_size,
        "affects": "仅切换后新建的请求；在途请求按创建时流水线收尾",
        "pid": os.getpid(),
    }


@app.post("/optimization")
async def post_optimization(request: Request):
    return await _set_optimization(request)


@app.post("/optimize")
async def post_optimize_alias(request: Request):
    return await _set_optimization(request)


@app.get("/requests/{request_id}")
async def get_request(request_id: str, request: Request):
    registry: Registry = request.app.state.registry
    rec = registry.get(request_id)
    if rec is None:
        return JSONResponse(status_code=404, content={"detail": f"未知请求 {request_id}"})
    return rec.to_dict()


@app.post("/requests/{request_id}/pause")
async def pause_request(request_id: str, request: Request):
    registry: Registry = request.app.state.registry
    if not registry.pause(request_id):
        return JSONResponse(status_code=404, content={"detail": f"未知请求 {request_id}"})
    rec = registry.get(request_id)
    # 关键：本接口只置闸门并立即回执，绝不等待在途块的读取/校验结束。
    return {
        "request_id": request_id,
        "paused": True,
        "pause_at": rec.pause_requested_at if rec else None,
        "phase": rec.phase if rec else None,
        "server_time": time.time(),
        "pid": os.getpid(),
    }


@app.post("/requests/{request_id}/resume")
async def resume_request(request_id: str, request: Request):
    registry: Registry = request.app.state.registry
    registry.resume(request_id)
    rec = registry.get(request_id)
    return {
        "request_id": request_id,
        "paused": False,
        "resume_at": time.time(),
        "phase": rec.phase if rec else None,
        "pid": os.getpid(),
    }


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
        "X-Pipeline-At-Start": rec.pipeline,
        "X-Chunk-Size": str(rec.chunk_size),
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

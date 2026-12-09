"""取段请求登记表、读法模式与「优化流水线」开关（同一服务进程内的可变状态）。

两条互相独立的开关轴：

1. ``mode``（读法，buggy/fixed）：共用句柄的 lseek+read 与 pread 两种取数
   方式，在途请求按既有规则粘性 / 升级（见 server.segment_stream）。
2. ``optimization_enabled``（回放优化流水线，legacy/optimized）：
   - legacy（关闭优化，默认）：沿用原校验方式——在事件循环内同步执行
     ``expected_bytes`` 逐块校验，分块取 ``WAVE_CHUNK_SIZE``（默认 64KiB）；
   - optimized（开启优化）：分块取 ``WAVE_OPT_CHUNK_SIZE``（随仓样例场景
     默认 2 MiB），读取/校验拆成独立阶段并记录耗时，校验放到线程池不阻塞
     事件循环；暂停在「块校验完成之后、块发送之前」设闸门，已校验的块
     持有到恢复才发送。

优化开关只影响**新建**请求；已在途的请求沿用创建时的 pipeline 收尾，
与读法粘性规则一致。
"""

from __future__ import annotations

import asyncio
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Optional

BUGGY = "buggy"
FIXED = "fixed"

PIPELINE_LEGACY = "legacy"
PIPELINE_OPTIMIZED = "optimized"

PHASE_QUEUED = "queued"
PHASE_READING = "reading"
PHASE_VERIFYING = "verifying"
PHASE_SENDING = "sending"
PHASE_PAUSED = "paused"
PHASE_DONE = "done"
PHASE_ERROR = "error"
PHASE_DISCONNECTED = "disconnected"

MAX_BLOCK_LOG = 200


@dataclass
class RequestRecord:
    request_id: str
    lane: str
    start: int
    end: int  # 不含
    mode_at_start: str
    reader_kind: str  # 该请求实际收尾所用读法（可能因中途启用修复而升级）
    state: str = "running"  # running | paused | done | error | disconnected
    bytes_sent: int = 0
    chunks_sent: int = 0
    bad_chunks: int = 0
    first_bad_at: Optional[int] = None  # 首个错误分块的绝对偏移
    upgraded: bool = False  # 是否在途从 buggy 升级到 fixed
    pause_hit: bool = False
    created_at: float = field(default_factory=time.time)
    finished_at: Optional[float] = None

    # ---- 优化流水线与阶段耗时（新增，全部为进程内可观测状态）----
    pipeline: str = PIPELINE_LEGACY
    chunk_size: int = 65536
    phase: str = PHASE_QUEUED  # queued|reading|verifying|sending|paused|...
    phase_started_at: Optional[float] = None
    pause_requested_at: Optional[float] = None  # 暂停回执落定的服务端墙钟时间
    last_read_ms: float = 0.0
    last_verify_ms: float = 0.0
    read_total_ms: float = 0.0
    verify_total_ms: float = 0.0
    current_block: Optional[dict[str, Any]] = None
    block_log: list[dict[str, Any]] = field(default_factory=list)
    # 暂停闸门：set=放行；clear=一路暂停，优化流水线在块边界等待
    gate: Optional[asyncio.Event] = None

    def set_phase(self, phase: str) -> None:
        self.phase = phase
        self.phase_started_at = time.time()

    def start_block(self, idx: int, offset: int, n: int) -> dict[str, Any]:
        entry: dict[str, Any] = {
            "idx": idx,
            "offset": offset,
            "n": n,
            "read_ms": 0.0,
            "verify_ms": 0.0,
            "bad": False,
            "held": False,
            "read_started_at": time.time(),
            "verify_started_at": None,
            "verify_ended_at": None,
            "pause_at": None,
            "sent_at": None,
        }
        self.current_block = entry
        self.block_log.append(entry)
        if len(self.block_log) > MAX_BLOCK_LOG:
            # 只保留最近 MAX_BLOCK_LOG 块的明细；聚合计数不受影响
            del self.block_log[: len(self.block_log) - MAX_BLOCK_LOG]
        return entry

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "lane": self.lane,
            "start": self.start,
            "end": self.end,
            "mode_at_start": self.mode_at_start,
            "reader_kind": self.reader_kind,
            "state": self.state,
            "bytes_sent": self.bytes_sent,
            "chunks_sent": self.chunks_sent,
            "bad_chunks": self.bad_chunks,
            "first_bad_at": self.first_bad_at,
            "upgraded": self.upgraded,
            "pause_hit": self.pause_hit,
            "created_at": self.created_at,
            "finished_at": self.finished_at,
            "pipeline": self.pipeline,
            "chunk_size": self.chunk_size,
            "phase": self.phase,
            "phase_started_at": self.phase_started_at,
            "pause_requested_at": self.pause_requested_at,
            "last_read_ms": round(self.last_read_ms, 3),
            "last_verify_ms": round(self.last_verify_ms, 3),
            "read_total_ms": round(self.read_total_ms, 3),
            "verify_total_ms": round(self.verify_total_ms, 3),
            "current_block": self.current_block,
            "blocks": list(self.block_log[-20:]),
            "block_count_total": len(self.block_log),
        }


class Registry:
    def __init__(
        self,
        max_history: int = 50,
        optimization_enabled: bool = False,
        optimized_chunk_size: int = 2 * 1024 * 1024,
        legacy_chunk_size: int = 65536,
    ):
        self.mode = BUGGY
        self.records: dict[str, RequestRecord] = {}
        self.paused: set[str] = set()
        self.max_history = max_history
        # 优化流水线开关（进程内，切换不重启）
        self.optimization_enabled = optimization_enabled
        self.optimized_chunk_size = optimized_chunk_size
        self.legacy_chunk_size = legacy_chunk_size

    def current_mode(self) -> str:
        return self.mode

    def set_mode(self, mode: str) -> str:
        if mode not in (BUGGY, FIXED):
            raise ValueError(f"unknown mode {mode!r}")
        old = self.mode
        self.mode = mode
        return old

    # ---------------------------------------------------------- 优化开关
    def optimization_mode(self) -> str:
        return PIPELINE_OPTIMIZED if self.optimization_enabled else PIPELINE_LEGACY

    def set_optimization(self, enabled: bool) -> bool:
        old = self.optimization_enabled
        self.optimization_enabled = bool(enabled)
        return old

    def pipeline_for_new_request(self) -> str:
        return self.optimization_mode()

    def chunk_size_for(self, pipeline: str) -> int:
        return (
            self.optimized_chunk_size
            if pipeline == PIPELINE_OPTIMIZED
            else self.legacy_chunk_size
        )

    def get(self, request_id: str) -> Optional[RequestRecord]:
        return self.records.get(request_id)

    def is_paused(self, request_id: str) -> bool:
        return request_id in self.paused

    def pause(self, request_id: str) -> bool:
        rec = self.records.get(request_id)
        if rec is None:
            return False
        self.paused.add(request_id)
        rec.pause_hit = True
        rec.pause_requested_at = time.time()
        if rec.gate is not None:
            rec.gate.clear()
        if rec.current_block is not None:
            rec.current_block["pause_at"] = rec.pause_requested_at
        return True

    def resume(self, request_id: str) -> bool:
        self.paused.discard(request_id)
        rec = self.records.get(request_id)
        if rec is not None and rec.gate is not None:
            rec.gate.set()
        return True

    def create(self, lane: str, start: int, end: int) -> RequestRecord:
        pipeline = self.pipeline_for_new_request()
        rec = RequestRecord(
            request_id=uuid.uuid4().hex[:12],
            lane=lane or "default",
            start=start,
            end=end,
            mode_at_start=self.mode,
            reader_kind=self.mode,
            pipeline=pipeline,
            chunk_size=self.chunk_size_for(pipeline),
        )
        # 运行中的闸门默认放行；pause() 会 clear，resume() 会 set
        rec.gate = asyncio.Event()
        rec.gate.set()
        self.records[rec.request_id] = rec
        self._trim()
        return rec

    def _trim(self) -> None:
        if len(self.records) <= self.max_history:
            return
        finished = sorted(
            (r for r in self.records.values() if r.finished_at is not None),
            key=lambda r: r.finished_at or 0.0,
        )
        for rec in finished:
            if len(self.records) <= self.max_history:
                break
            self.paused.discard(rec.request_id)
            self.records.pop(rec.request_id, None)

    def active(self) -> list[RequestRecord]:
        return [r for r in self.records.values() if r.state in ("running", "paused")]

    def snapshot(self) -> dict:
        return {
            "mode": self.mode,
            "optimization_enabled": self.optimization_enabled,
            "optimization": self.optimization_mode(),
            "optimized_chunk_size": self.optimized_chunk_size,
            "legacy_chunk_size": self.legacy_chunk_size,
            "chunk_size": self.legacy_chunk_size,
            "active_count": len(self.active()),
            "paused": sorted(self.paused),
            "requests": [r.to_dict() for r in self.records.values()],
        }

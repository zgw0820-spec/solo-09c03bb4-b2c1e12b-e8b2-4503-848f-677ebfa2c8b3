"""取段请求登记表与全局模式开关（同一服务进程内的可变状态）。"""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from typing import Optional

BUGGY = "buggy"
FIXED = "fixed"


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

    def to_dict(self) -> dict:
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
        }


class Registry:
    def __init__(self, max_history: int = 50):
        self.mode = BUGGY
        self.records: dict[str, RequestRecord] = {}
        self.paused: set[str] = set()
        self.max_history = max_history

    def current_mode(self) -> str:
        return self.mode

    def set_mode(self, mode: str) -> str:
        if mode not in (BUGGY, FIXED):
            raise ValueError(f"unknown mode {mode!r}")
        old = self.mode
        self.mode = mode
        return old

    def is_paused(self, request_id: str) -> bool:
        return request_id in self.paused

    def pause(self, request_id: str) -> bool:
        if request_id not in self.records:
            return False
        self.paused.add(request_id)
        return True

    def resume(self, request_id: str) -> bool:
        self.paused.discard(request_id)
        return True

    def create(self, lane: str, start: int, end: int) -> RequestRecord:
        rec = RequestRecord(
            request_id=uuid.uuid4().hex[:12],
            lane=lane or "default",
            start=start,
            end=end,
            mode_at_start=self.mode,
            reader_kind=self.mode,
        )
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
            "active_count": len(self.active()),
            "paused": sorted(self.paused),
            "requests": [r.to_dict() for r in self.records.values()],
        }

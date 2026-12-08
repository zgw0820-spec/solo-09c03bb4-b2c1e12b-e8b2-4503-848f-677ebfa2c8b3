#!/usr/bin/env python3
"""strace 复现用客户端：分三个阶段取段，配合 analyze_trace.py 分析。

阶段 1 buggy 并发（制造串段），阶段 2 fixed（pread 验证），
阶段 3 回退 buggy（确认 pread 消失、lseek+read 回来）。
服务端意图日志由 WAVE_INTENT_LOG 记录，与 strace 按时间戳对齐。
"""

from __future__ import annotations

import asyncio
import os
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from app.sample import expected_bytes  # noqa: E402


def open_stream(client: httpx.AsyncClient, start: int, end: int, lane: str):
    return client.stream("GET", "/wave",
                         params={"start": start, "end": end - 1, "lane": lane})


async def collect(stream: httpx.Response) -> bytes:
    body = bytearray()
    async for chunk in stream.aiter_bytes():
        body += chunk
    return bytes(body)


async def buggy_pair(client: httpx.AsyncClient, tag: str) -> None:
    a_start, a_end = 1 << 20, 3 << 20
    b_start, b_end = 0, 512 << 10
    async with open_stream(client, a_start, a_end, f"{tag}-A") as sa, \
               open_stream(client, b_start, b_end, f"{tag}-B") as sb:
        ba, bb = await asyncio.gather(collect(sa), collect(sb))
    ok = (ba == expected_bytes(a_start, len(ba))) and (bb == expected_bytes(b_start, len(bb)))
    print(f"[{tag}] 并发两路校验: {'全部正确' if ok else '出现串段'}")


async def main(base_url: str) -> int:
    async with httpx.AsyncClient(base_url=base_url, timeout=30.0) as client:
        for _ in range(100):
            try:
                if (await client.get("/healthz")).status_code == 200:
                    break
            except httpx.TransportError:
                pass
            await asyncio.sleep(0.1)

        await client.post("/mode", json={"mode": "buggy"})
        print("phase1: buggy 并发（期望 strace 看到 lseek 之间互相打断共享偏移）")
        t1 = time.time()
        await buggy_pair(client, "p1")
        t2 = time.time()

        print("phase2: 启用修复 fixed（期望 pread64，绝对偏移正确）")
        await client.post("/mode", json={"mode": "fixed"})
        r = await client.get("/wave", params={"start": 0, "end": 262143, "lane": "p2"})
        print(f"[p2] fixed 单段校验: {'正确' if r.content == expected_bytes(0, len(r.content)) else '错误'}")
        t3 = time.time()

        print("phase3: 回退 buggy（期望 pread64 消失，lseek+read 回来）")
        await client.post("/mode", json={"mode": "buggy"})
        await buggy_pair(client, "p3")
        t4 = time.time()

        Path(os.environ["PHASE_FILE"]).write_text(
            f"{t1:.6f}\n{t2:.6f}\n{t3:.6f}\n{t4:.6f}\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main(sys.argv[1])))

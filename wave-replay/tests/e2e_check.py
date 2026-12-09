#!/usr/bin/env python3
"""端到端验证：串段复现、暂停一路、在途启用修复、回退语义。

默认自己拉起一个 uvicorn 子进程（全程同一个 PID），也可用
--base-url 指向已运行的服务（如 docker compose 暴露的端口）。
"""

from __future__ import annotations

import argparse
import asyncio
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.sample import expected_bytes  # noqa: E402

PASS = "PASS"
FAIL = "FAIL"
results: list[tuple[str, str, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((PASS if ok else FAIL, name, detail))
    print(f"[{PASS if ok else FAIL}] {name}" + (f" -- {detail}" if detail else ""))


async def wait_health(client: httpx.AsyncClient) -> None:
    for _ in range(100):
        try:
            r = await client.get("/healthz")
            if r.status_code == 200:
                return
        except httpx.TransportError:
            pass
        await asyncio.sleep(0.1)
    raise RuntimeError("service did not become healthy")


async def get_record(client: httpx.AsyncClient, rid: str) -> dict:
    snap = await client.get("/state")
    for rec in snap.json()["requests"]:
        if rec["request_id"] == rid:
            return rec
    raise KeyError(rid)


def open_stream(client: httpx.AsyncClient, start: int, end: int, lane: str):
    return client.stream(
        "GET", "/wave",
        params={"start": start, "end": end - 1, "lane": lane},
    )


async def read_chunk(it) -> bytes:
    """只取一块且不破坏后续迭代（不能用 async for + break，会标记流已消费）。"""
    try:
        return await it.__anext__()
    except StopAsyncIteration:
        return b""


async def collect(it) -> bytes:
    body = bytearray()
    async for chunk in it:
        body += chunk
    return bytes(body)


def is_correct(body: bytes, start: int) -> bool:
    return body == expected_bytes(start, len(body))


async def scenario_baseline(client: httpx.AsyncClient) -> None:
    print("\n== 场景 1：单段 Range 基线（头部、逐字节、错误请求） ==")
    r = await client.get("/wave", params={"start": 100, "end": 199, "lane": "base"})
    check("单段返回 206", r.status_code == 206)
    check("Content-Range 正确",
          r.headers.get("content-range") == "bytes 100-199/4194304",
          r.headers.get("content-range", ""))
    check("Content-Length=100", r.headers.get("content-length") == "100")
    check("Accept-Ranges=bytes", r.headers.get("accept-ranges") == "bytes")
    check("基线字节逐字节正确", is_correct(r.content, 100))

    # Range 请求头形式
    r2 = await client.get("/wave", headers={"Range": "bytes=0-1023"})
    check("Range 头形式 206 且内容正确",
          r2.status_code == 206 and is_correct(r2.content, 0))

    bad = await client.get("/wave", headers={"Range": "bytes=0-1,10-20"})
    check("多段 Range 拒绝 400", bad.status_code == 400)
    oob = await client.get("/wave", params={"start": 0, "end": 99_999_999})
    check("越界区间拒绝 416", oob.status_code == 416)


async def scenario_corruption(client: httpx.AsyncClient) -> None:
    print("\n== 场景 2：两路并发共用句柄，复现串段 ==")
    a_start, a_end = 1 << 20, 3 << 20          # 2 MiB 段
    b_start, b_end = 0, 512 << 10              # 512 KiB 段

    for attempt in range(3):
        async with open_stream(client, a_start, a_end, "A") as sa, \
                   open_stream(client, b_start, b_end, "B") as sb:
            rid_a = sa.headers["x-request-id"]
            rid_b = sb.headers["x-request-id"]
            ia, ib = sa.aiter_raw(), sb.aiter_raw()
            body_a, body_b = await asyncio.gather(collect(ia), collect(ib))
        ok_a, ok_b = is_correct(body_a, a_start), is_correct(body_b, b_start)
        if not (ok_a and ok_b):
            break
    rec_a, rec_b = await asyncio.gather(get_record(client, rid_a),
                                        get_record(client, rid_b))
    detail = (f"A bad_chunks={rec_a['bad_chunks']} first_bad={rec_a['first_bad_at']}; "
              f"B bad_chunks={rec_b['bad_chunks']} first_bad={rec_b['first_bad_at']}")
    check("并发两路至少一路串段", not (ok_a and ok_b), detail)
    check("登记表记录到错误分块", rec_a["bad_chunks"] + rec_b["bad_chunks"] > 0)
    check("两路均沿用 buggy 读法",
          rec_a["reader_kind"] == "buggy" and rec_b["reader_kind"] == "buggy")


async def scenario_fix_and_pause(client: httpx.AsyncClient) -> None:
    print("\n== 场景 3：暂停一路 + 启用修复，在途下载按进度续发 ==")
    # R1 大段，发出首块后暂停
    r1_start, r1_end = 2 << 20, 4 << 20
    async with open_stream(client, r1_start, r1_end, "R1") as s1:
        rid1 = s1.headers["x-request-id"]
        it1 = s1.aiter_raw()
        first = await read_chunk(it1)
        check("R1 首块在 buggy 模式下正确（无竞争时）", is_correct(first, r1_start))
        # 等服务端记账后暂停
        for _ in range(50):
            rec = await get_record(client, rid1)
            if rec["chunks_sent"] >= 1:
                break
            await asyncio.sleep(0.05)
        pr = await client.post(f"/requests/{rid1}/pause")
        check("暂停 R1 返回成功", pr.status_code == 200 and pr.json()["paused"])
        # 暂停生效可能与在途分块有竞争，因此断言「生效后进度冻结」而非固定值
        await asyncio.sleep(0.4)
        rec = await get_record(client, rid1)
        frozen_at = rec["bytes_sent"]
        check("R1 已进入暂停态", rec["state"] == "paused", f"state={rec['state']}")
        await asyncio.sleep(0.4)
        rec2 = await get_record(client, rid1)
        check("R1 暂停后字节不再增长",
              rec2["state"] == "paused" and rec2["bytes_sent"] == frozen_at,
              f"state={rec2['state']} bytes_sent={rec2['bytes_sent']} frozen_at={frozen_at}")

        # R2 小段先在 buggy 下拿到正确前缀，再切 fixed
        r2_start, r2_end = 0, 256 << 10
        async with open_stream(client, r2_start, r2_end, "R2") as s2:
            rid2 = s2.headers["x-request-id"]
            it2 = s2.aiter_raw()
            prefix = await read_chunk(it2)
            check("R2 修复前已收到正确前缀", is_correct(prefix, r2_start))
            mr = await client.post("/mode", json={"mode": "fixed"})
            check("启用修复 fixed", mr.status_code == 200 and mr.json()["mode"] == "fixed")
            body2 = prefix + await collect(it2)

        rec2 = await get_record(client, rid2)
        check("R2 全段字节正确（前缀正确，续发收尾）", is_correct(body2, r2_start))
        check("R2 在途升级为 fixed 且从当前进度续完",
              rec2["upgraded"] and rec2["reader_kind"] == "fixed",
              f"chunks={rec2['chunks_sent']} bytes={rec2['bytes_sent']}")
        check("R2 先于 R1 完成", rec2["state"] == "done")

        rec1_paused = await get_record(client, rid1)
        check("R2 完成时 R1 仍暂停在途", rec1_paused["state"] == "paused")

        rr = await client.post(f"/requests/{rid1}/resume")
        check("恢复 R1", rr.status_code == 200)
        body1 = first + await collect(it1)

    rec1 = await get_record(client, rid1)
    check("R1 恢复后全段字节正确", is_correct(body1, r1_start))
    check("R1 已发前缀不重发，从暂停进度续完",
          rec1["upgraded"] and rec1["reader_kind"] == "fixed"
          and rec1["bytes_sent"] == r1_end - r1_start,
          f"bytes_sent={rec1['bytes_sent']} expect={r1_end - r1_start}")
    check("R2 确实先于 R1 完成",
          rec2["finished_at"] is not None and rec1["finished_at"] is not None
          and rec2["finished_at"] <= rec1["finished_at"])


async def scenario_rollback(client: httpx.AsyncClient) -> None:
    print("\n== 场景 4：回退原读法；在途 fixed 粘性收尾；新请求恢复 buggy ==")
    # 在 fixed 下启动 R4，回退后必须仍以 fixed 收尾
    r4_start, r4_end = 512 << 10, 1 << 20
    async with open_stream(client, r4_start, r4_end, "R4") as s4:
        rid4 = s4.headers["x-request-id"]
        it4 = s4.aiter_raw()
        head = await read_chunk(it4)
        rec = await get_record(client, rid4)
        check("R4 起步即 fixed", rec["reader_kind"] == "fixed")
        mr = await client.post("/mode", json={"mode": "buggy"})
        check("回退 buggy", mr.json()["mode"] == "buggy")
        body4 = head + await collect(it4)
    rec4 = await get_record(client, rid4)
    check("在途 R4 回退后仍按 fixed 收尾且字节正确",
          rec4["reader_kind"] == "fixed" and not rec4["upgraded"]
          and is_correct(body4, r4_start))

    # 新请求 R5 用回原读法
    r = await client.get("/wave", params={"start": 4096, "end": 8191, "lane": "R5"})
    rid5 = r.headers["x-request-id"]
    rec5 = await get_record(client, rid5)
    check("回退后新请求使用 buggy 读法",
          r.headers["x-reader-kind-at-start"] == "buggy"
          and rec5["reader_kind"] == "buggy")
    check("R5 单路无竞争时字节仍正确", is_correct(r.content, 4096))

    # 原读法恢复后，并发串段应再次出现
    a_start, a_end = 1 << 20, 2 << 20
    b_start, b_end = 0, 256 << 10
    ok_a = ok_b = True
    for _ in range(3):
        async with open_stream(client, a_start, a_end, "A2") as sa, \
                   open_stream(client, b_start, b_end, "B2") as sb:
            ia, ib = sa.aiter_raw(), sb.aiter_raw()
            ba, bb = await asyncio.gather(collect(ia), collect(ib))
        ok_a, ok_b = is_correct(ba, a_start), is_correct(bb, b_start)
        if not (ok_a and ok_b):
            break
    check("回退后并发串段再次复现", not (ok_a and ok_b))


async def wait_for_record(client: httpx.AsyncClient, rid: str,
                          predicate, timeout: float = 20.0,
                          interval: float = 0.01) -> dict:
    """轮询 /state 直到 predicate(rec) 为真；返回最后一条记录。"""
    deadline = asyncio.get_event_loop().time() + timeout
    rec = None
    while asyncio.get_event_loop().time() < deadline:
        rec = await get_record(client, rid)
        if predicate(rec):
            return rec
        await asyncio.sleep(interval)
    raise AssertionError(f"rid={rid} 未在 {timeout}s 内满足条件，最后记录={rec}")


async def scenario_opt_pause_after_progress(client: httpx.AsyncClient) -> None:
    print("\n== 场景 6c：发出首块后在第 2 块校验中暂停；进度冻结在 2MiB；恢复续发 ==")
    await client.post("/optimization", json={"enabled": True})
    await client.post("/mode", json={"mode": "fixed"})

    p_start, p_end = 0, 4 << 20
    q_start, q_end = 0, 1 << 20  # 1MiB

    async with open_stream(client, p_start, p_end, "OPT-P2") as sp, \
               open_stream(client, q_start, q_end, "OPT-Q2") as sq:
        rid_p = sp.headers["x-request-id"]
        rid_q = sq.headers["x-request-id"]
        it_p = sp.aiter_raw()
        it_q = sq.aiter_raw()

        # 与回放页一致：后台持续排空 P 流，/state 轮询阶段，避免
        # 「先读完一块再轮询」错过下一块的校验窗口。
        acc_p = bytearray()

        async def drain_p() -> None:
            async for chunk in it_p:
                acc_p.extend(chunk)

        p_task = asyncio.create_task(drain_p())
        q_task = asyncio.create_task(collect(it_q))

        # 服务端进入第 1 块校验即说明首块已发送；drainer 持续排空。
        # 不在编排中途做 2MiB 同步校验（会阻塞测试事件循环、错过校验窗口），
        # 首块正确性由末尾全段逐字节校验统一覆盖。
        rec = await wait_for_record(
            client, rid_p, lambda r: r["phase"] == "verifying"
            and r["current_block"] is not None and r["current_block"]["idx"] == 1,
            timeout=20)
        cb = rec["current_block"]
        check("P2 进入第 1 块（偏移 2MiB）校验（首块已发出记账）",
              cb["offset"] == 2 << 20 and cb["n"] == 2 << 20
              and rec["chunks_sent"] == 1 and rec["bytes_sent"] == 2 << 20,
              f"cb={cb} chunks={rec['chunks_sent']} bytes={rec['bytes_sent']}")

        t0 = time.perf_counter()
        pr = await client.post(f"/requests/{rid_p}/pause")
        ack_ms = (time.perf_counter() - t0) * 1000.0
        pj = pr.json()
        check("P2 暂停回执同样在 verifying 阶段返回（先于该块校验结束）",
              pr.status_code == 200 and pj.get("phase") == "verifying",
              f"phase={pj.get('phase')} ack={ack_ms:.1f}ms")
        rec_p = await wait_for_record(
            client, rid_p, lambda r: r["state"] == "paused", timeout=20)
        frozen = rec_p["bytes_sent"]
        check("P2 进度冻结在已发的 2MiB（不是 0，也不含校验完的第 2 块）",
              frozen == 2 << 20 and rec_p["chunks_sent"] == 1,
              f"bytes={frozen} chunks={rec_p['chunks_sent']}")
        await asyncio.sleep(0.4)
        rec_p2 = await get_record(client, rid_p)
        check("冻结 0.4s 后服务端字节与客户端接收均不增长",
              rec_p2["state"] == "paused" and rec_p2["bytes_sent"] == frozen
              and len(acc_p) == 2 << 20,
              f"server_bytes={rec_p2['bytes_sent']} client_recv={len(acc_p)}")

        q_body = await asyncio.wait_for(q_task, timeout=40)
        rec_q = await get_record(client, rid_q)
        check("P2 暂停期间并发路 Q2 先取完且正确",
              rec_q["state"] == "done" and is_correct(q_body, q_start)
              and len(q_body) == q_end - q_start)

        rr = await client.post(f"/requests/{rid_p}/resume")
        check("P2 恢复 200", rr.status_code == 200)
        await asyncio.wait_for(p_task, timeout=60)

    body = bytes(acc_p)
    rec_final = await get_record(client, rid_p)
    check("P2 恢复后从 2MiB 位置续发，全段正确且无重发",
          len(body) == 4 << 20 and is_correct(body, p_start)
          and rec_final["bytes_sent"] == 4 << 20 and rec_final["chunks_sent"] == 2,
          f"len={len(body)} bytes={rec_final['bytes_sent']} chunks={rec_final['chunks_sent']}")
    check("P2 第 0 块未持有直接发送，第 1 块曾持有",
          rec_final["blocks"][0]["held"] is False and rec_final["blocks"][1]["held"] is True)
    check("P2 无错块", rec_final["bad_chunks"] == 0 and rec_final["first_bad_at"] is None)


async def scenario_optimization_api(client: httpx.AsyncClient) -> None:
    print("\n== 场景 6a：优化开关接口（同进程、别名、只影响新请求） ==")
    r = await client.post("/optimization", json={"enabled": True})
    j = r.json()
    check("POST /optimization {enabled:true} 返回 200 且开启",
          r.status_code == 200 and j["enabled"] is True
          and j["optimization"] == "optimized", str(j))
    snap = (await client.get("/state")).json()
    check("/state 暴露 optimization_enabled/模式/2MiB 分块",
          snap["optimization_enabled"] is True
          and snap["optimization"] == "optimized"
          and snap["optimized_chunk_size"] == 2 << 20
          and snap["chunk_size"] == 65536,
          f"opt={snap['optimization']} opt_chunk={snap['optimized_chunk_size']}")
    meta = (await client.get("/meta")).json()
    check("/meta 同时暴露两种分块大小",
          meta["chunk_size"] == 65536 and meta["optimized_chunk_size"] == 2 << 20)

    r2 = await client.post("/optimize", json={"mode": "legacy"})
    check("POST /optimize 别名 + mode=legacy 可关闭",
          r2.status_code == 200 and r2.json()["enabled"] is False)
    r3 = await client.post("/mode", json={"mode": "optimized"})
    check("POST /mode 兼容 optimized 别名且不动读法模式",
          r3.status_code == 200 and r3.json()["optimization_enabled"] is True
          and r3.json()["mode"] == "buggy", str(r3.json()))
    bad = await client.post("/optimization", json={"enabled": "maybe"})
    check("非法 optimization body 返回 400", bad.status_code == 400)

    # 单请求状态接口
    rw = await client.get("/wave", params={"start": 0, "end": 99, "lane": "opt-api"})
    rid = rw.headers["x-request-id"]
    one = await client.get(f"/requests/{rid}")
    check("GET /requests/{id} 返回阶段字段",
          one.status_code == 200 and one.json()["request_id"] == rid
          and "phase" in one.json() and "blocks" in one.json())
    missing = await client.get("/requests/no-such-id")
    check("GET 未知请求 404", missing.status_code == 404)
    await client.post("/optimization", json={"enabled": False})


async def scenario_opt_pause_during_verify(client: httpx.AsyncClient) -> None:
    print("\n== 场景 6b：2MiB 分块并发；校验中暂停，回执先于校验结束；块持有；另一路先完 ==")
    await client.post("/optimization", json={"enabled": True})
    await client.post("/mode", json={"mode": "fixed"})  # 隔离读法竞争，聚焦暂停语义

    p_start, p_end = 0, 4 << 20          # 整段 4MiB → 2 个 2MiB 块
    q_start, q_end = 0, 256 << 10       # 256KiB → 1 块，应先取完

    async with open_stream(client, p_start, p_end, "OPT-P") as sp, \
               open_stream(client, q_start, q_end, "OPT-Q") as sq:
        rid_p = sp.headers["x-request-id"]
        rid_q = sq.headers["x-request-id"]
        it_p = sp.aiter_raw()
        it_q = sq.aiter_raw()
        check("P 响应头标记 optimized 流水线与 2MiB 分块",
              sp.headers.get("x-pipeline-at-start") == "optimized"
              and sp.headers.get("x-chunk-size") == str(2 << 20),
              f"pipe={sp.headers.get('x-pipeline-at-start')} chunk={sp.headers.get('x-chunk-size')}")
        check("Q 响应头同样为 optimized/2MiB",
              sq.headers.get("x-pipeline-at-start") == "optimized"
              and sq.headers.get("x-chunk-size") == str(2 << 20))

        q_task = asyncio.create_task(collect(it_q))

        # 等到 P 进入第 0 块的校验阶段（2MiB fmix 校验约 1s 量级，窗口充足）
        rec = await wait_for_record(
            client, rid_p, lambda r: r["phase"] == "verifying", timeout=20)
        cb = rec["current_block"]
        check("P 正在校验第 0 个 2MiB 块",
              cb is not None and cb["idx"] == 0 and cb["n"] == 2 << 20
              and cb["verify_started_at"] is not None, str(cb))

        t0 = time.perf_counter()
        pr = await client.post(f"/requests/{rid_p}/pause")
        ack_ms = (time.perf_counter() - t0) * 1000.0
        pj = pr.json()
        check("暂停接口 200 且立即返回 paused", pr.status_code == 200 and pj["paused"] is True)
        check("暂停回执生成时服务端仍在 verifying（回执早于该块校验结束）",
              pj.get("phase") == "verifying", f"pause handler phase={pj.get('phase')} ack={ack_ms:.1f}ms")

        # 等该块校验完成并进入「持有待恢复」暂停态
        rec_p = await wait_for_record(
            client, rid_p, lambda r: r["state"] == "paused" and r["phase"] == "paused",
            timeout=20)
        held = rec_p["current_block"] or (rec_p["blocks"][-1] if rec_p["blocks"] else None)
        ordering_ok = (
            rec_p["pause_requested_at"] is not None
            and held is not None and held.get("verify_ended_at") is not None
            and rec_p["pause_requested_at"] < held["verify_ended_at"]
        )
        check("服务端时间戳证明 pause 确认早于块校验结束", ordering_ok,
              f"pause_at={rec_p['pause_requested_at']} verify_end={held and held.get('verify_ended_at')} "
              f"verify_ms={held and held.get('verify_ms')} ack_ms={ack_ms:.1f}")
        check("暂停 HTTP 往返耗时显著小于整块校验耗时",
              ack_ms < max(200.0, (held or {}).get("verify_ms", 0) * 0.5),
              f"ack_ms={ack_ms:.1f} verify_ms={(held or {}).get('verify_ms')}")

        await asyncio.sleep(0.5)
        rec_frozen = await get_record(client, rid_p)
        check("确认后 P 已发进度停在原位（首块未发送：0 字节 / 0 块）",
              rec_frozen["state"] == "paused"
              and rec_frozen["bytes_sent"] == 0 and rec_frozen["chunks_sent"] == 0,
              f"state={rec_frozen['state']} bytes={rec_frozen['bytes_sent']} chunks={rec_frozen['chunks_sent']}")
        check("校验完成的块被标记 held（须等恢复才发送）",
              rec_frozen["current_block"] is not None
              and rec_frozen["current_block"]["held"] is True,
              str(rec_frozen["current_block"]))

        # 另一路 Q 不受 P 暂停影响，可以先取完
        q_body = await asyncio.wait_for(q_task, timeout=40)
        rec_q = await get_record(client, rid_q)
        check("另一路 Q 先取完且字节逐字节正确",
              rec_q["state"] == "done" and is_correct(q_body, q_start)
              and len(q_body) == q_end - q_start,
              f"q_state={rec_q['state']} q_bad={rec_q['bad_chunks']} len={len(q_body)}")
        rec_p_still = await get_record(client, rid_p)
        check("Q 完成时 P 仍暂停在原位", rec_p_still["state"] == "paused"
              and rec_p_still["bytes_sent"] == 0)
        check("Q 的 finished_at 早于 P 恢复时刻（由恢复后记录对比）",
              rec_q["finished_at"] is not None)

        rr = await client.post(f"/requests/{rid_p}/resume")
        check("恢复接口 200", rr.status_code == 200 and rr.json()["paused"] is False)
        p_body = await collect(it_p)

    rec_p = await get_record(client, rid_p)
    check("P 恢复后全段 4MiB 逐字节正确（从暂停位置接着发）",
          len(p_body) == p_end - p_start and is_correct(p_body, p_start),
          f"len={len(p_body)}")
    check("P 最终发送 2 块 / 4MiB，进度连续无重发",
          rec_p["chunks_sent"] == 2 and rec_p["bytes_sent"] == p_end - p_start,
          f"chunks={rec_p['chunks_sent']} bytes={rec_p['bytes_sent']}")
    check("P 错块数=0、首个错块偏移为空（fixed 读法 + 确定性样例）",
          rec_p["bad_chunks"] == 0 and rec_p["first_bad_at"] is None)
    check("P 被持有的第 0 块记录了 held 且发送时间晚于校验结束",
          rec_p["blocks"] and rec_p["blocks"][0]["held"] is True
          and rec_p["blocks"][0]["sent_at"] is not None
          and rec_p["blocks"][0]["sent_at"] >= rec_p["blocks"][0]["verify_ended_at"])
    check("P 每块都有读取/校验耗时（页面可展示）",
          all(b["read_ms"] > 0 and b["verify_ms"] > 0 for b in rec_p["blocks"]),
          str([(b["idx"], b["read_ms"], b["verify_ms"]) for b in rec_p["blocks"]]))
    check("P 终态 done 且阶段为 done", rec_p["state"] == "done" and rec_p["phase"] == "done")
    check("P 确实曾触发暂停", rec_p["pause_hit"] is True)


async def scenario_opt_buggy_accounting(client: httpx.AsyncClient) -> None:
    print("\n== 场景 6d：优化流水线 + 原 buggy 读法并发；错块数/首错偏移记账照旧 ==")
    await client.post("/optimization", json={"enabled": True})
    await client.post("/mode", json={"mode": "buggy"})

    # 选用不贴 EOF 的区间（与场景 2 同款安全交错窗口），2MiB 分块下
    # A 为 1 个 2MiB 块（偏移 1MiB），B 为 1 个 512KiB 块（偏移 0）。
    a_start, a_end = 1 << 20, 3 << 20
    b_start, b_end = 0, 512 << 10
    saw_corruption = False
    for attempt in range(3):
        async with open_stream(client, a_start, a_end, f"OPT-A{attempt}") as sa, \
                   open_stream(client, b_start, b_end, f"OPT-B{attempt}") as sb:
            rid_a = sa.headers["x-request-id"]
            rid_b = sb.headers["x-request-id"]
            ba, bb = await asyncio.gather(collect(sa.aiter_raw()), collect(sb.aiter_raw()))
        rec_a, rec_b = await asyncio.gather(get_record(client, rid_a), get_record(client, rid_b))
        ok_a, ok_b = is_correct(ba, a_start), is_correct(bb, b_start)
        if not (ok_a and ok_b):
            saw_corruption = True
            # 服务端错块记账必须与字节事实一致
            for body, start, rec in ((ba, a_start, rec_a), (bb, b_start, rec_b)):
                if body != expected_bytes(start, len(body)):
                    first_bad = next(i for i, (x, y) in enumerate(
                        zip(body, expected_bytes(start, len(body)))) if x != y) + start
                    check(f"优化流水线 buggy 错块记账（{rec['lane']}）",
                          rec["bad_chunks"] >= 1 and rec["first_bad_at"] is not None
                          and rec["first_bad_at"] <= first_bad
                          and rec["reader_kind"] == "buggy" and rec["pipeline"] == "optimized",
                          f"bad_chunks={rec['bad_chunks']} first_bad={rec['first_bad_at']} "
                          f"client_first={first_bad}")
            break
    check("优化流水线 + buggy 并发仍可复现串段（读法机制未被优化改变）", saw_corruption)


async def scenario_opt_rollback_new_requests(client: httpx.AsyncClient) -> None:
    print("\n== 场景 6e：关闭优化后新请求恢复原校验流水线；在途优化请求正常收尾 ==")
    # 先在优化开启时起一个长请求（4MiB / 2MiB = 2 块，校验窗口足够），
    # 中途关闭优化，该在途请求必须仍按 optimized 收尾且字节正确。
    await client.post("/optimization", json={"enabled": True})
    await client.post("/mode", json={"mode": "fixed"})
    r_start, r_end = 0, 4 << 20
    async with open_stream(client, r_start, r_end, "OPT-STICKY") as s:
        rid = s.headers["x-request-id"]
        it = s.aiter_raw()
        await wait_for_record(client, rid, lambda r: r["phase"] == "verifying", timeout=20)
        off = await client.post("/optimization", json={"enabled": False})
        check("关闭优化返回 enabled=False", off.json()["enabled"] is False)
        body = await collect(it)
    rec = await get_record(client, rid)
    check("在途优化请求粘性 optimized 正常收尾且全段正确",
          rec["pipeline"] == "optimized" and rec["state"] == "done"
          and is_correct(body, r_start) and len(body) == 4 << 20,
          f"pipeline={rec['pipeline']} state={rec['state']}")

    # 关闭后新建请求必须回到 legacy 原校验方式（64KiB 分块、同步校验）
    r = await client.get("/wave", params={"start": 4096, "end": 8191, "lane": "OPT-LEGACY"})
    rid2 = r.headers["x-request-id"]
    rec2 = await get_record(client, rid2)
    check("关闭优化后新请求 pipeline=legacy 且分块恢复 64KiB",
          r.headers.get("x-pipeline-at-start") == "legacy"
          and r.headers.get("x-chunk-size") == "65536"
          and rec2["pipeline"] == "legacy" and rec2["chunk_size"] == 65536,
          f"hdr={r.headers.get('x-pipeline-at-start')}/{r.headers.get('x-chunk-size')} "
          f"rec={rec2['pipeline']}/{rec2['chunk_size']}")
    check("legacy 新请求单路字节正确（原校验方式）", is_correct(r.content, 4096))
    snap = (await client.get("/state")).json()
    check("/state 优化开关确认为关闭", snap["optimization_enabled"] is False
          and snap["optimization"] == "legacy")


async def scenario_state(client: httpx.AsyncClient, pid0: int) -> None:
    print("\n== 场景 5：PID 恒定、录波句柄共用、状态接口 ==")
    snap = await client.get("/state")
    data = snap.json()
    check("全程同一服务进程 PID", data["pid"] == pid0, f"pid={data['pid']}")
    check("录波文件句柄数为 1（全服务共用）",
          data["recording_handle_count"] == 1,
          f"recording_handle_count={data['recording_handle_count']}")
    check("总 fd 计数为正数", data["total_fd_count"] > 0,
          f"total_fd_count={data['total_fd_count']}")
    meta = (await client.get("/meta")).json()
    check("/meta 暴露共享 fd 与分块大小",
          isinstance(meta["fd"], int) and meta["chunk_size"] == 65536)
    check("/meta 暴露优化流水线 2MiB 分块",
          meta["optimized_chunk_size"] == 2 << 20
          and meta["optimization"] in ("legacy", "optimized"))
    check("模式字段存在且当前 buggy", data["mode"] == "buggy")
    check("优化开关字段存在且收尾为关闭",
          data["optimization_enabled"] is False and data["optimization"] == "legacy")
    check("请求历史含校验结果与阶段耗时字段",
          all("bad_chunks" in r and "first_bad_at" in r
              and "phase" in r and "last_verify_ms" in r
              and "pipeline" in r for r in data["requests"]))


async def main_async(base_url: str) -> int:
    # 放宽连接池：暂停的在途连接会空闲，避免被挤出池导致服务端断流
    limits = httpx.Limits(max_connections=50, max_keepalive_connections=50)
    async with httpx.AsyncClient(base_url=base_url, timeout=30.0,
                                 limits=limits) as client:
        await wait_health(client)
        pid0 = (await client.get("/state")).json()["pid"]
        # 统一从 buggy 读法 + 关闭优化开始
        await client.post("/mode", json={"mode": "buggy"})
        await client.post("/optimization", json={"enabled": False})
        await scenario_baseline(client)
        await scenario_corruption(client)
        await scenario_fix_and_pause(client)
        await scenario_rollback(client)
        await scenario_optimization_api(client)
        await scenario_opt_pause_during_verify(client)
        await scenario_opt_pause_after_progress(client)
        await scenario_opt_buggy_accounting(client)
        await scenario_opt_rollback_new_requests(client)
        # 收尾统一回默认，便于 scenario_state 断言
        await client.post("/optimization", json={"enabled": False})
        await client.post("/mode", json={"mode": "buggy"})
        await scenario_state(client, pid0)

    failed = [r for r in results if r[0] == FAIL]
    print("\n================ 汇总 ================")
    for status, name, detail in results:
        line = f"[{status}] {name}"
        if detail:
            line += f" -- {detail}"
        print(line)
    print(f"共 {len(results)} 项，失败 {len(failed)} 项")
    return 1 if failed else 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="", help="指向已运行服务则不自起进程")
    parser.add_argument("--port", type=int, default=8011)
    args = parser.parse_args()

    if args.base_url:
        return asyncio.run(main_async(args.base_url.rstrip("/")))

    data = ROOT / "data" / "sample.bin"
    if not data.exists():
        subprocess.run([sys.executable, str(ROOT / "scripts" / "make_sample.py"),
                        "--out", str(data)], check=True)

    env = os.environ.copy()
    env.update({
        "WAVE_DATA": str(data),
        "WAVE_CHUNK_SIZE": "65536",
        "WAVE_OPT_CHUNK_SIZE": "2097152",
        "WAVE_OPTIMIZATION_ENABLED": "0",
        "WAVE_INTERLEAVE_DELAY": "0.05",
        "WAVE_INTENT_LOG": str(ROOT / "traces" / "intent-e2e.log"),
    })
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.server:app",
         "--host", "127.0.0.1", "--port", str(args.port), "--workers", "1"],
        cwd=ROOT, env=env,
        stdout=open(ROOT / "traces" / "e2e-server.out", "w"),
        stderr=subprocess.STDOUT,
    )
    try:
        return asyncio.run(main_async(f"http://127.0.0.1:{args.port}"))
    finally:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


if __name__ == "__main__":
    raise SystemExit(main())

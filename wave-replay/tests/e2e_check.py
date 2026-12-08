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
    check("模式字段存在且当前 buggy", data["mode"] == "buggy")
    check("请求历史含校验结果字段",
          all("bad_chunks" in r and "first_bad_at" in r for r in data["requests"]))


async def main_async(base_url: str) -> int:
    # 放宽连接池：暂停的在途连接会空闲，避免被挤出池导致服务端断流
    limits = httpx.Limits(max_connections=50, max_keepalive_connections=50)
    async with httpx.AsyncClient(base_url=base_url, timeout=30.0,
                                 limits=limits) as client:
        await wait_health(client)
        pid0 = (await client.get("/state")).json()["pid"]
        # 统一从 buggy 开始
        await client.post("/mode", json={"mode": "buggy"})
        await scenario_baseline(client)
        await scenario_corruption(client)
        await scenario_fix_and_pause(client)
        await scenario_rollback(client)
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

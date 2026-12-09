#!/usr/bin/env python3
"""不依赖网络的轻量单元测试：Range 解析、样例规则、strace 转义解码、
优化流水线开关与暂停闸门。"""

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from app.sample import expected_byte, expected_bytes, chunk_has_unique_windows  # noqa: E402
from app.server import parse_single_range, RangeError  # noqa: E402
from app.control import (  # noqa: E402
    Registry, PIPELINE_LEGACY, PIPELINE_OPTIMIZED,
)
from analyze_trace import octal_unescape  # noqa: E404

fails = []


def expect(name: str, cond: bool, detail: str = "") -> None:
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f" -- {detail}" if detail else ""))
    if not cond:
        fails.append(name)


def test_sample_rule() -> None:
    print("== 样例字节规则 ==")
    data = expected_bytes(0, 4096)
    expect("expected_bytes 与逐字节 expected_byte 一致",
           all(data[i] == expected_byte(i) for i in range(4096)))
    expect("4MiB 范围内 64K 窗口两两不同", chunk_has_unique_windows(4 * 1024 * 1024))
    expect("不同偏移首字节大概率不同", expected_byte(0) != expected_byte(1 << 20))


def test_range_parse() -> None:
    print("== 单段 Range 解析 ==")
    size = 4 * 1024 * 1024
    expect("普通区间转左闭右开", parse_single_range("bytes=0-99", size) == (0, 100))
    expect("带空格可解析", parse_single_range("bytes= 100 - 200 ", size) == (100, 201))
    for bad, label in [
        ("items=0-10", "非 bytes 单位"),
        ("bytes=0-10,20-30", "多段"),
        ("bytes=-100", "后缀范围"),
        ("bytes=100-", "开放结束"),
        ("bytes=200-100", "起止倒置"),
    ]:
        try:
            parse_single_range(bad, size)
            expect(f"拒绝{label}", False, bad)
        except RangeError:
            expect(f"拒绝{label}", True)
    try:
        parse_single_range("bytes=0-99999999", size)
        expect("越界抛 416", False)
    except RangeError as exc:
        expect("越界抛 416", exc.status == 416)


def test_unescape() -> None:
    print("== strace 转义解码 ==")
    expect("八进制转义", octal_unescape("\\20I\\337X") == bytes([0x10, 0x49, 0xDF, 0x58]))
    expect("NUL 转义", octal_unescape("\\0\\300") == bytes([0x00, 0xC0]))
    expect("简单转义 v/f/引号",
           octal_unescape("\\v\\f\\\"") == bytes([0x0B, 0x0C, 0x22]))
    expect("limit 截断", len(octal_unescape("\\300\\301\\302", limit=2)) == 2)
    expect("可打印字符原样", octal_unescape("GoX}") == b"GoX}")


def test_optimization_registry() -> None:
    print("== 优化流水线开关 / 分块 / 暂停闸门 ==")
    reg = Registry(optimization_enabled=False,
                   optimized_chunk_size=2 << 20, legacy_chunk_size=65536)
    expect("默认关闭优化，新请求走 legacy",
           reg.pipeline_for_new_request() == PIPELINE_LEGACY)
    r_legacy = reg.create("L", 0, 100)
    expect("legacy 请求分块为 64KiB 且流水线粘性",
           r_legacy.pipeline == PIPELINE_LEGACY and r_legacy.chunk_size == 65536)

    old = reg.set_optimization(True)
    expect("开启优化返回旧状态 False", old is False and reg.optimization_enabled is True)
    expect("开启后新请求走 optimized 且分块 2MiB",
           reg.pipeline_for_new_request() == PIPELINE_OPTIMIZED)
    r_opt = reg.create("P", 0, 4 << 20)
    expect("optimized 请求分块为 2097152",
           r_opt.pipeline == PIPELINE_OPTIMIZED and r_opt.chunk_size == 2 << 20)
    expect("在途 legacy 请求不被开关改写（粘性收尾）",
           r_legacy.pipeline == PIPELINE_LEGACY)

    expect("暂停已登记请求返回 True 并清闸门", reg.pause(r_opt.request_id) is True
           and r_opt.gate is not None and not r_opt.gate.is_set()
           and r_opt.pause_requested_at is not None)
    expect("暂停未知请求返回 False", reg.pause("nope") is False)
    expect("暂停集合包含该请求", reg.is_paused(r_opt.request_id))
    reg.resume(r_opt.request_id)
    expect("恢复后闸门放行且移出暂停集合",
           r_opt.gate.is_set() and not reg.is_paused(r_opt.request_id))

    async def gate_wait():
        # 闸门 clear 时 wait 必须挂起；set 后立即放行
        reg.pause(r_opt.request_id)
        got = {"waited": False}

        async def waiter():
            await r_opt.gate.wait()
            got["waited"] = True

        task = asyncio.ensure_future(waiter())
        await asyncio.sleep(0.05)
        expect("暂停期间块闸门等待（不放行）", got["waited"] is False)
        reg.resume(r_opt.request_id)
        await asyncio.wait_for(task, timeout=1.0)
        expect("恢复后闸门等待返回", got["waited"] is True)

    asyncio.run(gate_wait())

    snap = reg.snapshot()
    expect("快照含优化开关与分块字段",
           snap["optimization_enabled"] is True
           and snap["optimization"] == PIPELINE_OPTIMIZED
           and snap["optimized_chunk_size"] == 2097152)
    rec_dict = r_opt.to_dict()
    expect("记录字典含阶段耗时与块明细字段",
           all(k in rec_dict for k in ("phase", "last_read_ms", "last_verify_ms",
                                       "current_block", "blocks", "pipeline")))


if __name__ == "__main__":
    test_sample_rule()
    test_range_parse()
    test_unescape()
    test_optimization_registry()
    print(f"\n单元测试失败 {len(fails)} 项")
    raise SystemExit(1 if fails else 0)

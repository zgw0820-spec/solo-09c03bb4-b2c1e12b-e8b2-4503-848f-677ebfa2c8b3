#!/usr/bin/env python3
"""不依赖网络的轻量单元测试：Range 解析、样例规则、strace 转义解码。"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from app.sample import expected_byte, expected_bytes, chunk_has_unique_windows  # noqa: E402
from app.server import parse_single_range, RangeError  # noqa: E402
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


if __name__ == "__main__":
    test_sample_rule()
    test_range_parse()
    test_unescape()
    print(f"\n单元测试失败 {len(fails)} 项")
    raise SystemExit(1 if fails else 0)

#!/usr/bin/env python3
"""分析 strace 轨迹，证明共享文件偏移如何被两路读取错用。

要点：
- ``strace -ff`` 按线程 TID 分文件，线程池里两个工作线程各写一份；
- ``-yy`` 会在 fd 后标注路径，按录波路径过滤（fd 号会被复用，不能只看号）；
- buggy 阶段按时间线还原「线程 A seek → 线程 B seek 改走同一 fd 偏移
  → 线程 A read 读到 B 的区间」，并把 read 内容反查出实际来源偏移；
- fixed 阶段核对 pread64 绝对偏移；回退阶段确认 pread64 消失。
"""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

RX_LSEEK = re.compile(r"^(?P<ts>\d+\.\d+)\s+lseek\((?P<fd>\d+)<(?P<path>[^>]+)>,\s*"
                      r"(?P<off>-?\d+), SEEK_SET\)")
RX_READ = re.compile(r"^(?P<ts>\d+\.\d+)\s+read\((?P<fd>\d+)<(?P<path>[^>]+)>,\s*"
                     r"\"(?P<data>(?:[^\"\\]|\\.)*)\"[^,]*, (?P<n>\d+)\) = (?P<got>\d+)")
RX_PREAD = re.compile(r"^(?P<ts>\d+\.\d+)\s+pread64\((?P<fd>\d+)<(?P<path>[^>]+)>,\s*"
                      r"\"(?:[^\"\\]|\\.)*\"[^,]*, (?P<n>\d+), (?P<off>-?\d+)\) = (?P<got>\d+)")
RX_TID = re.compile(r"\.(\d+)$")


def octal_unescape(s: str, limit: int = 32) -> bytes:
    """解码 strace 字符串转义（仅取前 limit 字节用于指纹）。

    strace 规则：``\\ooo`` 为 1~3 位八进制（如 ``\\20``=0x10、``\\0``=NUL），
    另有 ``\\v \\t \\r \\n \\" \\\\`` 等简单转义，可打印字符原样出现。
    """
    simple = {"v": 0x0B, "t": 0x09, "r": 0x0D, "n": 0x0A, "f": 0x0C,
              "b": 0x08, "a": 0x07, '"': 0x22, "\\": 0x5C}
    out = bytearray()
    i = 0
    while i < len(s) and len(out) < limit:
        c = s[i]
        if c == "\\" and i + 1 < len(s):
            nxt = s[i + 1]
            if nxt in "01234567":
                digits = ""
                j = i + 1
                while j < len(s) and len(digits) < 3 and s[j] in "01234567":
                    digits += s[j]
                    j += 1
                out.append(int(digits, 8))
                i = j
                continue
            if nxt in simple:
                out.append(simple[nxt])
                i += 2
                continue
        out.append(ord(c) & 0xFF)
        i += 1
    return bytes(out)


def load_events(prefix: str, sample: str) -> list[dict]:
    sample_abs = str(Path(sample).resolve())
    events: list[dict] = []
    for path in sorted(Path(prefix).parent.glob(Path(prefix).name + "*")):
        m = RX_TID.search(path.name)
        tid = int(m.group(1)) if m else -1
        with open(path, encoding="utf-8", errors="replace") as f:
            for line in f:
                if sample_abs not in line:
                    continue
                for name, rx in (("lseek", RX_LSEEK), ("read", RX_READ), ("pread64", RX_PREAD)):
                    m = rx.search(line)
                    if not m:
                        continue
                    gd = m.groupdict()
                    ev = {"ts": float(gd["ts"]), "syscall": name, "tid": tid,
                          "fd": int(gd["fd"]), "line": line.rstrip()}
                    if "off" in gd:
                        ev["off"] = int(gd["off"])
                    if name == "read":
                        ev["fingerprint"] = octal_unescape(gd["data"])
                    events.append(ev)
                    break
    events.sort(key=lambda e: e["ts"])
    for idx, ev in enumerate(events):
        ev["idx"] = idx
    return events


def phase_of(ts: float, bounds: list[float]) -> int:
    if ts < bounds[1]:
        return 1
    if ts < bounds[2]:
        return 2
    return 3


def locate_offset(sample_data: bytes, fingerprint: bytes) -> int:
    """用 read 内容指纹反查它在录波文件中的真实来源偏移。"""
    pos = sample_data.find(fingerprint)
    return pos


def analyze(events: list[dict], bounds: list[float], intents: list[dict],
            sample_data: bytes) -> dict:
    per_phase = {1: {"lseek": 0, "read": 0, "pread64": 0},
                 2: {"lseek": 0, "read": 0, "pread64": 0},
                 3: {"lseek": 0, "read": 0, "pread64": 0}}
    for ev in events:
        per_phase[phase_of(ev["ts"], bounds)][ev["syscall"]] += 1

    # ---- buggy 阶段：lseek/read 是两次独立 executor 提交，可能落在不同线程，
    #      因此用服务端意图日志按时间顺序配对，不靠 TID 归属 ----
    buggy_seek_evs = [e for e in events if e["syscall"] == "lseek"
                      and phase_of(e["ts"], bounds) in (1, 3)]
    buggy_read_evs = [e for e in events if e["syscall"] == "read"
                      and phase_of(e["ts"], bounds) in (1, 3)]
    buggy_seek_intents = [i for i in intents if i["op"] == "lseek"]
    buggy_read_intents = [i for i in intents if i["op"] == "read"]
    interleave_hits: list[dict] = []
    pair_count = min(len(buggy_read_evs), len(buggy_read_intents))
    for k in range(pair_count):
        read_ev = buggy_read_evs[k]
        read_intent = buggy_read_intents[k]
        seek_ev = buggy_seek_evs[k] if k < len(buggy_seek_evs) else None
        intended = read_intent["offset"]
        actual = locate_offset(sample_data, read_ev["fingerprint"])
        intervening = [
            {"tid": e["tid"], "offset": e["off"]}
            for e in events[(seek_ev["idx"] + 1) if seek_ev else 0:read_ev["idx"]]
            if e["syscall"] == "lseek"
        ] if seek_ev else []
        if actual != intended:
            interleave_hits.append({
                "phase": phase_of(read_ev["ts"], bounds),
                "reader_tid": read_ev["tid"],
                "seeker_tid": seek_ev["tid"] if seek_ev else None,
                "rid": read_intent["rid"],
                "lane": read_intent["lane"],
                "intended_offset": intended,
                "actual_data_offset": actual,
                "intervening_seeks": intervening,
                "seek_ts": seek_ev["ts"] if seek_ev else None,
                "read_ts": read_ev["ts"],
            })
    pairing = {
        "buggy_read_syscalls": len(buggy_read_evs),
        "buggy_read_intents": len(buggy_read_intents),
        "buggy_seek_syscalls": len(buggy_seek_evs),
        "buggy_seek_intents": len(buggy_seek_intents),
    }

    # ---- fixed 阶段：pread64 绝对偏移与意图逐条核对 ----
    phase2_preads = [e for e in events if e["syscall"] == "pread64"
                     and phase_of(e["ts"], bounds) == 2]
    phase2_intents = [i for i in intents if i["op"] == "pread"]
    pread_ok = pread_bad = 0
    pread_details: list[dict] = []
    for ev, intent in zip(phase2_preads, phase2_intents):
        good = ev["off"] == intent["offset"]
        pread_ok += int(good)
        pread_bad += int(not good)
        if len(pread_details) < 10:
            pread_details.append({"syscall_off": ev["off"],
                                  "intent_off": intent["offset"],
                                  "rid": intent["rid"], "ok": good})
    pread_unmatched = abs(len(phase2_preads) - len(phase2_intents))

    return {
        "syscall_counts": per_phase,
        "buggy_pairing": pairing,
        "buggy_interleave_hits": len(interleave_hits),
        "interleave_evidence": interleave_hits[:10],
        "phase2_pread_syscalls": len(phase2_preads),
        "phase2_pread_intents": len(phase2_intents),
        "phase2_pread_ok": pread_ok,
        "phase2_pread_bad": pread_bad,
        "phase2_pair_count_mismatch": pread_unmatched,
        "phase2_no_lseek_read": per_phase[2]["lseek"] == 0 and per_phase[2]["read"] == 0,
        "phase2_details": pread_details,
        "phase3_pread_gone": per_phase[3]["pread64"] == 0,
        "phase1_pread_absent": per_phase[1]["pread64"] == 0,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--prefix", required=True)
    ap.add_argument("--phases", required=True)
    ap.add_argument("--intent", required=True)
    ap.add_argument("--sample", required=True)
    ap.add_argument("--report", required=True)
    args = ap.parse_args()

    events = load_events(args.prefix, args.sample)
    bounds = [float(x) for x in Path(args.phases).read_text().split()]
    intents = [json.loads(line) for line in
               Path(args.intent).read_text(encoding="utf-8").splitlines() if line.strip()]
    sample_data = Path(args.sample).read_bytes()
    tids = sorted({e["tid"] for e in events})
    result = analyze(events, bounds, intents, sample_data)
    result["tids_touching_sample"] = tids
    result["total_events"] = len(events)

    Path(args.report).write_text(
        json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")

    print("==== strace 分析 ====")
    print(f"触达录波文件的线程 TID: {tids}，命中事件 {len(events)} 条")
    for ph in (1, 2, 3):
        print(f"阶段{ph} 系统调用计数: {result['syscall_counts'][ph]}")
    print(f"buggy 阶段意图/系统调用配对: {result['buggy_pairing']}")
    print(f"buggy 阶段读错偏移（串段）次数: {result['buggy_interleave_hits']}")
    for hit in result["interleave_evidence"][:6]:
        who = ",".join(f"tid{x['tid']}->seek@{x['offset']}"
                       for x in hit["intervening_seeks"]) or "窗口内未捕获到中间 seek"
        print(f"  - 阶段{hit['phase']} {hit['lane']}(rid={hit['rid'][:8]}) "
              f"本想读偏移 {hit['intended_offset']}，期间 {who}；"
              f"read 实际内容来自偏移 {hit['actual_data_offset']}")
    print(f"fixed 阶段 pread64: 系统调用 {result['phase2_pread_syscalls']} 次，"
          f"意图 {result['phase2_pread_intents']} 次，偏移核对 "
          f"ok={result['phase2_pread_ok']} bad={result['phase2_pread_bad']}")
    print(f"fixed 阶段无 lseek/read 落到录波 fd: {result['phase2_no_lseek_read']}")
    print(f"回退后 pread64 消失、lseek+read 回来: "
          f"{result['phase3_pread_gone'] and result['syscall_counts'][3]['lseek'] > 0}")
    print(f"报告已写入 {args.report}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

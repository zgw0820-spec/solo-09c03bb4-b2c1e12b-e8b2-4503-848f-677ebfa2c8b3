#!/usr/bin/env python3
"""生成只读录波样例文件。

样例字节完全确定：byte(offset) = (A*offset + B) mod 256，
任意区间都能用 app.sample.expected_bytes 逐字节校验。
另写一个 .json sidecar 记录参数与整体 sha256。
"""

import argparse
import hashlib
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.sample import C1, C2, expected_bytes, chunk_has_unique_windows  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="生成只读录波样例")
    parser.add_argument("--out", default=os.environ.get("WAVE_DATA", "data/sample.bin"))
    parser.add_argument("--size", type=int, default=4 * 1024 * 1024, help="字节数，默认 4MiB")
    parser.add_argument("--block", type=int, default=1 << 20)
    args = parser.parse_args()

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)

    digest = hashlib.sha256()
    written = 0
    with open(out, "wb") as f:
        while written < args.size:
            n = min(args.block, args.size - written)
            chunk = expected_bytes(written, n)
            f.write(chunk)
            digest.update(chunk)
            written += n

    if not chunk_has_unique_windows(args.size):
        raise SystemExit("字节规则自检失败：存在相同的 64K 窗口，串段将不可见")

    os.chmod(out, 0o444)  # 只读录波
    sidecar = out.with_suffix(out.suffix + ".json")
    sidecar.write_text(json.dumps({
        "path": str(out),
        "size": args.size,
        "formula": "byte(offset) = fmix32(offset) & 0xff",
        "C1": C1,
        "C2": C2,
        "sha256": digest.hexdigest(),
        "read_only": True,
    }, indent=2, ensure_ascii=False), encoding="utf-8")
    os.chmod(sidecar, 0o444)
    print(f"wrote {out} ({args.size} bytes, mode 0444), sha256={digest.hexdigest()[:16]}...")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

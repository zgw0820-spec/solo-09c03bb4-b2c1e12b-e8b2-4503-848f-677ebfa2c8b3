"""录波样例的确定性字节规则。

样例每个字节都可由偏移量直接算出，便于任意区间做逐字节校验。
规则使用 32 位整数 finalizer 混合（类 MurmurHash3 fmix32），
使不同偏移上的整块内容可区分——早期线性同余方案周期只有 256 字节，
错位到 256 对齐偏移时串段不可见。

    byte(offset) = fmix32(offset) & 0xff
"""

MASK32 = 0xFFFFFFFF
C1 = 0x7FEB352D
C2 = 0x846CA68B


def expected_byte(offset: int) -> int:
    x = offset & MASK32
    x = ((x ^ (x >> 16)) * C1) & MASK32
    x = ((x ^ (x >> 15)) * C2) & MASK32
    x = x ^ (x >> 16)
    return x & 0xFF


def expected_bytes(start: int, n: int) -> bytes:
    """返回区间 [start, start+n) 应当出现的字节。"""
    mask, c1, c2 = MASK32, C1, C2
    out = bytearray(n)
    for i in range(n):
        x = (start + i) & mask
        x = ((x ^ (x >> 16)) * c1) & mask
        x = ((x ^ (x >> 15)) * c2) & mask
        out[i] = (x ^ (x >> 16)) & 0xFF
    return bytes(out)


def chunk_has_unique_windows(size: int, chunk: int = 1 << 16) -> bool:
    """自检：所有 chunk 对齐窗口两两不同，保证错位一个分块即可被校验发现。"""
    seen: set[bytes] = set()
    for off in range(0, size, chunk):
        n = min(chunk, size - off)
        window = expected_bytes(off, n)
        if window in seen:
            return False
        seen.add(window)
    return True

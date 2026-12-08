"""录波文件的共享句柄与两种读法。

- buggy（原读法）: 两路并发请求共用同一个文件描述符，按
  ``lseek(fd, 段内偏移)`` 再 ``read(fd, n)`` 取数。lseek 与 read
  之间主动让出事件循环（模拟回放服务逐块处理的间隙），另一路请求
  就有机会把同一 fd 的共享文件偏移 lseek 走，造成串段。
- fixed（修复读法）: 每个分块走 ``pread(fd, n, 绝对偏移)``，
  不触碰也不依赖共享文件偏移，且按原区间逐块发送。
"""

from __future__ import annotations

import os
import asyncio
import logging

log = logging.getLogger("wave.store")


class WaveStore:
    """以只读方式打开录波文件，并在所有请求之间复用同一句柄。"""

    def __init__(self, path: str, interleave_delay: float = 0.05):
        self.path = path
        # 全服务唯一的录波文件句柄（O_RDONLY，只读）
        self.fd = os.open(path, os.O_RDONLY)
        self.size = os.fstat(self.fd).st_size
        self.interleave_delay = interleave_delay
        log.info("opened shared read-only fd=%d for %s (size=%d)", self.fd, path, self.size)

    # ---- 句柄统计 ----
    def recording_handle_count(self) -> int:
        """当前进程指向录波文件的打开句柄数。"""
        pid = os.getpid()
        count = 0
        try:
            for name in os.listdir(f"/proc/{pid}/fd"):
                try:
                    target = os.readlink(f"/proc/{pid}/fd/{name}")
                except OSError:
                    continue
                if target == self.path or target.startswith(self.path + " ("):
                    count += 1
        except FileNotFoundError:  # pragma: no cover
            pass
        return count

    def total_fd_count(self) -> int:
        """进程当前打开的文件描述符总数。"""
        try:
            return len(os.listdir(f"/proc/{os.getpid()}/fd"))
        except FileNotFoundError:  # pragma: no cover
            return -1

    # ---- 原读法：lseek + read，共用句柄、共用文件偏移 ----
    async def read_buggy(self, offset: int, n: int) -> bytes:
        loop = asyncio.get_running_loop()
        fd = self.fd
        await loop.run_in_executor(None, os.lseek, fd, offset, os.SEEK_SET)
        # 关键窗口：seek 已改共享偏移，read 尚未发出；另一路在此间 seek 即串段
        await asyncio.sleep(self.interleave_delay)
        return await loop.run_in_executor(None, os.read, fd, n)

    # ---- 修复读法：pread 绝对偏移，按块读取且不动共享偏移 ----
    async def read_fixed(self, offset: int, n: int) -> bytes:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, os.pread, self.fd, n, offset)

    def close(self) -> None:
        try:
            os.close(self.fd)
        except OSError:
            pass

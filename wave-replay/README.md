# wave-replay · 录波回放按字节取数：共用句柄串段复现 / pread 修复 / 回退

录波回放按字节取数时，若两路并发请求共用同一个只读文件句柄、用
`lseek` + `read` 取数，两路会错用同一文件偏移而**串段**。本项目用
FastAPI 做本地供数服务，只支持「指定起止字节的单段 HTTP Range」，
并在**同一个服务进程**内提供原读法 / 修复读法 / 回退的完整闭环。

## 目录结构

```
app/
  sample.py     确定性录波字节规则 fmix32(offset)&0xff，任意区间可逐字节校验
  store.py      唯一只读句柄；buggy=lseek+read（共享偏移），fixed=pread（绝对偏移）
  control.py    全局模式开关、请求登记、暂停集合（进程内状态，切换不重启）
  server.py     FastAPI：单段 Range 解析、流式分块、在途升级/回退粘性、状态接口
web/index.html  两路并发取段 / 暂停一路 / 启用修复 / 回退；展示 PID、句柄数、校验结果
scripts/
  make_sample.py  生成 4MiB 只读录波样例（0444）
  run_server.sh   本地起停服务（单 worker）
  strace_repro.sh strace 跟踪同一服务进程并自动分析
tests/
  test_unit.py      单元测试（Range 解析、字节规则、strace 转义）
  e2e_check.py      端到端 37 项（自管同一 PID 的服务进程）
  strace_client.py  strace 复现三阶段客户端
  analyze_trace.py  strace 轨迹分析（错位证据 / pread 核对 / 回退确认）
Dockerfile, docker-compose.yml   容器化（单 worker，构建时生成只读样例）
```

## 快速开始

### Docker Compose（要求）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000/
```

> 当前开发环境没有 docker 守护进程，compose 文件仅做了 YAML 与
> Dockerfile 步骤静态校验，未实跑；本地等价验证见下。

### 本地直接运行

```bash
python -m venv --without-pip .venv && .venv/bin/python get-pip.py   # 若无 pip
.venv/bin/pip install -r requirements-dev.txt
.venv/bin/python scripts/make_sample.py          # 生成 data/sample.bin（0444）
bash scripts/run_server.sh start                 # http://127.0.0.1:8000
```

## HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/wave?start=&end=&lane=` 或 `Range: bytes=start-end` | 单段取数，返回 206。多段/后缀范围/越界分别 400/400/416 |
| POST | `/mode` | body `{"mode":"fixed"}` 启用修复；`{"mode":"buggy"}` 回退 |
| POST | `/requests/{id}/pause` `/resume` | 暂停/恢复一路在途下载（连接保持） |
| GET | `/state` | PID、录波句柄数、总 fd、模式、每请求逐块校验结果 |
| GET | `/meta` `/healthz` | 共享 fd/分块大小/串段窗口；存活探针 |

## 串段机理与两种读法

- **原读法 buggy**：`lseek(共享fd, 段内偏移)` 与随后的 `read` 是两次独立
  线程池提交，中间刻意 `await sleep`（默认 50ms）留出交错窗口。另一路
  的 `lseek` 会把同一 fd 的共享文件偏移改走，`read` 即从错误偏移取数。
- **修复读法 fixed**：每块 `pread(fd, n, 绝对偏移)`，不触碰共享偏移，
  并按原请求区间逐块发送。
- **在途语义**：模式切换不重启进程。已用 fixed 的请求粘性 fixed 收尾；
  buggy 在途请求仅在「已发前缀全部正确」时从当前进度升级 fixed 续发，
  已发送字节不重发；回退后**新请求**恢复 lseek+read，**在途 fixed
  请求仍按 fixed 收尾**。

## 验证方式与实测结果

```bash
.venv/bin/python tests/test_unit.py     # 单元测试
.venv/bin/python tests/e2e_check.py     # 端到端 37 项
bash scripts/strace_repro.sh            # strace 证据（自动找用户态 strace）
```

实测结论（本机 Python 3.11 + uvicorn 单 worker）：

1. **串段可稳定复现**：两路并发时 e2e 必现错误分块；strace 三阶段共
   80 笔 read 与 80 条服务端意图一一配对，其中 **34 笔读到错误偏移**，
   典型证据：`lane p1-A 本想读 1048576，期间另一线程 lseek 到 0，
   read 实际内容来自偏移 0`。
2. **修复有效**：fixed 阶段录波 fd 上 **0 次 lseek/read，4 次 pread64
   绝对偏移与意图 4/4 全部相符**；在途下载从暂停/当前进度续发，已收
   到正确前缀的不重发，另一路可先完成。
3. **回退正确**：回退后新请求恢复 lseek+read，strace 中 pread64 消失、
   串段再次复现；在途 fixed 请求仍以 pread 收尾且字节正确。
4. **全程同一进程**：模式切换前后 PID 不变；录波文件句柄数恒为 **1**
   （`/proc/<pid>/fd` 实测），所有请求共用同一句柄。

完整机器可读证据：`traces/strace-report.json`、`traces/intent-strace.log`、
`traces/strace.out.<tid>`。

## 设计备注与余项

- 样例字节用 32 位 finalizer 混合而非线性同余：后者周期仅 256 字节，
  错位到 256 对齐偏移时串段不可见；`make_sample.py` 内置 64K 窗口
  唯一性自检。
- strace 未随环境安装时，脚本自动使用解包到 `/tmp/tools` 的用户态
  strace（yama `ptrace_scope=1` 允许跟踪自己的子进程）；容器内复现
  需要 `SYS_PTRACE` capability，compose 默认未开启。
- 仅实现单段 Range（题目要求）；多段 `multipart/byteranges` 显式拒绝。
- 未做鉴权/TLS，定位为本地供数服务；请求历史保留最近 50 条。

# wave-replay · 录波回放按字节取数：阶段耗时可见 / 暂停即时确认 / 优化流水线开关

录波回放按字节取数时，若两路并发请求共用同一个只读文件句柄、用
`lseek` + `read` 取数，两路会错用同一文件偏移而**串段**。本项目用
FastAPI 做本地供数服务，只支持「指定起止字节的单段 HTTP Range」，并在
**同一个服务进程**内提供：

- 原读法 / 修复读法 / 回退的完整闭环（`buggy` = lseek+read 共享偏移，
  `fixed` = pread 绝对偏移），切换不重启、在途粘性；
- **回放优化流水线开关**（`legacy` 原校验 / `optimized` 2 MiB 分块 +
  读取/校验分阶段计时 + 校验线程池化 + 暂停块持有闸门），解决「点暂停后
  要等服务校验完一整块才收到回执」；
- 回放页逐路展示**读取阶段、校验阶段、最近/累计耗时与逐块明细**，以及
  优化开关、读法开关、PID/句柄数与逐块校验结果。

## 目录结构

```
app/
  sample.py     确定性录波字节规则 fmix32(offset)&0xff，任意区间可逐字节校验
  store.py      唯一只读句柄；buggy=lseek+read（共享偏移），fixed=pread（绝对偏移）
  control.py    读法模式、优化流水线开关、请求登记、阶段计时、暂停 Event 闸门（进程内状态）
  server.py     FastAPI：单段 Range 解析、双流水线流式分块、阶段计时、短块重读、
                在途升级/回退粘性、/state、/optimization、/requests/{id}
web/index.html  两路并发取段；每路阶段徽标/读取·校验耗时/块明细/暂停回执耗时；
                优化开关与读法开关；PID、句柄数、全量登记表
scripts/
  make_sample.py  生成 4MiB 只读录波样例（0444，sha256 与随仓 data/sample.bin 一致）
  run_server.sh   本地起停服务（单 worker，透传 WAVE_OPT_* 环境变量）
  strace_repro.sh strace 跟踪同一服务进程并自动分析
tests/
  test_unit.py      单元测试 30 项（Range 解析、字节规则、strace 转义、优化开关/闸门）
  e2e_check.py      端到端 84 项（自管同一 PID 的服务进程；含 6a–6e 优化验收场景）
  strace_client.py  strace 复现三阶段客户端
  analyze_trace.py  strace 轨迹分析（错位证据 / pread 核对 / 回退确认）
Dockerfile, docker-compose.yml   容器化（单 worker，构建时生成只读样例）
```

## 快速开始

### Docker Compose（要求的启动方式）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000/
```

compose 内环境：`WAVE_CHUNK_SIZE=65536`（关闭优化后新请求的原校验分块）、
`WAVE_OPT_CHUNK_SIZE=2097152`（开启优化后新请求的 2 MiB 分块）、
`WAVE_OPTIMIZATION_ENABLED=0`（启动默认关闭，值班员在页面或 API 同进程开启）。

> 当前开发环境没有 docker 守护进程，compose 已通过 YAML 静态校验，
> Dockerfile 的构建步骤（含 `make_sample.py`）已在本机用同一 Python 3.11
> 与锁定依赖等价跑通；完整行为由本地 uvicorn + `tests/e2e_check.py` 验证。

### 本地直接运行

```bash
python3 -m venv .venv            # 若系统缺 ensurepip，可用 get-pip.py 引导
.venv/bin/pip install -r requirements-dev.txt
.venv/bin/python scripts/make_sample.py          # 生成 data/sample.bin（0444）
bash scripts/run_server.sh start                 # http://127.0.0.1:8000
```

## HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/wave?start=&end=&lane=` 或 `Range: bytes=start-end` | 单段取数，返回 206。多段/后缀范围/越界分别 400/400/416；响应头含 `X-Request-Id`、`X-Reader-Kind-At-Start`、`X-Pipeline-At-Start`、`X-Chunk-Size` |
| POST | `/mode` | 读法：`{"mode":"fixed"}` 启用 pread；`{"mode":"buggy"}` 回退 lseek+read。兼容别名 `optimized/legacy` 切换优化流水线 |
| POST | `/optimization`（别名 `/optimize`） | 优化开关：`{"enabled":true}` → optimized（新请求 2 MiB 分块、阶段计时、线程池校验、暂停即时闸门）；`{"enabled":false}` → legacy（新请求恢复原同步校验、64 KiB 分块）。也接受 `{"mode":"optimized|legacy"}` |
| POST | `/requests/{id}/pause` `/resume` | 暂停/恢复一路在途下载；pause 只置闸门并**立即回执**（响应带 `pause_at` 服务端时间与当时 `phase`），不等待在途块校验 |
| GET | `/requests/{id}` | 单请求详情：阶段、`current_block`、最近/累计读取与校验耗时、最近 20 块明细 |
| GET | `/state` | PID、句柄数、总 fd、读法 `mode`、`optimization_enabled`/`optimization`、两种分块大小、每请求阶段与逐块校验结果 |
| GET | `/meta` `/healthz` | 共享 fd、文件大小、两种分块大小、优化开关；存活探针 |

所有开关与登记表都在**同一个 uvicorn 单 worker 进程**内；切换不重启，
`/state.pid` 全程不变。

## 暂停回执延迟的根因与优化流水线

**根因**：原流水线在事件循环内同步执行整块校验
（`buf == expected_bytes(pos, n)`，纯 Python fmix32 逐字节）。随仓 4 MiB
样例上实测：64 KiB 块校验约 35–45 ms，而 **2 MiB 块校验约 1.1–1.8 s**。
校验期间事件循环被占住，`POST /pause` 只能排队到整块校验结束之后才被
处理，值班员因此「要等服务校验完一整块才收到回执」；且原闸门只在两块
之间轮询，暂停对「正在校验的块」没有任何控制力。

**优化（`optimized` 流水线，开关只影响新建请求）**：

1. **阶段化与耗时埋点**：每块显式经过 `reading → verifying → sending`，
   记录 `perf_counter` 读取/校验耗时（毫秒）与墙钟时间戳；`/state` 与
   回放页每 300 ms 展示各路当前阶段徽标、当前块偏移/大小、最近与累计
   耗时、逐块 `读/校` 耗时与对错/持有标记。
2. **校验移出事件循环**：2 MiB 整块校验提交到线程池
   （`run_in_executor`），事件循环在约 20–30 ms 内即可处理暂停请求；
   实测暂停往返 18–32 ms，且 pause 处理时服务端 `phase` 仍是
   `verifying`。
3. **块边界暂停闸门 + 持有语义**：每请求一个 `asyncio.Event`。暂停在
   读取或校验期间到达时，当前块照常读完、校验完并记账，但**在发送前**
   停在闸门后：`bytes_sent/chunks_sent` 停在原位，该块在块明细中标记
   `held`；`POST /resume` 放行后才发送该块并从原位置继续。另一路请求
   的闸门不受影响，可以先取完。
4. **计数与规则照旧**：`bad_chunks`、`first_bad_at` 仍在每块校验完成时
   按同一 `expected_bytes` 规则记账；读法选择/升级/粘性规则
   （buggy↔fixed、已发前缀全对才在途升级、回退后在途 fixed 收尾）完全
   不变，优化流水线与读法是两个正交开关。
5. **开关粘性**：开启优化只让之后的新请求走 optimized；关闭优化后，
   新请求立即回到 legacy 原校验方式（64 KiB、事件循环内同步校验、0.1 s
   轮询闸门，代码路径与基线一致），**在途 optimized 请求仍按优化流水线
   正常收尾**。
6. **短块保护**：optimized 路径下若原 buggy 共享句柄读法在极端交错中
   返回短读/空读（共享偏移被另一路读到 EOF），按本块绝对位置有限次
   重读（最多 4 次），保证单段 Range 的 `Content-Length` 完整；fixed
   pread 与 legacy 路径不受影响。

### 验收时序（tests/e2e_check.py 场景 6b/6c 自动执行）

1. `POST /optimization {"enabled":true}`、`POST /mode {"mode":"fixed"}`
   （聚焦暂停语义时隔离串段竞争；6d 另测 optimized+buggy 的错块记账）；
2. 两路并发：P 取 0–4 MiB（2 × 2 MiB 块），Q 取 256 KiB；
3. 轮询 `/state` 直到 P 的 `phase=verifying`、`current_block.idx=0`；
4. 发 `POST /requests/{P}/pause`：断言响应 `phase=="verifying"`、
   往返 ≪ 块校验耗时，且服务端 `pause_requested_at < block.verify_ended_at`；
5. 等 P 进入 `paused`：断言 `bytes_sent=0/chunks_sent=0`、当前块
   `held=true`，冻结 0.5 s 不增长；Q 先 `done` 且字节正确；
6. `POST /resume` 后 P 收齐 4 MiB 且逐字节正确、2 块、`bad_chunks=0`；
   被持有块 `sent_at ≥ verify_ended_at`。
7. 场景 6c 再覆盖「首块 2 MiB 已发送、在第 2 块校验中暂停」：进度冻结
   在 2 MiB、客户端恰好收到首块，恢复后从 2 MiB 续发、全段正确。
8. 场景 6e：optimized 在途时关闭开关，该请求仍 optimized 收尾；之后新
   请求响应头/登记均为 `legacy/65536`。

## 串段机理与两种读法（基线能力，保持不变）

- **原读法 buggy**：`lseek(共享fd, 段内偏移)` 与随后的 `read` 是两次独立
  线程池提交，中间刻意 `await sleep`（默认 50ms）留出交错窗口。另一路
  的 `lseek` 会把同一 fd 的共享文件偏移改走，`read` 即从错误偏移取数。
  优化流水线不改变该读法；场景 6d 在 2 MiB 分块 + optimized 下仍稳定
  复现串段，且服务端 `first_bad_at` 与客户端逐字节比对的首个失配偏移
  完全一致（实测两路分别为 `1048576` 与 `0`，各 1 个错块）。
- **修复读法 fixed**：每块 `pread(fd, n, 绝对偏移)`，不触碰共享偏移，
  并按原请求区间逐块发送。
- **在途语义**：模式切换不重启进程。已用 fixed 的请求粘性 fixed 收尾；
  buggy 在途请求仅在「已发前缀全部正确」且全局已切 fixed 时从当前进度
  升级 fixed 续发，已发送字节不重发；回退后**新请求**恢复 lseek+read，
  **在途 fixed 请求仍按 fixed 收尾**。

## 验证方式与实测结果

```bash
.venv/bin/python tests/test_unit.py     # 单元测试 30 项
.venv/bin/python tests/e2e_check.py      # 端到端 84 项（自起 uvicorn，端口 8011）
bash scripts/strace_repro.sh            # strace 证据（自动找用户态 strace）
```

本次改动后的本机结果（Python 3.11.2 + 锁定依赖 fastapi 0.165.2 /
uvicorn 0.56.0 / httpx 0.29.0，单 worker）：

- `tests/test_unit.py`：**30/30 通过**（含优化开关默认值、流水线粘性、
  2 MiB 分块、暂停 Event 闸门挂起/放行、快照字段）。
- `tests/e2e_check.py`：**84/84 通过，退出码 0**。覆盖原 5 组场景
  （Range 基线/错误请求、buggy 并发串段、暂停+在途升级 fixed、回退粘性、
  PID/句柄/状态）与新增 6a–6e（开关接口与别名/400、校验中暂停的回执
  时序与时间戳排序、块持有与进度冻结、另一路先完、恢复续发与全段正确、
  optimized+buggy 错块/首错记账、关优化后新请求 legacy 与在途粘性）。
- 关键时序实测（2 MiB 块）：块校验 `verify_ms≈1030–1850`；暂停 HTTP
  往返 `ack≈18–32 ms`，pause 处理器读到的 `phase` 均为 `verifying`；
  服务端时间戳 `pause_at < verify_ended_at` 恒成立。
- 全程同一 PID；录波文件句柄数恒为 **1**（`/proc/<pid>/fd` 实测）。

基线 strace 结论仍然成立（`traces/strace-report.json` 等历史证据）：
buggy 阶段 80 笔 read 与 80 条意图配对，34 笔读到错误偏移；fixed 阶段
录波 fd 上 0 次 lseek/read、4 次 pread64 绝对偏移全部相符；回退后
pread64 消失、串段复现。

## 设计备注与余项

- 样例字节用 32 位 finalizer 混合而非线性同余：后者周期仅 256 字节，
  错位到 256 对齐偏移时串段不可见；`make_sample.py` 内置 64K 窗口
  唯一性自检；随仓 `data/sample.bin` 的 sha256 与容器构建产物一致
  （`bbc15594…d84bd87`）。
- 页面客户端校验同样使用 `Math.imul` 的 32 位 fmix 实现，并每 32 KiB
  让出事件循环，避免 2 MiB 块的逐字节校验卡住暂停按钮与阶段轮询。
- strace 未随环境安装时，脚本自动使用解包到 `/tmp/tools` 的用户态
  strace（yama `ptrace_scope=1` 允许跟踪自己的子进程）；容器内复现
  需要 `SYS_PTRACE` capability，compose 默认未开启。
- 仅实现单段 Range（题目要求）；多段 `multipart/byteranges` 显式拒绝。
- 未做鉴权/TLS，定位为本地供数服务；请求历史保留最近 50 条，每请求
  块明细保留最近 20 条（聚合计数不截断）。

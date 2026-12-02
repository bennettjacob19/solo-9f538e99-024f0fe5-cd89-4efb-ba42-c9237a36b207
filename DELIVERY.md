# 交付报告：PTPv2 双步透明时钟演练台（历史淘汰修复版）

- 日期：2026-12-02
- 工作目录：`/workspace`（git 分支 `main`）
- 本次主题：**修复连续发包配对历史写满后的淘汰缺陷**。修复后自动化测试 **19/19 通过**；端到端原场景 **35/35 断言通过**；小保留上限专项演示 **19/19 断言通过**；Compose 编排通过结构校验。本沙箱无 Docker daemon / 无 pip，容器实际启动需在目标环境执行（见第 6 节）。

---

## 1. 缺陷与修复内容

### 1.1 修复前的三个问题（已用脚本复现）

连续发包、配对历史达到 `PAIRS_KEEP` 上限时，旧实现的 `deque(maxlen=...)` 隐式丢键与手工 `_evict_pairs` 双重淘汰互相错位，导致：

1. **暂缓一路再恢复后，旧 `Follow_Up` 原样发出、漏加驻留**：记录被从 `store.pairs` 删除，而该路队列里仍排着它的 Follow 任务；worker 恢复后 `pairs.get(key)` 取空，走 `pr is None` 分支，直接发送未修正的原始帧（实测 correction 仍是入站原值 100ns）。
2. **正在等另一帧的配对被丢失**：记录连同看门狗一起被删除，迟到的对端帧只能新建空记录，无法与已到的一帧配对；原本应在期限内完成的配对静默失败。
3. **缺帧不再记录**：看门狗随记录删除被取消，配对超时既无 `timeout` 状态也无 `pair-timeout` 事件；同时 dict/deque 错位还会让记录"泄漏"在 dict 里却对查询不可见。

### 1.2 修复后的生命周期（`app/store.py` + `app/engine.py`）

- **查询与在途分离**：`Store.pairs` 同时容纳两类记录，用 `PairRecord.retired` 区分；`pair_order` 去掉 `maxlen`，淘汰只把最早的记录标记为 `retired` 并移入 `retired` 表，**不再删除对象**。`get_pair()`/`list_pairs()` 只返回未退出历史的记录，即查询历史严格只保留最近创建的 `PAIRS_KEEP` 条。
- **退出历史不影响配对**：引擎收到报文时，若同名记录已退出历史但尚未终结（`retired and not is_terminal()`），仍在该记录上处理——另一帧只要赶在**原配对期限**内到达就照常配对（事件带 `retired=true` 标记）；逾期由仍在运行的看门狗在事件流与 JSONL 中记 `pair-timeout/missing`。
- **退出历史不影响在途转发**：worker 改用内部 `find_record()` 取记录（含已退出历史者），暂缓一路恢复后仍以该路 `Sync` 入站→本口发出的驻留修正旧 `Follow_Up`；另一路不受影响照常转发。新增防御：若记录确实不存在，**绝不原样发出**漏加驻留的 Follow，记 `egress-follow-dropped` 事件并计入 `egress_errors`。
- **结束后才回收**：新增 `reclaim_retired()`，仅当记录已退出历史 **且** 配对终结（paired/timeout）**且** 两路 Follow 均已发出时才真正删除，并产生 `pair-reclaimed` 事件；统计新增 `pair_retired`、`pair_reclaimed`（已暴露在 `/healthz` 与仪表盘）。
- 同名键在旧记录退出历史后又来新报文时，按新一轮配对另建记录，不复用在途旧记录；`reset()` 同步清空 `retired`。

### 1.3 小保留上限可启动环境（Docker Compose）

- 新增 `docker-compose.demo.yml` 覆盖层：`PAIRS_KEEP=8`、`PAIR_TIMEOUT_S=1.2`、独立审计文件 `events-demo.jsonl`，与主 compose 叠加即可启动。
- 新增 `scripts/run_eviction_demo.py`（19 项断言，报告 `data/verify-report-demo.json`）与 compose 的 `drill-demo` profile（`docker compose -f docker-compose.yml -f docker-compose.demo.yml run --rm drill-demo`），在 `/docs` 用较小保留上限演示配对淘汰、期限内补帧、逾期缺帧与两路 UDP 实收。

---

## 1. 任务要求与兑现情况

| 要求 | 兑现 |
| --- | --- |
| 用 FastAPI 做 PTPv2 双步透明时钟演练 | `app/api.py`（FastAPI + lifespan）、`app/engine.py`（TC 引擎）、`app/ptp.py`（PTPv2 线格式） |
| 经本地 UDP 收发 Sync 和 Follow_Up | 入站 `0.0.0.0:3190/udp`；每路出口真实 UDP `sendto` 到下游观测口 `3301/3302`；注入器与独立客户端均走真实 UDP 栈（含跨进程 `scripts/ptp_drill.py`） |
| 按时钟域、源端口标识、序号配对 | `PairKey(domainNumber, ClockIdentity 8B, sourcePortNumber, sequenceId)`，见 `app/ptp.py` |
| Follow_Up 可以先到 | Follow 先到时缓存原始帧、状态 `awaiting-sync`，Sync 到达即配对，记录 `order=follow-first`；已实测 |
| 配对超时就记录缺失 | 每对一个看门狗（默认 2s，可调 0.1–60s）；超时写 `status=timeout`、`missing=follow/sync`、事件流与 `data/events.jsonl`；已实测两个方向 |
| 每个出口先发 Sync 再发 Follow_Up | 每路独立 FIFO `asyncio.Queue` + 单 worker，Sync 入队先于 Follow；下游实收顺序断言为 `[Sync, Follow_Up]` |
| Sync 从入站到本口发出的时长加到 Follow_Up 原修正值 | 入站回调打 `perf_counter_ns`，Sync `sendto` 前再打戳，`residence=t_out-t_in`；Follow 发送前 `correctionRaw += residence_ns*65536`（IEEE 1588 64 位定点、低 16 位小数 ns），并改写报文偏移 8；下游实测修正值与核算一致 |
| 从 /docs 调换入包顺序 | `POST /api/drill/reorder`（先发 Follow_Up 后发 Sync）；另有通用 `/api/drill/burst` 的 `order` 参数、`/api/drill/send-hex` |
| 暂缓一路出口 | `POST /api/paths/path-a|path-b/hold`、`/resume`、`/control`；每路独立闸门，hold 只阻塞本路 worker |
| 查看两路实收报文和修正值 | `GET /api/paths/{path}/captured`（实际收包解析，含 HEX/时间戳/correction）、`GET /api/residence`（配对×路径扁表）、`GET /api/pairs`、`GET /api/pair`、中文仪表盘 `/` |
| 一路暂缓时另一路照常转发 | S3 实测：B 暂缓期间 A 收齐 Sync+Follow、驻留 0.36ms；B 零实收且记录显示 Sync 未出口；恢复后 B 补出 |
| 用 Docker Compose 启动 | `Dockerfile`（python:3.11-slim）+ `docker-compose.yml`（`ptp-tc` 主服务，`drill`/`drill-demo`/`test` profile）+ `docker-compose.demo.yml` 小保留覆盖层；结构校验通过 |
| 交付前核对改动、自测淘汰前后配对与转发、写明功能/实测/待补 | 见第 3、4、6 节；核验脚本 `run_scenarios.py`（35 项）与 `run_eviction_demo.py`（19 项）可复跑，报告在 `data/verify-report-*.json` |

## 2. 做成的功能清单

1. **PTPv2 最小线协议栈**：构造/解析 44 字节 Sync（type `0x0`，control `0x00`）与 Follow_Up（type `0x8`，control `0x03`），含 34 字节头（domain、flags twoStep、correctionField 有符号定点、sourcePortIdentity、sequenceId）与 48 位秒+32 位纳秒时间戳；correction 定点编解码与帧内修正改写；非法帧计数并记事件。
2. **双路透明时钟转发引擎**：两路（`path-a`/`path-b`，标签可经环境变量改）各自拥有 UDP 出口、FIFO 队列、worker、暂缓闸门、人为延迟、计数与最近驻留；单路异常隔离。
3. **配对与超时状态机**：`pending → awaiting-follow/awaiting-sync → paired`，或 `→ timeout(missing=…)`；支持乱序（Follow 先到）缓存；超时策略 `drop`（默认，孤儿 Follow 丢弃并标注）或 `forward-raw`（原样转发）。
4. **驻留核算与修正注入**：按路测量 Sync 入站→发出驻留（单调钟 ns），把该路驻留精确加到 Follow_Up 原 correction；API 同时给出原修正、补入 ns、新修正、下游实收 correction 三方对账。
5. **内置双下游观测口**：引擎在同进程绑定 `0.0.0.0:3301/3302` 两个真实 UDP sink，出口报文经 UDP 回环到达后解析留档（环形缓存每路 1000 帧），因此"两路实收报文"是真实 socket 收包而非发送侧自记。
6. **FastAPI 控制/观测面（19 个路径，全部在 /docs 可见可试）**：
   - 系统：`GET /healthz`、`GET /api/stats`、`GET /api/events`、`POST /api/reset`
   - 配置：`GET/PUT /api/config`（配对超时、超时动作）
   - 路径：`GET /api/paths`、`POST /api/paths/{id}/hold|resume|delay|control`、`GET /api/paths/{id}/captured`
   - 配对/驻留：`GET /api/pairs`、`GET /api/pair`、`GET /api/residence`
   - 注入：`POST /api/drill/burst|reorder|sync-only|follow-only|send-hex`（均经本地 UDP 打入入站口）
7. **零依赖中文仪表盘** `/`：场景按钮（正常/乱序/仅 Sync/仅 Follow）、两路卡片（暂缓/恢复/单口延迟）、驻留对账表、两路实收表、事件流、1–5s 自动刷新。
8. **可复跑的演练与核验工具**：
   - `scripts/ptp_drill.py`：纯标准库独立 UDP GM 客户端（支持顺序/单帧/多对/序号/原修正）；
   - `scripts/collector.py`：独立下游采集器（可在容器外或另一主机抓 3301/3302）；
   - `scripts/run_scenarios.py`：35 项断言的端到端核验，输出人类可读表 + JSON 报告，失败退出码 1；
   - `scripts/run_eviction_demo.py`：小保留上限专项 19 项断言（淘汰可见性、期限内补帧、逾期缺帧、暂缓恢复修正、回收计数）；
   - `tests/`：23 个 unittest（编解码 8 + 引擎真实 UDP 环回 11，其中 test_09~11 为历史淘汰回归；另含 `test_store_eviction.py` 4 个纯存储淘汰/回收用例），可在容器 `test` profile 或本地直接跑。
9. **容器化与审计**：Dockerfile 健康检查；Compose 映射 8000/tcp 与 3190、3301、3302/udp，挂载 `./data`；关键生命周期事件（含 `pair-retired`/`pair-reclaimed`/`pair-timeout`）追加 JSONL 审计。

## 3. 交付前核对：改动与质量检查

- 本次改动文件：
  - `app/store.py`：`PairRecord` 增加 `retired/reclaimed/retired_wall/evict_seq` 与终结/回收判定；`Store` 新增 `retired` 表、`find_record()`、`reclaim_retired()`、`list_retired()`，重写淘汰逻辑（只标记不删除），统计新增 `pair_retired/pair_reclaimed`。
  - `app/engine.py`：入站处理识别"已退出历史但未终结"的同名记录并继续配对；看门狗对退出历史的记录仍生效并在逾期记缺帧；worker 改用 `find_record()` 取在途记录，记录缺失时丢弃 Follow 并记 `egress-follow-dropped`；配对/转发/超时各完成点触发回收。
  - `app/api.py`、`app/static/index.html`：`/api/config` 暴露 `pairs_keep`；仪表盘新增"历史（退出/已回收/在途待回收）"统计。
  - 新增 `docker-compose.demo.yml`、`scripts/run_eviction_demo.py`；`docker-compose.yml` 增加 `PAIRS_KEEP` 与 `drill-demo` profile；`tests/test_engine.py` 新增 test_09~11 三个历史淘汰回归。
- 静态检查：`python -m compileall app scripts tests` 通过。
- 自动化测试：`python -m unittest discover -s tests` → **Ran 23 tests … OK**，引擎/存储测试连跑多轮均稳定通过。
- 复现对比：修复前用独立复现脚本可稳定观察到"恢复后旧 Follow correction=100ns 原样发出""淘汰后配对丢失/无超时事件"以及 dict/deque 错位泄漏；修复后同一脚本三类问题全部消失。
- 编排校验：本沙箱无 docker CLI，改用结构校验确认四个服务（`ptp-tc`、`drill`、`drill-demo`、`test`）与覆盖层（`PAIRS_KEEP=8`、`PAIR_TIMEOUT_S=1.2`、独立审计文件）键值齐备、无 TAB/缩进问题；目标环境可用 `docker compose -f docker-compose.yml -f docker-compose.demo.yml config` 复核。

## 4. 实测结果

### 4.1 单元/引擎测试（真实 asyncio UDP 环回，端口内核分配）

```
python -m unittest discover -s tests
Ran 23 tests in 10.4s
OK
```

原有 16 个用例（编解码 8 + 引擎 8）全部保持通过；新增 7 个历史淘汰回归（引擎 test_09~11 + 存储 test_store_eviction 4 个）：

| 用例 | 断言要点 |
| --- | --- |
| `test_09_eviction_keeps_recent_pairs_and_hides_retired` | 连续注入超过 `PAIRS_KEEP=3` 后查询只见最近 3 条；旧记录进入 `retired` 仍可被内部 `find_record` 找到；暂缓恢复、在途结束后被回收并产生 `pair-reclaimed`，查询历史始终只剩最近 3 条 |
| `test_10_evicted_held_path_follow_still_gets_residence` | hold B 期间写满历史：A 路照常转发且修正完整；恢复后 B 对全部（含已淘汰）记录补出的 Follow 均满足 `correction_after_raw = before + residence*65536`，**无原样发出** |
| `test_11_retired_record_late_frame_pairs_and_overdue_records_missing` | 退出历史后期限内迟到的 Follow 仍配对（事件 `retired=true`）且两路实收带驻留；彻底缺席时看门狗逾时仍写 `timeout/missing=follow` 事件 |

### 4.2 小保留上限专项演示（真实 HTTP + 真实 UDP，PAIRS_KEEP=8）

本沙箱无 pip/FastAPI，为端到端验证在 `/tmp` 编写了**仅标准库的临时 HTTP 适配层**挂载**未经改动的真实 `TransparentClock`**（路由与 `app/api.py` 对齐，验证后不进入交付），随后运行交付脚本 `scripts/run_eviction_demo.py`：

```
== 汇总: 19/19 项断言通过 ==
```

| 组 | 实测关键数据 | 结论 |
| --- | --- | --- |
| D1 历史淘汰 | 注入 12 对后 `/api/pairs` 恰可见最近 8 条（3004–3011），最早 seq=3000 查询 404 且有 `pair-retired` 事件 | 查询只留最近 K 条，退出历史的记录不再进查询 |
| D2 期限内补帧 | seq=3200 先退出历史，随后在 1.2s 期限内补发 Follow → 配对成功且事件 `retired=true`；A/B 下游 UDP 实收 Follow correction 分别 362,436ns / 662,194ns（原 100ns + 驻留） | 退出历史不丢配对，两路实收且驻留照补 |
| D3 逾期缺帧 | seq=3400 退出历史后仍产生 `pair-timeout missing=follow`；两路各仅实收 1 帧 Sync | 看门狗跨淘汰生效，缺帧如实入事件 |
| D4 暂缓恢复 | hold B 注入 11 对：期间 A 路照常实收（correction 352,169ns）、B 零实收；resume 后队列排空，11 对 B 路 Follow **全部** correction>100ns（最大 ~395,914,003ns，含暂缓驻留），随后 `pair-reclaimed`；统计 retired=35/reclaimed=34 | 旧 Follow 不再原样发出；另一路照常；结束才回收 |

### 4.3 原有端到端场景回归（同一真实引擎 + 真实 UDP）

```
python scripts/run_scenarios.py --base-url http://127.0.0.1:8000 --udp-host 127.0.0.1 --udp-port 3190
== 汇总: 35/35 项断言通过 ==（含 S5 外部 ptp_drill.py 子进程经 :3190 真实 UDP 入站）
```

S1 单口延迟、S2 乱序、S3 暂缓一路（B 驻留 834.591ms 含暂缓时长、A 仅 0.305ms）、S4 双向超时、S5 外部 UDP 全部维持原行为；报告存于 `data/verify-report-shim.json`，专项报告存于 `data/verify-report-demo.json`。

## 5. Docker Compose 启动方式（在有 Docker 的环境执行）

```bash
cd /workspace
# 常规环境(PAIRS_KEEP 默认 2000)
docker compose up --build
docker compose --profile drill run --rm drill      # 35 项核验
docker compose --profile test run --rm test        # 23 个单测

# 小保留上限演示(PAIRS_KEEP=8): 配对淘汰/缺帧/两路 UDP 实收
docker compose -f docker-compose.yml -f docker-compose.demo.yml up --build
docker compose -f docker-compose.yml -f docker-compose.demo.yml run --rm drill-demo
```

本沙箱**没有 docker/podman、没有 pip/ensurepip、也没有 FastAPI/uvicorn**，无法实际构建容器或起原生 FastAPI 服务。替代验证：

- Compose 文件做了结构与覆盖合并校验（合并后 `PAIRS_KEEP=8`、超时 1.2s、`drill-demo` 命令正确）；
- 用临时标准库 HTTP 适配层挂载**真实引擎**跑通全部交付脚本（4.2/4.3），引擎与协议代码路径与容器内完全一致；
- 引擎仅依赖标准库 asyncio/socket 与 `app.ptp`；`requirements.txt` 未变（fastapi/uvicorn），`python:3.11-slim` 与本地 Python 3.11.2 同大版本。

## 6. 待补项 / 已知限制

1. **容器内实跑待目标环境复验**：本沙箱无 Docker daemon/pip；请在交付环境执行第 5 节 Compose 命令，并用 `drill`/`drill-demo`/`test` 三个 profile 留证；`docker compose ... config` 可先做静态复核。
2. **协议范围是演练最小集**：只实现 Sync/Follow_Up（44B）；未实现 Announce、Delay_Req/Delay_Resp、Pdelay、TLV、单播/IPv6、VLAN，也未使用 PTP 标准 319/320 分离端口（演练统一 3190，可经 `INGRESS_PORT` 改）。
3. **时间戳为软件单调钟**：驻留取自 `perf_counter_ns()`，反映应用转发与队列延迟，非网卡硬件时间戳。
4. **回收依赖事件触发**：`reclaim_retired()` 在配对/转发/超时完成点调用；极端情况下若某路 worker 长期暂停（持续 hold），退出历史的记录会保留到恢复转发后才回收——属预期（在途状态仍需用于驻留修正），但长时间极端积压会增加内存占用，生产压测时应结合 `PAIRS_KEEP` 与队列容量评估。
5. **运行态为内存存储**：配对/实收/事件为环形缓存，重启清空，持久化仅 JSONL 审计；API 无鉴权且默认绑 `0.0.0.0`，限隔离演练网络。
6. **hold/delay 是应用层模拟**：闸门与 `asyncio.sleep` 用于确定性复现，不等同真实 QoS/端口阻塞；引擎假定所有状态访问在单一 asyncio 事件循环线程（与 FastAPI/uvicorn 部署一致），跨线程直接调用引擎方法不在支持范围内。
7. **可继续增强**：CI 中跑 unittest + 两套场景脚本；Prometheus 指标（淘汰/回收/超时计数、驻留直方图）；与 linuxptp/ptp4l 互通；同名键序号回绕（sequenceId 16 位）场景的专项演练。

## 7. 复现实验的最短路径

```bash
# 终端 A: 启动服务(有 Docker 用 docker compose up --build; 否则本地)
pip install -r requirements.txt
python -m uvicorn app.api:app --host 0.0.0.0 --port 8000

# 小保留上限演示(推荐): 用覆盖层把 PAIRS_KEEP 压到 8
docker compose -f docker-compose.yml -f docker-compose.demo.yml up --build
docker compose -f docker-compose.yml -f docker-compose.demo.yml run --rm drill-demo

# 浏览器: http://localhost:8000/docs
#   1) POST /api/drill/burst 连发 >8 对 -> GET /api/pairs 只见最近 8 条, 事件出现 pair-retired
#   2) POST /api/drill/sync-only 后再连发挤出历史 -> 期限内 POST /api/drill/follow-only 仍配对
#   3) POST /api/paths/path-b/hold -> 连发写满历史 -> /resume
#      GET /api/paths/path-b/captured: 旧 Follow 全部带驻留(>原修正), 事件出现 pair-reclaimed
#   4) 只发 Sync 不补 Follow: 退出历史后仍有 pair-timeout/missing=follow
# 终端 B(可选, 自动断言):
python scripts/run_eviction_demo.py     # 19 项专项断言
python scripts/run_scenarios.py         # 35 项原有场景断言
python -m unittest discover -s tests    # 23 个单测(含淘汰回归)
```

# BGP 平滑重启（Graceful Restart）双邻居转发演练

一个用 FastAPI 做的双邻居 IPv4 演练服务：验证主 BGP 邻居在平滑重启期间，
本机转发面还能不能继续转发、暂留（stale）路由如何参与选路、End-of-RIB /
宽限到期时怎么清理，以及探测包实际落到了哪个邻居。

## 快速开始

### Docker Compose（推荐）

```bash
docker compose up --build
```

服务监听 `http://localhost:8000`，交互式文档在 <http://localhost:8000/docs>。

> 本交付环境里没有 Docker/Compose 运行时（没有 `docker` 可执行文件、
> 没有 `/var/run/docker.sock`），因此 Compose 没能在这里实际跑起来。镜像
> 构建所用的固定依赖（`requirements.txt`）已在本地干净 venv 中安装并跑通
> 全部测试；`docker-compose.yml` 已做 YAML 语法校验。首次在有 Docker 的
> 机器上运行时请留意构建日志。

### 本地直接跑

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8000
```

## 演练流程（全部可在 `/docs` 里点出来）

1. **录入邻居**：`POST /setup` 一次设置主/备两家；或用 `POST /neighbours` 分别录入。
   字段：`name`、`address`、`priority`（同前缀时优先级高者胜）、`primary`、
   `grace_seconds`。
   - 为了让“实收邻居”是真实证据，两家邻居地址必须不同。
   - 地址若用 `127.0.0.1` / `127.0.0.2` 这类本机回环地址，探测包会真正发往
     该 next hop 地址并被该邻居端点收下；用诸如 `10.0.0.1` 的地址时没有本地
     路由，退回回环端点并在响应的 `udp_mode` 里写明（见“已知限制”）。
2. **录入前缀**：`POST /neighbours/{name}/announce`，body `{"prefix": "...", "next_hop": "..."}`。
3. **模拟主邻居重启**：`POST /neighbours/{name}/restart?grace_seconds=30`。
   主邻居原有路由全部变成暂留（stale），继续参与选路；会话代次 +1。
4. 期间：
   - `POST /neighbours/{name}/announce` 在当前会话上重宣：立即生效（暂留路由变刷新）。
   - 带旧会话代次（`session` 字段）的 announce / withdraw / end-of-rib：**被忽略**
     （响应 `applied=false`，计数 +1），不影响任何表项。
   - `POST /neighbours/{name}/withdraw` 在当前会话撤回。
   - `POST /neighbours/{name}/end-of-rib`：本轮仍未刷新的暂留路由**一次性全部退出选路**。
   - `POST /clock/advance`：推进演练时钟，宽限到期同样一次性清理未刷新暂留路由。
5. **探测**：`POST /probe`，body `{"destination": "10.10.4.5"}`。
   按最长前缀匹配，同前缀按邻居优先级；选不出路由则返回 `sent=false, reason="no route"`。
   有路由时经本地 UDP 真实发包，返回：
   `selected_neighbour`、`next_hop`、`used_stale_route`、`received_neighbour`
   （端点实际收到者）、`udp_mode`、`probe_seq`（全局包号）、`late` 等。
   回执等待是**异步**的：主邻居不回执时，一批在等回执的 `/probe` 不会占住工作线程，
   `/clock/advance`、其他邻居的探测都照常响应。
6. **暂停/恢复某个邻居的 UDP 接收**（演练“主邻居无回执”）：
   - `POST /neighbours/{name}/udp/pause`：该端点停止读取数据报。已到达的数据报留在
     socket 接收缓冲里（暂停瞬间正阻塞在收包调用上的包也会先缓存），探测按各自的回执时限
     超时，返回 `sent=true, received=false`，超时结论不再被后到的包改写。
   - `POST /neighbours/{name}/udp/resume`：恢复读取，缓冲的数据报被逐条记为**迟到回执**
     （`GET /receipts` 中 `late=true`），原探测的超时结果保持不变。
7. **主备同前缀、主路未刷新时的切换**：暂停主邻居后发一个探测（在等回执），用
   `POST /clock/advance` 结束宽限期清掉主邻居未刷新的暂留路由；再对同一目的 IPv4 探测，
   这次由备邻居实收。恢复主邻居读取后，原探测的数据报以迟到回执出现在 `/receipts`。
8. **并发限额（可选）**：由环境变量 `PROBE_MAX_INFLIGHT` 配置每个邻居同时在途探测的上限
   （`0` 表示不限，compose 默认 `8`）。超额请求在**发包之前**返回 HTTP 503
   （`reason="busy"`，`sent=false`）；名额按邻居独立计算，主邻居名额用满时备邻居仍可探测。

其余观测接口：`GET /state`（邻居/路由/stats/事件流）、`GET /events`、
`GET /receipts`（UDP 端点实收记录，含 `probe_seq` 与 `late` 标记）、
`GET /health`（含各端点 `paused` 状态、`inflight` 名额占用、`max_inflight`）、
`POST /reset`。

### 环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `PROBE_UDP_ENABLED` | `1` | 为 `0` 时关闭真实 UDP 收发 |
| `PROBE_RECEIPT_TIMEOUT` | `0.25` | 单个探测等待回执的秒数；超时只影响该探测本身 |
| `PROBE_MAX_INFLIGHT` | `0` | 每邻居在途探测上限，`0` 不限；超额在发包前返回 503 |

## 交付前实测

```bash
.venv/bin/python -m pytest -q          # 36 passed
.venv/bin/python scripts/rehearse.py   # 对运行中的服务跑完整演练，全部 PASS
```

`scripts/rehearse.py` 在运行中的服务上覆盖：基线最长前缀选路、同前缀优先级、
重启后暂留路由继续转发、新会话重宣立即生效、旧会话消息被忽略、活动会话撤回
后按最长前缀回退、无路由时报“未发送”、宽限期到 / End-of-RIB 的一次性清理、
刷新过的路由在 End-of-RIB 后仍然保留、清理期间备用邻居更新照常生效，
以及 UDP 实收端点归属。另覆盖本次修复：暂停主邻居接收后探测按各自时限超时、
等待期间 `/clock/advance` 结束宽限、同目的地址再探测由备邻居实收、恢复后迟到
回执可在 `/receipts` 查询且原超时结论不变，以及在途限额下超额请求发包前 503、
主路占满时备路仍可探测（后两项仅在 `PROBE_MAX_INFLIGHT>0` 时执行，否则打印 SKIP）。

## 已知限制 / 待补项

- **Compose 未在本环境实测**：本机没有 Docker 运行时；镜像构建所用固定依赖
  （`requirements.txt`）已在本地干净 venv 安装，全部测试与完整演练脚本均在
  本地 uvicorn 上跑通，`docker-compose.yml` 已做 YAML 语法校验。首次在有 Docker
  的机器上执行 `docker compose up --build` 时请留意构建日志。
- **只支持 IPv4**：前缀与目的地都按 IPv4 校验；没有 IPv6、没有真实 BGP 报文
  （不是 BGP 协议栈，只是行为级模型，便于演示与测试）。
- **next_hop 与实际收包地址**：真正收发依赖能绑定到本地地址。用回环地址
  （`127.0.0.x`）时是真实 next-hop 投递；用非本机地址时退回回环端点，
  响应里的 `udp_mode="loopback endpoint"`、`next_hop_matches_receiver=false`
  会明确标出，不能当成真实链路证据。
- **重启只针对主邻居**：`/restart` 对非主邻居返回 400；同一时刻只允许一次宽限期。
- **新会话更新“立即生效”不校验 BGP 语法**：announce/withdraw 只带代次，不带
  path-attribute；优先级由邻居配置决定，不来自路由属性。
- **暂停接收依赖 socket 缓冲**：长时间暂停且探测量大时，数据报在内核 UDP
  接收缓冲区中排队，缓冲区满后新数据报会被内核丢弃（这也是真实“无回执”邻居
  的行为）；恢复后能查到的是缓冲区保留下来的那部分迟到回执。
- **并发语义**：模型内部有锁，但同一请求内的“选路→发包”不是原子的，极端并发下
  选路与发包瞬间的拓扑变化可能不一致（演练场景可接受）。在途限额只约束已进入
  发包阶段的探测数，不限制无路由直接返回的请求。

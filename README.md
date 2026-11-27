# QUIC 换网续传演练台

一个本地演练环境：网页发起一笔多段 QUIC 上传；上传中途切换 UDP 转发器面向
QUIC 服务端的源端口，模拟 NAT/终端换网后的地址变化。新路径必须等服务端通过
QUIC `PATH_CHALLENGE` / `PATH_RESPONSE` 验证后，页面才显示“切换成功”；超时未
验证则转发器退回旧源端口。两种结果都保持同一条 QUIC 连接并续完所有分段，服
务端按分段键幂等去重，同一段只执行一次落盘写入。

支持**两个网页窗口同时各开一场演练**（例如一场不丢包、一场全丢包）：转发器按
`drill_id` 建立互相隔离的会话，每场有独立的 UDP 入口、面向服务端的 old/trial
源端口、丢包规则和计数。一场调用 switch/revert 或等待验证超时，都不会重置或
丢弃另一场的路径与报文。演练完成或失败后只释放本场会话的 socket，网页详情仍
保留本场最后端口和最终丢包数。

## 快速开始（Docker Compose）

```bash
docker compose up --build
```

打开：

```text
http://localhost:8080
```

页面上有两个一键场景：

1. **成功切换（新路径不丢包）**：新源端口很快出现在服务端“已验证端口”中。
2. **超时退回（新路径全丢包）**：试切端口的报文被转发器丢弃，等待验证超时后
   自动退回旧端口，并沿原 QUIC 连接续传。

也可以在“高级参数”里调整分段数、分段大小、切换点、验证超时和新路径随机丢包率。

## 服务拓扑

```text
浏览器
  │  HTTP / 轮询
  ▼
web（FastAPI + aioquic 客户端 + 演练编排器）
  │  QUIC 目的地址 = relay:<本场会话独立入口端口>（默认会话仍为 8443）
  ▼
relay（FastAPI 控制面 + 按 drill_id 隔离的异步 UDP 转发会话）
  │  每场各自的面向 quic-server egress 源端口：old ──切换──▶ trial/new
  ▼
quic-server（aioquic 服务端 + FastAPI 状态/接收计数 API + /data 落盘）
```

Compose 中只向宿主机发布 Web 端口 `8080`；`8081`、`8082`、`4433/udp`、
`8443/udp` 以及各演练会话的临时 UDP 入口端口仅在 Compose 网络内可达。浏览器
本身不发 QUIC，QUIC 客户端运行在 `web` 容器里，因此会话临时端口不需要映射到
宿主机。

## 页面显示的信息

- **切换结果**：`尚未切换 / 等待验证 / 切换成功 / 已超时退回旧端口`。
- **服务端实际对端端口**：来自 aioquic 服务端观察到的 UDP 源地址，而不是只
  显示转发器自己声称绑定的端口。
- **服务端已验证端口**：服务端 QUIC 路径验证成功后的端口集合。
- **收齐的唯一字节数 / 总字节数和进度条**。
- **已写入段数、重复分段拦截数、真实 `pwrite` 次数**。
- **QUIC ODCID**：同一演练全程不变，用于说明没有新建 QUIC 连接。
- 旧源端口、试切新端口、当前活动端口、转发器丢包计数、每段状态和事件日志。

## 关键实现

### 1. 同一条 QUIC 连接上传所有分段

`app/manager.py` 中的编排器调用一次 `aioquic.asyncio.connect(...)`，随后所有
分段都通过该 `QuicConnectionProtocol.create_stream()` 打开的 QUIC stream 发送。
服务端 ACK 中带回
`QuicConnection.original_destination_connection_id`，编排器会校验所有 ACK 的
ODCID 一致。

分段协议是简单的长度前缀 JSON 头 + 原始字节：

```text
4 字节 header_length（大端） | UTF-8 JSON header | segment payload
```

每个分段包含 `drill_id`、`index`、幂等键 `segment_key`、长度、偏移和 SHA-256。

### 2. 按场隔离的 UDP 转发会话、源端口切换与旧端口保留

`app/relay.py` 用 `RelayRegistry` 维护多个 `RelaySession`，并以 `drill_id` 作为
`session_id`。每场演练在开始时调用 `POST /relay/sessions` 建立自己的会话，会话内
包含：

- 一个**本场专属**的 client-facing ingress UDP socket，绑定临时端口（响应中的
  `ingress_port`，编排器随后把 QUIC 连到 `relay:<ingress_port>`）；
- 一个 `old` egress socket，绑定本场自己的临时源端口；
- 切换时新建一个本场 `trial` egress socket，绑定另一个临时源端口；
- 本场自己的 `active_egress_id`、`loss_rate`、`drop_new_path` 和
  `ingress_packets / dropped_c2s / dropped_s2c` 计数；
- 本场自己学到的 `client_addr`，回程报文只会发回该场的 QUIC 客户端。

因此两个网页窗口并发时：

- 两场的 ingress / old / trial 端口互不相同（E2E 断言四个 egress 端口两两不同）；
- 一场 `POST .../switch` 只会新建/替换**本场**的 trial，不会关闭另一场的 old/trial；
- 全丢包规则只作用于配置了它的那一场的 trial 路径，另一场 `dropped_c2s` 始终为 0；
- 计数和 `/api/drills/<id>` 里合并的 `relay` 视图都只反映本场。

试切期间不关闭 `old`，因此可以立即回退；`/relay/sessions/<id>/revert` 后恢复从
本场 `old` 发出；`loss_rate=1` 或 `drop_new_path=true` 时丢弃本场试切路径上的报文。

演练进入终态（`completed / failed / cancelled`）后，编排器在 `run_drill` 的
`finally` 中调用 `DELETE /relay/sessions/<id>`：relay 关闭该场 ingress 与所有
egress socket 并从注册表删除。删除响应（以及编排器缓存的最后一次状态）保留了
本场最后的 `old_port / new_port / active_port` 和 `dropped_c2s / dropped_s2c`，
之后 `GET /relay/sessions/<id>/state` 返回 404，而
`GET /api/drills/<id>` 仍通过缓存的 `relay` 字段显示这些最终值，并带
`relay_released=true` / `relay.released=true`。

为兼容旧的单机用法，relay 启动时仍在固定 `RELAY_INGRESS_PORT`（Compose 内
8443/udp）上创建一个 `default` 会话，旧的 `/relay/state`、`/relay/reset`、
`/relay/switch`、`/relay/revert` 仍作用于该默认会话；网页编排器和 E2E 已全部
改用按场会话接口。

QUIC 客户端的远端地址始终是本场 relay ingress，不感知 egress 源端口变化；这正好
模拟 NAT rebinding / 换网后对外端口变化。

### 3. 以服务端 QUIC 路径验证作为成功判据

aioquic 1.2.0 没有公开的路径迁移事件 API。`app/server.py` 中的
`ObservedQuicProtocol` 在处理完每个 UDP 数据报后读取
`QuicConnection._network_paths`（该用法集中隔离在观察者中，并在
`requirements.txt` 固定 `aioquic==1.2.0`），记录：

- 服务端最近看到的实际 `addr.port`；
- 当前主路径端口；
- 每个路径的 `is_validated`；
- `validated_ports` 集合。

当已有连接从新源端口收到非探测报文时，aioquic 会发现新路径、发送
`PATH_CHALLENGE`；客户端自动回复 `PATH_RESPONSE` 后，该路径被标记为
`is_validated=True`。编排器只有在服务端 `validated_ports` 中看到新端口，才把
状态改成 **切换成功**。

若在 `validation_timeout_ms` 内没有看到验证：

1. 编排器调用 relay `/relay/revert`；
2. 原有 QUIC stream 可在旧路径上由 QUIC 重传恢复；
3. 若应用 ACK 仍未及时返回，则取消该 stream 并用相同 `segment_key` 在新
   stream 上幂等重试；
4. 后续分段继续使用原 QUIC 连接。

### 4. 同一段不会写入两次

`app/server.py` 的 `ServerState.receive_segment()` 在每个 drill 的 asyncio 锁内
检查段索引/记录：

- 第一次收到：调用一次 `os.pwrite(...)` 和 `os.fsync(...)`，并增加
  `storage_write_syscalls`；
- 后续相同段：只增加 `duplicate_received`，返回
  `duplicate=true, storage_write_performed=false`，**不再调用 `pwrite`**。

因此即使超时后客户端重试、旧 stream 和新 stream 同时到达，也只有第一次落盘。
全部段到齐后，服务端计算整个 `upload.bin` 的 SHA-256，并与编排器预计算的期望
哈希比较。

## 主要 HTTP API

Web 编排器：

```bash
# 成功场景
curl -X POST http://localhost:8080/api/drills \
  -H 'Content-Type: application/json' \
  -d '{"segment_count":6,"segment_size_kib":64,"switch_after":2,"loss_rate":0}'

# 超时退回场景
curl -X POST http://localhost:8080/api/drills \
  -H 'Content-Type: application/json' \
  -d '{"segment_count":6,"segment_size_kib":64,"switch_after":2,"loss_rate":1}'

curl http://localhost:8080/api/drills/<drill_id>
```

服务端和 relay 也有独立状态接口（Compose 网络内）：

```text
GET  http://quic-server:8081/health
POST http://quic-server:8081/drills
GET  http://quic-server:8081/drills/<drill_id>

# 按场隔离的 relay 会话（编排器实际使用）
GET    http://relay:8082/relay/sessions
POST   http://relay:8082/relay/sessions                      # body {"session_id": "<drill_id>"}
GET    http://relay:8082/relay/sessions/<drill_id>/state
POST   http://relay:8082/relay/sessions/<drill_id>/switch
POST   http://relay:8082/relay/sessions/<drill_id>/revert
POST   http://relay:8082/relay/sessions/<drill_id>/reset
DELETE http://relay:8082/relay/sessions/<drill_id>           # 演练终态后释放

# 兼容旧单机用法的 default 会话
GET  http://relay:8082/relay/state
POST http://relay:8082/relay/reset
POST http://relay:8082/relay/switch
POST http://relay:8082/relay/revert
```

两个网页窗口分别点击“成功切换”和“超时退回”即可并行演练；每个窗口只轮询自己的
`drill_id`，`/api/drills/<drill_id>` 中的 `relay` 字段也只合并该场的会话状态。

## 本地不使用 Docker 的端到端试跑

当前仓库提供了一个自包含检查脚本，会在本机随机端口启动三个子进程，实际跑成功
切换、全丢包超时退回、重复段幂等检查，以及**两笔演练同时发起的并发隔离检查**
（端口两两不同、丢包计数互不串扰、两场时间区间重叠、终态后会话释放而详情仍在）：

```bash
python3 -m pip install -r requirements.txt
python3 scripts/e2e_check.py
```

也可以单独运行基础组帧与 relay 会话隔离单元测试：

```bash
PYTHONPATH=. python3 -m pytest -q tests/
```

想手动起三个本地进程（不使用随机端口脚本）时，分别运行：

```bash
python -m app.server   # QUIC/UDP 4433 + 状态 HTTP 8081
python -m app.relay    # UDP 8443 + 控制 HTTP 8082，转发到 127.0.0.1:4433
python -m app.web      # http://localhost:8080
```

## 实测结果

交付前在 Linux / Python 3.11（专用 venv 安装 `requirements.txt` + pytest）环境执行了：

```text
python -m compileall -q app scripts
node --check static/app.js
PYTHONPATH=. python -m pytest -q tests/
python scripts/e2e_check.py
/tmp/compose-tool/docker-compose -f docker-compose.yml config --quiet
```

结果：

- Python 编译通过；
- 浏览器 JavaScript 语法检查通过（`node --check`）；
- `4 passed`：2 个组帧测试 + 2 个 relay 会话隔离/释放测试；
- Compose v2.39.1 `config --quiet` 校验通过；
- E2E 输出 `E2E_OK`，其中新增的 `parallel_isolation` 并发隔离断言全部通过。

另外做了两轮加强自测（脚本在仓库外的临时目录，复用 `scripts/e2e_check.py`
的起停辅助）：

- 连续 6 轮“不丢包 + 全丢包”两笔并发演练，全部 `completed`，无 relay 会话泄漏；
  随后用页面默认参数（6×64 KiB、间隔 350 ms、验证超时 4000 ms）再并发一轮，
  同样通过；
- 用 monkeypatch 让编排器在上传成功后的服务端校验步骤强制失败，演练状态变
  `failed`，对应 relay 会话随后 `GET .../state` 返回 404、`/relay/sessions`
  列表中消失，而编排器缓存的 `relay` 快照仍保留 `old_port/new_port/active_port`
  和 `released=true`（输出 `FAILURE_RELEASE_OK`）。

一次实际 E2E 摘要如下（端口和 ID 每次随机；并发段来自同一次运行）：

```json
{
  "success": {
    "old_port": 49237,
    "new_port": 42691,
    "actual_peer_port": 42691,
    "unique_bytes": 65536,
    "storage_write_syscalls": 4,
    "duplicate_received": 0
  },
  "timeout_fallback": {
    "old_port": 53415,
    "new_port": 43118,
    "actual_peer_port": 53415,
    "unique_bytes": 65536,
    "storage_write_syscalls": 4,
    "duplicate_received": 0,
    "dropped_c2s": 21
  },
  "duplicate_idempotency": {
    "first_duplicate_flag": false,
    "second_duplicate_flag": true,
    "storage_write_syscalls": 1,
    "duplicate_received": 1,
    "unique_bytes": 4096
  },
  "parallel_isolation": {
    "ports": {
      "no_loss":   { "old": 60184, "new": 60197, "active": 60197 },
      "full_loss": { "old": 41262, "new": 40165, "active": 41262 }
    },
    "dropped_c2s": { "no_loss": 0, "full_loss": 37 },
    "overlap_seconds": 1.01,
    "unique_bytes_each": 262144,
    "storage_write_syscalls": { "no_loss": 8, "full_loss": 8 },
    "sessions_released": true
  }
}
```

这对应验证了：

- 成功时服务端实际 peer 端口变为本场新端口，且新端口已验证；
- 全丢包时 relay 只丢弃本场试切报文，超时后服务端实际 peer 端口恢复为本场旧端口；
- 两种顺序场景所有唯一字节均收齐，4 段对应 4 次首次写入；
- 显式重发同一段时第二次被识别为重复，落盘写次数仍为 1；
- **两笔并发演练的四个 egress 端口两两不同；不丢包场丢包计数恒为 0，全丢包场
  `dropped_c2s>0`；两场发送时间区间确实重叠；每场 8 段各只有 8 次 `pwrite`；
  终态后两场 relay 会话均释放（404），而 Web 详情仍返回最终端口与丢包数。**

## 已知限制 / 未完成部分

- 编写和验证此仓库的沙箱中没有 Docker daemon / `docker` CLI，因此没有实际执行
  `docker compose up --build` 启动容器；已用 Compose standalone v2.39.1 校验
  `docker-compose.yml` 配置，并用本地三进程 E2E（含两笔并发演练）覆盖同一条
  代码路径。首次在有 Docker 的机器上构建时仍可能遇到基础镜像/网络拉取问题。
  会话临时 UDP 入口依赖 Compose 用户自定义网络默认放行容器间所有端口，这是
  Compose 的标准行为；若部署环境额外下发了限制容器间端口的防火墙策略，需要
  放行这些临时端口（或改为固定端口段并在 Compose 中暴露该段）。
- 同一浏览器窗口内开始按钮仍会在本场结束前禁用，以避免一个页面轮询多个
  `drill_id`；**跨两个浏览器窗口/标签页各开一场**正是本次支持并验证的用法。
  没有做“同一页面内多场列表”的 UI。
- 使用自签证书并在客户端关闭证书校验，仅适用于隔离的本地 Compose 网络，不是
  生产安全配置。
- 丢包支持 `0..1` 随机概率和一键 100% 丢弃；没有实现延迟、乱序、带宽限制或
  可复现丢包种子。
- 没有集成真实浏览器自动化/截图；前端逻辑通过 `node --check`、静态元素核对和
  API 级并发 E2E 间接验证（两个窗口的行为等价于两个独立轮询同一 `/api/drills`
  的 HTTP 客户端）。
- 为了可观测性依赖了 aioquic 1.2.0 的私有 `_network_paths` 字段；升级 aioquic
  版本时需要重新核对该观察者。

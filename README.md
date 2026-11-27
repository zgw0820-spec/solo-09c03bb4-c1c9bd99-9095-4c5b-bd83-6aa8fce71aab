# QUIC 换网续传演练台

一个本地演练环境：网页发起一笔多段 QUIC 上传；上传中途切换 UDP 转发器面向
QUIC 服务端的源端口，模拟 NAT/终端换网后的地址变化。新路径必须等服务端通过
QUIC `PATH_CHALLENGE` / `PATH_RESPONSE` 验证后，页面才显示“切换成功”；超时未
验证则转发器退回旧源端口。两种结果都保持同一条 QUIC 连接并续完所有分段，服
务端按分段键幂等去重，同一段只执行一次落盘写入。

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
  │  QUIC 目的地址始终是 relay:8443
  ▼
relay（FastAPI 控制面 + 异步 UDP 转发器）
  │  面向 quic-server 的 egress 源端口：old ──切换──▶ trial/new
  ▼
quic-server（aioquic 服务端 + FastAPI 状态/接收计数 API + /data 落盘）
```

Compose 中只向宿主机发布 Web 端口 `8080`；`8081`、`8082`、`4433/udp`、
`8443/udp` 仅在 Compose 网络内暴露。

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

### 2. UDP 源端口切换与旧端口保留

`app/relay.py` 维护：

- 一个固定的 client-facing ingress UDP socket（Compose 内 `8443/udp`）；
- 一个 `old` egress socket，绑定临时源端口；
- 切换时新建一个 `trial` egress socket，绑定另一个临时源端口；
- 试切期间不关闭 `old`，因此可以立即回退；
- `/relay/switch` 后新报文从 `trial` 发出；
- `/relay/revert` 后恢复从 `old` 发出；
- `loss_rate=1` 或 `drop_new_path=true` 时丢弃试切路径上的报文。

QUIC 客户端的远端地址始终是 relay ingress，不感知 egress 源端口变化；这正好模
拟 NAT rebinding / 换网后对外端口变化。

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
GET  http://relay:8082/relay/state
POST http://relay:8082/relay/reset
POST http://relay:8082/relay/switch
POST http://relay:8082/relay/revert
```

## 本地不使用 Docker 的端到端试跑

当前仓库提供了一个自包含检查脚本，会在本机随机端口启动三个子进程，实际跑成功
切换、全丢包超时退回和重复段幂等检查：

```bash
python3 -m pip install -r requirements.txt
python3 scripts/e2e_check.py
```

也可以单独运行基础组帧单元测试：

```bash
PYTHONPATH=. python3 -m pytest -q tests/test_framing.py
```

想手动起三个本地进程（不使用随机端口脚本）时，分别运行：

```bash
python -m app.server   # QUIC/UDP 4433 + 状态 HTTP 8081
python -m app.relay    # UDP 8443 + 控制 HTTP 8082，转发到 127.0.0.1:4433
python -m app.web      # http://localhost:8080
```

## 实测结果

交付前在 Linux/Python 3.11 环境执行了：

```text
python3 -m compileall -q app scripts
node --check static/app.js
PYTHONPATH=. python3 -m pytest -q tests/test_framing.py
python3 scripts/e2e_check.py
/tmp/compose-tool/docker-compose -f docker-compose.yml config --quiet
```

结果：

- Python 编译通过；
- 浏览器 JavaScript 语法检查通过；
- 2 个组帧单元测试通过；
- Compose v2.39.1 `config --quiet` 校验通过；
- E2E 输出 `E2E_OK`。

一次实际 E2E 摘要如下（端口和 ID 每次随机）：

```json
{
  "success": {
    "old_port": 54884,
    "new_port": 39841,
    "actual_peer_port": 39841,
    "unique_bytes": 65536,
    "storage_write_syscalls": 4,
    "duplicate_received": 0
  },
  "timeout_fallback": {
    "old_port": 43726,
    "new_port": 47848,
    "actual_peer_port": 43726,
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
  }
}
```

这对应验证了：

- 成功时服务端实际 peer 端口变为新端口，且新端口已验证；
- 全丢包时 relay 丢弃试切报文，超时后服务端实际 peer 端口恢复为旧端口；
- 两种场景所有唯一字节均收齐，4 段对应 4 次首次写入；
- 显式重发同一段时第二次被识别为重复，落盘写次数仍为 1。

## 已知限制 / 未完成部分

- 编写和验证此仓库的沙箱中没有 Docker daemon，因此没有实际执行
  `docker compose up --build` 启动容器；已用 Compose standalone 校验配置，并用
  本地三进程 E2E 覆盖同一条代码路径。首次在有 Docker 的机器上构建时仍可能遇到
  基础镜像/网络拉取问题。
- 这是单机演练工具，relay 控制面当前按“一次一笔演练”设计；页面会在演练结束前
  禁用开始按钮。未把 relay 改造成多演练并发的 egress/NAT 表。
- 使用自签证书并在客户端关闭证书校验，仅适用于隔离的本地 Compose 网络，不是
  生产安全配置。
- 丢包支持 `0..1` 随机概率和一键 100% 丢弃；没有实现延迟、乱序、带宽限制或
  可复现丢包种子。
- 没有集成真实浏览器自动化/截图；前端逻辑通过语法检查和 API 级 E2E 间接验证。
- 为了可观测性依赖了 aioquic 1.2.0 的私有 `_network_paths` 字段；升级 aioquic
  版本时需要重新核对该观察者。

const $ = (id) => document.getElementById(id);

let currentDrillId = null;
let controlsDisabled = false;

const statusText = {
  queued: "排队中",
  starting: "启动服务",
  uploading: "上传中",
  completed: "完成",
  failed: "失败",
  cancelled: "已取消",
};

const switchText = {
  idle: "尚未切换",
  verifying: "等待服务端验证…",
  success: "切换成功",
  timeout_reverting: "超时，正在退回…",
  reverted: "已超时退回旧端口",
  failed: "切换失败",
};

const segmentStatusText = {
  pending: "待发送",
  sending: "发送中",
  retrying: "重试中",
  acknowledged: "已确认",
};

function formatBytes(value) {
  const n = Number(value || 0);
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KiB`;
  return `${(n / 1024 / 1024).toFixed(2)} MiB`;
}

function portText(value) {
  return value === null || value === undefined ? "—" : String(value);
}

function readForm() {
  return {
    segment_count: Number($("segmentCount").value),
    segment_size_kib: Number($("segmentSize").value),
    switch_after: Number($("switchAfter").value),
    segment_delay_ms: Number($("segmentDelay").value),
    validation_timeout_ms: Number($("validationTimeout").value),
    loss_rate: Number($("lossRate").value),
  };
}

function setControlsDisabled(disabled) {
  controlsDisabled = disabled;
  ["btnSuccess", "btnTimeout", "btnCustom"].forEach((id) => {
    $(id).disabled = disabled;
  });
}

async function startDrill(overrides = {}) {
  if (controlsDisabled) return;
  const payload = { ...readForm(), ...overrides };
  if (overrides.loss_rate !== undefined) $("lossRate").value = overrides.loss_rate;

  setControlsDisabled(true);
  $("drillStatus").textContent = "创建中…";
  try {
    const response = await fetch("/api/drills", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    if (!response.ok) {
      const detail = await response.text();
      throw new Error(`HTTP ${response.status}: ${detail}`);
    }
    const drill = await response.json();
    currentDrillId = drill.drill_id;
    renderDrill(drill);
  } catch (error) {
    $("drillStatus").textContent = "启动失败";
    $("switchDetail").textContent = String(error);
    setControlsDisabled(false);
  }
}

function renderPorts(drill, server, peer, relay) {
  const sw = drill.switch || {};
  $("oldPort").textContent = portText(relay.old_port ?? sw.old_port);
  $("newPort").textContent = portText(relay.trial_port ?? relay.new_port ?? sw.new_port);
  $("activePort").textContent = portText(relay.active_port ?? sw.active_port);

  const actualPort = peer.active_peer_port ?? peer.actual_peer_port ?? sw.actual_peer_port;
  $("actualPeerPort").textContent = portText(actualPort);
  $("serverPeer").textContent = peer.last_peer_ip
    ? `实际 peer：${peer.last_peer_ip}:${portText(peer.last_peer_port)}`
    : "实际 peer：等待 QUIC 报文";

  $("activePathValidated").textContent =
    peer.active_path_validated === undefined
      ? "QUIC 路径验证状态：—"
      : `QUIC 主路径已验证：${peer.active_path_validated ? "是" : "验证中/未验证"}`;

  const observed = (peer.observed_ports || [])
    .slice(-8)
    .map((item) => `${item.ip}:${item.port}`)
    .join("、");
  $("observedPorts").textContent = observed || "—";
  $("validatedPorts").textContent = (peer.validated_ports || []).join("、") || "—";
  $("droppedC2s").textContent = relay.dropped_c2s ?? 0;
  $("droppedS2c").textContent = relay.dropped_s2c ?? 0;

  // Each drill gets its own relay ingress socket; show the real port the QUIC
  // client is using rather than the shared well-known port.
  const endpointEl = $("relayEndpoint");
  if (endpointEl) {
    const ingressPort = relay.ingress_port ?? drill.relay_ingress_port;
    endpointEl.textContent = ingressPort
      ? `relay:${ingressPort}（本场隔离入口）`
      : "relay（本场独立 UDP 入口）";
  }

  // Once the drill finishes, its relay sockets are released and the API keeps
  // serving the final cached ports/counters for this drill.
  const releaseEl = $("relayReleaseState");
  if (releaseEl) {
    const released = relay.released || drill.relay_released;
    if (released) {
      releaseEl.textContent = "本场转发资源已释放；显示的是最后转发端口与最终丢包数。";
    } else if (relay.session_id) {
      releaseEl.textContent = `转发会话 ${relay.session_id} 独立隔离中（端口 / 丢包 / 计数）。`;
    }
  }
}

function renderMetrics(drill, server) {
  const uniqueBytes = Number(server.unique_bytes || 0);
  const totalBytes = Number(drill.total_bytes || server.total_bytes || 0);
  const percent = totalBytes ? Math.min(100, (uniqueBytes / totalBytes) * 100) : 0;
  $("receivedBytes").textContent = `${uniqueBytes} / ${totalBytes} B`;
  $("byteProgress").style.width = `${percent}%`;
  const uniqueSegments = server.unique_segment_count ?? server.received_segment_count ?? 0;
  $("segmentProgress").textContent =
    `${uniqueSegments} / ${drill.segment_count} 段已写入 · ` +
    `${formatBytes(uniqueBytes)} / ${formatBytes(totalBytes)} · ${percent.toFixed(1)}%`;
  $("duplicateCount").textContent = server.duplicate_received ?? 0;
  $("writeCount").textContent = server.storage_write_syscalls ?? 0;
  const cid = drill.quic_connection_id || server.connection_id;
  $("quicCid").textContent = cid ? `QUIC ODCID：${cid.slice(0, 16)}…（全程不变）` : "QUIC ODCID：—";
  $("drillId").textContent = `drill_id：${drill.drill_id}`;
}

function renderSwitch(drill) {
  const sw = drill.switch || {};
  const result = $("switchResult");
  result.textContent = switchText[sw.state] || sw.state || "—";
  $("switchDetail").textContent = sw.detail || `切换段索引：${drill.switch_index}`;
  result.style.color =
    sw.state === "success"
      ? "var(--success)"
      : sw.state === "reverted" || sw.state === "timeout_reverting"
        ? "var(--warning)"
        : sw.state === "failed"
          ? "var(--danger)"
          : "var(--primary)";
}

function renderSegments(drill) {
  const grid = $("segmentGrid");
  if (!drill.segments?.length) {
    grid.innerHTML = '<p class="muted">暂无分段。</p>';
    return;
  }
  grid.innerHTML = drill.segments
    .map((segment) => {
      const classes = ["segment", segment.status];
      if (segment.duplicate_ack) classes.push("duplicate");
      const status = segmentStatusText[segment.status] || segment.status;
      const ack = segment.last_ack || segment.ack || {};
      const meta = [
        `#${segment.index} · ${formatBytes(segment.size)}`,
        `尝试 ${segment.attempts || 0} · stream ${segment.stream_id ?? "—"}`,
        ack.duplicate ? "重复 ACK，未重复写入" : ack.storage_write_performed === false ? "幂等抑制" : "首次写入一次",
      ].join("<br />");
      return `<article class="${classes.join(" ")}">
        <div class="top"><span>段 ${segment.index}</span><span class="status">${status}</span></div>
        <div class="meta">${meta}</div>
      </article>`;
    })
    .join("");
}

function renderLog(drill) {
  const lines = (drill.events || []).slice(-80);
  $("eventLog").innerHTML = lines
    .map((event) => {
      const time = new Date(event.ts * 1000).toLocaleTimeString("zh-CN", { hour12: false });
      const message = String(event.message || "").replaceAll("<", "&lt;");
      return `<div class="log-line"><span class="log-time">${time}</span><span class="log-kind">${event.kind}</span><span>${message}</span></div>`;
    })
    .join("");
  $("eventLog").scrollTop = $("eventLog").scrollHeight;
}

function renderDrill(drill) {
  const badge = $("drillStatus");
  badge.textContent = statusText[drill.status] || drill.status;
  badge.className = `badge ${drill.status || "idle"}`;

  renderSwitch(drill);
  const server = drill.server || {};
  const peer = server.peer || {};
  const relay = drill.relay || {};
  renderPorts(drill, server, peer, relay);
  renderMetrics(drill, server);
  renderSegments(drill);
  renderLog(drill);

  if (["completed", "failed", "cancelled"].includes(drill.status)) {
    setControlsDisabled(false);
  }
}

async function poll() {
  if (!currentDrillId) return;
  try {
    const response = await fetch(`/api/drills/${currentDrillId}`, { cache: "no-store" });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    renderDrill(await response.json());
  } catch (error) {
    $("globalHealth").textContent = `轮询失败：${error.message}`;
    $("globalHealth").className = "connection-pill bad";
  }
}

$("btnSuccess").addEventListener("click", () =>
  startDrill({ loss_rate: 0, label: "成功路径：不丢包，预期服务端验证新端口" })
);
$("btnTimeout").addEventListener("click", () =>
  startDrill({ loss_rate: 1, label: "丢包路径：试切新端口全丢包，预期超时退回" })
);
$("btnCustom").addEventListener("click", () => startDrill());

fetch("/api/health")
  .then((r) => r.json())
  .then(() => {
    $("globalHealth").textContent = "Web 控制台正常";
    $("globalHealth").className = "connection-pill ok";
  })
  .catch((error) => {
    $("globalHealth").textContent = `Web 异常：${error}`;
    $("globalHealth").className = "connection-pill bad";
  });

setInterval(poll, 650);

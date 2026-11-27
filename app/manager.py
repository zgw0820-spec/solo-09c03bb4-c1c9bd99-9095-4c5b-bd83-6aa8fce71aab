from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import os
import ssl
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, Optional

import httpx
from pydantic import BaseModel, Field

from aioquic.asyncio import connect as quic_connect
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.packet import QuicErrorCode

from .framing import ALPN_PROTOCOL, encode_header


RELAY_CONTROL_URL = os.getenv("RELAY_CONTROL_URL", "http://127.0.0.1:8082").rstrip("/")
SERVER_STATUS_URL = os.getenv("SERVER_STATUS_URL", "http://127.0.0.1:8081").rstrip("/")
RELAY_QUIC_HOST = os.getenv("RELAY_QUIC_HOST", "127.0.0.1")
RELAY_QUIC_PORT = int(os.getenv("RELAY_QUIC_PORT", "8443"))


class StartDrillRequest(BaseModel):
    segment_count: int = Field(default=6, ge=1, le=64)
    segment_size_kib: int = Field(default=64, ge=1, le=4096)
    switch_after: int = Field(default=2, ge=0, le=63)
    segment_delay_ms: int = Field(default=250, ge=0, le=10000)
    validation_timeout_ms: int = Field(default=4000, ge=500, le=30000)
    ack_timeout_ms: int = Field(default=8000, ge=500, le=60000)
    loss_rate: float = Field(default=0.0, ge=0.0, le=1.0)
    label: Optional[str] = Field(default=None, max_length=200)


@dataclass
class SwitchState:
    state: str = "idle"  # idle | verifying | success | timeout_reverted | failed
    old_port: Optional[int] = None
    new_port: Optional[int] = None
    active_port: Optional[int] = None
    actual_peer_port: Optional[int] = None
    loss_rate: float = 0.0
    started_at: Optional[float] = None
    resolved_at: Optional[float] = None
    detail: str = ""

    def snapshot(self) -> Dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class DrillRecord:
    drill_id: str
    params: Dict[str, Any]
    segment_count: int
    total_bytes: int
    expected_sha256: str
    switch_index: int
    created_at: float = field(default_factory=time.time)
    status: str = "queued"
    phase: str = "queued"
    quic_connection_id: Optional[str] = None
    switch: SwitchState = field(default_factory=SwitchState)
    segments: list[Dict[str, Any]] = field(default_factory=list)
    events: list[Dict[str, Any]] = field(default_factory=list)
    error: Optional[str] = None
    completed_at: Optional[float] = None
    # Per-drill relay isolation. ``relay_snapshot`` is the last known view and
    # stays available after the session's sockets are released.
    relay_session_id: Optional[str] = None
    relay_ingress_port: Optional[int] = None
    relay_snapshot: Dict[str, Any] = field(default_factory=dict)
    relay_released: bool = False

    def add_event(self, kind: str, message: str, **extra: Any) -> None:
        item = {"ts": time.time(), "kind": kind, "message": message}
        item.update(extra)
        self.events.append(item)
        self.events[:] = self.events[-200:]

    def snapshot(self) -> Dict[str, Any]:
        return {
            "drill_id": self.drill_id,
            "params": self.params,
            "segment_count": self.segment_count,
            "total_bytes": self.total_bytes,
            "expected_sha256": self.expected_sha256,
            "switch_index": self.switch_index,
            "created_at": self.created_at,
            "status": self.status,
            "phase": self.phase,
            "quic_connection_id": self.quic_connection_id,
            "switch": self.switch.snapshot(),
            "segments": self.segments,
            "events": self.events[-100:],
            "error": self.error,
            "completed_at": self.completed_at,
            "relay_session_id": self.relay_session_id,
            "relay_ingress_port": self.relay_ingress_port,
            # Last known per-drill relay view (ports + drop counters). The web
            # layer refreshes it live and keeps serving it after release.
            "relay": self.relay_snapshot,
            "relay_released": self.relay_released,
            "relay_quic_endpoint": {
                "host": RELAY_QUIC_HOST,
                "port": self.relay_ingress_port or RELAY_QUIC_PORT,
            },
        }


def make_segment_payload(drill_id: str, index: int, size: int) -> bytes:
    seed = hashlib.sha256(f"{drill_id}:{index}".encode("utf-8")).digest()
    repeats = size // len(seed) + 1
    return (seed * repeats)[:size]


class DrillManager:
    def __init__(self) -> None:
        self.records: Dict[str, DrillRecord] = {}
        self.tasks: Dict[str, asyncio.Task[None]] = {}
        self.http: Optional[httpx.AsyncClient] = None

    async def startup(self) -> None:
        if self.http is None:
            self.http = httpx.AsyncClient(timeout=httpx.Timeout(5.0, connect=2.0))

    async def shutdown(self) -> None:
        tasks = [task for task in self.tasks.values() if not task.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if self.http is not None:
            await self.http.aclose()
            self.http = None

    def create_drill(self, req: StartDrillRequest) -> DrillRecord:
        drill_id = "drill_" + uuid.uuid4().hex[:12]
        segment_size = req.segment_size_kib * 1024
        total_bytes = segment_size * req.segment_count

        # Switch after req.switch_after already-acknowledged segments. Clamp so
        # there is always at least one segment remaining to prove continuation.
        if req.segment_count == 1:
            switch_index = 0
        else:
            switch_index = min(max(req.switch_after, 1), req.segment_count - 1)

        digest = hashlib.sha256()
        segments: list[Dict[str, Any]] = []
        for index in range(req.segment_count):
            payload = make_segment_payload(drill_id, index, segment_size)
            digest.update(payload)
            segment_sha = hashlib.sha256(payload).hexdigest()
            segments.append(
                {
                    "index": index,
                    "segment_key": f"{drill_id}:{index}",
                    "size": segment_size,
                    "offset": index * segment_size,
                    "sha256": segment_sha,
                    "status": "pending",
                    "attempts": 0,
                    "stream_id": None,
                    "duplicate_ack": False,
                }
            )

        record = DrillRecord(
            drill_id=drill_id,
            params=req.model_dump(),
            segment_count=req.segment_count,
            total_bytes=total_bytes,
            expected_sha256=digest.hexdigest(),
            switch_index=switch_index,
            switch=SwitchState(loss_rate=req.loss_rate),
            segments=segments,
        )
        label = req.label or (
            "新路径丢包，预期超时退回" if req.loss_rate >= 0.999999 else "新路径正常，预期验证成功"
        )
        record.params["resolved_label"] = label
        record.add_event("created", label)
        self.records[drill_id] = record
        self.tasks[drill_id] = asyncio.create_task(self._run_safely(record))
        return record

    def get(self, drill_id: str) -> DrillRecord:
        if drill_id not in self.records:
            raise KeyError(drill_id)
        return self.records[drill_id]

    async def _run_safely(self, record: DrillRecord) -> None:
        try:
            await self.run_drill(record)
        except asyncio.CancelledError:
            record.status = "cancelled"
            record.phase = "cancelled"
            record.completed_at = time.time()
            raise
        except Exception as exc:
            record.status = "failed"
            record.phase = "failed"
            record.error = f"{type(exc).__name__}: {exc}"
            record.completed_at = time.time()
            record.add_event("failed", record.error)

    async def wait_for_http(self, url: str, timeout: float = 20.0) -> None:
        assert self.http is not None
        deadline = time.monotonic() + timeout
        last_error: Optional[Exception] = None
        while time.monotonic() < deadline:
            try:
                response = await self.http.get(url, timeout=1.0)
                if response.status_code == 200:
                    return
            except Exception as exc:  # startup race
                last_error = exc
            await asyncio.sleep(0.2)
        raise RuntimeError(f"service did not become healthy: {url}: {last_error}")

    def _relay_session_url(self, record: DrillRecord, suffix: str = "") -> str:
        return (
            f"{RELAY_CONTROL_URL}/relay/sessions/{record.drill_id}"
            + (f"/{suffix}" if suffix else "")
        )

    def _cache_relay_snapshot(self, record: DrillRecord, snapshot: Dict[str, Any]) -> None:
        record.relay_snapshot = snapshot
        active = snapshot.get("active_port")
        if active is not None:
            record.switch.active_port = active

    async def prepare_relay_session(self, record: DrillRecord) -> Dict[str, Any]:
        """Arm a relay session that belongs exclusively to this drill."""
        assert self.http is not None
        record.phase = "arming_relay_session"
        response = await self.http.post(
            f"{RELAY_CONTROL_URL}/relay/sessions",
            json={"session_id": record.drill_id},
            timeout=8.0,
        )
        response.raise_for_status()
        snapshot = response.json()
        record.relay_session_id = record.drill_id
        ingress_port = snapshot.get("ingress_port")
        record.relay_ingress_port = int(ingress_port) if ingress_port else RELAY_QUIC_PORT
        record.relay_released = False
        self._cache_relay_snapshot(record, snapshot)
        record.switch.old_port = snapshot.get("old_port") or snapshot.get("active_port")
        record.switch.active_port = record.switch.old_port
        record.add_event(
            "relay_ready",
            f"已为本场分配独立转发会话：QUIC 入口端口 {record.relay_ingress_port}，"
            f"面向服务端初始源端口 {record.switch.old_port}",
            old_port=record.switch.old_port,
            ingress_port=record.relay_ingress_port,
        )
        return snapshot

    async def refresh_relay_snapshot(self, record: DrillRecord) -> None:
        assert self.http is not None
        if not record.relay_session_id:
            return
        try:
            response = await self.http.get(
                self._relay_session_url(record, "state"), timeout=1.5
            )
            if response.status_code == 200:
                self._cache_relay_snapshot(record, response.json())
        except Exception:
            # Polling refresh is best-effort; command responses and the final
            # release snapshot remain authoritative enough for the UI.
            pass

    async def release_relay_session(self, record: DrillRecord) -> None:
        """Close this drill's relay sockets exactly once; retain final stats."""
        assert self.http is not None
        session_id = record.relay_session_id
        if not session_id or record.relay_released:
            return
        # Mark first so cancellation/re-entry cannot double-release.
        record.relay_released = True
        try:
            response = await self.http.delete(
                f"{RELAY_CONTROL_URL}/relay/sessions/{session_id}", timeout=4.0
            )
            if response.status_code == 200:
                snapshot = response.json()
                self._cache_relay_snapshot(record, snapshot)
            else:
                await self.refresh_relay_snapshot(record)
        except asyncio.CancelledError:
            # Shutdown cancellation: do not pretend the drill finished normally.
            raise
        except Exception:
            # Relay may already be gone; the last cached snapshot still renders.
            await self.refresh_relay_snapshot(record)
        finally:
            final_drops = (
                f"丢弃 C→S {record.relay_snapshot.get('dropped_c2s', 0)} / "
                f"S→C {record.relay_snapshot.get('dropped_s2c', 0)}"
            )
            record.add_event(
                "relay_released",
                f"本场转发资源已释放；详情保留最后端口 "
                f"{record.relay_snapshot.get('active_port')} 与丢包计数（{final_drops}）",
                active_port=record.relay_snapshot.get("active_port"),
                dropped_c2s=record.relay_snapshot.get("dropped_c2s"),
                dropped_s2c=record.relay_snapshot.get("dropped_s2c"),
            )

    async def run_drill(self, record: DrillRecord) -> None:
        assert self.http is not None
        req = StartDrillRequest(**record.params)
        record.status = "starting"
        record.phase = "waiting_for_services"

        await self.wait_for_http(f"{SERVER_STATUS_URL}/health")
        await self.wait_for_http(f"{RELAY_CONTROL_URL}/health")

        record.phase = "initializing_server"
        response = await self.http.post(
            f"{SERVER_STATUS_URL}/drills",
            json={
                "drill_id": record.drill_id,
                "segment_count": record.segment_count,
                "segment_size": req.segment_size_kib * 1024,
                "total_bytes": record.total_bytes,
                "expected_sha256": record.expected_sha256,
                "label": req.label,
            },
        )
        response.raise_for_status()

        # Assign the id up front; the single finally below releases the relay
        # session even if arming it or any later upload/verification step fails.
        record.relay_session_id = record.drill_id
        try:
            await self.prepare_relay_session(record)
            assert record.relay_ingress_port is not None
            relay_quic_port = record.relay_ingress_port

            configuration = QuicConfiguration(
                is_client=True,
                alpn_protocols=[ALPN_PROTOCOL],
                max_data=1024 * 1024 * 1024,
                max_stream_data=64 * 1024 * 1024,
            )
            # The drill uses an ephemeral self-signed certificate inside a private
            # Compose network; transport security is still real TLS 1.3/QUIC.
            configuration.verify_mode = ssl.CERT_NONE
            configuration.server_name = "quic-nat-drill"

            record.phase = "connecting_quic"
            async with quic_connect(
                RELAY_QUIC_HOST,
                relay_quic_port,
                configuration=configuration,
            ) as quic:
                record.status = "uploading"
                record.phase = "uploading_segments"
                record.add_event(
                    "quic_connected",
                    "QUIC 握手完成；所有分段将在这一条连接上传输",
                    remote=(RELAY_QUIC_HOST, relay_quic_port),
                )

                for index in range(record.segment_count):
                    payload = make_segment_payload(record.drill_id, index, req.segment_size_kib * 1024)

                    if index == record.switch_index:
                        ack = await self.switch_and_send_segment(
                            record, quic, index, payload, req
                        )
                    else:
                        ack = await self.send_segment_with_retries(
                            record, quic, index, payload, max_attempts=3
                        )
                    self.apply_ack(record, index, ack)

                    if req.segment_delay_ms and index < record.segment_count - 1:
                        await asyncio.sleep(req.segment_delay_ms / 1000.0)

            record.phase = "verifying_server_state"
            server_snapshot = await self.wait_server_complete(record.drill_id, timeout=10.0)
            if not server_snapshot.get("complete"):
                raise RuntimeError("server did not report all segments complete")
            if server_snapshot.get("unique_bytes") != record.total_bytes:
                raise RuntimeError(
                    "server byte mismatch: "
                    f"{server_snapshot.get('unique_bytes')} != {record.total_bytes}"
                )
            if server_snapshot.get("storage_write_syscalls") != record.segment_count:
                raise RuntimeError(
                    "unexpected storage write count: "
                    f"{server_snapshot.get('storage_write_syscalls')} != {record.segment_count}"
                )
            if server_snapshot.get("sha256_matches_expected") is False:
                raise RuntimeError("assembled payload checksum mismatch")

            record.status = "completed"
            record.phase = "completed"
            record.completed_at = time.time()
            record.add_event(
                "completed",
                f"上传完成：{record.total_bytes} 个唯一字节，切换结果={record.switch.state}",
                unique_bytes=server_snapshot.get("unique_bytes"),
                duplicate_received=server_snapshot.get("duplicate_received"),
                storage_write_syscalls=server_snapshot.get("storage_write_syscalls"),
            )
        finally:
            # Success, failure and cancellation all release this drill's own
            # relay sockets; the cached snapshot keeps final ports/counters.
            await self.release_relay_session(record)

    async def switch_and_send_segment(
        self,
        record: DrillRecord,
        quic: QuicConnectionProtocol,
        index: int,
        payload: bytes,
        req: StartDrillRequest,
    ) -> Dict[str, Any]:
        assert self.http is not None
        record.phase = "switching_source_port"
        response = await self.http.post(
            self._relay_session_url(record, "switch"),
            json={
                "loss_rate": req.loss_rate,
                "drop_new_path": req.loss_rate >= 0.999999,
            },
        )
        response.raise_for_status()
        relay = response.json()
        self._cache_relay_snapshot(record, relay)
        switch = record.switch
        switch.state = "verifying"
        switch.old_port = relay.get("old_port")
        switch.new_port = relay.get("trial_port") or relay.get("new_port")
        switch.active_port = relay.get("active_port")
        switch.loss_rate = req.loss_rate
        switch.started_at = time.time()
        switch.resolved_at = None
        switch.detail = "已试走新源端口，等待服务端 QUIC PATH_RESPONSE 验证"
        record.add_event(
            "switch_started",
            f"转发器已改用新源端口 {switch.new_port}；旧端口 {switch.old_port} 保持打开",
            old_port=switch.old_port,
            new_port=switch.new_port,
            loss_rate=req.loss_rate,
        )

        attempt_task = asyncio.create_task(
            self.send_segment_once(record, quic, index, payload, attempt=1)
        )
        validation_task = asyncio.create_task(
            self.wait_for_validation(
                record,
                switch.new_port,
                req.validation_timeout_ms / 1000.0,
            )
        )

        try:
            validated = await validation_task
            if validated:
                switch.state = "success"
                switch.resolved_at = time.time()
                switch.detail = "服务端已通过 QUIC 路径挑战验证新端口"
                record.phase = "continuing_on_validated_path"
                record.add_event(
                    "switch_success",
                    f"服务端验证新对端端口 {switch.new_port} 成功，页面现在才显示切换成功",
                    new_port=switch.new_port,
                    actual_peer_port=switch.actual_peer_port,
                )
                try:
                    return await asyncio.wait_for(
                        asyncio.shield(attempt_task),
                        timeout=req.ack_timeout_ms / 1000.0,
                    )
                except Exception:
                    if not attempt_task.done():
                        attempt_task.cancel()
                    with contextlib.suppress(BaseException):
                        await attempt_task
                    record.add_event(
                        "trial_retry",
                        "路径已验证但首个分段应答超时，使用同一幂等键重试",
                        segment_index=index,
                    )
                    return await self.send_segment_with_retries(
                        record, quic, index, payload, max_attempts=3
                    )

            switch.state = "timeout_reverting"
            switch.detail = "等待服务端验证超时，正在退回旧端口"
            record.add_event(
                "switch_timeout",
                f"{req.validation_timeout_ms} ms 内未验证新端口 {switch.new_port}，退回 {switch.old_port}",
            )
            revert_response = await self.http.post(
                self._relay_session_url(record, "revert")
            )
            revert_response.raise_for_status()
            reverted = revert_response.json()
            self._cache_relay_snapshot(record, reverted)
            switch.active_port = reverted.get("active_port") or switch.old_port
            switch.state = "reverted"
            switch.resolved_at = time.time()
            switch.detail = "新路径未验证；已退回旧端口，并用原 QUIC 连接续传"
            record.phase = "continuing_on_old_path"

            # Prefer letting the existing QUIC stream recover on the old socket.
            try:
                return await asyncio.wait_for(asyncio.shield(attempt_task), timeout=2.5)
            except BaseException:
                if not attempt_task.done():
                    attempt_task.cancel()
                with contextlib.suppress(BaseException):
                    await attempt_task
                record.add_event(
                    "fallback_retry",
                    "旧端口已恢复；用同一分段键幂等重试，服务端不会重复落盘",
                    segment_index=index,
                )
                return await self.send_segment_with_retries(
                    record, quic, index, payload, max_attempts=3
                )
        finally:
            if not validation_task.done():
                validation_task.cancel()
                with contextlib.suppress(BaseException):
                    await validation_task
            if not attempt_task.done():
                # If we return via an unexpected exception, do not leave a stray task.
                attempt_task.cancel()
                with contextlib.suppress(BaseException):
                    await attempt_task

    async def wait_for_validation(
        self, record: DrillRecord, target_port: Optional[int], timeout: float
    ) -> bool:
        assert self.http is not None
        if target_port is None:
            return False
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                response = await self.http.get(
                    f"{SERVER_STATUS_URL}/drills/{record.drill_id}", timeout=1.0
                )
                if response.status_code == 200:
                    data = response.json()
                    peer = data.get("peer") or {}
                    record.switch.actual_peer_port = peer.get("actual_peer_port")
                    validated_ports = peer.get("validated_ports") or []
                    if int(target_port) in [int(port) for port in validated_ports]:
                        record.switch.active_port = peer.get("active_peer_port")
                        record.switch.actual_peer_port = peer.get("active_peer_port")
                        return True
            except Exception:
                pass
            await asyncio.sleep(0.1)
        return False

    async def wait_server_complete(self, drill_id: str, timeout: float) -> Dict[str, Any]:
        assert self.http is not None
        deadline = time.monotonic() + timeout
        last: Dict[str, Any] = {}
        while time.monotonic() < deadline:
            response = await self.http.get(f"{SERVER_STATUS_URL}/drills/{drill_id}")
            response.raise_for_status()
            last = response.json()
            if last.get("complete"):
                peer = last.get("peer") or {}
                if peer.get("active_peer_port") is not None:
                    self.records[drill_id].switch.actual_peer_port = peer.get(
                        "active_peer_port"
                    )
                return last
            await asyncio.sleep(0.15)
        return last

    async def send_segment_with_retries(
        self,
        record: DrillRecord,
        quic: QuicConnectionProtocol,
        index: int,
        payload: bytes,
        *,
        max_attempts: int,
    ) -> Dict[str, Any]:
        last_error: Optional[BaseException] = None
        for attempt in range(1, max_attempts + 1):
            try:
                return await self.send_segment_once(
                    record, quic, index, payload, attempt=attempt
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                last_error = exc
                segment = record.segments[index]
                segment["status"] = "retrying"
                segment["last_error"] = f"{type(exc).__name__}: {exc}"
                record.add_event(
                    "segment_retry",
                    f"段 {index} 第 {attempt} 次尝试未确认：{type(exc).__name__}",
                    segment_index=index,
                    attempt=attempt,
                )
                if attempt < max_attempts:
                    await asyncio.sleep(min(0.25 * attempt, 1.0))
        assert last_error is not None
        raise last_error

    async def send_segment_once(
        self,
        record: DrillRecord,
        quic: QuicConnectionProtocol,
        index: int,
        payload: bytes,
        *,
        attempt: int,
    ) -> Dict[str, Any]:
        segment = record.segments[index]
        segment["status"] = "sending"
        segment["attempts"] = int(segment.get("attempts", 0)) + 1
        segment["started_at"] = time.time()

        reader, writer = await quic.create_stream()
        stream_id = writer.get_extra_info("stream_id")
        segment["stream_id"] = stream_id
        header = {
            "type": "segment",
            "drill_id": record.drill_id,
            "segment_key": segment["segment_key"],
            "index": index,
            "size": len(payload),
            "offset": segment["offset"],
            "sha256": segment["sha256"],
            "attempt": attempt,
        }

        try:
            writer.write(encode_header(header))
            # Chunking keeps the event loop responsive and mirrors a real upload.
            chunk_size = 16 * 1024
            for offset in range(0, len(payload), chunk_size):
                writer.write(payload[offset : offset + chunk_size])
                # A zero sleep yields to QUIC timers and the UI polling loop.
                await asyncio.sleep(0)
            writer.write_eof()
            await writer.drain()

            raw_ack = await asyncio.wait_for(reader.read(), timeout=8.0)
            if not raw_ack:
                raise IOError("server closed stream without an ACK")
            ack = json.loads(raw_ack.decode("utf-8"))
            if not ack.get("ok"):
                raise IOError(f"server rejected segment: {ack}")

            connection_id = ack.get("connection_id")
            if connection_id:
                if record.quic_connection_id is None:
                    record.quic_connection_id = connection_id
                elif record.quic_connection_id != connection_id:
                    raise RuntimeError(
                        "QUIC connection identity changed during drill: "
                        f"{record.quic_connection_id} -> {connection_id}"
                    )
            segment["status"] = "acknowledged"
            segment["acknowledged_at"] = time.time()
            segment["duplicate_ack"] = bool(ack.get("duplicate"))
            segment["last_ack"] = {
                key: ack.get(key)
                for key in (
                    "duplicate",
                    "storage_write_performed",
                    "unique_bytes",
                    "storage_write_syscalls",
                    "received_segment_count",
                )
            }
            return ack
        except BaseException:
            # Cancel this QUIC stream before an idempotent retry. Reset is sent
            # through whatever relay path is currently active.
            if stream_id is not None:
                with contextlib.suppress(Exception):
                    quic._quic.reset_stream(  # noqa: SLF001
                        stream_id, int(QuicErrorCode.APPLICATION_ERROR)
                    )
                    quic.transmit()
            raise

    def apply_ack(self, record: DrillRecord, index: int, ack: Dict[str, Any]) -> None:
        segment = record.segments[index]
        segment["status"] = "acknowledged"
        segment["ack"] = ack
        if ack.get("duplicate"):
            segment["duplicate_ack"] = True
        if ack.get("connection_id") and not record.quic_connection_id:
            record.quic_connection_id = ack["connection_id"]


manager = DrillManager()

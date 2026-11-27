from __future__ import annotations

import asyncio
import os
import random
import re
import socket
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, Dict, Optional, Tuple

import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field


HTTP_HOST = os.getenv("HTTP_HOST", "0.0.0.0")
HTTP_PORT = int(os.getenv("HTTP_PORT", "8082"))
INGRESS_HOST = os.getenv("RELAY_INGRESS_HOST", "0.0.0.0")
INGRESS_PORT = int(os.getenv("RELAY_INGRESS_PORT", "8443"))
UPSTREAM_HOST = os.getenv("UPSTREAM_HOST", "127.0.0.1")
UPSTREAM_PORT = int(os.getenv("UPSTREAM_PORT", "4433"))

# Built-in session that keeps the legacy single-tenant endpoints usable.
DEFAULT_SESSION_ID = "default"
SESSION_ID_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")


class SwitchRequest(BaseModel):
    loss_rate: float = Field(default=0.0, ge=0.0, le=1.0)
    drop_new_path: bool = False


class CreateSessionRequest(BaseModel):
    session_id: str = Field(min_length=1, max_length=128)


@dataclass
class Egress:
    egress_id: str
    transport: asyncio.DatagramTransport
    bound_port: int
    created_at: float
    packets_sent: int = 0
    packets_received: int = 0
    send_errors: int = 0

    def snapshot(self) -> Dict[str, Any]:
        return {
            "egress_id": self.egress_id,
            "bound_port": self.bound_port,
            "created_at": self.created_at,
            "packets_sent": self.packets_sent,
            "packets_received": self.packets_received,
            "send_errors": self.send_errors,
        }


class RelaySession:
    """One drill's isolated forwarding table.

    Every session owns its client-facing ingress socket, its own ``old`` and
    ``trial`` server-facing egress sockets, its own impairment rules and its
    own drop/packet counters. Concurrent drills therefore cannot observe or
    alter each other's paths.
    """

    def __init__(
        self,
        session_id: str,
        server_addr: Tuple[str, int],
        *,
        ingress_host: str = INGRESS_HOST,
    ) -> None:
        self.session_id = session_id
        self.ingress_host = ingress_host
        self.server_addr: Tuple[str, int] = server_addr
        self.ingress_transport: Optional[asyncio.DatagramTransport] = None
        self.ingress_protocol: Optional["IngressProtocol"] = None
        # 0 means "not bound yet"; the actual port is read back after binding.
        self.ingress_port: int = 0
        self.client_addr: Optional[tuple[Any, ...]] = None
        self.egresses: Dict[str, Egress] = {}
        self.active_egress_id = "old"
        self.loss_rate = 0.0
        self.drop_new_path = False
        self.created_at = time.time()
        self.released = False
        self.reset_count = 0
        self.ingress_packets = 0
        self.dropped_c2s = 0
        self.dropped_s2c = 0
        self.events: list[Dict[str, Any]] = []

    def event(self, kind: str, message: str, **extra: Any) -> None:
        item = {"ts": time.time(), "kind": kind, "message": message}
        item.update(extra)
        self.events.append(item)
        self.events[:] = self.events[-200:]

    async def start(self, bind_port: int = 0) -> None:
        loop = asyncio.get_running_loop()
        transport, protocol = await loop.create_datagram_endpoint(
            lambda: IngressProtocol(self),
            local_addr=(self.ingress_host, bind_port),
        )
        self.ingress_transport = transport
        self.ingress_protocol = protocol
        sock = transport.get_extra_info("socket")
        if sock is not None:
            self.ingress_port = int(sock.getsockname()[1])
        await self.create_egress("old")
        self.event(
            "session_started",
            f"本场独立 UDP 入口监听 {self.ingress_host}:{self.ingress_port}，"
            f"上游 {self.server_addr[0]}:{self.server_addr[1]}",
        )

    async def create_egress(self, egress_id: str) -> Egress:
        old = self.egresses.pop(egress_id, None)
        if old is not None:
            old.transport.close()
        loop = asyncio.get_running_loop()
        transport, _protocol = await loop.create_datagram_endpoint(
            lambda: EgressProtocol(self, egress_id),
            local_addr=("0.0.0.0", 0),
        )
        sock = transport.get_extra_info("socket")
        bound_port = int(sock.getsockname()[1]) if sock is not None else 0
        egress = Egress(
            egress_id=egress_id,
            transport=transport,
            bound_port=bound_port,
            created_at=time.time(),
        )
        self.egresses[egress_id] = egress
        return egress

    async def reset(self, server_addr: Optional[Tuple[str, int]] = None) -> Dict[str, Any]:
        for egress in list(self.egresses.values()):
            egress.transport.close()
        self.egresses.clear()
        self.client_addr = None
        self.active_egress_id = "old"
        self.loss_rate = 0.0
        self.drop_new_path = False
        self.ingress_packets = 0
        self.dropped_c2s = 0
        self.dropped_s2c = 0
        self.reset_count += 1
        if server_addr is not None:
            self.server_addr = server_addr
        await self.create_egress("old")
        self.event(
            "reset",
            "已重置本场转发器并重新绑定旧端口组，关闭试切端口",
            active_port=self.active_port,
        )
        return self.snapshot()

    def close_transports(self) -> None:
        for egress in list(self.egresses.values()):
            egress.transport.close()
        self.egresses.clear()
        if self.ingress_transport is not None:
            self.ingress_transport.close()
            self.ingress_transport = None

    @property
    def active_port(self) -> Optional[int]:
        egress = self.egresses.get(self.active_egress_id)
        return egress.bound_port if egress else None

    @property
    def old_port(self) -> Optional[int]:
        egress = self.egresses.get("old")
        return egress.bound_port if egress else None

    @property
    def trial_port(self) -> Optional[int]:
        egress = self.egresses.get("trial")
        return egress.bound_port if egress else None

    def should_drop_trial_packet(self) -> bool:
        if self.drop_new_path:
            return True
        return self.loss_rate > 0 and random.random() < self.loss_rate

    async def switch(self, req: SwitchRequest) -> Dict[str, Any]:
        old_port_before = self.old_port
        trial = await self.create_egress("trial")
        self.loss_rate = req.loss_rate
        self.drop_new_path = req.drop_new_path or req.loss_rate >= 0.999999
        self.active_egress_id = "trial"
        self.event(
            "switched",
            f"后续上行改走本场新源端口 {trial.bound_port}；旧端口 {old_port_before} 保留",
            old_port=old_port_before,
            new_port=trial.bound_port,
            loss_rate=self.loss_rate,
            drop_new_path=self.drop_new_path,
        )
        return self.snapshot()

    def revert(self) -> Dict[str, Any]:
        if "old" not in self.egresses:
            raise RuntimeError("old egress socket is no longer available")
        self.active_egress_id = "old"
        self.event(
            "reverted",
            f"新路径未通过验证，已退回本场旧源端口 {self.old_port}；试切端口仍暂时保留用于观察",
            old_port=self.old_port,
            trial_port=self.trial_port,
        )
        return self.snapshot()

    def snapshot(self) -> Dict[str, Any]:
        return {
            "service": "udp-relay",
            "session_id": self.session_id,
            "released": self.released,
            "ingress_host": self.ingress_host,
            "ingress_port": self.ingress_port,
            "upstream": list(self.server_addr),
            "client_addr": list(self.client_addr) if self.client_addr else None,
            "active_egress_id": self.active_egress_id,
            "active_source_port": self.active_port,
            "old_source_port": self.old_port,
            "trial_source_port": self.trial_port,
            # Convenience aliases used by the UI / orchestrator / e2e checks.
            "old_port": self.old_port,
            "new_port": self.trial_port,
            "trial_port": self.trial_port,
            "active_port": self.active_port,
            "loss_rate": self.loss_rate,
            "drop_new_path": self.drop_new_path,
            "ingress_packets": self.ingress_packets,
            "dropped_c2s": self.dropped_c2s,
            "dropped_s2c": self.dropped_s2c,
            "reset_count": self.reset_count,
            "egresses": {key: value.snapshot() for key, value in self.egresses.items()},
            "events": self.events[-100:],
        }


class RelayRegistry:
    """Holds all isolated drill sessions plus the legacy default session."""

    def __init__(self) -> None:
        self.sessions: Dict[str, RelaySession] = {}
        self.server_addr: Optional[Tuple[str, int]] = None
        self.started_at = time.time()

    async def resolve_server(self) -> Tuple[str, int]:
        loop = asyncio.get_running_loop()
        infos = await loop.getaddrinfo(
            UPSTREAM_HOST,
            UPSTREAM_PORT,
            family=socket.AF_INET,
            type=socket.SOCK_DGRAM,
        )
        if not infos:
            raise RuntimeError(f"could not resolve QUIC server {UPSTREAM_HOST}")
        sockaddr = infos[0][4]
        return str(sockaddr[0]), int(sockaddr[1])

    async def start(self) -> None:
        self.server_addr = await self.resolve_server()
        # Legacy single-tenant ingress on the fixed well-known port.
        default = RelaySession(DEFAULT_SESSION_ID, self.server_addr)
        await default.start(bind_port=INGRESS_PORT)
        self.sessions[DEFAULT_SESSION_ID] = default

    def get(self, session_id: str) -> RelaySession:
        try:
            return self.sessions[session_id]
        except KeyError:
            raise HTTPException(status_code=404, detail=f"unknown relay session: {session_id}")

    async def create_session(self, session_id: str) -> RelaySession:
        if not SESSION_ID_RE.fullmatch(session_id):
            raise HTTPException(status_code=400, detail="invalid session_id")
        existing = self.sessions.get(session_id)
        if existing is not None:
            # Idempotent arm: a repeated create for the same drill starts clean.
            server_addr = await self.resolve_server()
            await existing.reset(server_addr=server_addr)
            return existing
        assert self.server_addr is not None
        server_addr = await self.resolve_server()
        session = RelaySession(session_id, server_addr)
        # Ephemeral ingress port: two parallel drills can never collide on the
        # client-facing socket either, and the orchestrator reads the real port.
        await session.start(bind_port=0)
        self.sessions[session_id] = session
        return session

    async def reset_session(self, session_id: str) -> RelaySession:
        session = self.get(session_id)
        server_addr = await self.resolve_server()
        await session.reset(server_addr=server_addr)
        return session

    def release_session(self, session_id: str) -> Dict[str, Any]:
        session = self.get(session_id)
        snapshot = session.snapshot()
        snapshot["released"] = True
        session.released = True
        session.close_transports()
        # Drill sessions are dropped; the built-in default stays available for
        # the legacy unversioned endpoints.
        if session_id != DEFAULT_SESSION_ID:
            self.sessions.pop(session_id, None)
        return snapshot

    def list_sessions(self) -> Dict[str, Any]:
        return {
            "service": "udp-relay",
            "session_count": len(self.sessions),
            "sessions": [
                {
                    "session_id": session.session_id,
                    "ingress_port": session.ingress_port,
                    "active_port": session.active_port,
                    "old_port": session.old_port,
                    "trial_port": session.trial_port,
                    "loss_rate": session.loss_rate,
                    "drop_new_path": session.drop_new_path,
                    "dropped_c2s": session.dropped_c2s,
                    "dropped_s2c": session.dropped_s2c,
                    "ingress_packets": session.ingress_packets,
                    "released": session.released,
                }
                for session in self.sessions.values()
            ],
        }

    async def shutdown(self) -> None:
        for session in list(self.sessions.values()):
            session.close_transports()
        self.sessions.clear()


class IngressProtocol(asyncio.DatagramProtocol):
    def __init__(self, session: RelaySession) -> None:
        self.session = session

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.session.ingress_transport = transport  # type: ignore[assignment]

    def datagram_received(self, data: bytes, addr: tuple[Any, ...]) -> None:
        session = self.session
        session.ingress_packets += 1
        # Only this session's socket ever delivers here, so learning its client
        # address cannot redirect another drill's return traffic.
        session.client_addr = addr
        egress = session.egresses.get(session.active_egress_id)
        if egress is None or session.server_addr is None:
            return

        if session.active_egress_id == "trial" and session.should_drop_trial_packet():
            session.dropped_c2s += 1
            return

        try:
            egress.transport.sendto(data, session.server_addr)
            egress.packets_sent += 1
        except Exception:
            egress.send_errors += 1


class EgressProtocol(asyncio.DatagramProtocol):
    def __init__(self, session: RelaySession, egress_id: str) -> None:
        self.session = session
        self.egress_id = egress_id

    def datagram_received(self, data: bytes, addr: tuple[Any, ...]) -> None:
        session = self.session
        egress = session.egresses.get(self.egress_id)
        if egress is not None:
            egress.packets_received += 1

        # Apply the configured impairment to return traffic on the trial path.
        if self.egress_id == "trial" and session.should_drop_trial_packet():
            session.dropped_s2c += 1
            return

        if session.ingress_transport is not None and session.client_addr is not None:
            session.ingress_transport.sendto(data, session.client_addr)


registry = RelayRegistry()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await registry.start()
    yield
    await registry.shutdown()


app = FastAPI(title="QUIC UDP source-port relay (multi-drill sessions)", lifespan=lifespan)


@app.get("/health")
async def health() -> Dict[str, Any]:
    default = registry.sessions.get(DEFAULT_SESSION_ID)
    return {
        "ok": True,
        "service": "udp-relay",
        "ingress_port": default.ingress_port if default else INGRESS_PORT,
        "active_sessions": len(registry.sessions),
    }


@app.get("/relay/sessions")
async def list_sessions() -> Dict[str, Any]:
    return registry.list_sessions()


@app.post("/relay/sessions")
async def create_session(req: CreateSessionRequest) -> Dict[str, Any]:
    session = await registry.create_session(req.session_id)
    return session.snapshot()


@app.get("/relay/sessions/{session_id}/state")
async def get_session_state(session_id: str) -> Dict[str, Any]:
    return registry.get(session_id).snapshot()


@app.post("/relay/sessions/{session_id}/reset")
async def reset_session(session_id: str) -> Dict[str, Any]:
    session = await registry.reset_session(session_id)
    return session.snapshot()


@app.post("/relay/sessions/{session_id}/switch")
async def switch_session(session_id: str, req: SwitchRequest) -> Dict[str, Any]:
    session = registry.get(session_id)
    return await session.switch(req)


@app.post("/relay/sessions/{session_id}/revert")
async def revert_session(session_id: str) -> Dict[str, Any]:
    return registry.get(session_id).revert()


@app.delete("/relay/sessions/{session_id}")
async def release_session(session_id: str) -> Dict[str, Any]:
    return registry.release_session(session_id)


# ---------------------------------------------------------------------------
# Legacy single-tenant endpoints, bound to the built-in default session.
# These preserve backwards compatibility for manual curls / older scripts.
# ---------------------------------------------------------------------------


@app.get("/relay/state")
async def get_state(
    session_id: Optional[str] = None, drill_id: Optional[str] = None
) -> Dict[str, Any]:
    # With no selector this is the legacy default-session view; ?drill_id=...
    # returns that drill's isolated session for convenient in-network inspection.
    selected = session_id or drill_id or DEFAULT_SESSION_ID
    return registry.get(selected).snapshot()


@app.post("/relay/reset")
async def reset() -> Dict[str, Any]:
    session = await registry.reset_session(DEFAULT_SESSION_ID)
    return session.snapshot()


@app.post("/relay/switch")
async def switch(req: SwitchRequest) -> Dict[str, Any]:
    session = registry.get(DEFAULT_SESSION_ID)
    return await session.switch(req)


@app.post("/relay/revert")
async def revert() -> Dict[str, Any]:
    return registry.get(DEFAULT_SESSION_ID).revert()


if __name__ == "__main__":
    uvicorn.run("app.relay:app", host=HTTP_HOST, port=HTTP_PORT, log_level="info")

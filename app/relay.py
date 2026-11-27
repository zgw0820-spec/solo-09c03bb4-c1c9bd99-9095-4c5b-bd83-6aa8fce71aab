from __future__ import annotations

import asyncio
import os
import random
import socket
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, Dict, Optional, Tuple

import uvicorn
from fastapi import FastAPI
from pydantic import BaseModel, Field


HTTP_HOST = os.getenv("HTTP_HOST", "0.0.0.0")
HTTP_PORT = int(os.getenv("HTTP_PORT", "8082"))
INGRESS_HOST = os.getenv("RELAY_INGRESS_HOST", "0.0.0.0")
INGRESS_PORT = int(os.getenv("RELAY_INGRESS_PORT", "8443"))
UPSTREAM_HOST = os.getenv("UPSTREAM_HOST", "127.0.0.1")
UPSTREAM_PORT = int(os.getenv("UPSTREAM_PORT", "4433"))


class SwitchRequest(BaseModel):
    loss_rate: float = Field(default=0.0, ge=0.0, le=1.0)
    drop_new_path: bool = False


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


class RelayState:
    def __init__(self) -> None:
        self.ingress_transport: Optional[asyncio.DatagramTransport] = None
        self.ingress_protocol: Optional["IngressProtocol"] = None
        self.ingress_port = INGRESS_PORT
        self.server_addr: Optional[Tuple[str, int]] = None
        self.client_addr: Optional[tuple[Any, ...]] = None
        self.egresses: Dict[str, Egress] = {}
        self.active_egress_id = "old"
        self.loss_rate = 0.0
        self.drop_new_path = False
        self.started_at = time.time()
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
        loop = asyncio.get_running_loop()
        transport, protocol = await loop.create_datagram_endpoint(
            lambda: IngressProtocol(self),
            local_addr=(INGRESS_HOST, INGRESS_PORT),
        )
        self.ingress_transport = transport
        self.ingress_protocol = protocol
        socket = transport.get_extra_info("socket")
        if socket is not None:
            self.ingress_port = int(socket.getsockname()[1])
        await self.create_egress("old")
        self.event(
            "relay_started",
            f"UDP 转发器监听 {INGRESS_HOST}:{self.ingress_port}，上游 {self.server_addr}",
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

    async def reset(self) -> Dict[str, Any]:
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
        # Re-resolve so compose/DNS changes are tolerated.
        self.server_addr = await self.resolve_server()
        await self.create_egress("old")
        self.event("reset", "已保留并重新绑定旧端口组，关闭试切端口", active_port=self.active_port)
        return self.snapshot()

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
            f"后续上行改走新源端口 {trial.bound_port}；旧端口 {old_port_before} 保留",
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
            f"新路径未通过验证，已退回旧源端口 {self.old_port}；试切端口仍暂时保留用于观察",
            old_port=self.old_port,
            trial_port=self.trial_port,
        )
        return self.snapshot()

    def snapshot(self) -> Dict[str, Any]:
        return {
            "service": "udp-relay",
            "ingress_host": INGRESS_HOST,
            "ingress_port": self.ingress_port,
            "upstream": list(self.server_addr) if self.server_addr else None,
            "client_addr": list(self.client_addr) if self.client_addr else None,
            "active_egress_id": self.active_egress_id,
            "active_source_port": self.active_port,
            "old_source_port": self.old_port,
            "trial_source_port": self.trial_port,
            # Convenience aliases used by the UI.
            "old_port": self.old_port,
            "new_port": self.trial_port,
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


class IngressProtocol(asyncio.DatagramProtocol):
    def __init__(self, state: RelayState) -> None:
        self.state = state

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.state.ingress_transport = transport  # type: ignore[assignment]

    def datagram_received(self, data: bytes, addr: tuple[Any, ...]) -> None:
        state = self.state
        state.ingress_packets += 1
        state.client_addr = addr
        egress = state.egresses.get(state.active_egress_id)
        if egress is None or state.server_addr is None:
            return

        if state.active_egress_id == "trial" and state.should_drop_trial_packet():
            state.dropped_c2s += 1
            return

        try:
            egress.transport.sendto(data, state.server_addr)
            egress.packets_sent += 1
        except Exception:
            egress.send_errors += 1


class EgressProtocol(asyncio.DatagramProtocol):
    def __init__(self, state: RelayState, egress_id: str) -> None:
        self.state = state
        self.egress_id = egress_id

    def datagram_received(self, data: bytes, addr: tuple[Any, ...]) -> None:
        state = self.state
        egress = state.egresses.get(self.egress_id)
        if egress is not None:
            egress.packets_received += 1

        # Apply the configured impairment to return traffic on the trial path.
        if self.egress_id == "trial" and state.should_drop_trial_packet():
            state.dropped_s2c += 1
            return

        if state.ingress_transport is not None and state.client_addr is not None:
            state.ingress_transport.sendto(data, state.client_addr)


relay_state = RelayState()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await relay_state.start()
    yield
    for egress in list(relay_state.egresses.values()):
        egress.transport.close()
    if relay_state.ingress_transport is not None:
        relay_state.ingress_transport.close()


app = FastAPI(title="QUIC UDP source-port relay", lifespan=lifespan)


@app.get("/health")
async def health() -> Dict[str, Any]:
    return {"ok": True, "service": "udp-relay", "ingress_port": relay_state.ingress_port}


@app.get("/relay/state")
async def get_state() -> Dict[str, Any]:
    return relay_state.snapshot()


@app.post("/relay/reset")
async def reset() -> Dict[str, Any]:
    return await relay_state.reset()


@app.post("/relay/switch")
async def switch(req: SwitchRequest) -> Dict[str, Any]:
    return await relay_state.switch(req)


@app.post("/relay/revert")
async def revert() -> Dict[str, Any]:
    return relay_state.revert()


if __name__ == "__main__":
    uvicorn.run("app.relay:app", host=HTTP_HOST, port=HTTP_PORT, log_level="info")

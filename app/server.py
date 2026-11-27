from __future__ import annotations

import asyncio
import functools
import hashlib
import json
import os
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Optional

import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from aioquic.asyncio import QuicConnectionProtocol, serve
from aioquic.quic.configuration import QuicConfiguration

from .cert_utils import ensure_self_signed_cert
from .framing import ALPN_PROTOCOL, read_frame


DATA_DIR = Path(os.getenv("DATA_DIR", "./data"))
QUIC_HOST = os.getenv("QUIC_HOST", "0.0.0.0")
QUIC_PORT = int(os.getenv("QUIC_PORT", "4433"))
HTTP_HOST = os.getenv("HTTP_HOST", "0.0.0.0")
HTTP_PORT = int(os.getenv("HTTP_PORT", "8081"))


class DrillInitRequest(BaseModel):
    drill_id: str = Field(min_length=1, max_length=128)
    segment_count: int = Field(ge=1, le=10000)
    segment_size: int = Field(ge=0, le=64 * 1024 * 1024)
    total_bytes: int = Field(ge=0)
    expected_sha256: Optional[str] = None
    label: Optional[str] = None


@dataclass
class SegmentRecord:
    index: int
    segment_key: str
    size: int
    offset: int
    sha256: str
    received_at: float
    stream_id: Optional[int]
    connection_id: Optional[str]
    storage_write_performed: bool = True
    storage_write_bytes: int = 0
    duplicate_count: int = 0
    duplicate_stream_ids: list[int] = field(default_factory=list)

    def snapshot(self) -> Dict[str, Any]:
        return {
            "index": self.index,
            "segment_key": self.segment_key,
            "size": self.size,
            "offset": self.offset,
            "sha256": self.sha256,
            "received_at": self.received_at,
            "stream_id": self.stream_id,
            "connection_id": self.connection_id,
            "storage_write_performed": self.storage_write_performed,
            "storage_write_bytes": self.storage_write_bytes,
            "duplicate_count": self.duplicate_count,
            "duplicate_stream_ids": self.duplicate_stream_ids,
        }


class DrillState:
    def __init__(self, req: DrillInitRequest, upload_path: Path) -> None:
        self.drill_id = req.drill_id
        self.segment_count = req.segment_count
        self.segment_size = req.segment_size
        self.total_bytes = req.total_bytes
        self.expected_sha256 = req.expected_sha256
        self.label = req.label
        self.upload_path = upload_path
        self.created_at = time.time()
        self.completed_at: Optional[float] = None
        self.status = "initialized"
        self.connection_id: Optional[str] = None
        self.segments: Dict[int, SegmentRecord] = {}
        self.unique_bytes = 0
        self.duplicate_received = 0
        self.duplicate_bytes = 0
        self.storage_write_syscalls = 0
        self.final_sha256: Optional[str] = None
        self.sha256_matches_expected: Optional[bool] = None
        self.events: list[Dict[str, Any]] = []
        self.lock = asyncio.Lock()
        self.event("drill_initialized", f"期望 {req.segment_count} 段 / {req.total_bytes} 字节")

    def event(self, kind: str, message: str, **extra: Any) -> None:
        item = {
            "ts": time.time(),
            "kind": kind,
            "message": message,
        }
        item.update(extra)
        self.events.append(item)

    def snapshot(self) -> Dict[str, Any]:
        complete = len(self.segments) == self.segment_count
        return {
            "drill_id": self.drill_id,
            "label": self.label,
            "status": "complete" if complete else self.status,
            "created_at": self.created_at,
            "completed_at": self.completed_at,
            "segment_count": self.segment_count,
            "received_segment_count": len(self.segments),
            "unique_segment_count": len(self.segments),
            "total_bytes": self.total_bytes,
            "unique_bytes": self.unique_bytes,
            "received_bytes": self.unique_bytes + self.duplicate_bytes,
            "duplicate_received": self.duplicate_received,
            "duplicate_bytes": self.duplicate_bytes,
            "storage_write_syscalls": self.storage_write_syscalls,
            "expected_sha256": self.expected_sha256,
            "final_sha256": self.final_sha256,
            "sha256_matches_expected": self.sha256_matches_expected,
            "connection_id": self.connection_id,
            "complete": complete,
            "segments": [self.segments[i].snapshot() for i in sorted(self.segments)],
            "events": self.events[-100:],
            "upload_path": str(self.upload_path),
        }


class ConnectionObservation:
    """Server-side view of the UDP source address for one QUIC connection."""

    def __init__(self, connection_id: str) -> None:
        self.connection_id = connection_id
        self.first_seen = time.time()
        self.last_seen = self.first_seen
        self.last_peer_ip: Optional[str] = None
        self.last_peer_port: Optional[int] = None
        self.active_peer_ip: Optional[str] = None
        self.active_peer_port: Optional[int] = None
        self.active_path_validated = True
        self.observed_ports: list[Dict[str, Any]] = []
        self.validated_ports: set[int] = set()
        self.paths: list[Dict[str, Any]] = []
        self.events: list[Dict[str, Any]] = []

    def update(self, quic: QuicConnectionProtocol, addr: tuple[Any, ...]) -> None:
        now = time.time()
        ip = str(addr[0])
        port = int(addr[1])
        self.last_seen = now
        self.last_peer_ip = ip
        self.last_peer_port = port

        if not any(item["port"] == port for item in self.observed_ports):
            self.observed_ports.append({"ip": ip, "port": port, "first_seen": now})
            self.events.append(
                {"ts": now, "kind": "peer_port_seen", "port": port, "ip": ip}
            )

        paths: list[Dict[str, Any]] = []
        try:
            network_paths = list(quic._network_paths)  # noqa: SLF001 - aioquic exposes no public observer
        except AttributeError:
            network_paths = []

        for network_path in network_paths:
            path_ip = str(network_path.addr[0])
            path_port = int(network_path.addr[1])
            validated = bool(network_path.is_validated)
            paths.append(
                {"ip": path_ip, "port": path_port, "validated": validated}
            )
            if validated and path_port not in self.validated_ports:
                self.validated_ports.add(path_port)
                self.events.append(
                    {
                        "ts": now,
                        "kind": "path_validated",
                        "port": path_port,
                        "ip": path_ip,
                    }
                )

        if paths:
            active = paths[0]
            self.active_peer_ip = active["ip"]
            self.active_peer_port = active["port"]
            self.active_path_validated = active["validated"]
        else:
            self.active_peer_ip = ip
            self.active_peer_port = port
            self.active_path_validated = True
        self.paths = paths[-10:]

    def snapshot(self) -> Dict[str, Any]:
        return {
            "connection_id": self.connection_id,
            "first_seen": self.first_seen,
            "last_seen": self.last_seen,
            "last_peer_ip": self.last_peer_ip,
            # This is the key demonstration field: the actual UDP peer port.
            "actual_peer_port": self.last_peer_port,
            "last_peer_port": self.last_peer_port,
            "active_peer_ip": self.active_peer_ip,
            "active_peer_port": self.active_peer_port,
            "active_path_validated": self.active_path_validated,
            "observed_ports": self.observed_ports,
            "validated_ports": sorted(self.validated_ports),
            "paths": self.paths,
            "events": self.events[-50:],
        }


class ServerState:
    def __init__(self, data_dir: Path) -> None:
        self.data_dir = data_dir
        self.uploads_dir = data_dir / "uploads"
        self.uploads_dir.mkdir(parents=True, exist_ok=True)
        self.drills: Dict[str, DrillState] = {}
        self.connections: Dict[str, ConnectionObservation] = {}
        self.background_tasks: set[asyncio.Task[None]] = set()

    def create_drill(self, req: DrillInitRequest) -> DrillState:
        if req.drill_id in self.drills:
            return self.drills[req.drill_id]
        drill_dir = self.uploads_dir / req.drill_id
        drill_dir.mkdir(parents=True, exist_ok=True)
        drill = DrillState(req, drill_dir / "upload.bin")
        self.drills[req.drill_id] = drill
        return drill

    def observe_quic(self, quic: Any, addr: tuple[Any, ...]) -> Optional[str]:
        try:
            connection_id = quic.original_destination_connection_id.hex()
        except Exception:
            return None
        observation = self.connections.get(connection_id)
        if observation is None:
            observation = ConnectionObservation(connection_id)
            self.connections[connection_id] = observation
        observation.update(quic, addr)
        return connection_id

    def observation_for_drill(
        self, drill: DrillState
    ) -> Optional[ConnectionObservation]:
        if drill.connection_id:
            return self.connections.get(drill.connection_id)
        return None

    async def receive_segment(
        self,
        header: Dict[str, Any],
        payload: bytes,
        *,
        stream_id: Optional[int],
        connection_id: Optional[str],
    ) -> Dict[str, Any]:
        drill_id = str(header.get("drill_id", ""))
        drill = self.drills.get(drill_id)
        if drill is None:
            raise KeyError(f"unknown drill_id: {drill_id}")

        index = int(header["index"])
        segment_key = str(header.get("segment_key") or f"{drill_id}:{index}")
        expected_sha = str(header.get("sha256", ""))
        actual_sha = hashlib.sha256(payload).hexdigest()
        if expected_sha and actual_sha != expected_sha:
            raise ValueError(
                f"checksum mismatch for segment {index}: {actual_sha} != {expected_sha}"
            )

        if connection_id:
            drill.connection_id = connection_id

        async with drill.lock:
            existing = drill.segments.get(index)
            if existing is not None:
                # Idempotent retry. Crucially, do not call pwrite() again.
                existing.duplicate_count += 1
                if stream_id is not None:
                    existing.duplicate_stream_ids.append(stream_id)
                drill.duplicate_received += 1
                drill.duplicate_bytes += len(payload)
                drill.event(
                    "duplicate_suppressed",
                    f"段 {index} 的重复投递已识别，跳过落盘",
                    segment_index=index,
                    stream_id=stream_id,
                    segment_key=segment_key,
                )
                return {
                    "ok": True,
                    "duplicate": True,
                    "storage_write_performed": False,
                    "drill_id": drill_id,
                    "index": index,
                    "segment_key": segment_key,
                    "received_segment_count": len(drill.segments),
                    "unique_bytes": drill.unique_bytes,
                    "duplicate_received": drill.duplicate_received,
                    "storage_write_syscalls": drill.storage_write_syscalls,
                    "connection_id": connection_id or drill.connection_id,
                    "sha256": actual_sha,
                }

            offset = int(header.get("offset", index * drill.segment_size))
            # One pwrite for this segment's first delivery. Duplicates never
            # reach this branch. fsync makes the verification meaningful.
            fd = os.open(drill.upload_path, os.O_CREAT | os.O_RDWR, 0o644)
            try:
                written = os.pwrite(fd, payload, offset)
                os.fsync(fd)
            finally:
                os.close(fd)

            drill.storage_write_syscalls += 1
            record = SegmentRecord(
                index=index,
                segment_key=segment_key,
                size=len(payload),
                offset=offset,
                sha256=actual_sha,
                received_at=time.time(),
                stream_id=stream_id,
                connection_id=connection_id,
                storage_write_bytes=written,
            )
            drill.segments[index] = record
            drill.unique_bytes += len(payload)
            drill.status = "uploading"
            drill.event(
                "segment_written",
                f"段 {index} 首次收齐并写入 {written} 字节",
                segment_index=index,
                stream_id=stream_id,
                offset=offset,
            )

            complete = len(drill.segments) == drill.segment_count
            if complete:
                drill.status = "hashing"
                digest = await asyncio.to_thread(self._hash_file, drill.upload_path)
                drill.final_sha256 = digest
                drill.sha256_matches_expected = (
                    digest == drill.expected_sha256
                    if drill.expected_sha256
                    else None
                )
                drill.status = "complete"
                drill.completed_at = time.time()
                drill.event(
                    "all_segments_received",
                    f"全部 {drill.segment_count} 段收齐，唯一字节数 {drill.unique_bytes}",
                    sha256=digest,
                    sha256_matches_expected=drill.sha256_matches_expected,
                )

            return {
                "ok": True,
                "duplicate": False,
                "storage_write_performed": True,
                "drill_id": drill_id,
                "index": index,
                "segment_key": segment_key,
                "received_segment_count": len(drill.segments),
                "unique_bytes": drill.unique_bytes,
                "duplicate_received": drill.duplicate_received,
                "storage_write_syscalls": drill.storage_write_syscalls,
                "complete": complete,
                "connection_id": connection_id or drill.connection_id,
                "sha256": actual_sha,
            }

    @staticmethod
    def _hash_file(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()


server_state = ServerState(DATA_DIR)


class ObservedQuicProtocol(QuicConnectionProtocol):
    def __init__(self, *args: Any, state: Optional[ServerState] = None, **kwargs: Any):
        super().__init__(*args, **kwargs)
        self.server_state = state

    def datagram_received(self, data: bytes, addr: tuple[Any, ...]) -> None:
        super().datagram_received(data, addr)
        if self.server_state is not None:
            self.server_state.observe_quic(self._quic, addr)


async def handle_upload_stream(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    state: ServerState,
) -> None:
    stream_id: Optional[int] = None
    connection_id: Optional[str] = None
    try:
        stream_id = writer.get_extra_info("stream_id")
        protocol = getattr(getattr(writer, "transport", None), "protocol", None)
        quic = getattr(protocol, "_quic", None)
        if quic is not None:
            try:
                connection_id = quic.original_destination_connection_id.hex()
            except Exception:
                connection_id = None

        header, payload = await read_frame(reader)
        ack = await state.receive_segment(
            header,
            payload,
            stream_id=stream_id,
            connection_id=connection_id,
        )
    except Exception as exc:
        ack = {
            "ok": False,
            "error_type": type(exc).__name__,
            "error": str(exc),
            "stream_id": stream_id,
            "connection_id": connection_id,
        }

    try:
        writer.write(json.dumps(ack, ensure_ascii=False).encode("utf-8"))
        writer.write_eof()
        await writer.drain()
    except Exception:
        # The client may have cancelled/timed out first; its retry is idempotent.
        pass


def stream_handler_factory(state: ServerState):
    def _spawn_handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.create_task(handle_upload_stream(reader, writer, state))
        state.background_tasks.add(task)
        task.add_done_callback(state.background_tasks.discard)

    return _spawn_handler


@asynccontextmanager
async def lifespan(app: FastAPI):
    cert_path, key_path = ensure_self_signed_cert(
        DATA_DIR / "certs" / "server.pem",
        DATA_DIR / "certs" / "server-key.pem",
    )
    configuration = QuicConfiguration(
        is_client=False,
        alpn_protocols=[ALPN_PROTOCOL],
        max_data=1024 * 1024 * 1024,
        max_stream_data=64 * 1024 * 1024,
    )
    configuration.load_cert_chain(cert_path, key_path)
    quic_server = await serve(
        QUIC_HOST,
        QUIC_PORT,
        configuration=configuration,
        create_protocol=functools.partial(ObservedQuicProtocol, state=server_state),
        stream_handler=stream_handler_factory(server_state),
    )
    app.state.quic_server = quic_server
    yield
    quic_server.close()


app = FastAPI(title="QUIC drill receiver", lifespan=lifespan)


@app.get("/health")
async def health() -> Dict[str, Any]:
    return {"ok": True, "service": "quic-server", "quic_port": QUIC_PORT}


@app.post("/drills")
async def create_drill(req: DrillInitRequest) -> Dict[str, Any]:
    drill = server_state.create_drill(req)
    return drill.snapshot()


@app.get("/drills")
async def list_drills() -> Dict[str, Any]:
    return {
        "drills": [
            {
                "drill_id": drill.drill_id,
                "status": drill.status,
                "complete": len(drill.segments) == drill.segment_count,
                "unique_bytes": drill.unique_bytes,
                "segment_count": drill.segment_count,
            }
            for drill in server_state.drills.values()
        ]
    }


@app.get("/drills/{drill_id}")
async def get_drill(drill_id: str) -> Dict[str, Any]:
    drill = server_state.drills.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail="drill not found")
    snapshot = drill.snapshot()
    observation = server_state.observation_for_drill(drill)
    snapshot["peer"] = observation.snapshot() if observation else None
    return snapshot


if __name__ == "__main__":
    uvicorn.run("app.server:app", host=HTTP_HOST, port=HTTP_PORT, log_level="info")

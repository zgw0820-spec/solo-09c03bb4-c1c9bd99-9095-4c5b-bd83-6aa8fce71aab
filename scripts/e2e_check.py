#!/usr/bin/env python3
"""Local end-to-end check for successful migration and timeout fallback.

This script starts the three FastAPI/aioquic processes on localhost ports,
exercises the public web API, and asserts the server-observed outcome.
Docker is not required for this local verification.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Dict

import httpx

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from aioquic.asyncio import connect as quic_connect  # noqa: E402
from aioquic.quic.configuration import QuicConfiguration  # noqa: E402

from app.framing import ALPN_PROTOCOL, encode_frame  # noqa: E402


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def free_udp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_health(url: str, timeout: float = 25.0) -> None:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            response = httpx.get(url, timeout=1.0)
            if response.status_code == 200 and response.json().get("ok"):
                return
        except Exception as exc:
            last = exc
        time.sleep(0.2)
    raise RuntimeError(f"health check failed: {url}: {last}")


def start_process(name: str, args: list[str], env: Dict[str, str], log_dir: Path):
    log_path = log_dir / f"{name}.log"
    log_file = log_path.open("wb")
    process = subprocess.Popen(
        [sys.executable, *args],
        cwd=ROOT,
        env=env,
        stdout=log_file,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    return process, log_file, log_path


def stop_process(process, log_file) -> None:
    if process.poll() is None:
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
    log_file.close()


def tail_log(path: Path, lines: int = 120) -> str:
    try:
        text = path.read_text(encoding="utf-8", errors="replace").splitlines()
        return "\n".join(text[-lines:])
    except Exception as exc:
        return f"<could not read log {path}: {exc}>"


def run_scenario(web_port: int, loss_rate: float, label: str) -> Dict[str, Any]:
    base = f"http://127.0.0.1:{web_port}"
    payload = {
        "segment_count": 4,
        "segment_size_kib": 16,
        "switch_after": 1,
        "segment_delay_ms": 120,
        "validation_timeout_ms": 2500,
        "ack_timeout_ms": 5000,
        "loss_rate": loss_rate,
        "label": label,
    }
    created = httpx.post(f"{base}/api/drills", json=payload, timeout=5).json()
    drill_id = created["drill_id"]
    deadline = time.monotonic() + 45
    last: Dict[str, Any] = {}
    while time.monotonic() < deadline:
        last = httpx.get(f"{base}/api/drills/{drill_id}", timeout=5).json()
        if last.get("status") in {"completed", "failed", "cancelled"}:
            return last
        time.sleep(0.2)
    raise AssertionError(f"scenario timed out: {json.dumps(last, ensure_ascii=False)[:4000]}")


def assert_common(drill: Dict[str, Any]) -> Dict[str, Any]:
    assert drill["status"] == "completed", drill.get("error") or json.dumps(drill, ensure_ascii=False)[:5000]
    server = drill.get("server") or {}
    peer = server.get("peer") or {}
    switch = drill.get("switch") or {}
    assert server.get("complete") is True, server
    assert server.get("unique_bytes") == drill["total_bytes"], (
        server.get("unique_bytes"),
        drill["total_bytes"],
    )
    assert server.get("storage_write_syscalls") == drill["segment_count"], server
    assert drill.get("quic_connection_id"), drill
    assert peer.get("connection_id") == drill["quic_connection_id"], peer
    assert drill.get("switch_result") == switch.get("state"), drill
    assert int(drill.get("actual_peer_port")) == int(peer.get("active_peer_port")), drill
    relay = drill.get("relay") or {}
    assert "old" in (relay.get("egresses") or {}), relay
    return {"server": server, "peer": peer, "switch": switch, "relay": relay}


async def duplicate_idempotency_check(quic_port: int, server_http: str) -> Dict[str, Any]:
    """Send the same segment key on two QUIC streams and require one write."""
    drill_id = "dup_" + uuid.uuid4().hex[:12]
    payload = (b"idempotent-segment-" * 300)[:4096]
    init = {
        "drill_id": drill_id,
        "segment_count": 1,
        "segment_size": len(payload),
        "total_bytes": len(payload),
    }
    response = httpx.post(f"{server_http}/drills", json=init, timeout=5)
    response.raise_for_status()

    configuration = QuicConfiguration(
        is_client=True,
        alpn_protocols=[ALPN_PROTOCOL],
        max_data=16 * 1024 * 1024,
        max_stream_data=16 * 1024 * 1024,
    )
    configuration.verify_mode = 0  # ssl.CERT_NONE
    configuration.server_name = "quic-nat-drill"

    async with quic_connect("127.0.0.1", quic_port, configuration=configuration) as quic:
        async def send_duplicate() -> Dict[str, Any]:
            reader, writer = await quic.create_stream()
            header = {
                "drill_id": drill_id,
                "segment_key": f"{drill_id}:0",
                "index": 0,
                "size": len(payload),
                "offset": 0,
                "sha256": __import__("hashlib").sha256(payload).hexdigest(),
            }
            writer.write(encode_frame(header, payload))
            writer.write_eof()
            await writer.drain()
            raw = await reader.read()
            return json.loads(raw.decode())

        first = await send_duplicate()
        second = await send_duplicate()

    state = httpx.get(f"{server_http}/drills/{drill_id}", timeout=5).json()
    assert first["ok"] and first["duplicate"] is False, first
    assert second["ok"] and second["duplicate"] is True, second
    assert second["storage_write_performed"] is False, second
    assert state["storage_write_syscalls"] == 1, state
    assert state["duplicate_received"] == 1, state
    assert state["unique_bytes"] == len(payload), state
    return {
        "drill_id": drill_id,
        "first_duplicate_flag": first["duplicate"],
        "second_duplicate_flag": second["duplicate"],
        "storage_write_syscalls": state["storage_write_syscalls"],
        "duplicate_received": state["duplicate_received"],
        "unique_bytes": state["unique_bytes"],
    }


def main() -> int:
    run_dir = Path(tempfile.mkdtemp(prefix="quic-drill-e2e-"))
    log_dir = run_dir / "logs"
    data_dir = run_dir / "data"
    log_dir.mkdir(parents=True)
    data_dir.mkdir(parents=True)

    web_http = free_port()
    server_http = free_port()
    relay_http = free_port()
    quic_udp = free_udp_port()
    relay_udp = free_udp_port()

    base_env = os.environ.copy()
    base_env.update(
        {
            "PYTHONPATH": str(ROOT),
            "PYTHONUNBUFFERED": "1",
            "DATA_DIR": str(data_dir),
        }
    )

    server_env = base_env.copy()
    server_env.update(
        {
            "HTTP_HOST": "127.0.0.1",
            "HTTP_PORT": str(server_http),
            "QUIC_HOST": "127.0.0.1",
            "QUIC_PORT": str(quic_udp),
        }
    )
    relay_env = base_env.copy()
    relay_env.update(
        {
            "HTTP_HOST": "127.0.0.1",
            "HTTP_PORT": str(relay_http),
            "RELAY_INGRESS_HOST": "127.0.0.1",
            "RELAY_INGRESS_PORT": str(relay_udp),
            "UPSTREAM_HOST": "127.0.0.1",
            "UPSTREAM_PORT": str(quic_udp),
        }
    )
    web_env = base_env.copy()
    web_env.update(
        {
            "HTTP_HOST": "127.0.0.1",
            "HTTP_PORT": str(web_http),
            "RELAY_CONTROL_URL": f"http://127.0.0.1:{relay_http}",
            "SERVER_STATUS_URL": f"http://127.0.0.1:{server_http}",
            "RELAY_QUIC_HOST": "127.0.0.1",
            "RELAY_QUIC_PORT": str(relay_udp),
        }
    )

    processes = []
    try:
        processes.append(
            start_process("server", ["-m", "app.server"], server_env, log_dir)
        )
        processes.append(start_process("relay", ["-m", "app.relay"], relay_env, log_dir))
        processes.append(start_process("web", ["-m", "app.web"], web_env, log_dir))

        wait_health(f"http://127.0.0.1:{server_http}/health")
        wait_health(f"http://127.0.0.1:{relay_http}/health")
        wait_health(f"http://127.0.0.1:{web_http}/api/health")
        index = httpx.get(f"http://127.0.0.1:{web_http}/", timeout=5)
        index.raise_for_status()
        assert "QUIC 换网续传演练台" in index.text
        static_js = httpx.get(f"http://127.0.0.1:{web_http}/static/app.js", timeout=5)
        static_js.raise_for_status()

        success = run_scenario(web_http, 0.0, "E2E 成功切换")
        info = assert_common(success)
        assert info["switch"]["state"] == "success", info["switch"]
        new_port = info["switch"]["new_port"]
        assert new_port is not None
        assert int(info["peer"]["active_peer_port"]) == int(new_port), info["peer"]
        assert int(new_port) in [int(p) for p in info["peer"]["validated_ports"]], info["peer"]
        assert int(info["relay"]["active_port"]) == int(new_port), info["relay"]
        assert info["relay"]["egresses"]["old"]["bound_port"] == int(info["switch"]["old_port"])

        fallback = run_scenario(web_http, 1.0, "E2E 超时退回")
        fallback_info = assert_common(fallback)
        assert fallback_info["switch"]["state"] == "reverted", fallback_info["switch"]
        old_port = fallback_info["switch"]["old_port"]
        assert old_port is not None
        assert int(fallback_info["peer"]["active_peer_port"]) == int(old_port), fallback_info["peer"]
        relay = fallback_info["relay"]
        assert int(relay.get("active_port")) == int(old_port), relay
        assert int(relay.get("dropped_c2s") or 0) > 0, relay

        duplicate = asyncio.run(
            duplicate_idempotency_check(quic_udp, f"http://127.0.0.1:{server_http}")
        )

        summary = {
            "run_dir": str(run_dir),
            "success": {
                "drill_id": success["drill_id"],
                "connection_id": success["quic_connection_id"],
                "old_port": info["switch"]["old_port"],
                "new_port": new_port,
                "actual_peer_port": info["peer"]["active_peer_port"],
                "unique_bytes": info["server"]["unique_bytes"],
                "storage_write_syscalls": info["server"]["storage_write_syscalls"],
                "duplicate_received": info["server"]["duplicate_received"],
            },
            "timeout_fallback": {
                "drill_id": fallback["drill_id"],
                "connection_id": fallback["quic_connection_id"],
                "old_port": old_port,
                "new_port": fallback_info["switch"]["new_port"],
                "actual_peer_port": fallback_info["peer"]["active_peer_port"],
                "unique_bytes": fallback_info["server"]["unique_bytes"],
                "storage_write_syscalls": fallback_info["server"]["storage_write_syscalls"],
                "duplicate_received": fallback_info["server"]["duplicate_received"],
                "dropped_c2s": relay.get("dropped_c2s"),
                "dropped_s2c": relay.get("dropped_s2c"),
            },
            "duplicate_idempotency": duplicate,
        }
        print("E2E_OK")
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return 0
    except Exception:
        print("E2E_FAIL", file=sys.stderr)
        for name in ("server", "relay", "web"):
            print(f"\n===== {name} log =====\n{tail_log(log_dir / f'{name}.log')}", file=sys.stderr)
        raise
    finally:
        for process, log_file, _path in processes:
            stop_process(process, log_file)


if __name__ == "__main__":
    raise SystemExit(main())

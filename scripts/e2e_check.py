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
from concurrent.futures import ThreadPoolExecutor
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


def _post_drill(web_base: str, payload: Dict[str, Any]) -> str:
    created = httpx.post(f"{web_base}/api/drills", json=payload, timeout=5)
    created.raise_for_status()
    return created.json()["drill_id"]


def _await_terminal_pair(
    web_base: str, id_ok: str, id_loss: str, timeout: float = 100.0
) -> tuple[Dict[str, Any], Dict[str, Any]]:
    deadline = time.monotonic() + timeout
    finals: Dict[str, Dict[str, Any]] = {}
    last: Dict[str, Any] = {}
    while time.monotonic() < deadline:
        for drill_id in (id_ok, id_loss):
            if drill_id in finals:
                continue
            last = httpx.get(f"{web_base}/api/drills/{drill_id}", timeout=5).json()
            if last.get("status") in {"completed", "failed", "cancelled"}:
                finals[drill_id] = last
        if len(finals) == 2:
            return finals[id_ok], finals[id_loss]
        time.sleep(0.2)
    raise AssertionError(
        "parallel pair timed out; finals="
        + json.dumps(
            {k: {"status": v.get("status"), "phase": v.get("phase"), "error": v.get("error")}
             for k, v in finals.items()},
            ensure_ascii=False,
        )
        + " last="
        + json.dumps(last, ensure_ascii=False)[:2000]
    )


def _await_released_detail(
    web_base: str, relay_base: str, drill_id: str, timeout: float = 8.0
) -> Dict[str, Any]:
    """Wait until the relay session is gone and the web detail is final."""
    deadline = time.monotonic() + timeout
    detail: Dict[str, Any] = {}
    relay_status = 0
    while time.monotonic() < deadline:
        relay_status = httpx.get(
            f"{relay_base}/relay/sessions/{drill_id}/state", timeout=3
        ).status_code
        detail = httpx.get(f"{web_base}/api/drills/{drill_id}", timeout=5).json()
        relay_view = detail.get("relay") or {}
        final_in_detail = detail.get("relay_released") or relay_view.get("released")
        if relay_status == 404 and final_in_detail:
            return detail
        time.sleep(0.1)
    raise AssertionError(
        f"session {drill_id} not released (relay_status={relay_status}, "
        f"detail_released={detail.get('relay_released')})"
    )


def parallel_isolation_check(web_port: int, relay_http_port: int) -> Dict[str, Any]:
    """Two windows at once: no-loss success + full-loss fallback, isolated."""
    web_base = f"http://127.0.0.1:{web_port}"
    relay_base = f"http://127.0.0.1:{relay_http_port}"

    common = {
        "segment_count": 8,
        "segment_size_kib": 32,
        "switch_after": 2,
        "segment_delay_ms": 120,
        "validation_timeout_ms": 3500,
        "ack_timeout_ms": 7000,
    }
    payload_ok = {**common, "loss_rate": 0.0, "label": "PARALLEL-window-A-no-loss"}
    payload_loss = {**common, "loss_rate": 1.0, "label": "PARALLEL-window-B-full-loss"}

    # Launch both POSTs concurrently, mimicking two browser windows clicking
    # their preset buttons at the same time.
    with ThreadPoolExecutor(max_workers=2) as pool:
        fut_ok = pool.submit(_post_drill, web_base, payload_ok)
        fut_loss = pool.submit(_post_drill, web_base, payload_loss)
        id_ok = fut_ok.result(timeout=10)
        id_loss = fut_loss.result(timeout=10)

    ok_drill, loss_drill = _await_terminal_pair(web_base, id_ok, id_loss)

    # Both uploads must finish on their own QUIC connection.
    ok_info = assert_common(ok_drill)
    loss_info = assert_common(loss_drill)
    assert ok_info["switch"]["state"] == "success", ok_info["switch"]
    assert loss_info["switch"]["state"] == "reverted", loss_info["switch"]

    # Server-side path validation criterion is still the source of truth.
    ok_new = int(ok_info["switch"]["new_port"])
    loss_old = int(loss_info["switch"]["old_port"])
    assert int(ok_info["peer"]["active_peer_port"]) == ok_new, ok_info["peer"]
    assert ok_new in [int(p) for p in ok_info["peer"]["validated_ports"]], ok_info["peer"]
    assert int(loss_info["peer"]["active_peer_port"]) == loss_old, loss_info["peer"]

    # ---- Per-drill relay isolation ---------------------------------------
    ok_relay_live = ok_info["relay"]
    loss_relay_live = loss_info["relay"]
    ok_old = int(ok_info["switch"]["old_port"])
    loss_old_switch = int(loss_info["switch"]["old_port"])
    loss_new = int(loss_info["switch"]["new_port"])

    # Distinct server-facing source ports for every session/egress.
    assert ok_old != loss_old_switch, (ok_old, loss_old_switch)
    assert ok_new != loss_new, (ok_new, loss_new)
    all_ports = {ok_old, ok_new, loss_old_switch, loss_new}
    assert len(all_ports) == 4, all_ports

    # The live views are already scoped to their own session.
    assert ok_relay_live.get("session_id") == id_ok, ok_relay_live
    assert loss_relay_live.get("session_id") == id_loss, loss_relay_live

    # Counter / loss-rule isolation: the no-loss window never drops, while the
    # full-loss window's trial path does.
    assert int(ok_relay_live.get("dropped_c2s") or 0) == 0, ok_relay_live
    assert int(ok_relay_live.get("dropped_s2c") or 0) == 0, ok_relay_live
    assert float(ok_relay_live.get("loss_rate") or 0.0) == 0.0, ok_relay_live
    assert int(loss_relay_live.get("dropped_c2s") or 0) > 0, loss_relay_live
    assert float(loss_relay_live.get("loss_rate")) >= 0.999999, loss_relay_live

    # Both drills' send intervals overlap in wall time: they really ran in
    # parallel rather than being serialized by shared relay state.
    def active_span(drill: Dict[str, Any]) -> tuple[float, float]:
        starts = [s.get("started_at") for s in drill.get("segments", []) if s.get("started_at")]
        ends = [s.get("acknowledged_at") for s in drill.get("segments", []) if s.get("acknowledged_at")]
        assert starts and ends, drill.get("segments")
        return min(starts), max(ends)

    start_a, end_a = active_span(ok_drill)
    start_b, end_b = active_span(loss_drill)
    overlap = min(end_a, end_b) - max(start_a, start_b)
    assert overlap > 0.25, f"drills did not overlap meaningfully: overlap={overlap:.2f}s"

    # ---- Release on completion, details retain final values ---------------
    final_ok = _await_released_detail(web_base, relay_base, id_ok)
    final_loss = _await_released_detail(web_base, relay_base, id_loss)
    final_ok_relay = final_ok["relay"]
    final_loss_relay = final_loss["relay"]

    assert httpx.get(f"{relay_base}/relay/sessions/{id_ok}/state", timeout=3).status_code == 404
    assert httpx.get(f"{relay_base}/relay/sessions/{id_loss}/state", timeout=3).status_code == 404
    listing = httpx.get(f"{relay_base}/relay/sessions", timeout=3).json()
    listed_ids = {s["session_id"] for s in listing.get("sessions", [])}
    assert id_ok not in listed_ids and id_loss not in listed_ids, listed_ids

    # The web detail still shows THIS drill's final forwarding port + drops.
    assert int(final_ok_relay["old_port"]) == ok_old
    assert int(final_ok_relay["new_port"]) == ok_new
    assert int(final_ok_relay["active_port"]) == ok_new
    assert int(final_ok_relay["dropped_c2s"]) == 0
    assert int(final_loss_relay["old_port"]) == loss_old_switch
    assert int(final_loss_relay["new_port"]) == loss_new
    assert int(final_loss_relay["active_port"]) == loss_old_switch
    assert int(final_loss_relay["dropped_c2s"]) > 0

    return {
        "drill_ids": {"no_loss": id_ok, "full_loss": id_loss},
        "ports": {
            "no_loss": {"old": ok_old, "new": ok_new, "active": int(final_ok_relay["active_port"])},
            "full_loss": {
                "old": loss_old_switch,
                "new": loss_new,
                "active": int(final_loss_relay["active_port"]),
            },
        },
        "dropped_c2s": {
            "no_loss": int(final_ok_relay["dropped_c2s"]),
            "full_loss": int(final_loss_relay["dropped_c2s"]),
        },
        "overlap_seconds": round(overlap, 2),
        "unique_bytes_each": ok_info["server"]["unique_bytes"],
        "storage_write_syscalls": {
            "no_loss": ok_info["server"]["storage_write_syscalls"],
            "full_loss": loss_info["server"]["storage_write_syscalls"],
        },
        "sessions_released": True,
    }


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

        parallel = parallel_isolation_check(web_http, relay_http)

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
            "parallel_isolation": parallel,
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

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict

import httpx
import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from .manager import (
    RELAY_CONTROL_URL,
    SERVER_STATUS_URL,
    StartDrillRequest,
    manager,
)


HTTP_HOST = os.getenv("HTTP_HOST", "0.0.0.0")
HTTP_PORT = int(os.getenv("HTTP_PORT", "8080"))
BASE_DIR = Path(__file__).resolve().parent.parent
STATIC_DIR = BASE_DIR / "static"


@asynccontextmanager
async def lifespan(app: FastAPI):
    await manager.startup()
    yield
    await manager.shutdown()


app = FastAPI(title="QUIC 换网续传演练台", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/health")
@app.get("/api/health")
async def health() -> Dict[str, Any]:
    return {
        "ok": True,
        "service": "web-orchestrator",
        "relay_control_url": RELAY_CONTROL_URL,
        "server_status_url": SERVER_STATUS_URL,
    }


@app.post("/api/drills")
async def create_drill(req: StartDrillRequest) -> Dict[str, Any]:
    record = manager.create_drill(req)
    return record.snapshot()


@app.get("/api/drills")
async def list_drills() -> Dict[str, Any]:
    return {
        "drills": [
            {
                "drill_id": record.drill_id,
                "status": record.status,
                "phase": record.phase,
                "switch_state": record.switch.state,
                "created_at": record.created_at,
            }
            for record in reversed(list(manager.records.values()))
        ]
    }


@app.get("/api/drills/{drill_id}")
async def get_drill(drill_id: str) -> Dict[str, Any]:
    try:
        record = manager.get(drill_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="drill not found")

    snapshot = record.snapshot()
    snapshot["switch_result"] = record.switch.state

    # Merge live source-of-truth views. The UI never treats the orchestrator's
    # intended port as proof: the server's observed peer port is displayed.
    if manager.http is not None:
        try:
            response = await manager.http.get(
                f"{SERVER_STATUS_URL}/drills/{drill_id}", timeout=1.2
            )
            if response.status_code == 200:
                snapshot["server"] = response.json()
                peer = snapshot["server"].get("peer") or {}
                actual_port = peer.get("active_peer_port") or peer.get(
                    "actual_peer_port"
                )
                if actual_port is not None:
                    snapshot["actual_peer_port"] = actual_port
                    snapshot["switch"]["actual_peer_port"] = actual_port
                snapshot["validated_ports"] = peer.get("validated_ports") or []
                snapshot["received_unique_bytes"] = snapshot["server"].get(
                    "unique_bytes"
                )
                snapshot["received_total_bytes"] = snapshot["server"].get(
                    "total_bytes"
                )
        except httpx.HTTPError as exc:
            snapshot["server_error"] = str(exc)

        try:
            response = await manager.http.get(
                f"{RELAY_CONTROL_URL}/relay/sessions/{drill_id}/state", timeout=1.2
            )
            if response.status_code == 200:
                relay_view = response.json()
                snapshot["relay"] = relay_view
                # Keep the manager's cached view fresh so it becomes the final
                # detail shown after the session is released (404).
                record.relay_snapshot = relay_view
            elif response.status_code == 404:
                # Session released: record.snapshot() already carries the last
                # cached/final relay snapshot with ports and drop counters.
                snapshot["relay_released"] = True
        except httpx.HTTPError as exc:
            snapshot["relay_error"] = str(exc)

    return snapshot


if __name__ == "__main__":
    uvicorn.run("app.web:app", host=HTTP_HOST, port=HTTP_PORT, log_level="info")

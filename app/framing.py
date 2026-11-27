"""Length-prefixed JSON+binary framing used by upload streams."""

from __future__ import annotations

import asyncio
import json
from typing import Any, Dict, Tuple

ALPN_PROTOCOL = "quic-nat-drill-v1"
HEADER_LENGTH_BYTES = 4
MAX_HEADER_BYTES = 1024 * 1024


def encode_header(header: Dict[str, Any]) -> bytes:
    raw = json.dumps(header, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(raw) > MAX_HEADER_BYTES:
        raise ValueError("frame header is too large")
    return len(raw).to_bytes(HEADER_LENGTH_BYTES, "big") + raw


def encode_frame(header: Dict[str, Any], payload: bytes = b"") -> bytes:
    return encode_header(header) + payload


async def read_frame(
    reader: asyncio.StreamReader,
) -> Tuple[Dict[str, Any], bytes]:
    length_raw = await reader.readexactly(HEADER_LENGTH_BYTES)
    header_length = int.from_bytes(length_raw, "big")
    if header_length <= 0 or header_length > MAX_HEADER_BYTES:
        raise ValueError(f"invalid frame header length: {header_length}")

    header_raw = await reader.readexactly(header_length)
    header = json.loads(header_raw.decode("utf-8"))
    payload_length = int(header.get("size", 0))
    if payload_length < 0:
        raise ValueError("negative payload size")
    payload = await reader.readexactly(payload_length) if payload_length else b""
    return header, payload

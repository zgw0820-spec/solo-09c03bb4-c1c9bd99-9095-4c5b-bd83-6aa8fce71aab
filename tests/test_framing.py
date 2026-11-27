import asyncio
import io
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.framing import encode_frame, read_frame  # noqa: E402


class FakeReader:
    def __init__(self, data: bytes):
        self._buffer = io.BytesIO(data)

    async def readexactly(self, n: int) -> bytes:
        await asyncio.sleep(0)
        data = self._buffer.read(n)
        if len(data) != n:
            raise asyncio.IncompleteReadError(data, n)
        return data


def test_frame_roundtrip():
    payload = b"segment-payload" * 16
    header = {"drill_id": "d", "index": 3, "size": len(payload)}
    frame = encode_frame(header, payload)

    parsed_header, parsed_payload = asyncio.run(read_frame(FakeReader(frame)))

    assert parsed_header == header
    assert parsed_payload == payload


def test_header_is_length_prefixed_json():
    frame = encode_frame({"ok": True}, b"abc")
    length = int.from_bytes(frame[:4], "big")
    header = json.loads(frame[4 : 4 + length])
    assert header == {"ok": True}
    assert frame[4 + length :] == b"abc"

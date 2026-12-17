from struct import Struct
from zlib import crc32

import zstandard as zstd

MAGIC = b"\x89TPG\r\n\x1a\n"
FRAME_LIMIT = 16 * 1024 * 1024
_ENVELOPE = Struct("!8sBBI")
_U32 = Struct("!I")
_ARRAY = Struct("!5i")
_ARRAY_HEADER = (1, 0, 17)  # One-dimensional PostgreSQL bytea[] without NULLs.
ENVELOPE_OVERHEAD = _ENVELOPE.size + _U32.size
_THRESHOLD = 512
_SAVINGS = 32


def _envelope(kind: int, size: int, body: bytes) -> bytes:
    prefix = _ENVELOPE.pack(MAGIC, 1, kind, size)
    return b"".join((prefix, body, _U32.pack(crc32(body, crc32(prefix)))))


class Codec:
    def __init__(self, compress: bool, max_bytes: int):
        if not 1 <= max_bytes <= 0x3FFFFFFF - ENVELOPE_OVERHEAD:
            raise ValueError("max_payload_bytes is outside the PostgreSQL bytea range")
        self.max_bytes = max_bytes
        self._writer = zstd.ZstdCompressor(level=1, write_checksum=True) if compress else None
        self._reader = zstd.ZstdDecompressor()

    def check(self, body: bytes) -> None:
        if not isinstance(body, bytes):
            raise TypeError("event payload must be bytes")
        if len(body) > self.max_bytes:
            raise ValueError("payload exceeds max_payload_bytes")

    def encode(self, body: bytes) -> bytes:
        if self._writer is not None and len(body) >= _THRESHOLD:
            packed = self._writer.compress(body)
            if len(packed) + ENVELOPE_OVERHEAD + _SAVINGS <= len(body):
                return _envelope(1, len(body), packed)
        if body.startswith(MAGIC):
            return _envelope(0, len(body), body)
        return body

    def decode(self, wire: bytes, *, frame: bool = False) -> bytes:
        limit = FRAME_LIMIT if frame else self.max_bytes
        if not wire.startswith(MAGIC) and not frame:
            self.check(wire)
            return wire
        if len(wire) < ENVELOPE_OVERHEAD or len(wire) > limit + ENVELOPE_OVERHEAD:
            raise ValueError("invalid payload envelope length")
        magic, version, kind, size = _ENVELOPE.unpack_from(wire)
        if magic != MAGIC or version != 1 or size > limit:
            raise ValueError("invalid payload envelope")
        view = memoryview(wire)
        if _U32.unpack_from(wire, len(wire) - 4)[0] != crc32(view[:-4]):
            raise ValueError("invalid payload checksum")
        body = view[_ENVELOPE.size:-4]
        if not frame and kind == 0 and len(body) == size and body[:8] == MAGIC:
            return bytes(body)
        if kind != 1 or size < len(wire):
            raise ValueError("invalid compressed payload")
        try:
            params = zstd.get_frame_parameters(body)
            if (params.content_size != size or params.window_size > limit or
                    params.dict_id or not params.has_checksum):
                raise ValueError("invalid Zstandard frame header")
            decoded = self._reader.decompress(body, max_output_size=size, allow_extra_data=False)
        except zstd.ZstdError as error:
            raise ValueError("invalid Zstandard payload") from error
        if len(decoded) != size:
            raise ValueError("compressed payload length mismatch")
        return decoded

    def pack(self, bodies: list[bytes]) -> list[bytes] | None:
        writer = self._writer
        if writer is None or len(bodies) < 2:
            return None
        frames = []
        start = 0
        while start < len(bodies):
            left = len(bodies) - start
            count = 63 if left == 65 else min(64, left)
            part = bodies[start:start + count]
            size = _ARRAY.size + sum(4 + len(body) for body in part)
            overhead = ENVELOPE_OVERHEAD + max(_SAVINGS, 36 * count + 1)
            if size > FRAME_LIMIT or size < max(_THRESHOLD, overhead):
                return None
            raw = bytearray(size)
            _ARRAY.pack_into(raw, 0, *_ARRAY_HEADER, count, 1)
            pos = _ARRAY.size
            for body in part:
                _U32.pack_into(raw, pos, len(body))
                pos += 4
                raw[pos:pos + len(body)] = body
                pos += len(body)
            packed = writer.compress(raw)
            del raw
            if len(packed) + overhead > size:
                return None
            frames.append(_envelope(1, size, packed))
            start += count
        return frames

    def unpack(self, frame: bytes) -> list[memoryview]:
        view = memoryview(self.decode(frame, frame=True))
        if len(view) < _ARRAY.size:
            raise ValueError("invalid shared frame header")
        dims, nulls, oid, count, lower = _ARRAY.unpack_from(view)
        if (dims, nulls, oid) != _ARRAY_HEADER or not 2 <= count <= 64 or lower != 1:
            raise ValueError("invalid shared frame header")
        pos = _ARRAY.size
        bodies = []
        for _ in range(count):
            if pos + 4 > len(view):
                raise ValueError("truncated shared frame")
            size = _U32.unpack_from(view, pos)[0]
            pos += 4
            if size > self.max_bytes or pos + size > len(view):
                raise ValueError("invalid shared frame member length")
            bodies.append(view[pos:pos + size])
            pos += size
        if pos != len(view):
            raise ValueError("trailing bytes in shared frame")
        return bodies

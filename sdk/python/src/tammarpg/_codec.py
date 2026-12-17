from base64 import b64decode, b64encode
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


def _envelope(kind: int, size: int, body: bytes) -> bytes:
    prefix = _ENVELOPE.pack(MAGIC, 1, kind, size)
    return b"".join((prefix, body, _U32.pack(crc32(body, crc32(prefix)))))


class Codec:
    def __init__(
        self, compress: bool = True, max_bytes: int = FRAME_LIMIT, *,
        level: int = 1, threshold_bytes: int = 512, min_savings_bytes: int = 32,
        mode: str = "pack",
    ):
        if mode not in ("pack", "individual", "decode", "raw"):
            raise ValueError("invalid compression mode")
        if type(level) is not int or not 1 <= level <= 9:
            raise ValueError("Zstandard level must be 1..9")
        if any(type(n) is not int or not 0 <= n <= 0x3FFFFFFF - ENVELOPE_OVERHEAD
               for n in (threshold_bytes, min_savings_bytes, max_bytes)):
            raise ValueError("invalid compression size")
        self.raw = mode == "raw"
        self._passthrough = mode in ("raw", "decode")
        self.shared = mode == "pack" and compress
        self.threshold = threshold_bytes
        self.savings = min_savings_bytes
        if not 1 <= max_bytes <= 0x3FFFFFFF - ENVELOPE_OVERHEAD:
            raise ValueError("max_payload_bytes is outside the PostgreSQL bytea range")
        self.max_bytes = max_bytes
        self._writer = (zstd.ZstdCompressor(level=level, write_checksum=True)
                        if compress and mode in ("pack", "individual") else None)
        self._reader = zstd.ZstdDecompressor()

    def check(self, body: bytes) -> None:
        if not isinstance(body, bytes):
            raise TypeError("event payload must be bytes")
        if len(body) > self.max_bytes:
            raise ValueError("payload exceeds max_payload_bytes")

    check_size = check

    def can_store_raw(self, body: bytes) -> bool:
        self.check(body)
        return self._passthrough or (len(body) < self.threshold and not body.startswith(MAGIC))

    def encode(self, body: bytes) -> bytes:
        self.check(body)
        if self._passthrough:
            return body
        if self._writer is not None and len(body) >= self.threshold:
            packed = self._writer.compress(body)
            if len(packed) + ENVELOPE_OVERHEAD + self.savings <= len(body):
                return _envelope(1, len(body), packed)
        if body.startswith(MAGIC):
            return _envelope(0, len(body), body)
        return body

    def decode_frame(self, wire: bytes) -> bytes:
        if not isinstance(wire, bytes) or len(wire) < ENVELOPE_OVERHEAD or wire[9] != 1 or self.raw:
            raise ValueError("invalid compressed frame")
        if not wire.startswith(MAGIC):
            raise ValueError("invalid frame signature")
        return self.decode(wire)

    def decode(self, wire: bytes, *, frame: bool = False) -> bytes:
        if not isinstance(wire, bytes):
            raise TypeError("expected bytes")
        limit = FRAME_LIMIT if frame else self.max_bytes
        if not frame and (self.raw or not wire.startswith(MAGIC)):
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

    def encode_text(self, text: str) -> str:
        if not isinstance(text, str) or "\x00" in text:
            raise ValueError("expected text without NUL")
        body = text.encode()
        self.check(body)
        if self._passthrough:
            return text
        if self._writer is not None and len(body) >= self.threshold:
            wire = self.encode(body)
            if wire is not body and 7 + 4 * ((len(wire) + 2) // 3) + self.savings <= len(body):
                return "~pqz1:z" + b64encode(wire).decode("ascii")
        return "~pqz1:r" + text if text.startswith("~pqz1:") else text

    def decode_text(self, text: str) -> str:
        if not self.raw and text.startswith("~pqz1:"):
            if text.startswith("~pqz1:z"):
                data = text[7:]
                if len(data) > 4 * ((self.max_bytes + ENVELOPE_OVERHEAD + 2) // 3):
                    raise ValueError("encoded text exceeds max_bytes")
                wire = b64decode(data, validate=True)
                if b64encode(wire).decode("ascii") != data or len(wire) < 10 or wire[9] != 1:
                    raise ValueError("invalid compressed text")
                body = self.decode_frame(wire)
                if b"\x00" in body:
                    raise ValueError("invalid text body")
                return body.decode()
            if not text.startswith("~pqz1:r~pqz1:"):
                raise ValueError("invalid escaped text")
            text = text[7:]
        self.check(text.encode())
        return text

    def pack(self, bodies: list[bytes]) -> list[bytes] | None:
        writer = self._writer
        if not self.shared or writer is None or len(bodies) < 2:
            return None
        frames = []
        start = 0
        while start < len(bodies):
            left = len(bodies) - start
            count = 63 if left == 65 else min(64, left)
            part = bodies[start:start + count]
            size = _ARRAY.size + sum(4 + len(body) for body in part)
            overhead = ENVELOPE_OVERHEAD + max(self.savings, 36 * count + 1)
            if size > FRAME_LIMIT or size < max(self.threshold, overhead):
                return None
            parts = [_ARRAY.pack(*_ARRAY_HEADER, count, 1)]
            for body in part:
                parts.append(_U32.pack(len(body)))
                parts.append(body)
            packed = writer.compress(b"".join(parts))
            if len(packed) + overhead > size:
                return None
            frames.append(_envelope(1, size, packed))
            start += count
        return frames

    @staticmethod
    def compact(frame: bytes, removed: int) -> bytes | None:
        codec = Codec(threshold_bytes=0, min_savings_bytes=0)
        bodies = codec.unpack(frame)
        parts = [_ARRAY.pack(*_ARRAY_HEADER, len(bodies), 1)]
        for i, body in enumerate(bodies):
            if removed & (1 << i):
                parts.append(_U32.pack(0))
            else:
                parts.extend((_U32.pack(len(body)), bytes(body)))
        raw = b''.join(parts)
        wire = codec.encode(raw)
        return wire if wire is not raw and len(wire) < len(frame) else None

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

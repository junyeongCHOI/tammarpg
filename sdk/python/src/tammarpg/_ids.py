from os import urandom
from time import time_ns
from uuid import UUID


def uuid7() -> UUID:
    """Return a time-ordered UUIDv7: 48 bits of Unix milliseconds, then 74 random bits.

    Use it for event and job IDs. New keys land near the end of PostgreSQL's
    B-tree indexes instead of on a random page, so each write logs far fewer
    full-page images to WAL than with ``uuid4()``.
    """
    b = bytearray(urandom(16))
    b[:6] = (time_ns() // 1_000_000).to_bytes(6, "big")
    b[6] = b[6] & 0x0F | 0x70
    b[8] = b[8] & 0x3F | 0x80
    return UUID(bytes=bytes(b))

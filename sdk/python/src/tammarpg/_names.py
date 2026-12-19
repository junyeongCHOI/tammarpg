"""Client-side checks that mirror the SQL ones, run once per distinct value."""
import re
from collections.abc import Iterable

_CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f]")
_EVENT_TYPE = re.compile(r"[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)*")
# The same character set as the SQL check: under the C collation [:space:] is
# ASCII only, while PostgreSQL's [:cntrl:] always includes U+0080..U+009F.
_PATH = re.compile(r"[^\x00-\x20\x7f-\x9f:*]+(?::[^\x00-\x20\x7f-\x9f:*]+)*")
# The cache holds at most this many names in its keys, so its memory stays
# bounded whatever the callers send. Distinct sets are few in practice.
_REQUIRED_NAMES = 65536
_MISS = object()

Required = tuple[str, ...]
# Input tuple -> canonical set. An empty input maps to None.
_required: dict[tuple[object, ...], Required | None] = {(): None}
_required_names = 0


def _sequence(values: object, what: str) -> tuple[object, ...]:
    # A string is a sequence of characters, never a list of names.
    if isinstance(values, (str, bytes, bytearray, memoryview)) or not isinstance(values, Iterable):
        raise TypeError(f"expected a sequence of {what}")
    return values if type(values) is tuple else tuple(values)


def consumer_name(value: object) -> str:
    """A trimmed consumer or worker name of 1..128 UTF-8 bytes without controls."""
    if type(value) is not str:
        raise TypeError("expected a consumer name string")
    if (not value or value.strip() != value or _CONTROL.search(value) is not None
            or (len(value) > 32 and len(value.encode()) > 128)):
        raise ValueError("expected a trimmed consumer name of 1..128 UTF-8 bytes without controls")
    return value


def required_consumers(names: Iterable[str] | None) -> Required | None:
    """Canonical Event.required: distinct, sorted names, or None when empty.

    The result is cached by content, so a list or tuple seen before costs one
    dict lookup without validation, and equal sets map to the same tuple.
    """
    if names is None:
        return None
    kind = type(names)
    try:
        if kind is tuple:
            hit = _required.get(names, _MISS)
        elif kind is list:
            hit = _required.get(tuple(names), _MISS)
        else:
            hit = _MISS
    except TypeError:
        hit = _MISS  # An unhashable member fails validation below.
    if hit is not _MISS:
        return hit  # type: ignore[return-value]
    return _canonical(names, kind is not tuple and kind is not list)


def _canonical(names: object, lookup: bool) -> Required | None:
    global _required_names
    key = _sequence(names, "consumer names")
    if lookup:
        # Another iterable, such as a set, still reuses the entry for its contents.
        try:
            hit = _required.get(key, _MISS)
        except TypeError:
            hit = _MISS
        if hit is not _MISS:
            return hit  # type: ignore[return-value]
    if len(key) > 64:
        raise ValueError("expected 0..64 required consumer names")
    if not key:
        return None
    canonical = tuple(sorted(set(map(consumer_name, key))))
    if _required_names + 2 * len(key) > _REQUIRED_NAMES:
        _required.clear()
        _required[()] = None
        _required_names = 0
    shared = _required.setdefault(canonical, canonical)
    if shared is canonical:
        _required_names += len(canonical)
    if key is not canonical and key != canonical:
        _required[key] = shared
        _required_names += len(key)
    return shared


def event_type(value: object) -> str:
    if type(value) is not str or len(value) > 128 or not _EVENT_TYPE.fullmatch(value):
        raise ValueError("expected a dotted event type of 1..128 ASCII characters")
    return value


def event_filters(filters: Iterable[str]) -> list[str]:
    """Consumer filter syntax: '*', an exact type, or a 'prefix.*'."""
    values = _sequence(filters, "event filters")
    if len(values) > 256:
        raise ValueError("expected 0..256 event filters")
    for value in values:
        if type(value) is not str:
            raise TypeError("expected event filter strings")
        if value != "*":
            if len(value) > 128:
                raise ValueError("invalid event filter")
            event_type(value[:-2] if value.endswith(".*") else value)
    return list(values)  # type: ignore[arg-type]


def topic_path(path: object, root: bool = False) -> str:
    """A topic path: nonempty ':'-separated segments, 1..1024 UTF-8 bytes. Root '' if allowed."""
    if type(path) is not str:
        raise TypeError("expected a topic path string")
    # Length first, so an oversized input never reaches the regex.
    size = len(path)
    if not (root and size == 0) and (
            size > 1024 or _PATH.fullmatch(path) is None or (size > 256 and len(path.encode()) > 1024)):
        raise ValueError('expected a topic path of nonempty ":"-separated segments without "*", spaces or controls')
    return path


def topic_patterns(patterns: Iterable[str]) -> list[str]:
    values = _sequence(patterns, "topic patterns")
    if not 1 <= len(values) <= 64:
        raise ValueError("expected 1..64 topic patterns")
    for value in values:
        if type(value) is not str:
            raise TypeError("expected topic pattern strings")
        if (not value or len(value) > 1024 or _CONTROL.search(value) is not None
                or (len(value) > 256 and len(value.encode()) > 1024)):
            raise ValueError("expected a topic pattern of 1..1024 UTF-8 bytes without controls")
    return list(values)  # type: ignore[arg-type]


def weight(value: object) -> int:
    if type(value) is not int or not 1 <= value <= 1000:
        raise ValueError("expected a weight of 1..1000")
    return value


def batch_size(value: object) -> int:
    if type(value) is not int or not 1 <= value <= 50000:
        raise ValueError("expected a batch_size of 1..50000")
    return value

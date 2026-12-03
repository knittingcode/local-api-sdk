"""Protocol 1.0 JSON framing and strict decoding."""

import json
import math
import os
import select
import struct
import time

MAX_FRAME = 262_144
MAX_INTEGER = (1 << 53) - 1
FRAME_TIMEOUT = 5


class ProtocolError(ValueError):
    """The peer sent an invalid frame or message."""


class IdleTimeout(TimeoutError):
    """No frame began within the requested idle period."""


def _object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ProtocolError("duplicate JSON key")
        result[key] = value
    return result


def _integer(raw):
    if len(raw.lstrip("-")) > 16 or abs(value := int(raw)) > MAX_INTEGER:
        raise ProtocolError("integer outside interoperable range")
    return value


def _fraction(raw):
    value = float(raw)
    if not math.isfinite(value):
        raise ProtocolError("nonfinite JSON number")
    return value


def _validate_tree(value, depth=1):
    if depth > 32:
        raise ProtocolError("JSON nesting exceeds 32")
    if isinstance(value, dict):
        for key, item in value.items():
            _validate_tree(key, depth)
            _validate_tree(item, depth + 1)
    elif isinstance(value, list):
        for item in value:
            _validate_tree(item, depth + 1)
    elif isinstance(value, str):
        value.encode("utf-8")
    elif type(value) is int and abs(value) > MAX_INTEGER:
        raise ProtocolError("integer outside interoperable range")


def decode(payload):
    if not 0 < len(payload) <= MAX_FRAME:
        raise ProtocolError("invalid frame length")
    try:
        value = json.loads(
            payload.decode("utf-8"),
            object_pairs_hook=_object,
            parse_int=_integer,
            parse_float=_fraction,
            parse_constant=_fraction,
        )
        _validate_tree(value)
    except (UnicodeError, RecursionError, json.JSONDecodeError) as error:
        raise ProtocolError("invalid JSON payload") from error
    if not isinstance(value, dict):
        raise ProtocolError("expected a JSON object")
    return value


def encode(message):
    if not isinstance(message, dict):
        raise ProtocolError("expected a JSON object")
    try:
        _validate_tree(message)
        payload = json.dumps(
            message, allow_nan=False, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
    except (UnicodeError, ValueError, TypeError, RecursionError) as error:
        raise ProtocolError("invalid outbound JSON") from error
    if not 0 < len(payload) <= MAX_FRAME:
        raise ProtocolError("invalid frame length")
    return struct.pack(">I", len(payload)) + payload


class DescriptorChannel:
    """Linux binding for the worker end of an inherited Unix stream."""

    def __init__(self, fd=3):
        self.fd = fd
        os.set_inheritable(fd, False)
        os.set_blocking(fd, False)

    def close(self):
        os.close(self.fd)

    def _read_exact(self, size, deadline, *, initial=False):
        data = bytearray()
        while len(data) < size:
            remaining = None if deadline is None else max(0, deadline - time.monotonic())
            if not select.select([self.fd], [], [], remaining)[0]:
                if initial:
                    raise IdleTimeout("waiting for frame start")
                raise TimeoutError("frame read deadline")
            try:
                chunk = os.read(self.fd, size - len(data))
            except BlockingIOError:
                continue
            if not chunk:
                if initial and not data:
                    raise EOFError
                raise ProtocolError("EOF mid-frame")
            data.extend(chunk)
        return bytes(data)

    def receive(self, timeout=None, *, frame_budget=None):
        start = time.monotonic()
        deadline = None if timeout is None else start + timeout
        first = self._read_exact(1, deadline, initial=True)
        frame_deadline = time.monotonic() + FRAME_TIMEOUT
        if frame_budget is not None:
            frame_deadline = min(frame_deadline, start + frame_budget)
        header = first + self._read_exact(3, frame_deadline)
        size = struct.unpack(">I", header)[0]
        if not 0 < size <= MAX_FRAME:
            raise ProtocolError("invalid frame length")
        return decode(self._read_exact(size, frame_deadline))

    def send(self, message):
        frame = memoryview(encode(message))
        deadline = time.monotonic() + FRAME_TIMEOUT
        while frame:
            remaining = max(0, deadline - time.monotonic())
            if not select.select([], [self.fd], [], remaining)[1]:
                raise TimeoutError("frame write deadline")
            try:
                frame = frame[os.write(self.fd, frame):]
            except BlockingIOError:
                continue

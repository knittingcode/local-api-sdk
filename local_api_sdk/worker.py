"""Transport-neutral worker session and handler dispatch."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from queue import Empty, Full, Queue
from threading import Event, Thread
from time import monotonic
from typing import Protocol
from uuid import UUID

from .wire import IdleTimeout, ProtocolError

ABSENT = object()
MAX_INFLIGHT = 32
FATAL_CODES = {
    "protocol_error", "incompatible", "registration_denied",
    "limit_exceeded", "shutting_down",
}


class Channel(Protocol):
    def send(self, message): ...
    def receive(self, timeout=None, *, frame_budget=None): ...
    def close(self): ...


class AdmissionError(ProtocolError):
    """The engine refused negotiation or registration."""


@dataclass(frozen=True)
class Request:
    path: dict
    query: dict
    body: object
    deadline: float
    cancelled: Event


@dataclass(frozen=True)
class Response:
    status: int
    body: object = ABSENT


def _uuid(value):
    try:
        return isinstance(value, str) and str(UUID(value)) == value
    except ValueError:
        return False


def _expect(message, kind, required, optional=()):
    keys = set(message) - {"type", "extensions"}
    if (
        message.get("type") != kind
        or not required <= keys <= required.union(optional)
        or not isinstance(message.get("extensions", {}), dict)
    ):
        raise ProtocolError("unexpected message fields")


def _fatal(message):
    _expect(message, "fatal", {"code"})
    code = message["code"]
    if not isinstance(code, str) or code not in FATAL_CODES:
        raise ProtocolError("invalid fatal code")
    return code


def _accepted(channel, kind, fields):
    frame = channel.receive(timeout=5, frame_budget=5)
    if frame.get("type") == "fatal":
        raise AdmissionError(_fatal(frame))
    _expect(frame, kind, fields)
    if not _uuid(frame["sessionId"]):
        raise ProtocolError("invalid session ID")
    return frame


def run_worker(
    channel: Channel, *, plugin_id, release, contract_sha256, handlers, topics=()
):
    """Run until EOF; handlers receive (Request, publish) and return Response.

    A running handler must honor its cancellation event and deadline. Supervision
    provides the final process-level bound for handlers that fail to return.
    """
    try:
        channel.send({
            "type": "hello", "pluginId": plugin_id, "release": release,
            "versions": ["1.0"],
        })
        welcome = _accepted(channel, "welcome", {"version", "sessionId"})
        if welcome["version"] != "1.0":
            raise AdmissionError("incompatible")
        session = welcome["sessionId"]
        channel.send({
            "type": "register", "sessionId": session,
            "contractSha256": contract_sha256, "operations": sorted(handlers),
            "topics": sorted(topics),
        })
        acknowledgement = _accepted(channel, "registered", {"sessionId"})
        if acknowledgement["sessionId"] != session:
            raise ProtocolError("stale registration acknowledgement")
        _serve(channel, session, handlers, frozenset(topics))
    finally:
        channel.close()


def _serve(channel, session, handlers, topics):
    completions = Queue(maxsize=64)
    incoming = Queue(maxsize=64)
    pending = {}
    closing = Event()

    def read_frames():
        try:
            while not closing.is_set():
                try:
                    message = channel.receive(timeout=0.1)
                except IdleTimeout:
                    continue
                incoming.put_nowait(message)
        except (EOFError, OSError, ProtocolError) as error:
            try:
                incoming.put_nowait(error)
            except Full:
                closing.set()
        except Full:
            closing.set()

    def emit(message):
        try:
            completions.put_nowait({"sessionId": session, **message})
        except Full:
            closing.set()

    def execute(request_id, request, handler):
        def publish(topic, data):
            if topic not in topics:
                raise ValueError("undeclared event topic")
            if not request.cancelled.is_set() and monotonic() < request.deadline:
                emit({"type": "publish", "topic": topic, "data": data})

        try:
            response = handler(request, publish)
            if type(response.status) is not int or not 200 <= response.status <= 599:
                raise ValueError("invalid handler HTTP status")
            result = {"type": "result", "id": request_id, "status": response.status}
            if response.body is not ABSENT:
                result["body"] = response.body
        except Exception:
            result = {"type": "failure", "id": request_id, "code": "internal"}
        emit(result)

    reader = Thread(target=read_frames, daemon=True)
    reader.start()
    pool = ThreadPoolExecutor(max_workers=MAX_INFLIGHT)
    try:
        while not closing.is_set():
            while True:
                try:
                    result = completions.get_nowait()
                except Empty:
                    break
                if result["type"] == "publish":
                    channel.send(result)
                else:
                    request = pending.pop(result["id"])
                    if not request.cancelled.is_set():
                        if monotonic() >= request.deadline:
                            result = {
                                "type": "failure", "sessionId": session,
                                "id": result["id"], "code": "timeout",
                            }
                        channel.send(result)

            now = monotonic()
            for request_id, request in pending.items():
                if now >= request.deadline and not request.cancelled.is_set():
                    request.cancelled.set()
                    channel.send({
                        "type": "failure", "sessionId": session,
                        "id": request_id, "code": "timeout",
                    })

            try:
                message = incoming.get(timeout=0.01)
            except Empty:
                continue
            if isinstance(message, EOFError):
                return
            if isinstance(message, Exception):
                raise message
            kind = message.get("type")
            if kind == "fatal":
                code = _fatal(message)
                if code == "shutting_down":
                    return
                raise ProtocolError(code)
            if message.get("sessionId") != session or not _uuid(message.get("id")):
                raise ProtocolError("invalid message identity")
            request_id = message["id"]
            if kind == "ping":
                _expect(message, kind, {"id", "sessionId"})
                channel.send({"type": "pong", "id": request_id, "sessionId": session})
            elif kind == "cancel":
                _expect(message, kind, {"id", "sessionId"})
                if request_id in pending:
                    pending[request_id].cancelled.set()
            elif kind == "invoke":
                _expect(
                    message, kind,
                    {"sessionId", "id", "operationId", "path", "query", "budgetMs"},
                    {"body"},
                )
                budget = message["budgetMs"]
                operation = message["operationId"]
                if (
                    request_id in pending or len(pending) >= MAX_INFLIGHT
                    or type(budget) is not int or not 1 <= budget <= 30_000
                    or not isinstance(operation, str) or operation not in handlers
                    or not _string_map(message["path"]) or not _string_map(message["query"])
                ):
                    raise ProtocolError("invalid invocation")
                request = Request(
                    message["path"], message["query"], message.get("body", ABSENT),
                    monotonic() + budget / 1000, Event(),
                )
                pending[request_id] = request
                pool.submit(execute, request_id, request, handlers[operation])
            else:
                raise ProtocolError("unexpected engine message")
        raise ProtocolError("outbound queue limit exceeded")
    finally:
        closing.set()
        for request in pending.values():
            request.cancelled.set()
        pool.shutdown(wait=False, cancel_futures=True)
        reader.join()


def _string_map(value):
    return isinstance(value, dict) and all(isinstance(item, str) for item in value.values())

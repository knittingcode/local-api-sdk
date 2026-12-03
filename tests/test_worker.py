import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import unittest

from jsonschema import Draft202012Validator

from local_api_sdk import DescriptorChannel, ProtocolError
from local_api_sdk.wire import decode, encode

SDK = Path(__file__).resolve().parents[1]
SESSION = "00000000-0000-4000-8000-000000000001"
REQUEST = "00000000-0000-4000-8000-000000000002"


class FramingTests(unittest.TestCase):
    def test_wire_vector(self):
        frame = b'\x00\x00\x00\x0f{"type":"ping"}'
        self.assertEqual(encode({"type": "ping"}), frame)
        self.assertEqual(decode(frame[4:]), {"type": "ping"})

    def test_reject_invalid_payloads(self):
        for payload in [
            b'{"a":1,"a":2}', b'{"a":{"b":1,"b":2}}', b'{"a":9007199254740992}',
            b'{"a":NaN}', b'{"a":1e9999}', b'["a"]', b'{"a":"\xff"}',
            b'{"a":"\\ud800"}', b'{"a":' + b'[' * 32 + b'0' + b']' * 32 + b'}',
        ]:
            with self.subTest(payload=payload), self.assertRaises(ProtocolError):
                decode(payload)


class WorkerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        cls.bundle = Path(temp.name) / "bundle"
        subprocess.run(
            [sys.executable, SDK / "examples/example/build.py", cls.bundle],
            check=True,
        )

    def spawn(self, module=None):
        supervisor, worker = socket.socketpair()
        with worker:
            fd = worker.fileno()
            command = (
                [str(self.bundle / "bin/example")] if module is None
                else [sys.executable, "-m", module]
            )
            child = subprocess.Popen(
                [
                    sys.executable, "-c",
                    "import os,sys; fd=int(sys.argv[1]); os.dup2(fd,3,inheritable=True);"
                    "os.set_inheritable(fd,False) if fd!=3 else None;"
                    "os.execv(sys.argv[2],sys.argv[2:])",
                    str(fd), *command,
                ],
                pass_fds=(fd,), stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
            )
        channel = DescriptorChannel(supervisor.detach())
        self.addCleanup(self.cleanup_worker, child)
        return channel, child

    @staticmethod
    def cleanup_worker(child):
        if child.poll() is None:
            child.kill()
        child.communicate(timeout=5)

    def test_bundle_manifest(self):
        import hashlib

        schema = json.loads((SDK / "schemas/manifest.schema.json").read_text())
        Draft202012Validator.check_schema(schema)
        manifest = json.loads((self.bundle / "plugin.json").read_text())
        Draft202012Validator(schema).validate(manifest)
        self.assertEqual(
            manifest["contract"]["sha256"],
            hashlib.sha256((self.bundle / "openapi.json").read_bytes()).hexdigest(),
        )
        manifest["executable"] = "../example"
        self.assertFalse(Draft202012Validator(schema).is_valid(manifest))

    def test_real_worker_registration_dispatch_event_and_relaunch(self):
        contract = json.loads((self.bundle / "openapi.json").read_text())
        for _ in range(2):
            channel, child = self.spawn()
            try:
                hello = channel.receive(5)
                self.assertEqual(hello, {
                    "type": "hello", "pluginId": "example", "release": "0.1.0",
                    "versions": ["1.0"],
                })
                channel.send({"type": "welcome", "sessionId": SESSION, "version": "1.0"})
                registration = channel.receive(5)
                manifest = json.loads((self.bundle / "plugin.json").read_text())
                self.assertEqual(registration, {
                    "type": "register", "sessionId": SESSION,
                    "contractSha256": manifest["contract"]["sha256"],
                    "operations": ["echo", "hello", "status"],
                    "topics": ["greeting.sent.v1"],
                })
                channel.send({"type": "registered", "sessionId": SESSION})
                channel.send({"type": "ping", "sessionId": SESSION, "id": REQUEST})
                self.assertEqual(channel.receive(5)["type"], "pong")
                for index, (operation, route, params, expected) in enumerate([
                    ("hello", "/hello", {}, {"message": "Hello from Local API"}),
                    ("status", "/status", {}, {"status": "ready"}),
                    ("echo", "/echo/{value}", {"value": "test café"}, {"value": "test café"}),
                ], start=3):
                    request_id = f"00000000-0000-4000-8000-{index:012d}"
                    channel.send({
                        "type": "invoke", "sessionId": SESSION, "id": request_id,
                        "operationId": operation, "path": params, "query": {},
                        "budgetMs": 3000,
                    })
                    if operation == "hello":
                        publish = channel.receive(5)
                        self.assertEqual(publish["type"], "publish")
                        self.assertEqual(publish["topic"], "greeting.sent.v1")
                        Draft202012Validator(
                            contract["x-local-api-events"][publish["topic"]]["schema"]
                        ).validate(publish["data"])
                    result = channel.receive(5)
                    self.assertEqual(result, {
                        "type": "result", "sessionId": SESSION, "id": request_id,
                        "status": 200, "body": expected,
                    })
                    schema = contract["paths"][route]["get"]["responses"]["200"][
                        "content"
                    ]["application/json"]["schema"]
                    Draft202012Validator(schema).validate(result["body"])
            finally:
                channel.close()
            self.assertEqual(child.wait(timeout=5), 0)

    def test_engine_denies_incompatible_worker(self):
        channel, child = self.spawn()
        try:
            self.assertEqual(channel.receive(5)["type"], "hello")
            channel.send({"type": "fatal", "code": "incompatible"})
            _, stderr = child.communicate(timeout=5)
            self.assertNotEqual(child.returncode, 0)
            self.assertIn(b"AdmissionError: incompatible", stderr)
        finally:
            channel.close()

    def test_deadline_cancel_and_ping_during_running_handler(self):
        channel, child = self.spawn("tests.slow_worker")
        try:
            self.assertEqual(channel.receive(5)["pluginId"], "protocol-test")
            channel.send({"type": "welcome", "sessionId": SESSION, "version": "1.0"})
            self.assertEqual(channel.receive(5)["operations"], ["slow"])
            channel.send({"type": "registered", "sessionId": SESSION})
            invoke = {
                "type": "invoke", "sessionId": SESSION, "id": REQUEST,
                "operationId": "slow", "path": {}, "query": {}, "budgetMs": 300,
            }
            channel.send(invoke)
            ping = {
                "type": "ping", "sessionId": SESSION,
                "id": "00000000-0000-4000-8000-000000000033",
            }
            channel.send(ping)
            self.assertEqual(channel.receive(5), {**ping, "type": "pong"})
            self.assertEqual(channel.receive(5), {
                "type": "failure", "sessionId": SESSION, "id": REQUEST, "code": "timeout",
            })
            cancel_id = "00000000-0000-4000-8000-000000000044"
            channel.send({**invoke, "id": cancel_id, "budgetMs": 5000})
            channel.send({"type": "cancel", "sessionId": SESSION, "id": cancel_id})
            channel.send(ping)
            self.assertEqual(channel.receive(5), {**ping, "type": "pong"})
            channel.send({"type": "fatal", "code": "shutting_down"})
            self.assertEqual(child.wait(timeout=5), 0)
            with self.assertRaises(EOFError):
                channel.receive(1)
        finally:
            channel.close()

    def test_process_exit_closes_inherited_channel(self):
        channel, child = self.spawn()
        try:
            self.assertEqual(channel.receive(5)["type"], "hello")
            child.kill()
            child.wait(timeout=5)
            with self.assertRaises(EOFError):
                channel.receive(5)
        finally:
            channel.close()

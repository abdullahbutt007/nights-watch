"""The contract-governance tool against a small fake Schema Registry (same HTTP API, simplified
BACKWARD rule: a new field must have a default). The real registry is exercised by `make schemas`."""

from __future__ import annotations

import json
import re
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from nightswatch.config import SCHEMA_VERSIONS, load_config
from nightswatch.tools import schemas as tool


class FakeRegistry(BaseHTTPRequestHandler):
    subjects: dict[str, list[tuple[int, str]]] = {}  # subject -> [(id, schema)]
    next_id = [1]

    def log_message(self, *args):  # keep test output quiet
        pass

    def _send(self, code, body):
        raw = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")

    def do_PUT(self):
        self._body()
        self._send(200, {"compatibility": "BACKWARD"})

    def do_GET(self):
        m = re.fullmatch(r"/subjects/(.+)/versions", self.path)
        if m and m.group(1) in self.subjects:
            return self._send(200, list(range(1, len(self.subjects[m.group(1)]) + 1)))
        self._send(404, {"error_code": 40401})

    def do_POST(self):
        body, path = self._body(), self.path
        if m := re.fullmatch(r"/compatibility/subjects/(.+)/versions/latest", path):
            versions = self.subjects.get(m.group(1))
            if not versions:
                return self._send(404, {"error_code": 40401})
            old = {f["name"] for f in json.loads(versions[-1][1])["fields"]}
            new = json.loads(body["schema"])["fields"]
            ok = all("default" in f for f in new if f["name"] not in old)
            return self._send(200, {"is_compatible": ok})
        if m := re.fullmatch(r"/subjects/(.+)/versions", path):
            versions = self.subjects.setdefault(m.group(1), [])
            for sid, schema in versions:
                if schema == body["schema"]:
                    return self._send(200, {"id": sid})
            versions.append((self.next_id[0], body["schema"]))
            self.next_id[0] += 1
            return self._send(200, {"id": versions[-1][0]})
        if m := re.fullmatch(r"/subjects/(.+)", path):
            for i, (sid, schema) in enumerate(self.subjects.get(m.group(1), []), start=1):
                if schema == body["schema"]:
                    return self._send(200, {"version": i, "id": sid})
            return self._send(404, {"error_code": 40403})
        self._send(404, {})


@pytest.fixture
def registry():
    FakeRegistry.subjects, FakeRegistry.next_id = {}, [1]
    server = HTTPServer(("127.0.0.1", 0), FakeRegistry)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()


def test_registers_every_version_in_order_and_is_idempotent(registry):
    topics = load_config()["kafka"]["topics"]
    first = tool.register_all(registry, topics)
    network = first[f"{topics['network']}-value"]
    assert [(name, version) for name, version, _ in network] == [("network_flow", 1), ("network_flow_v2", 2)]
    assert len(first) == len(SCHEMA_VERSIONS)
    assert tool.register_all(registry, topics) == first  # re-running changes nothing


def test_breaking_change_is_refused(registry):
    topics = load_config()["kafka"]["topics"]
    tool.register_all(registry, topics)
    assert tool.breaking_change_probe(registry, topics) is True

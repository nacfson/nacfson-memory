#!/usr/bin/env python3
"""Offline self-test: shim <-> fake mem1 (no API keys, no model calls).

Verifies the four behaviours that decide whether a parity number is honest:
  1. deterministic, legal user_id -> workspace mapping
  2. writes drain async curation before returning
  3. drain timeout surfaces as 503 (excluded + counted), never a silent pass
  4. degraded recall is retried, then refused; served count is reported
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

from mapping import workspace_for  # noqa: E402
import shim  # noqa: E402


class FakeMem1:
    """Just enough of mem1: /mcp (JSON-RPC), /v1/ops/status, /healthz."""

    def __init__(self) -> None:
        self.busy_polls = 3
        self.stuck = False
        self.pending = 0
        self.degraded_remaining = 0
        self.recall_payload: list[dict] = []
        self.writes: list[dict] = []
        self.recalls: list[dict] = []
        self.drain_polls = 0
        outer = self

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_a) -> None:
                pass

            def _send(self, code, body):
                raw = json.dumps(body).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self):  # noqa: N802
                if self.path == "/healthz":
                    return self._send(200, {"ok": True})
                if self.path == "/v1/ops/status":
                    outer.drain_polls += 1
                    if outer.drain_polls >= outer.busy_polls:
                        outer.pending = 0
                    return self._send(
                        200,
                        {
                            "pending_inbox": outer.pending,
                            "provisional_inbox": 0,
                            "dead_letter_inbox": 0,
                            "river_queues": [],
                        },
                    )
                return self._send(404, {})

            def do_POST(self):  # noqa: N802
                length = int(self.headers.get("Content-Length") or 0)
                req = json.loads(self.rfile.read(length) or b"{}")
                method = req.get("method")
                if method == "initialize":
                    return self._send(
                        200, {"jsonrpc": "2.0", "id": req["id"], "result": {"protocolVersion": "2025-06-18"}}
                    )
                if method == "notifications/initialized":
                    self.send_response(202)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                if method == "tools/call":
                    name = req["params"]["name"]
                    args = req["params"]["arguments"]
                    if name == "memory_write":
                        outer.writes.append(args)
                        outer.pending += 1
                        if not outer.stuck:
                            outer.busy_polls = len(outer.writes) * 3
                            outer.drain_polls = 0
                        return self._send(
                            200,
                            {
                                "jsonrpc": "2.0",
                                "id": req["id"],
                                "result": {"structuredContent": {"accepted": True, "inbox_id": "11111111-1111-1111-1111-111111111111"}},
                            },
                        )
                    if name == "memory_recall":
                        outer.recalls.append(args)
                        if outer.degraded_remaining > 0:
                            outer.degraded_remaining -= 1
                            body = {"degraded": True, "memories": [], "stubs": []}
                        else:
                            body = {"degraded": False, "memories": outer.recall_payload, "stubs": []}
                        return self._send(
                            200, {"jsonrpc": "2.0", "id": req["id"], "result": {"structuredContent": body}}
                        )
                return self._send(400, {"error": "unknown method"})

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def base(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def stop(self) -> None:
        self.server.shutdown()


def http_json(url: str, payload: dict | None = None) -> tuple[int, dict | list, dict]:
    data = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(url, data=data, method="GET" if payload is None else "POST")
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read() or b"null"), dict(resp.headers)
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read() or b"null"), dict(exc.headers)


class ShimTest(unittest.TestCase):
    def setUp(self) -> None:
        self.fake = FakeMem1()
        self.run_dir = tempfile.mkdtemp(prefix="shimrun-")
        self._prev = {k: os.environ.get(k) for k in ("MEM1_BASE_URL", "MEM1_AGENT_TOKEN", "MEM1_ADMIN_TOKEN", "SHIM_DRAIN_TIMEOUT", "SHIM_DRAIN_INTERVAL", "SHIM_DEGRADED_RETRIES")}
        os.environ.update(
            {
                "MEM1_BASE_URL": self.fake.base,
                "MEM1_AGENT_TOKEN": "agent-token",
                "MEM1_ADMIN_TOKEN": "admin-token",
                "SHIM_DRAIN_TIMEOUT": "30",
                "SHIM_DRAIN_INTERVAL": "0.01",
                "SHIM_DEGRADED_RETRIES": "2",
            }
        )
        cfg = shim.Config()
        cfg.run_dir = self.run_dir
        self.bridge = shim.Mem1Bridge(cfg)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), shim.make_handler(self.bridge, cfg))
        self.server.daemon_threads = True
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def tearDown(self) -> None:
        self.server.shutdown()
        self.fake.stop()
        for key, value in self._prev.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value

    # 1. mapping -----------------------------------------------------------
    def test_workspace_mapping_is_legal_and_stable(self) -> None:
        cases = [
            "longmemeval_0f9e4c1a_ab12cd34",
            "locomo_3_ab12cd34",
            "User.With/Illegal Chars",
            "x" * 90,
        ]
        for raw in cases:
            first = workspace_for(raw)
            self.assertEqual(first, workspace_for(raw), "mapping must be deterministic")
            self.assertRegex(first, r"^[a-z0-9][a-z0-9_-]{0,63}$", f"illegal workspace id from {raw!r}")
        self.assertNotEqual(
            workspace_for("x" * 90), workspace_for("x" * 91), "long ids must not collide after truncation"
        )

    # 2. drain -------------------------------------------------------------
    def test_write_drains_curation_before_returning(self) -> None:
        code, body, headers = http_json(
            self.url + "/memories",
            {"messages": [{"role": "user", "content": "I use Postgres 17."}], "user_id": "longmemeval_q1_r1"},
        )
        self.assertEqual(code, 200, body)
        self.assertGreaterEqual(body["drained_s"], 0.0)
        self.assertEqual(self.fake.pending, 0, "shim returned before curation drained")
        self.assertEqual(len(self.fake.writes), 1)
        self.assertIn("user: I use Postgres 17.", self.fake.writes[0]["content"])
        self.assertEqual(self.fake.writes[0]["workspace_id"], "longmemeval_q1_r1")

    def test_drain_timeout_returns_503(self) -> None:
        self.fake.busy_polls = 10**9  # never drains
        self.fake.stuck = True
        os.environ["SHIM_DRAIN_TIMEOUT"] = "0.3"
        cfg = shim.Config()
        cfg.run_dir = self.run_dir
        self.bridge.cfg = cfg
        code, body, headers = http_json(
            self.url + "/memories",
            {"messages": [{"role": "user", "content": "slow"}], "user_id": "u1"},
        )
        self.assertEqual(code, 503, body)
        self.assertIn("Retry-After", headers)
        os.environ["SHIM_DRAIN_TIMEOUT"] = "30"

    # 3. degraded recall ---------------------------------------------------
    def test_degraded_recall_is_retried_then_served(self) -> None:
        self.fake.degraded_remaining = 2
        self.fake.recall_payload = [
            {"memory_id": "m1", "body": "Primary database is PostgreSQL 17."},
            {"memory_id": "m2", "body": "Deploys run on Fridays."},
        ]
        code, body, headers = http_json(self.url + "/search", {"query": "primary db", "user_id": "u2", "limit": 200})
        self.assertEqual(code, 200, body)
        self.assertEqual(len(body), 2)
        self.assertEqual(headers.get("X-Mem1-Served"), "2")
        self.assertEqual(headers.get("X-Mem1-Requested"), "200")

    def test_persistent_degraded_recall_is_refused_not_scored(self) -> None:
        self.fake.degraded_remaining = 99
        code, body, headers = http_json(self.url + "/search", {"query": "q", "user_id": "u3", "limit": 200})
        self.assertEqual(code, 502, body)
        self.assertIn("degraded", json.dumps(body))

    # 4. reporting ---------------------------------------------------------
    def test_served_count_is_labeled_not_requested(self) -> None:
        self.fake.recall_payload = [{"memory_id": f"m{i}", "body": f"fact {i}"} for i in range(7)]
        code, body, headers = http_json(self.url + "/search", {"query": "q", "user_id": "u4", "limit": 200})
        self.assertEqual(code, 200)
        self.assertEqual(headers["X-Mem1-Served"], "7")
        self.assertEqual(headers["X-Mem1-Requested"], "200")

        with open(os.path.join(self.run_dir, "search_journal.jsonl"), encoding="utf-8") as fh:
            rows = [json.loads(line) for line in fh if line.strip()]
        self.assertEqual(rows[-1]["served"], 7)
        self.assertEqual(rows[-1]["requested"], 200)
        self.assertEqual(rows[-1]["ids"], [f"m{i}" for i in range(7)])

    def test_limit_is_only_forwarded_when_enabled(self) -> None:
        os.environ["SHIM_SEND_LIMIT"] = "1"
        cfg = shim.Config()
        cfg.run_dir = self.run_dir
        self.bridge.cfg = cfg
        self.fake.recall_payload = [{"memory_id": "m0", "body": "x"}]
        http_json(self.url + "/search", {"query": "q", "user_id": "u5", "limit": 50})
        self.assertEqual(self.fake.recalls[-1].get("limit"), 50)
        os.environ.pop("SHIM_SEND_LIMIT", None)


if __name__ == "__main__":
    unittest.main(verbosity=2)

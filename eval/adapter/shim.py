#!/usr/bin/env python3
"""mem0-OSS-compatible shim in front of mem1 (MCP-only) for benchmark parity.

The mem0ai/memory-benchmarks harness speaks two plain HTTP routes in `oss` mode:

    POST /memories  {messages:[{role,content}], user_id, timestamp?} -> {"results":[...]}
    POST /search    {query, user_id, limit}                          -> [{memory, score, id}]

mem1 exposes recall/write only as MCP tools over POST /mcp. This shim implements the
two routes and translates to `memory_write` / `memory_recall`, so the competitor's
harness runs byte-identical (`--mem0-host http://127.0.0.1:8899`).

Parity rules enforced here (see eval/adapter/README.md):
  * writes drain mem1's async curation before returning -- otherwise every search
    races ingestion and reads as catastrophic recall loss;
  * a `degraded` recall (fail-open under saturation) is retried, never scored;
  * responses label the number of memories actually served;
  * every search is journalled with retrieved ids so the run can be audited.
"""

from __future__ import annotations

import argparse
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from mapping import MappingStore
from mem1_mcp import Mem1Error, Mem1MCP

MAX_WRITE_BYTES = 65_536
TERMINAL_QUEUE_STATES = {"completed", "cancelled", "discarded"}


class Config:
    def __init__(self) -> None:
        self.listen = os.environ.get("SHIM_LISTEN", "127.0.0.1:8899")
        self.mem1_base = os.environ.get("MEM1_BASE_URL", "http://127.0.0.1:8787").rstrip("/")
        self.agent_token = os.environ.get("MEM1_AGENT_TOKEN", "")
        self.admin_token = os.environ.get("MEM1_ADMIN_TOKEN", "")
        self.max_tokens = int(os.environ.get("SHIM_MAX_TOKENS", "2000"))
        self.send_limit = os.environ.get("SHIM_SEND_LIMIT", "0") == "1"
        self.drain_timeout = float(os.environ.get("SHIM_DRAIN_TIMEOUT", "600"))
        self.drain_interval = float(os.environ.get("SHIM_DRAIN_INTERVAL", "0.15"))
        self.degraded_retries = int(os.environ.get("SHIM_DEGRADED_RETRIES", "3"))
        self.run_dir = os.environ.get("SHIM_RUN_DIR", "")


def rfc3339_from_unix(ts: Any) -> str | None:
    try:
        return datetime.fromtimestamp(int(ts), tz=timezone.utc).isoformat().replace("+00:00", "Z")
    except (TypeError, ValueError, OSError):
        return None


def rfc3339_from_date(value: Any) -> str | None:
    if not isinstance(value, str) or not value.strip():
        return None
    for fmt in ("%Y-%m-%d", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%SZ"):
        try:
            return (
                datetime.strptime(value.strip(), fmt)
                .replace(tzinfo=timezone.utc)
                .isoformat()
                .replace("+00:00", "Z")
            )
        except ValueError:
            continue
    return None


def render_messages(messages: list[dict[str, Any]]) -> str:
    """One memory_write per harness chunk, roles preserved, 64 KiB respected."""
    parts: list[str] = []
    for msg in messages or []:
        role = str(msg.get("role") or "user").strip()
        content = str(msg.get("content") or "").strip()
        if content:
            parts.append(f"{role}: {content}")
    blob = "\n".join(parts)
    encoded = blob.encode("utf-8")
    if len(encoded) > MAX_WRITE_BYTES:
        blob = encoded[: MAX_WRITE_BYTES - 16].decode("utf-8", "ignore") + "\n[truncated]"
    return blob


class Mem1Bridge:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.mcp = Mem1MCP(cfg.mem1_base, cfg.agent_token)
        self.mapping = MappingStore(os.path.join(cfg.run_dir, "workspace_map.json") if cfg.run_dir else None)
        self._journal_lock = threading.Lock()
        if cfg.run_dir:
            os.makedirs(cfg.run_dir, exist_ok=True)

    # -- ops ---------------------------------------------------------------
    def ops_status(self) -> dict[str, Any]:
        url = self.cfg.mem1_base + "/v1/ops/status"
        headers = {"Authorization": f"Bearer {self.cfg.admin_token}"}
        req = urllib.request.Request(url, headers=headers, method="GET")
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.loads(resp.read().decode("utf-8"))

    @staticmethod
    def _drained(status: dict[str, Any]) -> bool:
        if int(status.get("pending_inbox") or 0) > 0:
            return False
        if int(status.get("provisional_inbox") or 0) > 0:
            return False
        for row in status.get("river_queues") or []:
            if str(row.get("state")) in TERMINAL_QUEUE_STATES:
                continue
            if int(row.get("count") or 0) > 0:
                return False
        return True

    def drain(self) -> tuple[bool, float, dict[str, Any]]:
        started = time.monotonic()
        last: dict[str, Any] = {}
        while time.monotonic() - started < self.cfg.drain_timeout:
            try:
                last = self.ops_status()
            except (urllib.error.URLError, json.JSONDecodeError):
                time.sleep(self.cfg.drain_interval)
                continue
            if self._drained(last):
                return True, time.monotonic() - started, last
            time.sleep(self.cfg.drain_interval)
        return False, time.monotonic() - started, last

    # -- routes ------------------------------------------------------------
    def add(self, payload: dict[str, Any]) -> dict[str, Any]:
        user_id = str(payload.get("user_id") or "anonymous")
        workspace = self.mapping.get(user_id)
        content = render_messages(payload.get("messages") or [])
        if not content:
            return {"results": [], "skipped": "empty content"}
        occurred_at = rfc3339_from_unix(payload.get("timestamp")) or rfc3339_from_date(
            payload.get("observation_date")
        )
        args: dict[str, Any] = {"workspace_id": workspace, "content": content}
        if occurred_at:
            args["occurred_at"] = occurred_at
        out = self.mcp.call_tool("memory_write", args)
        return {"results": [{"memory": content, "event": "ADD", "id": str(out.get("inbox_id", ""))}]}

    def search(self, payload: dict[str, Any]) -> list[dict[str, Any]]:
        user_id = str(payload.get("user_id") or "anonymous")
        workspace = self.mapping.get(user_id)
        query = str(payload.get("query") or "")
        requested = int(payload.get("limit") or 0)
        args: dict[str, Any] = {"workspace_id": workspace, "query": query, "max_tokens": self.cfg.max_tokens}
        if self.cfg.send_limit and requested > 0:
            args["limit"] = requested

        attempts = 0
        while True:
            resp = self.mcp.call_tool("memory_recall", args)
            attempts += 1
            if not resp.get("degraded"):
                break
            if attempts > self.cfg.degraded_retries:
                raise Mem1Error("recall stayed degraded; refusing to score an empty bundle")
            time.sleep(0.25 * attempts)

        memories = resp.get("memories") or []
        stubs = resp.get("stubs") or []
        results: list[dict[str, Any]] = []
        for rank, item in enumerate(memories):
            body = str(item.get("body") or "")
            text = body if body else str(item.get("summary_stub") or "")
            if not text:
                continue
            entry: dict[str, Any] = {
                "memory": text,
                "id": str(item.get("memory_id") or ""),
                "rank": rank,
            }
            # mem1 does not serialize RRF scores yet; when it does, emit them under
            # their own name. Never present an RRF score as similarity: harness/judge
            # code that thresholds on `score` would compare incompatible scales.
            rrf = item.get("rrf_score")
            if isinstance(rrf, (int, float)):
                entry["rrf_score"] = float(rrf)
            results.append(entry)
        served = len(results)
        if requested and served > requested:
            results = results[:requested]
            served = len(results)
        served_bytes = sum(len(r["memory"].encode("utf-8")) for r in results)
        self._journal(
            {
                "user_id": user_id,
                "workspace": workspace,
                "query": query,
                "requested": requested,
                "served": served,
                "served_bytes": served_bytes,
                "overflow_stubs": len(stubs),
                "degraded_retries": attempts - 1,
                "ids": [r["id"] for r in results],
            }
        )
        return results

    def _journal(self, entry: dict[str, Any]) -> None:
        if not self.cfg.run_dir:
            return
        entry = dict(entry, ts=datetime.now(timezone.utc).isoformat())
        with self._journal_lock:
            with open(os.path.join(self.cfg.run_dir, "search_journal.jsonl"), "a", encoding="utf-8") as fh:
                fh.write(json.dumps(entry, ensure_ascii=False) + "\n")


def make_handler(bridge: Mem1Bridge, cfg: Config):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:  # quiet by default
            if os.environ.get("SHIM_VERBOSE") == "1":
                super().log_message(fmt, *args)

        # -- helpers --
        def _send(self, code: int, body: Any, extra: dict[str, str] | None = None) -> None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            for key, value in (extra or {}).items():
                self.send_header(key, value)
            self.end_headers()
            self.wfile.write(raw)

        def _read_json(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b"{}"
            return json.loads(raw.decode("utf-8") or "{}")

        def do_GET(self) -> None:  # noqa: N802
            path = urllib.parse.urlparse(self.path).path
            if path in ("/health", "/healthz"):
                try:
                    with urllib.request.urlopen(cfg.mem1_base + "/healthz", timeout=5) as resp:
                        ok = resp.status == 200
                except urllib.error.URLError:
                    ok = False
                return self._send(200 if ok else 503, {"mem1": ok})
            if path == "/shim/runs":
                return self._send(200, {"workspaces": bridge.mapping.snapshot()})
            return self._send(404, {"error": "not found"})

        def do_POST(self) -> None:  # noqa: N802
            path = urllib.parse.urlparse(self.path).path
            try:
                payload = self._read_json()
            except json.JSONDecodeError as exc:
                return self._send(400, {"error": f"bad json: {exc}"})
            try:
                if path == "/memories":
                    out = bridge.add(payload)
                    ok, waited, status = bridge.drain()
                    if not ok:
                        return self._send(
                            503,
                            {
                                "error": "curation drain timeout",
                                "waited_s": round(waited, 2),
                                "pending_inbox": status.get("pending_inbox"),
                            },
                            {"Retry-After": "5"},
                        )
                    out["drained_s"] = round(waited, 3)
                    return self._send(200, out)
                if path == "/search":
                    results = bridge.search(payload)
                    return self._send(
                        200,
                        results,
                        {"X-Mem1-Served": str(len(results)), "X-Mem1-Requested": str(payload.get("limit") or "")},
                    )
            except Mem1Error as exc:
                return self._send(502, {"error": str(exc)}, {"Retry-After": "2"})
            except (urllib.error.URLError, TimeoutError, OSError) as exc:
                return self._send(504, {"error": f"mem1 unreachable: {exc}"}, {"Retry-After": "2"})
            return self._send(404, {"error": "not found"})

    return Handler


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--listen", default=None, help="host:port (default $SHIM_LISTEN or 127.0.0.1:8899)")
    parser.add_argument("--run-dir", default=None, help="directory for workspace_map.json + search_journal.jsonl")
    args = parser.parse_args()

    cfg = Config()
    if args.listen:
        cfg.listen = args.listen
    if args.run_dir:
        cfg.run_dir = args.run_dir
    host, _, port = cfg.listen.rpartition(":")
    bridge = Mem1Bridge(cfg)
    server = ThreadingHTTPServer((host or "127.0.0.1", int(port)), make_handler(bridge, cfg))
    server.daemon_threads = True
    print(
        json.dumps(
            {
                "shim": f"http://{cfg.listen}",
                "mem1": cfg.mem1_base,
                "max_tokens": cfg.max_tokens,
                "send_limit": cfg.send_limit,
                "run_dir": cfg.run_dir or None,
            }
        ),
        flush=True,
    )
    server.serve_forever()


if __name__ == "__main__":
    main()

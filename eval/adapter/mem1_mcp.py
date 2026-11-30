"""Minimal MCP streamable-HTTP client (stdlib only).

Speaks just enough of the MCP protocol to call mem1 tools:
initialize -> notifications/initialized -> tools/call.

The mem1 Go SDK handler replies either as plain JSON or as an SSE stream, so both
framings are parsed here.
"""

from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request
from typing import Any


class Mem1Error(RuntimeError):
    """Raised when the MCP endpoint returns a JSON-RPC or transport error."""


class Mem1MCP:
    def __init__(
        self,
        base_url: str,
        token: str,
        timeout: float = 30.0,
        protocol_version: str = "2025-06-18",
    ) -> None:
        self.endpoint = base_url.rstrip("/") + "/mcp"
        self.token = token
        self.timeout = timeout
        self.protocol_version = protocol_version
        self.session_id: str | None = None
        self._lock = threading.Lock()
        self._next_id = 0
        self._initialized = False

    # -- transport ---------------------------------------------------------
    def _post(self, payload: dict[str, Any]) -> tuple[dict[str, Any] | None, str | None]:
        body = json.dumps(payload).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "Authorization": f"Bearer {self.token}",
        }
        if self.session_id:
            headers["Mcp-Session-Id"] = self.session_id
        req = urllib.request.Request(self.endpoint, data=body, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read()
                ctype = resp.headers.get("Content-Type", "")
                sid = resp.headers.get("Mcp-Session-Id")
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")[:400]
            raise Mem1Error(f"MCP HTTP {exc.code}: {detail}") from exc
        except urllib.error.URLError as exc:
            raise Mem1Error(f"MCP transport error: {exc.reason}") from exc

        if not raw.strip():
            return None, sid
        if "text/event-stream" in ctype:
            return _parse_sse(raw.decode("utf-8", "replace")), sid
        return json.loads(raw.decode("utf-8", "replace")), sid

    def _rpc(self, method: str, params: dict[str, Any] | None = None, notify: bool = False) -> Any:
        with self._lock:
            if notify:
                self._post({"jsonrpc": "2.0", "method": method, "params": params or {}})
                return None
            self._next_id += 1
            rid = self._next_id
            resp, sid = self._post(
                {"jsonrpc": "2.0", "id": rid, "method": method, "params": params or {}}
            )
            if sid:
                self.session_id = sid
            if resp is None:
                raise Mem1Error(f"empty MCP response for {method}")
            if "error" in resp and resp["error"]:
                err = resp["error"]
                raise Mem1Error(f"{method}: {err.get('code')} {err.get('message')}")
            return resp.get("result")

    # -- protocol ----------------------------------------------------------
    def initialize(self) -> None:
        if self._initialized:
            return
        self._rpc(
            "initialize",
            {
                "protocolVersion": self.protocol_version,
                "capabilities": {},
                "clientInfo": {"name": "mem1-parity-shim", "version": "0.1.0"},
            },
        )
        self._rpc("notifications/initialized", notify=True)
        self._initialized = True

    def call_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        self.initialize()
        result = self._rpc("tools/call", {"name": name, "arguments": arguments})
        if not isinstance(result, dict):
            raise Mem1Error(f"{name}: unexpected result shape {type(result).__name__}")
        if result.get("isError"):
            raise Mem1Error(f"{name} returned isError: {result.get('content')}")
        structured = result.get("structuredContent")
        if isinstance(structured, dict) and structured:
            return structured
        # Fall back to the text content block, which mem1 renders as JSON.
        for block in result.get("content") or []:
            if isinstance(block, dict) and block.get("type") == "text":
                try:
                    parsed = json.loads(block.get("text") or "")
                except json.JSONDecodeError:
                    continue
                if isinstance(parsed, dict):
                    return parsed
        raise Mem1Error(f"{name}: no structured content in result")


def _parse_sse(text: str) -> dict[str, Any] | None:
    """Return the last JSON payload carried on the stream's data: lines."""
    last: dict[str, Any] | None = None
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("data:"):
            continue
        chunk = line[len("data:") :].strip()
        if not chunk or chunk == "[DONE]":
            continue
        try:
            parsed = json.loads(chunk)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, dict):
            last = parsed
    return last

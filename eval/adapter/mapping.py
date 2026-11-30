"""Deterministic harness-user -> mem1-workspace mapping.

Benchmark harnesses key memory by `user_id` (e.g. `longmemeval_<qid>_<run>`); mem1
keys by workspace_id matching ^[a-z0-9][a-z0-9_-]{0,63}$ (storage.ValidateWorkspaceID).

Rules:
  * one workspace per harness user_id, created lazily by the first memory_write
    (storage.EnsureWorkspace runs inside the inbox write path);
  * never split a user across workspaces -- that silently partitions memory;
  * the mapping is recorded verbatim in run metadata so a run can be audited.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import threading

VALID = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")


def workspace_for(user_id: str) -> str:
    """Map a harness user_id to a legal, stable workspace id."""
    raw = (user_id or "").strip().lower()
    slug = re.sub(r"[^a-z0-9_-]+", "-", raw).strip("-_")
    if VALID.match(slug) and len(slug) <= 64:
        return slug
    digest = hashlib.sha1(raw.encode("utf-8")).hexdigest()[:12]
    stem = slug[:51].strip("-_") or "ws"
    return f"{stem}-{digest}"[:64]


class MappingStore:
    """Thread-safe, file-backed user_id -> workspace record for one run."""

    def __init__(self, path: str | None = None) -> None:
        self.path = path
        self._lock = threading.Lock()
        self._cache: dict[str, str] = {}
        if path and os.path.exists(path):
            with open(path, "r", encoding="utf-8") as fh:
                self._cache.update(json.load(fh))

    def get(self, user_id: str) -> str:
        with self._lock:
            ws = self._cache.get(user_id)
            if ws is None:
                ws = workspace_for(user_id)
                self._cache[user_id] = ws
                self._flush_locked()
            return ws

    def snapshot(self) -> dict[str, str]:
        with self._lock:
            return dict(self._cache)

    def _flush_locked(self) -> None:
        if not self.path:
            return
        os.makedirs(os.path.dirname(os.path.abspath(self.path)), exist_ok=True)
        tmp = self.path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(self._cache, fh, indent=2, sort_keys=True)
        os.replace(tmp, self.path)

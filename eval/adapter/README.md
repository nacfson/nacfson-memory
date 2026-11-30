# mem0-harness adapter for mem1

Parity harness shim: lets `mem0ai/memory-benchmarks` (OSS mode) evaluate mem1 without
forking the harness. mem1 exposes write/recall only as MCP tools; this shim implements
the two HTTP routes the harness already speaks and translates them.

```
harness --mem0-host http://127.0.0.1:8899
        │  POST /memories {messages,user_id,timestamp}
        │  POST /search   {query,user_id,limit}
        ▼
     shim.py  ── MCP streamable HTTP (POST /mcp) ──▶  mem1 serve
              ── GET /v1/ops/status (drain)      ──▶
```

## Run

```bash
# mem1 (agent token required for /mcp; admin token required for /v1/ops/status)
export MEM1_DATABASE_URL="postgres://mem1:mem1@127.0.0.1:5432/mem1?sslmode=disable"
export MEM1_HTTP_ADDR=127.0.0.1:8787
export MEM1_AGENT_TOKEN=... MEM1_ADMIN_TOKEN=...
./bin/mem1 serve

# shim
export MEM1_BASE_URL=http://127.0.0.1:8787
export MEM1_AGENT_TOKEN=$MEM1_AGENT_TOKEN MEM1_ADMIN_TOKEN=$MEM1_ADMIN_TOKEN
python3 eval/adapter/shim.py --listen 127.0.0.1:8899 --run-dir ./runs/<run-id>

# harness
python -m benchmarks.longmemeval.run --mem0-host http://127.0.0.1:8899 --limit 25
```

Env knobs: `SHIM_MAX_TOKENS` (default 2000), `SHIM_SEND_LIMIT=1` (forward `limit` to
`memory_recall` — only after `RecallRequest.Limit` exists), `SHIM_DRAIN_TIMEOUT`,
`SHIM_DEGRADED_RETRIES`, `SHIM_RUN_DIR`.

## Parity rules this shim enforces

1. **Drain before returning.** mem1 writes are accepted asynchronously (inbox → River →
   curator). `/memories` polls `/v1/ops/status` until `pending_inbox`,
   `provisional_inbox` and all non-terminal queue rows are zero. Without this the
   harness searches mid-curation and the run reads as recall collapse.
2. **Never score a degraded recall.** mem1 recall is fail-open; under saturation it
   returns `degraded` with an empty bundle. The shim retries, then returns 502 so the
   harness records an error instead of a wrong answer.
3. **Label served, not requested.** Every `/search` response carries
   `X-Mem1-Served` / `X-Mem1-Requested`, and the journal records the ids actually
   served. mem1 packs to a token budget, so requested k is not served k.
4. **One workspace per harness user_id.** Deterministic mapping to
   `^[a-z0-9][a-z0-9_-]{0,63}$`, written to `<run-dir>/workspace_map.json`.
   mem1 provisions the workspace on first write (`storage.EnsureWorkspace`), so no
   admin call is needed.
5. **No similarity score is fabricated.** mem1 does not serialize fused RRF scores yet,
   so results carry `rank` only; when a recalled memory exposes `rrf_score` the shim
   forwards it under that name. Never map RRF onto `score` — any consumer that
   thresholds on `score` would compare incompatible scales across systems.

## Harness coupling (re-check on every version bump)

- **Shim output order is the final order.** mem0's client re-sorts results by
  `score` in two places — the OSS normaliser and the formatter in
  `benchmarks/common/mem0_client.py` — and defaults a missing score to `0`. With all
  scores absent, every hit is `0` and the retrieved order survives *only* because
  Python's sort is stable (it is stable even with `reverse=True`). Any tie-break added
  by the harness, or a vendored/updated copy, reorders zero-scored hits and silently
  scrambles every parity number. Re-verify both sort sites when the pinned harness
  changes, and treat the shim's list order as part of the contract.
- **Record the harness commit in run metadata**: `git -C <memory-benchmarks> rev-parse
  HEAD` (the contract above was read at `4b61c5d`). A parity table without the harness
  sha is not reproducible.
- Python byte-code (`__pycache__/`, `*.pyc`) is ignored: stale `.pyc` beside source is
  how a test run reports green against last week's code.

## Known limits (fix before publishing numbers)

- `candidatePoolTop` is 20 and `RecallRequest` has no `Limit`, so cutoffs 50 and 200
  cannot be served honestly. Publish `10,20` only, or land the `Limit` change first.
- `MaxAgentTokens` = 2000 clamps packing; a deep cutoff is filled by the token budget,
  not by the rank list.
- Mock-provider runs (`MEM1_EMBED_PROVIDER=mock`, `MEM1_CURATOR_PROVIDER=mock`) validate
  transport only — the vector channel is meaningless with mock embeddings. Never quote
  accuracy from them.

## Self-test (offline, no keys)

```bash
python3 eval/adapter/test_selftest.py     # 7 tests against a fake mem1
```

Covers mapping legality/determinism, drain-before-return, drain timeout → 503,
degraded retry → served, persistent degraded → 502, served-vs-requested labelling,
and opt-in `limit` forwarding.

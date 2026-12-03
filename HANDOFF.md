# `mem1` (`nacfson-memory`) Continuation Handoff

**Updated:** 2026-11-24 (`HEAD`: `c1c7e26` on `main`)  
**Scope:** Phases 1a, 1b, 2a, and 2b are implemented, verified locally, and committed on `main`. Live external LLM evaluation (`LongMemEval_S` / `MemoryAgentBench`), production deployment/push, and optional v1+ follow-ups remain open.

---

## 1. Current Repository & Environment State

- **Branch / Git History (`main`):** 3 local commits ahead of `origin/main` (`1481c99`), unpushed:
  - `c1c7e26` — `Implement mem1 Phase 2b load/chaos suite, pure-Go BPE optimization, and review fixes` *(current `HEAD`)*
  - `6815956` — `Implement mem1 Phase 2a HTTP/MCP server, CLI subcommands, and wire tests`
  - `b343035` — `Implement mem1 Phase 1b curation, retrieval, eval, and alias compiler`
  - `1481c99` (`origin/main`) — `Implement mem1 Phase 1a core packages, schema migration, and tests`
- **Tracked Working Tree:** Clean (`c1c7e26`).
- **Deliberately Untracked Local Files (leave untouched unless cleaning up):**
  - 8 EGM draft/review Markdown files at repo root: `comprehension_report.md`, `consolidated_review_report.md`, `critic_report.md`, `design_draft.md`, `implementation_readiness_report.md`, `intermediate_zoom_out_report.md`, `verification_review_report.md`, `zoom_out_report.md`
  - Local T3 Code MCP integration files: `.mcp.json` (`http://127.0.0.1:8787/mcp`), `_agents/plugins/mem1/` (`mcp_config.json`, `plugin.json`), plus this `HANDOFF.md`
- **Gitignored Local Artifacts:**
  - Prebuilt static binary at `bin/mem1` (`CGO_ENABLED=0`)
  - Sample stubs in `eval/datasets/` (`longmemeval_s.jsonl` 1,115 B, `memoryagentbench_conflict.jsonl` 1,116 B — replace with full benchmark files before running live evals)
- **Database State:** PostgreSQL 17 container (`podman compose`) is currently **stopped**.
- **Git Author Note:** `user.name` and `user.email` are not configured in `.git/config` or `~/.gitconfig`; prior commits used `-c user.name="nacfson" -c user.email="nacfson@gmail.com"`.

---

## 2. Completed Work & Key Architectural Decisions

All components specified in [docs/designs/mem1-v1-design.md](./docs/designs/mem1-v1-design.md) (`Status: Accepted`) are built:

1. **Zero-SSE Stateless Streamable HTTP MCP (`/mcp`):**
   - `internal/mcpserver/server.go` configures static capabilities (`Tools.ListChanged: false`, `Resources.ListChanged: false`, `Resources.Subscribe: false`) and `mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true}` so MCP clients communicate via stateless `POST /mcp` without opening idle `subscriptions/listen` SSE streams.
   - `MCPDegradedBufferMiddleware` (`internal/httpapi/middleware.go`) buffers JSON `/mcp` responses to inject `X-Memory-Degraded: true` and `Cache-Control: no-store` on degraded recalls, while still flushing explicit `text/event-stream` responses cleanly.
2. **Pure-Go Single-Table `cl100k` BPE (`internal/curation/interfaces.go`):**
   - Replaced `dlclark/regexp2` (which serialized concurrent callers on a mutex and caused `p95 = 2.42s` under 100 concurrent recalls) and eliminated the duplicate `tiktoken-go` rank table in production code (`tiktoken-go` remains test-only in `worker_test.go`).
   - `CountTokens` and `TruncateTokens` share `loadCL100KRanks()`, using `nextCL100KPiece` + stack-allocated `[64][2]int` fast paths (`<= 256` bytes) and an $O(N \log N)$ min-heap (`bytePairMergeLarge`) for longer unbroken runs, verified token-for-token against `tiktoken-go` (`TestCountTokensMatchesTiktokenExact`).
3. **Phase 2 Code Review Hardening (`c1c7e26`):**
   - **Atomic confirmation tokens & row-lock TOCTOU guards:** `ConsumeConfirmToken` runs inside the same `pgx.Tx` as `ManualCreateTx`, `ManualEditTx`, `ManualRevertTx`, and `HardPurgeTx` (`internal/service/memory_service.go`) so failed mutations roll back token consumption; `SoftRetireTx` enforces `ForbidConstitution` and `EditMemoryTx` enforces `RequireCurrentDurability` under `FOR UPDATE` row locks (`internal/storage/manifest.go`).
   - **Accurate `purge` ETag & audit trail:** `HardPurgeTx` populates `InheritGeneral` and `GeneralManifestRevision` so MCP `memory_manage(action="purge")` returns matching `+gen:` ETags; MCP `retire` defaults blank reasons to `"agent_retire"` to distinguish them from admin HTTP `DELETE` (`"manual_retire"`).
   - **HTTP & JSON hardening:** `HostOriginMiddleware` validates HTTP/HTTPS scheme and rejects userinfo on `Origin`; `isMCPPath` unifies `/mcp` matching across all middleware; `bufferedMCPWriter.WriteHeader` preserves the first status code; `http.Server` sets `ReadTimeout: 15s`; `decodeJSONBody` rejects trailing JSON tokens.
   - **Retrieval & load-test tightening:** `estimateMemoryJSONTokens` (`internal/retrieval/packer.go`) uses accurate token counts with `+ 52 + depCount*48` framing overhead and lets the first constitution rule reach exact eviction on `< 160`-token budgets; `TestConcurrencyAndChaos` asserts zero unexpected recall/manage errors (`unexpectedRecallErrs == 0`, `unexpectedManageErrs == 0`, `manageSucceeded > 0`); `README.md` documents actual pool defaults (`serving_max_conns=28`, `curation_max_conns=6`).

---

## 3. Last Observed Verification Baseline

### Verified directly on `HEAD` (`c1c7e26`)
- **Static binary & vet:** `make build` (`ldd bin/mem1` -> `not a dynamic executable`), `go vet ./...`, `go vet -tags="integration load" ./tests/load/...` — **PASS**.
- **Offline race suite (`go test -count=1 -race ./...`):** All 9 tested packages — **PASS**.
- **PG17 integration race suite (`make test-integration`):** All packages — **PASS** (`config`, `embedding`, `security` cached; `cmd/mem1`, `eval`, `curation`, `graph`, `httpapi`, `mcpserver`, `retrieval`, `search`, `service`, `storage` freshly passed with `-race`).
- **Per-package statement coverage (`>= 80.0%` gate):**
  - `internal/config`: `87.6%` *(cached)*
  - `internal/security`: `97.8%` *(cached)*
  - `internal/embedding`: `94.3%` *(cached)*
  - `internal/storage`: `80.2%`
  - `internal/search`: `86.5%`
  - `internal/graph`: `82.6%`
  - `internal/curation`: `85.4%`
  - `internal/retrieval`: `88.3%`
  - `internal/service`: `81.4%`
- **Load, chaos & latency SLO (`make loadtest`):**
  - `TestConcurrencyAndChaos` (`-race`, `62.24s`): **PASS** (`total=8985`, `recalls=6291`, `writes=2245`, `manages=449`, `manageSucceeded=429`, `unexpectedManageErrs=0`, `unexpectedRecallErrs=0`, `degradedRecalls=272`, `writeConflicts=0`, `silentEmpty200=0`, `badDegradedHdrs=0`, `sawProvisional=490`, `failCuratorCalls=3`, post-chaos drain `276.72ms`).
  - `TestRecallLatencySLO` (uninstrumented, 3,000 recalls / 100 concurrent workers, `1.97s`): **PASS** (`p50=46.73ms`, **`p95=67.56ms`**, `p99=87.82ms`, `max=114.71ms` — well below `100ms` `p95` target).

### Verified prior to review fixes (before `c1c7e26`)
- **Live `bin/mem1 serve` container outage/recovery test (`podman compose stop/start postgres`):** Verified `GET /healthz` & `GET /v1/ops/status` transition `200` -> `503` -> `200`, fail-open `/mcp` `memory_recall` returning HTTP `200` with `X-Memory-Degraded: true`, `Cache-Control: no-store`, `"degraded":true`, and automatic post-restart River curation drain. *(Worth a quick re-smoke on `c1c7e26` only if you want post-commit live verification before deployment.)*

---

## 4. Remaining Next Steps

1. **Decide Git Push & Repo Hygiene:**
   - Push `main` (`b343035`, `6815956`, `c1c7e26`) to `origin/main` when ready.
   - Decide whether to remove, archive, or `.gitignore` the 8 untracked EGM `.md` review files, `.mcp.json`, `_agents/plugins/mem1/`, and this `HANDOFF.md`.
2. **Priority 1 Live LLM Quality Evaluation (`mem1 eval`):**
   - Replace the ~1.1 KB stub files in `eval/datasets/` with full `LongMemEval_S` and `MemoryAgentBench` Conflict Resolution JSONL datasets (see [eval/datasets/README.md](./eval/datasets/README.md) for exact JSONL schema).
   - Configure live ZDR-compliant OpenAI-compatible endpoints (`MEM1_CURATOR_*`, `MEM1_EMBED_*` with `MEM1_EMBED_DIM=1536` and `MEM1_EMBED_SPACE_ID`, `MEM1_EVAL_READER_*`, `MEM1_EVAL_JUDGE_*`).
   - Run calibrated check first (`--limit=25`), then full Priority 1 gate:
     ```bash
     ./bin/mem1 eval --suite=longmemeval_s,memoryagentbench_conflict --max-tokens=2000
     ```
     Target gates from design spec: `>= 75%` (`LongMemEval_S`), `>= 85%` (`MemoryAgentBench` Conflict Resolution), `0` token-cap breaches, `0` workspace/constitution boundary violations.
3. **Production / Local Daemon Wiring (`mem1 serve` & MCP Clients):**
   - Start `mem1 serve` with real provider keys and a persistent `MEM1_ADMIN_TOKEN` (and `MEM1_AGENT_TOKEN` if binding non-loopback or hardening local `/mcp`).
   - Attach coding agents via Streamable HTTP (`http://127.0.0.1:8787/mcp`, see `.mcp.json`) or spawn `mem1 mcp-stdio` for stdio clients while `mem1 serve` runs background curation/embedding/provisional-replay workers.
4. **Optional Linter & Post-v1 Enhancements:**
   - Install and run `golangci-lint run ./...` (`golangci-lint` is currently not installed in this environment).
   - Add GitHub Actions CI if deploying remotely.
   - Deferred post-v1 items tracked in `docs/designs/mem1-v1-design.md`: two-stage zero-output-token `DecisionProvider`, `memory_alerts`, and async `ReverifyDependentsJob`.

---

## 5. Quick Resume Commands & Guardrails

### Start PG17, Run Full Test/Load Suite, and Clean Up
```bash
podman compose up -d
export MEM1_DATABASE_URL="postgres://mem1:mem1@127.0.0.1:5432/mem1?sslmode=disable"
make build && ./bin/mem1 migrate
go vet ./... && go vet -tags="integration load" ./tests/load/...
make test
make test-integration
make loadtest
podman compose down
```

### Run Offline Eval Smoke Test (`--mock`)
```bash
podman compose up -d
MEM1_DATABASE_URL="postgres://mem1:mem1@127.0.0.1:5432/mem1?sslmode=disable" ./bin/mem1 migrate
MEM1_DATABASE_URL="postgres://mem1:mem1@127.0.0.1:5432/mem1?sslmode=disable" ./bin/mem1 eval --mock
```

### Run Local Unified Server (Mock Providers)
```bash
MEM1_DATABASE_URL="postgres://mem1:mem1@127.0.0.1:5432/mem1?sslmode=disable" \
MEM1_ADMIN_TOKEN="dev-admin-local" \
MEM1_CURATOR_PROVIDER="mock" \
MEM1_EMBED_PROVIDER="mock" \
./bin/mem1 serve
```

### Guardrails
- **Test DB Isolation:** Integration and load tests (`-tags=integration` / `-tags="integration load"`) execute `TRUNCATE ... RESTART IDENTITY CASCADE` against `MEM1_TEST_DATABASE_URL` (falling back to `MEM1_DATABASE_URL`). **Always set `MEM1_TEST_DATABASE_URL` to a separate scratch database before running tests if you have live memory data in `MEM1_DATABASE_URL`.**
- **Coverage Margin:** `internal/storage` sits at `80.2%` against the `>= 80.0%` per-package gate — pair any new storage queries/branches with `internal/storage/integration_test.go` cases.

---

## 6. Key File Map

| Area | Path |
| :--- | :--- |
| Architecture & Contracts | [docs/designs/mem1-v1-design.md](./docs/designs/mem1-v1-design.md), [README.md](./README.md), [SKILL.md](./_agents/skills/nacfson-memory-elephant/SKILL.md) |
| CLI & Server Entrypoint | [cmd/mem1/main.go](./cmd/mem1/main.go), [cmd/mem1/main_test.go](./cmd/mem1/main_test.go) |
| HTTP API & Middleware | [internal/httpapi/server.go](./internal/httpapi/server.go), [internal/httpapi/middleware.go](./internal/httpapi/middleware.go), [internal/httpapi/handlers.go](./internal/httpapi/handlers.go), [internal/httpapi/api_test.go](./internal/httpapi/api_test.go), [internal/httpapi/api_integration_test.go](./internal/httpapi/api_integration_test.go) |
| MCP Tools & Resource | [internal/mcpserver/server.go](./internal/mcpserver/server.go), [internal/mcpserver/mcp_test.go](./internal/mcpserver/mcp_test.go) |
| Application Service | [internal/service/memory_service.go](./internal/service/memory_service.go), [internal/service/memory_service_test.go](./internal/service/memory_service_test.go), [internal/service/memory_service_integration_test.go](./internal/service/memory_service_integration_test.go) |
| Storage & Migrations | [migrations/0001_init.up.sql](./migrations/0001_init.up.sql), [internal/storage/manifest.go](./internal/storage/manifest.go), [internal/storage/inbox.go](./internal/storage/inbox.go), [internal/storage/tokens.go](./internal/storage/tokens.go), [internal/storage/integration_test.go](./internal/storage/integration_test.go) |
| Curation & Tokenizer | [internal/curation/interfaces.go](./internal/curation/interfaces.go), [internal/curation/worker.go](./internal/curation/worker.go), [internal/curation/fallback.go](./internal/curation/fallback.go), [internal/curation/worker_test.go](./internal/curation/worker_test.go) |
| Retrieval & Packer | [internal/retrieval/packer.go](./internal/retrieval/packer.go), [internal/retrieval/packer_test.go](./internal/retrieval/packer_test.go) |
| Quality Eval Harness | [eval/runner.go](./eval/runner.go), [eval/datasets/README.md](./eval/datasets/README.md) |
| Load & Chaos Suite | [tests/load/concurrency_test.go](./tests/load/concurrency_test.go), [Makefile](./Makefile) |

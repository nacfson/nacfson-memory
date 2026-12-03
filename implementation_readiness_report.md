# Goldfish Review Report — Stage 9 (Implementation Readiness Test)

**Target:** [docs/designs/mem1-v1-design.md](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md) (`DetailedRange`: Lines 651–796, cross-referenced against Lines 1–650)  
**Standards & Lenses:** `implementation-readiness-standard.md` (`egm-implementation-readiness`, `egm-codebase-details`), Style Goldfish vectors (`egm-style`)  
**Verdict:** FAIL — Phasing/build checkpoints, Go `//go:embed` layout, SQL idempotency/purge semantics, Phase A/B worker order, wire/curation DTOs, evaluation specs, and verification gates contain unresolved blockers.

## Reviewer Status

| Reviewer | Scope | Status |
| --- | --- | --- |
| `egm-implementation-readiness` | DetailedRange (Lines 651–796) | completed |
| `egm-codebase-details` | DetailedRange (Lines 651–796) | completed |
| `egm-style` | DetailedRange (Lines 651–796) | completed |

## Prioritized Findings (Blockers -> Major -> Nits)

### 🔴 Blockers

#### [S9-F01] Unbuildable Phasing Checkpoints & Unwired Phase 2 OTel Modifications — Severity: Blocker
* **Source Finding IDs:** `S9-impl-1`, `S9-codebase-6`, `S9-codebase-14`, `S9-codebase-17` (part 3: OTel subpackages), `S9-style-2`
* **Reviewer Lenses:** `egm-implementation-readiness`, `egm-codebase-details`, `egm-style`
* **Affected Scope:** Phasing Overview ([L653](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L653)), Items 1, 3, 22, 25, 26 ([L661](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L661), [L669](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L669), [L747-L770](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L747-L770)), `Verification Plan` ([L777-L793](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L777-L793))
* **Discrepancy Description:** Phase 1a (`Makefile`), Phase 1b (Priority 1 eval exit gate running `./bin/mem1 migrate`, `./bin/mem1 eval`, and HTTP/MCP integration tests), and Phase 2 are described as `"three incremental buildable checkpoints"`, yet `cmd/mem1/main.go` and all 7 test files live in Phase 2, leaving Phases 1a and 1b unbuildable and untestable. Meanwhile, Phase 2 introduces `internal/telemetry/otel.go` requiring spans/metrics inside Phase 1a/1b files (`inbox.go`, `worker.go`, `packer.go`, `memory_service.go`) without `(Modify)` write-allowlist entries or OTel SDK/exporter modules in `go.mod`.
* **Guidance:** Partition `cmd/mem1` (`bootstrap + migrate` in Phase 1a, `eval` in Phase 1b, `serve`/CLI in Phase 2), assign each `*_test.go` file to the phase introducing its package, scope Priority 1 gates strictly to Phase 1 packages, and either declare telemetry hooks in Phase 1a or mark modified files `(Modify)` in Phase 2 with explicit OTel SDK modules.

#### [S9-F02] Invalid `//go:embed` Directory Boundary, Non-Idempotent Migration, and Missing DDL Seed/Compression Statements — Severity: Blocker
* **Source Finding IDs:** `S9-impl-2`, `S9-codebase-3`, `S9-codebase-13` (part 1: `zstd` & `runtime_controls` seed), `S9-style-10`
* **Reviewer Lenses:** `egm-implementation-readiness`, `egm-codebase-details`, `egm-style`
* **Affected Scope:** Items 6 & 7 ([L679-L685](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L679-L685), cross-ref DDL [L175-L396](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L175-L396))
* **Discrepancy Description:** Item 6 creates root `migrations/0001_init.up.sql` without any `migrations/embed.go` in the write allowlist, while Item 7 (`internal/storage/pool.go`) must embed it (`//go:embed` forbids `..` parent traversal). Additionally, Migration `0001` has no `schema_migrations` tracking or `IF NOT EXISTS` guards (breaking repeat runs), omits `ALTER TABLE raw_inbox ALTER COLUMN content SET COMPRESSION zstd` (prose-only at `L396`), omits `workspaces` (`general`) and `runtime_controls` (`default`) seed inserts from the SQL block, and leaves `0001_init.down.sql` interaction with `rivermigrate` unspecified.
* **Guidance:** Add `migrations/embed.go` (or move SQL under `internal/storage/migrations/`), specify idempotent `schema_migrations` / `rivermigrate` behavior, and include `zstd` + seed SQL statements explicitly.

#### [S9-F03] Broken `raw_inbox` `idx_raw_inbox_idempotency` & `InsertInboxAndEnqueueTx` Conflict Contract — Severity: Blocker
* **Source Finding IDs:** `S9-impl-3` (part 1), `S9-codebase-1`
* **Reviewer Lenses:** `egm-implementation-readiness`, `egm-codebase-details`
* **Affected Scope:** Item 6 ([L681](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L681)), Item 9 ([L691-L693](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L691-L693), cross-ref [L195-L221](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L195-L221), [L468](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L468))
* **Discrepancy Description:** `idx_raw_inbox_idempotency` includes `ingested_at` (`DEFAULT now()`), so `InsertInboxAndEnqueueTx`'s `"ON CONFLICT DO NOTHING on idempotency_key"` is rejected by PostgreSQL (missing partition column in conflict target), fails to deduplicate retries across timestamps or month boundaries, and returns zero rows without supplying the existing `{inbox_id, request_id}` required by `memory_write`.
* **Guidance:** Use an unpartitioned `inbox_idempotency` table (or unpartitioned `raw_inbox`) keyed by `(tenant_id, workspace_id, idempotency_key)` storing `{inbox_id, request_id, content_sha256}` and specify duplicate lookup + payload mismatch (`422`) rules.

#### [S9-F04] `HardPurgeTx` FK Constraint Violations, Missing `purged_records` Hash Source, and `status = 'purged'` Contradiction — Severity: Blocker
* **Source Finding IDs:** `S9-impl-3` (part 2), `S9-codebase-2`
* **Reviewer Lenses:** `egm-implementation-readiness`, `egm-codebase-details`
* **Affected Scope:** Items 6 & 10 ([L681](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L681), [L697](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L697), cross-ref [L224-L380](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L224-L380), [L492](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L492))
* **Discrepancy Description:** Foreign keys in `memory_citations`, `memory_edges`, and self-referential `supersedes_*` columns lack `ON DELETE CASCADE`/`SET NULL`, causing `HardPurgeTx` deletions to fail. `memory_manifest` also lacks `content_sha256` (so hashing distilled prose will not suppress `raw_inbox` payloads in `purged_records`), `raw_inbox`/`curation_decisions` cleanup is omitted, and deleting rows contradicts `memory_manifest.status = 'purged'`.
* **Guidance:** Add explicit `ON DELETE` clauses / deletion + nullification order in `HardPurgeTx`, trace `memory_citations` -> `raw_inbox.content_sha256` (plus handle manual entries and redact raw/rationale text), and reconcile `'purged'`.

#### [S9-F05] Phase A/B Vector Recall Ordering Contradiction in `CurateWorkspaceWorker` — Severity: Blocker
* **Source Finding IDs:** `S9-codebase-4`
* **Reviewer Lens:** `egm-codebase-details`
* **Affected Scope:** Item 18 ([L731](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L731), cross-ref [L431-L434](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L431-L434))
* **Discrepancy Description:** Line 431 forbids holding DB connections across external HTTP calls, yet Phase A (short read tx on `curationPool`, L433) must fetch `"top-10 active-manifest hybrid recall for cross-memory contradiction checking"` even though `Embedder.EmbedBatch` does not run until Phase B (L434).
* **Guidance:** Add an explicit lock-free pre-transaction step (e.g., Phase A0: read candidate IDs/texts without holding the tx, call `Embedder.EmbedBatch`, then run Phase A vector + lexical lookup) or clarify lexical-only Phase A candidate retrieval.

#### [S9-F06] Impossible Coverage Gate (`>= 80%`) on `internal/graph` and `-tags=integration`-Only `internal/storage` — Severity: Blocker
* **Source Finding IDs:** `S9-codebase-5`
* **Reviewer Lens:** `egm-codebase-details`
* **Affected Scope:** Item 26 & `Verification Plan` ([L763-L768](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L763-L768), [L780](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L780), [L785](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L785))
* **Discrepancy Description:** Line 780 requires `go test -coverprofile=coverage.out ./internal/...` (without `-tags=integration`) to reach `>= 80%` across `internal/security`, `internal/curation`, `internal/retrieval`, `internal/graph`, and `internal/storage`, yet Item 26 defines zero tests in `internal/graph` and puts all `internal/storage` tests behind `-tags=integration`.
* **Guidance:** Add unit/integration tests for `internal/graph` and specify `-tags=integration` (or per-package `go tool cover -func=coverage.out` assertions) in the coverage gate.

#### [S9-F07] Unspecified Wire Schemas, MCP `stdio` vs HTTP Headers, Missing `internal/server`, and CLI Execution Mode — Severity: Blocker
* **Source Finding IDs:** `S9-impl-4`, `S9-codebase-9`, `S9-codebase-16`
* **Reviewer Lenses:** `egm-implementation-readiness`, `egm-codebase-details`
* **Affected Scope:** Items 20, 23, 24, 25 ([L737-L761](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L737-L761), cross-ref [L161-L163](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L161-L163), [L461-L497](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L461-L497), [L673](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L673))
* **Discrepancy Description:** All 5 MCP tools/resources and 17 HTTP endpoints omit Go DTO field names, validation rules, error status codes, `cursor` encoding, and `ExplainLineage`/`PATCH /v1/ops/controls` contracts. Line 161 cites `internal/server` (absent from Target Files), leaving MCP `stdio` and Streamable HTTP outside `httpapi/middleware.go`'s `512` inflight and `64 KiB` guards; `MEM1_MCP_ADDR` lacks `MEM1_ADMIN_TOKEN` + `Origin`/`Host` validation; HTTP headers (`413`, `503`, `X-Memory-Degraded`, `ETag`) contradict `stdio` MCP transport; and `cmd/mem1/main.go` leaves HTTP-client vs. direct-Postgres CLI execution and exact flags undecided.
* **Guidance:** Define all request/response schemas, status codes, shared admission/size middleware, `MEM1_MCP_ADDR` auth rules, `stdio` JSON-RPC equivalents, and CLI subcommand specs.

#### [S9-F08] Undefined Curation DTOs, Missing `Embedder` Config, Worker Batch Starvation, and Crash/Replay Mechanics — Severity: Blocker
* **Source Finding IDs:** `S9-impl-5`, `S9-codebase-8`, `S9-codebase-11`
* **Reviewer Lenses:** `egm-implementation-readiness`, `egm-codebase-details`
* **Affected Scope:** Items 4, 9, 14–18 ([L671-L673](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L671-L673), [L691-L693](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L691-L693), [L713-L731](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L713-L731), cross-ref [L402-L443](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L402-L443), [L503-L509](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L503-L509))
* **Discrepancy Description:**
  1. `CurateRequest`, `CuratePlan` (including a deterministic `category` field for `ValidatePlan`'s `workspace:general` ban), `ReverifyRequest`, `ReverifyDecision`, `LexicalQuery`, `ScoredHit`, `EdgeWithDrift`, `EdgeRecord`, and `EdgeMutation` omit all struct fields and OpenAI wire format choices (`/chat/completions` vs `/responses`, `MockCurator` rules).
  2. `config.go` omits `MEM1_EMBED_PROVIDER`, `MEM1_EMBED_BASE_URL`, `MEM1_EMBED_MODEL`, `MEM1_EMBED_API_KEY`, OTel exporter vars, and `stdio` mode selection.
  3. `ClaimPendingBatch` (`<= 32 KiB`) starves `33–64 KiB` writes (`MEM1_MAX_WRITE_BYTES`), mixes `agent_private` rows with `workspace` batches, permanently strands `'processing'` rows on crashes, risks River unique-key starvation if `Running` state blocks follow-up enqueues, and leaves `ProvisionalReplaySweeper`, `> 25` dependent draining, `fallback.go` collision-safe `topic_key` rules, and `hourly_token_budget` enforcement unspecified.
* **Guidance:** Specify all Go/JSON DTOs, add `MEM1_EMBED_*` env vars, allow single items up to `MEM1_MAX_WRITE_BYTES`, partition batches by `(visibility_scope, agent_id)`, fix `'processing'` recovery + River `UniqueOpts`, and document fallback/sweeper/budget state machines.

#### [S9-F09] Under-Specified `eval/runner.go` Reader/Judge LLM Pipeline and Dataset Format — Severity: Blocker
* **Source Finding IDs:** `S9-impl-6`, `S9-codebase-7`, `S9-style-4`
* **Reviewer Lenses:** `egm-implementation-readiness`, `egm-codebase-details`, `egm-style`
* **Affected Scope:** Item 21 ([L741-L743](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L741-L743)), `Verification Plan` ([L786-L788](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L786-L788))
* **Discrepancy Description:** `mem1` returns recalled context (`<= 2,000` tokens), not final benchmark answers, yet `mem1 eval` must exit non-zero unless `>= 85%` `MemoryAgentBench` Conflict Resolution and `>= 75%` `LongMemEval_S` accuracy pass. The plan omits dataset schemas/paths, workspace isolation per eval sample, River drain synchronization before recall, Reader LLM + Judge LLM env vars/models/prompts/`temp = 0.0` + 3-seed majority voting (per [evaluation.md](file:///home/nacfson/Projects/nacfson-memory/evaluation.md#L19)), and boundary-violation checks (`CALIBRATE`/`RELOCATE` live-provider prerequisites at the gate).
* **Guidance:** Specify dataset format, River drain helper, Reader/Judge config/prompts/scoring formulas, and automated boundary assertions.

---

### 🟡 Majors

#### [S9-F10] Missing `agent_private` Filtering, Coupled `agent_id IS NULL` Constraint, and Missing `MemoryService` Methods — Severity: Major
* **Source Finding IDs:** `S9-impl-7`, `S9-codebase-10`
* **Reviewer Lenses:** `egm-implementation-readiness`, `egm-codebase-details`
* **Affected Scope:** Items 10, 12, 18–20, 24 ([L695-L739](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L695-L739), [L757](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L757), cross-ref [L449-L487](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L449-L487))
* **Discrepancy Description:** Retrieval/curation methods (`embeddings.go`, `lexical.go`, `packer.go`, `memory_service.go`) omit `(visibility_scope, agent_id)` filtering (`memory_embeddings` lacks those columns), and `memory_manifest` omits requiring `agent_id IS NULL` for `visibility_scope = 'workspace'` (breaking shared-topic coupling). Furthermore, `MemoryService` omits facade methods for `GET /v1/workspaces/{id}/memories`, `POST /v1/workspaces/{id}/preview-context`, and `mem1://workspaces/{id}/constitution`, and `ListAllMemoriesKeyset`/`ListWorkspaceMemories` omit `premise_drifted` joins and filter parameters.
* **Guidance:** Add the `agent_id IS NULL` check on shared rows, pass `(visibility_scope, agent_id)` through retrieval/curation queries, and align `MemoryService` + `manifest.go` methods with all Section 7 endpoints/filters.

#### [S9-F11] Unspecified `tiktoken` Encoding, RRF/Lexical Constants, Query `Embedder` Timeout Collision, and Import Cycle Risk — Severity: Major
* **Source Finding IDs:** `S9-impl-8`, `S9-codebase-12`
* **Reviewer Lenses:** `egm-implementation-readiness`, `egm-codebase-details`
* **Affected Scope:** Items 11, 12, 18, 19 ([L661](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L661), [L699-L705](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L699-L705), [L731-L735](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L731-L735), cross-ref [L448-L459](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L448-L459), [L504](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L504))
* **Discrepancy Description:** `packer.go` omits which `tiktoken-go` BPE encoding is used and how dictionaries load offline; `lexical.go` and `packer.go` omit exact RRF weights (`durable` vs `working` vs `provisional_heuristic`) and `ts_rank_cd`/`pg_trgm` scoring thresholds; remote `Embedder` calls (100–300 ms) collide with `<= 100 ms` `RecallContext` SLA without timeout/fallback rules; edge cases (`max_tokens < 700`, empty query, missing workspace) are undefined; and putting `AccessTouchFlusher` in `curation/worker.go` while `packer.go` pushes to it and `worker.go` imports `retrieval` creates an import cycle.
* **Guidance:** Pin encoding, offline BPE loading, RRF/lexical constants, `Embedder` timeout/lexical-fallback contract, token clamping, and package placement for `AccessTouchFlusher`.

#### [S9-F12] Graph Cycle Scope, `LookupOutgoing` Null-Target Semantics, `Revert` on Pruned Bodies, and NDJSON `5s` Timeout — Severity: Major
* **Source Finding IDs:** `S9-impl-9`, `S9-codebase-13` (part 2: `LookupOutgoing` & `UpsertEdges`)
* **Reviewer Lenses:** `egm-implementation-readiness`, `egm-codebase-details`
* **Affected Scope:** Items 10, 13, 20 ([L695-L697](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L695-L697), [L707-L709](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L707-L709), [L737-L739](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L737-L739), cross-ref [L322-L345](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L322-L345), [L453](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L453), [L488-L490](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L488-L490))
* **Discrepancy Description:** `UpsertEdges` does not restrict cycle detection to `DEPENDS_ON`, define intra-batch cycles, or specify edge replacement/retirement rules on revisions/retirements; `LookupOutgoing` needs `expected_to_rev IS NOT NULL` to avoid false drift on `WIKILINK`/`CONTRADICTS`; `RevertToVersionTx` lacks error behavior for `body_pruned = TRUE` or active `topic_key` collisions; manual mutations omit pre-tx embedding failure rules; and single-query NDJSON export risks hitting `curationPool`'s `5s` statement timeout.
* **Guidance:** Scope cycle checks to `DEPENDS_ON`, guard `expected_to_rev IS NOT NULL`, define `409`/`422` errors for pruned/conflicted reverts, define manual-edit `Embedder` handling, and require chunked keyset cursor queries for NDJSON streaming.

#### [S9-F13] Missing Security Blocklist/Entropy Rules, Test Harness Infrastructure, and `-race` Latency Conflict — Severity: Major
* **Source Finding IDs:** `S9-impl-10`, `S9-codebase-15`, `S9-style-5`, `S9-style-6`
* **Reviewer Lenses:** `egm-implementation-readiness`, `egm-codebase-details`, `egm-style`
* **Affected Scope:** Items 2, 4, 5, 26 ([L663-L677](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L663-L677), [L764-L770](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L764-L770)), `Verification Plan` ([L789-L793](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L789-L793))
* **Discrepancy Description:** `ValidateProviderEndpoint` omits the exact blocked Free-Tier URL patterns; `SecretScrubber` omits `<type>` labels and entropy thresholds/SHA exclusions; `docker-compose.yml` omits DB credentials/DSN; shared PG integration-test cleanup and outage-injection hooks (`Postgres outage`, `Curator outage`) are undefined; `internal/storage/integration_test.go` (`L767`) misassigns HTTP `GET /v1/memories` NDJSON tests belonging in `internal/httpapi/api_test.go` (`CALIBRATE`/`RELOCATE`); and `tests/load/concurrency_test.go` runs `-race` simultaneously with validating `p95 <= 100 ms` tail latency (`CALIBRATE`: `-race` overhead distorts latency timings; also omits arrival rate, duration, and `config`/`graph`/`search`/`export` test coverage).
* **Guidance:** Specify the blocklist, scrubber rules, Compose creds, shared DB test/chaos hooks, move HTTP NDJSON tests to `api_test.go`, separate functional `-race` runs from uninstrumented latency benchmarks, and define load duration/RPS and plain phrasing for `"self-healing replay"` / `"bounded ... export isolation"`.

#### [S9-F14] Overstated `go.mod` Pinning and Unbacked `Go 1.27` Baseline — Severity: Major
* **Source Finding IDs:** `S9-style-3`
* **Reviewer Lens:** `egm-style`
* **Affected Scope:** Item 1 ([L660-L661](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L660-L661))
* **Discrepancy Description (`CALIBRATE`):** Claims `"Declare and pin core dependencies"`, yet omits version tags for 7 of 8 modules and uses an unpinned range (`v1.7.0+`) for `go-sdk`; specifies `Go 1.27` without documenting why (whereas `mem1-architecture-and-research-report.html#L1159` used `Go >=1.23`).
* **Recommendation:** Supply exact module versions or change `"Declare and pin"` to `"Declare"`, and record the `Go 1.27` rationale.

#### [S9-F15] Greenfield Verification Claims Phrased as Completed Results & Unchecked Static Binary / Coverage Commands — Severity: Major
* **Source Finding IDs:** `S9-style-8`
* **Reviewer Lens:** `egm-style`
* **Affected Scope:** Item 25 ([L760](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L760)), `Verification Plan` bullets 1–4 ([L777-L780](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L777-L780))
* **Discrepancy Description (`CALIBRATE`):** Declarative present-tense verbs (`"exits 0 and produces"`, `"passes"`, `"achieves"`) read as observed results on an unbuilt repo; `go build` without `CGO_ENABLED=0` and a linkage check does not guarantee `"one static binary"`; `golangci-lint run ./...` has no config file in Target Scope; and `go test -coverprofile=coverage.out ./internal/...` outputs aggregate coverage rather than enforcing `>= 80%` across 5 named packages.
* **Recommendation:** Use normative gate wording (`"Must exit 0..."`), add `CGO_ENABLED=0` (or narrow to `"single binary"`), note default lint rules, and define exact per-package coverage inspection (`go tool cover -func`).

#### [S9-F16] Defensive Design-Phase Caveat & Overstated Readiness Summary — Severity: Major
* **Source Finding IDs:** `S9-style-1`
* **Reviewer Lens:** `egm-style`
* **Affected Scope:** `## Detailed Implementation Plan` ([L653](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L653))
* **Discrepancy Description (`DROP` / `CALIBRATE`):** `"No production code is generated during this design phase;"` is workflow meta-commentary with no reader/implementer decision (`DROP`), and `"...every file boundary, contract, and verification gate is specified below"` overstates completeness given omitted schemas and gates (`CALIBRATE`).
* **Recommendation:** Replace with `"Planned file boundaries, component responsibilities, and verification gates are outlined below."`

#### [S9-F17] Stale `SITEMAP.md` `"Modify at Step 6"` Entry & Workflow Jargon — Severity: Major
* **Source Finding IDs:** `S9-style-7`, `S9-codebase-17` (part 1), `S9-impl-11` (part 1)
* **Reviewer Lenses:** `egm-style`, `egm-codebase-details`, `egm-implementation-readiness`
* **Affected Scope:** Item 27 ([L773](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L773)), `docs/designs/SITEMAP.md` (`L7`), `mem1-v1-design.md` (`L4`)
* **Discrepancy Description (`CALIBRATE`):** Marks `docs/designs/SITEMAP.md` `"Modify at Step 6 — register this finalized design specification"`, but `SITEMAP.md` line 7 already lists `mem1-v1-design.md`, line 4 of `mem1-v1-design.md` still has `Status: Proposed`, and `"at Step 6"` is internal authoring jargon.
* **Recommendation:** Calibrate to `"Update the docs/designs/SITEMAP.md entry when status transitions from Proposed to Accepted"` (and note updating `_agents/skills/nacfson-memory-elephant/SKILL.md` once Go packages are created).

---

### 🟢 Nits

#### [S9-F18] `MEM1_EMBED_DIM` Config Flag vs Hardcoded `HALFVEC(1536)` DDL & Method/Env Alignment — Severity: Nit
* **Source Finding IDs:** `S9-impl-11` (part 2: `MEM1_EMBED_DIM` & `go.mod` pins), `S9-codebase-17` (parts 2 & 4: `Compose` creds, `SecretScrubber.Scrub` signature vs redaction counts, `GetMemory`/`GetRevisions` vs `GetMemoryWithRevisionsAndCitations`)
* **Reviewer Lenses:** `egm-implementation-readiness`, `egm-codebase-details`
* **Affected Scope:** Items 1, 2, 4, 5, 10, 20 ([L661](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L661), [L665](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L665), [L673](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L673), [L677](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L677), [L697](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L697), [L739](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L739))
* **Guidance:** Explicitly reject `MEM1_EMBED_DIM != 1536` at startup (or remove runtime config until untyped `HALFVEC`), pin `go.mod` tags, align `SecretScrubber.Scrub` (`redactions []Redaction` vs redaction counts), and align `MemoryService` `GetMemory` signatures with `manifest.go`.

#### [S9-F19] Uncalibrated `"tuned"` DB Flags & Filler Word `"exact"` in Migration Description — Severity: Nit
* **Source Finding IDs:** `S9-style-9`, `S9-style-10`
* **Reviewer Lens:** `egm-style`
* **Affected Scope:** Items 2 & 6 ([L665](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L665), [L681](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L681))
* **Recommendation (`CALIBRATE`):** Drop `"tuned"` on `max_connections=100 / shared_buffers=256MB` and replace `"exact 10-table schema from Technical Plan Section 3"` with `"10-table schema from Technical Plan Section 3 (plus workspace/control seeds and zstd compression)"`.

#### [S9-F20] Redundant Phrasing, Leftover Jargon, and Uncalibrated Test Completeness Claims — Severity: Nit
* **Source Finding IDs:** `S9-style-11`, `S9-style-12`, `S9-style-13`
* **Reviewer Lens:** `egm-style`
* **Affected Scope:** Items 12, 15, 17, 19, 21, 23, 24, 26 ([L705](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L705), [L719](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L719), [L727](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L727), [L733-L735](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L733-L735), [L743](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L743), [L752](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L752), [L756](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L756), [L765](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L765), [L768](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L768))
* **Recommendation (`CALIBRATE`):** Remove redundant qualifiers (`"swappable ... interface"`, repeated `"JSON schema"`, `"strictly with"`, `"hard"`/`"strict <= 2,000"`, `"real"`), replace jargon (`"drift hydration"`, `"Day-1"`, `"Localhost-first"`) with plain phrasing, calibrate `"full wire tests"` to `"wire tests"`, and note MCP protocol cases in `mcp_test.go`.

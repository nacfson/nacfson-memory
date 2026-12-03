# Consolidated Goldfish Review Report

* **Target Document:** [docs/designs/mem1-v1-design.md](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md) (`796` lines, `Status: Proposed`)
* **Semantic Split:** Discovered semantic boundary at line 651. FeatureRange: 1..650, DetailedRange: 651..796.
* **Execution Mode:** Consolidated report with all review rubrics (`egm-review` Preset 1 — Uninterrupted Full Flow)
* **`GoldfishContext` (Automatically Included In-Repo Links; Excluded from Stage 6):** [concepts_brief.md](file:///home/nacfson/Projects/nacfson-memory/concepts_brief.md), [docs/designs/SITEMAP.md](file:///home/nacfson/Projects/nacfson-memory/docs/designs/SITEMAP.md), [evaluation.md](file:///home/nacfson/Projects/nacfson-memory/evaluation.md), [mem1-architecture-and-research-report.html](file:///home/nacfson/Projects/nacfson-memory/mem1-architecture-and-research-report.html), [README.md](file:///home/nacfson/Projects/nacfson-memory/README.md)
* **Individual Stage Reports:** [zoom_out_report.md](file:///home/nacfson/Projects/nacfson-memory/zoom_out_report.md) (Stage 5) | [comprehension_report.md](file:///home/nacfson/Projects/nacfson-memory/comprehension_report.md) (Stage 6) | [critic_report.md](file:///home/nacfson/Projects/nacfson-memory/critic_report.md) (Stage 7) | [intermediate_zoom_out_report.md](file:///home/nacfson/Projects/nacfson-memory/intermediate_zoom_out_report.md) (Stage 8) | [implementation_readiness_report.md](file:///home/nacfson/Projects/nacfson-memory/implementation_readiness_report.md) (Stage 9)

---

## Aggregate Reviewer Status

| Stage | Reviewer | Scope | Status |
| --- | --- | --- | --- |
| Stage 5 (Initial Zoom Out) | `egm-zoom-out` | Full file (Lines 1–796) | completed |
| Stage 5 (Initial Strategic) | `egm-inventive-catalyst` | Full file (Lines 1–796) | completed |
| Stage 6 (Comprehension) | `egm-comprehension` | FeatureRange (1–650) & DetailedRange (651–796), isolated | completed |
| Stage 7 (Critic Review) | `egm-design` | FeatureRange (Lines 1–650) | completed |
| Stage 7 (Critic Review) | `egm-structural` | FeatureRange (Lines 1–650) | completed |
| Stage 7 (Critic Review) | `egm-style` | FeatureRange (Lines 1–650) | completed |
| Stage 8 (Intermediate Zoom Out) | `egm-zoom-out` | Full file + Stage 5–7 reports | completed |
| Stage 9 (Implementation Readiness) | `egm-implementation-readiness` | DetailedRange (Lines 651–796) | completed |
| Stage 9 (Codebase Details) | `egm-codebase-details` | DetailedRange (Lines 651–796) | completed |
| Stage 9 (Implementation Style) | `egm-style` | DetailedRange (Lines 651–796) | completed |

**Consolidated Counts:** **9 Blockers**, **15 Majors**, **9 Nits** (`33` consolidated action items tracing `118` raw reviewer findings across Stages 5–9).

---

## Comprehension Paraphrase Check (Stage 6)

**What this proposes**
[mem1-v1-design.md](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md) proposes a greenfield, single-binary Go (`nacfson-memory`) and PostgreSQL 17 long-term memory backend (`mem1`) for heterogeneous AI coding CLIs and web assistants, exposed primarily over MCP for agents and over a localhost-first HTTP JSON API and CLI wrappers for operator observability and manual curation (with no Web UI in v1). Foreground agent writes (`<= 64 KiB`) scrub secrets inline, append lock-free into a monthly-partitioned `raw_inbox` table, and enqueue transactional `riverqueue/river` jobs, while one serialized background `Curator` worker per workspace distills raw turns into coupled topic memories inside `memory_manifest`, tracks per-memory versions and revision-pinned `DEPENDS_ON` edges, and explicitly retires stale `working` notes without TTL timers. Reads run on an isolated `servingPool` (`<= 100 ms`), merge inherited `workspace:general` `constitution` rules with hybrid `pgvector` and `tsvector` recall plus zero-lock `premise_drifted` checks, enforce a hard `<= 2,000` token cap using 1-line `summary_stub` previews, and degrade fail-open on database outages or fall back to `provisional_heuristic` `working` notes when the external `Curator` LLM fails. Implementation proceeds across Priority 1 (storage, dependency graph, and `Curator` quality validated against `LongMemEval_S` and `MemoryAgentBench` Conflict Resolution) and Priority 2 (MCP/HTTP servers, OpenTelemetry tracing, and `>= 100` concurrent load/chaos verification).

**How the existing system works, per this document**
Per [mem1-v1-design.md](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md), no `mem1` production codebase exists yet—all Go packages, SQL migrations, evaluation harnesses, and tests are greenfield (`Create`), `README.md` currently contains greenfield placeholders, and prior repository documents (`concepts_brief.md`, `evaluation.md`, and `mem1-architecture-and-research-report.html`) cover settled design briefs, a failure audit, and a superseded 10-service distributed stack ("Topology B" using Valkey, NATS, Qdrant, Temporal, Neo4j, and S3). Under the status quo and previously evaluated architectures described in **The Problem** and **Alternatives Considered**, user context stays siloed inside separate AI products, synchronous LLM write paths stall active agent turns, and naive synchronous cosine deduplication (`cos >= 0.92`) silently merges contradictory updates. Clock-based TTL expiration creates cache/`ETag` drift and removes still-useful working notes, flat vector stores leave dependent memories unflagged when upstream decisions change, and prior backends either incur multi-service split-brain/operational sprawl (Topology B) or hit single-writer `SQLite WAL` lock contention that fails under `>= 100` concurrent requests.

---

## Consolidated Action Items

### 🔴 Blockers

#### ACT-01 — Fix `raw_inbox` Idempotency Deduplication & Conflict Return Contract
* **Affected Scope:** `Technical Plan §3` (`raw_inbox`, `idx_raw_inbox_idempotency`), `§7A` (`memory_write`), Plan `#6, #7, #9` ([L194-L222](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L194-L222), [L297](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L297), [L396](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L396), [L468](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L468), [L681-L693](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L681-L693))
* **Contributing Raw Findings:** `S5-zoom-out-1`, `S7-design-1`, `S8-zoom-out-1`, `S9-impl-3`, `S9-codebase-1`
* **Issue:** Range-partitioning `raw_inbox` by `ingested_at` (`DEFAULT now()`) forces `idx_raw_inbox_idempotency` onto `(tenant_id, workspace_id, idempotency_key, ingested_at)`. Retries receive new timestamps (bypassing deduplication and cross-month checks), PostgreSQL rejects `ON CONFLICT DO NOTHING on idempotency_key`, and `DO NOTHING` returns 0 rows instead of the original `{inbox_id, request_id}`.
* **Recommendation:** Preferred root fix (Stages 5 & 8): drop monthly range partitioning and its startup/daily partition loop to make `raw_inbox` a normal unpartitioned table with `UNIQUE (workspace_id, idempotency_key) WHERE idempotency_key IS NOT NULL`. Alternatively (Stage 7): add an unpartitioned `inbox_idempotency` table. Either way, return stored `{inbox_id, request_id}` on replay and specify `422` payload-mismatch behavior.

#### ACT-02 — Eliminate `'processing'` Crash Stranding, Phase A/B Ordering Inversion, Batch Starvation & TOCTOU Races
* **Affected Scope:** `Technical Plan §1–§3, §5, §7A–§7B, §8`, Plan `#9, #18` ([L140-L145](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L140-L145), [L165-L169](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L165-L169), [L195-L217](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L195-L217), [L431-L442](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L431-L442), [L471](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L471), [L488-L492](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L488-L492), [L508](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L508), [L693](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L693), [L731](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L731))
* **Contributing Raw Findings:** `S5-zoom-out-8`, `S5-inventive-1`, `S5-inventive-3`, `S6-comp-6`, `S7-design-2`, `S7-design-3`, `S8-zoom-out-1`, `S9-impl-5`, `S9-codebase-4`, `S9-codebase-11`
* **Issue:** (1) Setting `raw_inbox.status = 'processing'` before releasing Phase A DB connections permanently orphans rows if the process crashes mid-Phase B. (2) Phase A executes vector contradiction recall before Phase B calls `Embedder.EmbedBatch`. (3) Phase A references nonexistent `raw_inbox.topic_hint` / `known memory_id`, mixes `source_authority`/`agent_private` rows in one batch, caps batches at `32 KiB` while `memory_write` accepts `64 KiB`, and couples 32 items to a shared poison-pill retry cap. (4) River unique keys can suppress follow-up enqueues if active during `Running`. (5) Phase C applies LLM plans without re-validating concurrent `PATCH`/`revert`/`purge`/worker changes, while manual mutations lack pool assignment (`curationPool`), pre-tx `Embedder` execution, and CAS `expected_version`.
* **Recommendation:** Keep `raw_inbox` in `'pending'` through Phases A–B so River owns job state/retries/discards (removing `'processing'`/`attempt_count`/stale-lease machinery); run pre-tx `Embedder` before Phase A vector lookup; remove stray `topic_hint` wording; allow single writes up to `MEM1_MAX_WRITE_BYTES` with bisection on poison pills; partition batches by `source_authority` (and scope if kept); fix River `UniqueOpts` + Phase C re-enqueue; validate snapshots + `purged_records` inside Phase C's lock; and assign manual embedding mutations to `curationPool` with pre-tx embeddings and CAS `expected_version`.

#### ACT-03 — Reconcile `hard_purge` Deletion Semantics, Foreign Keys & `purged_records.content_sha256`
* **Affected Scope:** `Technical Plan §3` (`memory_manifest.status`, `memory_citations`, `purged_records`), `§5`, `§7B` (`POST /v1/memories/{id}/purge`), Plan `#6, #10` ([L224-L380](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L224-L380), [L433](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L433), [L492](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L492), [L612](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L612), [L681](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L681), [L697](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L697))
* **Contributing Raw Findings:** `S6-comp-3`, `S7-design-6`, `S8-zoom-out-6`, `S9-impl-3`, `S9-codebase-2`
* **Issue:** Foreign keys in `memory_citations`, `memory_edges`, and `memory_manifest.supersedes_*` omit `ON DELETE CASCADE`/`SET NULL`, causing `HardPurgeTx` deletions to fail; deleting rows conflicts with `memory_manifest.status = 'purged'`; and `memory_manifest` lacks `content_sha256`, breaking `purged_records` matching against `raw_inbox` and leaving `raw_inbox.content` / `curation_decisions.rationale` unredacted.
* **Recommendation:** Remove `'purged'` from `memory_manifest.status` and add explicit `ON DELETE` clauses / deletion + nullification order. Inside `HardPurgeTx`, trace `memory_citations` to delete/redact `raw_inbox` rows and `curation_decisions.rationale` atomically (dropping `purged_records` if internal single-PG deletion suffices per `S8-zoom-out-6`, or copying originating `raw_inbox.content_sha256` hashes + hashed manual bodies when external re-ingestion suppression is needed).

#### ACT-04 — Enforce Write Authority by Surface & Fix MCP Auth, `internal/server`, and Multi-CLI `stdio` Conflicts
* **Affected Scope:** `Goals`, `CUJ 1`, `§7A–§7B`, `NFRs`, Plan `#4, #23–#25` ([L39](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L39), [L69](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L69), [L161-L163](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L161-L163), [L463-L475](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L463-L475), [L497](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L497), [L611-L613](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L611-L613), [L673](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L673), [L751-L762](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L751-L762))
* **Contributing Raw Findings:** `S6-comp-6`, `S6-comp-10`, `S7-design-4`, `S7-style-7`, `S8-zoom-out-4`, `S9-impl-4`, `S9-codebase-8`, `S9-codebase-9`, `S9-codebase-16`
* **Issue:** Agent-callable MCP tools accept `'user_explicit'` without server-side credential separation (allowing prompt-injected `constitution` writes and `hard_purge`); `MEM1_MCP_ADDR` (`8788`) lacks `MEM1_ADMIN_TOKEN` + `Origin`/`Host` DNS-rebinding guards; `§2` cites non-existent `internal/server` leaving MCP outside `512` inflight and `64 KiB` (`413`) enforcement; `mem1 serve` collides on HTTP ports/River workers when multiple local CLIs connect via `stdio`; and HTTP headers are promised on `stdio`.
* **Recommendation:** Enforce `agent_observed` strictly on all MCP tools (`memory_write`, `memory_manage`) and keep `constitution` writes + `hard_purge` on CLI and `MEM1_ADMIN_TOKEN`-authenticated operator HTTP APIs (`S8-zoom-out-4`). Mount `/mcp` and `/v1/...` on one `127.0.0.1:8787` HTTP listener with `Origin`/`Host`/Bearer validation and shared admission/payload middleware, add a separate `mem1 mcp-stdio` mode that omits HTTP/workers, and specify JSON-RPC fields for `stdio`.

#### ACT-05 — Resolve `workspace:general` `constitution_only` Inheritance Catch-22 & Workspace ID Naming
* **Affected Scope:** `Goals`, `CUJ 3`, `§3` (`workspaces`, `memory_manifest`), `§6` (`Query 1`), Plan `#6` ([L38-L39](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L38-L39), [L85-L88](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L85-L88), [L184-L186](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L184-L186), [L246](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L246), [L435](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L435), [L450](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L450), [L479-L482](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L479-L482), [L681](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L681))
* **Contributing Raw Findings:** `S6-comp-9`, `S7-design-5`, `S8-zoom-out-5`
* **Issue:** Agent-observed personal profile facts in `workspace:general` are restricted to `durable`/`working`, while project workspaces default to `inherit_general = 'constitution_only'` and `Query 1` reads only `constitution`—making passively learned user preferences invisible inside project sessions. Prose/CUJs also write `` `workspace:general` `` while DDL seeds `'general'`.
* **Recommendation:** Allow project workspaces to inherit `workspace:general` `constitution` + ranked `durable` personal entries (with project-scope precedence and `'none'` opt-out, per `S8-zoom-out-5`), clarify `LongMemEval_S` query workspace targeting, and unify workspace ID format across prose and DDL.

#### ACT-06 — Resolve Remote `Embedder` vs `<= 100 ms` Recall SLA Contradiction & Pipeline `servingPool`
* **Affected Scope:** `Open Questions`, `§1–§2, §5–§6, §8`, `NFRs`, `Verification Plan` ([L63](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L63), [L127-L143](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L127-L143), [L165](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L165), [L449-L453](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L449-L453), [L504](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L504), [L615-L616](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L615-L616), [L735](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L735), [L769](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L769), [L793](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L793))
* **Contributing Raw Findings:** `S5-inventive-2`, `S5-inventive-5`, `S6-comp-5`, `S7-design-9`, `S8-zoom-out-2`, `S9-impl-8`, `S9-codebase-12`
* **Issue:** Remote `/v1/embeddings` calls (`80–300 ms`) break the `<= 100 ms` foreground recall deadline; parallel Queries 1–3 consume 3 `servingPool` connections per recall (~9 max concurrent); `CurateWorkspaceJob` couples `Embedder` outages to 3-attempt `raw_inbox` dead-lettering (`S5-inventive-2`); and `Embedder` outage `degraded` flag behavior on recall is contradictory (`L504` vs `L469`).
* **Recommendation:** Define `<= 100 ms` explicitly as DB recall budget (or specify local sidecar embedder / lexical hot-path semantics without masking it behind a synthetic query LRU cache per `S8-zoom-out-2`), define `Embedder` timeout + `degraded` semantics, execute Queries 1–4 on **1 pipelined `servingPool` connection per `memory_recall`**, and decouple background embedding from `CurateWorkspaceJob` so `Embedder` outages never fail curation.

#### ACT-07 — Simplify `memory_edges` (`DEPENDS_ON` Only) & Resolve `ReverifyDependentsJob` / Drift Bugs
* **Affected Scope:** `Goals`, `CUJ 2`, `§3` (`memory_edges`), `§5–§6, §8`, Plan `#13, #18` ([L40](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L40), [L77-L81](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L77-L81), [L238-L239](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L238-L239), [L321-L345](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L321-L345), [L437-L438](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L437-L438), [L453](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L453), [L509](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L509), [L707-L710](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L707-L710), [L731](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L731))
* **Contributing Raw Findings:** `S5-zoom-out-4`, `S5-inventive-4`, `S6-comp-4`, `S6-comp-7`, `S7-design-8`, `S8-zoom-out-3`, `S9-impl-9`, `S9-codebase-13`
* **Issue:** `WIKILINK` and `CONTRADICTS` have zero writers/readers; `SUPERSEDES` duplicates `memory_manifest` FKs; `LookupOutgoing` lacks `expected_to_rev IS NOT NULL` and attaches superseded `Mem A` instead of `Mem A'`; `UpsertEdges` cycle checks omit `DEPENDS_ON` scoping and intra-batch/replacement rules; additive `revise` edits (`v1 -> v2`) unnecessarily trigger `premise_drifted: true` + `ReverifyDependentsJob` cascades; and `> 25` multi-batch draining lacks cursoring and depth caps.
* **Recommendation:** Restrict `memory_edges` strictly to `DEPENDS_ON` (removing `WIKILINK`/`CONTRADICTS` and duplicate `SUPERSEDES`), have `LookupOutgoing` follow active `superseded_by_memory_id` replacements, scope cycle checks to `DEPENDS_ON` (plus edge uniqueness/retirement on revision/revert), trigger drift + re-verification strictly on `supersede`/`retire`/`revert` (`target.status <> 'active'`, or separate `premise_epoch`), and defer async `ReverifyDependentsJob` cascades or cap at one non-cascading `<= 25` pass (`S8-zoom-out-3`).

#### ACT-08 — Fix Unbuildable Phases, Broken `//go:embed`, Migration Idempotency, OTel Wiring & Coverage Gate
* **Affected Scope:** `Overview`, `Detailed Implementation Plan` Phasing, Items `1, 3, 6, 7, 22, 25, 26`, `Verification Plan` ([L15-L17](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L15-L17), [L175-L396](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L175-L396), [L653-L793](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L653-L793))
* **Contributing Raw Findings:** `S5-zoom-out-1`, `S8-zoom-out-7`, `S9-impl-1`, `S9-impl-2`, `S9-codebase-3`, `S9-codebase-5`, `S9-codebase-6`, `S9-codebase-13`, `S9-codebase-14`, `S9-codebase-17`, `S9-style-2`, `S9-style-8`
* **Issue:** (1) `Makefile` (Phase 1a) and Priority 1 gates (Phase 1b) depend on `cmd/mem1/main.go` and tests placed in Phase 2. (2) `internal/storage/pool.go` cannot `//go:embed` root `migrations/` without `migrations/embed.go` or moving SQL under `internal/storage/`. (3) Migration `0001` lacks `schema_migrations`/`IF NOT EXISTS` and omits prose `zstd` `ALTER TABLE` + `workspaces`/`runtime_controls` seed `INSERT`s and `rivermigrate` down behavior. (4) Phase 2 OTel lacks `(Modify)` allowlist entries on Phase 1 files and SDK/exporter modules in `go.mod`. (5) `go test -coverprofile=coverage.out ./internal/...` without `-tags=integration` gets `0%` on `internal/graph` (0 test files) and `internal/storage` (`-tags=integration` only).
* **Recommendation:** Split `cmd/mem1` and `*_test.go` across phases so each phase builds and passes its scoped tests, add `migrations/embed.go` (or `internal/storage/migrations/`), add idempotent migration tracking + inline `zstd` + seeds, either prune OTel (`S5-zoom-out-7`) or list OTel SDK packages + Phase 2 `(Modify)` targets, and add `internal/graph` tests + `-tags=integration` / per-package coverage inspection in `Verification Plan`.

#### ACT-09 — Define Priority 1 Curation/Eval/Wire Schemas (`CuratePlan`, `ValidatePlan`, `eval/runner.go`, DTOs)
* **Affected Scope:** `Overview`, `§4, §7`, Plan Items `4, 14–16, 20–21, 23–25`, `Verification Plan` ([L16](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L16), [L62](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L62), [L398-L427](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L398-L427), [L461-L497](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L461-L497), [L673](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L673), [L713-L723](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L713-L723), [L737-L762](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L737-L762), [L786-L788](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L786-L788))
* **Contributing Raw Findings:** `S5-zoom-out-1`, `S6-comp-8`, `S8-zoom-out-7`, `S9-impl-4`, `S9-impl-5`, `S9-impl-6`, `S9-codebase-7`, `S9-codebase-8`, `S9-codebase-9`, `S9-codebase-10`, `S9-codebase-11`, `S9-codebase-16`, `S9-style-4`
* **Issue:** Detailed Implementation Plan omits struct/JSON fields for `CurateRequest`, `CuratePlan` (no `category` enum for `ValidatePlan`'s `workspace:general` check; no `revise`-vs-`supersede` rule), `ReverifyRequest`/`ReverifyDecision`, `MEM1_EMBED_*` env vars, all MCP/HTTP DTOs + cursor format + error codes, CLI flags/DB-vs-HTTP mode, and `eval/runner.go` dataset formats, River queue-drain sync, and Reader/Judge LLM configs/prompts/scoring formulas (`MemoryAgentBench` is undefined/unlinked).
* **Recommendation:** Define all Priority 1 Go DTOs, `ValidatePlan` categories, `MEM1_EMBED_*` vars, dataset schemas, River drain waits, and Reader/Judge LLM configs/scoring (`temp = 0.0`, 3-seed protocol, `CALIBRATE`/`RELOCATE` live-provider prerequisites onto the `eval` gate), plus explicit wire schemas for retained v1 endpoints.

---

### 🟡 Majors

#### ACT-10 — Decide on `agent_private` / `visibility_scope` (Drop for v1 vs Enforce Everywhere)
* **Affected Scope:** `Goals`, `§3` (`raw_inbox`, `memory_manifest`, `idx_manifest_coupled_topic_active`), `§6`, Plan `#10–#12, #18–#20` ([L38](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L38), [L199-L252](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L199-L252), [L433-L460](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L433-L460), [L695-L739](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L695-L739))
* **Contributing Raw Findings:** `S6-comp-1`, `S7-design-7`, `S8-zoom-out-5`, `S9-impl-7`, `S9-codebase-10`
* **Issue:** `agent_private`, `visibility_scope`, `actor_id`, and `agent_id` lack prose definitions, `memory_manifest` allows `agent_id IS NOT NULL` on `'workspace'` rows (breaking coupled topics), `agent_private` filters are missing from retrieval/curation/edges/`memory_embeddings`, and zero CUJs use `agent_private`.
* **Recommendation:** Drop `agent_private`/`visibility_scope`/`actor_id` in v1 (`S8-zoom-out-5`, using dedicated workspaces for strict isolation), OR add `CHECK ((visibility_scope = 'workspace' AND agent_id IS NULL) OR (visibility_scope = 'agent_private' AND agent_id IS NOT NULL))` and enforce `(visibility_scope, agent_id)` filters end-to-end.

#### ACT-11 — Simplify `memory_embeddings` vs Clarify `HALFVEC(1536)` & `embedding_space_id` Migration
* **Affected Scope:** `§3` (`memory_embeddings`, `idx_embeddings_active_hnsw`), `§4, §6`, Plan `#10–#11` ([L306-L319](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L306-L319), [L408-L412](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L408-L412), [L451](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L451), [L697-L701](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L697-L701))
* **Contributing Raw Findings:** `S5-zoom-out-3`, `S7-design-11`, `S8-zoom-out-6`
* **Issue:** Keeping a separate `memory_embeddings` table with hardcoded `HALFVEC(1536)` cannot avoid DDL changes on dimension switches while adding join and dual-`status` sync complexity, and changing `MEM1_EMBED_SPACE_ID` hides existing vectors without a re-embedding worker.
* **Recommendation:** Inline nullable `embedding HALFVEC(1536)` and `embedding_space_id` directly on `memory_manifest` with a partial HNSW index (`S5-zoom-out-3`, `S8-zoom-out-6`) and provide an offline `mem1 reindex` CLI, or document the `1536`-dim v1 boundary and online backfill job.

#### ACT-12 — Remove Unread `last_accessed_at` / `AccessTouchFlusher` and Pin Retrieval/Token Packer Constants
* **Affected Scope:** `§1–§3, §6`, `NFRs`, Plan `#1, #10, #12, #18–#19` ([L145](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L145), [L243](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L243), [L448-L459](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L448-L459), [L618](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L618), [L661](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L661), [L697-L705](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L697-L705), [L731-L735](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L731-L735))
* **Contributing Raw Findings:** `S5-zoom-out-2`, `S7-design-7`, `S7-design-14`, `S8-zoom-out-6`, `S9-impl-8`, `S9-codebase-12`
* **Issue:** `last_accessed_at` is never read anywhere in v1 (`AccessTouchFlusher` in `curation/worker.go` also creates an `internal/curation` <-> `internal/retrieval` import cycle); coupled topics lack a per-memory `<= 1,500` token split ceiling (`> 2,000` breaks `memory_expand`); RRF/lexical constants, `max_tokens < 700` clamping, empty-query handling, and `tiktoken` offline dictionary bundling (or lightweight estimator per `S5-zoom-out-9`) are unspecified.
* **Recommendation:** Remove `last_accessed_at` and `AccessTouchFlusher`; cap single-memory body size so `memory_expand` stays within `<= 2,000` tokens; specify exact RRF/lexical weights, `max_tokens` clamping, and offline tokenizer/estimator choice.

#### ACT-13 — Replace or Define `ProvisionalFallback`, `ProvisionalReplaySweeper`, and `runtime_controls.hourly_token_budget`
* **Affected Scope:** `§3` (`runtime_controls`, `idx_manifest_provisional`), `§5, §7B, §8`, `NFRs`, Plan `#10, #17–#18, #20` ([L233](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L233), [L266-L268](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L266-L268), [L382-L389](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L382-L389), [L433-L442](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L433-L442), [L493-L495](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L493-L495), [L503](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L503), [L508](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L508), [L623](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L623), [L725-L731](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L725-L731), [L739](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L739))
* **Contributing Raw Findings:** `S5-zoom-out-6`, `S6-comp-7`, `S6-comp-12`, `S7-design-10`, `S7-style-5`, `S8-zoom-out-1`, `S8-zoom-out-6`, `S9-codebase-11`
* **Issue:** `runtime_controls` (`hourly_token_budget` lacks an index and pause-vs-fallback rules; `PATCH /v1/ops/controls` mentions undocumented replay triggers) and `ProvisionalReplaySweeper` duplicate native River periodic/retry scheduling and risk `topic_key` collisions against verified rows; meanwhile `§8` (`L508`) claims `GET /v1/ops/status` inspects/fixes dead letters when `/v1/ops/status` returns aggregate counts only.
* **Recommendation:** Remove `runtime_controls`, `ProvisionalReplaySweeper`, and synthetic manifest rows in favor of config/env limits + River backoff/periodic jobs (`S5-zoom-out-6`, `S5-zoom-out-8`, `S8-zoom-out-6`), OR specify `provisional:<inbox_id>` keys, half-open breaker probes, budget enforcement + index, and exact dead-letter remediation (`CALIBRATE` `L508`).

#### ACT-14 — Prune Over-Built Priority 2 HTTP/Telemetry Surface or Complete `MemoryService` & Streaming Edge Cases
* **Affected Scope:** `Goals`, `CUJ 4`, `§3, §7A–§7B`, `NFRs`, Plan `#10, #20, #22–#25` ([L41](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L41), [L207](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L207), [L270-L271](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L270-L271), [L364](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L364), [L463-L497](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L463-L497), [L619-L621](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L619-L621), [L697](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L697), [L737-L762](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L737-L762))
* **Contributing Raw Findings:** `S5-zoom-out-7`, `S8-zoom-out-6`, `S9-impl-9`, `S9-codebase-10`
* **Issue:** 17 HTTP endpoints (redundant `/v1/workspaces/{id}/memories` vs `/v1/memories`, `preview-context` vs `memory_recall`, `graph` with no UI, NDJSON export semaphore) + `go.opentelemetry.io/otel` Span Links across 3 tables over-build a personal/single-team single binary. Meanwhile, `MemoryService` omits methods for `/v1/workspaces/{id}/memories`, `preview-context`, and `constitution`; single-query NDJSON exports risk `curationPool`'s `5s` statement timeout; and `RevertToVersionTx` omits errors for `body_pruned = TRUE` and active `topic_key` collisions.
* **Recommendation:** Prune redundant HTTP routes and OTel Span Links (`log/slog` + relational lineage, per `S5-zoom-out-7`, `S8-zoom-out-6`), and document chunked keyset cursoring + pruned/`409` revert errors (plus any missing `MemoryService` methods for retained endpoints).

#### ACT-15 — Control Document Altitude (`Anti-Weeds`) & Remove Single-Implementation / Leaky Go Interfaces
* **Affected Scope:** `Technical Plan §3–§6`, `Detailed Implementation Plan` ([L175-L459](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L175-L459), [L651-L774](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L651-L774))
* **Contributing Raw Findings:** `S5-zoom-out-5`, `S5-zoom-out-9`, `S8-zoom-out-7`
* **Issue:** `§3` embeds 215 lines of literal SQL DDL, `§5–§6` embed low-level tuning snippets, `Detailed Implementation Plan` lists ~60 internal helper function names across 27 Priority 1+2 files before Priority 1 eval is validated, and `LexicalSearcher`, `DependencyIndex` (leaking `*pgx.Tx`), and `SecretScrubber` wrap single implementations prematurely.
* **Recommendation:** Use concrete Go structs for single-implementation components in v1 (free of `*pgx.Tx` leaks on boundaries), and focus architecture sections on logical entities, invariants, interfaces, and Priority 1 eval clarity rather than SQL/helper-method minutiae.

#### ACT-16 — Scope LLM Endpoint Validation Honestly & Tune `SecretScrubber` Deterministically
* **Affected Scope:** `Goals`, `§2`, `NFRs`, Plan `#4, #5` ([L42](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L42), [L163](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L163), [L609-L610](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L609-L610), [L673](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L673), [L677](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L677))
* **Contributing Raw Findings:** `S5-zoom-out-10`, `S7-design-12`, `S8-zoom-out-9`, `S9-impl-10`
* **Issue:** Startup URL inspection cannot distinguish Free-Tier vs Paid ZDR keys hosted on the same provider base URL (and the blocklist is unspecified); `SecretScrubber` skips manual `user_explicit` writes and uses uncalibrated Shannon-entropy redaction that risks corrupting Git commit SHAs, UUIDs, and hex digests.
* **Recommendation:** Replace unenforceable billing-tier URL inference with explicit operator config / ZDR attestation + optional public-free blocklist, scrub manual writes too, and use deterministic prefixed-token/JWT/PEM/DSN regex rules (or explicit SHA/UUID allowlists) with exact `<type>` labels.

#### ACT-17 — Add Consolidated `## Risks & Limits` Section & Complete `The Alternatives Rule` Coverage
* **Affected Scope:** `§8`, `Alternatives Considered`, `NFRs` ([L181-L213](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L181-L213), [L368-L396](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L368-L396), [L433-L458](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L433-L458), [L499-L625](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L499-L625))
* **Contributing Raw Findings:** `S7-design-10`, `S7-design-13`, `S7-struct-3`, `S7-design-16`
* **Issue:** Risks and limits are split between `§8` and `NFRs` and omit LLM token/cost economics, single-workspace curation throughput bounds (`~6–15 writes/sec` vs bursts), strict `<= 2,000` clamping over `constitution` stubs, `workspaces` constraints/auto-provisioning, storage/HNSW RAM limits, and evaluation of coupled topic rows vs atomic facts and `river` vs `PGMQ`/`SKIP LOCKED`.
* **Recommendation:** Add a dedicated `## Risks & Limits` H2 section covering those ceilings/mitigations cleanly and add Alternative entries for coupled topics vs atomic facts and `river` vs lighter PG queues.

#### ACT-18 — Remove Unlinked Maintainer Attribution & Label Mismatches in `Alternatives Considered`
* **Affected Scope:** `Alternatives Considered` (`Alternatives 1–18`, [L512-L603](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L512-L603))
* **Contributing Raw Findings:** `S7-struct-2`, `S7-design-16`, `S7-style-13`
* **Issue:** Every entry uses `"Reason for Rejection: Rejected by author:"` / `"Deferred by author:"` without linked issues/discussions/PRs, violating `feature-spec-standard.md`'s Alternatives Rule, doubling the rejection verb, and mislabeling deferrals (`L562`, `L572`).
* **Recommendation:** Replace with `"**Decision & Rationale:** Rejected — ..."` / `"Deferred — ..."` stating technical/scope trade-offs directly (and linking [concepts_brief.md](file:///home/nacfson/Projects/nacfson-memory/concepts_brief.md)).

#### ACT-19 — Fix `H3` Nesting Under NFRs, Trim `Goals` Duplication, and Correct `#L144-L147` Anchor
* **Affected Scope:** `Goals`, `Non-Goals`, `NFRs`, `Additional Resources`, `Future Improvements` ([L35-L43](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L35-L43), [L49](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L49), [L606](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L606), [L627-L649](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L627-L649))
* **Contributing Raw Findings:** `S7-struct-1`, `S7-struct-4`, `S7-style-6`, `S7-style-10`
* **Issue:** `### Additional Resources` and `### Future Improvements` sit under `## Non-Functional Requirements` despite a section divider; `Goals` repeats Section 1–7 implementation specifics; `Future Improvements` repeats `Non-Goals`/`Alternatives` with vague `"once API contracts stabilize"` caveats (`CALIBRATE`/`DROP`); and [L49](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L49) links `concepts_brief.md#L144-L147` instead of `#L147-L150`.
* **Recommendation:** Promote `Additional Resources` and `Future Improvements` to `H2` (or merge duplicate roadmap bullets into `Non-Goals` with concrete re-entry triggers), make `Goals` outcome-focused, and fix the anchor to `#L147-L150`.

#### ACT-20 — Calibrate Overstated `"Lock-Free"`, `"Everywhere"`, RLS, RPS, and Goroutine/Streaming Claims
* **Affected Scope:** `Overview`, `The Problem`, `Goals`, `CUJ 1–4`, `§1–§3, §7A`, `Alternatives 6, 11, 16`, `NFRs` ([L13-L194](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L13-L194), [L464](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L464), [L542](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L542), [L567](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L567), [L592](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L592), [L615-L617](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L615-L617), [L645](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L645))
* **Contributing Raw Findings:** `S7-style-1`, `S7-style-2`, `S7-style-3`, `S7-style-4`, `S7-style-7`
* **Issue (`CALIBRATE`):** Overstates PG inserts/River uniqueness as `"lock-free"`/`"zero locks"`; claims all tables carry leading `(tenant_id, workspace_id)` keys (`memory_citations` omits both; 6 tables lead with UUIDs); states `max_tokens <= 2,000` holds `"everywhere"` despite HTTP inspection/export exemptions; pairs `<=` with an unbacked `"250–500 RPS"` range; and says HTTP admission avoids `"spawning unbounded goroutines"` and streaming runs `"without spiking Go RAM"`.
* **Recommendation:** Narrow all five claims to accurate mechanisms (append-only without `memory_manifest` row locks; Phase B zero DB connections; exact table/FK scoping; retrieval-only token cap; testable/single RPS gate or drop range; bounded row streaming and handler execution limits).

#### ACT-21 — Complete Test Harness / Chaos Specs, Move HTTP NDJSON Tests to `api_test.go`, and Separate `-race` from Latency Checks
* **Affected Scope:** Plan `#2, #26`, `Verification Plan` ([L665](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L665), [L764-L770](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L764-L770), [L789-L793](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L789-L793))
* **Contributing Raw Findings:** `S9-impl-10`, `S9-codebase-15`, `S9-style-5`, `S9-style-6`
* **Issue:** Compose DB credentials, PG integration-test cleanup, chaos outage-injection mechanisms, arrival rates/durations, and `config`/`graph`/`search`/`export`-semaphore test specs are omitted; `internal/storage/integration_test.go` (`L767`) misassigns HTTP `GET /v1/memories` NDJSON tests belonging in `internal/httpapi/api_test.go` (`CALIBRATE`/`RELOCATE`); and `concurrency_test.go` runs `-race` while gating `p95 <= 100 ms` (`CALIBRATE`), while using `"self-healing replay"` / `"bounded ... export isolation"` jargon.
* **Recommendation:** Specify Compose creds, shared test helpers, chaos hooks, arrival RPS/duration, missing package tests, move HTTP NDJSON tests to `api_test.go`, run `-race` and latency benchmarks separately, and use plain descriptions.

#### ACT-22 — Calibrate `go.mod` Dependency Pinning, Greenfield Gate Verbs, Static Binary Build & Plan Caveat
* **Affected Scope:** `## Detailed Implementation Plan` ([L653](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L653)), Items `1, 25` ([L660-L661](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L660-L661), [L760](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L760)), `Verification Plan` ([L777-L780](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L777-L780))
* **Contributing Raw Findings:** `S9-style-1`, `S9-style-3`, `S9-style-8`, `S9-impl-11`
* **Issue (`DROP` / `CALIBRATE`):** [L653](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L653) includes meta-commentary `"No production code is generated during this design phase;"` (`DROP`) and overstates contract completeness (`CALIBRATE`); `go.mod` claims `"pin"` without versions on 7/8 modules and states `Go 1.27` without justification (`mem1-architecture-and-research-report.html` stated `Go >=1.23`); lines 777–780 use declarative present-tense verbs on an unbuilt repo, promise `"static binary"` without `CGO_ENABLED=0` + linkage check, and invoke `golangci-lint` without specifying defaults/config.
* **Recommendation:** Recast [L653](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L653) cleanly, pin module versions or write `"Declare"` with `Go 1.27` rationale, rewrite gates as `"Must ..."`, add `CGO_ENABLED=0` (or narrow to `"single binary"`), and clarify `golangci-lint` defaults.

#### ACT-23 — Remove Stale `SITEMAP.md` `"Modify at Step 6"` Plan Item & Track `Proposed -> Accepted`
* **Affected Scope:** Document Header ([L4](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L4)), Item `27` ([L773](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L773)), `docs/designs/SITEMAP.md` (`L7`), `_agents/skills/nacfson-memory-elephant/SKILL.md` (`L18`)
* **Contributing Raw Findings:** `S9-style-7`, `S9-codebase-17`, `S9-impl-11`
* **Issue (`CALIBRATE`):** [docs/designs/SITEMAP.md](file:///home/nacfson/Projects/nacfson-memory/docs/designs/SITEMAP.md#L7) already registers `mem1-v1-design.md`, while line 4 still reads `Status: Proposed` and `"at Step 6"` is internal authoring jargon.
* **Recommendation:** Update Item 27 to mark transitioning `Status: Proposed -> Accepted` in `mem1-v1-design.md` and `SITEMAP.md` upon approval (plus updating `_agents/skills/nacfson-memory-elephant/SKILL.md` when packages exist).

#### ACT-24 — Remove `ETag` `304` Short-Circuiting from Query-Parameterized `memory_recall` & Decouple Watermarks
* **Affected Scope:** `CUJ 3`, `Technical Plan §3, §6, §7A` ([L86-L89](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L86-L89), [L187](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L187), [L393](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L393), [L448](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L448), [L454](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L454), [L472](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L472))
* **Contributing Raw Findings:** `S5-inventive-6`, `S6-comp-2`, `S8-zoom-out-8`
* **Issue:** `ETag` encodes only `ws:<ws_rev>+gen:<gen_rev>` without `query` or `max_tokens`, so sending a prior `if_none_match` on a new `memory_recall` query falsely returns `304` (`S6-comp-2`); additionally, a single `manifest_revision` per workspace means `working` writes in `general` bust project caches (`S5-inventive-6`).
* **Recommendation:** Drop `if_none_match` / `304` short-circuiting from parameterized `memory_recall` (emitting `manifest_etag` purely as metadata), keeping `304` strictly for parameterless resources (`mem1://workspaces/{id}/constitution`, `S8-zoom-out-8`), and optionally track `constitution_rev` separately from `manifest_revision`.

---

### 🟢 Nits

#### ACT-25 — Drop Speculative `tenant_id` Go/Index Plumbing or Fix 32-Bit `hashtext` Lock Key
* **Affected Scope:** `Non-Goals` ([L54](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L54)), `§3–§5` ([L173-L438](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L173-L438)), `Alternative 16` ([L592](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L592)), Plan `#8–#10, #13` ([L689-L709](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L689-L709))
* **Contributing Raw Findings:** `S5-zoom-out-11`, `S7-design-15`, `S8-zoom-out-10`
* **Recommendation:** Remove hardcoded `'default'` `tenantID` parameters/indexes from Go interfaces until multi-org SaaS is needed (`S5-zoom-out-11`, `S8-zoom-out-10`), and replace 32-bit `pg_advisory_xact_lock(hashtext(...))` with `SELECT ... FROM workspaces FOR UPDATE` or 64-bit `hashtextextended(..., 0)`.

#### ACT-26 — Document Side-Effects on Manual `POST`/`PATCH` Memory Mutations
* **Affected Scope:** `Technical Plan §7A–§7B`, Plan `#15, #20` ([L471](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L471), [L488-L490](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L488-L490), [L715](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L715))
* **Contributing Raw Findings:** `S6-comp-11`
* **Recommendation:** State explicitly whether `POST /v1/workspaces/{id}/memories` and `PATCH /v1/memories/{id}` call `Embedder` synchronously, derive `topic_key`/`summary_stub`, trigger `ReverifyDependentsJob`, and enforce the `workspace:general` non-technical rule.

#### ACT-27 — Clarify `stdio` JSON-RPC `degraded` & `constitution` Resource PG-Outage Behavior
* **Affected Scope:** `Technical Plan §7A, §8` ([L464-L472](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L464-L472), [L505-L506](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L505-L506))
* **Contributing Raw Findings:** `S7-design-15` (part 2)
* **Recommendation:** Clarify how `(never 200 OK [])` maps over `stdio` JSON-RPC (`degraded: true` / `isError`) and what `mem1://workspaces/{id}/constitution` returns during a PostgreSQL outage.

#### ACT-28 — Relocate Normative Defaults Out of `## Open Questions` & Split CLI Into `#### C. CLI Surface`
* **Affected Scope:** `Open Questions` ([L58-L63](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L58-L63)), `Technical Plan §7B` ([L497](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L497))
* **Contributing Raw Findings:** `S7-struct-5`, `S7-struct-6`, `S7-style-12`
* **Recommendation (`RELOCATE`):** Move `MEM1_HISTORY_RETENTION_N`, eval thresholds, and default embedding/curator model parameters into Architecture/NFRs/Verification so `Open Questions` reads `"None."`, and give CLI subcommands a dedicated `#### C. CLI Surface` subsection.

#### ACT-29 — Expand Historical Terms (`gemini-decision-1`, `TypeSafe Jev`, `Valkey RYOW`) Inline
* **Affected Scope:** `Non-Goals`, `Alternatives`, `Future Improvements` ([L50](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L50), [L52](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L52), [L526](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L526), [L561](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L561), [L640](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L640))
* **Contributing Raw Findings:** `S6-comp-13`
* **Recommendation:** Add brief definitions/links for `gemini-decision-1`, `TypeSafe Jev`, and `Valkey` Read-Your-Own-Writes (`RYOW`) in Topology B.

#### ACT-30 — Calibrate `Overview` Tense, `SQLite WAL` Comparison, and Rollback Caveat
* **Affected Scope:** `Overview` ([L11](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L11)), `The Problem` ([L29](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L29)), `NFRs` ([L625](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L625))
* **Contributing Raw Findings:** `S7-style-8`, `S7-style-9`, `S7-style-11`
* **Recommendation (`CALIBRATE` / `RELOCATE`):** Change `"built in"` to `"to be built in"`, narrow SQLite WAL failure to concurrent *writes* (`SQLITE_BUSY`) + linear vector scans, and replace `"during early development"` with concrete backup vs local down-migration rules.

#### ACT-31 — Align `MEM1_EMBED_DIM` Validation, Compose Env Vars, `SecretScrubber.Scrub`, and `GetMemory` Signatures
* **Affected Scope:** Plan Items `1, 2, 4, 5, 10, 20` ([L312](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L312), [L425](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L425), [L661-L677](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L661-L677), [L697](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L697), [L739](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L739))
* **Contributing Raw Findings:** `S9-impl-11`, `S9-codebase-17`
* **Recommendation:** Reject `MEM1_EMBED_DIM != 1536` at startup (or drop runtime dim configurability), define explicit `docker-compose.yml` Postgres credentials matching the local DSN, align `SecretScrubber.Scrub` (`redactions []Redaction` vs counts) and `MemoryService` `GetMemory` signatures with `manifest.go`.

#### ACT-32 — Normalize Markdown Blank Lines, Heading Spacing & Horizontal Dividers (`Lines 1–650`)
* **Affected Scope:** Lines [15–16](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L15-L16), [60–61](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L60-L61), [107–108](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L107-L108), [392–393](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L392-L393), [463–464](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L463-L464), [474–475](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L474-L475), [510–604](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L510-L604), [627](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L627), [647–649](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L647-L649)
* **Contributing Raw Findings:** `S7-struct-7`
* **Recommendation:** Add blank lines after `#### A.`, `#### B.`, and `### Alternative N:` headings and before lists; normalize double blank lines and horizontal rule dividers.

#### ACT-33 — Strip Subjective Modifiers, Leftover Jargon, Slang & Filler Words (`Lines 13–768`)
* **Affected Scope:** FeatureRange (`L13–619`) and DetailedRange (`L665–768`)
* **Contributing Raw Findings:** `S7-style-14`, `S9-style-9`, `S9-style-10`, `S9-style-11`, `S9-style-12`, `S9-style-13`
* **Recommendation (`CALIBRATE`):** Replace `"return immediately"`, `"naive"`, `"by accident"`/`"by chance"`, `"fast"`, `"lightweight"`, `"inverted to"`, `"3 AM"`, `"minimizes"`, `"faster iteration"`, `"Heavy operational sprawl"`, `"tuned"`, `"exact"`, `"swappable ... interface"`, `"drift hydration"`, `"Day-1"`, `"Localhost-first"`, `"full wire tests"`, and `"strictly"`/`"hard"` filler with direct, factual descriptions (and note MCP protocol cases in `mcp_test.go`).

---

## Traceability Matrix

| Raw Finding ID | Stage & Reviewer | Raw Severity | Consolidated Action ID | Disposition / Merge Note |
| --- | --- | --- | --- | --- |
| `S5-zoom-out-1` | Stage 5 (`egm-zoom-out`) | Blocker | `ACT-01` (also `ACT-08`, `ACT-09`) | Merged into unpartitioned `raw_inbox` idempotency blocker (`ACT-01`) |
| `S5-zoom-out-2` | Stage 5 (`egm-zoom-out`) | Major | `ACT-12` | Merged into `last_accessed_at` / `AccessTouchFlusher` removal |
| `S5-zoom-out-3` | Stage 5 (`egm-zoom-out`) | Major | `ACT-11` | Merged into `memory_embeddings` simplification vs migration path |
| `S5-zoom-out-4` | Stage 5 (`egm-zoom-out`) | Major | `ACT-07` | Merged into `memory_edges` `DEPENDS_ON`-only & cascade simplification |
| `S5-zoom-out-5` | Stage 5 (`egm-zoom-out`) | Major | `ACT-15` | Merged into single-impl Go interfaces & altitude control |
| `S5-zoom-out-6` | Stage 5 (`egm-zoom-out`) | Major | `ACT-13` | Merged into `runtime_controls` / `hourly_token_budget` action |
| `S5-zoom-out-7` | Stage 5 (`egm-zoom-out`) | Major | `ACT-14` | Merged into Priority 2 HTTP/export/OTel pruning action |
| `S5-zoom-out-8` | Stage 5 (`egm-zoom-out`) | Major | `ACT-02` (also `ACT-13`) | Merged into River-owned job state & replay elimination |
| `S5-zoom-out-9` | Stage 5 (`egm-zoom-out`) | Major | `ACT-15` (also `ACT-12`) | Merged into Anti-Weeds DDL/helper-list altitude cleanup |
| `S5-zoom-out-10` | Stage 5 (`egm-zoom-out`) | Nit | `ACT-16` | Merged into `SecretScrubber` & Free-Tier URL validation |
| `S5-zoom-out-11` | Stage 5 (`egm-zoom-out`) | Nit | `ACT-25` | Merged into speculative `tenant_id` Go/index cleanup |
| `S5-inventive-1` | Stage 5 (`egm-inventive-catalyst`) | Major | `ACT-02` | Merged into batch size (`>= MEM1_MAX_WRITE_BYTES`), scope segmentation & poison-pill isolation |
| `S5-inventive-2` | Stage 5 (`egm-inventive-catalyst`) | Major | `ACT-06` | Merged into decoupling `Embedder` failures from curation dead-lettering |
| `S5-inventive-3` | Stage 5 (`egm-inventive-catalyst`) | Major | `ACT-02` | Merged into Phase A/B/C optimistic snapshot & purge fencing |
| `S5-inventive-4` | Stage 5 (`egm-inventive-catalyst`) | Major | `ACT-07` | Merged into preventing additive revisions from triggering false drift cascades |
| `S5-inventive-5` | Stage 5 (`egm-inventive-catalyst`) | Major | `ACT-06` | Merged into 1-connection pipelined `memory_recall` query execution |
| `S5-inventive-6` | Stage 5 (`egm-inventive-catalyst`) | Nit | `ACT-24` | Merged into `ETag` watermark segmentation & read short-circuit scoping |
| `S6-comp-1` | Stage 6 (`egm-comprehension`) | Major | `ACT-10` | Merged into `agent_private`/`visibility_scope`/`actor_id` clarity & isolation |
| `S6-comp-2` | Stage 6 (`egm-comprehension`) | Major | `ACT-24` | Merged into `memory_recall` `ETag` `304` parameter omission |
| `S6-comp-3` | Stage 6 (`egm-comprehension`) | Major | `ACT-03` | Merged into `hard_purge` FK, `status='purged'`, and `purged_records` semantics |
| `S6-comp-4` | Stage 6 (`egm-comprehension`) | Major | `ACT-07` | Merged into `WIKILINK`/`CONTRADICTS` undefined edge semantics |
| `S6-comp-5` | Stage 6 (`egm-comprehension`) | Major | `ACT-06` | Merged into omitted read-path `Embedder` call vs `<= 100 ms` SLA |
| `S6-comp-6` | Stage 6 (`egm-comprehension`) | Major | `ACT-02` (also `ACT-04`) | Merged into missing Phase A inputs & `source_authority` trust boundary |
| `S6-comp-7` | Stage 6 (`egm-comprehension`) | Major | `ACT-07` (also `ACT-13`) | Merged into `ReverifyDependentsJob` cap & `ProvisionalReplaySweeper` mechanics |
| `S6-comp-8` | Stage 6 (`egm-comprehension`) | Major | `ACT-09` | Merged into `eval/runner.go` scoring & `MemoryAgentBench` definition |
| `S6-comp-9` | Stage 6 (`egm-comprehension`) | Major | `ACT-05` | Merged into `workspace:general` vs `'general'` ID & inheritance catch-22 |
| `S6-comp-10` | Stage 6 (`egm-comprehension`) | Major | `ACT-04` (also `ACT-09`) | Merged into `MEM1_MCP_ADDR`, `stdio` conflicts & `MEM1_EMBED_*` config |
| `S6-comp-11` | Stage 6 (`egm-comprehension`) | Nit | `ACT-26` | Mapped to manual `POST`/`PATCH` mutation side-effects |
| `S6-comp-12` | Stage 6 (`egm-comprehension`) | Nit | `ACT-13` | Merged into `hourly_token_budget` & `PATCH /v1/ops/controls` clarity |
| `S6-comp-13` | Stage 6 (`egm-comprehension`) | Nit | `ACT-29` | Mapped to inline definitions for historical terms (`gemini-decision-1`, `TypeSafe Jev`, `RYOW`) |
| `S7-design-1` | Stage 7 (`egm-design`) | Blocker | `ACT-01` | via `S7-F01` |
| `S7-design-2` | Stage 7 (`egm-design`) | Blocker | `ACT-02` | via `S7-F02` |
| `S7-design-3` | Stage 7 (`egm-design`) | Blocker | `ACT-02` | via `S7-F03` |
| `S7-design-4` | Stage 7 (`egm-design`) | Blocker | `ACT-04` | via `S7-F04` |
| `S7-design-5` | Stage 7 (`egm-design`) | Blocker | `ACT-05` | via `S7-F05` |
| `S7-design-6` | Stage 7 (`egm-design`) | Blocker | `ACT-03` | via `S7-F06` |
| `S7-design-7` | Stage 7 (`egm-design`) | Major | `ACT-10` (also `ACT-12`) | via `S7-F07` (coupled `agent_id` + token cap + `agent_private` filters) |
| `S7-design-8` | Stage 7 (`egm-design`) | Major | `ACT-07` | via `S7-F08` |
| `S7-design-9` | Stage 7 (`egm-design`) | Major | `ACT-06` | via `S7-F09` |
| `S7-design-10` | Stage 7 (`egm-design`) | Major | `ACT-17` (also `ACT-13`) | via `S7-F10` (missing limits, quotas, throughput & `constitution` stub bounds) |
| `S7-design-11` | Stage 7 (`egm-design`) | Major | `ACT-11` | via `S7-F11` |
| `S7-design-12` | Stage 7 (`egm-design`) | Major | `ACT-16` | via `S7-F12` |
| `S7-design-13` | Stage 7 (`egm-design`) | Major | `ACT-17` | via `S7-F13` (`The Alternatives Rule` missing entries) |
| `S7-design-14` | Stage 7 (`egm-design`) | Nit | `ACT-12` | via `S7-F24` (`AccessTouchFlusher`) |
| `S7-design-15` | Stage 7 (`egm-design`) | Nit | `ACT-25` (part 1) & `ACT-27` (part 2) | via `S7-F25` (32-bit `hashtext` & `stdio`/resource outage semantics) |
| `S7-design-16` | Stage 7 (`egm-design`) | Nit | `ACT-18` (part 1) & `ACT-17` (part 2) | via `S7-F14` & `S7-F16` |
| `S7-struct-1` | Stage 7 (`egm-structural`) | Major | `ACT-19` | via `S7-F15` (`H3` nesting under NFRs) |
| `S7-struct-2` | Stage 7 (`egm-structural`) | Major | `ACT-18` | via `S7-F14` (author attribution in `Alternatives Considered`) |
| `S7-struct-3` | Stage 7 (`egm-structural`) | Major | `ACT-17` | via `S7-F16` (consolidated `Risks & Limits` section) |
| `S7-struct-4` | Stage 7 (`egm-structural`) | Major | `ACT-19` | via `S7-F17` (`concepts_brief.md#L144-L147` anchor) |
| `S7-struct-5` | Stage 7 (`egm-structural`) | Nit | `ACT-28` | via `S7-F26` (`Open Questions` resolved parameters) |
| `S7-struct-6` | Stage 7 (`egm-structural`) | Nit | `ACT-28` | via `S7-F27` (CLI `#### C` subsection) |
| `S7-struct-7` | Stage 7 (`egm-structural`) | Nit | `ACT-32` | via `S7-F28` (Markdown spacing & dividers) |
| `S7-style-1` | Stage 7 (`egm-style`) | Major | `ACT-20` | via `S7-F18` (`"lock-free"` calibration) |
| `S7-style-2` | Stage 7 (`egm-style`) | Major | `ACT-20` | via `S7-F19` (schema & RLS calibration) |
| `S7-style-3` | Stage 7 (`egm-style`) | Major | `ACT-20` | via `S7-F20` (`max_tokens <= 2,000` `"everywhere"` calibration) |
| `S7-style-4` | Stage 7 (`egm-style`) | Major | `ACT-20` | via `S7-F21` (`<= 250–500 RPS` calibration) |
| `S7-style-5` | Stage 7 (`egm-style`) | Major | `ACT-13` | via `S7-F22` (`GET /v1/ops/status` remediation calibration) |
| `S7-style-6` | Stage 7 (`egm-style`) | Major | `ACT-19` | via `S7-F15` (`Goals` bloat & `Future Improvements` caveats) |
| `S7-style-7` | Stage 7 (`egm-style`) | Major | `ACT-20` (also `ACT-04`) | via `S7-F23` (`RAM`, `goroutines`, `stdio` headers calibration) |
| `S7-style-8` | Stage 7 (`egm-style`) | Nit | `ACT-30` | via `S7-F29` (`"built in"` tense) |
| `S7-style-9` | Stage 7 (`egm-style`) | Nit | `ACT-30` | via `S7-F30` (SQLite WAL claim) |
| `S7-style-10` | Stage 7 (`egm-style`) | Nit | `ACT-19` | via `S7-F17` (anchor fix) |
| `S7-style-11` | Stage 7 (`egm-style`) | Nit | `ACT-30` | via `S7-F31` (rollback caveat) |
| `S7-style-12` | Stage 7 (`egm-style`) | Nit | `ACT-28` | via `S7-F26` (`Open Questions` relocation) |
| `S7-style-13` | Stage 7 (`egm-style`) | Nit | `ACT-18` | via `S7-F14` (attribution/deferral labels) |
| `S7-style-14` | Stage 7 (`egm-style`) | Nit | `ACT-33` | via `S7-F32` (tone, slang, filler cleanup) |
| `S8-zoom-out-1` | Stage 8 (`egm-zoom-out`) | Blocker | `ACT-01`, `ACT-02`, `ACT-13` | Root simplification of `raw_inbox`, River state ownership & multi-worker plumbing |
| `S8-zoom-out-2` | Stage 8 (`egm-zoom-out`) | Blocker | `ACT-06` | Root SLA framing + 1-connection recall pipelining (rejecting LRU query cache patch) |
| `S8-zoom-out-3` | Stage 8 (`egm-zoom-out`) | Blocker | `ACT-07` | Root simplification of `memory_edges` & termination-only drift/reverification |
| `S8-zoom-out-4` | Stage 8 (`egm-zoom-out`) | Major | `ACT-04` | Root surface-enforced `user_explicit`, unified port `8787` & `mem1 mcp-stdio` |
| `S8-zoom-out-5` | Stage 8 (`egm-zoom-out`) | Major | `ACT-05`, `ACT-10` | Inherit `general` `constitution`+`durable`; drop speculative `agent_private` in v1 |
| `S8-zoom-out-6` | Stage 8 (`egm-zoom-out`) | Major | `ACT-03`, `ACT-11`, `ACT-12`, `ACT-13`, `ACT-14` | Carry-forward YAGNI cuts (`hard_purge`, inline vectors, pruned HTTP/ops/`otel`) |
| `S8-zoom-out-7` | Stage 8 (`egm-zoom-out`) | Major | `ACT-08`, `ACT-09`, `ACT-15` | Priority 1 eval/contract focus vs premature DDL/helper weeds |
| `S8-zoom-out-8` | Stage 8 (`egm-zoom-out`) | Nit | `ACT-24` | Remove `if_none_match` `304` from parameterized `memory_recall` |
| `S8-zoom-out-9` | Stage 8 (`egm-zoom-out`) | Nit | `ACT-16` | Deterministic regex scrubbing + explicit ZDR config over entropy/URL lists |
| `S8-zoom-out-10` | Stage 8 (`egm-zoom-out`) | Nit | `ACT-25` | Remove speculative `'default'` `tenantID` Go/index boilerplate |
| `S9-impl-1` | Stage 9 (`egm-implementation-readiness`) | Blocker | `ACT-08` | via `S9-F01` |
| `S9-impl-2` | Stage 9 (`egm-implementation-readiness`) | Blocker | `ACT-08` | via `S9-F02` |
| `S9-impl-3` | Stage 9 (`egm-implementation-readiness`) | Blocker | `ACT-01` (part 1) & `ACT-03` (part 2) | via `S9-F03` & `S9-F04` |
| `S9-impl-4` | Stage 9 (`egm-implementation-readiness`) | Blocker | `ACT-04` & `ACT-09` | via `S9-F07` (wire DTOs, `stdio` headers, `internal/server`, CLI mode) |
| `S9-impl-5` | Stage 9 (`egm-implementation-readiness`) | Blocker | `ACT-02` & `ACT-09` | via `S9-F08` (Curation DTOs, `MEM1_EMBED_*`, worker batch/crash/River gaps) |
| `S9-impl-6` | Stage 9 (`egm-implementation-readiness`) | Blocker | `ACT-09` | via `S9-F09` (`eval/runner.go` & dataset/Judge specs) |
| `S9-impl-7` | Stage 9 (`egm-implementation-readiness`) | Major | `ACT-10` | via `S9-F10` (`agent_private` filters & `agent_id IS NULL`) |
| `S9-impl-8` | Stage 9 (`egm-implementation-readiness`) | Major | `ACT-06` & `ACT-12` | via `S9-F11` (`tiktoken`, RRF constants, query embedder deadline, clamping) |
| `S9-impl-9` | Stage 9 (`egm-implementation-readiness`) | Major | `ACT-07` & `ACT-14` | via `S9-F12` (graph cycle scope, pruned `revert`, NDJSON `5s` timeout) |
| `S9-impl-10` | Stage 9 (`egm-implementation-readiness`) | Major | `ACT-16` & `ACT-21` | via `S9-F13` (security blocklist/entropy & test/chaos harness gaps) |
| `S9-impl-11` | Stage 9 (`egm-implementation-readiness`) | Nit | `ACT-23` (part 1) & `ACT-31` (part 2) | via `S9-F17` & `S9-F18` (`SITEMAP.md`, `MEM1_EMBED_DIM`, `go.mod` pins) |
| `S9-codebase-1` | Stage 9 (`egm-codebase-details`) | Blocker | `ACT-01` | via `S9-F03` |
| `S9-codebase-2` | Stage 9 (`egm-codebase-details`) | Blocker | `ACT-03` | via `S9-F04` |
| `S9-codebase-3` | Stage 9 (`egm-codebase-details`) | Blocker | `ACT-08` | via `S9-F02` |
| `S9-codebase-4` | Stage 9 (`egm-codebase-details`) | Blocker | `ACT-02` | via `S9-F05` (`Phase A` recall before `Phase B` `EmbedBatch`) |
| `S9-codebase-5` | Stage 9 (`egm-codebase-details`) | Blocker | `ACT-08` | via `S9-F06` (`>= 80%` coverage impossible on `graph` / `-tags=integration` `storage`) |
| `S9-codebase-6` | Stage 9 (`egm-codebase-details`) | Major | `ACT-08` | via `S9-F01` (unbuildable Phase 1a/1b checkpoints) |
| `S9-codebase-7` | Stage 9 (`egm-codebase-details`) | Major | `ACT-09` | via `S9-F09` (`eval/runner.go` contracts) |
| `S9-codebase-8` | Stage 9 (`egm-codebase-details`) | Major | `ACT-04` & `ACT-09` | via `S9-F08` (`MEM1_EMBED_*`, `MEM1_MCP_ADDR` auth, `ValidateProviderEndpoint`) |
| `S9-codebase-9` | Stage 9 (`egm-codebase-details`) | Major | `ACT-04` & `ACT-09` | via `S9-F07` (`internal/server`, missing MCP/HTTP DTOs) |
| `S9-codebase-10` | Stage 9 (`egm-codebase-details`) | Major | `ACT-14` & `ACT-10` | via `S9-F10` (missing `MemoryService` & filtered `manifest.go` methods) |
| `S9-codebase-11` | Stage 9 (`egm-codebase-details`) | Major | `ACT-02`, `ACT-09`, `ACT-13` | via `S9-F08` (`'processing'` orphan, River unique key, fallback/sweeper/budget) |
| `S9-codebase-12` | Stage 9 (`egm-codebase-details`) | Major | `ACT-06` & `ACT-12` | via `S9-F11` (RRF/lexical constants, `tiktoken`, `AccessTouchFlusher` cycle) |
| `S9-codebase-13` | Stage 9 (`egm-codebase-details`) | Major | `ACT-08` (part 1) & `ACT-07` (part 2) | via `S9-F02` (`zstd`/`runtime_controls` seed) & `S9-F12` (`LookupOutgoing`/`UpsertEdges`) |
| `S9-codebase-14` | Stage 9 (`egm-codebase-details`) | Major | `ACT-08` | via `S9-F01` (Phase 2 OTel `(Modify)` targets missing) |
| `S9-codebase-15` | Stage 9 (`egm-codebase-details`) | Major | `ACT-21` | via `S9-F13` (shared test/chaos infrastructure & HTTP NDJSON test location) |
| `S9-codebase-16` | Stage 9 (`egm-codebase-details`) | Major | `ACT-04` & `ACT-09` | via `S9-F07` (CLI direct-PG vs HTTP mode & flags) |
| `S9-codebase-17` | Stage 9 (`egm-codebase-details`) | Nit | `ACT-23`, `ACT-31`, `ACT-08` | via `S9-F17`, `S9-F18`, `S9-F01` (`SITEMAP`/`SKILL`, Compose, OTel modules, `Scrub`/`GetMemory`) |
| `S9-style-1` | Stage 9 (`egm-style`) | Major | `ACT-22` | via `S9-F16` (`DROP` / `CALIBRATE` on L653) |
| `S9-style-2` | Stage 9 (`egm-style`) | Major | `ACT-08` | via `S9-F01` (`CALIBRATE` checkpoint readiness & Phase 1 HTTP/MCP gate scope) |
| `S9-style-3` | Stage 9 (`egm-style`) | Major | `ACT-22` | via `S9-F14` (`CALIBRATE` unpinned `go.mod` & `Go 1.27` rationale) |
| `S9-style-4` | Stage 9 (`egm-style`) | Major | `ACT-09` | via `S9-F09` (`CALIBRATE`/`RELOCATE` live provider/judge prerequisites on `eval`) |
| `S9-style-5` | Stage 9 (`egm-style`) | Major | `ACT-21` | via `S9-F13` (`CALIBRATE`/`RELOCATE` HTTP NDJSON test to `api_test.go`) |
| `S9-style-6` | Stage 9 (`egm-style`) | Major | `ACT-21` | via `S9-F13` (`CALIBRATE` `-race` vs latency gate & load jargon) |
| `S9-style-7` | Stage 9 (`egm-style`) | Major | `ACT-23` | via `S9-F17` (`CALIBRATE` stale `SITEMAP` `"at Step 6"`) |
| `S9-style-8` | Stage 9 (`egm-style`) | Major | `ACT-22` & `ACT-08` | via `S9-F15` (`CALIBRATE` greenfield verbs, `CGO_ENABLED=0`, lint config, coverage command) |
| `S9-style-9` | Stage 9 (`egm-style`) | Nit | `ACT-33` | via `S9-F19` (`CALIBRATE` `"tuned"` DB flags) |
| `S9-style-10` | Stage 9 (`egm-style`) | Nit | `ACT-33` & `ACT-08` | via `S9-F19` (filler `"exact"`) & `S9-F02` (seed + `zstd`) |
| `S9-style-11` | Stage 9 (`egm-style`) | Nit | `ACT-33` | via `S9-F20` (`"swappable ... interface"`, repeated `"JSON schema"`) |
| `S9-style-12` | Stage 9 (`egm-style`) | Nit | `ACT-33` | via `S9-F20` (filler + `"drift hydration"`) |
| `S9-style-13` | Stage 9 (`egm-style`) | Nit | `ACT-33` | via `S9-F20` (`"Day-1"`, `"Localhost-first"`, `"full wire tests"`) |

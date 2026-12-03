# mem1 (`nacfson-memory` v1): Curated Cross-Agent Memory Backend

*   **Author:** nacfson
*   **Status:** Draft
*   **Date:** 2026-11-23

--------------------------------------------------------------------------------

## Overview

`mem1` (built in the `nacfson-memory` repository and Go module) is a single-binary Go and PostgreSQL 17 backend that refines raw session context from heterogeneous AI agents—such as local coding CLIs (Claude Code, Cursor, Codex CLI) and web assistants (ChatGPT, Claude Web, Grok)—into structured long-term memory for a personal or single-team deployment.

Agents interact over MCP (`modelcontextprotocol/go-sdk v1.7.0+`) as the primary Day-1 interface, while operators, scripts, CLI wrappers, and future dashboards inspect and manually edit memory state through a localhost-first HTTP JSON Observability & Manual Curation API (with no Web UI built in v1). Foreground agent writes append lock-free into a PostgreSQL inbox and return immediately; reads stay fail-open within a strict `<= 2,000` token cap. A single serialized background curation worker per workspace distills noisy transcripts, couples updates on the same project topic into one shared memory, maintains revision-pinned dependency links, and retires outdated temporary notes explicitly without time-based expiration timers.

Implementation follows a strict two-layer sequence within this unified v1 blueprint:
1.  **Priority 1 (Context-to-Memory Refinement & Storage Organization):** Deliver PostgreSQL 17 storage, unified workspace scoping, revision-pinned dependency tracking, and the background `Curator` pipeline, validated against `LongMemEval_S` and the `MemoryAgentBench` Conflict Resolution slice under `<= 2,000` tokens.
2.  **Priority 2 (`>= 100` Concurrent Serving & Observability API):** Harden the Go MCP server, localhost HTTP Observability & Manual Curation API (including cross-workspace `GET /v1/memories` export), split connection pools, safe degradation paths, and open-loop `>= 100` concurrent request load verification.

This document formalizes the decisions settled in [concepts_brief.md](./concepts_brief.md) and supersedes the 10-service Topology B blueprint in [mem1-architecture-and-research-report.html](./mem1-architecture-and-research-report.html) while incorporating the failure audit in [evaluation.md](./evaluation.md).

## The Problem

Engineers who use multiple coding CLIs and web assistants across projects hit five recurring memory failures today:

1.  **Fragmented per-tool silos:** Context shared in Claude Code, Cursor, Codex CLI, ChatGPT, Claude Web, or Grok stays locked inside each vendor's product. Users repeat the same personal preferences and project architecture choices every time they switch tools.
2.  **Blocking writes and silent deduplication errors:** Calling an LLM synchronously on the write path stalls active agent turns, while naive synchronous cosine deduplication (`cos >= 0.92`, audited in [evaluation.md](./evaluation.md)) silently merges contradictory numeric or configuration updates instead of replacing them.
3.  **Clock-driven expiration bugs:** Time-based TTL expiration deletes still-useful project working notes on arbitrary timers and creates clock-versus-`ETag` drift between cached reads and expired records.
4.  **Orphaned downstream assumptions:** When a core project decision changes (for example, switching from SQLite to PostgreSQL 17), downstream notes that relied on the old choice (such as SQLite locking flags or local `.db` backup scripts) remain active and unflagged in flat vector stores until a later conversation catches them by accident.
5.  **Operational sprawl versus observability gaps:** Distributed multi-service stacks (Valkey, NATS, Qdrant, Temporal, Neo4j, S3) add heavy operational overhead for a personal or single-team deployment, while simpler local stores (SQLite WAL) fail under `>= 100` concurrent requests and lack structured APIs to inspect why a memory exists, how notes depend on each other, or how to revert a single bad curation pass.

**Proposed Solution:** Run a single Go binary (`mem1`) backed by a single PostgreSQL 17 node. Decouple fast, lock-free foreground inbox appends from a serialized per-workspace background `Curator` worker so agents never block or hit synchronous write conflicts. Separate personal profile context (`workspace:general`, never storing technical decisions) from project workspaces (`workspace:<id>`, where contributors couple updates onto one shared topic memory), track per-memory versions and revision-pinned `DEPENDS_ON` links inside a compacted active `memory_manifest`, enforce `<= 2,000` tokens on every agent read using 1-line overflow stubs, and expose a localhost HTTP JSON API to observe the full memory architecture and apply manual `user_explicit` edits and rollbacks.

## Goals

*   **Single-Binary Go + PostgreSQL 17 Deployment:** Ship one static Go binary (`mem1`, module `nacfson-memory`) backed by stock PostgreSQL 17 (`pgvector` active-only `halfvec` HNSW + built-in `tsvector` GIN lexical search behind a swappable Go interface + `riverqueue/river` transactional queue), compatible with local Docker and managed cloud PostgreSQL (AWS RDS, Google Cloud SQL, Neon) without AGPL-3.0 plugins.
*   **Non-Blocking Foreground Writes & Background-Only Concurrency:** Accept foreground agent writes (`<= 64 KiB` per request) via inline secret scrubbing and direct lock-free append-only `raw_inbox` `INSERT`s plus transactional River enqueues, protected by a lightweight HTTP max-inflight limit and native `pgxpool` connection queuing. Zero synchronous `409 Conflict` retries and zero foreground LLM calls; serialize curation, topic coalescing, revision numbering (`v1 -> v2 -> v3`), contradiction handling, and explicit stale-note retirement (no TTL timers) inside one background River worker per workspace.
*   **Accurate Context-to-Memory Refinement (Priority 1 Exit Gate):** Implement a pluggable structured-output `Curator` interface with deterministic provisional fallback (`curation_state = 'provisional_heuristic'` inside `working`, never touching `constitution` or superseding verified entries, with sparse-index auto-replay on recovery), verified on `LongMemEval_S` and the `MemoryAgentBench` Conflict Resolution slice under `<= 2,000` tokens.
*   **Unified Workspace Scoping & Coupled Topic Memories:** Model global personal preferences as a reserved `workspace:general` space (strictly user profile, language, location, career, and personal background—never technical decisions) alongside per-project `workspace:<id>` spaces (plus `agent_private`). Couple notes from contributors or agents about the same project topic into one shared topic memory with per-contributor attribution in revisions and citations. Default project workspaces to `inherit_general = 'constitution_only'` (overridden by `workspace:<id>` on conflict, with per-workspace opt-out to `'none'`).
*   **3 Durability Layers & Constitution Protection:** Enforce `constitution` (permanent rules, `user_explicit`-only writes and promotions), `durable` (project decisions active until superseded), and `working` (short-lived task state retired explicitly by `Curator`), separate from visibility scope.
*   **Independent Revisions, Revision-Pinned Dependency Graph & Token Cap:** Maintain independent per-memory versions inside compacted `memory_manifest`, append-only cherry-pick rollbacks (`v5` with `restored_from_version = 2`), separate `history_retention_n` revision-body pruning (retaining metadata permanently), and PostgreSQL `memory_edges` (`DEPENDS_ON` pinned to `(from_rev, expected_to_rev)`, `SUPERSEDES`, `WIKILINK`, `CONTRADICTS`) behind Go `DependencyIndex`. Reads emit `premise_drifted: true` with zero locks, trigger bounded async reverse-edge re-verification on upstream edits, and enforce `max_tokens <= 2,000` everywhere (`constitution <= 500` tok; overflow inverted to 1-line `summary_stub` previews).
*   **MCP + Localhost HTTP JSON Observability & Manual Curation API:** Serve agents over MCP (`modelcontextprotocol/go-sdk v1.7.0+`, supporting `2026-07-28` stateless + `2025-11-25` fallback, mirroring revision/ETag/idempotency fields in JSON and headers). Expose a localhost-first HTTP JSON API (and CLI wrappers) inside `mem1` to observe workspaces, query/export all memories across workspaces (`GET /v1/memories` via cursor pagination or streaming NDJSON, strictly separate from the `<= 2,000` token agent read cap), inspect revision lineage, graph JSON, context previews, worker health, and `curation_decisions` audit trails, and run `user_explicit` manual edits, promotions, rollbacks, `hard_purge`, and kill-switches.
*   **Security, Safe Fail-Open & Personal Isolation:** Scrub secrets deterministically inline before PostgreSQL persistence or external LLM egress, block training-enabled Free-Tier provider endpoints, enforce workspace boundaries in the Go data layer while retaining `tenant_id` leading keys in Migration `0001` (keeping PostgreSQL RLS switchable later), suppress re-ingestion of purged records via `purged_records`, degrade passive context-injection reads on DB outages with `X-Memory-Degraded` + `Cache-Control: no-store` (never `200 OK []`), and return `503` on explicit CRUD/sync failures.
*   **100+ Concurrent Serving (Priority 2 Exit Gate):** Handle `>= 100` concurrent in-flight agent requests (up to `250–500` RPS) on one Go binary + single PG17 node with isolated serving (`24–32` conns, `<= 100 ms` read timeout) and curation (`4–8` conns) `pgxpool` pools, passing `go test -race` and open-loop load/chaos tests.

## Non-Goals

*   **Visual Web UI / Frontend Process:** No bundled or standalone web dashboard is built in v1; future UIs will consume the HTTP JSON Observability & Manual Curation API.
*   **Time-Based TTL Memory Expiration:** No automatic clock-based TTL deletion timers; temporary notes are retired explicitly by the background `Curator` or user/agent actions.
*   **Per-Agent Conflict Alerting (`memory_alerts`):** Deferred to Phase 2+ after Priority 1 context-to-memory refinement quality is validated (original author intent and re-entry trigger preserved in [concepts_brief.md](./concepts_brief.md#L144-L147)).
*   **Two-Stage Zero-Output-Token Decision Models (`gemini-decision-1` / `TypeSafe Jev`):** Deferred from Phase 1 because preview/SDK/extraction limits require a generative `Curator` anyway; preserved for re-entry behind a batched `DecisionProvider` interface once Phase 1 quality baselines pass.
*   **Synchronous Foreground Write Locks or `409 Conflict` Retry Loops:** Foreground agent writes never wait on curation or lock manifest rows.
*   **Multi-Service Distributed Infrastructure (Topology B):** No Valkey RYOW, NATS JetStream, Qdrant, Temporal, Neo4j/Memgraph, or external S3/GCS snapshot stores.
*   **Day-1 In-Memory Go Graph Mirror:** Graph queries run against indexed PostgreSQL `memory_edges` behind `DependencyIndex`; an in-memory mirror is deferred until measured SQL latency exceeds budget.
*   **Day-1 Multi-Organization PostgreSQL RLS Enforcement:** v1 targets personal or single-team deployment; `tenant_id` keys exist in Migration `0001`, but RLS policies remain off by default as an optional switch.
*   **Additional Client Surfaces & Adapters:** No client-side offline SQLite cache, 4-language SDKs, gRPC API, streaming SSE AI Reverse Proxy, live MCP server-push notifications (`notifications/resources/updated`), coding-agent lifecycle hooks (`SessionStart`/`PreToolUse`), or Git commit-anchor invalidation in v1.
*   **Per-Record KMS AES-256-GCM Sub-DEKs on Searchable Columns:** Searchable PostgreSQL columns rely on volume/disk encryption at rest rather than per-record sub-DEK encryption that breaks indexing and purge guarantees.

## Open Questions

None — all architectural and parameterization decisions are resolved for v1:
*   `MEM1_HISTORY_RETENTION_N` defaults to `20` full revision bodies per `memory_id` (metadata rows retained permanently; configurable to `0` for unbounded).
*   Priority 1 eval exit gates (`<= 2,000` tokens): `0` token-cap violations, `0` automated `constitution` or `workspace:general` boundary violations, `>= 85%` on the `MemoryAgentBench` Conflict Resolution slice, and `>= 75%` overall accuracy on `LongMemEval_S`.
*   Reference provider config: OpenAI-compatible structured-output `Curator` endpoint (`MEM1_CURATOR_*`) paired with `embedding_space_id = "openai/text-embedding-3-small:1536"` (`HALFVEC(1536)`), plus deterministic offline mock providers for unit and CI suites.

## Critical User Journeys (CUJs)

### CUJ 1: Non-Blocking Capture & Coupled Topic Refinement Across Agents

*   **Given:** A personal `mem1` instance running with PostgreSQL 17 and two agents (for example, Claude Code and Cursor) connected over MCP to project workspace `workspace:payments`.
*   **When:** Both agents write overlapping raw context about the same project topic ("payment retry backoff strategy") within the same second while continuing foreground user work.
*   **Then:**
    *   Both MCP write calls scrub secrets inline, append lock-free into `raw_inbox` with UUIDv7 IDs, enqueue a workspace curation job transactionally via River, and return immediately without blocking or returning `409 Conflict`.
    *   The single serialized background River worker for `workspace:payments` coalesces both inbox items, invokes the `Curator`, and updates one coupled active topic memory in `memory_manifest` (recording both contributor citations and monotonic revisions `v1 -> v2` in `memory_revisions` and logging the action in `curation_decisions`).

### CUJ 2: Upstream Decision Supersession & Revision-Pinned Dependency Drift

*   **Given:** `workspace:nacfson` holds active `durable` memory `Mem A (v1: "Use SQLite for local prototype")` and two dependent memories `Mem B ("Enable SQLite WAL pragma")` and `Mem C ("Copy local .db file nightly")`, each linked by `DEPENDS_ON (from_rev=1, expected_to_rev=1)` to `Mem A`.
*   **When:** A user session writes `"Switched primary database from SQLite to PostgreSQL 17"` and the background `Curator` supersedes `Mem A` with active `Mem A' ("Use PostgreSQL 17")`.
*   **Then:**
    *   Immediately on any concurrent read—with zero read locks—`Mem B` and `Mem C` surface `premise_drifted: true` because their pinned `expected_to_rev` no longer matches an active `Mem A` revision.
    *   The background worker queries the reverse edge index (`WHERE to_memory_id = Mem A`), enqueues bounded async re-verification for `Mem B` and `Mem C`, and explicitly retires or updates them without waiting for a TTL clock.

### CUJ 3: Unified Workspace Read Within the `<= 2,000` Token Cap

*   **Given:** `workspace:general` stores `constitution` personal preferences (`"I am a software engineer"`, `"Respond in concise English"`) and never technical decisions; `workspace:payments` has `inherit_general = 'constitution_only'`, project `constitution` rules, 40 active `durable` / `working` memories, and 1-hop `DEPENDS_ON` edges.
*   **When:** An agent calls the MCP context-retrieval tool for `workspace:payments` with a task query.
*   **Then:**
    *   `mem1` merges `workspace:payments` and `workspace:general` `constitution` in one query (`workspace:payments` overriding conflicts), executes hybrid `pgvector` active-only HNSW + built-in PostgreSQL `tsvector` search, packs `constitution` (`<= 500` tok) plus ranked direct matches first, attaches 1-hop dependencies, and converts any overflow past `<= 2,000` tokens into 1-line `summary_stub` previews for on-demand expansion.
    *   The response includes a composite revision `ETag` covering both workspaces (mirroring revision metadata in JSON and HTTP headers); if the user later sets `inherit_general = 'none'` on a confidential workspace, `workspace:general` entries are omitted completely.

### CUJ 4: Architecture Observation, Full Export, Manual Curation & Rollback

*   **Given:** An operator wants to audit memory state across all workspaces or fix a mis-curated note without a Web UI.
*   **When:** The operator calls the localhost HTTP JSON API (or `mem1` CLI wrapper) to query all memories (`GET /v1/memories` via cursor pagination or streaming NDJSON), inspect `GET /v1/workspaces/{id}/graph` and `GET /v1/memories/{id}/explain`, manually promote a rule to `constitution` (`PATCH /v1/memories/{id}`), or revert a bad update (`POST /v1/memories/{id}/revert`).
*   **Then:**
    *   `GET /v1/memories` streams across `workspace:general` and all project workspaces without spiking Go RAM or altering the `<= 2,000` token agent MCP cap.
    *   The graph endpoint returns structured nodes, pinned vs. actual edge revisions, and `premise_drifted` flags; `explain` returns the W3C trace lineage from raw inbox entry through `curation_decisions`.
    *   Manual edits record `user_explicit` authority (allowing `constitution` changes), and cherry-pick rollback appends a new monotonic revision (`v5`, `restored_from_version = 2`) without moving client version watermarks backward.

### CUJ 5: Outage Resilience & High-Concurrency Serving

*   **Given:** `>= 100` concurrent agent sessions are actively reading and writing against `mem1`.
*   **When:** (a) The external `Curator` LLM provider times out or rate-limits, OR (b) PostgreSQL becomes temporarily unreachable.
*   **Then:**
    *   Under an external `Curator` outage, the circuit breaker routes inbox processing to deterministic provisional fallback (`curation_state = 'provisional_heuristic'` inside `working`, never modifying `constitution` or superseding verified entries); once the provider recovers, the sparse partial index replays provisional entries idempotently at a bounded rate.
    *   Under a PostgreSQL outage, passive MCP context-injection reads return degraded responses with `X-Memory-Degraded` and `Cache-Control: no-store` (never `200 OK []` that would wipe client caches), while explicit CRUD, sync, and HTTP admin API endpoints return `503 Service Unavailable`.


## Technical Plan (Architecture)

### 1. Component Topology & Data Flow

`mem1` runs as a single static Go binary connected to a single PostgreSQL 17 instance. Foreground agent traffic and operator inspection traffic share no locks with background LLM curation.

```text
+-----------------------------------------------------------------------------+
|  AI Agents (Claude Code, Cursor, Codex CLI, ChatGPT, Claude Web, Grok)      |
|  Operators / CLI (`mem1`) / Future UI Consumers                             |
+-------------------------+-----------------------------+---------------------+
                          | MCP (Streamable HTTP/stdio) | HTTP JSON (127.0.0.1)
                          v                             v
+-----------------------------------------------------------------------------+
|                     mem1 Single Go Binary (nacfson-memory)                  |
|                                                                             |
|  HTTP Max-Inflight Guard (<=512) & Write Payload Cap (<=64 KiB)             |
|        |                               |                       |            |
|  [1] Write Path                 [2] Read Path           [3] Observability   |
|  Inline SecretScrubber          If-None-Match ETag      HTTP JSON & CLI     |
|        |                               |                Export Guard (<=2)  |
|  Direct raw_inbox INSERT        Hybrid Recall (<=100ms)        |            |
|  + River InsertTx                      |                       |            |
|        +---------------+---------------+                       |            |
|                        v                                       |            |
|            servingPool (pgxpool: 24-32 conns, FIFO wait)       |            |
|                        |                                       v            |
|                        |                     curationPool (pgxpool: 4-8)    |
|                        |                        ^              ^            |
|                        |                        |              |            |
|  [4] Background Curation (River)                |              |            |
|  CurateWorkspaceJob (1 active / workspace) -----+              |            |
|   Phase A: Short DB read tx (claim inbox + recall candidates)  |            |
|   Phase B: External HTTP (Curator + Embedder, 0 DB conns held) |            |
|   Phase C: Short DB commit tx (manifest, revisions, edges)     |            |
|  ReverifyDependentsJob (bounded reverse-edge fan-out <=25)     |            |
|  ProvisionalReplaySweeper + AccessTouchFlusher (30-60s RAM)    |            |
+---------------------------------+------------------------------+------------+
                                  |
                                  v
+-----------------------------------------------------------------------------+
|                         PostgreSQL 17 (Single Node)                         |
|  workspaces | raw_inbox (monthly) | memory_manifest (tsvector GIN)          |
|  memory_revisions | memory_citations | memory_embeddings (halfvec HNSW)     |
|  memory_edges (fwd+rev) | curation_decisions | purged_records | river_*     |
+-----------------------------------------------------------------------------+
```

### 2. Concurrency Control, Request Guardrails & Durable Queuing

To serve `>= 100` concurrent requests on a single Go binary and PostgreSQL 17 node without redundant in-memory channel queues, chunk-reassembly state, or external brokers (NATS, Redis, RabbitMQ), `mem1` relies on three standard mechanisms:

1.  **HTTP Max-Inflight Guard & Write Payload Cap (`internal/server`):**
    *   A lightweight middleware caps total concurrent HTTP/MCP requests (`MEM1_MAX_INFLIGHT = 512`) so sudden spikes shed load early instead of spawning unbounded goroutines.
    *   Each write request runs inline deterministic `SecretScrubber.Scrub` and enforces a `64 KiB` maximum body size (`413 Payload Too Large` above cap; automatic multi-chunk content slicing is deferred to `Future Improvements`).
2.  **Native `pgxpool` Connection Queuing & Pool Isolation (`internal/storage`):**
    *   Foreground reads and inbox writes share `servingPool` (`24–32` max conns, `statement_timeout = 100ms`). When `100+` concurrent goroutines call `servingPool`, `pgxpool.Acquire(ctx)` natively queues waiting callers in FIFO order under each request's `<= 100 ms` context deadline.
    *   Background curation workers, `AccessTouchFlusher`, and capped cross-workspace exports (`max_concurrent_exports = 2`) run exclusively on `curationPool` (`4–8` max conns, `statement_timeout = 5s`) so heavy background work cannot starve live agent requests.
    *   When `max_inflight` trips or `servingPool` times out / fails, passive MCP `memory_recall` degrades with `X-Memory-Degraded: true` and `Cache-Control: no-store` (never `200 OK []`), while writes, explicit CRUD, and HTTP admin calls return `503 Service Unavailable` with `Retry-After`.
3.  **Durable Background Queue (`riverqueue/river`):**
    *   Foreground writes execute one lock-free `INSERT` into `raw_inbox` plus atomic `river.InsertTx` (using River unique-job keys to coalesce concurrent writes per workspace). River enforces at most one active `CurateWorkspaceJob` per `(tenant_id, workspace_id)` so concurrent agents never race on revision counters or `memory_manifest` updates.

### 3. PostgreSQL 17 Storage Schema & Indexing (Migration `0001`)

PostgreSQL 17 lacks native `uuidv7()`, so Go generates all time-ordered UUIDv7 primary keys via `github.com/google/uuid`. All primary tables carry leading `(tenant_id, workspace_id)` columns (`tenant_id = 'default'` for personal deployment; PostgreSQL Row-Level Security policies remain disabled by default and switchable later without table rewrites).

```sql
-- Extension bootstrap (executed before pgxpool registers pgvector types)
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_trgm;

-- 1. Workspaces & commit-safe per-workspace revision watermark (zero SEQUENCE objects)
CREATE TABLE workspaces (
    tenant_id         TEXT        NOT NULL DEFAULT 'default',
    workspace_id      TEXT        NOT NULL,
    kind              TEXT        NOT NULL CHECK (kind IN ('general', 'project')),
    inherit_general   TEXT        NOT NULL DEFAULT 'constitution_only'
                                  CHECK (inherit_general IN ('constitution_only', 'none')),
    manifest_revision BIGINT      NOT NULL DEFAULT 0,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, workspace_id),
    CHECK (kind <> 'general' OR inherit_general = 'none')
);

-- 2. Lock-free append-only raw inbox (monthly range-partitioned by ingested_at)
CREATE TABLE raw_inbox (
    inbox_id          UUID        NOT NULL,
    tenant_id         TEXT        NOT NULL DEFAULT 'default',
    workspace_id      TEXT        NOT NULL,
    visibility_scope  TEXT        NOT NULL CHECK (visibility_scope IN ('workspace', 'agent_private')),
    agent_id          TEXT,
    actor_id          TEXT        NOT NULL,
    source_authority  TEXT        NOT NULL CHECK (source_authority IN ('agent_observed', 'user_explicit')),
    request_id        UUID        NOT NULL,
    idempotency_key   TEXT,
    content           TEXT        NOT NULL,
    content_sha256    BYTEA       NOT NULL,
    traceparent       TEXT,
    status            TEXT        NOT NULL DEFAULT 'pending'
                                  CHECK (status IN ('pending', 'processing', 'curated', 'provisional', 'dead_letter')),
    attempt_count     INT         NOT NULL DEFAULT 0,
    ingested_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (inbox_id, ingested_at)
) PARTITION BY RANGE (ingested_at);

CREATE INDEX idx_raw_inbox_pending
    ON raw_inbox (tenant_id, workspace_id, ingested_at, inbox_id)
    WHERE status = 'pending';

CREATE UNIQUE INDEX idx_raw_inbox_idempotency
    ON raw_inbox (tenant_id, workspace_id, idempotency_key, ingested_at)
    WHERE idempotency_key IS NOT NULL;

-- 3. Compacted active & retired per-memory manifest
CREATE TABLE memory_manifest (
    memory_id               UUID        PRIMARY KEY,
    tenant_id               TEXT        NOT NULL DEFAULT 'default',
    workspace_id            TEXT        NOT NULL,
    visibility_scope        TEXT        NOT NULL CHECK (visibility_scope IN ('workspace', 'agent_private')),
    agent_id                TEXT,
    durability              TEXT        NOT NULL CHECK (durability IN ('constitution', 'durable', 'working')),
    topic_key               TEXT        NOT NULL,
    status                  TEXT        NOT NULL CHECK (status IN ('active', 'superseded', 'retired', 'purged')),
    curation_state          TEXT        NOT NULL CHECK (curation_state IN ('curator_verified', 'provisional_heuristic', 'user_explicit')),
    current_version         INT         NOT NULL DEFAULT 1,
    summary_stub            TEXT        NOT NULL,
    body                    TEXT        NOT NULL,
    token_count             INT         NOT NULL CHECK (token_count >= 0),
    supersedes_memory_id    UUID        REFERENCES memory_manifest(memory_id),
    superseded_by_memory_id UUID        REFERENCES memory_manifest(memory_id),
    search_tsv              TSVECTOR    GENERATED ALWAYS AS (
        to_tsvector('english', coalesce(topic_key, '') || ' ' || coalesce(summary_stub, '') || ' ' || coalesce(body, ''))
    ) STORED,
    last_accessed_at        TIMESTAMPTZ,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (durability <> 'constitution' OR curation_state = 'user_explicit')
);

-- Coupled shared-topic uniqueness: contributors/agents merge onto one active topic row per workspace
CREATE UNIQUE INDEX idx_manifest_coupled_topic_active
    ON memory_manifest (tenant_id, workspace_id, visibility_scope, coalesce(agent_id, ''), topic_key)
    WHERE status = 'active';

CREATE INDEX idx_manifest_active_lookup
    ON memory_manifest (tenant_id, workspace_id, durability, status)
    WHERE status = 'active';

CREATE INDEX idx_manifest_tsv_active
    ON memory_manifest USING GIN (search_tsv)
    WHERE status = 'active';

CREATE INDEX idx_manifest_topic_trgm_active
    ON memory_manifest USING GIN (topic_key gin_trgm_ops)
    WHERE status = 'active';

CREATE INDEX idx_manifest_provisional
    ON memory_manifest (tenant_id, workspace_id, updated_at)
    WHERE curation_state = 'provisional_heuristic' AND status = 'active';

CREATE INDEX idx_manifest_export_keyset
    ON memory_manifest (tenant_id, memory_id);

-- 4. Append-only per-memory revisions (metadata permanent; bodies pruned via history_retention_n)
CREATE TABLE memory_revisions (
    memory_id             UUID        NOT NULL REFERENCES memory_manifest(memory_id),
    version               INT         NOT NULL,
    tenant_id             TEXT        NOT NULL DEFAULT 'default',
    workspace_id          TEXT        NOT NULL,
    durability            TEXT        NOT NULL,
    summary_stub          TEXT        NOT NULL,
    body                  TEXT,
    body_pruned           BOOLEAN     NOT NULL DEFAULT FALSE,
    restored_from_version INT,
    actor_id              TEXT        NOT NULL,
    agent_id              TEXT,
    source_authority      TEXT        NOT NULL,
    curation_state        TEXT        NOT NULL,
    change_reason         TEXT        NOT NULL,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (memory_id, version)
);

-- 5. Per-contributor & inbox citation provenance
CREATE TABLE memory_citations (
    memory_id   UUID        NOT NULL,
    version     INT         NOT NULL,
    inbox_id    UUID        NOT NULL,
    actor_id    TEXT        NOT NULL,
    agent_id    TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (memory_id, version, inbox_id),
    FOREIGN KEY (memory_id, version) REFERENCES memory_revisions(memory_id, version)
);

-- 6. Active-only pgvector halfvec embeddings tagged by embedding_space_id
CREATE TABLE memory_embeddings (
    memory_id          UUID        NOT NULL REFERENCES memory_manifest(memory_id),
    tenant_id          TEXT        NOT NULL DEFAULT 'default',
    workspace_id       TEXT        NOT NULL,
    embedding_space_id TEXT        NOT NULL,
    status             TEXT        NOT NULL CHECK (status IN ('active', 'inactive')),
    embedding          HALFVEC(1536) NOT NULL,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (memory_id, embedding_space_id)
);

CREATE INDEX idx_embeddings_active_hnsw
    ON memory_embeddings USING hnsw (embedding halfvec_cosine_ops)
    WHERE status = 'active';

-- 7. Revision-pinned typed memory graph (DEPENDS_ON, SUPERSEDES, WIKILINK, CONTRADICTS)
CREATE TABLE memory_edges (
    edge_id         UUID        PRIMARY KEY,
    tenant_id       TEXT        NOT NULL DEFAULT 'default',
    workspace_id    TEXT        NOT NULL,
    from_memory_id  UUID        NOT NULL REFERENCES memory_manifest(memory_id),
    from_rev        INT         NOT NULL,
    to_memory_id    UUID        NOT NULL REFERENCES memory_manifest(memory_id),
    expected_to_rev INT,
    edge_type       TEXT        NOT NULL CHECK (edge_type IN ('DEPENDS_ON', 'SUPERSEDES', 'WIKILINK', 'CONTRADICTS')),
    status          TEXT        NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'retired')),
    rationale       TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (edge_type <> 'DEPENDS_ON' OR expected_to_rev IS NOT NULL)
);

CREATE INDEX idx_edges_forward_active
    ON memory_edges (tenant_id, workspace_id, from_memory_id, edge_type)
    WHERE status = 'active';

CREATE INDEX idx_edges_reverse_active
    ON memory_edges (tenant_id, workspace_id, to_memory_id, edge_type)
    WHERE status = 'active';

-- 8. Curation audit log (3 AM lineage & explainability)
CREATE TABLE curation_decisions (
    decision_id       UUID        PRIMARY KEY,
    tenant_id         TEXT        NOT NULL DEFAULT 'default',
    workspace_id      TEXT        NOT NULL,
    inbox_ids         UUID[]      NOT NULL DEFAULT '{}',
    action            TEXT        NOT NULL CHECK (action IN (
                          'create', 'revise', 'supersede', 'retire', 'noop',
                          'provisional_fallback', 'reverify_dependent',
                          'manual_edit', 'rollback', 'purge'
                      )),
    target_memory_id  UUID,
    target_version    INT,
    provider_name     TEXT,
    model_name        TEXT,
    prompt_tokens     INT         NOT NULL DEFAULT 0,
    completion_tokens INT         NOT NULL DEFAULT 0,
    rationale         TEXT        NOT NULL,
    traceparent       TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_curation_decisions_ws_time
    ON curation_decisions (tenant_id, workspace_id, created_at DESC);

-- 9. Hard-purge suppression tombstones
CREATE TABLE purged_records (
    tenant_id        TEXT        NOT NULL DEFAULT 'default',
    workspace_id     TEXT        NOT NULL,
    content_sha256   BYTEA       NOT NULL,
    purged_memory_id UUID,
    reason           TEXT,
    purged_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, workspace_id, content_sha256)
);

-- 10. Runtime operational kill-switches
CREATE TABLE runtime_controls (
    tenant_id                  TEXT        PRIMARY KEY DEFAULT 'default',
    curation_paused            BOOLEAN     NOT NULL DEFAULT FALSE,
    force_provisional_fallback BOOLEAN     NOT NULL DEFAULT FALSE,
    hourly_token_budget        INT         NOT NULL DEFAULT 0,
    updated_at                 TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

Key PostgreSQL 17 operational details:
*   **No `SEQUENCE` visibility-gap bugs:** `workspaces.manifest_revision` increments monotonically inside the serialized per-workspace advisory-locked commit transaction; composite `ETag` combines `workspace:<id>` and `workspace:general` watermarks (`W/"ws:<ws_rev>+gen:<gen_rev>"` when `inherit_general = 'constitution_only'`, or `W/"ws:<ws_rev>"` when `'none'`).
*   **No read-path MVCC write amplification:** Foreground reads buffer touched `memory_id`s in Go RAM and flush batched `UPDATE memory_manifest SET last_accessed_at = now() WHERE memory_id = ANY($1)` every `30–60s` on `curationPool`.
*   **`pgvector` registration & recall safety:** `AfterConnect` registers `pgxvec.RegisterTypes` strictly after extension migrations complete, and filtered vector searches issue `SET LOCAL hnsw.iterative_scan = relaxed_order` inside read transactions.
*   **`raw_inbox` partitioning & compression:** Monthly partitions are pre-created automatically on startup and by a daily maintenance ticker; PostgreSQL `zstd` TOAST compression (`ALTER TABLE raw_inbox ALTER COLUMN content SET COMPRESSION zstd`) minimizes raw transcript storage footprint.

### 4. Core Go Interfaces

Every external dependency and swappable subsystem sits behind a narrow Go interface so providers and indexes can change without altering core curation or API handlers:

```go
type Curator interface {
    CurateBatch(ctx context.Context, req CurateRequest) (CuratePlan, error)
    ReverifyDependent(ctx context.Context, req ReverifyRequest) (ReverifyDecision, error)
}

type Embedder interface {
    SpaceID() string
    Dimensions() int
    EmbedBatch(ctx context.Context, texts []string) ([][]float32, error)
}

type LexicalSearcher interface {
    SearchLexical(ctx context.Context, q LexicalQuery) ([]ScoredHit, error)
}

type DependencyIndex interface {
    LookupOutgoing(ctx context.Context, tenantID, workspaceID string, memoryIDs []uuid.UUID) ([]EdgeWithDrift, error)
    LookupReverseDependents(ctx context.Context, tenantID, workspaceID string, targetID uuid.UUID, limit int) ([]EdgeRecord, error)
    UpsertEdges(ctx context.Context, tx pgx.Tx, edges []EdgeMutation) error
}

type SecretScrubber interface {
    Scrub(input string) (scrubbed string, redactions []Redaction)
}
```

### 5. Background Curation Worker, Guardrails & Self-Healing

The single serialized per-workspace River worker (`CurateWorkspaceJob`) never holds a database connection across external HTTP calls. Each run executes in three phases:

1.  **Phase A — Short Read Transaction (`curationPool`):** Check `runtime_controls` (`curation_paused`, `force_provisional_fallback`, hourly token spend). Claim up to `32` pending `raw_inbox` items (`<= 32 KiB` total) for the workspace, skip hashes present in `purged_records`, coalesce items by topic hints, and fetch active candidate memories (`current` + `prev` revision when editing a known `memory_id`, plus top-10 active-manifest hybrid recall for cross-memory contradiction checking). Release the DB connection.
2.  **Phase B — External Provider Execution (Zero DB Connections Held):** Call `Curator.CurateBatch` and `Embedder.EmbedBatch` under a circuit breaker (`3` consecutive failures open the breaker for `60s` with half-open probe). Before accepting the `CuratePlan`, deterministic Go policy validators enforce:
    *   **Constitution protection:** Automated jobs (`agent_observed`) cannot create, revise, promote into, or retire `durability = 'constitution'` rows (enforced both in Go and by PostgreSQL `CHECK (durability <> 'constitution' OR curation_state = 'user_explicit')`).
    *   **`workspace:general` boundary:** Reject any technical or project architecture classification targeting `workspace:general`; only personal profile, language, location, career, and personal background belong in `workspace:general`.
    *   **Strict `DEPENDS_ON` guardrails:** Allow at most `5` outgoing `DEPENDS_ON` edges per memory, require a non-empty dependency rationale, and forbid self-edges or cycles.
3.  **Phase C — Short Serialized Commit Transaction (`curationPool`):** Acquire `pg_advisory_xact_lock(hashtext(tenant_id || ':' || workspace_id))`. Apply `create`, coupled-topic `revise` (`current_version + 1`), semantic `supersede` (new `memory_id`, `SUPERSEDES` edge, deactivate prior row and its embedding), or explicit `retire` (archival tombstone, zero TTL). Insert `memory_revisions` and per-contributor `memory_citations`, upsert `memory_edges` with `(from_rev, expected_to_rev)` pins, log `curation_decisions` with linked W3C `traceparent`, prune revision bodies beyond `history_retention_n` (retaining metadata rows permanently), increment `workspaces.manifest_revision`, and enqueue bounded `ReverifyDependentsJob` batches (max `25` reverse dependents per upstream edit, rate-limited fan-out) whenever an upstream memory changes version or becomes inactive.

**Provisional Fallback & Poison-Pill Handling:**
*   When the `Curator` circuit breaker is open or `force_provisional_fallback = true`, deterministic fallback writes scrubbed inbox summaries strictly with `durability = 'working'` and `curation_state = 'provisional_heuristic'` (never touching `constitution` or superseding `curator_verified` records). Once the breaker closes, `ProvisionalReplaySweeper` drains `idx_manifest_provisional` idempotently at `<= 10` entries/minute.
*   Inbox items failing validation or exhausting `3` worker attempts transition to `status = 'dead_letter'` so malformed inputs cannot block subsequent inbox items for the workspace.

### 6. Retrieval, Drift Detection & Hard `<= 2,000` Token Packing

Every MCP `memory_recall` (and HTTP `POST /v1/workspaces/{id}/preview-context`) follows one deterministic pipeline:

1.  **ETag Short-Circuit:** Load workspace metadata (`workspace:<id>`, plus `workspace:general` if `inherit_general = 'constitution_only'`). If caller `if_none_match` matches the composite `ETag`, return `unchanged: true` (`304`) immediately.
2.  **Parallel Hybrid Recall (`servingPool`, `<= 100 ms` deadline):**
    *   *Query 1 (Constitution):* Load active `constitution` entries from `workspace:<id>` and, if enabled, `workspace:general` (`workspace:<id>` overrides matching `topic_key`).
    *   *Query 2 (Vector Recall):* Query top-20 active `memory_embeddings` (`SET LOCAL hnsw.iterative_scan = relaxed_order`) for the current `embedding_space_id`.
    *   *Query 3 (Lexical Recall):* Query top-20 active `memory_manifest` rows via built-in `tsvector` + `pg_trgm`.
    *   *Query 4 (1-Hop Dependencies & Zero-Lock Drift Check):* Merge Queries 2 and 3 using Reciprocal Rank Fusion (`score = 1/(60+r_vec) + 1/(60+r_lex)`, weighting `durable` above `working` and demoting `provisional_heuristic`), then call `DependencyIndex.LookupOutgoing` for the top candidates. SQL joins target `memory_manifest` rows inline and sets `premise_drifted = (target.status <> 'active' OR target.current_version <> edge.expected_to_rev)` with zero read locks.
3.  **Strict `<= 2,000` Token Packer (`max_tokens = min(req.MaxTokens, 2000)`):**
    *   Allocate `constitution` first up to `<= 500` tokens (`workspace:<id>` ahead of `workspace:general`); overflow constitution items invert into 1-line `summary_stub` entries rather than silent drops.
    *   Reserve `200` tokens of stub headroom; pack highest-ranked direct hits as full `body` entries until remaining budget is full.
    *   Pack 1-hop `DEPENDS_ON` prerequisites (full `body` if room remains, otherwise 1-line `summary_stub` previews with `expandable: true` and `premise_drifted` flags).
    *   Pack remaining direct hits as 1-line `summary_stub` previews until `<= 2,000` tokens is reached.
    *   Queue accessed `memory_id`s in the in-memory `AccessTouchFlusher` buffer.

### 7. Wire Contracts: MCP + HTTP Observability & Manual Curation API

#### A. Day-1 MCP Surface (`modelcontextprotocol/go-sdk v1.7.0+`)
Supports Streamable HTTP (`2026-07-28` stateless + `2025-11-25` fallback) and local `stdio` transport for coding CLIs. Every response mirrors `manifest_etag`, `workspace_revision`, `idempotency_key`, and `degraded` in JSON fields as well as HTTP headers.

| MCP Tool / Resource | Purpose | Behavior & Failure Semantics |
| :--- | :--- | :--- |
| `memory_write` | Non-blocking session context ingestion | Inline secret scrub (`<= 64 KiB`) -> direct `raw_inbox` `INSERT` + River `InsertTx`. Returns `{accepted, inbox_id, request_id}`. Never returns `409`; returns `413` if oversized or `503` if inflight limit / DB unavailable. |
| `memory_recall` | Fail-open curated context retrieval (`<= 2,000` tok) | `servingPool` (`<= 100 ms`) -> hybrid recall + 1-hop `DEPENDS_ON` drift check + stub packer. On PG outage or pool timeout: `degraded: true`, `X-Memory-Degraded: true`, `Cache-Control: no-store` (never `200 OK []`). |
| `memory_expand` | On-demand expansion of `summary_stub` IDs | Loads full `body` + 1-hop edges for requested `memory_id`s, capped at `<= 2,000` tokens. Explicit read: `503` on DB outage. |
| `memory_manage` | Explicit manual create/edit/promote/retire/revert | Requires `source_authority = 'user_explicit'`; acquires workspace advisory xact lock; appends monotonic revision; `503` on DB outage. |
| `mem1://workspaces/{id}/constitution` | Read-only MCP Resource | Returns active merged `constitution` entries and composite `ETag`. |

#### B. Localhost-First HTTP JSON Observability & Manual Curation API (No Web UI)
Served by the same `mem1` Go binary (`127.0.0.1:8787` default; requires `Authorization: Bearer $MEM1_ADMIN_TOKEN` whenever bound to a non-loopback interface). Explicit admin/observability calls always return `503` on DB outage.

| Method & Path | Purpose | Notes & Guardrails |
| :--- | :--- | :--- |
| `GET /v1/workspaces` | List `workspace:general` and all project workspaces | Active counts, `inherit_general`, `manifest_revision` |
| `PATCH /v1/workspaces/{id}` | Update workspace policy | Toggle `inherit_general` (`constitution_only` / `none`) |
| `GET /v1/memories` | **Query / export all memories across all workspaces at once** | UUIDv7 keyset `cursor` + `limit` (`<= 500`) JSON page OR `Accept: application/x-ndjson` streaming export; filters (`workspace_id`, `durability`, `status`, `premise_drifted`, `include_revisions`); runs on `curationPool` with `max_concurrent_exports = 2`; strictly separate from the `<= 2,000` token agent MCP cap |
| `GET /v1/workspaces/{id}/memories` | List/filter memories in one workspace | Filter by `durability`, `status`, `curation_state`, `premise_drifted` |
| `GET /v1/memories/{id}` | Inspect single memory head + outgoing/incoming edges | Returns full body, `summary_stub`, `token_count`, drift flags |
| `GET /v1/memories/{id}/revisions` | Inspect version timeline (`v1 -> v2 -> v3`) | Shows `body_pruned`, `restored_from_version`, per-contributor citations |
| `GET /v1/memories/{id}/explain` | Trace lineage from raw inbox -> curation decisions -> head | Links W3C `traceparent` across ingest, River job, and `curation_decisions` |
| `GET /v1/workspaces/{id}/graph` | Export structured workspace memory graph JSON | Nodes (`memory_manifest`) + edges (`memory_edges` with pinned vs. actual rev & `premise_drifted`) |
| `POST /v1/workspaces/{id}/preview-context` | Simulate agent `memory_recall` packing | Returns exact full items, 1-line stubs, per-item scores, and token breakdown (`<= 2,000` tok) |
| `POST /v1/workspaces/{id}/memories` | Manual `user_explicit` create | Allowed to write `constitution`, `durable`, or `working` |
| `PATCH /v1/memories/{id}` | Manual `user_explicit` edit or durability promotion | Appends monotonic revision and updates `manifest_revision` |
| `POST /v1/memories/{id}/revert` | Append-only cherry-pick rollback | Creates `v(N+1)` with `restored_from_version = k`; re-embeds and enqueues reverse-edge re-check |
| `DELETE /v1/memories/{id}` | Explicit soft retirement | Sets `status = 'retired'`, deactivates embedding, triggers reverse-edge drift flags |
| `POST /v1/memories/{id}/purge` | Permanent `hard_purge` deletion | Deletes memory/revisions/embeddings and writes `content_sha256` to `purged_records` |
| `GET /v1/ops/status` | Live system & queue health snapshot | HTTP inflight count, `servingPool` & `curationPool` stats, River backlog, provisional replay count, dead-letter count |
| `GET /v1/ops/curation-decisions` | Paginated `Curator` audit log | Filter by `workspace_id`, `action`, time range, `traceparent` |
| `PATCH /v1/ops/controls` | Runtime kill-switches & replay trigger | Toggle `curation_paused`, `force_provisional_fallback`, `hourly_token_budget` |

CLI commands (`mem1 serve`, `mem1 migrate`, `mem1 list`, `mem1 export`, `mem1 explain`, `mem1 revert`, `mem1 purge`, `mem1 eval`) wrap the same Go service layer / localhost HTTP API.

### 8. Failure Mode & Degradation Matrix

| Failure Scenario | System Behavior | Recovery Mechanism |
| :--- | :--- | :--- |
| External `Curator` LLM timeout / `429` | Circuit breaker opens after 3 failures; worker writes `provisional_heuristic` inside `working` (never touching `constitution` or superseding verified entries) | `ProvisionalReplaySweeper` replays `idx_manifest_provisional` at `<= 10`/min once breaker closes |
| External `Embedder` outage | Foreground writes still persist in `raw_inbox`; reads fall back to built-in PG17 `tsvector` lexical search + `constitution` | Worker retries embedding via River exponential backoff |
| PostgreSQL 17 unreachable | Passive MCP `memory_recall` returns `degraded: true` + `X-Memory-Degraded: true` + `Cache-Control: no-store` (never `200 OK []`); explicit MCP writes/manage and all HTTP API endpoints return `503` | `pgxpool` reconnects automatically; River resumes pending jobs on recovery |
| HTTP `max_inflight` or `servingPool` saturation (`> 100 ms`) | Passive `memory_recall` degrades (`X-Memory-Degraded: true`, `Cache-Control: no-store`); writes and explicit calls return `503` + `Retry-After` | `pgxpool` FIFO wait list drains as active queries complete within `<= 100 ms` |
| Oversized write payload (`> 64 KiB`) | Returns `413 Payload Too Large` before DB write | Caller splits payload into smaller turns (auto-chunking deferred to `Future Improvements`) |
| Malformed / poison-pill inbox item | Retries 3 times, then marks `raw_inbox.status = 'dead_letter'` | Operator inspects via `GET /v1/ops/status` and fixes/purges |
| Hub-node `DEPENDS_ON` edit | Instant zero-lock `premise_drifted: true` on reads; async `ReverifyDependentsJob` throttled to `<= 25` dependents per batch | Drains incrementally without starving foreground pools or LLM budget |


## Alternatives Considered

### Alternative 1: Python or TypeScript Primary Backend
*   **Pros:** Large ecosystem of AI/LLM helper libraries and rapid prototyping speed for prompt iteration.
*   **Cons:** Requires managing an interpreter/runtime environment, higher memory footprint under `>= 100` concurrent connections, and does not meet the Go/Rust/C# compiled infrastructure constraint.
*   **Reason for Rejection:** Rejected by author: primary backend language is restricted to Go, Rust, or C#; Go provides single static binary deployment, native `pgx/v5`, `riverqueue/river`, and `modelcontextprotocol/go-sdk` alignment, and faster iteration than Rust or C# NativeAOT.

### Alternative 2: SQLite (`sqlite-vec` + `FTS5`) as Primary Database
*   **Pros:** Zero external database server (embedded in the binary), single-file backups, WAL concurrent reads, and built-in `FTS5` BM25 ranking.
*   **Cons:** Single-writer file lock stalls concurrent inbox writes against background curation commits (`SQLITE_BUSY` / WAL checkpoint stalls), `sqlite-vec` performs brute-force linear vector scans without HNSW, and there is no PostgreSQL `SKIP LOCKED` transactional queue equivalent to `riverqueue/river`.
*   **Reason for Rejection:** Rejected by author: single-writer lock and linear vector scan limits fail the `>= 100` concurrent request target and would force a storage rewrite between Priority 1 and Priority 2; reserved only as a future optional client-side offline cache.

### Alternative 3: Multi-Service Distributed Stack (Topology B / Mem0 / Zep / Cognee / Supermemory Pattern)
*   **Pros:** Dedicated engines scale independently—for example, Qdrant for multi-million vector corpora (used by Mem0), Neo4j or FalkorDB for deep multi-hop entity-triplet GraphRAG (used by Zep/Graphiti and Cognee), or Cloudflare Workers + Durable Objects + Vectorize + KV for global edge SaaS (used by Supermemory).
*   **Cons:** Heavy operational sprawl (3–6 stateful services, JVM RAM overhead for Neo4j) and cross-database split-brain or partial-purge bugs (such as Valkey RYOW drift audited in [evaluation.md](./evaluation.md)) that break single-transaction atomicity during prototypes and personal deployments.
*   **Reason for Rejection:** Rejected by author: like Letta and LangMem (`PostgresStore`), `mem1` consolidates notes, revisions, embeddings, bounded 1-hop `DEPENDS_ON` edges, purge tombstones, and River jobs inside one atomic PostgreSQL 17 database while preserving Mem0-style modularity via pluggable Go interfaces (`Curator`, `Embedder`, `LexicalSearcher`, `DependencyIndex`) so dedicated engines can be swapped in later only if measured scale demands it.

### Alternative 4: Coupled Whole-Corpus Snapshots
*   **Pros:** Simple atomic point-in-time rollbacks across an entire workspace.
*   **Cons:** Every single-memory update re-versions unrelated memories and prevents independent per-memory edits and cherry-pick rollbacks.
*   **Reason for Rejection:** Rejected by author: replaced with independent per-memory versioning (`v1 -> v2 -> v3`) inside a compacted active `memory_manifest` and append-only cherry-pick rollbacks.

### Alternative 5: Time-Based TTL Memory Expiration
*   **Pros:** Automatically limits table growth for temporary notes without LLM calls.
*   **Cons:** Deletes still-useful project working notes on arbitrary clocks and introduces clock-versus-`ETag` drift between cached reads and expired records.
*   **Reason for Rejection:** Rejected by author: outdated temporary memories are retired explicitly by the background `Curator` (or user/agent actions) instead of TTL timers.

### Alternative 6: Synchronous Foreground Write Locks, Optimistic CAS (`409 Conflict`), and Global Write Ordering
*   **Pros:** Gives immediate read-your-own-writes consistency on `memory_manifest`.
*   **Cons:** Creates `409 Conflict` retry storms and write serialization bottlenecks when `100+` concurrent agents write simultaneously, stalling active agent turns.
*   **Reason for Rejection:** Rejected by author: agent writes must never block or fail with write-time concurrency conflicts; foreground writes append lock-free to `raw_inbox` while one serialized River worker per workspace resolves revisions in the background.

### Alternative 7: Synchronous LLM Curation and Synchronous Cosine (`>= 0.92`) Deduplication on Write
*   **Pros:** Eliminates visibility lag between writing and reading curated memory.
*   **Cons:** Blocks every agent turn for seconds on external LLM latency, and synchronous cosine deduplication silently merges contradictory numeric or configuration values ([evaluation.md](./evaluation.md#L25-L29)).
*   **Reason for Rejection:** Rejected by author: violates non-blocking write guarantees and corrupts contradictory updates.

### Alternative 8: Combining All 6 Staleness Mechanisms in v1
*   **Pros:** Covers push notifications, IDE lifecycle hooks, Git anchors, TTLs, piggybacked stamps, and conditional `ETag` checks simultaneously.
*   **Cons:** Overlapping invalidation paths and dropped MCP server-push frames add debugging complexity before single-node bottlenecks are measured.
*   **Reason for Rejection:** Rejected by author: v1 narrows staleness handling to lightweight composite `ETag` / revision checks; push notifications, IDE hooks, and Git anchors are deferred to Phase 2+ adapters.

### Alternative 9: In-Memory Go Dependency Graph Mirror on Day 1
*   **Pros:** Sub-millisecond graph traversals in Go RAM.
*   **Cons:** Introduces dual-source cache-coherency complexity and startup warm-up delays when indexed PostgreSQL `memory_edges` handle 1–2 hop lookups in ~1–10 ms.
*   **Reason for Rejection:** Rejected by author: deferred behind the `DependencyIndex` interface until measured SQL latency exceeds budget.

### Alternative 10: Two-Stage Zero-Output-Token Decision Models (`gemini-decision-1` / `TypeSafe Jev`) in Phase 1
*   **Pros:** Zero output tokens and calibrated probabilities for closed-set keep/revise/retire and tier classification gates.
*   **Cons:** `gemini-decision-1` is a `v1beta` preview API (no Batch API, Free-Tier training caveat), `TypeSafe Jev` lacks an official Go SDK and caps at 1,200 RPM, and closed-set decision models cannot extract atomic prose claims from raw transcripts—requiring a generative model anyway.
*   **Reason for Rejection:** Deferred by author for Phase 1: v1 starts with a single pluggable structured-output `Curator` interface plus provisional deterministic fallback, preserving author intent to re-introduce a batched `DecisionProvider` pre-filter once Phase 1 quality baselines pass.

### Alternative 11: 10,000-Token Read Cap
*   **Pros:** Injects more historical notes per prompt without degrading overflow into stubs.
*   **Cons:** Causes prompt attention dilution, KV-cache prefill latency spikes, and non-comparable benchmark scores.
*   **Reason for Rejection:** Rejected by author: enforced a hard `max_tokens <= 2,000` cap everywhere (both runtime and benchmarks), paired with 1-line `summary_stub` previews for overflow expansion.

### Alternative 12: Per-Agent Conflict Alerting (`memory_alerts`) in v1
*   **Pros:** Immediately notifies concurrent agents when another agent edits an overlapping shared memory swath.
*   **Cons:** Adds notification tracking and client consumption workflows before core context-to-memory refinement accuracy is verified.
*   **Reason for Rejection:** Deferred by author for v1: focus Phase 1 strictly on context-to-memory refinement clarity, preserving `memory_alerts` for Phase 2 once multi-agent overlap testing begins.

### Alternative 13: Separate `user_global` Scope Primitive or Storing Technical Decisions Globally
*   **Pros:** Avoids workspace-inheritance configuration when sharing facts across all projects.
*   **Cons:** Splits storage and worker logic across two primitives and leaks project-specific architecture choices across unrelated codebases.
*   **Reason for Rejection:** Rejected by author: unified into reserved `workspace:general` (holding strictly personal profile, language, location, career, and background—never technical decisions) plus isolated per-project `workspace:<id>` spaces defaulting to `inherit_general = 'constitution_only'` with per-workspace opt-out to `'none'`.

### Alternative 14: Flat `supersedes_id` + `memory_citations` Without `DEPENDS_ON` Graph in Phase 1
*   **Pros:** Smaller Phase-1 schema and `Curator` prompt contract with zero edge fan-out management.
*   **Cons:** When an upstream technical decision changes (for example, SQLite to PostgreSQL 17), downstream dependent memories remain active and unflagged until contradicted by chance in later sessions, and narrow searches miss prerequisite context.
*   **Reason for Rejection:** Rejected by author: include revision-pinned `DEPENDS_ON` edges (`(from_rev, expected_to_rev)`), `DependencyIndex`, zero-lock `premise_drifted` read flags, bounded reverse-edge re-verification, and 1-line stub overflow in v1, guarded by strict link-extraction caps (`<= 5` outgoing edges per memory).

### Alternative 15: ParadeDB `pg_search` (Tantivy BM25) as Day-1 Keyword Search Engine
*   **Pros:** Stronger BM25 length normalization and built-in fuzzy/typo matching inside PostgreSQL.
*   **Cons:** Licensed under AGPL-3.0, unsupported on AWS RDS and Google Cloud SQL, retired on Neon, and frequently requires manual `REINDEX` across minor extension updates.
*   **Reason for Rejection:** Rejected by author for v1: hosting and AGPL-3.0 restrictions outweigh its benefit on short curated notes paired with `pgvector` semantic recall; v1 uses stock PostgreSQL 17 `tsvector` + GIN (`pg_trgm`) behind `LexicalSearcher`.

### Alternative 16: Day-1 PostgreSQL Row-Level Security (RLS) & Per-User Split Topic Copies
*   **Pros:** Enforces database-level tenant isolation across untrusted external organizations from Day 1.
*   **Cons:** Adds per-connection session-variable plumbing and silent empty-result debugging overhead for a personal/single-team deployment, while splitting project topics per user fragments shared project context.
*   **Reason for Rejection:** Rejected by author for v1: v1 targets personal or single-team deployment where contributors couple notes on the same project topic into one shared topic memory (preserving attribution via `memory_citations`); Go enforces workspace boundaries while Migration `0001` retains leading `tenant_id` keys so PostgreSQL RLS remains switchable later without schema rewrites.

### Alternative 17: Bundled or Standalone Web UI Process in v1
*   **Pros:** Immediate visual graph browsing and point-and-click note editing out of the box.
*   **Cons:** Adds frontend build tooling, UI rework during early schema tuning, or a second runtime process.
*   **Reason for Rejection:** Rejected by author for v1: exclude Web UI construction in v1 and ship a localhost-first HTTP JSON Observability & Manual Curation API (including cross-workspace `GET /v1/memories` export) plus CLI wrappers inside the single `mem1` Go binary.

### Alternative 18: Custom In-Memory Back-Buffer Channel Queues, Day-1 Multi-Chunk Slicing & External Brokers
*   **Pros:** Absorbs arbitrarily large single-request transcripts via automatic chunking and micro-batched RAM queues.
*   **Cons:** Duplicates `pgxpool`'s built-in FIFO connection wait queue, introduces partial-chunk dead-letter and reassembly bugs on a request/response MCP and REST API, and external brokers violate single-binary simplicity.
*   **Reason for Rejection:** Rejected by author for v1: rely on HTTP `MEM1_MAX_INFLIGHT = 512` middleware, a `64 KiB` write payload limit (`413`), native `pgxpool` connection queuing (`<= 100 ms`), and direct `raw_inbox` `INSERT` plus River `InsertTx`; move multi-chunk slicing to `Future Improvements`.

--------------------------------------------------------------------------------

## Non-Functional Requirements

*   **Security & Privacy:**
    *   Deterministic inline `SecretScrubber` strips API keys, bearer tokens, JWTs, PEM blocks, and database credentials before PostgreSQL persistence or external provider HTTP egress.
    *   Block training-enabled Free-Tier external LLM endpoints via explicit configuration validation at startup.
    *   Localhost HTTP Observability & Manual Curation API binds to `127.0.0.1:8787` by default; binding to any non-loopback address fails startup unless `MEM1_ADMIN_TOKEN` is configured and enforced as `Authorization: Bearer`.
    *   Searchable PostgreSQL columns rely on host/cloud volume encryption at rest; `hard_purge` removes memory rows, revisions, and embeddings and records `content_sha256` in `purged_records` to suppress re-ingestion.
    *   `constitution` rows accept writes exclusively from `source_authority = 'user_explicit'`, enforced both in Go validators and by PostgreSQL `CHECK` constraint.
*   **Performance, Latency & Resource Ceilings:**
    *   Concurrency ceiling: `>= 100` simultaneous in-flight agent requests (`<= 250–500` RPS) on one Go binary + single PostgreSQL 17 node.
    *   Foreground read latency: `servingPool` enforces `statement_timeout = 100ms` (`24–32` max conns); `curationPool` is isolated (`4–8` max conns, `statement_timeout = 5s`).
    *   Read token budget: strict `max_tokens <= 2,000` everywhere (`constitution <= 500` tok; overflow inverted to 1-line `summary_stub` entries).
    *   Storage hygiene: active-only partial HNSW `halfvec` index (`WHERE status = 'active'`), monthly range-partitioned `zstd`-compressed `raw_inbox`, RAM-buffered `last_accessed_at` flushes every `30–60s`, and configurable `history_retention_n` pruning on revision bodies (metadata rows retained permanently).
*   **Observability & 3 AM Debuggability:**
    *   Propagate W3C `traceparent` via OpenTelemetry Span Links across MCP/HTTP ingestion -> `raw_inbox` -> River `CurateWorkspaceJob` -> `curation_decisions`.
    *   Expose live queue depth, `pgxpool` utilization, River backlog, provisional replay backlog, and dead-letter counts via `GET /v1/ops/status`, plus end-to-end lineage via `GET /v1/memories/{id}/explain` and `mem1 explain <id>`.
*   **Rollout, Kill-Switches & Rollback:**
    *   Runtime switches in `runtime_controls` (`PATCH /v1/ops/controls`) allow pausing background curation (`curation_paused`), forcing deterministic provisional fallback (`force_provisional_fallback`), or capping hourly LLM token spend without restarting `mem1`.
    *   Per-memory cherry-pick rollback (`POST /v1/memories/{id}/revert` / `mem1 revert`) appends a monotonic revision (`restored_from_version = k`) so client `ETag` and revision watermarks never move backward.
    *   Database schema changes run via ordered SQL migrations (`mem1 migrate`) plus `rivermigrate`; down-migrations or table backups gate schema rollbacks during early development.

--------------------------------------------------------------------------------

### Additional Resources

*   Predecessor brainstorming brief: [concepts_brief.md](./concepts_brief.md)
*   Architecture failure audit: [evaluation.md](./evaluation.md)
*   Historical research report (superseded Topology B): [mem1-architecture-and-research-report.html](./mem1-architecture-and-research-report.html)
*   Repository blueprint & design sitemap: [README.md](./README.md), [docs/designs/SITEMAP.md](./docs/designs/SITEMAP.md)
*   Primary Go & PostgreSQL dependencies: `github.com/jackc/pgx/v5`, `github.com/google/uuid`, `github.com/riverqueue/river`, `github.com/pgvector/pgvector-go`, `github.com/modelcontextprotocol/go-sdk` (`v1.7.0+`)
*   Evaluation benchmarks: `LongMemEval_S` (`arXiv:2410.10813`) and `MemoryAgentBench` Conflict Resolution slice

### Future Improvements

*   **Stage-1 Zero-Output-Token Decision Pre-Filter (`DecisionProvider`):** Re-introduce dedicated decision models (`gemini-decision-1`, `TypeSafe Jev`, or GA equivalents) behind a batched `DecisionProvider` interface once Phase 1 `Curator` passes `LongMemEval_S` / `MemoryAgentBench` baselines and measured async LLM spend or throughput justifies a pre-filter.
*   **Targeted Per-Agent Conflict Alerting (`memory_alerts`):** Add a PostgreSQL `memory_alerts` table piggybacked onto affected agents' next MCP responses (with optional live MCP push later) in Phase 2+ once context-to-memory refinement is validated and 100-agent concurrent overlap testing begins.
*   **Automatic Multi-Chunk Request Slicing (`ContentSlicer`) & Back-Buffer Micro-Batching:** Add automatic write chunking (`> 64 KiB` transcripts) and RAM micro-batching only if real workloads exceed the `64 KiB` single-write cap or saturate direct `raw_inbox` inserts.
*   **Visual Web Dashboard:** Build an optional browser UI consuming the HTTP JSON Observability & Manual Curation API (`GET /v1/memories`, `GET /v1/workspaces/{id}/graph`, `GET /v1/memories/{id}/explain`, manual edit/revert endpoints) once API contracts stabilize.
*   **In-Memory Go Dependency Graph Mirror:** Swap an in-memory adjacency mirror behind `DependencyIndex` if measured PostgreSQL 1–2 hop edge queries exceed foreground read latency budgets.
*   **PostgreSQL Row-Level Security (RLS) Multi-Org Mode:** Enable RLS policies on the existing leading `tenant_id` keys if expanding `mem1` from personal/single-team use to multi-organization hosting.
*   **Additional Search & Client Adapters:** Add optional ParadeDB `pg_search` behind `LexicalSearcher` on self-hosted PostgreSQL if built-in `tsvector` shows recall gaps, plus coding-agent lifecycle hooks (`SessionStart`/`PreToolUse`), Git commit-anchor invalidation, and an optional client-side offline SQLite cache.


--------------------------------------------------------------------------------

## Detailed Implementation Plan

Implementation proceeds in three incremental buildable checkpoints matching the two-layer priority order: **Phase 1a** (PostgreSQL 17 storage, migrations, and dependency graph), **Phase 1b** (background `Curator` worker, retrieval packer, and Priority 1 benchmark exit gate), and **Phase 2** (MCP server, localhost HTTP Observability & Manual Curation API, OTel telemetry, CLI, and `>= 100` concurrent load/chaos verification). No production code is generated during this design phase; every file boundary, contract, and verification gate is specified below.

### Target Files to Create/Modify

#### Phase 1a — Repository Bootstrap, Config, Security & PostgreSQL 17 Storage

##### 1. `go.mod` & `go.sum` (Create)
*   **Type / Scope:** Go module definition (`github.com/nacfson/nacfson-memory`, Go `1.27`).
*   **Proposed Changes:** Declare and pin core dependencies: `github.com/jackc/pgx/v5`, `github.com/google/uuid` (Go-side UUIDv7), `github.com/riverqueue/river`, `github.com/riverqueue/river/riverdriver/riverpgxv5`, `github.com/pgvector/pgvector-go`, `github.com/modelcontextprotocol/go-sdk` (`v1.7.0+`), `go.opentelemetry.io/otel`, and `github.com/pkoukk/tiktoken-go` (deterministic token counting).

##### 2. `docker-compose.yml` (Create)
*   **Type / Scope:** Local development and integration-test infrastructure.
*   **Proposed Changes:** Define a single PostgreSQL 17 service using `pgvector/pgvector:pg17` bound to `127.0.0.1:5432:5432` with `pg_isready` healthcheck, persistent data volume, and tuned `max_connections=100` / `shared_buffers=256MB`.

##### 3. `Makefile` (Create)
*   **Type / Scope:** Build and verification automation.
*   **Proposed Changes:** Define targets `build` (`go build -o bin/mem1 ./cmd/mem1`), `test`, `test-race`, `test-integration`, `lint`, `migrate`, `eval`, and `loadtest`.

##### 4. `internal/config/config.go` (Create)
*   **Type / Scope:** Configuration loader and startup validator (`MEM1_*` environment variables).
*   **Proposed Changes:** Load and validate `MEM1_DATABASE_URL`, `MEM1_HTTP_ADDR` (default `127.0.0.1:8787`), `MEM1_MCP_ADDR` (default `127.0.0.1:8788`), `MEM1_ADMIN_TOKEN` (fail startup if `MEM1_HTTP_ADDR` is non-loopback and token is empty), `MEM1_SERVING_MAX_CONNS` (`28`), `MEM1_CURATION_MAX_CONNS` (`6`), `MEM1_MAX_INFLIGHT` (`512`), `MEM1_MAX_WRITE_BYTES` (`65536`), `MEM1_HISTORY_RETENTION_N` (`20`, `0` = unbounded), `MEM1_CURATOR_PROVIDER`, `MEM1_CURATOR_BASE_URL`, `MEM1_CURATOR_MODEL`, `MEM1_CURATOR_API_KEY`, `MEM1_EMBED_SPACE_ID` (`openai/text-embedding-3-small:1536`), `MEM1_EMBED_DIM` (`1536`), and `MEM1_ALLOW_TRAINING_ENDPOINTS` (default `false`; reject known training-enabled Free-Tier endpoints at startup).

##### 5. `internal/security/scrubber.go` (Create)
*   **Type / Scope:** Inline deterministic secret scrubber and endpoint policy validator.
*   **Proposed Changes:** Implement `SecretScrubber` with regex + Shannon-entropy detectors for OpenAI/Anthropic/GitHub/AWS/GCP keys, JWTs, PEM private keys, Bearer headers, and PostgreSQL DSN passwords, replacing matches with `[REDACTED:<type>]` and returning redaction counts. Expose `ValidateProviderEndpoint(url string, allowTraining bool) error`.

##### 6. `migrations/0001_init.up.sql` & `migrations/0001_init.down.sql` (Create)
*   **Type / Scope:** Embedded (`//go:embed`) PostgreSQL 17 DDL migration.
*   **Proposed Changes:** Implement the exact 10-table schema from Technical Plan Section 3 (`vector` and `pg_trgm` extensions, `workspaces` seeded with `('default','general','general','none',0)`, monthly range-partitioned `zstd`-compressed `raw_inbox`, `memory_manifest` with constitution `CHECK` constraint and coupled-topic partial unique index, `memory_revisions`, `memory_citations`, `memory_embeddings` active-only `halfvec` HNSW, `memory_edges` forward+reverse indexes, `curation_decisions`, `purged_records`, and `runtime_controls`), plus `0001_init.down.sql` for local resets.

##### 7. `internal/storage/pool.go` (Create)
*   **Type / Scope:** Dual `pgxpool` lifecycle manager, migrator, and partition maintainer.
*   **Proposed Changes:** Run `0001_init.up.sql` and `rivermigrate` first; create isolated `servingPool` (`24–32` conns, `statement_timeout=100ms`) and `curationPool` (`4–8` conns, `statement_timeout=5s`) with `AfterConnect` registering `pgxvec.RegisterTypes`; create current and next-month `raw_inbox` partitions on startup and daily ticker; expose pool stat snapshots for `GET /v1/ops/status`.

##### 8. `internal/storage/workspaces.go` (Create)
*   **Type / Scope:** Workspace repository and commit-safe revision watermark helpers.
*   **Proposed Changes:** Implement `EnsureWorkspace`, `ListWorkspaces` (with active memory counts), `UpdateInheritGeneral`, `LockWorkspaceTx(ctx, tx, tenantID, workspaceID)` via `pg_advisory_xact_lock`, `BumpManifestRevisionTx`, and `ComputeCompositeETag(wsRev, generalRev, inheritGeneral)`.

##### 9. `internal/storage/inbox.go` (Create)
*   **Type / Scope:** Non-blocking raw inbox repository and River transactional enqueue helper.
*   **Proposed Changes:** Implement `InsertInboxAndEnqueueTx` (Go UUIDv7 `inbox_id`, SHA-256 hash, `ON CONFLICT DO NOTHING` on `idempotency_key`, atomic `river.InsertTx` with unique per-workspace job args), `ClaimPendingBatch(ctx, tx, tenantID, workspaceID, limit, maxBytes)`, `MarkInboxStatus` (including `attempt_count` increment and `dead_letter` transition), and `IsPurgedHash`.

##### 10. `internal/storage/manifest.go` (Create)
*   **Type / Scope:** Compacted manifest, append-only revisions, citations, export, and purge repository.
*   **Proposed Changes:** Implement `CreateMemoryTx`, `ReviseCoupledTopicTx` (monotonic `current_version + 1`), `SupersedeMemoryTx` (creates new `memory_id`, updates `supersedes_memory_id`/`superseded_by_memory_id`, marks prior `superseded`), `SoftRetireTx`, `RevertToVersionTx` (appends `v(N+1)` with `restored_from_version`), `HardPurgeTx` (deletes rows/embeddings and inserts `purged_records`), `PruneRevisionBodiesTx(historyRetentionN)` (sets `body=NULL, body_pruned=TRUE` keeping metadata permanently), `ListWorkspaceMemories`, `ListAllMemoriesKeyset` (UUIDv7 cursor + streaming iterator for `GET /v1/memories`), `ListProvisionalPending`, `GetMemoryWithRevisionsAndCitations`, `ExplainLineage`, `InsertCurationDecisionTx`, `FlushAccessTouches`, and `Get/UpdateRuntimeControls`.

##### 11. `internal/storage/embeddings.go` (Create)
*   **Type / Scope:** Active-only `pgvector` repository.
*   **Proposed Changes:** Implement `UpsertEmbeddingTx`, `DeactivateEmbeddingTx`, and `SearchVectorTopK` executing `SET LOCAL hnsw.iterative_scan = relaxed_order` inside a read transaction filtered by `(tenant_id, workspace_id, embedding_space_id, status='active')`.

##### 12. `internal/search/lexical.go` (Create)
*   **Type / Scope:** Stock PostgreSQL 17 `LexicalSearcher` implementation.
*   **Proposed Changes:** Query active `memory_manifest` rows using `websearch_to_tsquery('english', $q)` ranked by `ts_rank_cd(search_tsv, query)` combined with `pg_trgm` `similarity(topic_key, $q)` behind the swappable `LexicalSearcher` interface.

##### 13. `internal/graph/postgres_index.go` (Create)
*   **Type / Scope:** PostgreSQL `DependencyIndex` implementation.
*   **Proposed Changes:** Implement `LookupOutgoing` (inline `LEFT JOIN memory_manifest` computing zero-lock `premise_drifted`), `LookupReverseDependents` (using `idx_edges_reverse_active` with bounded limit), `UpsertEdges` (rejecting self-edges, cycles, and `> 5` active `DEPENDS_ON` outgoing edges per memory), and `ExportWorkspaceGraph` (nodes + edges JSON payload).

#### Phase 1b — Background Curation Worker, Retrieval Packer & Quality Eval Gate

##### 14. `internal/curation/interfaces.go` (Create)
*   **Type / Scope:** `Curator` interface, structured plan DTOs, and deterministic policy validators.
*   **Proposed Changes:** Define `Curator`, `CurateRequest`, `CuratePlan`, `ReverifyRequest`, `ReverifyDecision`, and `ValidatePlan(workspaceKind, sourceAuthority, plan)` rejecting automated `constitution` mutations, technical/project classifications targeting `workspace:general`, and invalid dependency graphs.

##### 15. `internal/curation/openai_curator.go` (Create)
*   **Type / Scope:** Structured-output LLM `Curator` adapter and offline mock.
*   **Proposed Changes:** Implement OpenAI-compatible JSON-schema client with explicit timeouts, token-usage accounting, and strict JSON schema decoding; provide deterministic `MockCurator` for unit tests and CI.

##### 16. `internal/embedding/openai_embedder.go` (Create)
*   **Type / Scope:** Batched `Embedder` adapter and offline mock.
*   **Proposed Changes:** Implement batched `/v1/embeddings` client tagged with `embedding_space_id` and dimension check; provide deterministic `MockEmbedder` for offline tests.

##### 17. `internal/curation/fallback.go` (Create)
*   **Type / Scope:** Circuit breaker and deterministic provisional fallback handler.
*   **Proposed Changes:** Implement 3-failure / `60s` circuit breaker with half-open probe; on open circuit or `force_provisional_fallback=true`, write scrubbed inbox summaries strictly with `durability='working'` and `curation_state='provisional_heuristic'` without modifying `constitution` or superseding `curator_verified` records.

##### 18. `internal/curation/worker.go` (Create)
*   **Type / Scope:** River background workers and periodic maintenance loops.
*   **Proposed Changes:** Implement `CurateWorkspaceWorker` (Phase A short read tx -> Phase B zero-DB-conn provider call -> Phase C short advisory-locked commit tx + `curation_decisions` audit + bounded `ReverifyDependentsJob` enqueue + 3-attempt `dead_letter` handling), `ReverifyDependentsWorker` (`<= 25` dependents per batch), `ProvisionalReplaySweeper` (`<= 10`/min from `idx_manifest_provisional`), and `AccessTouchFlusher` (`30–60s` RAM batch update on `curationPool`).

##### 19. `internal/retrieval/packer.go` (Create)
*   **Type / Scope:** Hybrid retrieval coordinator and hard `<= 2,000` token packer.
*   **Proposed Changes:** Implement composite `ETag` short-circuit, parallel `servingPool` recall (`constitution` merge with `workspace:<id>` overriding `workspace:general`, vector top-20, lexical top-20, RRF merge, 1-hop `DependencyIndex.LookupOutgoing` drift hydration) under `<= 100 ms` context deadline, and deterministic `tiktoken` packer enforcing `max_tokens <= 2,000` (`constitution <= 500` tok, `200` tok stub headroom, full bodies first, overflow inverted to 1-line `summary_stub` previews with `expandable: true`).

##### 20. `internal/service/memory_service.go` (Create)
*   **Type / Scope:** Core application facade shared by MCP, HTTP API, CLI, and eval runner.
*   **Proposed Changes:** Expose `IngestWrite`, `RecallContext`, `ExpandMemories`, `ManualCreate`, `ManualEdit`, `RevertMemory`, `SoftRetire`, `HardPurge`, `ListWorkspaces`, `UpdateWorkspace`, `GetMemory`, `GetRevisions`, `ExplainMemory`, `GetGraph`, `ExportAllMemories` (enforcing `max_concurrent_exports = 2` semaphore on `curationPool`), `OpsStatus`, `ListCurationDecisions`, and `UpdateControls`.

##### 21. `eval/runner.go` & `eval/datasets/README.md` (Create)
*   **Type / Scope:** Priority 1 quality evaluation harness (`mem1 eval`).
*   **Proposed Changes:** Ingest `LongMemEval_S` and `MemoryAgentBench` Conflict Resolution datasets through the real `MemoryService` + background River worker against local PG17, query strictly with `max_tokens <= 2,000`, and fail exit code non-zero unless `0` token-cap breaches, `0` `constitution`/`workspace:general` boundary violations, `>= 85%` conflict resolution accuracy, and `>= 75%` `LongMemEval_S` accuracy pass.

#### Phase 2 — Telemetry, MCP Server, HTTP Observability API, CLI & Verification Suites

##### 22. `internal/telemetry/otel.go` (Create)
*   **Type / Scope:** OpenTelemetry tracing and metrics instrumentation.
*   **Proposed Changes:** Configure W3C `traceparent` propagation, Span Links across ingest -> `raw_inbox` -> River job -> `curation_decisions`, and metrics for inflight requests, recall/write latency histograms, token counts, circuit-breaker state, and pool wait stats.

##### 23. `internal/mcpserver/server.go` (Create)
*   **Type / Scope:** Day-1 MCP wire surface (`modelcontextprotocol/go-sdk v1.7.0+`).
*   **Proposed Changes:** Implement Streamable HTTP (`2026-07-28` stateless + `2025-11-25` fallback) and optional `stdio` server registering `memory_write`, `memory_recall` (fail-open returning `degraded: true`, `X-Memory-Degraded: true`, `Cache-Control: no-store` on DB/pool failure—never `200 OK []`), `memory_expand`, `memory_manage` (`503` on DB failure), and resource `mem1://workspaces/{id}/constitution`, mirroring `manifest_etag`, `workspace_revision`, `idempotency_key`, and `degraded` in JSON and headers.

##### 24. `internal/httpapi/server.go`, `internal/httpapi/middleware.go`, `internal/httpapi/handlers.go` (Create)
*   **Type / Scope:** Localhost-first HTTP JSON Observability & Manual Curation API (no Web UI).
*   **Proposed Changes:** Implement Go stdlib `net/http` mux serving all 17 endpoints in Technical Plan Section 7B, `MEM1_MAX_INFLIGHT = 512` admission middleware, `64 KiB` body cap (`413`), loopback/Bearer auth guard, keyset JSON and `Accept: application/x-ndjson` streaming encoder for `GET /v1/memories`, and `503 Service Unavailable` error mapping on DB outages.

##### 25. `cmd/mem1/main.go` (Create)
*   **Type / Scope:** Single static binary CLI entry point.
*   **Proposed Changes:** Wire subcommands `serve` (MCP + HTTP API + River workers + background sweepers with graceful `SIGTERM`/`SIGINT` shutdown), `migrate`, `list`, `export`, `explain`, `revert`, `purge`, and `eval`.

##### 26. Automated Test Suites (Create)
*   `internal/security/scrubber_test.go` — secret redaction regex/entropy coverage and free-tier training-endpoint rejection.
*   `internal/retrieval/packer_test.go` — strict `<= 2,000` token cap, `<= 500` constitution cap, `workspace:<id>` override precedence over `workspace:general`, 1-line stub inversion, and `premise_drifted` propagation.
*   `internal/curation/worker_test.go` — constitution write rejection, `workspace:general` technical-decision rejection, `<= 5` outgoing `DEPENDS_ON` cap, circuit-breaker provisional fallback + replay, and 3-attempt `dead_letter` isolation.
*   `internal/storage/integration_test.go` — PostgreSQL 17 integration tests for Migration `0001`, coupled-topic uniqueness, `DEPENDS_ON` pin drift detection, `history_retention_n` body pruning, append-only monotonic rollbacks, `hard_purge` re-ingestion suppression, and `GET /v1/memories` keyset + NDJSON streaming.
*   `internal/httpapi/api_test.go` & `internal/mcpserver/mcp_test.go` — full wire tests for all 17 HTTP endpoints, loopback vs. Bearer auth enforcement, `413` oversized write handling, composite `ETag` `304` short-circuit, and `X-Memory-Degraded` + `Cache-Control: no-store` vs. `503` behavior.
*   `tests/load/concurrency_test.go` — Priority 2 open-loop `>= 100` concurrent agent load and chaos harness (`go test -tags=load -race`) validating sustained concurrent writes/reads, `p95` recall `<= 100 ms`, zero `409 Conflict`, zero `200 OK []` during induced PG outage, and provisional self-healing replay during induced `Curator` outage.

##### 27. Repository Documentation Updates (Modify)
*   `README.md` (`Modify`) — replace greenfield placeholders (`None`, `<test-command>`) with `mem1` setup, Docker PG17 bootstrap, test, and eval commands upon implementation.
*   `docs/designs/SITEMAP.md` (`Modify` at Step 6) — register this finalized design specification.

### Verification Plan

*   **Compilation / Build:** `go build -o bin/mem1 ./cmd/mem1` exits `0` and produces one static binary.
*   **Unit & Race Detection Tests:** `go test -race ./internal/... ./cmd/...` passes with zero race warnings.
*   **Static Analysis & Linting:** `go vet ./...` and `golangci-lint run ./...` report zero issues.
*   **Test Coverage Requirement:** `go test -coverprofile=coverage.out ./internal/...` achieves `>= 80%` statement coverage across `internal/security`, `internal/curation`, `internal/retrieval`, `internal/graph`, and `internal/storage`.
*   **Priority 1 Integration & Curation Eval Gate:**
    ```bash
    docker compose up -d postgres \
      && ./bin/mem1 migrate \
      && go test -tags=integration -race ./internal/storage/... ./internal/httpapi/... ./internal/mcpserver/... \
      && ./bin/mem1 eval --suite=longmemeval_s,memoryagentbench_conflict --max-tokens=2000
    ```
    Must verify `0` token-cap breaches, `0` constitution or `workspace:general` boundary violations, `>= 85%` on `MemoryAgentBench` Conflict Resolution, and `>= 75%` on `LongMemEval_S`.
*   **Priority 2 Concurrency & Chaos Gate:**
    ```bash
    go test -tags=load -race ./tests/load/...
    ```
    Must sustain `>= 100` concurrent in-flight requests with `p95` recall `<= 100 ms`, zero `409 Conflict`, zero `200 OK []` responses under induced Postgres outages, bounded `GET /v1/memories` export isolation, and verified provisional replay under induced `Curator` outages.

--------------------------------------------------------------------------------

*Drafted with EGM*
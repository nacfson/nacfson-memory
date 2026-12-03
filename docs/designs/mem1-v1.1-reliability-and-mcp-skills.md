# mem1 v1.1: Live-Eval Reliability Fixes and MCP Skills (SEP-2640)

*   **Author:** nacfson
*   **Status:** Proposed
*   **Date:** 2026-11-25

--------------------------------------------------------------------------------

## Overview

This design specifies the `mem1` v1.1 update on top of the accepted [mem1 v1 design](./mem1-v1-design.md). It addresses two operational gaps surfaced during live testing:

1.  **Live-curation reliability and observability defects** found in the [2026-11-24 live DeepSeek evaluation](../reports/2026-11-24-live-deepseek-eval.md): a crash in dead-letter inspection when discarded River jobs exist, dead-lettered writes under `json_object`-only LLM providers due to missing typed `depends_on` examples, inconsistent `DEPENDS_ON` topic splitting, and inaccurate token accounting in `curation_decisions`.
2.  **Zero-setup memory workflow delivery across all MCP clients (web chat, desktop assistants, and coding CLIs):** Raw MCP tool definitions (`memory_write`, `memory_recall`, `memory_expand`, `memory_manage`) tell an AI client *what* parameters exist, not *when* to recall before answering, *how* to pick `'general'` versus project workspaces, or *what* to write versus skip. `mem1` v1.1 publishes a built-in Agent Skill over MCP (**SEP-2640**, `io.modelcontextprotocol/skills`) so any compatible client—including web chat interfaces that have no local shell or hook mechanism—discovers the memory workflow directly from the MCP server. For coding-CLI users who also want deterministic pre-prompt recall, `mem1` provides an optional hook configuration guide without requiring hooks anywhere.

## The Problem

1.  **Dead-letter inspection fails exactly when it is needed:** When a River curation job is discarded after exhausting retries, `GET /v1/ops/dead-letters` and `./bin/mem1 dead-letters` fail with HTTP `503` because `river_job.errors` (`jsonb[]`) is scanned into a single `json.RawMessage` byte slice. Operators cannot inspect discarded jobs through the supported CLI or HTTP API and have to query PostgreSQL directly.
2.  **`json_object`-fallback LLM curators emit malformed `depends_on` fields and skip dependency edges:** Providers that reject strict `json_schema` (such as `deepseek-chat`) fall back to `json_object` mode and rely solely on the system prompt for nested object shapes. Because the current prompt describes `depends_on` only in prose without a typed JSON example, the model emitted `"expected_to_rev": true` (boolean instead of integer), causing all three curation attempts to fail and dead-lettering a valid working memory. Separately, the prompt does not clearly distinguish refining an existing topic (`revise`) from storing a downstream assumption as a separate `DEPENDS_ON`-linked topic, leaving `memory_edges` empty in cross-component scenarios.
3.  **Audit token totals overcount multi-mutation batches and omit failed retries:** Every mutation emitted from a single LLM batch call currently stamps the full batch `prompt_tokens` and `completion_tokens` onto its `curation_decisions` row. Summing the table overstates actual API spend (9,070 reported vs. 8,024 actual in the 11-write DeepSeek run), while failed retry attempts consume unrecorded tokens.
4.  **Connected MCP clients lack portable memory usage instructions:** Connecting a web assistant or coding CLI to `mem1`'s MCP endpoint exposes four raw tools without operating instructions. Users must manually copy prompt rules into every client or repository to get consistent recall-before-answering and write-filtering behavior, and web conversation clients have no local hook or filesystem configuration mechanism to attach external scripts.

**Proposed Solution:** Fix the `DiscardedRiverJob.Errors` scan bug with a discarded-job integration test; add a typed `depends_on` object example and concise split-versus-revise rule to the curator prompt; correct batch and failed-attempt token reporting; and extend `mem1`'s stateless MCP server with SEP-2640 (`io.modelcontextprotocol/skills`) to serve a built-in `mem1` workflow `SKILL.md` as the primary guidance layer for all clients (web chat and coding CLIs alike). Document client-side lifecycle hooks strictly as an optional add-on guide for hook-capable coding CLIs.

## Goals

*   **Zero-Error Dead-Letter Inspection:** `GET /v1/ops/dead-letters` and `./bin/mem1 dead-letters` return HTTP `200` and valid JSON arrays for discarded River jobs, verified by an integration test containing a real discarded `river_job` row.
*   **Reliable Curation Under `json_object` Fallback:** Live curation with `json_object`-fallback providers (verified with `deepseek-chat`) produces `0` schema-mismatch dead letters on the 3-scenario evaluation rubric (passing all 9 checks) without increasing system-prompt overhead beyond ~100 extra tokens.
*   **Accurate Token Cost Accounting:** Summing `prompt_tokens` and `completion_tokens` across committed `curation_decisions` rows matches actual provider API usage for multi-mutation batches with zero double-counting, and failed retry attempts have observable token usage.
*   **Universal MCP Skill Delivery (SEP-2640):** `mem1`'s stateless `/mcp` and `mem1 mcp-stdio` surfaces advertise `io.modelcontextprotocol/skills`, implement `skills/list`, `skills/get`, and `skill://` `resources/read` with SHA-256 digests, and deliver a concise `SKILL.md` playbook that works via MCP tools alone across web conversations, desktop clients, and coding CLIs (covering recall-before-work, `'general'` vs. project workspace boundaries, write filtering, and `premise_drifted` handling).
*   **Optional Hook Configuration Guide (Not a Requirement):** Provide a concise, opt-in configuration guide for users of coding CLIs that support lifecycle hooks (such as Claude Code `SessionStart` / `UserPromptSubmit`), while keeping MCP + `SKILL.md` fully self-sufficient with no hook dependency.
*   **No Regressions to v1 Invariants:** Preserve stateless HTTP `/mcp` (zero SSE streams), `<= 2,000`-token recall packing, `p95 <= 100 ms` recall SLO, and `>= 80%` per-package statement coverage (including `internal/storage`, currently at `80.2%`).

## Non-Goals

*   **Mandatory Client Hooks or Host-Specific Automation:** Hooks are never required to use `mem1`; web and chat clients that lack hook support operate strictly over MCP tools and the SEP-2640 `SKILL.md`.
*   **Server-Side Prompt Interception:** Because MCP is request/response over JSON-RPC, the `mem1` server supplies skill instructions and tools but cannot force an external client to call `memory_recall` before generating text.
*   **Stateful MCP Sessions or MCP Elicitation:** `mem1` keeps stateless Streamable HTTP JSON responses on `/mcp`; replacing `confirm-token` with interactive MCP Elicitation is out of scope for v1.1.
*   **Replacing Mock Embeddings or Running Full `LongMemEval_S` / `MemoryAgentBench` Suites:** Configuring a live `1536`-dim embedding provider and executing full Priority 1 benchmark datasets remain separate operational milestones after these fixes land.
*   **Multi-Skill Registry or User-Editable Skills in PostgreSQL:** `mem1` v1.1 serves its own embedded static skill package compiled into the Go binary; dynamic user-authored skill hosting is out of scope.
*   **Heavy Few-Shot Prompt Engineering Before Benchmark Baselines:** Prompt changes stay concise and schema-focused rather than overfitting large few-shot blocks to the 11-write DeepSeek smoke test.

## Open Questions

None. All four open questions were resolved prior to drafting the Technical Plan.

## Critical User Journeys (CUJs)

### CUJ 1: Operator Inspects Discarded River Jobs After a Curation Failure

*   **Given:** A running `mem1` instance backed by PostgreSQL 17 containing at least one dead-lettered `raw_inbox` item and at least one discarded `river_job` row with a populated `errors` (`jsonb[]`) array.
*   **When:** The operator runs `./bin/mem1 dead-letters` or sends `GET /v1/ops/dead-letters` with `MEM1_ADMIN_TOKEN`.
*   **Then:** The endpoint returns HTTP `200` with both `dead_letters` and `discarded_jobs` populated, where each discarded job's `errors` field serializes as a valid JSON array of River attempt error objects without scan errors.

### CUJ 2: `json_object`-Fallback Curator Handles Working TODOs and `DEPENDS_ON` Links

*   **Given:** `mem1 serve` configured with `MEM1_CURATOR_PROVIDER=openai_compat` targeting a provider that falls back from strict `json_schema` to `json_object` (such as `deepseek-chat`).
*   **When:** An agent submits a working TODO note followed by a completion note, and in another workspace submits an architectural decision (`D1`), a downstream component note relying on `D1` (`D2`), and a replacement decision (`D3`).
*   **Then:**
    *   The working TODO is saved as `working` (not dead-lettered due to boolean `expected_to_rev`) and cleanly retired when completed.
    *   `D2` either creates a separate topic linked to `D1` via valid integer `expected_to_rev` `DEPENDS_ON` edges (surfacing `premise_drifted: true` after `D3` supersedes `D1`) or, when no edge is emitted, emits `depends_on: []` without schema validation failures.
    *   Zero inbox items move to `dead_letter`.

### CUJ 3: External Analytics & Local SQL Audit Fair Per-User Cost and Efficiency

*   **Given:** A workspace receives multiple inbox items processed in one `CurateBatch` LLM call emitting 2+ mutations, another workspace triggers failed curation retries, and clients call MCP tools and embeddings.
*   **When:** `mem1` processes those requests and emits structured JSON logs to `stderr` while committing decisions to PostgreSQL.
*   **Then:**
    *   `stderr` emits one metadata-only JSON log event per LLM attempt (`curation_llm_call`, including failed retries), per MCP tool/skill call (`mcp_call`), and per embedding call (`embed_call`) with zero user payload, query text, memory bodies, summary stubs, or `topic_key` values.
    *   Summing `prompt_tokens` and `completion_tokens` in `curation_decisions` matches actual committed batch usage (row 1 holds batch tokens, subsequent rows hold `0`) with zero database schema migrations.

### CUJ 4: Web Assistant or Coding CLI Uses `mem1` Automatically via SEP-2640 Skill (No Hooks Required)

*   **Given:** `mem1 serve` (HTTP `/mcp`) or `mem1 mcp-stdio` is connected to any SEP-2640 MCP client—including a web conversation assistant that has no local shell or hook support.
*   **When:** The client initializes, discovers `io.modelcontextprotocol/skills`, calls `skills/list`, and loads `skill://mem1/SKILL.md` via `skills/get` and `resources/read`.
*   **Then:**
    *   The server returns the skill metadata, URI, byte size, and matching SHA-256 digest over stateless JSON-RPC without SSE streams and without serving executable scripts.
    *   The assistant follows `SKILL.md` using MCP tools alone: calling `memory_recall` before answering substantive questions, routing personal preferences to `'general'` and project knowledge to project workspaces, filtering out chitchat/secrets on `memory_write`, and surfacing `premise_drifted: true` warnings.
    *   Non-SEP-2640 MCP clients continue calling the four existing tools and constitution resource with zero breaking changes.

### CUJ 5: Coding-CLI User Optionally Configures a Pre-Prompt Recall Hook (Opt-In Guide)

*   **Given:** A developer using a hook-capable coding CLI (such as Claude Code) who chooses to supplement the MCP skill with deterministic pre-prompt recall.
*   **When:** The developer follows the optional hook configuration guide (`docs/guides/hooks.md`) to add a `SessionStart` or `UserPromptSubmit` hook targeting `mem1`.
*   **Then:** The optional hook queries `mem1` fail-open with a short timeout (so `mem1` outages never block prompts) and injects recalled context within `<= 2,000` tokens, while users who skip hooks continue operating with MCP + `SKILL.md` alone.

--------------------------------------------------------------------------------

## Technical Plan (Architecture)

All v1.1 changes stay inside the existing single-binary Go + PostgreSQL 17 architecture with **zero database migrations**, **zero new third-party Go dependencies**, and **zero changes to the stateless HTTP `/mcp` transport**.

```text
+-------------------------------------------------------------------------+
| MCP Clients (Web Assistants, Desktop Clients, Coding CLIs)              |
|  - Standard tools: memory_write / recall / expand / manage              |
|  - SEP-2640 (opt-in): skills/list -> skills/get -> resources/read       |
|  - Optional CLI hooks (docs/guides/hooks.md -> /v1/... or /mcp)         |
+------------------------------------+------------------------------------+
                                     | Stateless JSON-RPC (HTTP /mcp or stdio)
                                     v
+-------------------------------------------------------------------------+
| internal/mcpserver                                                      |
|  - ServerCapabilities.AddExtension("io.modelcontextprotocol/skills")    |
|  - Embedded skill catalog (//go:embed skills/mem1/SKILL.md + sha256)    |
|  - Custom methods: skills/list, skills/get; Resource: skill://mem1/...  |
|  - Metadata-only slog event: mcp_call (no payloads/queries/bodies)      |
+------------------+-----------------------------------+------------------+
                   |                                   |
                   v                                   v
+--------------------------------------+  +-------------------------------+
| internal/retrieval (Packer)          |  | internal/curation             |
|  - Pre-DB EmbedBatch + embed_call    |  |  - curatorSystemPrompt:       |
|    metadata log (via optional slog)  |  |    typed depends_on example + |
|                                      |  |    1-sentence split rule      |
+------------------+-------------------+  |  - CurateBatch returns usage  |
                   |                      |    on both success & failure  |
                   |                      |  - worker.go:                 |
                   |                      |    * curation_llm_call log    |
                   |                      |    * embed_call log           |
                   |                      |    * row-1 token attribution  |
                   |                      +---------------+---------------+
                   v                                      v
+-------------------------------------------------------------------------+
| internal/storage (PostgreSQL 17 — no 0002 migration)                    |
|  - ListDeadLetters: scan river_job.errors (jsonb[]) cleanly into JSON   |
|  - curation_decisions: row 1 gets batch tokens, rows 2..K get 0         |
+-------------------------------------------------------------------------+
                                     |
                                     v
                     stderr JSON logs (log/slog)
                                     |
                                     v
                  External Cloud Analytics Platform
```

### 1. Dead-Letter Inspection Fix (`internal/storage`)

*   **Root cause:** River stores `river_job.errors` as PostgreSQL `jsonb[]`, whereas `DiscardedRiverJob.Errors` in [`internal/storage/pool.go`](../../internal/storage/pool.go) is `json.RawMessage` (`[]byte`). `pgx` attempts to scan a `jsonb[]` element directly into `uint8` and fails with HTTP `503`.
*   **Fix:** Change `DiscardedRiverJob.Errors` to `[]json.RawMessage` (removing `omitempty` so empty error arrays serialize consistently as `[]`) and update the `ListDeadLetters` SQL projection for `river_job` to `COALESCE(errors, '{}'::jsonb[])`, normalizing `nil` slices to `[]json.RawMessage{}`. Scanning directly into `[]json.RawMessage` preserves typed slice access for Go callers while serializing as a JSON array `[...]` on the wire.
*   **Verification boundary:** Add an integration test in `internal/storage/integration_test.go` that inserts a real discarded `river_job` row with a populated `errors` `jsonb[]` entry and verifies `ListDeadLetters` returns both `dead_letters` and `discarded_jobs` with valid JSON payloads.

### 2. Curator Prompt Schema & Cross-Component Edge Guidance (`internal/curation`)

*   **Typed `depends_on` schema example:** Update `curatorSystemPrompt` in [`internal/curation/openai_curator.go`](../../internal/curation/openai_curator.go) so the inline JSON template explicitly shows the typed object shape for `depends_on` entries—`{"target_memory_id":"M1","expected_to_rev":1,"rationale":"short reason"}`—and explicitly states that `expected_to_rev` is an integer matching the candidate's current `version` (never a boolean), using `[]` when no dependency exists.
*   **Concise split-versus-revise rule:** Add one concise rule to rule #4/#7 distinguishing additive refinement of the same component (`revise`) from downstream component assumptions that rely on an upstream architectural decision (create a separate topic with a `depends_on` entry referencing the upstream candidate's short ref and integer version). Keep total prompt addition under ~80 tokens to avoid prompt bloat or overfitting prior to full `LongMemEval_S` / `MemoryAgentBench` runs.
*   **Repair-prompt reinforcement:** When `CompileRawPlan` or `ValidatePlan` fails and triggers the single repair round-trip in `OpenAICurator.CurateBatch`, keep the exact validation error plus a reminder of valid integer `expected_to_rev` types when `depends_on` fails unmarshaling.

### 3. Metadata-Only Raw Telemetry & Row-1 DB Fix (`internal/curation`, `internal/mcpserver`, `internal/retrieval`)

All structured telemetry is emitted through the existing `slog.NewJSONHandler(stderr, ...)` configured in [`cmd/mem1/main.go`](../../cmd/mem1/main.go). `mem1` performs zero in-process or in-database aggregation; your external analytics platform ingests and rolls up these events.

*   **Hard privacy invariant:** No telemetry event may ever include raw user messages, `content`, `query`, `body`, `summary_stub`, `topic_key`, `rationale`, tokens/secrets, or redacted snippets. Only identifiers (`workspace_id`, `agent_id`), categorical fields (`tool`, `method`, `provider`, `model`, `outcome`, `caller`), booleans (`degraded`, `truncated`, `replayed`), and integer counters (`attempt`, `batch_size`, `mutations`, `prompt_tokens`, `completion_tokens`, `tokens_returned`, `content_bytes`, `input_chars`, `duration_ms`) are logged.
*   **Event 1 — `curation_llm_call` (`internal/curation/worker.go` + `openai_curator.go`):**
    *   To avoid losing token usage when a call fails validation or repair, `OpenAICurator.CurateBatch` attaches cumulative call usage (`ProviderName`, `ModelName`, `PromptTokens`, `CompletionTokens`, `APICalls`) onto a structured error wrapper (`CurateUsageError`) whenever at least one HTTP 200 LLM response was decoded.
    *   `CurateWorkspaceWorker.processBatch` times `CurateBatch` and emits exactly one `slog.Info("curation_llm_call", ...)` event per `CurateBatch` invocation across all outcomes (`outcome`: `"ok"`, `"validation_failed"`, `"provider_error"`, `"provisional_fallback"`), including `workspace_id`, `provider`, `model`, `attempt`, `batch_size`, `mutations`, `prompt_tokens`, `completion_tokens`, `api_calls`, and `duration_ms`.
*   **Event 2 — `mcp_call` (`internal/mcpserver/server.go`):**
    *   Emit one `slog.Info("mcp_call", ...)` event inside each MCP tool handler (`memory_write`, `memory_recall`, `memory_expand`, `memory_manage`) and skill/resource handler (`skills/list`, `skills/get`, `resources/read`) recording `method`/`tool`, `workspace_id` (empty for `skills/*`), `agent_id` (when supplied), `outcome` (`"ok"`, `"degraded"`, `"saturated"`, `"invalid_params"`, `"error"`), `duration_ms`, and tool-specific integer metadata (`content_bytes`, `replayed`, and `redactions` for `memory_write`; `degraded`, `tokens_returned`, `memory_count`, and `stub_count` for `memory_recall`; `tokens_returned`, `truncated`, and `memory_count` for `memory_expand`; `action` for `memory_manage`).
*   **Event 3 — `embed_call` (`internal/curation/worker.go` + `internal/retrieval/packer.go`):**
    *   Add an optional `WithLogger(logger *slog.Logger) *Packer` setter on `retrieval.Packer` (defaulting to `nil` / silent in tests unless attached in `cmd/mem1/main.go`) so existing callers stay backward-compatible.
    *   Emit `slog.Info("embed_call", ...)` in `Packer` (pre-recall query embedding, `caller="recall"`), `CurateWorkspaceWorker` (`caller="curation_candidates"`), and `EmbedMemoryWorker` (`caller="worker"`), recording `caller`, `workspace_id`, `space_id`, `input_chars`, `outcome` (`"ok"`, `"breaker_open"`, `"error"`), and `duration_ms`.
*   **5-line first-row DB fix (`internal/curation/worker.go`):**
    *   Inside `commitPhaseC`, track `tokensRecorded := false`. On the first mutation in the batch that commits without a mid-flight savepoint rollback, write `plan.PromptTokens` and `plan.CompletionTokens` into `curation_decisions` and set `tokensRecorded = true`; all subsequent committed rows in that batch write `0, 0`. If a mutation rolls back due to `ErrConflict` / `ErrNotFound`, `tokensRecorded` remains `false` so the next committed row still captures the batch total accurately.

### 4. SEP-2640 Skills over MCP (`internal/mcpserver`) & Optional Hook Guide (`docs/guides/`)

*   **Protocol conformance (`io.modelcontextprotocol/skills` on `go-sdk v1.8.0`):**
    *   In `mcpserver.NewServer`, declare `caps.AddExtension("io.modelcontextprotocol/skills", nil)` alongside the existing `Tools` (`ListChanged: false`) and `Resources` (`ListChanged: false, Subscribe: false`) capabilities.
    *   Keep `StreamableHTTPOptions{Stateless: true, JSONResponse: true}` unchanged—all SEP-2640 calls (`skills/list`, `skills/get`, `resources/read`) are pure stateless JSON-RPC request/response pairs with zero SSE streams.
*   **Embedded single-file skill catalog (`internal/mcpserver/skills.go` + `internal/mcpserver/skills/mem1/SKILL.md`):**
    *   Embed `skills/mem1/SKILL.md` into the Go binary via `//go:embed` (text-only, zero scripts served over MCP).
    *   At package initialization / server construction, parse the YAML frontmatter block (`name`, `description`, `license`) into a lossless JSON map, measure raw byte `size`, and compute `digest = "sha256:" + hex.EncodeToString(sha256.Sum256(rawBytes))`. Validate on startup (and in unit tests) that frontmatter `name` and `description` are non-empty and match the served bytes.
*   **Wire methods & resource handler:**
    *   **`skills/list`** (registered via `mcp.AddReceivingCustomMethod`): accepts optional pagination params (`cursor`), returns URI-sorted `skills` slice containing the single `skill://mem1/SKILL.md` entry (`uri`, `frontmatter`, `resources: [{uri, digest, size}]`), plus `cacheScope: "session"` and `ttlMs: 3600000`.
    *   **`skills/get`** (registered via `mcp.AddReceivingCustomMethod`): accepts `{"uri": "skill://mem1/SKILL.md"}`. Returns `{"resultType": "complete", "uri": ..., "frontmatter": ..., "resources": [...]}` on exact match, or JSON-RPC error `-32602` (`Invalid params`) if `uri` is missing, malformed, or unknown.
    *   **`resources/read`** (registered via `srv.AddResource` for `skill://mem1/SKILL.md`, `MIMEType: "text/markdown"`): returns the exact raw embedded bytes of `SKILL.md` whose SHA-256 matches the manifest `digest`.
*   **`SKILL.md` playbook content (MCP-tool-only, works in web chat and coding CLIs):**
    *   Instructs agents to: (1) call `memory_recall` before substantive tasks or recommendations using the active project slug (or `'general'` for non-project chats); (2) route personal profile/preferences to `'general'` and project architecture/decisions/working notes to the project workspace; (3) call `memory_expand` only when a returned 1-line `summary_stub` is needed; (4) call `memory_write` for durable facts, decisions, preferences, or explicit working TODOs—skipping greetings, secrets, and raw transcripts; (5) treat `premise_drifted: true` as a warning to verify downstream assumptions against the attached replacement stub; and (6) never attempt unconfirmed privileged `memory_manage` mutations without an operator-supplied `confirmation_token`.
*   **Optional coding-CLI hook guide (`docs/guides/hooks.md`):**
    *   Documents an opt-in recipe for hook-capable coding CLIs (such as Claude Code `SessionStart` / `UserPromptSubmit`) showing a short-timeout (`<= 500 ms`), fail-open HTTP call to `mem1` (or `mem1` CLI) that injects recalled context without ever blocking prompts if `mem1` is stopped. Explicitly states that hooks are optional and unnecessary for web chat clients or users relying on MCP + `SKILL.md`.

--------------------------------------------------------------------------------

## Alternatives Considered

### Alternative A: In-Database Telemetry Aggregation via `0002` Schema Migration (`curation_batches`)

*   **Pros:** Stores exact call-level token counts and failed retry attempts durably inside PostgreSQL without depending on log shipping, and separates 1-per-call billing rows from 1-per-mutation `curation_decisions` rows.
*   **Cons:** Introduces a database schema migration (`0002`), expands `internal/storage` query maintenance, and turns `mem1`'s operational PostgreSQL database into an analytics store.
*   **Reason for Rejection:** Rejected by author: an external cloud analytics platform will ingest and aggregate telemetry outside `mem1`, so building in-database billing rollups and schema migrations inside `mem1` duplicates external infrastructure.

### Alternative B: LLM-Only Structured Logs (Skipping `mcp_call` and `embed_call`) or Zeroing `curation_decisions` Token Columns

*   **Pros:** Emitting only `curation_llm_call` reduces code diff size; writing `0` to `curation_decisions` token columns enforces a strict single source of truth in logs.
*   **Cons:** Skipping `mcp_call` and `embed_call` leaves external cloud analytics unable to detect per-workspace MCP call load, recall degradation, or embedding latency/errors. Writing `0` to `curation_decisions` removes convenient local SQL token checks during offline/local evaluations when the external analytics stack is not running.
*   **Reason for Rejection:** Rejected by author: Option 1 (emitting all three metadata-only `slog` events plus the 5-line row-1 fix in `curation_decisions`) preserves both full external fairness visibility and accurate local SQL totals with zero schema migrations.

### Alternative C: Bundling Executable Helper Scripts Inside `skill://mem1/scripts/`

*   **Pros:** Allows coding-CLI agents to fetch local helper scripts straight from the MCP server without accessing the repository.
*   **Cons:** `memory_recall`, `memory_expand`, and `GET /v1/memories` already return structured JSON directly, and `mem1`'s background `Curator` LLM already structures raw `memory_write` text—so a client-side script adds maintenance and approval friction without providing new semantic capability. It also exposes shell/Python files to web conversation clients (which have no local shell or hook runtime) and widens the MCP server's security review surface.
*   **Reason for Rejection:** Rejected by author: serving `SKILL.md` only over MCP keeps the skill surface strictly non-executable and text-only across web chat and coding CLIs, relying on `mem1`'s native JSON and background `Curator`, while optional coding-CLI hook recipes stay in repository documentation (`docs/guides/hooks.md`).

### Alternative D: Relying on Mandatory Client Lifecycle Hooks Instead of SEP-2640 Skills

*   **Pros:** Guarantees deterministic pre-prompt recall before the LLM generates its first token in coding CLIs that support lifecycle hooks.
*   **Cons:** Web conversation clients and many MCP hosts do not expose lifecycle hooks at all; making hooks mandatory breaks cross-client portability and forces per-host setup.
*   **Reason for Rejection:** Rejected by author: pre-hooks and end-hooks must remain strictly optional (documented as an opt-in guide), while SEP-2640 `SKILL.md` + MCP tools remain the self-sufficient primary workflow for every client.

### Alternative E: Proportional Token Splitting Across `curation_decisions` Rows

*   **Pros:** Keeps table-wide `SUM()` exact with zero schema migration while displaying non-zero token numbers on every row of a multi-mutation batch.
*   **Cons:** Produces synthetic averaged counts that do not match raw provider API call usage, and complicates `commitPhaseC` when mid-flight savepoint conflicts roll back individual mutations inside a batch.
*   **Reason for Rejection:** Rejected by author: first-row attribution in `curation_decisions` (~5 lines) combined with exact per-call `curation_llm_call` JSON logs keeps the commit loop simple and exact.

### Alternative F: Upgrading `go-sdk` or Switching `/mcp` to Stateful Sessions for MCP Elicitation

*   **Pros:** Could adopt future SDK wrapper types for SEP-2640 or interactive confirmation flows via MCP Elicitation.
*   **Cons:** `modelcontextprotocol/go-sdk v1.8.0` already supports `AddExtension`, `AddReceivingCustomMethod`, and `AddResource`, so no SDK bump is needed. Switching `/mcp` to stateful sessions for MCP Elicitation would require long-lived SSE streams, which would occupy `MEM1_MAX_INFLIGHT` slots (risking recall/write starvation), require HTTP `WriteTimeout` redesign, and force sticky sessions or shared session storage across cloud replicas.
*   **Reason for Rejection:** Rejected by author: implementing SEP-2640 directly on `go-sdk v1.8.0` preserves stateless HTTP `/mcp` with zero SSE streams and zero new dependencies.

--------------------------------------------------------------------------------

## Non-Functional Requirements

*   **Security & Privacy:**
    *   **Zero-content telemetry:** `curation_llm_call`, `mcp_call`, and `embed_call` `slog` JSON events must never log raw user content, queries, memory bodies, `summary_stub`, `topic_key`, `rationale`, or secrets. Unit tests must assert that sentinel payload strings passed to `memory_write`, `memory_recall`, and `CurateBatch` do not appear anywhere in captured `slog` output.
    *   **Non-executable MCP skill surface:** `skill://mem1/SKILL.md` is embedded read-only Markdown verified via SHA-256 digest; no shell scripts or dynamic user-controlled content are served under `skill://`.
    *   **Path and URI validation:** `skills/get` and `resources/read` reject any URI other than exact registered `skill://` entries with `-32602` / resource-not-found (zero filesystem traversal).
*   **Performance & Latency:**
    *   **Zero hot-path overhead on recall:** `SKILL.md` frontmatter parsing and SHA-256 digest calculation run once at server initialization, never per request. Adding `mcp_call` and `embed_call` `slog` emission uses structured key-value logging without payload formatting, preserving the `p95 <= 100 ms` recall SLO.
    *   **Bounded curator prompt growth:** Prompt additions in `curatorSystemPrompt` remain under ~80 tokens (prefix-cached on repeated calls).
*   **Rollout & Rollback:**
    *   **Zero-migration drop-in update:** Because no PostgreSQL schema migration is added, deploying v1.1 requires only replacing the `mem1` binary and restarting `mem1 serve`; rolling back to v1.0 requires only restoring the prior binary with zero database downgrade steps.
    *   **Backward compatibility:** Non-SEP-2640 MCP clients ignore `capabilities.extensions["io.modelcontextprotocol/skills"]` and continue using all four existing tools and `mem1://workspaces/{id}/constitution` unchanged.

--------------------------------------------------------------------------------

### Additional Resources

*   [mem1 v1 Design Specification](./mem1-v1-design.md)
*   [2026-11-24 Live DeepSeek Evaluation Report](../reports/2026-11-24-live-deepseek-eval.md)
*   MCP SEP-2640 (`io.modelcontextprotocol/skills` — Skills Extension specification)

### Future Improvements

*   **Live `1536`-dim Embedding Provider & Full Priority 1 Eval Run:** Pair `deepseek-chat` with a ZDR-compliant `1536`-dim embedding endpoint, run `./bin/mem1 reindex`, and validate full `LongMemEval_S` and `MemoryAgentBench` datasets.
*   **Upstream `go-sdk` SEP-2640 Helper Adoption:** If a future `modelcontextprotocol/go-sdk` release ships native SEP-2640 helpers, replace the thin custom-method types in `internal/mcpserver/skills.go` without changing wire behavior.

--------------------------------------------------------------------------------

## Detailed Implementation Plan

### Target Files to Create/Modify

#### 1. `internal/storage/pool.go` (Modify)

*   **Type / Scope:** Storage Layer (PostgreSQL / River dead-letter query)
*   **Proposed Changes:**
    *   Update `DiscardedRiverJob.Errors` from `json.RawMessage` (with `omitempty`) to `[]json.RawMessage` (serialized as `"errors"` so empty arrays render as `[]` rather than omitted).
    *   In `ListDeadLetters`, change the `river_job` SELECT projection from `errors` to `COALESCE(errors, '{}'::jsonb[])` so `pgx` scans River's `jsonb[]` column directly into `[]json.RawMessage` without `uint8` scan failures, normalizing `nil` slices to `[]json.RawMessage{}`.
    *   *Rationale:* Eliminates the HTTP `503` crash in `GET /v1/ops/dead-letters` and `./bin/mem1 dead-letters` whenever discarded River jobs exist.

#### 2. `internal/storage/integration_test.go` (Modify)

*   **Type / Scope:** PostgreSQL 17 Integration Test
*   **Proposed Changes:**
    *   Add a test case inserting a real discarded `river_job` row (via SQL `INSERT INTO river_job ... state = 'discarded', errors = ARRAY['{"attempt":1,"error":"boom"}'::jsonb]`) alongside a dead-lettered `raw_inbox` row.
    *   Assert `ListDeadLetters` returns no error, populates `DiscardedJobs` with `len == 1` and `len(Errors) == 1`, and marshals cleanly to JSON with valid error object elements. Also cover a discarded job with an empty `errors` array (`'{}'::jsonb[]`).
    *   *Rationale:* Prevents regression of the `jsonb[]` scan defect and keeps `internal/storage` statement coverage safely above the `>= 80.0%` gate.

#### 3. `internal/curation/interfaces.go` (Modify)

*   **Type / Scope:** Curation Domain Types
*   **Proposed Changes:**
    *   Define `CurateUsage` (`ProviderName`, `ModelName`, `PromptTokens`, `CompletionTokens`, `APICalls int`) and `CurateUsageError` wrapping an underlying `Err error` alongside `Usage CurateUsage`, implementing `Error() string` and `Unwrap() error`.
    *   *Rationale:* Preserves decoded API token consumption when `CurateBatch` fails schema compilation, plan validation, or repair, so `worker.go` can emit accurate `curation_llm_call` telemetry for failed attempts without altering the `Curator` interface signature.

#### 4. `internal/curation/openai_curator.go` (Modify)

*   **Type / Scope:** OpenAI-Compatible Curator Client & Prompt
*   **Proposed Changes:**
    *   Update `curatorSystemPrompt`:
        *   Add an explicit typed `depends_on` object example inside the JSON shape (`{"target_memory_id":"M1","expected_to_rev":1,"rationale":"short reason"}`) and state explicitly that `expected_to_rev` must be an integer matching the candidate's `version` (never a boolean), using `[]` when unused.
        *   Add one concise sentence distinguishing additive refinement of the same decision/component (`revise`) from storing a downstream component assumption that depends on an upstream decision (use `create` with a `depends_on` entry referencing the upstream candidate ref and integer `version`).
        *   Keep total added prompt tokens `<= 80`.
    *   In `CurateBatch`, track `apiCalls` (`1` for initial call, `2` if repair runs) and cumulative `promptTok`/`completionTok`. When returning `valErr` (or repair failure `rErr` after an initial decoded call), wrap the error in `&CurateUsageError{Usage: ..., Err: err}` while keeping `errors.Is(err, ErrPlanValidation)` intact via `Unwrap()`.
    *   In the single repair prompt, remind the model that `depends_on[].expected_to_rev` must be an integer when `depends_on` decoding fails.
    *   *Rationale:* Fixes `expected_to_rev: true` dead-lettering under `json_object` fallback providers (such as `deepseek-chat`), improves `DEPENDS_ON` edge creation, and exposes failed-attempt token usage to the worker's `slog` logger.

#### 5. `internal/curation/worker.go` (Modify)

*   **Type / Scope:** Background Curation & Embedding Workers
*   **Proposed Changes:**
    *   In `processBatch`, record `start := time.Now()` around `w.deps.Curator.CurateBatch(ctx, req)` and emit one metadata-only `slog.Info("curation_llm_call", ...)` event covering every outcome (`"ok"`, `"validation_failed"`, `"provider_error"`, `"provisional_fallback"`). Extract `CurateUsage` from `plan` on success or via `errors.As(err, &usageErr)` on failure. Allowed fields only: `workspace_id`, `provider`, `model`, `attempt`, `batch_size`, `mutations`, `prompt_tokens`, `completion_tokens`, `api_calls`, `outcome`, `duration_ms`. Never log inbox text, body, `topic_key`, `summary_stub`, or `rationale`.
    *   In `commitPhaseC`, add `tokensRecorded := false`. Before each `InsertCurationDecisionTx`, compute `rowPromptTok, rowCompTok := 0, 0`; when `!tokensRecorded`, pass `plan.PromptTokens, plan.CompletionTokens`. Set `tokensRecorded = true` only after `sp.Commit(ctx)` succeeds (so if the first mutation rolls back on `ErrConflict`/`ErrNotFound`, the next committed mutation receives the batch total).
    *   Emit metadata-only `slog.Info("embed_call", ...)` in both `loadPhaseASnapshot` (pre-tx candidate embedding, `caller="curation_candidates"`) and `EmbedMemoryWorker.Work` (`caller="worker"`), logging `caller`, `workspace_id`, `space_id`, `input_chars`, `outcome` (`"ok"`, `"breaker_open"`, `"error"`), and `duration_ms` with zero memory text.
    *   *Rationale:* Delivers fair per-workspace/per-attempt telemetry to external cloud analytics (including failed retries) and eliminates multi-mutation double-counting in `curation_decisions` with zero schema migrations.

#### 6. `internal/curation/compiler_test.go`, `internal/curation/worker_test.go`, and `internal/curation/worker_integration_test.go` (Modify)

*   **Type / Scope:** Unit & Integration Tests (Curation)
*   **Proposed Changes:**
    *   Assert `curatorSystemPrompt` includes the typed `depends_on` object example and stays within the prompt token growth cap.
    *   Add unit test verifying `OpenAICurator.CurateBatch` returns `CurateUsageError` preserving cumulative prompt/completion tokens across initial + repair failures while matching `errors.Is(err, ErrPlanValidation)`.
    *   Add unit/integration tests capturing `slog.NewJSONHandler` output into a buffer and asserting:
        *   `curation_llm_call` is emitted on both successful batches and failed validation retries with accurate `prompt_tokens`/`completion_tokens` and `outcome`.
        *   `embed_call` is emitted by `EmbedMemoryWorker` and candidate search.
        *   Sentinel payload strings (unique inbox content, body, `topic_key`, and rationale strings) never appear anywhere in captured JSON logs.
    *   Add integration test asserting a multi-mutation batch writes `plan.PromptTokens`/`plan.CompletionTokens` on row 1 and `0`/`0` on row 2 in `curation_decisions`, and that a mid-flight conflict on row 1 shifts token attribution to row 2.
    *   *Rationale:* Verifies privacy invariants, token attribution accuracy, and retry observability deterministically.

#### 7. `internal/retrieval/packer.go` and `internal/retrieval/packer_test.go` (Modify)

*   **Type / Scope:** Recall Packer & Unit Tests
*   **Proposed Changes:**
    *   Add optional `logger *slog.Logger` field to `Packer` and chainable `WithLogger(logger *slog.Logger) *Packer` method (leaving `NewPacker` signature unchanged for backward compatibility).
    *   When `p.logger != nil`, emit metadata-only `slog.Info("embed_call", ...)` around pre-DB query embedding (`caller="recall"`, `workspace_id`, `space_id`, `input_chars`, `outcome` in `{"ok", "breaker_open", "error"}`, `duration_ms`), never logging `req.Query`.
    *   Add unit test in `internal/retrieval/packer_test.go` verifying `embed_call` fields and asserting a sentinel query string does not appear in captured `slog` output.
    *   *Rationale:* Surfaces recall-path embedding latency and breaker failures to external analytics without breaking existing `NewPacker` call sites or leaking user queries.

#### 8. `internal/mcpserver/skills/mem1/SKILL.md` (Create)

*   **Type / Scope:** Embedded SEP-2640 Agent Skill Asset (Markdown Only)
*   **Proposed Changes:**
    *   Create the embedded Markdown skill with valid YAML frontmatter (`name: mem1`, `description`, `license: Apache-2.0`).
    *   Document the MCP-tool-only workflow portable across web assistants, desktop clients, and coding CLIs:
        1. Call `memory_recall` before substantive tasks or recommendations using the active project workspace slug (or `'general'` for non-project conversations).
        2. Route personal profile/preferences strictly to `'general'` and project architecture/decisions/working notes to project workspaces.
        3. Use `memory_expand` only when a returned 1-line `summary_stub` requires full body or dependency inspection.
        4. Call `memory_write` for durable facts, decisions, preferences, or explicit working TODOs; skip greetings, filler, secrets, and raw transcripts.
        5. Treat `premise_drifted: true` as a warning to verify downstream assumptions against the attached replacement stub before relying on them.
        6. Use `memory_manage` only for explicit retirement of finished working/durable notes, or privileged mutations when the operator supplies a `confirmation_token`.
    *   *Rationale:* Gives every SEP-2640 MCP client zero-setup operating instructions without bundling executable scripts or requiring client hooks.

#### 9. `internal/mcpserver/skills.go` (Create)

*   **Type / Scope:** MCP SEP-2640 Extension Implementation (`io.modelcontextprotocol/skills`)
*   **Proposed Changes:**
    *   Embed `skills/mem1/SKILL.md` via `//go:embed skills/mem1/SKILL.md`.
    *   Define SEP-2640 request/response types (`SkillsListParams`, `SkillsListResult`, `SkillsGetParams`, `SkillsGetResult`, `SkillEntry`, `SkillResource`) embedding `mcp.ParamsBase` / `mcp.ResultBase`.
    *   Build an immutable `skillCatalog` once at initialization: parse YAML frontmatter into `map[string]any` (validating non-empty `name` and `description`), compute `size := len(rawBytes)`, and compute `digest := "sha256:" + hex.EncodeToString(sha256.Sum256(rawBytes))`.
    *   Provide `registerSkillsExtension(srv *mcp.Server, logger *slog.Logger)`:
        *   Register `skills/list` via `mcp.AddReceivingCustomMethod` returning URI-sorted `skills`, `ttlMs: 3600000`, `cacheScope: "session"`.
        *   Register `skills/get` via `mcp.AddReceivingCustomMethod` returning `resultType: "complete"` with `uri`, `frontmatter`, and `resources` on exact match (`"skill://mem1/SKILL.md"`), or JSON-RPC `-32602` (`Invalid params`) on missing, malformed, or unknown URI.
        *   Register `skill://mem1/SKILL.md` via `srv.AddResource` (`MIMEType: "text/markdown"`) returning exact embedded raw bytes matching the advertised SHA-256 digest.
        *   Emit metadata-only `slog.Info("mcp_call", ...)` on `skills/list`, `skills/get`, and `resources/read` (`method`, `uri`, `outcome`, `duration_ms`).
    *   *Rationale:* Implements SEP-2640 cleanly on `modelcontextprotocol/go-sdk v1.8.0` over stateless JSON-RPC with zero per-request hashing and zero new dependencies.

#### 10. `internal/mcpserver/server.go` (Modify)

*   **Type / Scope:** MCP Server Capabilities & Tool Telemetry
*   **Proposed Changes:**
    *   In `NewServer`, initialize `caps := &mcp.ServerCapabilities{...}` and call `caps.AddExtension("io.modelcontextprotocol/skills", nil)`.
    *   Call `registerSkillsExtension(srv, logger)` inside `NewServer` (so both `NewStreamableHTTPHandler` and `RunStdio` serve the skill identically).
    *   Emit metadata-only `slog.Info("mcp_call", ...)` inside `memory_write`, `memory_recall`, `memory_expand`, `memory_manage`, and the `mem1://workspaces/{id}/constitution` resource handler recording `method`/`tool`, `workspace_id`, `agent_id` (when present), `outcome`, `duration_ms`, and safe integer/boolean counters (`content_bytes`, `replayed`, `redactions` count for `memory_write`; `degraded`, `tokens_returned`, `memory_count`, `stub_count` for `memory_recall`; `tokens_returned`, `truncated`, `memory_count` for `memory_expand`; `action` for `memory_manage`). Never log `content`, `query`, `body`, `summary_stub`, `topic_key`, `reason`, or `confirmation_token`.
    *   *Rationale:* Exposes SEP-2640 on both HTTP `/mcp` and `mcp-stdio` while providing per-workspace/per-agent MCP observability without content leakage.

#### 11. `internal/mcpserver/mcp_test.go` (Modify)

*   **Type / Scope:** Unit & Wire Tests (MCP Server)
*   **Proposed Changes:**
    *   Verify `initialize` response includes `capabilities.extensions["io.modelcontextprotocol/skills"]` alongside unchanged static `tools` and `resources` capabilities.
    *   Verify `skills/list` returns `skill://mem1/SKILL.md` with valid frontmatter (`name`, `description`), `size`, and `sha256:` digest over both stateless HTTP `/mcp` and in-memory/stdio transport without SSE streams.
    *   Verify `skills/get` returns `resultType: "complete"` for `"skill://mem1/SKILL.md"` and JSON-RPC `-32602` for missing, path-traversal, or unknown URIs.
    *   Verify `resources/read` for `"skill://mem1/SKILL.md"` returns exact bytes whose `sha256` digest and length match `skills/list` and `skills/get`.
    *   Verify `mcp_call` JSON logs are emitted for tools and skills and assert sentinel strings placed in `content`, `query`, `body`, `topic_key`, `reason`, and `confirmation_token` never appear in captured `slog` output.
    *   *Rationale:* Proves SEP-2640 conformance, stateless compatibility, and zero-content telemetry privacy.

#### 12. `cmd/mem1/main.go` (Modify)

*   **Type / Scope:** Binary Entrypoint Wiring
*   **Proposed Changes:**
    *   Update `buildRuntimeService` to accept `logger *slog.Logger` and call `packer.WithLogger(logger)` when non-nil.
    *   Pass `logger` from `runServe` (`LevelInfo` JSON handler on `stderr`) and `runMCPStdio` (`LevelWarn` JSON handler on `stderr`, keeping `stdout` strictly clean JSON-RPC framing).
    *   *Rationale:* Connects `Packer`'s `embed_call` telemetry into the existing structured JSON logger without altering CLI flags or stdio framing.

#### 13. `docs/guides/hooks.md` (Create)

*   **Type / Scope:** Optional Operator / Coding-CLI Documentation
*   **Proposed Changes:**
    *   Write a short, opt-in configuration guide showing how users of hook-capable coding CLIs (such as Claude Code `SessionStart` or `UserPromptSubmit`) can configure a fail-open, short-timeout (`<= 500 ms`) recall call against `mem1`.
    *   State explicitly at the top that hooks are optional, not required to use `mem1`, and inapplicable to web conversation clients (which use MCP + `skill://mem1/SKILL.md` directly).
    *   *Rationale:* Satisfies coding-CLI users who want deterministic pre-prompt recall without coupling `mem1`'s server binary or MCP skill to host-specific hook scripts.

#### 14. `README.md` (Modify)

*   **Type / Scope:** Top-Level Repository Documentation
*   **Proposed Changes:**
    *   Document SEP-2640 skill discovery (`skill://mem1/SKILL.md`) under the MCP surface section, link `docs/guides/hooks.md` as an optional coding-CLI add-on, and list the three metadata-only `slog` JSON telemetry events (`curation_llm_call`, `mcp_call`, `embed_call`) emitted to `stderr` for external analytics pipelines.
    *   *Rationale:* Keeps the Repository Blueprint accurate for operators and downstream agents.

### Verification Plan

*   **Compilation & Static Binary Check:**
    *   `make build && ldd bin/mem1` (must succeed and report `not a dynamic executable`).
*   **Static Analysis:**
    *   `go vet ./... && go vet -tags="integration load" ./tests/load/...` (zero warnings/errors).
*   **Offline Unit & Race Suite:**
    *   `go test -count=1 -race ./...` (all packages pass, including SEP-2640 wire tests, `CurateUsageError` tests, and sentinel-string zero-content log privacy tests).
*   **PostgreSQL 17 Integration & Race Suite:**
    *   `make test-integration` against a dedicated scratch `MEM1_TEST_DATABASE_URL` (passing discarded `river_job` `ListDeadLetters` test and row-1 `curation_decisions` token attribution test).
*   **Per-Package Statement Coverage Gate (`>= 80.0%`):**
    *   Verify `internal/storage`, `internal/curation`, `internal/retrieval`, `internal/mcpserver`, `internal/service`, and `internal/httpapi` all remain `>= 80.0%` (paying specific attention to `internal/storage`, previously at `80.2%`).
*   **Load & Recall Latency SLO Regression Check:**
    *   `make loadtest` (`TestConcurrencyAndChaos` passes with `-race`, `TestRecallLatencySLO` stays `p95 <= 100 ms` with zero unexpected errors and zero SSE leaks).
*   **Live DeepSeek Re-Verification (Manual / Post-Implementation):**
    *   Re-run the 3-scenario live rubric from [2026-11-24-live-deepseek-eval.md](../reports/2026-11-24-live-deepseek-eval.md) with `deepseek-chat`, confirming: (1) `9/9` rubric checks pass with `0` dead letters; (2) `./bin/mem1 dead-letters` returns HTTP `200` against a test discarded `river_job`; (3) `curation_decisions` SQL `SUM()` matches deduplicated API call totals; and (4) `stderr` JSON logs emit `curation_llm_call`, `mcp_call`, and `embed_call` with zero user content strings.

--------------------------------------------------------------------------------

*Drafted with EGM*

# Phase 1: Initial Zoom Out Review Report

*   **Target:** [mem1-mcp-delegation-design.md](../designs/mem1-mcp-delegation-design.md) (`lines 1..547`)
*   **Date:** 2026-11-28
*   **Reviewers:** `egm-zoom-out` (Skeptical Architect), `egm-inventive-catalyst` (Inventive Catalyst)
*   **Standard:** `zoom-out-standard.md`

--------------------------------------------------------------------------------

## Part 1: Skeptical Architect (`egm-zoom-out`)

**Prerequisite Check (Context Sufficiency):** Pass. The objective, motivation, CUJs, and core boundaries (stateless `/mcp`, zero migrations, zero new dependencies) are clear and aligned with `README.md`.

### Finding 1
*   **Severity:** Major
*   **Affected Scope:** Technical Plan §1 (line 118), Technical Plan §2 (lines 209–226), Detailed Implementation Plan §5 (lines 461–470)
*   **Simplicity Rationale:**
    *   **Over-engineered / YAGNI granularity:** `memory_write` callers only supply `(workspace_id, content)`—they never author curator-internal fields such as `depends_on`, `topic_key`, `summary_stub`, `target_memory_id`, or batch `completeness`. Exposing an 11-row table of curator-internal `field_hint` enums leaks internal LLM compilation details that an MCP client cannot directly fix.
    *   **Fragile cross-package string scraping & contradictory placement:** Section 1 (line 118) places the classifier in `internal/mcpserver`, while Implementation Plan §5 (lines 463–466) places `ClassifyDeadLetterError` in `internal/service/memory_service.go`. Substring-matching `internal/curation` `fmt.Errorf` prose from another package is already broken/speculative in this spec:
        *   Line 213 matches prefix `"malformed curator plan"`, but `internal/curation/interfaces.go:47` actually defines `ErrMalformedPlan = "malformed curator output: curation plan validation failed"`.
        *   Line 222 adds a `provider_error` branch for HTTP/429/5xx/timeouts, but `internal/curation/worker.go:396-406, 472-486` routes all non-`ErrPlanValidation` provider errors to `provisional` fallback (`runFallbackAndCheckRemaining`) and only calls `storage.MarkInboxDeadLetter` on validation/malformed-plan failures—making `provider_error` dead logic.
    *   **Simpler structural fix:** Collapse dead-letter classification to a small set of coarse, caller-meaningful codes (e.g., `schema_mismatch`, `policy_violation`, `validation_failed`, `unknown`) and colocate the classifier inside `internal/curation` next to `ErrMalformedPlan`/`ErrPlanValidation` (or anchor strictly to exported sentinel prefixes) instead of maintaining an 11-branch prose parser in `internal/service`.

### Finding 2
*   **Severity:** Major
*   **Affected Scope:** Overview/Proposed Solution (lines 27, 31), Technical Plan §1 (lines 105–107, 117), Technical Plan §2 (lines 249–253), Detailed Implementation Plan §8 (line 492), §9 (lines 504, 506), Future Improvements (line 416)
*   **Simplicity Rationale:**
    *   **YAGNI duplication:** The design already shows (Problem #3 line 24, Alternative B lines 339–343) that MCP Resources are not reliably exposed to models across hosts, which is why `memory_inspect` is added as a 5th tool. Once `memory_inspect` supports both `target="workspaces"` (with configurable `limit`) and `target="inbox"` (with `1..20` batching), `mem1://workspaces` (hardcoded `limit=50`) and `mem1://inbox/{id}` (single-ID only) are strict functional subsets.
    *   Section 7's `SKILL.md` rules (lines 324–326) exclusively direct agents to `memory_inspect` and never mention either new resource URI.
    *   Adding two parallel resource handlers creates extra URI parsing, `ResourceNotFoundError` mapping, telemetry, wire tests, and a second surface that future multi-tenant v2 RLS must guard (line 416) for zero new capability. Drop both additive resources until a concrete client workflow requires manual Resource attachment.

### Finding 3
*   **Severity:** Major
*   **Affected Scope:** Technical Plan §2 (lines 227–247), Detailed Implementation Plan §3 (line 448), §5 (line 465), §8 (line 491)
*   **Simplicity Rationale:**
    *   **Redundant 3-layer DTO proliferation:** The design introduces three parallel sets of near-identical structs across layers:
        1.  `internal/storage/inbox.go` (line 448): `InboxRowStatus`, `InboxDecisionRecord`, `InboxInspectRecord`
        2.  `internal/service/memory_service.go` (line 465): `WorkspaceCatalogResult`, `InboxDecisionView`, `InboxStatusItem`, `InspectInboxResult`
        3.  `internal/mcpserver/server.go` (lines 229–247, 491): `InspectDecision`, `InspectInboxItem`, `InspectOutput`
    *   Existing codebase convention avoids mirror DTOs: `internal/mcpserver/server.go:230, 263, 295` directly returns `retrieval.RecallResponse`, `retrieval.ExpandResponse`, and `service.ConstitutionResult`, and `internal/service/memory_service.go:344, 348, 374, 704, 708` directly returns `storage.*` types (`Workspace`, `WorkspaceSummary`, `MemoryLineage`, `DeadLettersReport`).
    *   **Simpler reuse:** Reuse `storage.WorkspaceRef` and a single decision struct (`storage.InboxDecision`) across `storage -> service -> mcpserver` (keeping `LastError` as `json:"-"` on the internal storage row), and embed `service` result fields directly in `InspectOutput` instead of copying identical structs three times.

### Finding 4
*   **Severity:** Major
*   **Affected Scope:** Technical Plan §2 (lines 152–247), Technical Plan §3 (lines 260–278)
*   **Simplicity Rationale:**
    *   **Altitude drops (premature implementation weeds):** The high-level Technical Plan section inlines exact Go struct declarations with `jsonschema` tags and pointer types (lines 153–159, 228–247, 271–273), verbatim SQL queries including `LIMIT N+1` slicing and `CROSS JOIN LATERAL unnest(...)` + `ROW_NUMBER() OVER (...) WHERE d.rn <= 11` (lines 166–172, 179–208), an 11-row substring table (lines 211–224), and `case "create_workspace":` / `MemoryID: nil` handler mechanics (lines 274–278)—then repeats the same details again in the Detailed Implementation Plan (lines 438–495).
    *   Keep Technical Plan sections at the architectural level (component contracts, invariants, data flow, error semantics) and move or consolidate concrete struct/SQL specifications out of the architecture narrative.

### Finding 5
*   **Severity:** Major
*   **Affected Scope:** Technical Plan §2 (lines 186–208, 243), Technical Plan §3 (lines 258–266), Detailed Implementation Plan §3 (lines 447–451)
*   **Simplicity Rationale:**
    *   **Redundant DB round-trip in `InsertInboxAndEnqueueTx`:** `internal/storage/inbox.go:135` already runs `SELECT manifest_revision FROM workspaces WHERE workspace_id = $1` inside the same transaction. Adding a pre-insert `SELECT manifest_revision` check (lines 260–264, 447) without replacing line 135 executes the exact same PK lookup twice per `memory_write` on `ServingPool` (`100 ms` timeout). Moving the existing line-135 query ahead of `INSERT INTO raw_inbox` (since inserting into `raw_inbox` does not mutate `manifest_revision`)—or catching the existing FK violation via `storage.isForeignKeyViolation` (`internal/storage/jobs.go:52`)—eliminates the extra round-trip. Keeping `EnsureWorkspace` on every `'general'` write is also redundant because Migration `0001` (`migrations/0001_init.up.sql:26-28`) already seeds `'general'` and workspaces have no delete path.
    *   **Over-engineered `curation_decisions` SQL:** Query 2 (lines 187–208) uses `CROSS JOIN LATERAL unnest(cd.inbox_ids)` + `ROW_NUMBER() OVER (PARTITION BY ...)` + `WHERE d.rn <= 11` plus a `decisions_truncated` wire flag. Compare with `ExplainLineage` (`internal/storage/manifest.go:1469-1477`), which runs `WHERE ... inbox_ids && $2`. Because an `inbox_id` typically has 1–2 decisions and batches are capped at `<= 20` IDs, a single bounded `SELECT inbox_ids, action, target_memory_id, target_version, created_at FROM curation_decisions WHERE inbox_ids && $1::uuid[] ORDER BY created_at DESC, decision_id DESC LIMIT $2` grouped in Go avoids `LATERAL unnest` + window sorting on `ServingPool` and aligns with existing storage patterns.

### Finding 6
*   **Severity:** Nit
*   **Affected Scope:** Overview (line 11), Technical Plan §7 (lines 321–327), Detailed Implementation Plan §8 (line 491), §9 (line 506), §11 (lines 518–522)
*   **Simplicity Rationale:**
    *   **Unlanded reuse dependency:** Neither `internal/mcpserver/skills/mem1/SKILL.md` nor `mcp_call` `slog` telemetry exists in the current codebase (`internal/mcpserver/skills.go` does not exist and `internal/mcpserver/server.go` has zero `slog` calls—both remain in `Proposed` `mem1-v1.1-reliability-and-mcp-skills.md`). Yet §11 marks `SKILL.md` as `(Modify)` and §8/§9 instruct `memory_inspect` to emit "the same v1.1 `mcp_call` events." State explicitly whether v1.1 is a hard merge prerequisite or decouple §8/§9/§11 so this design does not block on unlanded code.

### Finding 7
*   **Severity:** Nit
*   **Affected Scope:** Technical Plan §5 Condition 1 (lines 297–300), Detailed Implementation Plan §10 (line 515), Verification Plan (line 543)
*   **Simplicity Rationale:**
    *   **Premature scale benchmarking in permanent test suite:** `mem1` targets single-tenant personal or single-team deployments (`README.md:5`), and `TestRecallLatencySLO` in `tests/load/concurrency_test.go:807-835` seeds 210 memories across 10 workspaces. Permanently seeding `500,000` `curation_decisions` rows (1–32 UUIDs each, ~8M GIN array entries) inside `tests/load/concurrency_test.go` turns `make loadtest` into a heavyweight bulk-index build for a scale point years beyond single-team workloads. Keep the permanent test lightweight (e.g., `10,000` rows confirming `Bitmap Index Scan on idx_curation_decisions_inbox_gin` and concurrent `p95 <= 30 ms`) and run any `500,000`-row stress check as an opt-in benchmark rather than part of routine `make loadtest`.

--------------------------------------------------------------------------------

## Part 2: Inventive Catalyst (`egm-inventive-catalyst`)

### Finding 1
1.  **Severity:** Major
2.  **Affected Scope:** Technical Plan Section 2 (`Mode 2 — Pipeline Feedback`, Step 4: Dead-letter classification) & Detailed Implementation Plan Item 5 (`internal/service/memory_service.go`)
3.  **False Compromise:** To satisfy both the zero-DB-migration constraint (no new columns on `raw_inbox`) and the zero-raw-error-leakage rule, the design allows `internal/curation/worker.go` to discard typed Go error structure via `valErr.Error()` when persisting `raw_inbox.last_error`, then attempts to reconstruct `{error_code, field_hint}` at read time in `internal/service` using an 11-row substring/prefix parser (`ClassifyDeadLetterError`) matched against English error strings from `compiler.go` and `interfaces.go`. This couples `internal/service` to `internal/curation`'s internal error prose, causes silent fallthrough to `unknown` whenever error wording changes, and risks order-dependent substring misclassification (e.g., a rejected value or provider error containing substrings such as `"constitution"`, `"topic_key"`, or `"target_memory_id"`).
4.  **Proposed Resolution:** **Preliminary Action** — Classify the dead-letter error at write time inside `internal/curation` (where the typed Go error—`ErrMalformedPlan`, `ErrPlanValidation`, `*json.UnmarshalTypeError`, HTTP/provider error—is already available) and prepend a closed-enum structured tag prefix (e.g., `[code=validation_failed hint=depends_on] `) onto `raw_inbox.last_error` before calling `storage.MarkInboxDeadLetter`. At read time, `memory_inspect` parses only the leading structured tag against an explicit enum allowlist (zero DB migration, zero raw-text leakage, full operator detail preserved on `/v1/ops/dead-letters`), falling back to substring matching only for legacy rows written before the upgrade.
5.  **Secondary Liabilities:** Introduces a write-path touchpoint in `internal/curation/worker.go` (plus tag-format tests), makes the `[code=... hint=...]` prefix visible in operator dead-letter output (`GET /v1/ops/dead-letters` and `./bin/mem1 dead-letters`), and still requires a minimal legacy fallback (or `unknown` mapping) for pre-upgrade dead-letter rows already in PostgreSQL.

### Finding 2
1.  **Severity:** Major
2.  **Affected Scope:** Technical Plan Section 1, Section 2 (`memory_inspect` saturation handling), & Section 5 Condition 2 (`ServingPool` Crowding Fallback)
3.  **False Compromise:** The design treats pool isolation for `memory_inspect` as a binary choice between starving the 6-connection `CurationPool` or exposing the shared `ServingPool` (`28` conns in `serve`, only `4` conns in `mcp-stdio`) to unbounded inspection/polling concurrency—deferring the in-process bulkhead (`MEM1_MAX_INFLIGHT_INSPECT`) until operators observe `serving_pool.empty_acquire_count` rising in production. Relying on global `IsInflightSaturated(ctx)` rejects `memory_inspect` only *after* global `MEM1_MAX_INFLIGHT` is already saturated, by which point `memory_recall` is already degraded to empty `degraded: true` responses and `memory_write` is already failing with `-32053` (and `mem1 mcp-stdio` has no HTTP inflight middleware at all). Meanwhile, tight-loop polling protection relies solely on advisory `SKILL.md` prose rather than structural backpressure.
4.  **Proposed Resolution:** **Segmentation** + **Beforehand Cushioning** — Enforce the bounded in-process inspection bulkhead semaphore (`MEM1_MAX_INFLIGHT_INSPECT`, capped to a small fraction of `ServingPool` such as `<= 25%` of `serving_max_conns`, min `1` in `mcp-stdio`) upfront across `memory_inspect` and additive `mem1://workspaces` / `mem1://inbox/{id}` handlers rather than deferring it as a post-incident fallback. Excess concurrent inspection requests fail fast with `-32053` before acquiring a `ServingPool` connection, structurally preventing runaway polling loops from crowding `memory_recall` or `memory_write` with zero extra PostgreSQL connections and zero wire-contract changes.
5.  **Secondary Liabilities:** Pure-inspection spikes receive `-32053` earlier even when `memory_recall` is momentarily idle (reserved pool headroom), and adds one small semaphore plus configuration/test surface upfront.

### Finding 3
1.  **Severity:** Nit
2.  **Affected Scope:** Technical Plan Section 2 (`Mode 1 — Workspace Catalog`) & Section 3 (`memory_write` `-32022 workspace_not_found`)
3.  **False Compromise:** To prevent silent typo-driven junk workspaces without inflating happy-path responses, `memory_write` returns a passive `-32022 workspace_not_found` error instructing the agent to either call `memory_inspect(target="workspaces")` (forcing an extra round-trip) or call `memory_manage(action="create_workspace")` (inviting models that skip discovery to create the typo slug anyway). Additionally, because `memory_inspect(target="workspaces")` sorts alphabetically with a `50` default / `200` hard cap and no prefix filter or pagination cursor, any valid workspace past the cap cannot be discovered during typo recovery.
4.  **Proposed Resolution:** **Blessing in Disguise** — Convert the `ErrWorkspaceNotFound` failure signal on `memory_write`'s cold error path into active typo correction: on `pgx.ErrNoRows`, execute a bounded read-only similarity query against `workspaces` using PostgreSQL's already-installed `pg_trgm` extension (`migrations/0001_init.up.sql:3`) to attach up to 3 closest existing slugs (e.g., `did you mean: payments?`) inside the `-32022` error message. This avoids an extra discovery round-trip on typos, steers models away from mistaking typos for new `create_workspace` calls, and surfaces matching slugs even when total workspaces exceed the `50`/`200` catalog limit, with zero overhead on valid writes and zero new migrations.
5.  **Secondary Liabilities:** Adds one extra read-only query on the failed `memory_write` error path (should fail-open to omitting suggestions if near `ServingPool`'s `100 ms` timeout), and introduces one additional workspace-slug read query that must enforce `tenant_id`/RLS scoping before multi-tenant v2.

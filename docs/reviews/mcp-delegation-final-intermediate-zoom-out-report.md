# Phase 4: Intermediate Zoom Out Report (Final Full Goldfish Review)

**Target Document:** [`docs/designs/mem1-mcp-delegation-design.md`](../designs/mem1-mcp-delegation-design.md) (lines 1–567, full document)
**Standard:** `zoom-out-standard.md`
**Reviewer:** `egm-zoom-out` (fresh read-only Goldfish subagent, post-Phases 1–3)
**Prior Reports Audited:** Phase 1 (`ZO-1..7`, `IC-1..4`), Phase 2 (`Comp-1..12`), Phase 3 (`D-1..8`, `Struct-1..4`, `Style-1..14`)
**Summary:** **1 Blocker**, 7 Majors, 1 Nit + Consolidation Triage Table

---

## Executive Trajectory Assessment

The core design solves the right root problems with minimal surface (`+1` read-only tool `memory_inspect`, strict workspace check on `memory_write`, `create_workspace` on `memory_manage`, zero migrations, zero new deps). However, the document has inflated to **567 lines (~75 KB)** due to premature implementation weeds, speculative performance/telemetry machinery, and heavy repetition—and **several Phase 1–3 reviewer recommendations (`D-3`, `IC-2`, `IC-3`, `IC-4`, `D-2`'s new config knob & pool split, `D-4`'s `LockWorkspaceTx` refactor, `D-7`'s expanded benchmark harness) would compound that bloat rather than simplify it**.

Conversely, one genuine Blocker (`D-1`/`IC-1`/`Comp-4`) hides a **deeper root-cause simplification that Phases 1–3 only saw piecemeal**: `memory_inspect(target="inbox")` should stop querying `curation_decisions` for `status = 'provisional'` altogether. Doing so—combined with a per-`inbox_id` `LATERAL` query, dropping standalone `logMCPCall`, returning `storage.WorkspaceRef` directly from `create_workspace`, and trimming Section 5/Phase 5—fixes every real architectural flaw while shrinking the implementation and the document.

---

## Findings

### Finding IZO-1 — Missed Root-Cause Simplification: Drop `curation_decisions` Lookup for `provisional` Items and Pair With Per-ID `LATERAL`
1. **Severity:** Blocker
2. **Affected Scope:** CUJ 3 (lines 74–83); Technical Plan §2 (`Mode 2 — Pipeline Feedback`, lines 158–170); Detailed Implementation Plan — Concrete Types & Phase 1 Step 3 (`internal/storage/inbox.go`, lines 372–382, 392, 400–409, 452–457).
3. **Simplicity Rationale:**
   * **Verified real bug (`D-1` / `IC-1` / `Comp-4`):** In `internal/curation/fallback.go:227-325` and `internal/curation/worker.go:84-96`, `ProvisionalReplayWorker` runs every 60s and `CommitProvisionalFallbackTx` appends a new `provisional_fallback` row to `curation_decisions` on every outage cycle—pointing to a surviving `provisional:<inbox_id>` row in project workspaces or `target_memory_id = NULL` in `'general'`. Both pass the `EXISTS (SELECT 1 FROM memory_manifest ...)` guard, so a flat batch-wide SQL `LIMIT` lets one outage-affected `inbox_id` starve all other `inbox_id`s in the same request and silently emit `decisions: []` with `decisions_truncated: false`.
   * **Missed root-cause simplification:** Phases 1–3 proposed patching `provisional` decision semantics (`Comp-5`, `D-6(3)`) while keeping Query 2 on `status IN ('curated', 'provisional')`. Zooming out, **querying `curation_decisions` for `status = 'provisional'` is pure accidental complexity**:
     1. CUJ 3 (line 80) only needs `status: "provisional"`—no decision rows are required.
     2. In `'general'`, `provisional_fallback` has `target_memory_id = NULL` and `target_version = NULL` (zero information beyond `status: "provisional"`).
     3. In project workspaces, `provisional_fallback` exposes an **ephemeral** `provisional:<inbox_id>` `memory_id` that is physically deleted upon replay (`D-6(3)` footgun) and generates unbounded duplicate decision rows during outages.
   * **Unified fix:** Restrict Query 2 strictly to `raw_inbox.status = 'curated'` using a single per-`inbox_id` `UNNEST($1::uuid[]) ... CROSS JOIN LATERAL (SELECT ... FROM curation_decisions cd WHERE cd.inbox_ids @> ARRAY[req.inbox_id] AND cd.action <> 'provisional_fallback' AND (cd.target_memory_id IS NULL OR EXISTS (SELECT 1 FROM memory_manifest mm WHERE mm.memory_id = cd.target_memory_id)) ORDER BY cd.created_at DESC, cd.decision_id DESC LIMIT 11)`. This simultaneously eliminates cross-item starvation (`D-1`/`IC-1`/`Comp-4`), removes Go-side `provisional_fallback` filtering and array cross-matching, makes `'general'` and project `provisional` items uniform (`Comp-5`/`D-6(3)`), and eliminates threading `maxDecisionsPerID` across three package boundaries (`ZO-7`—use a single internal cap constant of `10`, querying `LIMIT 11`).

### Finding IZO-2 — Push Back on `D-3` Telemetry Expansion; Remove Standalone `logMCPCall` (Endorse `ZO-1`)
1. **Severity:** Major
2. **Affected Scope:** Technical Plan §1 (line 117), §7 (`Standalone mcp_call Logging`, lines 231–233); Non-Functional Requirements (line 312); Detailed Implementation Plan — Phase 4 Steps 11, 13, 14 (lines 510, 526, 531); Phase 3 Finding `D-3`.
3. **Simplicity Rationale:**
   * The document currently introduces a partial `logMCPCall` helper for only `memory_inspect` and 1 of 7 `memory_manage` actions (`create_workspace`), despite **Non-Goals** (lines 41, 44) and `docs/designs/mem1-mcp-delegation-notes.md:42` explicitly assigning `mcp_call` `slog` telemetry to proposed `mem1 v1.1` (`docs/designs/mem1-v1.1-reliability-and-mcp-skills.md:157-158`).
   * **Push back on `D-3`:** `D-3` responds to the partial coverage and schema drift by proposing to *expand* `logMCPCall` further (adding `memory_write`, `action`, and new `outcome` enum values `"workspace_not_found"`, `"not_found"`, `"conflict"`). That creates a half-built shadow telemetry subsystem covering 3 of 5 tools while `memory_recall`, `memory_expand`, 6/7 of `memory_manage`, and `constitution` remain silent—guaranteeing merge friction when v1.1 lands unified `mcp_call` telemetry.
   * **Simpler resolution:** Delete `logMCPCall` entirely and defer `mcp_call` telemetry to v1.1 (mirroring how `SKILL.md` is deferred in §7). If upgrade observability for `workspace_not_found` is specifically desired during v1 client migration (`D-3`'s valid operational point), a single nil-safe `logger.Warn("memory_write workspace_not_found", "workspace_id", in.WorkspaceID)` suffices without inventing a competing `mcp_call` schema.

### Finding IZO-3 — Do Not Mutate `ManageOutput`; Reuse `storage.WorkspaceRef` Directly (Endorse `ZO-3`, Resolve `Comp-1`, `Comp-2`, `D-6(1)`)
1. **Severity:** Major
2. **Affected Scope:** Technical Plan §3 (line 196); Detailed Implementation Plan — Concrete Types & Phase 4 Step 11 (lines 419–435, 513).
3. **Simplicity Rationale:**
   * Verified in `internal/mcpserver/server.go:138-148`: `ManageOutput` is a memory-mutation DTO (`MemoryID`, `Version`, `RestoredFromVersion`, `Status`, `ManifestETag`, `Purged`, `DeletedInboxCount`). Mutating `ManageOutput.MemoryID` to `*uuid.UUID`, updating `case "purge"` and `mutationToManageOutput`, and adding `InheritGeneral` creates breaking Go API churn and leaks meaningless memory fields (`"version": 0`, invented `"status"`) on workspace creation.
   * Verified in `internal/mcpserver/server.go:166-274`: **every** existing `mcp.AddTool` handler (including `memory_manage`) already uses `(*mcp.CallToolResult, any, error)` as its Go return signature (`Out = any`, so `go-sdk v1.8.0` emits no `outputSchema` in `tools/list` and marshals the concrete value directly).
   * **Simpler resolution:** Return `storage.WorkspaceRef` directly from `case "create_workspace"` in `handleManage`, leaving `ManageOutput`, `case "purge"`, and `mutationToManageOutput` completely untouched. State in one sentence that `mcp.AddTool` handlers in `server.go` already use `any` as the output type (resolving `Comp-2` as well).

### Finding IZO-4 — Trim Premature Performance/Bulkhead Machinery; Push Back on `IC-4` and `D-7` (Endorse `ZO-4`)
1. **Severity:** Major
2. **Affected Scope:** Technical Plan §5 (lines 209–219); Detailed Implementation Plan — Phase 5 Step 15 (`tests/load/concurrency_test.go`, lines 538–541); Verification Plan (line 563); Phase 1 Finding `IC-4`; Phase 3 Finding `D-7`.
3. **Simplicity Rationale:**
   * `mem1` is a single-tenant personal/single-team service (`README.md:5`) whose existing `TestRecallLatencySLO` (`tests/load/concurrency_test.go:796-835`) seeds only 200 memories. Section 5 and Phase 5 Step 15 already over-engineer a dedicated `TestInspectInboxGINLatencyCeiling` with `pgx.CopyFrom` seeding of 10,000–500,000 rows, a new `MEM1_GIN_BENCH_ROWS` env var, `ANALYZE`, `>= 6` warmups, brittle PostgreSQL `EXPLAIN (ANALYZE, BUFFERS)` text assertions, an arbitrary `p95 <= 30 ms` sub-SLO, and pre-designed fallback flags/pools (`MEM1_MAX_INFLIGHT_INSPECT=8`, `InspectPool` `2–4` conns).
   * **Push back on `IC-4` and `D-7`:** `IC-4` pulls the speculative `MEM1_MAX_INFLIGHT_INSPECT` bulkhead semaphore into Day 1 before any polling contention is observed; `D-7` piles even more synthetic benchmark scaffolding (`memory_manifest` bulk seeding, `SET LOCAL plan_cache_mode = force_generic_plan`, 50+-decision skew generators) onto an already overbuilt test.
   * **Simpler resolution:** With IZO-1's `LATERAL ... LIMIT 11` query (bounded at `<= 20` GIN probes / `<= 220` rows, protected by `ServingPool`'s `100 ms` `statement_timeout` and existing `MEM1_MAX_INFLIGHT` `-32053` shedding), replace Section 5 / Phase 5 Step 15 with: (1) a one-time manual `EXPLAIN (ANALYZE, BUFFERS)` verification of the `LATERAL` query against local PG17 during implementation, (2) mixing a modest share of `memory_inspect` calls into the existing `TestConcurrencyAndChaos` loop to confirm zero regression on the `p95 <= 100 ms` recall SLO, and (3) a single high-level Future Improvements bullet noting that concurrency throttling or pool isolation can be added without wire changes if polling contention ever appears.

### Finding IZO-5 — Push Back on `IC-2`'s Write-Time Prefix Mutation; Fix `ClassifyDeadLetterError` Without Dual Formats
1. **Severity:** Major
2. **Affected Scope:** Technical Plan §2 (Step 4 & precedence table, lines 170–177); Detailed Implementation Plan — Phase 3 Step 8 (`internal/curation/interfaces.go`, line 489); Phase 1 Findings `ZO-2` & `IC-2`; Phase 3 Finding `D-5`.
3. **Simplicity Rationale:**
   * **Verified bug (`ZO-2` / `IC-2` / `D-5`):** In `internal/curation/interfaces.go:664-779`, unrelated `ErrPlanValidation` errors interpolate `WorkspaceID` and `TopicKey` (lines 685, 710, 724, 773, 777), so matching bare `"constitution"` misclassifies ordinary errors on a workspace/topic containing `"constitution"` as `policy_violation`.
   * **Push back on `IC-2`:** Stamping `[policy_violation]` prefixes into `raw_inbox.last_error` in `worker.go` mutates the existing admin `/v1/ops/dead-letters` string format, adds write-path coupling, AND forces maintaining a dual parser (prefix parser + legacy substring fallback) permanently.
   * **Simpler resolution:** Choose one of two clean read-side fixes that leave `worker.go` and `raw_inbox.last_error` untouched:
     * **Simplest (YAGNI, `ZO-2` option A):** Classify strictly on the two existing Go sentinels (`ErrMalformedPlan` -> `schema_mismatch`, `ErrPlanValidation` -> `validation_failed`, else `unknown`)—3 codes, zero prose coupling, since MCP clients take the same corrective action for both `policy_violation` and `validation_failed`.
     * **If `policy_violation` is kept:** Introduce a single typed sentinel `ErrPolicyViolation = fmt.Errorf("curation policy violation: %w", ErrPlanValidation)` wrapping the `'general'`/`constitution` policy checks in `ValidatePlan` (`ZO-2` option B) OR match the exact static sentinel phrases (`"cannot write constitution durability"`, `"cannot modify constitution memory"`, `D-5`).

### Finding IZO-6 — Fix `D-2`'s False Admin-Prune Claim, but Push Back on `MEM1_MAX_WORKSPACES` Config & `ServingPool` Re-Routing
1. **Severity:** Major
2. **Affected Scope:** Risks & Limits (line 241); Technical Plan §3 (`create_workspace`, lines 192–195); Phase 3 Finding `D-2`; Style Finding `Style-1`.
3. **Simplicity Rationale:**
   * **Verified factual error (`D-2` / `Style-1`):** `internal/httpapi/handlers.go:49-68` has no `DELETE /v1/workspaces/{id}` endpoint; remove the false claim that operators can prune workspaces via admin endpoints and state accurately that pruning unused workspaces currently requires direct PostgreSQL maintenance SQL.
   * **Push back on `D-2`'s over-engineered fixes:**
     1. **Do NOT route `create_workspace` to `ServingPool`:** Verified in `internal/service/memory_service.go:902-904` and lines 960–1182, `CreateWorkspace` and every `memory_manage` mutation already run on `CurationPool`. Splitting `create_workspace` onto `ServingPool` breaks `mem1`'s clean pool boundary (`ServingPool` = read/ingest hot path; `CurationPool` = mutations/admin/workers) and creates a second pool path for the same `CreateWorkspace` method.
     2. **Do NOT add a new `MEM1_MAX_WORKSPACES` environment variable:** Adding a new config knob and plumbing it through `internal/config` for a single-tenant server is YAGNI. If preventing >200-workspace discovery shadowing is desired, enforce a simple hardcoded guard (`const MaxAgentWorkspaces = 200` on the MCP `create_workspace` path, matching `MaxInspectWorkspaceLimit = 200`)—or simply document the operational boundary alongside `MEM1_AGENT_TOKEN`'s existing instance-wide write authority.

### Finding IZO-7 — Correct `FOR UPDATE` Locking Claim Without Expanding Scope to Refactor `LockWorkspaceTx` (`D-4`), and Reject `IC-3` (`memory_recall` Scope Creep)
1. **Severity:** Major
2. **Affected Scope:** Non-Goals (line 47); Technical Plan §3 (`InsertInboxAndEnqueueTx`, line 186); Phase 2 Step 5 (line 470); Phase 3 Finding `D-4`; Phase 1 Finding `IC-3`.
3. **Simplicity Rationale:**
   * **Verified factual error (`D-4`):** Because `migrations/0001_init.up.sql:33` defines `raw_inbox.workspace_id REFERENCES workspaces(workspace_id)`, `INSERT INTO raw_inbox` still acquires a `FOR KEY SHARE` lock that conflicts with `LockWorkspaceTx`'s `FOR UPDATE` (`internal/storage/workspaces.go:234-249`). Correct line 186/471 to state accurately that removing unconditional `EnsureWorkspace` eliminates a redundant write statement per `memory_write`, NOT `FOR UPDATE` lock blocking. **Push back on `D-4`'s optional suggestion** to change `LockWorkspaceTx` to `FOR NO KEY UPDATE` inside this design—lock-mode changes to the curation commit path belong in a separate concurrency change if ever proven needed.
   * **Push back on `IC-3`:** Adding `workspace_not_found: true` to `internal/retrieval.RecallResponse` violates an explicit **Non-Goal** (line 47) and drags an otherwise completely untouched package (`internal/retrieval`) into this change. Keep `internal/retrieval` untouched.

### Finding IZO-8 — Severe Altitude Drops (Weeds) and Cross-Section Boilerplate Duplication (Endorse `ZO-5`, `Style-5`, `Style-14`)
1. **Severity:** Major
2. **Affected Scope:** Overview (line 11); Technical Plan §§1–7 (lines 96–235); Non-Functional Requirements & Risks (lines 238–320).
3. **Simplicity Rationale:**
   * High-level sections (Overview and Technical Plan) drop repeatedly into code-level weeds—exact source line numbers (`pool.go:82`, `inbox.go:135`, `server.go:127,132,135`), unexported helper/local names (`isForeignKeyViolation`, `in.WorkspaceID`), Go/driver syntax (`strings.ToLower`, `pgx.ErrNoRows`, `pgx.CopyFrom`, SQLSTATE `57014`/`23503`), and inline SQL blocks—which are then duplicated verbatim in the Detailed Implementation Plan.
   * Meanwhile, boilerplate invariants repeat across 4–5 sections (zero migrations/deps 5x, "MCP Resources may be revisited later" 5x, slug-obscurity/v2 RLS 4x, `ReadOnlyHint` advisory caveat 3x).
   * Elevating Technical Plan to contracts, invariants, and wire shapes (moving SQL/Go specifics strictly into the Detailed Implementation Plan) and deduplicating repeated boilerplate will cut ~30–40% of document bloat and restore Zoom-Out Standard §3 compliance.

### Finding IZO-9 — Minor Structural & Pattern-Consistency Cleanups (`ZO-6`, `Comp-6`, `Comp-7`, `Comp-11(a)`)
1. **Severity:** Nit
2. **Affected Scope:** Technical Plan §3 (line 186); Detailed Implementation Plan — Phase 3 Step 9 (line 494), Phase 4 Steps 11 & 13 (lines 512, 524).
3. **Simplicity Rationale:**
   * **Delete dead `mapServiceErr` change (`ZO-6` / `Comp-11(b)`):** In `internal/mcpserver/server.go:654-669`, `storage.ErrNotFound` already maps to `-32022`, `ErrWorkspaceNotFound` wraps `ErrNotFound`, and `memory_write` intercepts `ErrWorkspaceNotFound` directly. Leave `mapServiceErr` untouched.
   * **Align `ListWorkspaceRefs` read-only tx with existing codebase pattern (`Comp-6`):** Specify in Phase 3 Step 9 that `pgBackend.ListWorkspaceRefs` opens `ServingPool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})` before calling `storage.ListWorkspaceRefs(ctx, tx, limit)`—matching existing `pgBackend.GetConstitutionBundle` (`internal/service/memory_service.go:871-896`).
   * **Clean up `tools/list` baseline test prerequisite (`Comp-7` / `D-8(2)`):** Record the actual measured 4-tool `tools/list` `cl100k_base` token count before editing `server.go` (or note the exact pre-change measurement step in Phase 4 Step 11 before Step 13 asserts `<= baseline + 160`).
   * **Explain lazy `'general'` fallback accurately (`Comp-11(a)`):** Note briefly that lazy `EnsureWorkspace` on `pgx.ErrNoRows` for `'general'` is solely for resilience if a scratch/test database truncated `workspaces` after Migration `0001`.

---

## Phase 1–3 Consolidation Triage Summary

| Disposition | Findings | Action |
| :--- | :--- | :--- |
| **Adopt + Unify (Simplifies Design)** | `D-1`, `IC-1`, `Comp-4`, `Comp-5`, `D-6(3)`, `ZO-7` | Restrict Query 2 to `status = 'curated'` + single per-ID `LATERAL ... LIMIT 11` (excluding `provisional_fallback` in SQL); drop runtime `maxDecisionsPerID` parameter threading. |
| **Adopt (Simplifies Design)** | `ZO-1` | Remove standalone `logMCPCall` and defer unified `mcp_call` logging to v1.1. |
| **Adopt (Simplifies Design)** | `ZO-3`, `Comp-1`, `Comp-2`, `D-6(1)` | Return `storage.WorkspaceRef` directly from `create_workspace`; leave `ManageOutput` untouched; note `mcp.AddTool` already uses `Out = any`. |
| **Adopt (Simplifies Design)** | `ZO-4` | Replace bespoke 10k–500k `TestInspectInboxGINLatencyCeiling` + pre-designed `MEM1_MAX_INFLIGHT_INSPECT`/`InspectPool` with manual `EXPLAIN` check + optional `TestConcurrencyAndChaos` mix-in. |
| **Adopt (Simplifies Design)** | `ZO-2` or `D-5` | Fix bare `"constitution"` false positive via 3-code sentinel-only classification (simplest) or exact sentinel phrases / `ErrPolicyViolation` without mutating `last_error`. |
| **Adopt (Factual / Clarity Fixes)** | `ZO-5`, `ZO-6`, `Comp-3`, `Comp-6`, `Comp-7`, `Comp-8..12`, `D-2` (claim only), `D-4` (claim only), `D-6(2)`, `D-8`, `Struct-1..4`, `Style-1..14` | Fix false admin-prune & `FOR UPDATE` claims; specify duplicate-UUID first-seen collapsing & `BEGIN READ ONLY` in `pgBackend.ListWorkspaceRefs`; define `mem1` domain terms briefly; strip high-level weeds, dead `mapServiceErr` edit, and repeated boilerplate. |
| **Push Back / Reject (Scope Creep / Over-Engineering)** | `D-3` (expand `logMCPCall`), `IC-2` (`[tag]` prefix + dual parser), `IC-3` (`RecallResponse` change), `IC-4` (Day-1 `inspectSem`), `D-2` (`MEM1_MAX_WORKSPACES` env var & `ServingPool` re-route), `D-4` (`LockWorkspaceTx` refactor), `D-7` (expanded benchmark harness) | Reject to preserve YAGNI, single-responsibility boundaries, zero untouched-package churn (`internal/retrieval`), and clean v1.1 separation. |

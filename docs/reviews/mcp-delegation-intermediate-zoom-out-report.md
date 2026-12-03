# Phase 4: Intermediate Zoom Out Review Report (Stage 8)

*   **Target:** [mem1-mcp-delegation-design.md](../designs/mem1-mcp-delegation-design.md) (`lines 1..547`)
*   **Date:** 2026-11-28
*   **Reviewer:** `egm-zoom-out` (Skeptical Architect — fresh context evaluating full design plus Phases 1–3 reports)
*   **Standard:** `zoom-out-standard.md`
*   **Prior Reports Audited:** [Initial Zoom Out](./mcp-delegation-initial-zoom-out-report.md), [Comprehension](./mcp-delegation-comprehension-report.md), [Critic](./mcp-delegation-critic-report.md)

--------------------------------------------------------------------------------

**Prerequisite Check (Context Sufficiency):** Pass. Objective, root problem, CUJs, and invariants (stateless `/mcp`, zero migrations, zero new dependencies) are clear and aligned with [README.md](../../README.md).

Because [mem1-mcp-delegation-design.md](../designs/mem1-mcp-delegation-design.md) was not edited between phases, these findings audit both (1) the document's architectural simplicity and (2) which recommendations from Phases 1–3 fix structural flaws versus which introduce YAGNI or complexity creep.

### Finding 1
*   **Severity:** Blocker
*   **Affected Scope:** Technical Plan §1 (line 118), §2 (lines 209–226), Detailed Implementation Plan §5 (lines 461–470); Prior Reports: Initial Zoom Out #1, Inventive Catalyst #1, Comprehension #5(2), Design Critic #1.
*   **Simplicity Rationale:**
    *   **Broken spec + YAGNI granularity:** Verified against `internal/curation/interfaces.go:43-48` and `internal/curation/worker.go:396-486`, the 11-row `last_error` classifier fails to match `ErrMalformedPlan` (`"malformed curator output: ..."`, not `"malformed curator plan"`), inverts `empty body` to `body_too_long`, includes an unreachable `provider_error` branch (non-`ErrPlanValidation` errors trigger `provisional` fallback, never `MarkInboxDeadLetter`), and contradicts itself on package ownership (`internal/mcpserver` line 118 vs. `internal/service` line 463). `memory_write` only accepts `(workspace_id, content)`—callers never author curator-internal fields (`depends_on`, `topic_key`, `summary_stub`, `target_memory_id`, `completeness`), so an 11-enum `field_hint` leaks LLM compilation internals that clients cannot directly fix.
    *   **Prior-report complexity filter:**
        *   **Reject Inventive Catalyst #1** (write-time `[code=... hint=...] ` tag prefix in `raw_inbox.last_error`): overloads a human-readable `TEXT` column with an in-band wire protocol, modifies `internal/curation/worker.go`, pollutes operator dead-letter output, and still requires a legacy fallback parser.
        *   **Reject Design Critic #1's expansion** (keeping all 11 rows, splitting `empty_body`, and keeping a defensive `provider_error` branch).
        *   **Accept Initial Zoom Out #1:** Drop `field_hint` from the wire schema and colocate a minimal coarse classifier inside `internal/curation` anchored to its own exported sentinels (`ErrMalformedPlan` -> `schema_mismatch`, `'general'` policy error -> `policy_violation`, `ErrPlanValidation` -> `validation_failed`, else `unknown`).

### Finding 2
*   **Severity:** Blocker
*   **Affected Scope:** Technical Plan §2 (lines 185–208, 243), NFRs (line 393), Detailed Implementation Plan §3 (lines 448–450); Prior Reports: Initial Zoom Out #5(b), Design Critic #2 & #7(a).
*   **Simplicity Rationale:**
    *   **Real privacy/correctness flaw + over-engineered SQL:** Verified in `internal/storage/manifest.go:990-1019`, `HardPurgeTx` does not delete a `raw_inbox` row still cited by a surviving sibling memory `M2`; it leaves `status = 'curated'` and leaves purged memory `M1`'s `curation_decisions` row intact. Design Critic #7(a) also identifies stale `provisional_fallback` rows pointing to deleted provisional manifest entries after replay. Meanwhile, Query 2 uses `CROSS JOIN LATERAL unnest(cd.inbox_ids)` + `ROW_NUMBER() OVER (PARTITION BY ...)` on `ServingPool` (`100 ms` timeout), diverging from existing `ExplainLineage` (`internal/storage/manifest.go:1469-1477`).
    *   **Combined structural simplification (Accept Critic #2 + Critic #7(a) + Initial Zoom Out #5(b)):** Replace the lateral-unnest window query with a single plain GIN query matching `ExplainLineage` plus one `EXISTS` guard: `WHERE inbox_ids && $1::uuid[] AND (target_memory_id IS NULL OR EXISTS (SELECT 1 FROM memory_manifest mm WHERE mm.memory_id = target_memory_id))` ordered by `created_at DESC, decision_id DESC` with a bounded `LIMIT`, grouped and capped per `inbox_id` in Go (omitting `provisional_fallback` entries when `raw_inbox.status == 'curated'`).

### Finding 3
*   **Severity:** Major
*   **Affected Scope:** Proposed Solution (line 27), Goals (line 31), Technical Plan §1 (lines 105–107, 117), §2 (lines 249–253), Future Improvements (line 416), Detailed Implementation Plan §8–9 (lines 492, 504–506); Prior Reports: Initial Zoom Out #2, Comprehension #4(2), Design Critic #6(2).
*   **Simplicity Rationale:**
    *   **YAGNI duplicate surface (Accept Initial Zoom Out #2):** Once `memory_inspect` exists because MCP Resources are not reliably exposed to models, `mem1://workspaces` (hardcoded `limit=50`) and `mem1://inbox/{id}` (single-ID only) are strict functional subsets that §7's `SKILL.md` rules never mention. Keeping them adds two handlers, URI parsing, `ResourceNotFoundError` mapping, saturation guards (Critic #6(2)), wire-envelope specs (Comprehension #4(2)), telemetry, tests, and future multi-tenant RLS surfaces for zero new capability. Dropping both resources simplifies the design and resolves Comprehension #4(2) and Critic #6(2) by deletion.

### Finding 4
*   **Severity:** Major
*   **Affected Scope:** Technical Plan §2 (lines 152–175), §3 (lines 256–278), §5 (lines 302–307); Prior Reports: Inventive Catalyst #2 & #3, Design Critic #3.
*   **Simplicity Rationale:**
    *   Three mitigations proposed in prior review reports introduce **YAGNI / premature optimization** and should be **rejected**:
        1.  **Reject Inventive Catalyst #3 (`pg_trgm` fuzzy "did you mean?" query on `memory_write` errors):** Adds an extra read query and threshold tuning inside `memory_write`'s error path on `ServingPool`, creates another unscoped `workspaces` read path for multi-tenant v2, and duplicates `memory_inspect(target="workspaces")`.
        2.  **Reject Design Critic #3 (`after` cursor / `prefix` filter on `memory_inspect` + `MEM1_MAX_WORKSPACES` cap):** `mem1` targets single-tenant personal or single-team use where workspace counts stay well under 200; extra parameters inflate `tools/list` tokens, and a workspace count cap does not protect against a compromised `MEM1_AGENT_TOKEN` that can already flood `raw_inbox` or retire memories. Document the cap and trust boundary in `## Risks & Limits` instead.
        3.  **Reject Inventive Catalyst #2 (upfront `MEM1_MAX_INFLIGHT_INSPECT` bulkhead semaphore):** Adds config and semaphore plumbing plus early `-32053` rejections when `memory_recall` is idle before any evidence of polling contention. Reuse existing `IsInflightSaturated(ctx)` -> `-32053` on HTTP `/mcp` and keep per-tool throttling or `InspectPool` deferred in Future Improvements.

### Finding 5
*   **Severity:** Major
*   **Affected Scope:** Technical Plan §3 (lines 256–267), Detailed Implementation Plan §1 (line 432), §3 (line 447); Prior Reports: Initial Zoom Out #5(a), Comprehension #3, Design Critic #6(3) & #10(a).
*   **Simplicity Rationale:**
    *   **Redundant PK read + `'general'` lock contention:** `InsertInboxAndEnqueueTx` (`internal/storage/inbox.go:135`) already executes `SELECT manifest_revision FROM workspaces WHERE workspace_id = $1`. Move line 135 ahead of `INSERT INTO raw_inbox` for *all* workspaces (including `'general'`) and remove the duplicate post-insert lookup; only on `pgx.ErrNoRows`, lazily call `EnsureWorkspace` for `'general'` (avoiding `INSERT ... ON CONFLICT DO NOTHING` blocking behind `LockWorkspaceTx` `FOR UPDATE`) or return `ErrWorkspaceNotFound` for project slugs (mapping FK `23503` via existing `isForeignKeyViolation` as defense-in-depth).
    *   **Clarify Comprehension #3:** `internal/httpapi/handlers.go:23-68` has **no** HTTP `/v1/*` endpoint calling `IngestWrite` / `InsertInboxAndEnqueueTx`; state that explicitly and remove the misleading line 432 remark about preserving HTTP `404` on `/v1/*`.

### Finding 6
*   **Severity:** Major
*   **Affected Scope:** Technical Plan §2 (lines 227–247), Detailed Implementation Plan §3 (line 448), §5 (line 465), §8 (line 491); Prior Reports: Initial Zoom Out #3, Comprehension #4(1), Design Critic #5.
*   **Simplicity Rationale:**
    *   **Redundant 3-layer DTO proliferation (Accept Initial Zoom Out #3):** Collapse the three parallel struct families (`storage` -> `service` -> `mcpserver`) to match existing codebase conventions (`storage.WorkspaceRef` and a single `storage.InboxDecision` type returned end-to-end, keeping `LastError` `json:"-"` on the internal storage row), and specify the exact top-level `InspectOutput` fields once (`Truncated *bool` `omitempty` or per-target structs).

### Finding 7
*   **Severity:** Major
*   **Affected Scope:** Technical Plan §2 (lines 152–247), §3 (lines 260–278) vs. Detailed Implementation Plan (lines 438–495); Prior Reports: Initial Zoom Out #4, Comprehension #2.
*   **Simplicity Rationale:**
    *   **Altitude drops & duplication-driven contradictions (Accept Initial Zoom Out #4 + Comprehension #2):** Inlining Go structs, full SQL, and `handleManage` switch mechanics in Technical Plan and restating them in Detailed Implementation Plan produced the `limit < 0` contradiction (line 160 vs. line 467) and the classifier-package contradiction (line 118 vs. line 463). Keep Technical Plan architectural and specify concrete Go/SQL once in Detailed Implementation Plan, unifying `limit == 0` -> `50` and `limit < 0 || limit > 200` -> `-32602`.

### Finding 8
*   **Severity:** Major
*   **Affected Scope:** Overview (line 11), Technical Plan §5 (lines 297–300), §7 (lines 321–327), Detailed Implementation Plan §8/§10/§11 (lines 491, 515–522), Verification Plan (line 543); Prior Reports: Initial Zoom Out #6 & #7, Comprehension #1, Design Critic #6(1) & #8, Style #1.
*   **Simplicity Rationale:**
    *   **Unlanded v1.1 coupling (Accept Initial Zoom Out #6 + Comprehension #1 + Critic #8):** Neither `SKILL.md` nor `mcp_call` `slog` telemetry exists on `main`; explicitly decouple or declare v1.1 a hard merge prerequisite.
    *   **Premature 500k-row load harness in routine `make loadtest` (Accept Initial Zoom Out #7; scope-limit Critic #6(1)):** Keep routine `make loadtest` lightweight (`10,000` rows, `>= 6` warm executions verifying generic plan `Bitmap Index Scan on idx_curation_decisions_inbox_gin` with `p95 <= 30 ms` alongside concurrent recall) and document `57014` timeout -> `-32053`; move `500,000`-row stress testing to an opt-in benchmark.

### Finding 9
*   **Severity:** Nit
*   **Affected Scope:** Technical Plan §2 (lines 156–162), §3 (lines 274–278), §6 (line 315), Alternatives/NFRs (lines 331–420); Prior Reports: Comprehension #4(3)/#5–#8, Design Critic #4/#5/#7(b)/#9/#10(b), Structural #1–#6, Style #1–#10.
*   **Simplicity Rationale:**
    *   Limit `create_workspace` cross-validation to rejecting memory-payload fields (`body`, `topic_key`, `target_memory_id`); document worst-case `memory_inspect` response size in NFRs/Risks without adding a second `cl100k_base` token-packing loop; apply Structural #1–#6, Style #1–#10, Critic #7(b)/#10(b), and concise inline domain glosses from Comprehension #5–#8.

### Prior Report Disposition Summary

| Disposition | Prior Findings |
| :--- | :--- |
| **Accept (Simplifies or Fixes Structural/Security Flaws)** | Initial Zoom Out #1, #2, #3, #4, #5, #6, #7; Design Critic #2, #4, #6(3), #7, #8, #10; Comprehension #1, #2, #3 (clarify zero HTTP `/v1/*` impact), #4(1), #5–#8 (concise glosses only); Structural #1–#6; Style #1–#10. |
| **Simplify / Scope-Limit** | Design Critic #5 (single DTO layer + lightweight `create_workspace` guard on memory fields); Design Critic #6(1) (10k-row generic-plan check in `make loadtest` + `57014` -> `-32053`, no 500k concurrent-writer harness); Design Critic #9 (document worst-case payload ceiling only, no token packer). |
| **Reject (YAGNI / Complexity Creep / Moot by Deletion)** | Inventive Catalyst #1 (in-band `[code=... hint=...]` tags in `raw_inbox.last_error`); Inventive Catalyst #2 (upfront `MEM1_MAX_INFLIGHT_INSPECT` semaphore); Inventive Catalyst #3 (`pg_trgm` fuzzy suggestions on `memory_write`); Design Critic #1's 11-row `field_hint` table & `provider_error` branch; Design Critic #3 (`after`/`prefix` pagination & `MEM1_MAX_WORKSPACES`); Comprehension #4(2) & Design Critic #6(2) (moot once additive MCP Resources are dropped). |

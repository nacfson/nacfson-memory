# Phase 2: Comprehension Test Report

*   **Target:** [mem1-mcp-delegation-design.md](../designs/mem1-mcp-delegation-design.md) (`FeatureRange: 1..422`, `DetailedRange: 423..547`)
*   **Date:** 2026-11-28
*   **Reviewer:** `egm-comprehension` (Comprehension Goldfish — document read alone, no external context or standard)

--------------------------------------------------------------------------------

**What this proposes**

This document proposes extending `mem1`'s MCP interface with a fifth read-only tool, `memory_inspect` (annotated `ReadOnlyHint: true`), alongside two additive read-only MCP resources (`mem1://workspaces` and `mem1://inbox/{id}`), to provide bounded workspace catalog discovery and bounded (`1..20` IDs) post-write `inbox_id` pipeline status inspection over `ServingPool`. It deliberately supersedes `mem1` v1's write contract by removing unconditional workspace auto-creation (`EnsureWorkspace`) for non-`'general'` project slugs during `memory_write`, rejecting unknown slugs with JSON-RPC `-32022 workspace_not_found` before `INSERT INTO raw_inbox` so typos cannot create junk workspaces. Explicit project workspace creation over MCP is moved to `memory_manage(action="create_workspace", inherit_general?)` without requiring a `confirmation_token`, while dead-letter inspection maps `raw_inbox.last_error` into fixed `{error_code, field_hint}` enum pairs so raw inbox content, audit rationales, and free-form error strings are never exposed over MCP. All changes require zero new PostgreSQL migrations and zero new third-party Go dependencies, update the v1.1 `SKILL.md` guidance with routing and polling rules, and gate release on a PostgreSQL 17 GIN-index latency benchmark (`p95 <= 30 ms` up to 500,000 `curation_decisions` rows) to protect `memory_recall`'s `p95 <= 100 ms` SLO.

**How the existing system works, per this document**

`mem1` is a single-binary Go and PostgreSQL 17 memory service exposing four stateless MCP tools (`memory_write`, `memory_recall`, `memory_expand`, `memory_manage`) and one resource template (`mem1://workspaces/{id}/constitution`) over stateless Streamable HTTP (`/mcp`, JSON responses with zero SSE) and `mem1 mcp-stdio`, with agents using `MEM1_AGENT_TOKEN` and admin endpoints (`GET /v1/workspaces`, `POST /v1/workspaces`, `/v1/ops/*`) requiring `MEM1_ADMIN_TOKEN`. Calling `memory_write` runs `InsertInboxAndEnqueueTx` on `ServingPool` (`statement_timeout = 100 ms`), which unconditionally invokes `EnsureWorkspace` (silently creating a `workspaces` row for any valid slug), inserts into `raw_inbox` (which has a foreign key to `workspaces`), enqueues a background River curation job running on `CurationPool` (`timeout = 5000 ms`), and immediately returns `{accepted, inbox_id, request_id, workspace_revision}`. Background River workers asynchronously process `raw_inbox` rows into `curation_decisions` (indexed by `idx_curation_decisions_inbox_gin`) and memories—moving items from `pending` to `curated`, `provisional` (during LLM outages), or `dead_letter` (on failures)—while offering no MCP mechanism to list workspaces or inspect `inbox_id` outcomes. Privileged `memory_manage` actions rely on PostgreSQL-backed single-use `confirmation_token`s, `HardPurgeTx` physically deletes purged `raw_inbox` rows, and a proposed v1.1 update defines SEP-2640 `skill://mem1/SKILL.md` instructions and metadata-only `slog` telemetry (`curation_llm_call`, `mcp_call`, `embed_call`).

--------------------------------------------------------------------------------

### Comprehension Findings

#### 1. Unclear prerequisite status of "proposed" v1.1 (`SKILL.md` and `mcp_call` `slog` telemetry)
*   **Severity:** Major
*   **Affected Scope:** Overview (line 11), Technical Plan Section 5 (line 303), Section 7 (lines 321–327), Detailed Implementation Plan #8 & #11 (lines 491, 518)
*   **Discrepancy Description & Rationale:** Line 11 simultaneously describes `mem1 v1.1` as "proposed" and states that it "already delivers" `skill://mem1/SKILL.md` and metadata-only `slog` telemetry (`curation_llm_call`, `mcp_call`, `embed_call`). However, Target File #11 (`internal/mcpserver/skills/mem1/SKILL.md`, line 518) is marked "(Modify — Coordinated with mem1 v1.1)" and is the only target file without a repository link, suggesting it may not exist in the codebase yet. Because Target File #8 also emits v1.1's `mcp_call` `slog` event (line 491), a fresh reader cannot tell whether v1.1 is already merged, is a hard prerequisite that must land before this plan can be implemented, or how to build/verify this change independently if v1.1 is still unmerged.

#### 2. Contradictory validation rule for negative `limit` on `memory_inspect(target="workspaces")`
*   **Severity:** Major
*   **Affected Scope:** Technical Plan Section 2 (`InspectInput`, line 160) vs. Detailed Implementation Plan #5 (`ListWorkspaceRefs`, line 467)
*   **Discrepancy Description & Rationale:** Line 160 states: ``defaults `limit <= 0` to `50` and rejects `limit > 200` (or `< 0`) with `-32602` ``. This contradicts itself within the same sentence (`limit <= 0` includes negative numbers, so `limit < 0` cannot both default to `50` and be rejected with `-32602`). Line 467 then specifies `<= 0 -> 50, > 200 -> storage.ErrInvalidInput`, conflicting with the `(or < 0)` rejection on line 160. State unambiguously whether `limit == 0` (omitted) defaults to `50` while `limit < 0` returns `-32602` across both `mcpserver` and `service`, or whether `<= 0` always defaults to `50`.

#### 3. Unstated impact of breaking `InsertInboxAndEnqueueTx` change on HTTP `/v1/*` write endpoints
*   **Severity:** Major
*   **Affected Scope:** The Problem (line 22), CUJ 4 (lines 84–90), Technical Plan Section 3 (lines 256–287), Detailed Implementation Plan (line 425), #1 (line 432), #3 (line 447)
*   **Discrepancy Description & Rationale:** The document frames the removal of unconditional `EnsureWorkspace` exclusively as a breaking change to the MCP `memory_write` tool, yet implements it inside the shared storage method `InsertInboxAndEnqueueTx` (line 447). At the same time, line 425 notes that `internal/httpapi/api_integration_test.go` "already create their project workspaces explicitly before writing to `raw_inbox`," and line 432 mentions preserving "HTTP `404` behavior on `/v1/*`." A fresh reader cannot determine whether HTTP `/v1/*` exposes a write endpoint calling `InsertInboxAndEnqueueTx`, whether HTTP write callers also break on unprovisioned slugs (now receiving `404` instead of auto-provisioning), and why CUJ 4 and the Migration Story omit HTTP clients.

#### 4. Underspecified wire contracts for `InspectOutput`, `mem1://inbox/{id}`, and `memory_manage(action="create_workspace")`
*   **Severity:** Major
*   **Affected Scope:** Technical Plan Section 2 (lines 173, 227–252), Section 3 (lines 274–278), Detailed Implementation Plan #8 (lines 491–492)
*   **Discrepancy Description & Rationale:** Three wire-contract details are ambiguous or omitted:
    1.  Section 2 specifies the Mode 1 JSON envelope (`{target: "workspaces", workspaces: [...], truncated: bool}`, line 173) and the item type `InspectInboxItem` (lines 236–246), but never shows the Mode 2 JSON envelope until line 491 mentions a shared `InspectOutput` (`target`, `workspaces`, `truncated`, `items`). It is unclear how `truncated` is typed (`*bool` with `omitempty` vs. `bool`) so that Mode 1 includes `"truncated": false` when untruncated while Mode 2 omits an irrelevant top-level `truncated` field.
    2.  Line 251 states that `mem1://inbox/{id}` calls the single-ID status lookup and returns `ResourceNotFoundError` when `not_found`, but never specifies whether the JSON body is a single `InspectInboxItem` object or wrapped in `{items: [...]}`.
    3.  Line 336 notes `memory_manage` is a 13-parameter tool, but lines 274–278 do not specify whether passing unrelated fields (e.g., `memory_id`, `confirmation_token`) with `action="create_workspace"` is rejected with `-32602` (as `memory_inspect` does for cross-target fields) or silently ignored.

#### 5. Unexplained project-specific runtime mechanisms required to understand behavior and error handling
*   **Severity:** Major
*   **Affected Scope:** CUJ 3 (lines 73, 79), Technical Plan Section 2 (lines 150, 186, 208–225, 259), Section 3 (lines 265, 276–277), Non-Functional Requirements (line 398)
*   **Discrepancy Description & Rationale:** Several project-specific mechanics are relied upon without inline explanation or direct links where introduced:
    1.  **`MEM1_MAX_INFLIGHT` saturation (`IsInflightSaturated(ctx)`) and "fail-open `memory_recall`"** (lines 150, 398): It is never explained what "fail-open" means for `memory_recall` or why saturated requests still reach the tool handler instead of being shed at middleware.
    2.  **Dead-letter classifier precedence and client actionability** (lines 209–225): The `last_error` mapping table does not state evaluation order/precedence when an error matches multiple rows (e.g., `malformed curator plan` mentioning `depends_on`, or `plan validation failed` mentioning `topic_key`). It also references internal curator-plan fields (`expected_to_rev`, `depends_on`, `summary_stub`, `completeness`) without explaining what inputs `memory_write` accepts or what corrective action an MCP client can take when receiving curator-internal `field_hint` values.
    3.  **`provisional` decisions and "bisected" dead-letters** (lines 23, 73, 79, 186, 208): Line 73 states `U5` was "bisected and marked `dead_letter`" without defining bisection. Line 79 states `U4` reports `status: "provisional"` "(noting provisional fallback pending replay)," yet `InspectInboxItem` (lines 236–246) has no note field, and Query 2 fetches `curation_decisions` for `'provisional'` items (line 208) without explaining what decision rows/actions exist for a `provisional` row.
    4.  **Retaining `EnsureWorkspace` for `'general'`** (lines 259, 447): The text notes `'general'` is already seeded by Migration `0001`, yet keeps `EnsureWorkspace` for `'general'` without explaining why `'general'` could ever be absent at runtime.
    5.  **Overloaded JSON-RPC error code `-32022`** (lines 265, 276–277): `-32022` is mapped to both `workspace_not_found` (not-found) and duplicate/`'general'` workspace creation (conflict) without explaining `mem1`'s JSON-RPC error code mapping.

#### 6. Undefined workspace domain attributes and `HardPurgeTx` audit-row mechanics
*   **Severity:** Major
*   **Affected Scope:** Goals (line 31), CUJ 1 (line 59), Technical Plan Section 2 (line 185), Section 3 (lines 272, 276, 291), Section 6 (line 315)
*   **Discrepancy Description & Rationale:** Several project-specific domain terms exposed directly on the new MCP surface are never defined inline:
    1.  `workspaces.kind` (lines 31, 59, 167, 291): Allowed values for `kind` are never stated.
    2.  `inherit_general` values (`constitution_and_durable`, `constitution_only`, `none`) and memory classes (`constitution`, `working`, `durable`) (lines 217, 272, 315): Never briefly defined, leaving a fresh reader unclear on what `inherit_general` changes or how `memory_manage(action="create")` (`constitution` memory) differs from `action="create_workspace"`.
    3.  Workspace slug format (lines 15, 276): "valid slug" and "invalid slugs" are referenced without stating or linking to the allowed format/constraints.
    4.  `[PURGED]` audit entries (line 185): Explaining why Query 2 is skipped for missing `inbox_id`s assumes the reader already knows that `HardPurgeTx` physically deletes `raw_inbox` rows while retaining redacted `[PURGED]` rows in `curation_decisions`.

#### 7. Undefined internal authoring-process references ("Gate 3 Condition 1", "All three architectural questions", "EGM")
*   **Severity:** Nit
*   **Affected Scope:** Open Questions (line 50), Technical Plan Section 5 (lines 297, 302), Detailed Implementation Plan #10 (line 516), footer (line 547)
*   **Discrepancy Description & Rationale:** Line 516 refers to "Gate 3 Condition 1" and Section 5 labels subsections "Condition 1" and "Condition 2," without ever defining "Gate 3" or explaining what gate these conditions belong to. Likewise, line 50 states "All three architectural questions were resolved by the author" without listing what those three questions were, and line 547 references "EGM" without expansion. These internal drafting artifacts lack context for a fresh reader.

#### 8. Unintroduced secondary project and ecosystem references
*   **Severity:** Nit
*   **Affected Scope:** Overview (line 11), Goals (line 36), Technical Plan Section 6 (line 319), Alternative H (line 378), Future Improvements (line 419), Detailed Implementation Plan (line 425)
*   **Discrepancy Description & Rationale:** Several supporting references appear without a brief inline gloss or link on first mention: `River` (PostgreSQL-backed Go job queue), `<= 2,000`-token recall packing (the `memory_recall` response token budget), `curation.CountTokens` (whether it implements `cl100k_base` directly or approximates it), `eval/runner.go` (offline evaluation harness), `LockWorkspaceTx` / `CurateWorkspaceWorker` (internal curation primitives), and `LongMemEval_S` / `MemoryAgentBench` (memory evaluation benchmarks). Brief parenthetical definitions or links would make the document self-contained.

# Phase 5: Implementation Readiness Review Report (`DetailedRange: 423..547`)

*   **Target:** [mem1-mcp-delegation-design.md](../designs/mem1-mcp-delegation-design.md) (`DetailedRange: 423..547`)
*   **Date:** 2026-11-28
*   **Reviewers:** `egm-implementation-readiness` (Implementation Readiness), `egm-codebase-details` (Codebase Details), `egm-style` (Style)
*   **Standards:** `implementation-readiness-standard.md` (`egm-implementation-readiness`, `egm-codebase-details`)

--------------------------------------------------------------------------------

## Part 1: Implementation Readiness (`egm-implementation-readiness`)

**Verdict:** Needs revision before implementation (4 Blockers, 3 Majors, 1 Nit).

### Finding 1
1.  **Severity:** Blocker
2.  **Affected Scope:** Task 11 (`internal/mcpserver/skills/mem1/SKILL.md`, lines 518–522), Task 8 (`internal/mcpserver/server.go`, line 491), Task 9 (`internal/mcpserver/mcp_test.go`, line 506); context lines 321–328.
3.  **Finding & Guidance:**
    *   `internal/mcpserver/skills/mem1/SKILL.md` (and `internal/mcpserver/skills.go`) **do not exist** in the repository because `docs/designs/mem1-v1.1-reliability-and-mcp-skills.md` is still `Status: Proposed`. Listing `SKILL.md` as `(Modify)` breaks the file write allowlist.
    *   `internal/mcpserver/server.go` currently has **no** `slog.Info("mcp_call", ...)` logging anywhere (`logger` is only passed to `mcp.NewServer` and `StreamableHTTPOptions`). Instructing Task 8 to emit `mcp_call` telemetry leaves exact attribute keys, allowed `outcome` enum values, handler coverage, and `logger == nil` guard unspecified (calling `logger.Info` when `NewServer(svc, nil)` is invoked would panic).
    *   **Guidance:** Either gate this plan explicitly on `mem1 v1.1` landing first, or remove Task 11 from this plan's allowlist and specify the standalone `slog.Info("mcp_call", ...)` helper (with `if logger == nil` guard, exact keys, and allowed `outcome` values) in Task 8.

### Finding 2
1.  **Severity:** Blocker
2.  **Affected Scope:** Task 5 (`internal/service/memory_service.go`, line 466), Task 6 (`internal/service/memory_service_test.go`, line 476); context Section 2 dead-letter classifier table (lines 209–224).
3.  **Finding & Guidance:**
    *   Line 213 instructs `ClassifyDeadLetterError` to match prefix **`malformed curator plan`** for `ErrMalformedPlan`. In `internal/curation/interfaces.go:45-47`, the actual definitions are `ErrPlanValidation = errors.New("curation plan validation failed")` and `ErrMalformedPlan = fmt.Errorf("malformed curator output: %w", ErrPlanValidation)`. Every malformed-plan dead letter will miss `schema_mismatch` and fall through to `validation_failed`.
    *   The table omits rule evaluation order, case sensitivity, and literal substrings (`ErrMalformedPlan` wraps `ErrPlanValidation` and often contains `"depends_on"`/`"target_memory_id"`, and `interfaces.go:735` emits `"has nil depends_on target_memory_id"`, containing both `"depends_on"` and `"target_memory_id"`).
    *   **Guidance:** Replace `"malformed curator plan"` with `"malformed curator output"`, specify case-insensitive (`strings.ToLower`) matching, and document the exact ordered `switch` table with literal substrings for every branch.

### Finding 3
1.  **Severity:** Blocker
2.  **Affected Scope:** Detailed Implementation Plan (Tasks 1–12, lines 423–544).
3.  **Finding & Guidance:**
    *   Violates `implementation-readiness-standard.md`'s **Phasing & Checkpoints** requirement: presents a flat 12-file list with a single end-of-plan Verification Plan and zero incremental build/test checkpoints.
    *   Executing files sequentially breaks builds/tests mid-flight: Task 3 breaks tests in Tasks 4 & 7, Task 5 breaks `fakeBackend` compilation in Task 6, and Task 8 breaks `internal/httpapi/api_test.go`.
    *   **Guidance:** Partition into explicit buildable/testable phases (Phase 1: read-only storage + sentinel; Phase 2: strict write contract + existing storage/curation test updates; Phase 3: service layer + classifier + service tests; Phase 4: MCP surface + `httpapi/api_test.go` + MCP tests; Phase 5: load/GIN ceiling gate + docs), each with a scoped checkpoint command.

### Finding 4
1.  **Severity:** Blocker
2.  **Affected Scope:** Tasks 1, 2, 3, 5, 8 (`internal/storage/jobs.go`, `workspaces.go`, `inbox.go`, `internal/service/memory_service.go`, `internal/mcpserver/server.go`), lines 160, 228–247, 265–266, 432, 439–440, 447–450, 465–469, 491–494.
3.  **Finding & Guidance:**
    Cross-layer contract contradictions and omitted type definitions:
    *   **`ErrWorkspaceNotFound` & `<slug>` formatting:** Pin exact declaration `ErrWorkspaceNotFound = fmt.Errorf("workspace not found: %w", ErrNotFound)`. Because `mapServiceErr(err)` (`server.go:654`) does not receive `workspaceID`, either handle `errors.Is(err, storage.ErrWorkspaceNotFound)` inside the `memory_write` handler or define `WorkspaceNotFoundError{WorkspaceID string}` implementing `Unwrap() error { return ErrWorkspaceNotFound }` checked **before** `storage.ErrNotFound`.
    *   **Contradictory `limit` validation (line 160 vs. line 467):** Pin one rule across `service` and `mcpserver` (`limit == 0` -> `50`; `limit < 0 || limit > 200` -> `storage.ErrInvalidInput` -> `-32602`) and specify `storage.ListWorkspaceRefs` behavior for `limit <= 0`.
    *   **Missing struct fields & conflicting type names:** Specify exact fields, Go types, and JSON tags for `WorkspaceRef`, `InboxRowStatus`, `InboxDecisionRecord`, `InboxInspectRecord`, `WorkspaceCatalogResult`, `InboxDecisionView`, `InboxStatusItem`, `InspectInboxResult` (or consolidate types across layers), plus exact `service.backend` interface signatures.
    *   **`InspectOutput.Truncated` JSON serialization bug:** Specify `Truncated *bool` (`json:"truncated,omitempty"`) or distinct per-target structs (`InspectWorkspacesOutput` / `InspectInboxOutput`), plus non-nil `[]` slice normalization for `Workspaces`.
    *   **Duplicate `SELECT manifest_revision` & `InspectInboxTx` parameterization:** Clarify whether the pre-insert check replaces `inbox.go:135`, parameterize `$2` (`maxDecisionsPerID + 1`), and specify empty-slice early return.

### Finding 5
1.  **Severity:** Major
2.  **Affected Scope:** Task 9 (`internal/mcpserver/mcp_test.go`, lines 497–508) and Verification Plan (lines 536–541); context line 319.
3.  **Finding & Guidance:**
    *   **Coverage command races against shared test DB (line 541):** `go test -tags=integration -coverprofile=coverage.out ./...` omits **`-p 1`** (compare `Makefile:10`), causing parallel `TRUNCATE TABLE` races on `MEM1_TEST_DATABASE_URL`.
    *   **Offline verification mismatch (line 537 vs. Task 9):** `internal/mcpserver/mcp_test.go:1` has `//go:build integration` and no offline `*_test.go` exists in `internal/mcpserver/`, so `go test -count=1 -race ./...` skips `internal/mcpserver` entirely. Add `internal/mcpserver/server_test.go` (`Create`) or move the `tools/list` check under `make test-integration`.
    *   **Unanchored token-budget assertion (line 503):** Specify the exact measurement expression (`curation.CountTokens` on `json.Marshal(listRes.Tools)`) and a concrete numeric baseline or absolute ceiling.

### Finding 6
1.  **Severity:** Major
2.  **Affected Scope:** Task 8 (`internal/mcpserver/server.go`, lines 486–495); context lines 160–162, 249–252, 269–279.
3.  **Finding & Guidance:**
    *   Update `ManageInput.Action` `jsonschema` tag (`server.go:124`), `memory_manage` tool description (`server.go:268`), `case "purge"` (`server.go:557`), and `mutationToManageOutput` (`server.go:615`) for `*uuid.UUID` `MemoryID`; clarify `Version` serialization, `strings.TrimSpace(in.InheritGeneral)`, and rejection vs. ignoring of extraneous memory fields on `create_workspace`.
    *   For additive Resources: specify `Name`, `Title`, `Description`, exact JSON payload shape for `mem1://inbox/{id}` and `mem1://workspaces`, `IsInflightSaturated(ctx)` -> `-32053` handling, and `uuid.Nil` / extra-slash rejection in `parseInboxURI`.
    *   For `InspectInbox` input validation: specify `strings.ToLower(strings.TrimSpace(in.Target))`, checking raw `len(in.InboxIDs) > service.MaxInspectInboxIDs` before deduplication, trimming whitespace and rejecting `uuid.Nil` with `-32602`, and cross-target parameter rejection (`limit != 0` on `"inbox"`, `len(inbox_ids) > 0` on `"workspaces"`).

### Finding 7
1.  **Severity:** Major
2.  **Affected Scope:** Task 10 (`tests/load/concurrency_test.go`, lines 510–516) and Verification Plan (line 543); context lines 297–300.
3.  **Finding & Guidance:**
    *   `TestRecallLatencySLO` (`concurrency_test.go:798`) calls `openLoadStore`, which runs `TRUNCATE TABLE curation_decisions, ... RESTART IDENTITY CASCADE`, wiping seeded rows if invoked concurrently.
    *   `InspectInboxTx` skips Query 2 unless probed `inbox_ids` exist in `raw_inbox` with `status IN ('curated', 'provisional')`, so seeding only `curation_decisions` would never exercise Query 2.
    *   Bulk-inserting 10k/100k/500k rows requires `pgx.CopyFrom` plus `ANALYZE curation_decisions` per tier and `-timeout 10m`. Specify a shared concurrent recall helper on the same `store`, matching `curated` `raw_inbox` seed rows, non-empty `Decisions` assertions, and exact worker/sample counts.

### Finding 8
1.  **Severity:** Nit
2.  **Affected Scope:** Tasks 4, 6, 9, 10 (lines 458, 477, 501, 506, 514).
3.  **Finding & Guidance:**
    *   `internal/service/memory_service_integration_test.go:46`, `internal/mcpserver/mcp_test.go:188`, and `tests/load/concurrency_test.go:452` already pre-create their project workspaces; the only existing tests needing workspace pre-creation updates are `internal/storage/integration_test.go:288` (`ws1`), `internal/curation/worker_integration_test.go:98,200,276`, and `internal/curation/usage_integration_test.go:90,95`.
    *   In Tasks 4 and 9 (lines 458, 506), specify **"exclusively-cited hard-purged `inbox_id`"** returns `not_found`, since `HardPurgeTx` (`manifest.go:991-1010`) retains shared `raw_inbox` rows with `content = '[PURGED]'`.

--------------------------------------------------------------------------------

## Part 2: Codebase Details Auditor (`egm-codebase-details`)

### Finding 1 — Missing Mock Update Breaks Compilation of `internal/httpapi`
*   **Severity:** Blocker
*   **Affected Scope:** Target Files (lines 427–528, Item 8 line 490); `internal/httpapi/api_test.go:28-117, 137, 239, 323, 421` (`fakeService`)
*   **Discrepancy Description & Rationale:** Item 8 extends `mcpserver.Service` with `CreateWorkspace`, `ListWorkspaceRefs`, and `InspectInbox`. `fakeService` in `internal/httpapi/api_test.go` implements `mcpserver.Service` and is passed to `mcpserver.NewStreamableHTTPHandler` in four tests; it already has `CreateWorkspace` (line 53) but lacks `ListWorkspaceRefs` and `InspectInbox`. Omitting `internal/httpapi/api_test.go` from `Target Files to Create/Modify` breaks `go test ./...` compilation under a strict file allowlist. Add `internal/httpapi/api_test.go` (Modify).

### Finding 2 — Contradicts the Code: `ErrMalformedPlan` Prefix Mismatch
*   **Severity:** Blocker
*   **Affected Scope:** Lines 211–224, line 466 (`ClassifyDeadLetterError`); `internal/curation/interfaces.go:45-47`; `internal/curation/compiler.go:151-188, 278-284, 401`
*   **Discrepancy Description & Rationale:** Line 213 matches `"malformed curator plan"`, whereas `interfaces.go:45-47` defines `ErrPlanValidation = errors.New("curation plan validation failed")` and `ErrMalformedPlan = fmt.Errorf("malformed curator output: %w", ErrPlanValidation)`. Every `ErrMalformedPlan` error stored in `raw_inbox.last_error` starts with `"malformed curator output: curation plan validation failed: ..."`, so Row 1 will never match and will fall through to `validation_failed`. Update prefix to `"malformed curator output"` and specify top-down precedence (including `depends_on` before `target_memory_id` for `interfaces.go:735`).

### Finding 3 — Non-Existent Reference & Unimplemented v1.1 Prerequisite
*   **Severity:** Blocker
*   **Affected Scope:** Lines 323–327, 491, 506, 518–522; non-existent `internal/mcpserver/skills/mem1/SKILL.md`; `internal/mcpserver/server.go:151-311`
*   **Discrepancy Description & Rationale:** `internal/mcpserver/skills/mem1/SKILL.md` (listed as `(Modify)` in Item 11) and `internal/mcpserver/skills.go` do not exist (`mem1-v1.1-reliability-and-mcp-skills.md` is still `Status: Proposed`), and `internal/mcpserver/server.go:1-670` emits zero `mcp_call` `slog` events and has no `if logger == nil` guard. Either declare v1.1 SEP-2640 + `mcp_call` telemetry as a hard prerequisite merged first, or remove/gate Item 11 and specify the standalone `mcp_call` helper and nil-logger guard directly.

### Finding 4 — Contradicts the Code: `mcp_test.go` Is Build-Tagged `integration`
*   **Severity:** Blocker
*   **Affected Scope:** Lines 319, 497–508, 537; `internal/mcpserver/mcp_test.go:1` (`//go:build integration`)
*   **Discrepancy Description & Rationale:** Line 537 claims `go test -count=1 -race ./...` runs the `tools/list` token-budget tests placed in `internal/mcpserver/mcp_test.go`, but `mcp_test.go:1` has `//go:build integration` and `internal/mcpserver/` has no non-integration `*_test.go` files, so offline `go test` skips `internal/mcpserver` completely (`[no test files]`). Either add `internal/mcpserver/server_test.go` (`Create`) or move the `tools/list` check under `make test-integration`.

### Finding 5 — Self-Contradictory `limit` Validation Rule
*   **Severity:** Major
*   **Affected Scope:** Line 160 & line 467 (`ListWorkspaceRefs`)
*   **Discrepancy Description & Rationale:** Line 160 says both `defaults limit <= 0 to 50` and `rejects limit > 200 (or < 0) with -32602`, while line 467 says `<= 0 -> 50, > 200 -> storage.ErrInvalidInput`. Unify to `limit == 0` -> `50`, `limit < 0 || limit > 200` -> `storage.ErrInvalidInput` (`-32602`).

### Finding 6 — `mapServiceErr` Lacks Workspace Slug and Matches `ErrNotFound` First
*   **Severity:** Major
*   **Affected Scope:** Lines 265–266, 432, 447, 493; `internal/mcpserver/server.go:179-188, 654-670`
*   **Discrepancy Description & Rationale:** `mapServiceErr(err)` has no workspace slug argument to interpolate `<slug>`, and `server.go:660` matches `storage.ErrNotFound`. Specify either intercepting `ErrWorkspaceNotFound` in the `memory_write` handler or using a typed `WorkspaceNotFoundError` checked before `storage.ErrNotFound` in `mapServiceErr`.

### Finding 7 — Wire-Format Ambiguity (`InspectOutput.Truncated`, `Workspaces` Empty Slice, `mem1://inbox/{id}` Payload)
*   **Severity:** Major
*   **Affected Scope:** Lines 173, 251, 491–492; `internal/mcpserver/server.go:166`
*   **Discrepancy Description & Rationale:** Plain `Truncated bool` cannot both serialize `"truncated": false` on `target="workspaces"` and omit `truncated` on `target="inbox"`—use `Truncated *bool` (`omitempty`) or separate structs (`InspectWorkspacesOutput` / `InspectInboxOutput`), normalize empty `Workspaces` to `[]`, and specify whether `mem1://inbox/{id}` returns bare `InboxStatusItem` or `{"items": [...]}`.

### Finding 8 — Coverage Command Missing `-p 1` Against Shared Test DB
*   **Severity:** Major
*   **Affected Scope:** Line 541; `Makefile:9-10`
*   **Discrepancy Description & Rationale:** `go test -tags=integration -coverprofile=coverage.out ./...` omits `-p 1`, causing cross-package `TRUNCATE TABLE` races on `MEM1_TEST_DATABASE_URL`. Add `-p 1`.

### Finding 9 — Missing Phasing & Checkpoints per Standard
*   **Severity:** Major
*   **Affected Scope:** Lines 423–544; `implementation-readiness-standard.md:20-23`
*   **Discrepancy Description & Rationale:** Partition the flat 12-file list into incremental buildable/testable phases with per-phase verification checkpoints.

### Finding 10 — Minor Implementation Details (`InsertInboxAndEnqueueTx` Duplicate Query, `memory_service_integration_test.go`, `ManageOutput` Call Sites, Resource Edge Cases)
*   **Severity:** Nit
*   **Affected Scope:** Lines 447, 477, 492–494; `internal/storage/inbox.go:134-137`; `internal/service/memory_service_integration_test.go:46-51, 123`; `internal/mcpserver/server.go:124, 142, 268, 557, 615`
*   **Discrepancy Description & Rationale:** Reuse `manifestRev` from the pre-insert check in `InsertInboxAndEnqueueTx` instead of querying twice; `memory_service_integration_test.go:46-51` already creates `"svcws"`; note updating `ManageInput.Action` tag, `memory_manage` description, `case "purge"`, and `mutationToManageOutput` for `*uuid.UUID`, plus `Version` serialization; specify `IsInflightSaturated` and `uuid.Nil` handling for `mem1://workspaces` and `mem1://inbox/{id}`.

--------------------------------------------------------------------------------

## Part 3: Style Copy Editor (`egm-style` on `DetailedRange: 423..547`)

### Finding 1
*   **Severity:** Major
*   **Affected Scope:** Task 10 `tests/load/concurrency_test.go` — Rationale (line 516)
*   **Style Rationale:** Leaked internal process jargon (`Gate 3 Condition 1` never defined in doc), filler (`directly`), and word repetition (`Gate 3 ... measurement gate`). Rewrite to reference Technical Plan Section 5 directly.

### Finding 2
*   **Severity:** Major
*   **Affected Scope:** Task 9 `internal/mcpserver/mcp_test.go` — Proposed Changes (line 507)
*   **Style Rationale:** Uncalibrated and factually inverted claim (`CALIBRATE`). Line 507 says `without degrading memory_recall`, but `server.go:207-210` explicitly calls `MarkDegraded(ctx)` and returns `degradedRecallResponse()` under `IsInflightSaturated(ctx)`. Calibrate to: `while memory_recall continues returning its fail-open degraded response rather than -32053.`

### Finding 3
*   **Severity:** Major
*   **Affected Scope:** `Verification Plan` — Load, Recall SLO, and GIN Ceiling Gate (line 543)
*   **Style Rationale:** Verification claim outruns test evidence (`CALIBRATE`). `TestConcurrencyAndChaos` and `TestRecallLatencySLO` do not assert `SerializedTokens <= 2000` or inspect headers for SSE streams (`zero SSE streams` lives in `mcp_test.go`). Narrow the bullet to what load tests actually assert, or add those assertions to Item 10.

### Finding 4
*   **Severity:** Major
*   **Affected Scope:** Task 8 (line 491) and Task 11 (line 518)
*   **Style Rationale:** Uncalibrated repository-state claims (`CALIBRATE`). Neither `SKILL.md` nor `mcp_call` telemetry exists today (still `Proposed` in v1.1). Clarify v1.1 coordination and file creation vs. modification.

### Finding 5
*   **Severity:** Major
*   **Affected Scope:** Task 10 `tests/load/concurrency_test.go` — Proposed Changes (line 514)
*   **Style Rationale:** Redundant TODO (`DROP` or `RELOCATE` to line 425). `tests/load/concurrency_test.go:450-457, 809-816` already pre-creates `ws-0..ws-9` and `slo-0..slo-9` via `svc.CreateWorkspace`.

### Finding 6
*   **Severity:** Major
*   **Affected Scope:** Task 6 (line 476) and Task 9 (line 508)
*   **Style Rationale:** Hyperbolic, uncalibrated test claims (`CALIBRATE`). Replace `proving raw error text never appears` and `Proves full wire compliance, zero leakage` with scoped verification claims on tested inputs and sentinel strings.

### Finding 7
*   **Severity:** Nit
*   **Affected Scope:** Task 1 `internal/storage/jobs.go` (line 432)
*   **Style Rationale:** Imprecise syntax (`wrapping ErrNotFound ... or checked via errors.Is` conflates definition with matching). State both clearly.

### Finding 8
*   **Severity:** Nit
*   **Affected Scope:** Task 2 `internal/storage/workspaces.go` (line 441)
*   **Style Rationale:** Synonym redundancy (`single-table, join-free`). Drop `join-free,`.

### Finding 9
*   **Severity:** Nit
*   **Affected Scope:** Lines 425, 470, 478, 503, 506, 515, 521
*   **Style Rationale:** Filler/imprecise wording: drop `Note that` (line 425); replace `zero-free-form-error classification` (line 470) and `Locks` (line 478); replace tilde `~130–160` in test assertion with concrete upper bound `<= 160` (line 503); drop `accurately` (line 506); rephrase `concurrently with TestRecallLatencySLO` (line 515); drop `concise` and `genuinely` (line 521).

# Goldfish Annotated Resolution Report

*   **Status:** resolved (all 8 blockers B1–B8 and both author-choice escalations applied)
*   **Target:** [mem1-mcp-delegation-design.md](../designs/mem1-mcp-delegation-design.md) (`full file`)
*   **Source Verdict:** [mcp-delegation-verdict.md](./mcp-delegation-verdict.md)
*   **Date:** 2026-11-28

--------------------------------------------------------------------------------

## Resolved Blocking Defects (B1–B8)

| ID | Category | Resolution Applied in `mem1-mcp-delegation-design.md` |
| :--- | :--- | :--- |
| **B1** | `PROPOSE FIX` (Applied) | Moved `ClassifyDeadLetterError` ownership exclusively to `internal/curation/interfaces.go` (called by `internal/service`); fixed `ErrMalformedPlan` prefix to `"malformed curator output"`; split `"empty body"` into `field_hint: "empty_body"`; specified strict 12-row top-to-bottom evaluation order (putting `"malformed curator output"` first and `"depends_on"` / `"dependency graph cycle detected"` before `"target_memory_id"`); removed unreachable `provider_error` branch. |
| **B2** | `PROPOSE FIX` (Applied) | Added surviving-memory `EXISTS (SELECT 1 FROM memory_manifest mm WHERE mm.memory_id = cd.target_memory_id)` guard to `InspectInboxTx` Query 2 (also omitting `provisional_fallback` once `curated`), documented the shared-inbox `HardPurgeTx` invariant explicitly in Technical Plan §2, CUJ 3, NFRs, and integration tests. |
| **B3** | `PROPOSE FIX` (Applied) | Added `internal/httpapi/api_test.go` (Modify, Phase 4 Item 12) to stub `ListWorkspaceRefs` and `InspectInbox` on `fakeService`. |
| **B4** | `PROPOSE FIX` (Applied) | Calibrated all v1.1 references as `Proposed` (not yet merged); removed non-existent `internal/mcpserver/skills/mem1/SKILL.md` from the file allowlist (moved to Future Improvements as a post-v1.1 follow-up); defined standalone nil-safe `logMCPCall` helper directly in `internal/mcpserver/server.go`. |
| **B5** | `PROPOSE FIX` (Applied) | Added `internal/mcpserver/server_test.go` (`Create`, Phase 4 Item 13, no build tag) for offline `tools/list` `<= 160`-token delta, `ReadOnlyHint`, parameter validation, saturation, and nil-logger unit tests so `go test -count=1 -race ./...` actually executes them. |
| **B6** | `PROPOSE FIX` (Applied) | Unified `limit == 0 -> 50` and `limit < 0 || limit > 200 -> ErrInvalidInput (-32602)`; defined `ErrWorkspaceNotFound` handling in `memory_write` handler (with `in.WorkspaceID` in scope) + precedence before `ErrNotFound` in `mapServiceErr`; split `InspectOutput` into `InspectWorkspacesOutput` (`truncated: bool`) and `InspectInboxOutput` (no `truncated`); specified bare `InboxStatusItem` payload for `mem1://inbox/{id}`; documented concrete Go structs and `service.backend` signatures in Detailed Implementation Plan (eliminating 3-layer mirror DTOs). |
| **B7** | `PROPOSE FIX` (Applied) | Partitioned all 16 file edits into 5 incremental buildable/testable phases with a scoped checkpoint command at the end of every phase. |
| **B8** | `PROPOSE FIX` (Applied) | Rewrote Alternatives A–I `Reason for Rejection` lines to stand strictly on technical and scope trade-offs with zero `"Rejected by author:"` / `"Deferred by author:"` attributions. |

## Additional Non-Blocking Fixes Applied in Same Pass

*   Added `-p 1` to the coverage command in Verification Plan (`Makefile:10` test-DB isolation).
*   Fixed `TestInspectInboxGINLatencyCeiling` to use a shared concurrent recall helper on the same store (no `openLoadStore` `TRUNCATE`), seed matching `curated` `raw_inbox` rows, run `pgx.CopyFrom` + `ANALYZE` + `>= 6` warm generic-plan runs, and keep default `make loadtest` at `10,000` rows with `MEM1_GIN_BENCH_ROWS=500000` override.
*   Moved existing `SELECT manifest_revision` ahead of `INSERT INTO raw_inbox` in `InsertInboxAndEnqueueTx` (removing duplicate query and `'general'` `INSERT ... ON CONFLICT DO NOTHING` lock blocking behind `LockWorkspaceTx`); clarified HTTP `/v1/*` has no `IngestWrite` endpoint.
*   Replaced `LATERAL unnest` + `ROW_NUMBER()` Query 2 with a plain GIN `&&` + `EXISTS` query grouped in Go; moved Go/SQL concrete types out of Technical Plan narrative into Detailed Implementation Plan.
*   Added `memory_manage(action="create_workspace")` stray-field validation (`-32602`), `ManageOutput` call-site updates (`case "purge"`, `mutationToManageOutput`), `IsInflightSaturated` `-32053` on additive resources, `## Risks & Limits` H2 section, H2 promotion for `## Additional Resources` and `## Future Improvements`, corrected inverted saturation test claim (`memory_recall` returns `degraded: true`), removed leaked process jargon (`Gate 3 Condition 1`), and added concise domain glosses (`kind`, `inherit_general`, slug regex, fail-open recall, `-32022`, worst-case `memory_inspect` response size).

## Resolved Author-Choice Items

1.  **Author Choice 1 — Dead-Letter Wire Schema (Option B Applied):** Dropped `field_hint` entirely across Goals, CUJ 3, Technical Plan, Alternatives, NFRs, Go types, Target Files, and Verification Plan; `internal/curation.ClassifyDeadLetterError(raw string) string` derives a single coarse `error_code` (`schema_mismatch | policy_violation | validation_failed | unknown`) with explicit 4-row sentinel precedence.
2.  **Author Choice 2 — Additive MCP Resources (Option B Applied):** Dropped both `mem1://workspaces` and `mem1://inbox/{id}` across the design, Target Files, Verification Plan, token accounting, and `SITEMAP.md`; documented `memory_inspect` as the sole MCP surface for workspace discovery and `inbox_id` feedback (noting resources may be revisited later in `Future Improvements` and `Alternatives Considered`).

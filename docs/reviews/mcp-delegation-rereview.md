# Focused Re-Review — `mem1` MCP Delegation Design

*   **Verdict:** **PASS** (0 blockers, 0 majors, 2 nits)
*   **Target:** [mem1-mcp-delegation-design.md](../designs/mem1-mcp-delegation-design.md) (`567` lines)
*   **Reviewers (3 fresh read-only subagents):** `egm-implementation-readiness` (Check 1), `egm-structural` (Check 2), `egm-codebase-details` (Check 3)

## 1. Closure of Blocking Defects (`B1`–`B8`) — 8/8 CLOSED

| ID | Status | Closing Section & Lines in `mem1-mcp-delegation-design.md` | Verification Note |
| :--- | :--- | :--- | :--- |
| **B1** | CLOSED | `Technical Plan §1` (L130–L132), `§2` (L170–L177), `Concrete Types` (L376, L384–L385), `Phase 3` (L487–L490, L494) | Owned solely by `internal/curation` (`ClassifyDeadLetterError`); matches `"malformed curator output"` & `"curation plan validation failed"`; 4-row precedence; `provider_error` deleted. |
| **B2** | CLOSED | `CUJ 3` (L74, L82–L83), `Technical Plan §1–§2` (L140, L162–L169), `NFRs` (L311), `Phase 1` (L456, L461), `Phase 4` (L531), `Verification Plan` (L559) | Surviving-memory `EXISTS (SELECT 1 FROM memory_manifest mm WHERE mm.memory_id = cd.target_memory_id)` guard + omitting `provisional_fallback` once `curated`; shared-inbox purge invariant and tests added. |
| **B3** | CLOSED | `Phase 4` Task 12 (L516–L519), `Phase 4 Checkpoint` (L534), `Verification Plan` (L557) | `internal/httpapi/api_test.go` added to stub `ListWorkspaceRefs` and `InspectInbox` on `fakeService` alongside `server.go`. |
| **B4** | CLOSED | `Overview` (L11), `Technical Plan §1` (L117), `§7` (L231–L234), `Future Improvements` (L336), `Phase 4` (L510, L526, L531) | `v1.1` marked `Proposed`; non-existent `SKILL.md` removed from allowlist (deferred post-v1.1); standalone nil-safe `logMCPCall` helper specified in `server.go`. |
| **B5** | CLOSED | `Technical Plan §6` (L222, L229), `NFRs` (L316), `Phase 4` Tasks 13–14 (L521–L534), `Verification Plan` (L556–L559) | Untagged `internal/mcpserver/server_test.go` (`Create`) added for offline `go test -count=1 -race ./...` (`tools/list` `<= 160` token ceiling, validation, saturation); `mcp_test.go` stays `//go:build integration`. |
| **B6** | CLOSED | `Non-Goals` (L40), `Technical Plan §2–§3` (L146–L156, L179, L189), `Concrete Types` (L348–L436), `Phases 2–4` (L470, L494, L509–L513, L525) | `limit == 0 -> 50`, `limit < 0 || > 200 -> -32602`; `ErrWorkspaceNotFound` formatted in `memory_write` handler (and ordered before `ErrNotFound` in `mapServiceErr`); split `InspectWorkspacesOutput` / `InspectInboxOutput`; all structs & `service.backend` signatures defined. |
| **B7** | CLOSED | `Detailed Implementation Plan` (L346), `Target Files (Phased)` (L438–L548) | Partitioned into 5 buildable phases with per-phase `go test` checkpoints (L464, L483, L502, L534, L548). |
| **B8** | CLOSED | `Alternatives Considered` A–I (L249–L304: L255, L261, L267, L273, L279, L285, L291, L297, L303) | All `"Rejected by author:"` / `"Deferred by author:"` prefixes removed; every rationale stands on technical/scope trade-offs. |

## 2. Author Decisions Consistency — PASS / PASS

*   **Choice 1 (Coarse `error_code` only, zero `field_hint`): PASS.** Zero occurrences of `field_hint` or `FieldHint` anywhere in `mem1-mcp-delegation-design.md` or `SITEMAP.md`. Single owner `internal/curation.ClassifyDeadLetterError(raw string) string` with 4-row sentinel precedence (`schema_mismatch` -> `policy_violation` -> `validation_failed` -> `unknown`) is consistent across `Proposed Solution` (L27), `Goals` (L34), `CUJ 3` (L81), `Technical Plan §1–§2` (L130–L132, L170–L177), `Alternative F` (L281–L285), `Concrete Types` (L376, L384–L385, L408), `Phases 3–4` (L487–L499, L531), `Verification Plan` (L557), and `SITEMAP.md` (L9).
*   **Choice 2 (Drop both additive resources; `memory_inspect` sole surface): PASS.** `mem1://workspaces` and `mem1://inbox/{id}` are removed from `Overview` (L11), `Proposed Solution` (L27), `Goals` (L31, L35), `CUJs` (L61–L84), `Technical Plan §1–§7` (L106–L234, including token accounting table L224–L229), `NFRs` (L307–L319), `Target Files` (L438–L548), `Verification Plan` (L550–L563), and `SITEMAP.md` (L9). `memory_inspect` is stated as the sole inspect surface (`Proposed Solution` L27, `Non-Goals` L40, `§2` L146, `Phase 4` L511, `Phase 5` L545); dropped URIs appear only as rejected/deferred in `Alternative B` (L257–L261) and `Future Improvements` (L334).

## 3. Code Consistency & Runnable Checkpoints — PASS (0 Contradictions, 2 Nits)

*   **Code & line citations verified clean:** All 11 source line references (`inbox.go:87,135`, `integration_test.go:288`, `worker_integration_test.go:98,200,276`, `usage_integration_test.go:90,95`, `server.go:557,615`, `api_test.go:105-117`), sentinel strings (`interfaces.go:45,47,532,664,671,688`), SQL schema/indexes (`0001_init.up.sql`), `HardPurgeTx`/`DeleteProvisionalManifestByInboxTx` (`manifest.go`), pre-created workspace claims (`eval/runner.go`, `api_integration_test.go`, `memory_service_integration_test.go`, `mcp_test.go`, `concurrency_test.go`), and absence of `/v1/*` `IngestWrite` routes (`handlers.go`) match the codebase with zero contradictions.
*   **Checkpoints runnable:** All 5 phase checkpoints (L464, L483, L502, L534, L548) and all Verification Plan commands (L553–L563) use valid Go flags, package paths, build tags (`integration`, `integration load`), `Makefile` targets (`build`, `test-integration`, `loadtest`), and `-p 1` on shared-DB runs.
*   **Non-blocking Nits (2):**
    1.  `L11` (`Overview`): Broadly states `mem1 v1.1` is not yet merged on `main`; the reliability/token-accounting subset (`pool.go:82`, `openai_curator.go:101`, `worker.go:512-524`, `usage_integration_test.go`) is already merged, while SEP-2640 skills and `mcp_call` `slog` telemetry remain unmerged.
    2.  `L194` (`Technical Plan §3`): Stray memory-field rejection list on `create_workspace` omits `category` (`server.go:127`) and does not note whether `reason`/`confirmation_token` (`server.go:132,135`) are rejected or ignored.

# Phase 2: Comprehension Test Report (Final Full Goldfish Review)

**Target Document:** [`docs/designs/mem1-mcp-delegation-design.md`](../designs/mem1-mcp-delegation-design.md) (`FeatureRange` lines 1–341 & `DetailedRange` lines 342–567, isolated document-only read)
**Reviewer:** `egm-comprehension` (fresh read-only Goldfish subagent)
**Summary:** 0 Blockers, 8 Majors, 4 Nits

---

**What this proposes**

This design adds one read-only MCP tool, `memory_inspect` (annotated `ReadOnlyHint: true`, backed by `ServingPool`), as the sole MCP surface for both bounded workspace discovery (`target="workspaces"`, returning minimal routing fields `workspace_id`, `kind`, `inherit_general`, and `truncated`) and batched post-write pipeline feedback (`target="inbox"`, for 1–20 `inbox_id`s, returning pipeline status, surviving-memory-filtered curation decisions, or a coarse sentinel-derived `error_code` for dead letters). It also replaces v1's unconditional workspace auto-provisioning on `memory_write` with a pre-insert existence check that rejects unknown project slugs with JSON-RPC `-32022 workspace_not_found`, while moving explicit project workspace creation to `memory_manage(action="create_workspace", inherit_general?)` without requiring a `confirmation_token`. All changes stay within the existing single-binary Go and PostgreSQL 17 architecture with zero database migrations, zero new third-party dependencies, and stateless JSON HTTP `/mcp` responses (no SSE streams or new MCP Resources). Finally, it adds standalone nil-safe metadata-only `mcp_call` `slog` telemetry, enforces a `<= 160` `cl100k_base` token-delta ceiling on `tools/list` in offline unit tests, and requires a PostgreSQL 17 GIN latency check (`p95 <= 30 ms` under concurrent recall load) before release.

**How the existing system works, per this document**

`mem1` is a single-binary Go and PostgreSQL 17 memory service exposing four stateless MCP tools (`memory_write`, `memory_recall`, `memory_expand`, `memory_manage`) and one resource template (`mem1://workspaces/{id}/constitution`) over Streamable HTTP (`/mcp`) and `mem1 mcp-stdio`, backed by a low-latency `ServingPool` (`100 ms` `statement_timeout`) and a `CurationPool` (`5000 ms` `statement_timeout`). Today, `memory_write` unconditionally calls `EnsureWorkspace` inside `InsertInboxAndEnqueueTx` (silently creating a workspace row on any valid slug), inserts into `raw_inbox`, and enqueues an asynchronous River job whose background workers curate observations into `memory_manifest` and `curation_decisions`, fall back to `provisional` during LLM outages, or mark persistently failing items `dead_letter`. Workspace enumeration (`GET /v1/workspaces`) and pipeline/dead-letter inspection (`/v1/ops/*`, `/v1/memories/{id}/explain`) require `MEM1_ADMIN_TOKEN`, leaving MCP agents on `MEM1_AGENT_TOKEN` or `mcp-stdio` unable to discover existing workspaces or check `inbox_id` outcomes. Meanwhile, `memory_recall` fails open on unknown slugs (returning empty results) and degrades fail-open (`degraded: true`) under HTTP inflight saturation, privileged `memory_manage` actions require single-use PostgreSQL-backed `confirmation_token`s, and `HardPurgeTx` physically deletes exclusively-cited `raw_inbox` rows while leaving shared `raw_inbox` rows and `curation_decisions` rows intact with redacted content/rationales.

---

## Findings

1. **Severity:** Major
   **Affected Scope:** Technical Plan Section 3 (`ManageOutput` / `create_workspace`, lines 192–197); Detailed Implementation Plan — Concrete Cross-Layer Types & Signatures (lines 348–436); Phase 4 Step 11 (line 513).
   **Discrepancy Description & Rationale:** Unlike `memory_inspect`, whose complete input/output Go structs are shown in lines 419–435, `ManageInput` and `ManageOutput` are omitted from `Concrete Cross-Layer Types & Signatures`. Line 196 notes only that `ManageOutput` changes `MemoryID` to `*uuid.UUID` (`omitempty`), adds `InheritGeneral string` (`omitempty`), and keeps `Version int` (`json:"version"`) unchanged, without stating the remaining fields of `ManageOutput` (e.g., `workspace_id`, `action`, `status`) or what `version` value `create_workspace` returns (presumably `0`). Similarly, the required input field(s) for `action="create_workspace"` (`workspace_id` plus optional `inherit_general`) are only implied indirectly in examples (lines 92, 201) rather than declared in Section 3. A reader cannot determine the exact wire contract for `memory_manage(action="create_workspace")` from this document alone.

2. **Severity:** Major
   **Affected Scope:** Technical Plan Section 2 (lines 156, 179); Detailed Implementation Plan — Concrete Cross-Layer Types & Signatures (`InspectWorkspacesOutput`, `InspectInboxOutput`, lines 419–435); Phase 4 Step 11 (line 511); Phase 4 Step 13 (line 525).
   **Discrepancy Description & Rationale:** The plan defines two distinct concrete output structs (`InspectWorkspacesOutput` and `InspectInboxOutput`) so that `"truncated": false` appears for `"workspaces"` and is absent for `"inbox"`, and Step 11 instructs registering `memory_inspect` "returning `InspectWorkspacesOutput` or `InspectInboxOutput`". The document does not explain how a single Go tool handler registered via `github.com/modelcontextprotocol/go-sdk v1.8.0` returns two different concrete Go struct types (e.g., registering with `any` as the output type vs. a raw `CallToolResult`), nor how that affects generated `outputSchema` in `tools/list` and the `<= 160` token ceiling.

3. **Severity:** Major
   **Affected Scope:** Technical Plan Section 2 (`inbox_ids` deduplication, line 151); Phase 3 Step 9 (line 494); Phase 3 Step 10 (line 499); Phase 4 Step 11 (line 511).
   **Discrepancy Description & Rationale:** The document specifies checking `len(inbox_ids) > MaxInspectInboxIDs` "before deduplication" (lines 151, 494, 511) and testing "preserving request order" / "duplicate order preservation" (lines 494, 499), but never states whether duplicate UUIDs in the input (e.g., `[U1, U2, U1]`) are deduplicated in the returned `items` slice (`[U1, U2]` in first-seen order) or only deduplicated for the SQL query while emitting one output item per input element (`[U1, U2, U1]`).

4. **Severity:** Major
   **Affected Scope:** Technical Plan Section 2 (Mode 2 Query 2, lines 162–168); Phase 1 Step 3 (`InspectInboxTx`, line 456).
   **Discrepancy Description & Rationale:** Query 2 applies a single global `ORDER BY cd.created_at DESC, cd.decision_id DESC LIMIT $2` (`$2 = len(activeIDs) * (maxDecisionsPerID + 1)`) across all active `inbox_ids` before grouping by `inbox_id` and omitting `action == "provisional_fallback"` (for `curated` items) in Go. The document does not explain why a global `LIMIT` cannot allow one `inbox_id` with many recent decisions (or filtered-out `provisional_fallback` rows) to exhaust `$2` and starve other `inbox_id`s in the same batch—causing starved items to return empty `decisions` with `decisions_truncated: false`. Any invariant that prevents this skew is unstated.

5. **Severity:** Major
   **Affected Scope:** CUJ 3 (`U4` `provisional`, lines 74, 80); Technical Plan Section 2 (lines 162–169); Phase 1 Step 3 (line 456).
   **Discrepancy Description & Rationale:** Query 2 executes for `status IN ('curated', 'provisional')` (lines 162, 456) and omits `action == 'provisional_fallback'` only when `raw_inbox.status == 'curated'` (lines 168, 456), implying that `provisional` items return `provisional_fallback` decisions pointing to provisional manifest rows. However, CUJ 3 (line 80) states only "`U4` reports `status: "provisional"`" without specifying whether `decisions` is populated or what `action`/`target_memory_id`/`target_version` fields appear, and the full set of `curation_decisions.action` values is never enumerated or linked.

6. **Severity:** Major
   **Affected Scope:** Technical Plan Section 2 (line 154); Non-Functional Requirements (line 310); Concrete Cross-Layer Types & Signatures (`ListWorkspaceRefs`, lines 362, 416); Phase 1 Step 2 (line 449); Phase 3 Step 9 (line 494).
   **Discrepancy Description & Rationale:** Lines 154 and 310 treat `BEGIN READ ONLY` transactions on `ServingPool` as a server-side read-only security control for `memory_inspect`. Unlike `InspectInboxTx`—which is a `*Store` method explicitly opening its own `BEGIN READ ONLY` transaction on `ServingPool` (line 454)—`ListWorkspaceRefs(ctx, db DBTX, limit)` accepts any `DBTX` (lines 362, 449), and Phase 3 Step 9 (line 494) states only "`pgBackend` implementations running on `ServingPool`" without specifying that `pgBackend.ListWorkspaceRefs` must open a `BEGIN READ ONLY` transaction on `ServingPool` before invoking `storage.ListWorkspaceRefs`.

7. **Severity:** Major
   **Affected Scope:** Technical Plan Section 6 (lines 222, 229); Phase 4 Step 11 (lines 506–515); Phase 4 Step 13 (`tools/list` baseline, line 524).
   **Discrepancy Description & Rationale:** Assumed workflow prerequisite: Phase 4 Step 13 requires `server_test.go` to assert that `curation.CountTokens` on `json.Marshal(listRes.Tools)` stays `<= 160` tokens above "the recorded 4-tool baseline integer" (line 524), but that baseline integer is not stated in the document or an existing code file, and Step 11 modifies `server.go` to 5 tools before Step 13 creates `server_test.go`. An implementer following Phase 4 in order has no baseline number unless they know in advance to measure and record the 4-tool `tools/list` token count before Step 11.

8. **Severity:** Major
   **Affected Scope:** Project-specific domain concepts across FeatureRange and DetailedRange: `stubs` / `summary_stub` (lines 33, 47, 61, 155, 194, 205, 311); workspace taxonomy and durability tiers (`'general'` vs. `'project'`, `constitution`, `durable`, `working`, lines 11, 15, 155, 175, 295); curation batching and "recursive batch bisection" (line 74); `manifest_revision` / `workspace_revision` (lines 16, 47, 125, 184–186, 470); `MEM1_MAX_INFLIGHT` / `IsInflightSaturated(ctx)` (lines 150, 245, 302, 315); existing `memory_manage` actions including `promote` (lines 43, 194, 196, 254).
   **Discrepancy Description & Rationale:** Several `mem1`-specific concepts are used without inline definitions or direct links:
   * `stubs` / `summary_stub`: Repeatedly cited in `memory_recall`, `memory_manage`, and `memory_inspect` exclusion rules, but never defined.
   * Workspace taxonomy & durability tiers: "project workspace" and `constitution` appear starting on lines 11–15, yet `'general'` vs. `'project'` and `constitution`/`durable` are only hinted at in a parenthetical on line 155, while `working` durability (line 175) is never defined.
   * Curation batching & recursive batch bisection: CUJ 3 (line 74) references `U5` being "isolated via recursive batch bisection" and `U7` being "shared between two memories" without explaining that `mem1`'s curation worker batches multiple `raw_inbox` rows together (and recursively splits failing batches to isolate dead letters).
   * `manifest_revision` / `workspace_revision`: Central to the `InsertInboxAndEnqueueTx` refactor (lines 184–186, 470), but its meaning and role on `memory_write` are never explained.
   * `MEM1_MAX_INFLIGHT`: Used on lines 302 and 315 without definition or explicit connection to `IsInflightSaturated(ctx)` (line 150).
   * Existing 6 `memory_manage` actions: Mentioned piecemeal across lines 43, 196, and 254, with `promote` never defined.

9. **Severity:** Nit
   **Affected Scope:** The Problem — Proposed Solution (`ServingPool`, line 27); Technical Plan Section 1 (`ServingPool`, `CurationPool`, `serve`, lines 122–127).
   **Discrepancy Description & Rationale:** `ServingPool` is referenced on line 27 before any introduction; the dual-pool design (`ServingPool` vs. `CurationPool`, with distinct connection counts and `statement_timeout` values for serving vs. background curation/admin) and the `serve` mode (contrasted with `mcp-stdio`) are only implied later inside the ASCII diagram (lines 122–127).

10. **Severity:** Nit
    **Affected Scope:** The Problem (line 22); CUJ 1 (line 58); Technical Plan Section 1 (lines 109–110).
    **Discrepancy Description & Rationale:** Lines 22 and 58 imply `mem1 mcp-stdio` does not use `MEM1_AGENT_TOKEN` ("connected with `MEM1_AGENT_TOKEN` or `mem1 mcp-stdio`"), whereas the topology diagram on lines 109–110 annotates the shared HTTP/stdio edge with `Auth: MEM1_AGENT_TOKEN (no admin token)`. Clarifying whether `mcp-stdio` requires `MEM1_AGENT_TOKEN` or relies on local process trust removes the contradiction.

11. **Severity:** Nit
    **Affected Scope:** Technical Plan Section 3 (lines 186, 189); Phase 2 Step 5 (line 470); Phase 4 Step 11 (`mapServiceErr`, line 512).
    **Discrepancy Description & Rationale:** Two implementation details omit their underlying rationale: (a) line 186 notes `'general'` is already seeded by Migration `0001` yet still lazily runs `EnsureWorkspace` on `pgx.ErrNoRows` without explaining when `'general'` could be absent (e.g., after a test `TRUNCATE`); and (b) line 512 requires ordering `storage.ErrWorkspaceNotFound` before `storage.ErrNotFound` in `mapServiceErr` even though `memory_write` already intercepts `ErrWorkspaceNotFound` directly (line 189), without stating what distinct response `mapServiceErr` produces for each.

12. **Severity:** Nit
    **Affected Scope:** Technical Plan Section 2 (lines 158–179); Phase 4 Step 11 (line 513); Verification Plan (lines 558–563).
    **Discrepancy Description & Rationale:** Three minor clarity/consistency gaps: (a) FeatureRange (lines 34, 77–83, 158–179) omits the full `InboxStatusItem` field list (`occurred_at` and `ingested_at` appear in the SQL projection on line 160 and the Go struct on lines 404–405, but not in Goals or CUJ 3); (b) Phase 4 Step 11 (line 513) says `create_workspace` rejects "stray memory fields", whereas Section 3 (line 194) also explicitly rejects `reason` and `confirmation_token`; and (c) the Verification Plan (line 559) references `MEM1_TEST_DATABASE_URL` and `make test-integration` without stating whether PostgreSQL 17 setup and Migration `0001` are automated or an external prerequisite.

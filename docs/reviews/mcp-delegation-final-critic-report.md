# Phase 3: Feature Spec Critic Report (Final Full Goldfish Review)

**Target Document:** [`docs/designs/mem1-mcp-delegation-design.md`](../designs/mem1-mcp-delegation-design.md) (`FeatureRange`, lines 1–341)
**Standard:** `feature-spec-standard.md`
**Reviewers:** `egm-design` + `egm-structural` + `egm-style` (fresh read-only Goldfish subagents)
**Summary:** **1 Blocker** (Design), 11 Majors (5 Design, 0 Structural, 6 Style — overlaps noted), 14 Nits (2 Design, 4 Structural, 8 Style)

---

## 1. Design Critic Review (`egm-design`)

Standard Compliance Summary: Problem Statement, Goals/Non-Goals, Proposed Architecture, Risks & Limits, and Alternatives Considered (A–I, with concrete technical trade-offs and no unlinked maintainer attributions) are present. **1 Blocker, 5 Major, 2 Nit** findings based on codebase cross-referencing and failure-mode analysis.

### Finding D-1
* **Severity:** Blocker
* **Affected Scope:** Technical Plan §2, Mode 2 Query 2 (lines 162–169) and Technical Plan §5, GIN Batch-Size Ceiling (lines 211–214)
* **Finding & Recommendation:**
  * **Flaw:** Query 2 executes a single batch-wide GIN query (`WHERE cd.inbox_ids && $1::uuid[]`) ordered by `cd.created_at DESC, cd.decision_id DESC` with a **single global SQL row cap**, then groups and caps at `<= 10` decisions per `inbox_id` in Go (setting `decisions_truncated: true` if an item exceeds 10) and omits `action == 'provisional_fallback'` when `raw_inbox.status == 'curated'`. Cross-referencing `internal/curation/fallback.go:227-325` and `internal/curation/worker.go:88`: during a Curator outage, `ProvisionalReplayWorker` runs every 60 seconds and `CommitProvisionalFallbackTx` appends a **new** `provisional_fallback` row to `curation_decisions` on every replay cycle—pointing to the still-alive `provisional:<inbox_id>` manifest row in project workspaces (`ON CONFLICT DO UPDATE` keeps `memory_id` in `memory_manifest`) or `target_memory_id = NULL` in `'general'`. Both pass the `EXISTS (SELECT 1 FROM memory_manifest ...)` guard. After a few hours of outage, a single `inbox_id` accumulates hundreds of surviving `curation_decisions` rows.
  * In any multi-ID `memory_inspect(target="inbox")` call containing such an item alongside older curated `inbox_id`s, the noisy item's recent rows exhaust the global SQL row cap, **completely starving older `inbox_id`s in the same batch**. Those starved items silently return `status: "curated"`, `decisions: []`, and `decisions_truncated: false`—incorrectly reporting zero decisions and no truncation. Furthermore, for a `'general'` item that recovers from `provisional` to `curated`, its historical `provisional_fallback` rows (`target_memory_id IS NULL`) still pass the `EXISTS` guard; if `action != 'provisional_fallback'` is applied only in Go after the global SQL `LIMIT`, those historical fallback rows can crowd out the item's own real curated decisions.
  * **Recommendation:** Replace the single globally-capped `WHERE cd.inbox_ids && $1::uuid[]` query with a per-`inbox_id` `LATERAL` query over the found `(inbox_id, status)` pairs from Query 1 (e.g., `FROM unnest($1::uuid[], $2::text[]) AS req(inbox_id, status) CROSS JOIN LATERAL (SELECT ... FROM curation_decisions cd WHERE cd.inbox_ids @> ARRAY[req.inbox_id] AND NOT (req.status = 'curated' AND cd.action = 'provisional_fallback') AND (cd.target_memory_id IS NULL OR EXISTS (SELECT 1 FROM memory_manifest mm WHERE mm.memory_id = cd.target_memory_id)) ORDER BY cd.created_at DESC, cd.decision_id DESC LIMIT 11) sub`). This guarantees `<= 11` rows per item (`<= 220` rows total), eliminates cross-item starvation, makes `decisions_truncated` exact per item, and filters `'general'` historical `provisional_fallback` rows in SQL before the limit. Update §5 to benchmark this exact `LATERAL` query shape with `EXPLAIN (ANALYZE, BUFFERS)`.

### Finding D-2
* **Severity:** Major
* **Affected Scope:** Risks & Limits (line 241) and Technical Plan §3 (`memory_manage(action="create_workspace")`, lines 192–195)
* **Finding & Recommendation:**
  * **Flaw (Faulty Assumption & Unmitigated DoS/Shadowing Risk):** Line 241 states that if a looping or compromised `MEM1_AGENT_TOKEN` client creates spurious workspaces via unconfirmed `memory_manage(action="create_workspace")`, *"Operators can audit/prune via admin endpoints"*. Cross-referencing `internal/httpapi/handlers.go:49-68`, `internal/storage/workspaces.go:1-285`, and `cmd/mem1/main.go:55-65`: **no admin endpoint or CLI subcommand exists to delete or prune workspaces** (`GET /v1/workspaces`, `POST /v1/workspaces`, and `PATCH /v1/workspaces/{id}` exist; `DELETE /v1/workspaces/{id}` does not). Even direct SQL `DELETE FROM workspaces` fails on non-empty workspaces because `raw_inbox`, `memory_manifest`, and `memory_edges` (`migrations/0001_init.up.sql:33`) reference `workspaces(workspace_id)` without `ON DELETE CASCADE`.
  * Without a workspace creation cap, a runaway agent creating `> 200` lexicographically early slugs (e.g., `a-001`..`a-200`) permanently shadows legitimate workspaces (e.g., `payments`) past `memory_inspect(target="workspaces")`'s unpaginated `limit=200` ceiling, breaking discovery for all clients with no admin API recovery path. Separately, routing unconfirmed `create_workspace` to `CurationPool` (`6` conns in `serve`, `2` in `mcp-stdio`; `internal/service/memory_service.go:902-904`) lets an agent burst contend with background River curation workers—the exact starvation risk cited to reject `CurationPool` in Alternative F (line 284).
  * **Recommendation:** Remove the inaccurate "prune via admin endpoints" claim. Add a configurable server-side cap on MCP `create_workspace` (e.g., `MEM1_MAX_WORKSPACES`, default `200`, returning `-32022` when reached while keeping admin `POST /v1/workspaces` exempt) so unconfirmed agent creation cannot shadow discovery beyond the 200-workspace cap, and document that pruning spurious workspaces currently requires direct PostgreSQL maintenance SQL (or add an admin delete path in a follow-up). Consider routing `create_workspace` through `ServingPool` (`100 ms` timeout) instead of `CurationPool` to avoid starving River workers.

### Finding D-3
* **Severity:** Major
* **Affected Scope:** Technical Plan §3 (Breaking Change & Migration Path, lines 189, 198–201) and Technical Plan §7 (Standalone `mcp_call` Logging, line 233)
* **Finding & Recommendation:**
  * **Flaw (Rollout Blind Spot & Schema Drift):** Section 3 ships a breaking change where `memory_write` rejects unprovisioned project slugs with JSON-RPC `-32022 workspace_not_found`. However, §7 only emits `logMCPCall` for `memory_inspect` and `memory_manage(action="create_workspace")`—not `memory_write`. Over stateless Streamable HTTP, JSON-RPC errors return HTTP `200 OK`, so `LoggingMiddleware` (`internal/httpapi/middleware.go:336-350`) only records `POST /mcp status=200`. Operators upgrading existing v1 clients therefore have **zero server-side log visibility** into broken legacy clients or recurring slug typos failing with `-32022 workspace_not_found`.
  * In addition, §7 states its `mcp_call` schema *"align[s] directly with the proposed v1.1 `mcp_call` schema"*, yet diverges from `docs/designs/mem1-v1.1-reliability-and-mcp-skills.md:158`: it adds two `outcome` values (`"not_found"`, `"conflict"`) absent from v1.1's enum (`"ok"`, `"degraded"`, `"saturated"`, `"invalid_params"`, `"error"`) and omits v1.1's `action` field for `memory_manage`.
  * **Recommendation:** Emit `logMCPCall` for `memory_write` as well (recording `tool="memory_write"`, `workspace_id`, `outcome` including `"workspace_not_found"`, `duration_ms`), include `action="create_workspace"` on `memory_manage` logs, and explicitly note the additive `outcome` enum values so v1.1 and this spec converge on one canonical `mcp_call` schema.

### Finding D-4
* **Severity:** Major
* **Affected Scope:** Technical Plan §3 (`InsertInboxAndEnqueueTx`, lines 185–188)
* **Finding & Recommendation:**
  * **Flaw (Faulty PostgreSQL Locking Assumption):** Line 186 claims that reading `SELECT manifest_revision FROM workspaces WHERE workspace_id = $1` before `INSERT INTO raw_inbox` (lazily calling `EnsureWorkspace` only on `pgx.ErrNoRows` for `'general'`) is *"eliminating `INSERT ... ON CONFLICT DO NOTHING` lock blocking behind `LockWorkspaceTx` (`FOR UPDATE`) during concurrent `'general'` curation."*
  * Cross-referencing `migrations/0001_init.up.sql:33` (`raw_inbox.workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id)`) and `internal/storage/workspaces.go:236-241` (`SELECT ... FROM workspaces WHERE workspace_id = $1 FOR UPDATE`): every `INSERT INTO raw_inbox` still acquires a PostgreSQL `FOR KEY SHARE` row lock on `workspaces(workspace_id)` to check the foreign key, and **`FOR KEY SHARE` conflicts with and blocks behind `FOR UPDATE`**. Removing `EnsureWorkspace` eliminates a redundant SQL write statement per `memory_write`, but does **not** eliminate lock blocking behind `LockWorkspaceTx` during concurrent curation (which can still trip `ServingPool`'s `100 ms` `statement_timeout` during a slow `commitPhaseC`).
  * **Recommendation:** Correct line 186 to state accurately that removing unconditional `EnsureWorkspace` eliminates a redundant `INSERT ... ON CONFLICT DO NOTHING` query per write rather than eliminating `FOR UPDATE` lock blocking. If eliminating `raw_inbox` insert blocking behind curation commits is desired, explicitly specify changing `LockWorkspaceTx` from `FOR UPDATE` to `FOR NO KEY UPDATE` (safe because `BumpRevisionTx` never updates primary key `workspace_id`).

### Finding D-5
* **Severity:** Major
* **Affected Scope:** Technical Plan §2 (`ClassifyDeadLetterError` precedence table, lines 170–177)
* **Finding & Recommendation:**
  * **Flaw (False-Positive Classification on Bare `"constitution"` Substring):** Rule 2 maps any `ErrPlanValidation` error containing `"constitution"` to `policy_violation`. Inspecting `ValidatePlan` in `internal/curation/interfaces.go:664-779`, non-policy validation errors interpolate `vctx.WorkspaceID` and `mut.TopicKey` directly into the error string (lines 685, 710, 724, 773, 777). Any ordinary validation error in a workspace named e.g. `constitution-bot` or on a topic key like `us-constitution` (e.g., `duplicate create topic_key "us-constitution" in batch`) contains both `"curation plan validation failed"` and `"constitution"`, causing Rule 2 to misclassify it as `policy_violation` instead of `validation_failed`.
  * **Recommendation:** Replace bare `"constitution"` in Rule 2 with the exact sentinel phrases from `internal/curation/interfaces.go:664` and `:688`: `"cannot write constitution durability"` and `"cannot modify constitution memory"`.

### Finding D-6
* **Severity:** Major
* **Affected Scope:** CUJ 3 (line 80), Technical Plan §2 (lines 151, 158–179), Technical Plan §3 (line 196)
* **Finding & Recommendation:**
  * **Flaw (Underspecified Wire Contracts):** Three API response details are left undefined in the Feature Specification:
    1. **`ManageOutput` for `action="create_workspace"` (line 196):** Changes `MemoryID` to `*uuid.UUID` (`omitempty`) and adds `InheritGeneral` (`omitempty`), but never specifies what `Status` string is returned (e.g., `"created"` vs. `"active"`), whether `ManifestETag` is populated or omitted, or that `Version` serializes as `0`.
    2. **`memory_inspect(target="inbox")` deduplication, ordering, and field omission (lines 151, 158–179):** Line 151 implies deduplication (*"checked before deduplication"*), yet §2 never specifies whether duplicate UUIDs collapse to a single `InboxStatusItem`, whether `items` preserves first-seen input order (like `ExpandMemories`), or whether `decisions` / `decisions_truncated` are omitted vs. `[]`/`false` for `pending`, `dead_letter`, and `not_found` items.
    3. **`status: "provisional"` decision shape across `'general'` vs. project workspaces (lines 80, 162–169):** Per `internal/curation/fallback.go:227-325`, `provisional` items in project workspaces have a `provisional_fallback` decision pointing to an ephemeral `provisional:<inbox_id>` `memory_id` (deleted upon replay), whereas `provisional` items in `'general'` have `action: "provisional_fallback"` with `target_memory_id: null` and `target_version: null`. Neither CUJ 3 nor §2 documents this difference, risking clients caching ephemeral `provisional` `target_memory_id`s or assuming non-null IDs.
  * **Recommendation:** Explicitly document: (a) the exact `ManageOutput` JSON values for `create_workspace` (`status`, `version: 0`, `manifest_etag`), (b) duplicate-UUID collapsing, first-seen input ordering, and `decisions`/`decisions_truncated` omission rules on `InboxStatusItem`, and (c) whether `status: "provisional"` returns `provisional_fallback` decisions (and their ephemeral/null `target_memory_id` semantics) or omits `decisions` altogether until curated.

### Finding D-7
* **Severity:** Nit
* **Affected Scope:** Technical Plan §5 (GIN Benchmark Methodology, lines 213–214)
* **Finding & Recommendation:**
  * **Flaw:** The pre-release GIN benchmark specifies seeding `raw_inbox` and `curation_decisions` and running `ANALYZE curation_decisions` with `>= 6` warm executions to exercise PostgreSQL's generic plan. Three gaps can make this benchmark artificially optimistic: (1) without also seeding matching rows in `memory_manifest` and running `ANALYZE memory_manifest`, the `EXISTS (SELECT 1 FROM memory_manifest ...)` semi-join short-circuits against an empty table; (2) PostgreSQL's 6th-execution generic plan cache threshold is **per backend connection**, so running `>= 6` pooled queries across `ServingPool`'s `28` connections may never trigger a generic plan on any connection; and (3) uniform 1-decision-per-inbox seeding misses outage-skewed items (e.g., 50+ decisions on one `inbox_id`).
  * **Recommendation:** Require seeding and `ANALYZE`ing `memory_manifest` alongside `raw_inbox`/`curation_decisions`, verifying the generic plan explicitly via `SET LOCAL plan_cache_mode = force_generic_plan` (or `>= 6` warm runs on a pinned connection), and including skewed multi-decision `inbox_id`s in the benchmark dataset.

### Finding D-8
* **Severity:** Nit
* **Affected Scope:** Technical Plan §3 (line 194) and Technical Plan §6 (Token Cost Estimates, lines 222–229)
* **Finding & Recommendation:**
  * **Flaw:** (1) Line 194 specifies rejecting *"non-empty memory-mutation fields"* (`body`, `summary_stub`, `depends_on`, etc.) on `action="create_workspace"`, which is ambiguous for pointer/slice inputs in `ManageInput` (`internal/mcpserver/server.go:129-131`) such as `body: ""` (non-nil empty `*string`) or `depends_on: []`. (2) Section 6's `~130–160` token estimate sits right at the `<= 160` ceiling with zero margin; serialized JSON Schema from `go-sdk v1.8.0` for `memory_inspect` (tool name, description, `annotations`, 3 properties + descriptions + types) plus `memory_manage` and `memory_write` updates may exceed `160` `cl100k_base` tokens unless descriptions are kept unusually terse.
  * **Recommendation:** Specify rejecting any non-nil `body`/`summary_stub` (even `""`) and `len(depends_on) > 0` on `create_workspace`, and measure the exact `tools/list` delta early in Phase 1 to confirm `<= 160` is achievable without making descriptions too terse for accurate tool selection.

---

## 2. Structural Review (`egm-structural`)

**Verdict:** PASS (0 Blockers, 0 Majors, 4 Nits). All mandatory sections of `feature-spec-standard.md`, heading hierarchy (H1 -> H2 -> H3), GFM tables, fenced code blocks, and all 12 relative/anchor links verify cleanly.

### Findings
1. **Severity:** Nit — **Affected Scope:** Technical Plan §2 (lines 162–168). Nested ```` ```sql ```` block lacks blank lines immediately before opening and after closing fence (`MD031`).
2. **Severity:** Nit — **Affected Scope:** `## Additional Resources` and `## Future Improvements` (lines 321–340). Missing 80-hyphen horizontal rule between `## Additional Resources` and `## Future Improvements` (present between all other H2 sections from Technical Plan onward).
3. **Severity:** Nit — **Affected Scope:** `## Additional Resources` (line 329). `github.com/modelcontextprotocol/go-sdk v1.8.0` is unlinked inline code while items 1–4 are Markdown links.
4. **Severity:** Nit — **Affected Scope:** `## Non-Goals` (line 45) and `## Future Improvements` (line 336). Plain-text internal section references (`Technical Plan Section 4`, `Future Improvements`, `Technical Plan Section 7`) vs. GFM anchor link at line 98.

---

## 3. Style Review (`egm-style`, lines 1–341)

Overall assessment: Dry, technical tone with no marketing hype or Blockers. **6 Majors, 8 Nits.**

### Major Findings
1. **Severity:** Major — **Affected Scope:** `## Risks & Limits` (line 241). `CALIBRATE`: *"Operators can audit/prune via admin endpoints"* is false (`internal/httpapi/handlers.go:49-68` has no `DELETE /v1/workspaces/{id}` endpoint; only `GET`, `POST`, `PATCH` exist). Also qualify *"stay well below 200"* as a target deployment assumption rather than an invariant.
2. **Severity:** Major — **Affected Scope:** Technical Plan §6 (line 226) and Alternative C (lines 266–267). `CALIBRATE`: Arithmetic mismatch—line 266 estimates two separate tools at `~155–190` vs. `~95–115` for `memory_inspect` (difference `~60–75` tokens/turn), whereas lines 226 and 267 claim `~65–85` tokens/turn savings.
3. **Severity:** Major — **Affected Scope:** Technical Plan §7 (line 233). `CALIBRATE`: Overstates schema alignment with proposed `mem1 v1.1` (`mem1-v1.1-reliability-and-mcp-skills.md:158` uses `outcome` in `("ok", "degraded", "saturated", "invalid_params", "error")` and logs `action` on `memory_manage`, without `target`, `item_count`, `"not_found"`, or `"conflict"`). Describe `logMCPCall` as *extending* the proposed v1.1 schema.
4. **Severity:** Major — **Affected Scope:** Alternative D (lines 272–273). `CALIBRATE`: Calls `memory_write` *"the auto-approved write tool"*; `internal/mcpserver/server.go:163-166` sets no auto-approval hint—rephrase to *"a write tool users/MCP hosts commonly auto-approve."*
5. **Severity:** Major — **Affected Scope:** Proposed Solution (line 27), Non-Goals (line 40), Technical Plan §2 (line 146). `DROP`: *"may be revisited later"* for MCP Resources is repeated 5 times across lines 27, 40, 146, 261, and 334; keep deferral only in Alternative B (line 261) and Future Improvements (line 334).
6. **Severity:** Major — **Affected Scope:** Technical Plan §3 — v1 Client Migration Path (line 201). `CALIBRATE`: Announces Phase 2 test updates in the main clause, then lists five already-compliant test files in the parenthetical without naming which test files actually require updates.

### Nit Findings
7. **Severity:** Nit — **Affected Scope:** Technical Plan §3 (line 194). Citation `internal/mcpserver/server.go:127,132,135` follows `reason` and `confirmation_token`, but line `127` is `Category` (change to `:125-135` or `:132,135`); replace *"fails loudly"* with *"is rejected with `-32602`"*.
8. **Severity:** Nit — **Affected Scope:** Technical Plan §2 (line 168). State the exact SQL row cap inline instead of *"a bounded row cap"*.
9. **Severity:** Nit — **Affected Scope:** `## Risks & Limits` (line 243). Change *"Agents avoid"* to *"Agents can avoid"* (client-initiated convention, not server-enforced).
10. **Severity:** Nit — **Affected Scope:** `## Non-Goals` (line 44). Rename **Reopening Proposed v1.1 Scope:** or distinguish already-merged v1.1 fixes from unmerged proposals.
11. **Severity:** Nit — **Affected Scope:** Proposed Solution (line 27) & Alternative F (line 285). Replace undefined `"coarse sentinel-anchored error_code"` on line 27 with plain English and drop repeated `"bounded"` before `1..20`.
12. **Severity:** Nit — **Affected Scope:** Problem (line 23), Goals (lines 34–36), Non-Goals (lines 43, 46), CUJ 4 (line 92). Minor precision/filler/syntax cleanup (`"was curated into a memory"`, trim 58-word Goal bullet, drop `"one 5th"`/`"explicit"`, fix line 36 zeugma, drop `"Out of scope"` inside Non-Goals, drop documentation deliverable from CUJ 4 `Then`).
13. **Severity:** Nit — **Affected Scope:** Technical Plan §2 (lines 150, 151, 169), §5 (line 213), §7 (line 233), Risks (line 244), Alternative B (line 260). Fix line 150 syntax (*"rejects ... error"*), split dense 53-word/79-word sentences, trim `"can ever"` / `"small"` / `"clear"` / `"etc."` / `"reactive blind round-trips"`.
14. **Severity:** Nit — **Affected Scope:** Cross-section repetition (lines 25, 36, 98, 137, 149, 199, 206–207, 240, 310, 318, 333). Deduplicate repeated statements of zero migrations/deps (5x), single-team slug-obscurity/RLS explanation (4x), and `ReadOnlyHint: true` advisory explanation (2x).

# Phase 3: Critic Review Report (`FeatureRange: 1..422`)

*   **Target:** [mem1-mcp-delegation-design.md](../designs/mem1-mcp-delegation-design.md) (`FeatureRange: 1..422`)
*   **Date:** 2026-11-28
*   **Reviewers:** `egm-design` (Design Critic), `egm-structural` (Structural), `egm-style` (Style)
*   **Standards:** `feature-spec-standard.md` (`egm-design`, `egm-structural`)

--------------------------------------------------------------------------------

## Part 1: Design Critic (`egm-design`)

### Finding 1 — Dead-Letter Classifier Pattern Mismatch and Semantic Errors
1.  **Severity:** Blocker
2.  **Affected Scope:** `Technical Plan §2 — Mode 2` (lines 209–225); cross-referenced against `internal/curation/interfaces.go:43-48, 715-720`, `internal/curation/compiler.go:148-284`, and `internal/curation/worker.go:389-487`.
3.  **Finding & Recommendation:**
    *   **Broken `ErrMalformedPlan` prefix match (line 213):** The table matches prefix `"malformed curator plan"`, but `internal/curation/interfaces.go:47` defines `ErrMalformedPlan = fmt.Errorf("malformed curator output: %w", ErrPlanValidation)`. Its formatted string starts with `"malformed curator output: curation plan validation failed"`, never `"malformed curator plan"`. Every malformed JSON/type-error dead letter will miss Row 1 and fall through to `validation_failed` (or collide with `depends_on` / `target_memory_id` rows) instead of `schema_mismatch`.
    *   **Inverted `field_hint` for `empty body` (line 214):** Mapping `empty body` (`interfaces.go:716`) to `field_hint: "body_too_long"` misleads callers trying to fix a dead-lettered write.
    *   **Rule precedence and unreachable `provider_error` path (lines 213, 220, 222):** In `worker.go:396-405`, non-`ErrPlanValidation` provider/HTTP/network errors trigger circuit-breaker provisional fallback and never call `MarkInboxDeadLetter`. Substring-matching `"429"` or `"timeout"` without strict evaluation precedence risks misclassifying a validation error whose message happens to contain those substrings. `CompileRawPlan` also emits `ErrMalformedPlan` strings containing `target_memory_id` (`compiler.go:187`), so evaluation order between Row 1 and Rows 3–8 must be explicit.
    *   **Recommendation:** Change Row 1 to match `"malformed curator output"`; split `empty body` into a distinct `field_hint` (e.g., `empty_body` or `body`); specify deterministic top-to-bottom precedence (`malformed curator output` first, then `curation plan validation failed` sub-rules, then defensive `provider_error`, then `unknown`); and require table-driven unit tests built directly from actual `CompileRawPlan`/`ValidatePlan` error outputs.

### Finding 2 — Hard-Purged Memory Audit Metadata Leaked on Shared `raw_inbox` Rows
1.  **Severity:** Blocker
2.  **Affected Scope:** `Technical Plan §2 — Mode 2` (lines 185–208) and `Non-Functional Requirements — Security & Privacy` (line 393); cross-referenced against `internal/storage/manifest.go:990-1019` (`HardPurgeTx`).
3.  **Finding & Recommendation:**
    *   The spec asserts that hard-purged `inbox_id`s are absent from `raw_inbox` and return `status: "not_found"` without querying `curation_decisions`, preventing exposure of purged data (lines 34, 185, 393).
    *   That invariant breaks for **shared** `raw_inbox` rows. In `internal/storage/manifest.go:991-1019`, when one `raw_inbox` row (`U_shared`) is cited by two memories (`M1`, `M2`) and `M1` is hard-purged, `HardPurgeTx` does **not** delete `U_shared` (because `M2`'s `memory_citations` still reference it); instead it rewrites `raw_inbox.content = '[PURGED]'` (leaving `status = 'curated'`) and sets `curation_decisions.rationale = '[PURGED]'` while leaving `M1`'s `curation_decisions` row (`action`, `target_memory_id = M1`, `target_version`, `created_at`) intact with `U_shared` still in `inbox_ids`.
    *   Under the proposed Query 1 + Query 2, `memory_inspect(target="inbox", inbox_ids=[U_shared])` finds `U_shared` as `'curated'` and returns the hard-purged memory `M1`'s `action`, `target_memory_id`, `target_version`, and `created_at`.
    *   **Recommendation:** Constrain Query 2 so decisions pointing to purged/deleted memories cannot be returned: `AND (cd.target_memory_id IS NULL OR EXISTS (SELECT 1 FROM memory_manifest mm WHERE mm.memory_id = cd.target_memory_id))` (filtering by `rationale <> '[PURGED]'` alone would also hide surviving sibling `M2` because `HardPurgeTx` redacts all rows matching `inbox_ids && $2`). Explicitly document the shared-inbox `HardPurgeTx` case in Section 2 and NFRs.

### Finding 3 — Unpaginated Workspace Discovery Cutoff Combined With Unbounded `create_workspace` Spam Risk
1.  **Severity:** Major
2.  **Affected Scope:** `Technical Plan §2 & §3` (lines 152–175, 250, 269–278) and `Alternatives Considered D` (lines 351–355).
3.  **Finding & Recommendation:**
    *   `memory_inspect(target="workspaces")` returns at most `limit <= 200` (default `50`, hardcoded `50` on `mem1://workspaces`) ordered alphabetically with `truncated: true`, but provides no keyset cursor (`after`) and no `prefix` filter. Any workspace beyond position 200 is permanently undiscoverable over MCP.
    *   Simultaneously, `memory_manage(action="create_workspace")` requires no `confirmation_token`, has no workspace-count ceiling, and has no rate limit. In autonomous/headless coding CLIs that auto-approve `memory_manage`, a prompt-injected or looping agent can create 200 `a-*` workspaces and permanently eclipse legitimate workspaces (`payments`, `platform`, etc.) from `memory_inspect(target="workspaces")`, while also consuming `CurationPool` connections (`6` in `serve`, `2` in `mcp-stdio`).
    *   **Recommendation:** Add an optional `after` cursor (`WHERE workspace_id > $after`, served directly by the `workspaces` PK) or `prefix` filter to `InspectInput` for `target="workspaces"`, and enforce a configurable upper bound on agent-created workspaces (e.g., `MEM1_MAX_WORKSPACES`, returning `-32022` when reached) or document and bound the abuse risk in NFRs.

### Finding 4 — Standard Compliance Gap: Maintainer Attribution in `Alternatives Considered`
1.  **Severity:** Major
2.  **Affected Scope:** `Alternatives Considered A–I` (lines 331–386).
3.  **Finding & Recommendation:**
    *   `feature-spec-standard.md:19-21` requires: *"Rejection rationales must state concrete technical or scope trade-offs and must not attribute a rejection to a maintainer without linking their issue, discussion, or PR."*
    *   Every alternative (A–I) begins with `"Rejected by author: ..."` or `"Deferred by author: ..."` with no linked issue, discussion, or PR.
    *   **Recommendation:** Remove `"Rejected by author:"` / `"Deferred by author:"` prefixes (or link the authoritative issue/PR/discussion) so each rationale rests strictly on technical and scope trade-offs.

### Finding 5 — Incomplete Wire Contracts (`memory_inspect` Inbox Envelope, `mem1://inbox/{id}`, `ManageOutput`) and Missing Parameter Cross-Validation on `create_workspace`
1.  **Severity:** Major
2.  **Affected Scope:** `Technical Plan §2 & §3` (lines 176–253, 269–278); cross-referenced against `internal/mcpserver/server.go:121-148`.
3.  **Finding & Recommendation:**
    *   **Missing `target="inbox"` top-level response schema:** Lines 228–247 define `InspectDecision` and `InspectInboxItem`, but never specify the enclosing JSON object returned by `memory_inspect(target="inbox")` or whether `mem1://inbox/{id}` (line 251) returns a bare `InspectInboxItem` or a wrapped envelope.
    *   **Unvalidated memory parameters on `create_workspace`:** Line 315 flags model confusion between `action="create"` and `action="create_workspace"`, yet line 276 only validates `WorkspaceID` and `InheritGeneral`. Passing `body`, `topic_key`, `durability`, or `target_memory_id` with `action="create_workspace"` would silently drop the memory write. Likewise, `inherit_general` is not rejected on the other 6 actions.
    *   **`ManageOutput` struct mismatch:** Line 278 references `InheritGeneral: ws.InheritGeneral` on `ManageOutput` (which does not exist in `server.go:139-148`) and changes `MemoryID` to `*uuid.UUID` (`omitempty`), while `Version int` (`json:"version"`, no `omitempty`) remains non-omitted and will serialize `"version": 0` for `create_workspace` unless explicitly specified.
    *   **Recommendation:** Define exact top-level JSON response structs for `memory_inspect` (both targets), `mem1://inbox/{id}`, and updated `ManageOutput`; reject non-empty memory-mutation fields on `action="create_workspace"` and reject non-empty `inherit_general` on all other actions with `-32602`.

### Finding 6 — `ServingPool` Performance & Isolation Gaps (GIN Benchmark Blind Spots, Resource Saturation Bypass, and `'general'` Write Lock Contention)
1.  **Severity:** Major
2.  **Affected Scope:** `Technical Plan §2, §3, §5` (lines 150, 249–264, 295–307); cross-referenced against `internal/storage/workspaces.go:68-86` and `internal/mcpserver/server.go:276-308`.
3.  **Finding & Recommendation:**
    *   **GIN benchmark blind spots (lines 297–300):** Running a single `EXPLAIN (ANALYZE, BUFFERS)` on a freshly seeded DB measures a custom plan over a 100%-cached buffer pool with an empty GIN pending list. Under `pgx` statement caching, PostgreSQL switches to a generic plan after 5 executions, and GIN defaults to `fastupdate = on` (linear scan over the pending list built by concurrent `curation_decisions` inserts). Error mapping when Query 2 hits `100 ms` `statement_timeout` (`57014`) is also unspecified.
    *   **Additive Resources bypass `MEM1_MAX_INFLIGHT` saturation guard (lines 150, 249–252):** `mem1://workspaces` and `mem1://inbox/{id}` run on `ServingPool` without specifying `IsInflightSaturated(ctx)` -> `-32053` rejection.
    *   **Unnecessary `FOR UPDATE` blocking on `'general'` writes (line 259):** Retaining unconditional `EnsureWorkspace` (`INSERT INTO workspaces ... ON CONFLICT DO NOTHING`) for `'general'` causes every `'general'` `memory_write` on `ServingPool` (`100 ms` timeout) to block behind any concurrent `LockWorkspaceTx` (`FOR UPDATE`) held by `CurateWorkspaceWorker` on `CurationPool` (`5000 ms` timeout). Plain `SELECT` is non-blocking under MVCC.
    *   **Recommendation:** Require `IsInflightSaturated(ctx)` -> `-32053` in `mem1://workspaces` and `mem1://inbox/{id}` (and document `57014` -> `-32053`); test generic plans (`>= 6` executions) alongside concurrent `curation_decisions` writes in the benchmark; check `'general'` with non-blocking `SELECT` first (calling `EnsureWorkspace` only on `pgx.ErrNoRows`) and map FK `23503` on `INSERT INTO raw_inbox` to `ErrWorkspaceNotFound`.

### Finding 7 — Replayed Provisional Decision Artifacts and Silent-Empty `memory_recall` Typo Asymmetry
1.  **Severity:** Major
2.  **Affected Scope:** `CUJ 1–3` (lines 54–82), `Technical Plan §2 & §3` (lines 186–208, 254–268); cross-referenced against `internal/curation/worker.go:803-812`, `internal/curation/fallback.go:227-326`, and `internal/retrieval/packer.go:203-210`.
3.  **Finding & Recommendation:**
    *   **Dangling `target_memory_id` after `provisional -> pending -> curated` replay:** In `fallback.go:315-324`, a project workspace fallback writes a `curation_decisions` row (`action = "provisional_fallback"`, `target_memory_id = P1`). Once `ProvisionalReplayWorker` replays the item and curation succeeds, `DeleteProvisionalManifestByInboxTx` (`worker.go:803`) deletes `P1`. Query 2 will return both the curated decision and the stale `provisional_fallback` row pointing to deleted `P1` (which fails `-32022` if passed to `memory_expand`). For `'general'` provisional fallbacks (`fallback.go:227-248`), `target_memory_id` is `NULL`.
    *   **Undocumented `memory_recall` typo asymmetry:** In `packer.go:203-210`, `memory_recall` on a mistyped slug (`"paymnts"`) silently returns `{memories: [], stubs: [], workspace_revision: 0, degraded: false}` with no warning and no `'general'` constitution rules.
    *   **Recommendation:** Filter `provisional_fallback` rows once `raw_inbox.status == 'curated'` (the `EXISTS` check against `memory_manifest` from Finding 2 also blocks deleted `P1` IDs) or explicitly document historical `provisional_fallback` entries and `NULL` `target_memory_id` for `'general'`. Document `memory_recall`'s silent-empty behavior on unknown slugs in Non-Goals/Risks.

### Finding 8 — Unstated Implementation Dependency on Unshipped Proposed v1.1 (`SKILL.md` and `mcp_call`)
1.  **Severity:** Major
2.  **Affected Scope:** `Overview` (line 11), `Technical Plan §1, §6, §7` (lines 119, 315–328), `Non-Functional Requirements` (line 395); cross-referenced against `internal/mcpserver/server.go:150-311` and `docs/designs/mem1-v1.1-reliability-and-mcp-skills.md:4`.
3.  **Finding & Recommendation:**
    *   `mem1-v1.1-reliability-and-mcp-skills.md` is still `Status: Proposed`, and neither `internal/mcpserver/skills/mem1/SKILL.md` nor `slog.Info("mcp_call", ...)` exists in `server.go` today.
    *   **Recommendation:** State explicitly under Rollout & Rollback / Section 7 whether v1.1 SEP-2640 (`SKILL.md` + `mcp_call`) is a hard prerequisite before this feature ships, or specify standalone behavior if implemented prior to v1.1.

### Finding 9 — Unquantified Worst-Case Response Token Footprint for `memory_inspect`
1.  **Severity:** Nit
2.  **Affected Scope:** `Technical Plan §2, §6` (lines 156–162, 308–320), `Non-Functional Requirements` (lines 397–399).
3.  **Finding & Recommendation:**
    *   Per-turn `tools/list` schema overhead (`~130–160` tokens) is quantified, but worst-case tool **response** size is not: `target="workspaces"` at `limit=200` can emit `~20–24 KiB` (`~5,000–7,000` tokens), and `target="inbox"` with `20` IDs × `10` decisions can emit `~25–28 KiB` (`~7,000–9,000` tokens)—3–4x the `<= 2,000`-token budget on `memory_recall` and `memory_expand`.
    *   **Recommendation:** Document the worst-case serialized payload/token ceiling of both `memory_inspect` modes under Performance & Latency.

### Finding 10 — Redundant `workspaces` Lookup in `InsertInboxAndEnqueueTx` and Transport-Layer Error Formatting Boundary
1.  **Severity:** Nit
2.  **Affected Scope:** `Technical Plan §3` (lines 256–266); cross-referenced against `internal/storage/inbox.go:87-137` and `internal/mcpserver/server.go:179-188, 654-670`.
3.  **Finding & Recommendation:**
    *   `inbox.go:135` already runs `SELECT manifest_revision FROM workspaces WHERE workspace_id = $1` before commit; specify whether the pre-insert lookup replaces line 135.
    *   `mapServiceErr(err)` (`server.go:654`) does not take `in.WorkspaceID`; specify that the `memory_write` handler formats the MCP guidance message using `in.WorkspaceID` (or uses a typed error struct) when `errors.Is(err, storage.ErrWorkspaceNotFound)`.

--------------------------------------------------------------------------------

## Part 2: Structural Validator (`egm-structural`)

### Finding 1
*   **Severity:** Blocker
*   **Affected Scope:** `## Alternatives Considered` — `### Alternative A` through `### Alternative I` (lines 337, 343, 349, 355, 361, 367, 373, 379, 385)
*   **Discrepancy Description & Rationale:** Every `**Reason for Rejection:**` entry begins with `"Rejected by author:"` or `"Deferred by author:"` without linking an issue, discussion, or PR. `feature-spec-standard.md` (`The Alternatives Rule`, lines 19–21) forbids attributing a rejection to a maintainer without linking their issue, discussion, or PR. Remove `"Rejected by author:"` / `"Deferred by author:"` so each rationale stands strictly on its technical/scope trade-off (or attach a verifiable issue/discussion/PR link).

### Finding 2
*   **Severity:** Major
*   **Affected Scope:** `### Additional Resources` (line 406) and `### Future Improvements` (line 414) following `## Non-Functional Requirements` (line 389) and horizontal rule (line 404)
*   **Discrepancy Description & Rationale:** Header hierarchy violation. Lines 406 and 414 use H3 (`###`) immediately after a top-level thematic break (`---`, line 404) with no enclosing H2 heading, structurally nesting both sections under `## Non-Functional Requirements`. Promote both headings to H2 (`## Additional Resources`, `## Future Improvements`) or introduce an enclosing H2 parent section.

### Finding 3
*   **Severity:** Major
*   **Affected Scope:** Document structure — missing dedicated `## Risks & Mitigations` (or `## Risks & Limits`) section (risk content dispersed across lines 289–320 and 389–403)
*   **Discrepancy Description & Rationale:** `feature-spec-standard.md` defines `## Risks & Limits` (lines 23–27) and lists `**Risks & Mitigations**` as a required specification area (lines 38–39). Constraints, failure modes, and mitigations are split across Technical Plan subsections `### 4`–`### 6` and `## Non-Functional Requirements`, and several risks (e.g., `create` vs. `create_workspace` confusion at line 315; tight-loop polling at line 326) are not consolidated in NFRs. Add an explicit `## Risks & Mitigations` (or `## Risks & Limits`) H2 section.

### Finding 4
*   **Severity:** Nit
*   **Affected Scope:** `## Technical Plan (Architecture)` — `### 2` and `### 3` (lines 152–160, 165–172, 178–184, 186–208, 227–228, 260–264, 270–274)
*   **Discrepancy Description & Rationale:** Seven fenced code blocks nested inside list items omit surrounding blank lines (violating markdownlint `MD031`, inconsistent with the diagram fence at lines 100–141).

### Finding 5
*   **Severity:** Nit
*   **Affected Scope:** Cross-reference and link formatting — `## Technical Plan (Architecture)` (lines 96, 161, 257, 319)
*   **Discrepancy Description & Rationale:** Line 257 cites `docs/designs/mem1-v1-design.md` as plain code instead of a relative Markdown link; lines 96 and 161 cite internal sections without Markdown anchors; line 319 cites bare `mcp_test.go` without its repo-relative path `internal/mcpserver/mcp_test.go`.

### Finding 6
*   **Severity:** Nit
*   **Affected Scope:** `## Open Questions` (lines 48–50)
*   **Discrepancy Description & Rationale:** Line 50 references `"All three architectural questions"` without naming them or linking to `[mem1 MCP Delegation Surface — Context Notes](./mem1-mcp-delegation-notes.md)`.

**Verified Passing Checks (`egm-structural`):** Heading sequence lines 1–403 valid (`H1 -> H2 -> H3`); all 7 relative Markdown links resolve; both GFM tables valid; all 8 code fences properly closed with language tags.

--------------------------------------------------------------------------------

## Part 3: Style Copy Editor (`egm-style`)

### Finding 1
*   **Severity:** Major
*   **Affected Scope:** `Overview` (line 11), `Goals` (line 36), `Non-Goals` (lines 40, 43), `Technical Plan §5` (line 303), `Technical Plan §7` (lines 323, 327), `Alternative I` (lines 384–385)
*   **Style Rationale:** **Uncalibrated Claim (`CALIBRATE`).** Line 11 states that *proposed* `mem1 v1.1` "already delivers" `skill://mem1/SKILL.md` and `mcp_call` `slog` telemetry, which do not exist in the codebase yet. Calibrate to distinguish shipped v1 behavior from proposed v1.1 dependencies.

### Finding 2
*   **Severity:** Major
*   **Affected Scope:** `Goals` (line 35), `Technical Plan §6` (lines 310, 314–319), `Non-Functional Requirements` (line 399)
*   **Style Rationale:** **Uncalibrated Claim (`CALIBRATE`).** Line 35 promises to "quantify exact per-turn `cl100k_base` input-token overhead" and line 310 begins "Measured against...", yet line 310 calls the numbers an "estimate", lines 314–319 give tilde ranges (`~130–160`), and NFR line 399 sets a vague range rather than a concrete upper bound (`<= 160`). Label consistently as estimates until measured (or replace with measured integers) and state a concrete upper bound in NFRs.

### Finding 3
*   **Severity:** Major
*   **Affected Scope:** `Overview` (line 18), `The Problem` (line 24), `Alternative B` (line 342)
*   **Style Rationale:** **Uncalibrated Claim & Hyperbole (`CALIBRATE`).** Claims that alternatives "provably fail across real MCP clients", adding tools unconditionally "lowers model tool-selection accuracy", and MCP Resources "fail on many AI clients" lack proof or a tested client matrix. Drop "provably" and "real", name concrete client constraints, and frame tool-selection degradation as a documented risk.

### Finding 4
*   **Severity:** Major
*   **Affected Scope:** `Technical Plan §5` (line 300)
*   **Style Rationale:** **Uncalibrated Claim (`CALIBRATE`).** Bounding single-query latency to `p95 <= 30 ms` does not by itself "ensure `memory_recall` stays `p95 <= 100 ms`" under polling contention (acknowledged at lines 302–306). Narrow to per-query timeout headroom and independent `TestRecallLatencySLO` verification.

### Finding 5
*   **Severity:** Major
*   **Affected Scope:** `CUJ 3` (line 79), `Technical Plan §2` (lines 209, 222)
*   **Style Rationale:** **Uncalibrated / Imprecise Specification (`CALIBRATE`).** Line 79 parenthetical `(noting provisional fallback pending replay)` implies a wire note field absent from `InspectInboxItem` (lines 236–246). Line 209 states the classifier matches errors from `CompileRawPlan`/`ValidatePlan`, but row 10 (line 222) lists provider/HTTP errors.

### Finding 6
*   **Severity:** Major
*   **Affected Scope:** `The Problem` (line 25), `Goals` (line 33), `Non-Goals` (line 44), `Technical Plan §4` (line 293), `NFRs` (line 394), `Future Improvements` (line 416)
*   **Style Rationale:** **Defensive Caveats & Redundancy (`RELOCATE` / `DROP`).** The multi-tenant v2 `tenant_id`/RLS warning is repeated six times despite multi-tenant hosting being out of scope. Keep single-team operator guidance once in Section 4 / NFRs, retain the v2 prerequisite once in Section 4 or Future Improvements, and `DROP` duplicates from lines 25, 33, and 394.

### Finding 7
*   **Severity:** Major
*   **Affected Scope:** `The Problem — Proposed Solution` (line 27), `Alternative F` (lines 363–367)
*   **Style Rationale:** **Bloated / Overloaded Sentences.** Line 27 packs the entire Proposed Solution into a 94-word sentence with four parentheticals; split into 3–4 sentences. Lines 363–367 bundle three orthogonal choices into one 60-word `Cons` sentence and mention "coarse error codes alone" absent from Alternative F's title and `Pros`.

### Finding 8
*   **Severity:** Nit
*   **Affected Scope:** Lines 27, 32, 69, 104, 149, 267, 381–385, 392–398, 417
*   **Style Rationale:** **Defensive Caveat & Cross-Section Redundancy (`DROP` duplicates).** `ReadOnlyHint` advisory caveat repeated 4 times; PostgreSQL FK detail repeated 3 times (and line 32 imprecisely says "preserving the PostgreSQL foreign key", while line 69 puts internal DDL in a user-journey `Then:`); `Alternative I` repeats `Non-Goals` bullets 1–3; `Future Improvements` bullet 2 repeats Section 5 Condition 2.

### Finding 9
*   **Severity:** Nit
*   **Affected Scope:** Lines 50, 96, 297, 302, 337–385
*   **Style Rationale:** **Process Narration & Dangling Review Labels.** Rename `Condition 1`/`Condition 2` to direct technical headings; drop drafting-history narration ("All three architectural questions...", "Two author-floated extensions..."); remove repetitive `Rejected by author:` / `Deferred by author:` prefixes.

### Finding 10
*   **Severity:** Nit
*   **Affected Scope:** Multiple lines across `Overview`–`NFRs`
*   **Style Rationale:** **Jargon, Colloquialisms, Promotional Adjectives, and Decorative Adverbs.** Replace `fly blind`, `net-new`, `Re-Litigating`, `junk workspaces`/`junk rows`, `Migration Story`, `specced`; cut repeated `deliberate`/`deliberately` (6x, including `deliberately fail`), `genuinely new`, `brand-new`, `physically removed`, `strict`/`strictly`, `impossible`, and `actually degrades`.

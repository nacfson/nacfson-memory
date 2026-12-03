# Phase 5: Implementation Readiness Report (Final Full Goldfish Review)

**Target Document:** [`docs/designs/mem1-mcp-delegation-design.md`](../designs/mem1-mcp-delegation-design.md) (`DetailedRange`, lines 342–567)
**Standard:** `implementation-plan-standard.md`
**Reviewers:** `egm-implementation-readiness` + `egm-codebase-details` + `egm-style` (fresh read-only Goldfish subagents)
**Summary:** **1 Blocker** (Codebase Details), 14 Majors (5 Impl Readiness, 5 Codebase Details, 4 Style — several overlapping across reviewers, consolidated in the final verdict), 10 Nits (2 Impl Readiness, 3 Codebase Details, 5 Style)

---

## 1. Implementation Readiness Review (`egm-implementation-readiness`)

**Verdict:** Needs Revision (0 Blockers, 5 Majors, 2 Nits). The phased file allowlist, storage sentinel/SQL structure, and test coverage targets are well-scoped, but five concrete gaps force the implementer to make independent wire-contract, transaction, semantics, or benchmark decisions.

### Finding IR-1
* **Severity:** Major
* **Affected Scope:** Phase 4, Item 11 (`internal/mcpserver/server.go:139-148`); design doc lines 196 and 513.
* **Finding & Guidance:** `ManageOutput` in `internal/mcpserver/server.go:139-148` defines `Status string` with `json:"status"` (no `omitempty`, always serialized) and `ManifestETag string` with `json:"manifest_etag,omitempty"`, while `storage.Workspace` has no `Status` field. Neither Section 3 (line 196) nor Phase 4 Item 11 (line 513) specifies what value `case "create_workspace":` must populate for `ManageOutput.Status` (e.g., `"created"` vs. `"active"` vs. `""`) or whether `ManifestETag` is left empty/omitted or computed via `storage.ComputeMetadataETag`. Document the exact `ManageOutput` struct literal returned on `create_workspace` (e.g., `ManageOutput{WorkspaceID: ws.WorkspaceID, Status: "created", InheritGeneral: ws.InheritGeneral}`, with `MemoryID: nil` and `ManifestETag: ""`) and assert those exact fields in `server_test.go` and `mcp_test.go`.

### Finding IR-2
* **Severity:** Major
* **Affected Scope:** Phase 4, Item 13 (`internal/mcpserver/server_test.go`); design doc lines 222–229, 316, and 524.
* **Finding & Guidance:** Item 13 requires `server_test.go` to assert that `curation.CountTokens` on `json.Marshal(listRes.Tools)` stays `<= 160` tokens above "the recorded 4-tool baseline integer", but no baseline integer is recorded anywhere in the document or repository. Because Item 13 is sequenced *after* Item 11 edits `internal/mcpserver/server.go` from 4 tools to 5 tools, a fresh implementer following the plan sequentially cannot obtain that baseline without temporarily reverting `server.go`. Either record the exact pre-measured 4-tool `curation.CountTokens` integer directly in the plan, or add an explicit pre-edit measurement step before Item 11.

### Finding IR-3
* **Severity:** Major
* **Affected Scope:** Phase 1, Item 2 (`internal/storage/workspaces.go:152-195`) and Phase 3, Item 9 (`internal/service/memory_service.go:871-900`); design doc lines 149, 154, 310, 449, and 494.
* **Finding & Guidance:** Sections 2 and NFRs (lines 149, 154, 310) mandate that `memory_inspect(target="workspaces")` enforces server-side read-only safety via a `BEGIN READ ONLY` PostgreSQL transaction on `ServingPool`. However, Phase 1 Item 2 defines `storage.ListWorkspaceRefs(ctx, db DBTX, limit)` (which accepts a `DBTX` and starts no transaction), and Phase 3 Item 9 only specifies "`pgBackend` implementations running on `ServingPool`". Following the existing `pgBackend.ListWorkspaces` pattern (`memory_service.go:898-900`) would pass `p.store.ServingPool` directly (autocommit, not `BEGIN READ ONLY`). Explicitly instruct `pgBackend.ListWorkspaceRefs` in Phase 3 Item 9 to open `p.store.ServingPool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})`, invoke `storage.ListWorkspaceRefs(ctx, tx, limit)`, and commit (matching `GetConstitutionBundle` at `memory_service.go:871-896`), or provide a `(s *Store) ListWorkspaceRefsTx` wrapper in Phase 1.

### Finding IR-4
* **Severity:** Major
* **Affected Scope:** Phase 3, Items 9–10 (`internal/service/memory_service.go`, `internal/service/memory_service_test.go`) and Phase 4, Item 11 (`internal/mcpserver/server.go`); design doc lines 151, 494, 499, and 511.
* **Finding & Guidance:** Both `service.InspectInbox` (line 494) and `mcpserver` (line 511) validate `len(inboxIDs) > MaxInspectInboxIDs` "before deduplication", and line 499 tests "duplicate order preservation", but the plan does not specify the response cardinality for a valid request containing duplicates (e.g., `[U1, U2, U1]`): whether `InspectInboxResult.Items` returns 2 deduplicated items in first-seen order (`[U1, U2]`) or 3 items mirroring the raw input (`[U1, U2, U1]`), nor which layer owns deduplication. State the exact rule unambiguously (e.g., `mcpserver` passes the raw parsed `[]uuid.UUID` to `svc.InspectInbox`; `svc.InspectInbox` checks `1 <= len(inboxIDs) <= MaxInspectInboxIDs` and `uuid.Nil`, deduplicates to first-seen order before querying `s.be.InspectInbox`, and emits one `InboxStatusItem` per unique ID in first-seen order).

### Finding IR-5
* **Severity:** Major
* **Affected Scope:** Phase 5, Item 15 (`tests/load/concurrency_test.go:796-924`); design doc lines 213, 540, and 563.
* **Finding & Guidance:** `TestInspectInboxGINLatencyCeiling` leaves three concrete benchmark mechanics underspecified:
  1. **Generic-plan `EXPLAIN` execution:** Running `InspectInboxTx` `>= 6` times caches a generic plan for `SELECT ...` on pool connections, whereas a separate `EXPLAIN (ANALYZE, BUFFERS) SELECT ...` prepares a distinct SQL statement on execution #1 (custom plan). Specify using `SET LOCAL plan_cache_mode = force_generic_plan` inside a `BEGIN READ ONLY` tx (or executing `EXPLAIN` `>= 6` times on a single pinned prepared connection) to verify the generic plan actually uses `Bitmap Index Scan on idx_curation_decisions_inbox_gin`.
  2. **Seeded `target_memory_id` validity:** To exercise the `EXISTS (SELECT 1 FROM memory_manifest ...)` guard and satisfy "asserting non-empty `Decisions`", specify that the `10,000` (or `MEM1_GIN_BENCH_ROWS`) `curation_decisions` rows reference valid `memory_id`s seeded in the 10 recall workspaces (not random UUIDs filtered out by `EXISTS`, nor `NULL`).
  3. **Workload parameters and `make loadtest` alignment:** Specify the concurrent recall goroutine count and measured `InspectInboxTx` sample count per batch size (`1`, `10`, `20`), and align line 213's "(routine `make loadtest` tier)" wording with `Makefile:24-25` and line 563 (where `Makefile` is unmodified and `TestInspectInboxGINLatencyCeiling` runs via a separate `go test` command).

### Finding IR-6
* **Severity:** Nit
* **Affected Scope:** Cross-layer signatures & Phase 3, Item 9 (`internal/service/memory_service.go`); design doc lines 387–418, 494, and 509.
* **Finding & Guidance:** The Go signatures block (lines 387–418) defines `service.backend`'s two new methods but omits the exported `*MemoryService` method signatures (`func (s *MemoryService) ListWorkspaceRefs(ctx context.Context, limit int) (WorkspaceCatalogResult, error)` and `func (s *MemoryService) InspectInbox(ctx context.Context, inboxIDs []uuid.UUID) (InspectInboxResult, error)`) and the corresponding `mcpserver.Service` method lines. Adding them explicitly eliminates signature cross-referencing between `service`, `mcpserver`, and `internal/httpapi/api_test.go`.

### Finding IR-7
* **Severity:** Nit
* **Affected Scope:** Phase 4, Item 11 (`internal/mcpserver/server.go:333,654-670`); design doc lines 233 and 510–512.
* **Finding & Guidance:**
  1. Line 512 directs ordering `storage.ErrWorkspaceNotFound` before `storage.ErrNotFound` in `mapServiceErr`, but `ErrWorkspaceNotFound` wraps `ErrNotFound` (which already returns `-32022` with `err.Error()`) and `memory_write` already intercepts `ErrWorkspaceNotFound` directly with `in.WorkspaceID`. Specify the distinct fallback message expected from `mapServiceErr` (if any) or drop the redundant branch.
  2. Line 510 leaves `logMCPCall(logger *slog.Logger, ...)`'s exact signature, passing `logger` into `handleManage` (`server.go:333`), and attribute values for `target="inbox"` (`truncated` = any `DecisionsTruncated` vs. `false`) and `action="create_workspace"` (`target` = `"create_workspace"` vs. `""`, `item_count` = `1` vs. `0`) unspecified. Documenting these concrete field values ensures consistency with v1.1's `mcp_call` schema.

---

## 2. Codebase Details Audit (`egm-codebase-details`)

### Finding CD-1
1. **Severity:** Blocker
2. **Affected Scope:** `docs/designs/mem1-mcp-delegation-design.md:213,538-541,563`; `Makefile:24-25` (`loadtest` target)
3. **Discrepancy Description & Rationale:** **Contradicts the Code (`Makefile:24-25`).** Line 213 describes the 10,000-row seed as the `(routine make loadtest tier)`, and Phase 5 Item 15 (line 541) justifies the default seed size as avoiding "breaking `make loadtest` via `TRUNCATE` or excessive default seed times." In `Makefile:24-25`, `make loadtest` hardcodes explicit `-run` filters:
   ```makefile
   loadtest:
   	go test -v -tags="integration load" -race -timeout 5m -run TestConcurrencyAndChaos ./tests/load/... && go test -v -tags="integration load" -timeout 3m -run TestRecallLatencySLO ./tests/load/...
   ```
   `make loadtest` does **not** run `TestInspectInboxGINLatencyCeiling`, and `Makefile` is omitted from the Phase 5 Target Files allowlist. Either add `Makefile` (**Modify**) to Phase 5 to invoke `TestInspectInboxGINLatencyCeiling` in `make loadtest`, or remove the inaccurate claim in lines 213 and 541 that `make loadtest` executes this test.

### Finding CD-2
1. **Severity:** Major
2. **Affected Scope:** `docs/designs/mem1-mcp-delegation-design.md:162-168,452-457`; `internal/storage/inbox.go` (`InspectInboxTx`); `internal/curation/fallback.go:238-243` (`CommitProvisionalFallbackTx`)
3. **Discrepancy Description & Rationale:** **Missing Logic Detail / SQL Cross-ID Starvation & `'general'` `provisional_fallback` Budget Erosion.** Phase 1 Item 3 (line 456) specifies Query 2 with a single global `LIMIT $2` (`$2 = len(activeIDs) * (maxDecisionsPerID + 1)`) ordered globally by `cd.created_at DESC, cd.decision_id DESC` across the entire `activeIDs` batch, followed by filtering `action == "provisional_fallback"` in Go when `raw_inbox.status == "curated"`:
   * **Cross-ID starvation:** If a multi-ID batch contains one `inbox_id` (`U1`) with `> maxDecisionsPerID + 1` recent decisions and another (`U2`) with older decisions, `ORDER BY cd.created_at DESC, cd.decision_id DESC LIMIT $2` can fill the entire limit with `U1`'s rows and return **zero** rows for `U2`. `InspectInboxTx` will silently report `U2` as `status: "curated"` with empty `Decisions` and `DecisionsTruncated: false`.
   * **`'general'` `provisional_fallback` erosion:** In `internal/curation/fallback.go:238-243`, `'general'` provisional fallbacks write `curation_decisions` rows with `action = 'provisional_fallback'` and `target_memory_id = NULL`. Because `target_memory_id IS NULL`, the `EXISTS (SELECT 1 FROM memory_manifest ...)` guard lets those rows pass Query 2; they consume slots in `LIMIT $2` before Go discards them for `curated` items, which can drop real decisions or misreport `DecisionsTruncated` even on a single-ID lookup.
   * **Required plan fix:** Bound results *per `inbox_id`* in SQL (e.g., `FROM unnest($1::uuid[], $2::text[]) AS req(inbox_id, inbox_status) CROSS JOIN LATERAL (SELECT ... FROM curation_decisions cd WHERE cd.inbox_ids @> ARRAY[req.inbox_id] AND (req.inbox_status <> 'curated' OR cd.action <> 'provisional_fallback') AND (cd.target_memory_id IS NULL OR EXISTS (SELECT 1 FROM memory_manifest mm WHERE mm.memory_id = cd.target_memory_id)) ORDER BY cd.created_at DESC, cd.decision_id DESC LIMIT $3) cd` with `$3 = maxDecisionsPerID + 1`, using the same `idx_curation_decisions_inbox_gin` GIN index) and align Phase 5's `EXPLAIN (ANALYZE, BUFFERS)` check to that exact SQL shape.

### Finding CD-3
1. **Severity:** Major
2. **Affected Scope:** `docs/designs/mem1-mcp-delegation-design.md:149,154,310,362,449,494`; `internal/service/memory_service.go:871-900` (`pgBackend.GetConstitutionBundle`, `pgBackend.ListWorkspaces`)
3. **Discrepancy Description & Rationale:** **Missing Logic Detail (Read-Only Transaction Enforcement Gap).** Sections 2 and NFR (lines 149, 154, 310) mandate that `memory_inspect(target="workspaces")` enforces read-only safety server-side via a `BEGIN READ ONLY` transaction on `ServingPool`. However, `storage.ListWorkspaceRefs(ctx context.Context, db DBTX, limit int)` (line 362) takes a `DBTX` and does not start a transaction itself (unlike `(*Store).InspectInboxTx`), and Phase 3 Item 9 (line 494) only specifies "`pgBackend` implementations running on `ServingPool`." Because existing `pgBackend.ListWorkspaces` (`internal/service/memory_service.go:898-900`) passes the pool directly (`storage.ListWorkspaces(ctx, p.store.CurationPool)`) without opening a transaction, an implementer following line 494 will likely pass `p.store.ServingPool` directly and violate the `BEGIN READ ONLY` invariant. Explicitly specify in Phase 3 Item 9 that `pgBackend.ListWorkspaceRefs` must open `p.store.ServingPool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})`, invoke `storage.ListWorkspaceRefs(ctx, tx, limit)`, and commit (mirroring `pgBackend.GetConstitutionBundle` at `internal/service/memory_service.go:871-896`).

### Finding CD-4
1. **Severity:** Major
2. **Affected Scope:** `docs/designs/mem1-mcp-delegation-design.md:192-196,513`; `internal/mcpserver/server.go:139-148,333-568` (`ManageOutput`, `handleManage`)
3. **Discrepancy Description & Rationale:** **Zero-Decision Rule Violation (Unspecified `ManageOutput` Fields for `action="create_workspace"`).** `ManageOutput` (`internal/mcpserver/server.go:139-148`) contains non-`omitempty` fields `Version int` (`json:"version"`) and `Status string` (`json:"status"`), plus `omitempty` fields `WorkspaceID`, `InheritGeneral`, and `ManifestETag`. While line 196 and line 513 specify `MemoryID` (`*uuid.UUID`, `omitempty`, omitted on `create_workspace`), `InheritGeneral`, and retaining `Version int` (`0` on `create_workspace`), the plan never specifies:
   * What value `ManageOutput.Status` must hold for `action="create_workspace"` (e.g., `"created"` vs. `"active"` vs. `""`).
   * Whether `ManageOutput.ManifestETag` is omitted (`""`) or computed via `storage.ComputeMetadataETag`.
   Pre-specify the exact `ManageOutput` struct literal returned by `case "create_workspace":` in `handleManage`.

### Finding CD-5
1. **Severity:** Major
2. **Affected Scope:** `docs/designs/mem1-mcp-delegation-design.md:151,494,499,511`; `internal/service/memory_service.go` (`InspectInbox`)
3. **Discrepancy Description & Rationale:** **Zero-Decision Rule Violation (Ambiguous Duplicate `inbox_ids` Output Cardinality).** Lines 494 and 499 state that `InspectInbox` validates `1 <= len(inboxIDs) <= MaxInspectInboxIDs` before deduplication, performs deduplication, and preserves request order ("duplicate order preservation"), but never state whether duplicate UUIDs in the input (e.g., `[U1, U2, U1]`) produce deduplicated output items in first-seen order (`[U1, U2]`, `len == 2`) or one output item per input slot (`[U1, U2, U1]`, `len == 3`, deduplicated only for the SQL query). This directly affects `service.InspectInbox`, `logMCPCall`'s `item_count`, and unit tests in `memory_service_test.go` and `server_test.go`. Pre-determine the exact behavior.

### Finding CD-6
1. **Severity:** Major
2. **Affected Scope:** `docs/designs/mem1-mcp-delegation-design.md:213,540`; `tests/load/concurrency_test.go:259-260` (`openLoadStore`)
3. **Discrepancy Description & Rationale:** **Undocumented PostgreSQL 17 Mechanics in `TestInspectInboxGINLatencyCeiling`.** Phase 5 Item 15 (line 540) requires "running `>= 6` warm calls to trigger PostgreSQL's generic plan, verifying `EXPLAIN (ANALYZE, BUFFERS)` uses `Bitmap Index Scan on idx_curation_decisions_inbox_gin`, asserting non-empty `Decisions` on returned items":
   * `openLoadStore` (`tests/load/concurrency_test.go:259-260`) sets `MEM1_SERVING_MAX_CONNS=32`. Issuing `>= 6` calls through `ServingPool` can distribute across pooled connections and fail to hit PostgreSQL's 6th-execution generic-plan threshold on one backend session. Moreover, an ad-hoc `EXPLAIN (ANALYZE, BUFFERS) SELECT ...` always plans a custom plan unless executed via `PREPARE` + `>= 6` `EXECUTE` calls on a single dedicated `*pgx.Conn` (or with `SET LOCAL plan_cache_mode = force_generic_plan`).
   * Because Query 2 filters `cd.target_memory_id IS NULL OR EXISTS (SELECT 1 FROM memory_manifest mm WHERE mm.memory_id = cd.target_memory_id)`, seeded `curation_decisions` rows in `TestInspectInboxGINLatencyCeiling` must reference real seeded `memory_manifest.memory_id` values (or `NULL` for `noop`), or the non-empty `Decisions` assertion will fail. Specify both details explicitly in Phase 5 Item 15.

### Finding CD-7
1. **Severity:** Nit
2. **Affected Scope:** `docs/designs/mem1-mcp-delegation-design.md:512`; `internal/mcpserver/server.go:654-670` (`mapServiceErr`)
3. **Discrepancy Description & Rationale:** **Unspecified `mapServiceErr` Branch Behavior.** Line 512 directs intercepting `errors.Is(err, storage.ErrWorkspaceNotFound)` in the `memory_write` handler (where `in.WorkspaceID` is in scope) **and** ordering `storage.ErrWorkspaceNotFound` before `storage.ErrNotFound` in `mapServiceErr`. In `internal/mcpserver/server.go:658-662`, `storage.ErrNotFound` already maps to `codeUnprocessable` (`-32022`) with `err.Error()`, and `ErrWorkspaceNotFound` wraps `ErrNotFound`. Ordering it before `ErrNotFound` only changes behavior if `mapServiceErr` gives `ErrWorkspaceNotFound` its own `case` branch with a distinct fallback message (which line 512 omits). Clarify the intended fallback message or drop the redundant ordering requirement.

### Finding CD-8
1. **Severity:** Nit
2. **Affected Scope:** `docs/designs/mem1-mcp-delegation-design.md:175,489`; `internal/curation/interfaces.go:664,688,724,773,777` (`ValidatePlan`)
3. **Discrepancy Description & Rationale:** **Undocumented Edge Case in `ClassifyDeadLetterError` Rule 2.** Matching bare `"constitution"` in any lowercased `ErrPlanValidation` error string can misclassify non-policy errors whose `topic_key` contains `"constitution"` (e.g., `duplicate create topic_key "constitution-notes" in batch` at `interfaces.go:724`, or `topic_key "constitution-draft" collides with active memory ...` at `interfaces.go:773,777`) as `policy_violation` instead of `validation_failed`. In `internal/curation/interfaces.go`, the two actual constitution policy errors are `"cannot write constitution durability"` (line 664) and `"cannot modify constitution memory"` (line 688). Matching `"cannot write constitution"` and `"cannot modify constitution"` avoids false positives.

### Finding CD-9
1. **Severity:** Nit
2. **Affected Scope:** `docs/designs/mem1-mcp-delegation-design.md:194,513,524`; `internal/mcpserver/server.go:122-136` (`ManageInput`)
3. **Discrepancy Description & Rationale:** **Minor Zero-Decision Gaps in Phase 4.**
   * Line 524 instructs `internal/mcpserver/server_test.go` to assert `curation.CountTokens` on `json.Marshal(listRes.Tools)` stays `<= 160` tokens above "the recorded 4-tool baseline integer," but does not record the baseline integer in the document (or instruct capturing it before editing `server.go`).
   * In `ManageInput` (`internal/mcpserver/server.go:129-131`), `SummaryStub *string`, `Body *string`, and `DependsOn []ManageEdgeInput` are pointer/slice types. Clarify whether `action="create_workspace"` rejects any non-nil pointer/slice (even `""` / `[]`) or only non-empty values (`in.Body != nil && strings.TrimSpace(*in.Body) != ""`, `len(in.DependsOn) > 0`).

### Verified Accurate (Codebase Audit)
* **Caller & test-fixture audit for strict `InsertInboxAndEnqueueTx`:** Verified across `eval/runner.go:737`, `internal/httpapi/api_integration_test.go:87`, `internal/service/memory_service_integration_test.go:46`, `internal/mcpserver/mcp_test.go:188`, `tests/load/concurrency_test.go:452` (all already pre-create project workspaces), and confirmed the exact failing fixtures are `internal/storage/integration_test.go:288`, `internal/curation/worker_integration_test.go:98,200,276`, and `internal/curation/usage_integration_test.go:90,95`.
* **HTTP `/v1/*` and `mcpserver.Service` mock impact:** Verified `internal/httpapi/handlers.go` never invokes `IngestWrite`, `internal/httpapi/api_test.go:53` already defines `CreateWorkspace` on `fakeService` (needing only `ListWorkspaceRefs` and `InspectInbox`), and `internal/mcpserver/mcp_test.go` does not read `ManageOutput.MemoryID` as a value type.
* **Line references & existing symbols:** Verified `internal/storage/pool.go:82`, `internal/curation/openai_curator.go:101`, `internal/curation/worker.go:512-524`, `internal/storage/inbox.go:87,135`, `internal/storage/jobs.go:52` (`isForeignKeyViolation`), `internal/mcpserver/server.go:127,132,135,557,615`, `internal/config/config.go:146-149`, and `migrations/0001_init.up.sql` indexes/constraints (`idx_curation_decisions_inbox_gin`, `raw_inbox.workspace_id` FK).

---

## 3. Style Review (`egm-style`, lines 342–567)

### Major Findings
1. **Severity:** Major — **Affected Scope:** Phase 3 (line 489) and Phase 4 (lines 531–532). Terminology collision on `"sentinel"`: used for Go error sentinels (`ErrWorkspaceNotFound`, `ErrMalformedPlan`, `ErrPlanValidation`) and also for canary leak-detection test payloads ("sentinel strings", "sentinel content"). Rename leak-test strings to `"canary strings"` / `"canary payloads"`.
2. **Severity:** Major — **Affected Scope:** Phase 4 (line 524). `CALIBRATE`: References `"the recorded 4-tool baseline integer"`, which is not recorded in the document or codebase. Record the measured baseline or instruct capturing it before editing `server.go`.
3. **Severity:** Major — **Affected Scope:** Phase 5 (line 541). `CALIBRATE`: Claims avoiding `"breaking make loadtest via TRUNCATE or excessive default seed times"`, but `Makefile:25` only runs `TestConcurrencyAndChaos` and `TestRecallLatencySLO`.
4. **Severity:** Major — **Affected Scope:** Phase 4 (lines 511, 513, 531) and Phase 5 (line 540). Four 101–147 word run-on sentences compress 6–10 requirements each; break into discrete sentences or sub-bullets.

### Nit Findings
5. **Severity:** Nit — **Affected Scope:** Detailed Implementation Plan (line 344). Duplicates line 201's already-compliant test list and inaccurately says `"via CreateWorkspace"` (`api_integration_test.go` uses `POST /v1/workspaces`).
6. **Severity:** Nit — **Affected Scope:** Phase 4 (line 511) and Phase 5 (line 545). Drop redundant `"sole MCP surface / no new MCP resources"` disclaimers.
7. **Severity:** Nit — **Affected Scope:** Phase 3 (line 490). Narrow `"drift is caught immediately by curation unit tests"` to covered `CompileRawPlan`/`ValidatePlan` paths.
8. **Severity:** Nit — **Affected Scope:** Phase 2 (lines 470–471). Replace `"as defense-in-depth"` with the concrete race guarded (concurrent workspace removal between `SELECT` and `INSERT`), and narrow `"per write"` to `"per steady-state write"`.
9. **Severity:** Nit — **Affected Scope:** Lines 346, 350, 444, 456, 481. Trim filler/jargon (`"compiles cleanly"`, `"mirror DTO proliferation"`, `"etc."`, define `activeIDs` before use, `"green"` -> `"passing"`).

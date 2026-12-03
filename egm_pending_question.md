# EGM Resolve — Pending Author-Choice Questions (2 Decisions)

## Context

All eight blocking defects (B1–B8) plus supporting non-blocking fixes have been applied to `/home/nacfson/Projects/nacfson-memory/docs/designs/mem1-mcp-delegation-design.md` (resolution log in `/home/nacfson/Projects/nacfson-memory/docs/reviews/mcp-delegation-resolve-report.md`).

Two Zoom Out simplification recommendations surfaced during review alter earlier author gate choices and require explicit author selection before finalizing the resolved design. Neither option is ranked or marked as a default.

---

## Question 1: Dead-Letter Wire Schema on `memory_inspect(target="inbox")`

Should `memory_inspect(target="inbox")` keep the corrected `{error_code, field_hint}` wire schema or simplify to coarse `error_code` only?

### Option A: Keep `{error_code, field_hint}` (current resolved design, 12-row precedence table in `internal/curation`)
*   **Mechanism:** `internal/curation.ClassifyDeadLetterError` maps lowercased `raw_inbox.last_error` in strict top-to-bottom precedence against `ErrMalformedPlan` (`"malformed curator output"`) and `ErrPlanValidation` (`"curation plan validation failed"`) sub-rules into `error_code` (`schema_mismatch | validation_failed | unknown`) plus `field_hint` (`body_too_long | empty_body | depends_on | topic_key | general_policy | summary_stub | completeness | target_memory_id | unknown`), with zero free-form error text returned over MCP.
*   **Trade-offs:** Preserves fine-grained failure hints (`body_too_long`, `general_policy`, `depends_on`) so an agent can distinguish a `'general'` technical-category violation or oversized note from an internal curator schema failure without inspecting admin `/v1/ops/dead-letters`. Couples classification to 10+ English error substrings inside `internal/curation` (requiring table-driven tests to stay in sync) and exposes curator-internal field names (`depends_on`, `topic_key`, `summary_stub`, `target_memory_id`, `completeness`) that `memory_write` callers do not directly author.
*   **Conditions under which it fails:** Fails silently into `field_hint: "unknown"` if `internal/curation` error wording is refactored without updating the classifier, or confuses MCP clients that try to pass curator-internal field names (`topic_key`, `depends_on`) into `memory_write` (which only accepts `workspace_id` and `content`).

### Option B: Simplify to coarse `error_code` only (drop `field_hint` from `InboxStatusItem`)
*   **Mechanism:** `internal/curation.ClassifyDeadLetterError` returns a single closed `error_code` enum anchored strictly to exported sentinels and boundary checks: `schema_mismatch` (`ErrMalformedPlan`), `policy_violation` (`'general'` category/working or `constitution` guard), `validation_failed` (any other `ErrPlanValidation`), or `unknown`. Remove `field_hint` from `InboxStatusItem`, tests, and documentation.
*   **Trade-offs:** Eliminates the 12-row substring parser, removes curator-internal field leakage from the public MCP contract, trims wire payload and schema complexity, and ties classification strictly to stable package boundaries. Loses caller visibility into `body_too_long` vs. other validation failures (for example, an agent cannot tell from `validation_failed` alone whether splitting a long write into two shorter `memory_write` calls would succeed).
*   **Conditions under which it fails:** Fails when an MCP client needs to distinguish a caller-fixable input issue (such as a note that caused the curator's synthesized memory body to exceed `1,500` tokens) from an internal curator planning mistake without operator access to `/v1/ops/dead-letters`.

---

## Question 2: Additive MCP Resources (`mem1://workspaces` and `mem1://inbox/{id}`)

Should the design keep the two additive read-only MCP Resources alongside `memory_inspect`, or drop both and expose discovery and pipeline feedback exclusively through `memory_inspect`?

### Option A: Keep both additive MCP Resources (`mem1://workspaces` and `mem1://inbox/{id}`)
*   **Mechanism:** Register static resource `mem1://workspaces` (`limit = 50`, returning `WorkspaceCatalogResult`) and resource template `mem1://inbox/{id}` (returning bare `InboxStatusItem` or `ResourceNotFoundError` on invalid/`uuid.Nil`/`not_found`), both backed by the same `ServingPool` `MemoryService` methods and enforcing `IsInflightSaturated(ctx)` -> `-32053`. `memory_inspect` remains the primary mechanism for all clients.
*   **Trade-offs:** Lets MCP hosts that natively support Resource browsing or user-attached `@` resources inspect workspace lists and single inbox statuses directly at `0` extra `tools/list` tokens, matching the existing `mem1://workspaces/{id}/constitution` pattern. Duplicates a strict functional subset of `memory_inspect` (hardcoded `limit=50`, single-ID only, unused by `SKILL.md`), adding two extra handlers, URI parsing, saturation guards, integration tests, and two more read paths that future multi-tenant v2 RLS must enforce.
*   **Conditions under which it fails:** Fails the simplicity/YAGNI budget if no connected MCP host actually uses manual Resource attachment for workspaces or ephemeral `inbox_id` UUIDs, leaving permanent dead-weight handlers and tests to maintain across v1.x and multi-tenant v2.

### Option B: Drop both additive MCP Resources (serve both lookups strictly via `memory_inspect`)
*   **Mechanism:** Remove `mem1://workspaces` and `mem1://inbox/{id}` from `internal/mcpserver/server.go`, tests, and documentation; retain only the existing `mem1://workspaces/{id}/constitution` resource template and the 5th read-only tool `memory_inspect` (`target="workspaces" | "inbox"`).
*   **Trade-offs:** Removes two redundant handler paths, URI parsers, `ResourceNotFoundError` edge cases, and future multi-tenant v2 RLS endpoints with zero loss of capability for AI models (since `memory_inspect` already covers configurable `limit` and `1..20` batching across 100% of MCP clients). Removes native MCP Resource URI inspection for hosts or IDE UIs that prefer listing static resources without invoking a tool call.
*   **Conditions under which it fails:** Fails if a host UI or client workflow specifically relies on MCP `resources/list` / `resources/read` (for example, IDE context-picker attachment of `mem1://workspaces` before a prompt runs) without calling `memory_inspect`.

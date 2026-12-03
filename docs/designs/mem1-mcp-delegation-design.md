# mem1 MCP Delegation Surface: Workspace Routing and Pipeline Feedback

*   **Author:** nacfson <nacfson@gmail.com>
*   **Status:** Proposed
*   **Date:** 2026-11-28

--------------------------------------------------------------------------------

## Overview

`mem1` is a single-binary Go and PostgreSQL 17 memory service exposing four stateless MCP tools (`memory_write`, `memory_recall`, `memory_expand`, `memory_manage`) and one resource template (`mem1://workspaces/{id}/constitution`) over Streamable HTTP (`/mcp`, JSON responses, zero SSE) and `mem1 mcp-stdio` (local stdio subprocess). It separates database traffic across two connection pools: `ServingPool` (low-latency `100 ms` timeout for recall and inbox ingest) and `CurationPool` (`5000 ms` timeout for background River curation workers, `memory_manage` mutations, and admin `/v1/*` endpoints). In [mem1 v1.1](./mem1-v1.1-reliability-and-mcp-skills.md) (`Status: Proposed`), the reliability and token-accounting subset (dead-letter scan fix, curator prompt guidance, and token accounting) is already merged on `main`, while SEP-2640 workflow skill delivery (`skill://mem1/SKILL.md`) and unified `mcp_call` `slog` telemetry remain unmerged.

Key domain terms used in this document:

*   **Workspaces & durability tiers:** `'general'` is the Migration `0001`-seeded workspace for cross-project personal preferences and facts (permitting `constitution` and `durable` memories only); `'project'` workspaces isolate repository/project context and permit `constitution` (invariant rules), `durable` (long-lived facts/decisions), and `working` (ephemeral in-progress notes).
*   **`manifest_revision` (`workspace_revision`):** A monotonic per-workspace counter incremented whenever curated or manual changes alter active memories, returned by `memory_write` and `memory_recall`.
*   **`stubs` (`summary_stub`):** Compact 1-line overflow summaries returned by `memory_recall` when full memory bodies exceed its `2,000`-token response budget.
*   **Curation batching & recursive batch bisection:** Background River workers batch multiple `raw_inbox` items per LLM call, committing `curation_decisions` (`create`, `revise`, `noop`, `retire`, or `provisional_fallback` during LLM outages) and recursively splitting failing batches to isolate persistently invalid items as `dead_letter`.
*   **Existing `memory_manage` actions:** Six lifecycle actions—unprivileged `retire` (soft-retire `working`/`durable`), plus five privileged actions requiring a single-use `confirmation_token`: `create` / `edit` (`constitution` writes), `promote` (elevate a memory to `constitution`), `revert` (restore a prior revision), and `purge` (hard-delete a memory and exclusively-cited inbox rows).
*   **`MEM1_MAX_INFLIGHT` saturation:** HTTP `/mcp` concurrency limiter that flags saturated requests on context (`IsInflightSaturated`) so `memory_recall` degrades fail-open (`degraded: true`) while write/inspect tools shed with JSON-RPC `-32053`.

This design addresses two gaps that remain in the current MCP surface:

1.  **Client-side workspace routing and typo prevention:** Agents cannot list existing `workspace_id` slugs over MCP, while `memory_write` calls `EnsureWorkspace` unconditionally and silently creates a project workspace on any valid slug typo. This design adds agent-visible workspace discovery and supersedes v1's unconditional auto-provisioning on `memory_write` so typos fail fast instead of creating unintended workspaces.
2.  **Post-write pipeline feedback for `inbox_id`:** After `memory_write` returns `{accepted, inbox_id, request_id, workspace_revision}`, MCP clients have no way to learn whether that `inbox_id` is still `pending`, was `curated` (and which memory or `noop` resulted), fell back to `provisional`, or moved to `dead_letter`.

Every surface addition follows a narrowing rule: prefer extending the existing four-tool surface (optional parameters on existing tools or `SKILL.md` text) over adding new MCP tools. A new tool is added only where extending the existing surface fails across MCP clients, and this document states the estimated per-turn token overhead and tool-selection risk of every addition.

## The Problem

1.  **Blind workspace routing and silent unintended workspaces:** Today `GET /v1/workspaces` requires `MEM1_ADMIN_TOKEN`, so MCP agents connected over HTTP `/mcp` with `MEM1_AGENT_TOKEN` or locally via `mem1 mcp-stdio` cannot discover which project workspaces exist. At the same time, `memory_write` unconditionally ensures the target workspace row exists on every ingest (specified in [mem1 v1](./mem1-v1-design.md)). If an agent guesses `payments-api` or mistypes `paymnts` when `payments` exists, `mem1` silently inserts a row into `workspaces`, commits the write into `raw_inbox` under the wrong slug, and strands those observations from future `memory_recall` calls against `payments`.
2.  **No client-visible feedback after async `memory_write`:** `memory_write` returns an `inbox_id` once the row commits to `raw_inbox`, leaving curation to background River workers. Because no MCP interface exposes `raw_inbox.status` or linked `curation_decisions`, an agent cannot verify whether a write was curated into a memory, resolved to `noop`, fell back to `provisional` during an LLM outage, or moved to `dead_letter` (for example, after schema validation failure). Today that state is visible only through admin-only HTTP endpoints (`/v1/ops/dead-letters`, `/v1/ops/curation-decisions`, `/v1/memories/{id}/explain`).
3.  **Uneven MCP client resource support and tool-bloat risk:** Adding MCP tools increases JSON schema tokens injected on every turn and increases tool-selection ambiguity for models. Conversely, relying on MCP Resources (`resources/list` / `resources/read`) does not reach models automatically in MCP hosts that require manual user resource attachment (such as several web chat and CLI clients).
4.  **Workspace discovery changes the exposure boundary:** In single-tenant v1, `MEM1_AGENT_TOKEN` already permits reading and writing any valid `workspace_id` slug (`^[a-z0-9][a-z0-9_-]{0,63}$`), so agent-visible workspace discovery grants no new write authority. However, it removes slug obscurity: on a shared single-team deployment, any connected or prompt-injected agent can enumerate every project slug, including sensitive codenames.

**Proposed Solution:** Keep `/mcp` stateless with JSON responses and add one shared read-only MCP tool (`memory_inspect`, annotated `ReadOnlyHint: true`) backed by `ServingPool` as the sole MCP surface for workspace discovery and `inbox_id` pipeline feedback. `memory_inspect` serves bounded workspace discovery (minimal routing fields only) and `1..20` `inbox_id` pipeline feedback with a coarse `error_code` mapped from typed curation errors on dead-lettered items and zero free-form `last_error` text. On the write path, replace v1's unconditional `EnsureWorkspace`-on-write with JSON-RPC `-32022 workspace_not_found` rejection before inserting into `raw_inbox`, and move explicit project workspace creation to `memory_manage(action="create_workspace", inherit_general?)` without requiring a `confirmation_token`.

## Goals

*   **Agent-Visible Workspace Discovery Without `MEM1_ADMIN_TOKEN`:** MCP clients can discover existing workspaces (`workspace_id`, `kind`, `inherit_general`) proactively via `memory_inspect` without admin credentials and without relying on MCP Resource attachment.
*   **Typo Prevention Superseding v1 Auto-Provisioning:** `memory_write` stops silently creating project workspaces on unknown slugs. Unknown slugs are rejected before inserting into `raw_inbox` so zero unintended rows enter `workspaces` or `raw_inbox`, paired with explicit workspace creation on `memory_manage(action="create_workspace")` and a documented migration path for existing v1 clients.
*   **Minimal Workspace Exposure:** Discovery returns only minimal routing fields (`workspace_id`, `kind`, `inherit_general`—no memory bodies, stubs, counts, or timestamps) with an explicit `limit` and `truncated` flag, while documenting the single-team slug-obscurity trade-off and future multi-tenant v2 scoping boundary.
*   **Post-Write `inbox_id` Pipeline Feedback Over MCP:** Given `1..20` `inbox_id`s from `memory_write`, an MCP client retrieves each item's status (`pending`, `curated`, `provisional`, `dead_letter`, or `not_found`), bounded surviving-memory curation outcomes (`action`, `target_memory_id`, `target_version`, `created_at`) for `curated` rows, or a coarse `error_code` (`schema_mismatch`, `policy_violation`, `validation_failed`, `unknown`) for dead letters—never returning raw inbox content, audit rationales, free-form `last_error` text, or purged memory metadata.
*   **Minimal Tool Surface With Bounded Per-Turn Cost:** Share a fifth read-only tool (`memory_inspect`) as the sole surface for both lookups instead of adding two tools or parallel MCP Resources, extend `memory_manage` for workspace creation, and enforce a `<= 160` `cl100k_base` token-delta ceiling over the measured `798`-token 4-tool baseline (`<= 958` tokens) in offline tests.
*   **Zero Regressions to v1 Invariants and v1.1 Compatibility:** Preserve stateless HTTP `/mcp` JSON responses (zero SSE streams), `<= 2,000`-token recall packing, `p95 <= 100 ms` recall SLO, `>= 80%` per-package statement coverage, and wire compatibility with proposed [mem1 v1.1](./mem1-v1.1-reliability-and-mcp-skills.md), while requiring zero new database migrations and zero new third-party Go dependencies.

## Non-Goals

*   **New MCP Resources for Workspaces or Inbox Status:** `memory_inspect` is the sole MCP surface for workspace discovery and `inbox_id` pipeline feedback; no new MCP Resources are registered. The existing `mem1://workspaces/{id}/constitution` resource template remains unchanged.
*   **Cost, Token, or Unified `mcp_call` Telemetry:** Unified metadata-only `slog` telemetry (`curation_llm_call`, `mcp_call`, `embed_call`) belongs to proposed [mem1 v1.1](./mem1-v1.1-reliability-and-mcp-skills.md) and is not duplicated here.
*   **Async Job Subscriptions, Push Notifications, or SSE Streams on `/mcp`:** `/mcp` stays stateless request/response JSON with `Tools.ListChanged = false`, `Resources.ListChanged = false`, and `Resources.Subscribe = false`.
*   **Stateful MCP Sessions or Interactive MCP Elicitation:** Privileged `memory_manage` actions (`constitution` `create`/`edit`/`promote`, `revert`, `purge`) continue using PostgreSQL-backed single-use `confirmation_token`s.
*   **Reopening v1.1 Scope:** Already-merged v1.1 fixes (dead-letter `jsonb[]` scan fix, curator prompt `depends_on`/split-vs-revise guidance, batch/failed-attempt token accounting) and unmerged v1.1 proposals (SEP-2640 `skill://mem1/SKILL.md` delivery, unified `mcp_call` `slog` telemetry, optional `docs/guides/hooks.md`) are unchanged by this design.
*   **Multi-Tenant RBAC, Per-Workspace ACLs, or `tenant_id` Migrations:** Deferred to a dedicated v2 design; this document records the multi-tenant release boundary in [Technical Plan Section 4](#4-workspace-discovery-exposure-boundaries) and [Future Improvements](#future-improvements) without adding multi-tenant schema or auth in v1.x.
*   **Multi-Workspace Fan-Out Recall, Automatic `> 64 KiB` Transcript Slicing, Per-Connection Default Workspace Routing, or Background Dream/Reconciliation Passes:** Deferred or excluded (per-connection routing and background reconciliation are recorded under Alternatives Considered).
*   **Changing `memory_recall` Fail-Open Unknown-Slug Behavior:** `memory_recall` on an unknown workspace slug continues returning `{memories: [], stubs: [], workspace_revision: 0, degraded: false}` without error; proactive discovery via `memory_inspect(target="workspaces")` addresses pre-recall routing.
*   **Replaying, Retrying, or Deleting Dead-Lettered Inbox Rows Over MCP:** Clients inspect `inbox_id` status and submit a corrected `memory_write`; operator dead-letter management remains on `/v1/ops/dead-letters` and `mem1 dead-letters`.

## Open Questions

None. (Prior architectural choices resolved before drafting are recorded in [mem1 MCP Delegation Surface — Context Notes](./mem1-mcp-delegation-notes.md).)

## Critical User Journeys (CUJs)

### CUJ 1: Agent Discovers Valid Workspaces Before Routing a Memory

*   **Given:** A single-tenant `mem1` instance with workspaces `'general'`, `'payments'`, and `'auth'`. An AI client connects over HTTP `/mcp` (with `MEM1_AGENT_TOKEN`, no `MEM1_ADMIN_TOKEN`) or locally via `mem1 mcp-stdio`.
*   **When:** The agent needs to route a project decision and checks which workspaces exist before calling `memory_write` or `memory_recall`.
*   **Then:**
    *   The client calls `memory_inspect(target="workspaces")` and receives `{target: "workspaces", workspaces: [{workspace_id, kind, inherit_general}], truncated}` with zero memory bodies, stubs, counts, or timestamps leaked.
    *   The agent routes the write to `'payments'` instead of inventing `'payments-api'`.

### CUJ 2: Typo in `memory_write` Is Rejected Without Creating an Unintended Workspace or `raw_inbox` Row

*   **Given:** A `mem1` instance containing `'general'` and `'payments'`, running with the strict-routing write contract that supersedes v1's unconditional `EnsureWorkspace`.
*   **When:** An agent calls `memory_write` with `workspace_id: "paymnts"` (a typo).
*   **Then:**
    *   `memory_write` fails before inserting into `raw_inbox` with JSON-RPC `-32022 workspace_not_found` directing the caller to inspect existing workspaces via `memory_inspect(target="workspaces")` or create a new project workspace via `memory_manage(action="create_workspace")`.
    *   Zero rows are inserted into `workspaces`, zero rows are inserted into `raw_inbox`, and zero River curation jobs are enqueued.

### CUJ 3: Client Inspects Pipeline Outcome of Previous `inbox_id`s

*   **Given:** An agent called `memory_write` for workspace `'payments'` and received `inbox_id` `U1` (still `pending`), `U2` (curated into `memory_id` `M1` v2 via `revise`), `U3` (curated as `noop`), `U4` (fell back to `provisional` during a `Curator` outage), and `U5` (isolated via recursive batch bisection and marked `dead_letter` after 3 failed validation attempts). `U6` was exclusively cited by a memory deleted by `HardPurgeTx`. `U7` was shared between two memories `M2` (hard-purged) and `M3` (surviving).
*   **When:** The client calls `memory_inspect(target="inbox", inbox_ids=[U1, U2, U3, U4, U5, U6, U7])`.
*   **Then:**
    *   `U1` reports `status: "pending"` with `decisions` omitted.
    *   `U2` reports `status: "curated"` with the committed decision (`action: "revise"`, `target_memory_id: M1`, `target_version: 2`, `created_at`).
    *   `U3` reports `status: "curated"` with `action: "noop"` and no `target_memory_id`.
    *   `U4` reports `status: "provisional"` with `decisions` omitted (no ephemeral provisional manifest IDs or `provisional_fallback` rows exposed).
    *   `U5` reports `status: "dead_letter"` with a single coarse `error_code` (`schema_mismatch`, `policy_violation`, `validation_failed`, or `unknown`), never returning raw inbox content, audit rationales, or free-form `last_error` text.
    *   `U6` (and any unknown UUID) returns `{inbox_id, status: "not_found"}` with `workspace_id`, timestamps, and `decisions` omitted.
    *   `U7` reports `status: "curated"` with surviving `M3`'s decision only; purged `M2`'s decision metadata is excluded.
    *   Concurrent `memory_recall` requests stay within `p95 <= 100 ms` and `<= 2,000` tokens.

### CUJ 4: Existing v1 Client Upgrades Under the New `memory_write` Contract

*   **Given:** An existing v1 client or script that previously relied on `memory_write` auto-provisioning a new project workspace on its first write, alongside existing workspaces (`'general'`, `'payments'`).
*   **When:** The operator upgrades the `mem1` binary with zero database migrations.
*   **Then:**
    *   Writes to `'general'` and all already-existing project workspaces continue working without modification.
    *   Writes to an unprovisioned project slug fail with JSON-RPC `-32022 workspace_not_found` and insert zero `workspaces` or `raw_inbox` rows until the caller creates the workspace via `POST /v1/workspaces` or `memory_manage(action="create_workspace", workspace_id=...)`.

--------------------------------------------------------------------------------

## Technical Plan (Architecture)

All changes stay inside the existing single-binary Go + PostgreSQL 17 architecture with stateless HTTP `/mcp` JSON responses, zero new migrations, and zero new third-party dependencies. Exact Go structs, SQL queries, source line targets, and phased file edits are specified in [Detailed Implementation Plan](#detailed-implementation-plan).

### 1. Component Topology & Data Flow

```text
+------------------------------------------------------------------------------+
| MCP Clients (Web Assistants, Desktop Clients, Coding CLIs)                   |
|  Tools (5): memory_write | memory_recall | memory_expand | memory_manage     |
|             | memory_inspect (ReadOnlyHint: true)                            |
|  Existing Resource Template (unchanged): mem1://workspaces/{id}/constitution |
+--------------------------------------+---------------------------------------+
                                       | Stateless JSON-RPC:
                                       |  - HTTP /mcp: MEM1_AGENT_TOKEN (no admin)
                                       |  - mem1 mcp-stdio: local process trust
                                       v
+------------------------------------------------------------------------------+
| internal/mcpserver                                                           |
|  - memory_inspect(target="workspaces" | "inbox") -> MemoryService            |
|  - memory_write -> strict workspace check (-32022 workspace_not_found +      |
|    nil-safe logger.Warn with workspace_id only)                              |
|  - memory_manage(action="create_workspace", inherit_general?) -> no token,   |
|    returns WorkspaceRef directly via Out=any                                 |
+----------------------+-----------------------------------+-------------------+
                       |                                   |
                       v                                   v
+------------------------------------------+  +--------------------------------+
| internal/service -> ServingPool          |  | internal/service ->            |
| (28 conns serve / 4 stdio, 100 ms)       |  | CurationPool (6 serve / 2      |
|  - memory_recall (fail-open, <= 100 ms)  |  | stdio, 5000 ms)                |
|  - memory_write (pre-insert workspace    |  |  - memory_manage               |
|    existence check + raw_inbox + River)  |  |    (incl. create_workspace)    |
|  - memory_inspect (BEGIN READ ONLY):     |  |  - River curation workers      |
|    * workspaces: bounded catalog (<=200) |  |  - Admin /v1/* endpoints       |
|    * inbox: PK raw_inbox + per-ID        |  |                                |
|      LATERAL GIN curation_decisions      |  | internal/curation              |
|      (curated only, surviving EXISTS)    |  |  - ClassifyDeadLetterError     |
|                                          |  |    (coarse error_code only)    |
+----------------------+-------------------+  +----------------+---------------+
                       |                                       |
                       v                                       v
+------------------------------------------------------------------------------+
| PostgreSQL 17 (Existing Migration 0001 Schema)                               |
|  workspaces (PK workspace_id) | raw_inbox (PK inbox_id, FK workspace_id)     |
|  curation_decisions (GIN idx_curation_decisions_inbox_gin on inbox_ids)      |
|  memory_manifest (PK memory_id — surviving-memory EXISTS guard)              |
+------------------------------------------------------------------------------+
```

### 2. Shared Read-Only Inspection Tool (`memory_inspect`)

`memory_inspect` is the sole MCP surface for workspace discovery and `inbox_id` pipeline feedback, keeping the MCP tool count at **5** instead of 6.

*   **Registration, advisory annotation, and saturation behavior:**
    *   `memory_inspect` sets `ReadOnlyHint: true` as an advisory auto-approval hint for MCP hosts; server-side read-only safety is enforced via `BEGIN READ ONLY` transactions on `ServingPool`, `MEM1_AGENT_TOKEN` authentication (or local stdio process trust), minimal projections, and bounded caps.
    *   Because HTTP `/mcp` middleware signals saturation on context (`IsInflightSaturated`) rather than rejecting at the transport layer (allowing `memory_recall` to degrade fail-open), `memory_inspect` returns JSON-RPC `-32053` (`service_unavailable`) when `IsInflightSaturated` is true or when PostgreSQL returns a statement-timeout error.
    *   Cross-target input validation rejects invalid calls with JSON-RPC `-32602`:
        *   `target` (trimmed, lowercased) must be `"workspaces"` or `"inbox"`.
        *   `target="workspaces"` rejects non-empty `inbox_ids`, defaults omitted `limit` (`0`) to `50`, and rejects `limit < 0` or `limit > 200`.
        *   `target="inbox"` rejects `limit != 0`, empty `inbox_ids`, raw `len(inbox_ids) > 20` (checked before deduplication), malformed UUIDs, or nil UUIDs.

*   **Mode 1 — Workspace Catalog (`target: "workspaces"`):**
    *   Runs inside a `BEGIN READ ONLY` `ServingPool` transaction against `workspaces` alone (no join to `memory_manifest`), ordered `'general'` first then `workspace_id ASC`, fetching `limit + 1` rows to detect truncation.
    *   Returns only minimal routing fields: `workspace_id`, `kind` (`"general"` or `"project"`), and `inherit_general` (`"constitution_and_durable"`, `"constitution_only"`, or `"none"` — controlling whether project recalls inherit `'general'` `constitution` rules and `durable` personal facts). Omits `active_count`, revision watermarks, timestamps, stubs, and bodies.
    *   Wire envelope: `{target: "workspaces", workspaces: [...], truncated: bool}` (`"truncated": false` always emitted when untruncated; `[]` when empty).

*   **Mode 2 — Pipeline Feedback (`target: "inbox"`):**
    *   Duplicate UUIDs in a valid `1..20` request collapse to **first-seen unique order** (for example, `[U1, U2, U1]` returns 2 items `[U1, U2]`).
    *   Executes inside one `BEGIN READ ONLY` transaction on `ServingPool` (`100 ms` timeout):
        1.  **Inbox status lookup:** Fetches `inbox_id`, `workspace_id`, `status`, `last_error` (internal only, never serialized), `occurred_at`, and `ingested_at` for the unique requested IDs—never selecting `content` or `content_sha256`.
        2.  **Missing or exclusively-cited hard-purged rows:** Any requested `inbox_id` absent from `raw_inbox` (including rows physically deleted by `HardPurgeTx`) emits `{inbox_id, status: "not_found"}` with `workspace_id`, timestamps, and `decisions` omitted.
        3.  **Per-`inbox_id` curation decision lookup (`status = 'curated'` only):** Executed only for found `inbox_id`s whose `status == 'curated'` (skipping `pending`, `provisional`, and `dead_letter` rows so ephemeral `provisional:<inbox_id>` manifest IDs and outage replay rows are never exposed). Uses a single per-`inbox_id` lateral GIN containment lookup capped at **11 rows per `inbox_id`** (`<= 10` returned decisions per item plus 1 overflow probe to set `decisions_truncated: true`, `<= 220` rows total), excluding `provisional_fallback` rows in SQL and enforcing a surviving-memory `EXISTS` guard against `memory_manifest`. Never selects `rationale`, `provider_name`, `model_name`, or token counts.
            *   **Per-Item Isolation Invariant:** Bounding each `inbox_id` independently in SQL (`LIMIT 11` per ID) prevents one heavily mutated or outage-replayed `inbox_id` from starving older `curated` items in the same batch and keeps `decisions_truncated` exact per item.
            *   **Purged-Data Invariant:** When `HardPurgeTx` deletes memory `M1` that shared a `raw_inbox` row with surviving sibling memory `M2`, the shared `raw_inbox` row and `M1`'s redacted `curation_decisions` row remain in PostgreSQL. Requiring `target_memory_id IS NULL` (for `noop`) or a surviving `memory_manifest` row guarantees that no decision pointing to a physically deleted memory is returned over MCP.
        4.  **Dead-letter classification (`internal/curation.ClassifyDeadLetterError`):** Owned solely by `internal/curation` (colocated with its typed curation errors and called by `internal/service`). For `status == 'dead_letter'`, maps lowercased `raw_inbox.last_error` against `internal/curation`'s exact static error phrases in strict top-to-bottom precedence so wrapped errors classify deterministically, emitting a single coarse `error_code` and zero free-form `last_error` text. (Non-validation provider/HTTP errors route to `provisional` fallback rather than `dead_letter`, so no unreachable `provider_error` branch exists.)

            | Precedence | Exact Static Sentinel / Policy Phrase (lowercased `raw_inbox.last_error`) | Returned `error_code` |
            | :--- | :--- | :--- |
            | 1 | Contains `"malformed curator output"` (`ErrMalformedPlan`, which wraps `ErrPlanValidation` — evaluated before Rules 2–3) | `schema_mismatch` |
            | 2 | Contains `"curation plan validation failed"` (`ErrPlanValidation`) AND contains one of the four static policy-guard phrases: `"workspace 'general' only permits"`, `"working durability in 'general'"`, `"cannot write constitution durability"`, or `"cannot modify constitution memory"` | `policy_violation` |
            | 3 | Contains `"curation plan validation failed"` (`ErrPlanValidation`, all other plan validation errors, including invalid topic keys containing the word `"constitution"`) | `validation_failed` |
            | 4 | Any other string | `unknown` |

    *   Wire envelope: `{target: "inbox", items: [InboxStatusItem]}` (no top-level `truncated` field). `decisions` and `decisions_truncated` are omitted for `pending`, `provisional`, `dead_letter`, and `not_found` items; `error_code` is emitted only for `dead_letter`.

### 3. Breaking Change to `memory_write` and `memory_manage(action="create_workspace")`

*   **Strict workspace existence check on `memory_write`:**
    *   Replaces v1's unconditional `EnsureWorkspace` on write with a single pre-insert workspace lookup for `manifest_revision`, eliminating both silent typo auto-provisioning and a redundant workspace upsert/post-insert query on every steady-state write.
    *   For `'general'` (seeded by Migration `0001`), a missing row lazily calls `EnsureWorkspace` once so test or scratch databases remain resilient after a table `TRUNCATE`.
    *   For any project workspace (`workspace_id != 'general'`), a missing row (or a concurrent foreign-key violation on insert) rolls back and returns `storage.ErrWorkspaceNotFound` (wrapping `storage.ErrNotFound`), inserting zero rows into `workspaces`, zero rows into `raw_inbox`, and zero River jobs.
    *   `memory_write` translates `ErrWorkspaceNotFound` into JSON-RPC `-32022` (`mem1`'s domain-error code): `workspace_not_found: workspace "<slug>" does not exist; call memory_inspect(target="workspaces") to list existing workspaces or memory_manage(action="create_workspace") to create a new project workspace`, and emits one nil-safe warning log with `workspace_id` only.
    *   **No HTTP `/v1/*` write impact:** No HTTP `/v1/*` endpoint invokes `IngestWrite` (`POST /v1/workspaces/{id}/memories` already validates workspace existence and returns `404`).

*   **Explicit workspace creation on `memory_manage`:**
    *   Adds `action: "create_workspace"` requiring `workspace_id` and optional `inherit_general` (defaulting to `"constitution_and_durable"`), requiring **no `confirmation_token`** and executing `CreateWorkspace` on `CurationPool`.
    *   Rejects any populated memory-mutation or privileged field (`target_memory_id`, `category`, `topic_key`, `body` if non-nil, `durability`, `summary_stub` if non-nil, `depends_on` if non-empty, `expected_version`, `target_version`, `reason`, `confirmation_token`) on `action="create_workspace"` with `-32602` so confusion with `action="create"` (privileged `constitution` memory creation) is rejected with `-32602` rather than silently dropping fields. Rejects non-empty `inherit_general` on all other `memory_manage` actions with `-32602`.
    *   Duplicate project slugs or `'general'` return `-32022` (`ErrConflict`); invalid slugs or `inherit_general` values return `-32602`.
    *   **Return contract (zero `ManageOutput` churn):** Because MCP tool handlers in `internal/mcpserver` return `any` (emitting no `outputSchema` in `tools/list`), `case "create_workspace"` returns `{workspace_id, kind, inherit_general}` (`storage.WorkspaceRef`) directly. `ManageOutput` and all six existing memory-mutation actions remain untouched.

*   **v1 Client Migration Path:**
    *   **Binary-only upgrade & rollback:** Reverting the binary restores v1 auto-provisioning with zero schema changes.
    *   **Steady-state compatibility:** Writes to `'general'` and all already-existing project workspaces work unchanged.
    *   **First-time project slugs:** Callers writing to an unprovisioned project slug receive `-32022 workspace_not_found` and migrate by pre-creating workspaces via `POST /v1/workspaces` (`MEM1_ADMIN_TOKEN`) or calling `memory_manage(action="create_workspace", workspace_id=...)` once over MCP. Three existing integration test files that write to unprovisioned slugs (`internal/storage/integration_test.go`, `internal/curation/worker_integration_test.go`, and `internal/curation/usage_integration_test.go`) are updated in Phase 2.

### 4. Workspace Discovery Exposure Boundaries

*   **Exposed surface:** `memory_inspect(target="workspaces")` returns only `{workspace_id, kind, inherit_general}` plus `truncated`—zero memory bodies, stubs, counts, revision watermarks, or timestamps.
*   **Single-team failure mode:** In single-tenant v1, `MEM1_AGENT_TOKEN` already grants instance-wide read/write authority over every workspace, so discovery adds no write permission, but it removes **slug obscurity**: any session holding `MEM1_AGENT_TOKEN` can enumerate all project slugs and target `memory_recall` against them. Shared single-team deployments must treat `MEM1_AGENT_TOKEN` as instance-wide read/write access and avoid confidential codenames in workspace slugs.
*   **Multi-tenant v2 release boundary:** Unscoped `workspaces`, `raw_inbox`, and `curation_decisions` queries cannot ship in a hosted multi-tenant deployment. Multi-tenant v2 must enforce `tenant_id` isolation (PostgreSQL RLS or mandatory `WHERE tenant_id = $1` bound to the caller's scoped token) across all three tables before multi-tenant serving is enabled.

### 5. Performance Guardrails: GIN Batch-Size Ceiling & `ServingPool` Crowding Fallback

*   **GIN Batch-Size Ceiling (`idx_curation_decisions_inbox_gin`):**
    *   `memory_inspect(target="inbox")` runs on `ServingPool` (`100 ms` timeout) using the per-`inbox_id` `LATERAL` GIN containment query (`<= 20` IDs, `<= 11` rows per ID).
    *   **Required pre-release opt-in measurement:** An opt-in PostgreSQL 17 load test (`TestInspectInboxGINLatencyCeiling`, run via its own `go test` invocation—never implied by `make loadtest`, leaving `Makefile` unmodified) seeds `10,000` `curation_decisions` rows (plus an optional `500,000`-row stress override) referencing active `memory_manifest` and `curated` `raw_inbox` rows, updates planner statistics, verifies the cached generic plan uses `Bitmap Index Scan on idx_curation_decisions_inbox_gin`, and measures p50/p95/p99 latency for batch sizes **1**, **10**, and **20** under concurrent recall load.
    *   **Ceiling rule:** Keep maximum batch-size `p95 <= 30 ms` (leaving `70 ms` timeout headroom inside `ServingPool`'s `100 ms` budget; concurrent recall SLO is verified independently). If batch size `20` exceeds `p95 = 30 ms`, lower `MaxInspectInboxIDs` and its schema description to the largest measured batch size (`10` or `5`) meeting `p95 <= 30 ms` rather than relaxing `statement_timeout`.

*   **`ServingPool` Crowding Fallback (Zero Wire-Contract Change):**
    *   Monitor `GET /v1/ops/status` (`serving_pool.empty_acquire_count`, `acquired_conns`) and HTTP `/mcp` latency logs.
    *   If status polling crowds `memory_recall` on `ServingPool`, deploy either internal mitigation with zero MCP wire-contract changes: (1) an in-process concurrency cap on `memory_inspect` in `internal/mcpserver` shedding excess calls with `-32053`, or (2) a dedicated read-only `InspectPool` (`100 ms` timeout) in `internal/storage.Store`.

### 6. Per-Turn Token and Tool-Selection Cost Estimates

Measured baseline of the current 4-tool `tools/list` JSON payload (`json.Marshal(listRes.Tools)` via `curation.CountTokens` on `main`): **`798` `cl100k_base` tokens** (`3,902` bytes: `memory_write` 181, `memory_recall` 123, `memory_expand` 122, `memory_manage` 373). Offline unit tests enforce `<= 160` tokens over baseline (**`<= 958` total tokens**):

| Surface Change | Tool Count Delta | Estimated Per-Turn `tools/list` Cost (`cl100k_base`) | Tool-Selection Risk & Mitigation |
| :--- | :--- | :--- | :--- |
| Add `memory_inspect` (`target`, `limit`, `inbox_ids`, `ReadOnlyHint: true`) | `+1` (`4 -> 5`) | `~95–115` tokens/turn | Sole read-only metadata tool, distinct from `memory_recall` (content search) and `memory_expand` (memory bodies/edges). Sharing one tool saves `~60–75` tokens/turn vs. two separate tools. |
| Extend `memory_manage` (`action: "create_workspace"`, `inherit_general?`) | `0` | `~25–30` tokens/turn | Moderate risk of models confusing `action: "create"` (`constitution` memory) with `action: "create_workspace"`. Mitigated by rejecting memory-payload and confirmation fields on `create_workspace` (`-32602`) and explicit parameter descriptions. |
| Update `memory_write` description (workspace must already exist) | `0` | `~10–15` tokens/turn | Steers models away from guessing unprovisioned slugs. |
| **Total Delta** | **`+1` (`4 -> 5`)** | **`<= 160` tokens/turn (`<= 958` total vs. `798` baseline)** | Asserted via `curation.CountTokens` on serialized `tools/list` in `internal/mcpserver/server_test.go`. |

### 7. Migration Observability and Coordination with Proposed v1.1

*   **Deferred `mcp_call` telemetry & minimal migration warning:** Unified metadata-only `mcp_call` `slog` telemetry is deferred to proposed [mem1 v1.1](./mem1-v1.1-reliability-and-mcp-skills.md) so all five MCP tools share one canonical schema. To avoid an operator blind spot during v1 client migration (since JSON-RPC errors over Streamable HTTP return HTTP `200 OK`), `memory_write` emits at most one nil-safe `slog.Warn` event on `workspace_not_found` containing `workspace_id` only—never logging note content or error prose.
*   **Post-v1.1 `SKILL.md` follow-up (gated on v1.1 landing):** `internal/mcpserver/skills/mem1/SKILL.md` does not exist on `main` today (`mem1 v1.1` is `Status: Proposed`). Once `mem1 v1.1` creates `SKILL.md`, add three rules (`<= 90` `cl100k_base` tokens): (1) call `memory_inspect(target="workspaces")` before first project recall/write when uncertain of the slug, (2) check `memory_inspect(target="workspaces")` on `workspace_not_found` and call `memory_manage(action="create_workspace")` only for a new project, and (3) use `memory_inspect(target="inbox", inbox_ids=[...])` selectively rather than polling in a tight loop.

--------------------------------------------------------------------------------

## Risks & Limits

*   **Shared-team workspace-slug visibility:** `memory_inspect(target="workspaces")` removes slug obscurity across sessions sharing `MEM1_AGENT_TOKEN` (see [Section 4](#4-workspace-discovery-exposure-boundaries) for the single-team boundary and multi-tenant v2 requirement).
*   **Unpaginated 200-workspace cap and unconfirmed `create_workspace`:** `memory_inspect(target="workspaces")` caps output at `limit <= 200` (default `50`) without cursor pagination, and `memory_manage(action="create_workspace")` runs without `confirmation_token`. Target single-tenant personal or single-team deployments are assumed to stay well below 200 workspaces; a looping or compromised `MEM1_AGENT_TOKEN` client could create spurious workspaces (and already holds authority to write `64 KiB` inbox entries or retire memories). Operators can audit workspaces via `GET /v1/workspaces` (there is no `DELETE /v1/workspaces/{id}` endpoint; pruning unused workspaces currently requires direct PostgreSQL maintenance SQL), and cursor pagination can be added without breaking the schema if workspace counts approach 200.
*   **Worst-case `memory_inspect` response token footprint:** Unlike `memory_recall` and `memory_expand` (`<= 2,000` tokens), `memory_inspect` is bounded by row/item caps rather than a token packer. Worst-case responses can reach `~5,000–7,000` tokens (`target="workspaces"`, `limit=200` with 64-byte slugs) or `~7,000–9,000` tokens (`target="inbox"`, `20` IDs x `10` decisions). Default `limit=50` and typical `1–2` decisions per `inbox_id` keep normal responses under `~1,500` tokens.
*   **`memory_recall` silent-empty behavior on mistyped slugs:** `memory_recall` remains fail-open on unknown slugs (returning empty results with `degraded: false` and no `'general'` constitution rules). Agents can avoid silent misses by proactively discovering slugs via `memory_inspect(target="workspaces")` before the first project recall (client-initiated convention).
*   **Model confusion between `memory_manage` `create` and `create_workspace`:** Mitigated by rejecting all memory-mutation, `reason`, and `confirmation_token` fields on `action="create_workspace"` with `-32602` (Technical Plan Section 3) and explicit parameter descriptions.
*   **`ServingPool` contention under aggressive polling:** Bounded by `ServingPool`'s `100 ms` timeout, `IsInflightSaturated` `-32053` shedding, the measured `p95 <= 30 ms` GIN batch ceiling, and zero-wire-change fallbacks (in-process concurrency cap or dedicated `InspectPool`).

--------------------------------------------------------------------------------

## Alternatives Considered

### Alternative A: Extend `memory_manage` with Read-Only `action: "list_workspaces"`

*   **Pros:** Keeps the MCP tool count at 4, adds only `~15–25` tokens/turn to `tools/list`, and works proactively on clients that do not expose MCP Resources.
*   **Cons:** Mixes a read-only lookup into a 13-parameter mutation tool that also performs destructive `retire` and privileged `purge` actions, weakens static JSON-schema validation for `workspace_id` across mutating actions, and triggers unnecessary human approval prompts on MCP hosts that gate execution approval per tool name.
*   **Reason for Rejection:** Mixing read-only discovery into a destructive mutation tool breaks per-tool read-only auto-approval UX in MCP hosts and degrades schema clarity.

### Alternative B: MCP Resource-Only Discovery or Parallel Additive Resources (`mem1://workspaces`, `mem1://inbox/{id}`)

*   **Pros:** Resource-only discovery adds `0` tokens/turn to `tools/list`, and adding parallel read-only resources alongside `memory_inspect` would expose URI-based inspection for Resource-capable hosts.
*   **Cons:** Many MCP hosts do not expose MCP Resources directly to models without manual user attachment, so Resource-only discovery forces retry round-trips after failed calls. Once `memory_inspect` exists as the primary mechanism supporting configurable `limit` and `1..20` batching, parallel read-only resources are strict functional subsets that add duplicate handlers, URI parsing, saturation guards, tests, and multi-tenant v2 RLS surface without adding model capability.
*   **Reason for Rejection:** `memory_inspect` alone covers proactive workspace discovery and batched `inbox_id` feedback across all MCP clients with no duplicate resource surface; dedicated resources may be revisited later if a host workflow requires URI attachment.

### Alternative C: Two Separate Dedicated Read-Only Tools (`memory_workspaces` and `memory_inbox_status`)

*   **Pros:** Gives each lookup a narrow single-purpose input schema with no `target` discriminator field.
*   **Cons:** Increases the MCP tool count from `4` to `6` and raises per-turn `tools/list` overhead to `~155–190` tokens/turn instead of `~95–115` tokens/turn, expanding model tool-selection surface without adding capability.
*   **Reason for Rejection:** Sharing one dedicated read-only tool (`memory_inspect`) across workspace discovery and `inbox_id` pipeline status holds the tool count at 5 and saves `~60–75` tokens/turn.

### Alternative D: `create_workspace: true` Boolean Flag on `memory_write`

*   **Pros:** Keeps single-turn autonomous workspace creation on `memory_write` with `~15–20` extra `tools/list` tokens and no extra round-trip.
*   **Cons:** Keeps workspace provisioning on the write tool (commonly auto-approved by MCP hosts), so a model that retries `workspace_not_found` by setting `create_workspace: true` still creates unintended workspaces on typos.
*   **Reason for Rejection:** A single boolean on a commonly auto-approved write tool does not prevent unintended workspace creation under a model retry loop.

### Alternative E: Admin-Only Workspace Creation (`POST /v1/workspaces` Only)

*   **Pros:** Prevents agent-created unintended workspaces even under prompt injection and adds minimal schema tokens (`~5–10` tokens/turn).
*   **Cons:** Removes all self-service workspace creation over MCP, blocking web chat and desktop clients that lack `MEM1_ADMIN_TOKEN` from starting a new project workspace and pushing users to misroute technical project notes into `'general'`.
*   **Reason for Rejection:** Blocking MCP clients that lack `MEM1_ADMIN_TOKEN` breaks web-chat and solo self-service onboarding.

### Alternative F: Single-ID `inbox_id` Lookup, `CurationPool` Scrubbed `last_error`, or Fine-Grained Curator Field Hints

*   **Pros:** Single-ID lookup keeps the `curation_decisions` GIN query single-key; routing to `CurationPool` (`5000 ms` timeout) isolates `ServingPool` from polling and exposes verbatim scrubbed error substrings; exposing curator-internal field names gives finer failure categorization.
*   **Cons:** Single-ID lookup forces N sequential MCP round-trips after a burst of N writes; routing agent polling to `CurationPool` (`6` conns in `serve`, `2` in `mcp-stdio`) risks starving background River curation workers; scrubbed free-form `last_error` strings can still echo non-secret validation fragments over MCP; and curator-internal field hints couple classification to English error prose while exposing internal fields that `memory_write` callers do not author.
*   **Reason for Rejection:** Bounded batch lookup (`1..20` IDs, subject to the measured `p95 <= 30 ms` GIN ceiling) on `ServingPool` with a coarse `error_code` mapped from typed curation errors (`schema_mismatch`, `policy_violation`, `validation_failed`, `unknown`) avoids `CurationPool` starvation, supports multi-write checks in one call, and blocks free-form error text and curator-internal leakage over MCP.

### Alternative G: Per-Connection Default Workspace Routing (Deferred)

*   **Pros:** Lets single-repo coding-CLI sessions bind a default workspace once (via a `/mcp` query parameter, custom HTTP header, or `mem1 mcp-stdio --workspace=<slug>` flag) so the model does not pass `workspace_id` on every call.
*   **Cons:** Introduces implicit routing state that blurs the `'general'` vs. project workspace boundary (omitting `workspace_id` for a personal preference silently writes into the bound project workspace), does not fit multi-project web chat hosts sharing one `/mcp` URL across conversations, and duplicates routing configuration across HTTP headers, stdio flags, and `SKILL.md`.
*   **Reason for Rejection:** Adds implicit-routing misrouting risk and cross-transport complexity; deferred unless measured friction after shipping explicit `memory_inspect` discovery justifies it.

### Alternative H: Background Dream / Reconciliation Pass (Deferred)

*   **Pros:** A scheduled background worker could periodically merge fragmented topics, retire stale working notes missed during incremental curation, and repair cross-topic inconsistencies asynchronously.
*   **Cons:** Adds recurring LLM token spend on idle workspaces, introduces a periodic River job that contends for `LockWorkspaceTx` and `CurationPool` connections against live `CurateWorkspaceWorker` batches, risks unintended edits to curator-verified memories without new user turns, and requires offline benchmark validation (`LongMemEval_S` / `MemoryAgentBench` evaluation suites) to measure net quality impact.
*   **Reason for Rejection:** Out of scope for MCP delegation; background LLM economics, lock contention, and benchmark evaluation belong in a separate curation-pipeline design once baseline benchmarks run.

### Alternative I: MCP Cost/Usage Telemetry, Async Job Subscriptions/SSE, and Stateful Sessions/Elicitation

*   **Pros:** Could push live curation-completion events to connected clients or expose per-workspace token spend directly over MCP.
*   **Cons:** Duplicates v1.1 metadata-only `slog` telemetry (`curation_llm_call`, `mcp_call`, `embed_call`) designed for external analytics, while SSE streams, resource subscriptions, and stateful sessions violate stateless HTTP `/mcp` JSON responses, hold `MEM1_MAX_INFLIGHT` slots on idle connections, and require sticky sessions or shared session state across replicas.
*   **Reason for Rejection:** Violates stateless `/mcp` transport invariants and duplicates v1.1 `slog` telemetry.

--------------------------------------------------------------------------------

## Non-Functional Requirements

*   **Security & Privacy:**
    *   **Read-only enforcement:** `memory_inspect` runs inside `BEGIN READ ONLY` transactions on `ServingPool`, gated by `MEM1_AGENT_TOKEN` (HTTP `/mcp`) or local process trust (`mcp-stdio`), with minimal SQL projections (`ReadOnlyHint: true` is advisory only).
    *   **Zero content, rationale, purged-memory, or raw `last_error` leakage:** `memory_inspect` never returns `raw_inbox.content`, `content_sha256`, `curation_decisions.rationale`, `memory_manifest.body`, `summary_stub`, free-form `raw_inbox.last_error`, or `curation_decisions` rows pointing to physically deleted `memory_manifest` entries (`EXISTS` guard). Missing and exclusively-cited hard-purged `inbox_id`s return `{inbox_id, status: "not_found"}`.
    *   **Zero-content warning log:** The `memory_write workspace_not_found` `slog.Warn` event records `workspace_id` only—never user content or error prose. (Unified `mcp_call` `slog` telemetry is deferred to v1.1.)
*   **Performance & Latency:**
    *   **Bounded query shapes:** Workspace discovery caps `limit <= 200` (default `50`, `LIMIT N+1` truncation check) with zero joins. Inbox inspection caps `inbox_ids <= 20` (lowered if the opt-in GIN benchmark exceeds `p95 = 30 ms`) and caps returned decisions at `10` per `inbox_id` via per-ID `LATERAL` isolation.
    *   **SLO preservation:** `memory_inspect` executes on `ServingPool` (`100 ms` `statement_timeout`) and returns `-32053` under `MEM1_MAX_INFLIGHT` saturation or PostgreSQL timeout, preserving fail-open `memory_recall` (`p95 <= 100 ms`, `<= 2,000` tokens).
    *   **Schema token ceiling:** `tools/list` growth stays `<= 160` `cl100k_base` tokens/turn over the measured `798`-token 4-tool baseline (`<= 958` tokens total), enforced by offline unit tests in `internal/mcpserver/server_test.go`.
*   **Rollout & Rollback:**
    *   **Binary-only upgrade & rollback:** Zero SQL migrations and zero new third-party Go dependencies. Writes to `'general'` and existing project workspaces stay compatible; first-time writes to unprovisioned project slugs return `-32022 workspace_not_found` until created via `memory_manage(action="create_workspace")` or `POST /v1/workspaces`. Rolling back requires only restoring the previous `mem1` binary.

--------------------------------------------------------------------------------

## Additional Resources

*   [mem1 v1 Design Specification](./mem1-v1-design.md)
*   [mem1 v1.1: Live-Eval Reliability Fixes and MCP Skills (SEP-2640)](./mem1-v1.1-reliability-and-mcp-skills.md)
*   [mem1 MCP Delegation Surface — Context Notes](./mem1-mcp-delegation-notes.md)
*   [Repository Blueprint](../../README.md)
*   [`github.com/modelcontextprotocol/go-sdk v1.8.0` (`mcp.ToolAnnotations`)](https://pkg.go.dev/github.com/modelcontextprotocol/go-sdk@v1.8.0/mcp)

--------------------------------------------------------------------------------

## Future Improvements

*   **Multi-Tenant Workspace and Inbox Scoping (v2 Blocker):** Bind `tenant_id` (PostgreSQL RLS or scoped `WHERE tenant_id = $1`) across `workspaces`, `raw_inbox`, and `curation_decisions` before enabling multi-tenant hosting.
*   **Optional Read-Only MCP Resources for Workspaces and Inbox Status:** Revisit adding read-only MCP Resources (`mem1://workspaces`, `mem1://inbox/{id}`) later if a concrete client workflow requires URI-based context attachment in addition to `memory_inspect`.
*   **Adaptive `ServingPool` Isolation:** Activate an in-process `memory_inspect` concurrency cap or a dedicated `InspectPool` if production `serving_pool.empty_acquire_count` rises under polling.
*   **Post-v1.1 `SKILL.md` Routing Rules & Unified `mcp_call` Telemetry:** Once proposed [mem1 v1.1](./mem1-v1.1-reliability-and-mcp-skills.md) lands `internal/mcpserver/skills/mem1/SKILL.md` and `mcp_call` `slog` telemetry, add the three routing/feedback rules (`<= 90` tokens) in [Section 7](#7-migration-observability-and-coordination-with-proposed-v11) and wire `memory_inspect` plus `memory_manage(action="create_workspace")` into the shared `mcp_call` hook.
*   **Per-Connection Default Workspace Routing (Deferred):** Revisit only if single-repo coding-CLI telemetry shows recurring routing friction unresolved by `memory_inspect`, without compromising `'general'` vs. project separation.
*   **Background Dream / Reconciliation Pass (Deferred):** Evaluate after `LongMemEval_S` and `MemoryAgentBench` baselines quantify incremental curation gaps and justify recurring background LLM spend.

--------------------------------------------------------------------------------

## Detailed Implementation Plan

No database schema migrations (`0002`), no new third-party Go dependencies, no `Makefile` changes, and no file deletions are required. Work is partitioned into **5 incremental phases**; every phase compiles and passes its scoped checkpoint command before the next phase starts.

### Concrete Cross-Layer Types & Signatures

To avoid duplicate struct definitions across packages, `service` and `mcpserver` reuse `storage.WorkspaceRef` and `storage.InboxDecision` directly. In `internal/mcpserver/server.go`, every `mcp.AddTool` handler already uses `(*mcp.CallToolResult, any, error)` (`Out = any`, emitting no `outputSchema` in `tools/list`), allowing `memory_inspect` to return `InspectWorkspacesOutput` or `InspectInboxOutput` and `memory_manage(action="create_workspace")` to return `storage.WorkspaceRef` without modifying `ManageOutput`:

```go
// internal/storage/jobs.go
var ErrWorkspaceNotFound = fmt.Errorf("workspace not found: %w", ErrNotFound)

// internal/storage/workspaces.go
type WorkspaceRef struct {
    WorkspaceID    string `json:"workspace_id"`
    Kind           string `json:"kind"`
    InheritGeneral string `json:"inherit_general"`
}
func ListWorkspaceRefs(ctx context.Context, db DBTX, limit int) ([]WorkspaceRef, bool, error)

// internal/storage/inbox.go
const MaxInspectDecisionsPerID = 10

type InboxDecision struct {
    Action         string     `json:"action"`
    TargetMemoryID *uuid.UUID `json:"target_memory_id,omitempty"`
    TargetVersion  *int       `json:"target_version,omitempty"`
    CreatedAt      time.Time  `json:"created_at"`
}

type InboxInspectRecord struct {
    InboxID            uuid.UUID       `json:"inbox_id"`
    WorkspaceID        string          `json:"workspace_id"`
    Status             string          `json:"status"`
    LastError          string          `json:"-"` // never serialized; classified by internal/curation
    OccurredAt         time.Time       `json:"occurred_at"`
    IngestedAt         time.Time       `json:"ingested_at"`
    Decisions          []InboxDecision `json:"decisions,omitempty"`
    DecisionsTruncated bool            `json:"decisions_truncated,omitempty"`
}
func (s *Store) InspectInboxTx(ctx context.Context, inboxIDs []uuid.UUID) (map[uuid.UUID]InboxInspectRecord, error)

// internal/curation/interfaces.go
func ClassifyDeadLetterError(raw string) string // returns schema_mismatch | policy_violation | validation_failed | unknown

// internal/service/memory_service.go
const (
    DefaultInspectWorkspaceLimit = 50
    MaxInspectWorkspaceLimit     = 200
    MaxInspectInboxIDs           = 20
)

type WorkspaceCatalogResult struct {
    Workspaces []storage.WorkspaceRef `json:"workspaces"`
    Truncated  bool                   `json:"truncated"`
}

type InboxStatusItem struct {
    InboxID            uuid.UUID               `json:"inbox_id"`
    WorkspaceID        string                  `json:"workspace_id,omitempty"`
    Status             string                  `json:"status"` // pending | curated | provisional | dead_letter | not_found
    OccurredAt         *time.Time              `json:"occurred_at,omitempty"`
    IngestedAt         *time.Time              `json:"ingested_at,omitempty"`
    Decisions          []storage.InboxDecision `json:"decisions,omitempty"`
    DecisionsTruncated bool                    `json:"decisions_truncated,omitempty"`
    ErrorCode          string                  `json:"error_code,omitempty"`
}

type InspectInboxResult struct {
    Items []InboxStatusItem `json:"items"`
}

// service.backend additions:
// ListWorkspaceRefs(ctx context.Context, limit int) ([]storage.WorkspaceRef, bool, error)
// InspectInbox(ctx context.Context, inboxIDs []uuid.UUID) (map[uuid.UUID]storage.InboxInspectRecord, error)

// Exported *MemoryService additions:
func (s *MemoryService) ListWorkspaceRefs(ctx context.Context, limit int) (WorkspaceCatalogResult, error)
func (s *MemoryService) InspectInbox(ctx context.Context, inboxIDs []uuid.UUID) (InspectInboxResult, error)

// internal/mcpserver/server.go
// Service interface additions:
// CreateWorkspace(ctx context.Context, req service.CreateWorkspaceRequest) (storage.Workspace, error)
// ListWorkspaceRefs(ctx context.Context, limit int) (service.WorkspaceCatalogResult, error)
// InspectInbox(ctx context.Context, inboxIDs []uuid.UUID) (service.InspectInboxResult, error)

// ManageInput field addition (existing fields at server.go:122-136 unchanged; Action jsonschema tag updated):
// InheritGeneral string `json:"inherit_general,omitempty" jsonschema:"Optional general inheritance policy for create_workspace: constitution_and_durable (default), constitution_only, or none"`
// ManageOutput (server.go:139-148) is UNCHANGED; create_workspace returns storage.WorkspaceRef via Out=any.

type InspectInput struct {
    Target   string   `json:"target" jsonschema:"Read-only inspection target: 'workspaces' or 'inbox'"`
    Limit    int      `json:"limit,omitempty" jsonschema:"Max workspaces to return when target='workspaces' (1..200, default 50)"`
    InboxIDs []string `json:"inbox_ids,omitempty" jsonschema:"1..20 inbox UUIDs returned by memory_write when target='inbox'"`
}

type InspectWorkspacesOutput struct {
    Target     string                 `json:"target"`
    Workspaces []storage.WorkspaceRef `json:"workspaces"`
    Truncated  bool                   `json:"truncated"`
}

type InspectInboxOutput struct {
    Target string                    `json:"target"`
    Items  []service.InboxStatusItem `json:"items"`
}
```

### Target Files to Create/Modify (Phased)

#### Phase 1 — Storage Sentinel & Read-Only Queries

1.  [`internal/storage/jobs.go`](../../internal/storage/jobs.go) (**Modify**)
    *   **Type / Scope:** Storage Layer Sentinel Errors
    *   **Proposed Changes:** Add `ErrWorkspaceNotFound = fmt.Errorf("workspace not found: %w", ErrNotFound)` in the existing sentinel error block alongside `ErrNotFound` and `ErrVersionConflict`.
    *   **Rationale:** Lets `mcpserver` match `errors.Is(err, storage.ErrWorkspaceNotFound)` for targeted `-32022 workspace_not_found` remediation while preserving `errors.Is(err, storage.ErrNotFound)` compatibility.

2.  [`internal/storage/workspaces.go`](../../internal/storage/workspaces.go) (**Modify**)
    *   **Type / Scope:** Storage Layer Workspace Queries
    *   **Proposed Changes:** Add `WorkspaceRef` and `ListWorkspaceRefs(ctx, db, limit)` (defaulting `limit <= 0` to `50`), executing:

        ```sql
        SELECT workspace_id, kind, inherit_general
        FROM workspaces
        ORDER BY (workspace_id <> 'general'), workspace_id ASC
        LIMIT $1
        ```

        with `limit + 1`, trimming overflow and returning `truncated = true`, and normalizing empty results to `[]WorkspaceRef{}`.
    *   **Rationale:** Provides a single-table, bounded workspace catalog query suitable for `ServingPool`'s `100 ms` statement timeout without exposing memory counts or timestamps.

3.  [`internal/storage/inbox.go`](../../internal/storage/inbox.go) (**Modify — Part A: Read-Only `InspectInboxTx`**)
    *   **Type / Scope:** Storage Layer Pipeline-Status Query
    *   **Proposed Changes:** Add `const MaxInspectDecisionsPerID = 10`, `InboxDecision`, `InboxInspectRecord`, and `(s *Store) InspectInboxTx(ctx, inboxIDs)` (early-returning an empty map when `len(inboxIDs) == 0`) inside one `BEGIN READ ONLY` tx on `ServingPool`:
        *   **Query 1:**

            ```sql
            SELECT inbox_id, workspace_id, status, COALESCE(last_error, ''), occurred_at, ingested_at
            FROM raw_inbox
            WHERE inbox_id = ANY($1::uuid[])
            ```

        *   **Query 2:** Collect `curatedIDs` (found rows where `status == "curated"`). Skip Query 2 if `len(curatedIDs) == 0` (so `pending`, `provisional`, and `dead_letter` rows never query `curation_decisions`). Otherwise execute a single per-`inbox_id` lateral GIN query with `$2 = MaxInspectDecisionsPerID + 1` (`11`):

            ```sql
            SELECT req.inbox_id, d.action, d.target_memory_id, d.target_version, d.created_at
            FROM unnest($1::uuid[]) AS req(inbox_id)
            CROSS JOIN LATERAL (
                SELECT cd.action, cd.target_memory_id, cd.target_version, cd.created_at
                FROM curation_decisions cd
                WHERE cd.inbox_ids @> ARRAY[req.inbox_id]
                  AND cd.action <> 'provisional_fallback'
                  AND (cd.target_memory_id IS NULL OR EXISTS (
                      SELECT 1 FROM memory_manifest mm WHERE mm.memory_id = cd.target_memory_id
                  ))
                ORDER BY cd.created_at DESC, cd.decision_id DESC
                LIMIT $2
            ) d
            ```

        *   Append each row directly to `records[reqInboxID]`; if an item receives `> MaxInspectDecisionsPerID` rows (i.e., `11`), trim to `10` and set `DecisionsTruncated = true`.
    *   **Rationale:** Delivers atomic, GIN-indexed `ServingPool` status retrieval in one round-trip, isolates each `inbox_id` against cross-item starvation and `'general'` `provisional_fallback` erosion, avoids exposing ephemeral `provisional:<inbox_id>` IDs, and enforces the surviving-memory `EXISTS` guard against shared-inbox hard-purge metadata leaks.

4.  [`internal/storage/integration_test.go`](../../internal/storage/integration_test.go) (**Modify — Part A: Read-Only Tests**)
    *   **Type / Scope:** PostgreSQL 17 Integration Tests (Storage)
    *   **Proposed Changes:** Add tests for `ListWorkspaceRefs` (ordering `'general'` first, minimal fields, `limit` + `truncated: true`) and `InspectInboxTx`:
        *   `pending`, `curated` (`revise`/`noop`), `provisional` (verifying `Decisions` is empty/nil), replayed `provisional -> curated` in both `'general'` and project workspaces (hiding `provisional_fallback`), and `dead_letter`.
        *   Exclusively-cited hard-purged `inbox_id` absent from map; shared `raw_inbox` row where sibling `M1` is hard-purged and `M2` survives showing `M2` only.
        *   Outage-skew / cross-item isolation: batch containing one `curated` `inbox_id` with `15` surviving decisions alongside an older `curated` `inbox_id` with `1` decision confirms the noisy item returns `10` decisions with `DecisionsTruncated: true` while the older item still returns its `1` decision with `DecisionsTruncated: false`.
    *   **Rationale:** Verifies read-only SQL behavior, per-ID `LATERAL` isolation, and purge-privacy invariants against live PostgreSQL 17.

*   **Phase 1 Checkpoint:** `go test -p 1 -tags=integration -race ./internal/storage/...`

#### Phase 2 — Strict Write Contract & Existing Integration Test Updates

Note: `eval/runner.go`, `internal/httpapi/api_integration_test.go` (via `POST /v1/workspaces`), `internal/service/memory_service_integration_test.go`, `internal/mcpserver/mcp_test.go`, and `tests/load/concurrency_test.go` already pre-create their project workspaces before writing to `raw_inbox` and require no fixture edits.

5.  [`internal/storage/inbox.go`](../../internal/storage/inbox.go) (**Modify — Part B: Strict `InsertInboxAndEnqueueTx`**)
    *   **Type / Scope:** Storage Layer Inbox Ingestion
    *   **Proposed Changes:**
        *   Remove unconditional `EnsureWorkspace` at `internal/storage/inbox.go:87` and remove the duplicate post-insert `SELECT manifest_revision` at `internal/storage/inbox.go:135`.
        *   Execute `SELECT manifest_revision FROM workspaces WHERE workspace_id = $1` once before `INSERT INTO raw_inbox`.
        *   On `pgx.ErrNoRows`: if `params.WorkspaceID == WorkspaceGeneral`, call `EnsureWorkspace` once (handling scratch/test databases after table `TRUNCATE`) and re-read `manifest_revision`; otherwise roll back and return `fmt.Errorf("workspace %q: %w", params.WorkspaceID, ErrWorkspaceNotFound)`.
        *   On `INSERT INTO raw_inbox`, map `isForeignKeyViolation(err)` (SQLSTATE `23503`, `internal/storage/jobs.go:52`) to `ErrWorkspaceNotFound` to guard against concurrent workspace deletion between the `SELECT` and `INSERT`.
    *   **Rationale:** Enforces typo prevention with one fewer DB round-trip per steady-state write and prevents any unknown-slug write from inserting into `workspaces` or `raw_inbox`.

6.  [`internal/storage/integration_test.go`](../../internal/storage/integration_test.go) (**Modify — Part B: Write Tests**)
    *   **Type / Scope:** PostgreSQL 17 Integration Tests (Storage)
    *   **Proposed Changes:** Pre-create `"ws1"` before `InsertInboxAndEnqueueTx` (line 288) and add a test confirming an unknown project slug returns `ErrWorkspaceNotFound` with `0` rows inserted into `workspaces` and `raw_inbox`.
    *   **Rationale:** Updates existing storage fixtures and verifies the strict write invariant.

7.  [`internal/curation/worker_integration_test.go`](../../internal/curation/worker_integration_test.go) and [`internal/curation/usage_integration_test.go`](../../internal/curation/usage_integration_test.go) (**Modify**)
    *   **Type / Scope:** PostgreSQL 17 Integration Tests (Curation)
    *   **Proposed Changes:** Pre-create test project workspaces (`"payments"`, `"outagews"`, `"bisectws"` in `worker_integration_test.go:98,200,276`; `"tokens-batch"`, `"tokens-fail"`, `"tokens-transient"` in `usage_integration_test.go:90,95`) via `storage.CreateWorkspace` before calling `store.InsertInboxAndEnqueueTx`.
    *   **Rationale:** Keeps curation integration tests passing under the strict write contract.

*   **Phase 2 Checkpoint:** `go test -p 1 -tags=integration -race ./internal/storage/... ./internal/curation/...`

#### Phase 3 — Dead-Letter Classifier & Service Layer

8.  [`internal/curation/interfaces.go`](../../internal/curation/interfaces.go) and [`internal/curation/compiler_test.go`](../../internal/curation/compiler_test.go) (**Modify**)
    *   **Type / Scope:** Curation Dead-Letter Error Classifier & Unit Tests
    *   **Proposed Changes:**
        *   Implement `ClassifyDeadLetterError(raw string) string` in `internal/curation/interfaces.go` using `strings.ToLower(raw)` against the exact 4-row precedence table in Technical Plan Section 2 (`"malformed curator output"` -> `schema_mismatch`; `"curation plan validation failed"` + one of `"workspace 'general' only permits"`, `"working durability in 'general'"`, `"cannot write constitution durability"`, `"cannot modify constitution memory"` -> `policy_violation`; other `"curation plan validation failed"` -> `validation_failed`; fallback -> `unknown`).
        *   Add table-driven unit tests in `internal/curation/compiler_test.go` feeding actual error outputs from `CompileRawPlan` and `ValidatePlan`, an ordinary `ErrPlanValidation` error whose `topic_key` contains `"constitution"` (e.g., `duplicate create topic_key "constitution-notes" in batch`, asserting `validation_failed`), and arbitrary canary strings to verify returned values remain within the closed 4-value enum set and exclude canary error text.
    *   **Rationale:** Keeps classification beside the sentinel definitions it parses so covered `CompileRawPlan`/`ValidatePlan` wording changes fail curation unit tests while preventing false positives on `"constitution"` slugs/topic keys.

9.  [`internal/service/memory_service.go`](../../internal/service/memory_service.go) (**Modify**)
    *   **Type / Scope:** Application Service Facade
    *   **Proposed Changes:**
        *   Add constants (`DefaultInspectWorkspaceLimit = 50`, `MaxInspectWorkspaceLimit = 200`, `MaxInspectInboxIDs = 20`), response structs (`WorkspaceCatalogResult`, `InboxStatusItem`, `InspectInboxResult`), and `backend` methods (`ListWorkspaceRefs`, `InspectInbox`).
        *   Implement `pgBackend.ListWorkspaceRefs` by opening `p.store.ServingPool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})`, calling `storage.ListWorkspaceRefs(ctx, tx, limit)`, and committing (matching `pgBackend.GetConstitutionBundle` at `internal/service/memory_service.go:871-896`). Implement `pgBackend.InspectInbox` delegating to `p.store.InspectInboxTx(ctx, inboxIDs)`.
        *   Implement `(*MemoryService).ListWorkspaceRefs(ctx, limit)` (`limit == 0` -> `50`; `limit < 0 || limit > 200` -> `storage.ErrInvalidInput`).
        *   Implement `(*MemoryService).InspectInbox(ctx, inboxIDs)`: validate `1 <= len(inboxIDs) <= MaxInspectInboxIDs` before deduplication and reject `uuid.Nil` with `storage.ErrInvalidInput`; deduplicate `inboxIDs` into **first-seen unique order** (e.g., `[U1, U2, U1]` -> `[U1, U2]`); query `s.be.InspectInbox(ctx, uniqueIDs)`; build one `InboxStatusItem` per unique ID in first-seen order, emitting `{InboxID, Status: "not_found"}` for absent IDs and setting `ErrorCode = curation.ClassifyDeadLetterError(rec.LastError)` only for `dead_letter` rows.
    *   **Rationale:** Centralizes validation, first-seen deduplication, `BEGIN READ ONLY` `ServingPool` routing, and enum-only dead-letter classification behind one service boundary.

10. [`internal/service/memory_service_test.go`](../../internal/service/memory_service_test.go) and [`internal/service/memory_service_integration_test.go`](../../internal/service/memory_service_integration_test.go) (**Modify**)
    *   **Type / Scope:** Unit and Integration Tests (Service)
    *   **Proposed Changes:** Stub `ListWorkspaceRefs` and `InspectInbox` on `fakeBackend` in `memory_service_test.go`; add unit tests for `limit` boundaries (`-1`, `0`, `50`, `200`, `201`), `inbox_ids` bounds (`0`, `20`, `21`, `uuid.Nil`, duplicate collapsing `[U1, U2, U1]` -> `[U1, U2]` in first-seen order), and `dead_letter` `error_code` delegation. In `memory_service_integration_test.go`, add end-to-end coverage for unknown-slug rejection (`ErrWorkspaceNotFound`), `ListWorkspaceRefs`, and `InspectInbox` across `pending` and `not_found`.
    *   **Rationale:** Verifies service-layer validation and preserves `>= 80.0%` coverage on `internal/service`.

*   **Phase 3 Checkpoint:** `go test -race ./internal/curation/... ./internal/service/... && go test -p 1 -tags=integration -race ./internal/service/...`

#### Phase 4 — MCP Surface, HTTP Test Mock & MCP Tests

11. [`internal/mcpserver/server.go`](../../internal/mcpserver/server.go) (**Modify**)
    *   **Type / Scope:** MCP Tool Surface
    *   **Proposed Changes:**
        *   Extend `mcpserver.Service` with `CreateWorkspace`, `ListWorkspaceRefs`, and `InspectInbox`.
        *   Register the fifth tool `memory_inspect` with `Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}` (commenting that `ReadOnlyHint` is advisory, not a security control), returning `InspectWorkspacesOutput` or `InspectInboxOutput` via the handler's `any` output type:
            *   Reject `IsInflightSaturated(ctx)` and PostgreSQL SQLSTATE `57014` (`statement_timeout`) with JSON-RPC `-32053`.
            *   Validate `strings.ToLower(strings.TrimSpace(in.Target))` is `"workspaces"` or `"inbox"`; reject cross-target params (`limit != 0` on `"inbox"`, `len(in.InboxIDs) > 0` on `"workspaces"`) with `-32602`.
            *   On `"inbox"`, check `1 <= len(in.InboxIDs) <= service.MaxInspectInboxIDs` before deduplication, trim and parse each UUID, reject malformed or `uuid.Nil` entries with `-32602`, and pass the parsed slice to `svc.InspectInbox`.
        *   Update `memory_write` description to state project workspaces must already exist; intercept `errors.Is(err, storage.ErrWorkspaceNotFound)` in the `memory_write` handler to log one nil-safe `logger.Warn("memory_write workspace_not_found", "workspace_id", in.WorkspaceID)` (if `logger != nil`) and return JSON-RPC `-32022` interpolating `in.WorkspaceID`. Leave `mapServiceErr` untouched.
        *   Extend `ManageInput` with `InheritGeneral string` and update `Action`'s `jsonschema` tag and `memory_manage`'s description to include `create_workspace`. Leave `ManageOutput`, `case "purge"`, and `mutationToManageOutput` completely untouched.
        *   In `handleManage`, add `case "create_workspace":` (no `confirmation_token`):
            *   Reject with `-32602` if any of `strings.TrimSpace(in.TargetMemoryID) != ""`, `strings.TrimSpace(in.Category) != ""`, `strings.TrimSpace(in.TopicKey) != ""`, `strings.TrimSpace(in.Durability) != ""`, `strings.TrimSpace(in.Reason) != ""`, `strings.TrimSpace(in.ConfirmationToken) != ""`, `in.SummaryStub != nil`, `in.Body != nil`, `len(in.DependsOn) > 0`, `in.ExpectedVersion != 0`, or `in.TargetVersion != 0`.
            *   Call `svc.CreateWorkspace(ctx, service.CreateWorkspaceRequest{WorkspaceID: in.WorkspaceID, InheritGeneral: strings.TrimSpace(in.InheritGeneral)})` and return `storage.WorkspaceRef{WorkspaceID: ws.WorkspaceID, Kind: ws.Kind, InheritGeneral: ws.InheritGeneral}` directly.
            *   Reject `strings.TrimSpace(in.InheritGeneral) != ""` with `-32602` on all other `memory_manage` actions.
    *   **Rationale:** Implements the 5-tool MCP surface, strict typo rejection, and explicit `create_workspace` over both stateless HTTP `/mcp` and `mem1 mcp-stdio` without mutating `ManageOutput` or adding shadow `mcp_call` logging.

12. [`internal/httpapi/api_test.go`](../../internal/httpapi/api_test.go) (**Modify**)
    *   **Type / Scope:** HTTP API Unit Test Mock Infrastructure
    *   **Proposed Changes:** Add `ListWorkspaceRefs` and `InspectInbox` stub methods on `fakeService` (lines 105–117) so `fakeService` continues satisfying `mcpserver.Service` in the four `/mcp` saturation/degraded tests.
    *   **Rationale:** Prevents compilation failure in `internal/httpapi` when `mcpserver.Service` grows.

13. [`internal/mcpserver/server_test.go`](../../internal/mcpserver/server_test.go) (**Create — Offline Unit Tests, No Build Tag**)
    *   **Type / Scope:** Offline Unit Tests (MCP Server)
    *   **Proposed Changes:** Create an in-memory `mcp.NewInMemoryTransports()` unit test suite backed by a mock `mcpserver.Service` verifying:
        *   `tools/list` returns exactly 5 tools, `memory_inspect` advertises `readOnlyHint: true`, and `curation.CountTokens` on `json.Marshal(listRes.Tools)` stays `<= 160` tokens above the measured 4-tool baseline constant `const baselineToolsListTokens = 798` (`<= 958` tokens).
        *   `memory_inspect` input validation (`limit < 0`, `limit > 200`, cross-target params, `> 20` IDs pre-dedup, `uuid.Nil`, invalid target), `InspectWorkspacesOutput` (`"truncated": false` present) vs. `InspectInboxOutput` (`truncated` absent), and `IsInflightSaturated` `-32053` on `memory_inspect`.
        *   `memory_manage(action="create_workspace")` returns `{workspace_id, kind, inherit_general}` (no `version` or `status`), rejects every forbidden field including `body: ""`, `summary_stub: ""`, `depends_on` (non-empty), `category`, `reason`, and `confirmation_token` with `-32602`, rejects `inherit_general` on other actions, verifies `memory_write` `-32022 workspace_not_found` message interpolation + `slog.Warn` metadata-only logging, and verifies nil-logger `NewServer(svc, nil)` safety.
    *   **Rationale:** Ensures offline `go test -count=1 -race ./...` exercises `internal/mcpserver` and enforces the `tools/list` token ceiling without requiring PostgreSQL.

14. [`internal/mcpserver/mcp_test.go`](../../internal/mcpserver/mcp_test.go) (**Modify**)
    *   **Type / Scope:** MCP HTTP & `mcp-stdio` Integration Tests (`//go:build integration`)
    *   **Proposed Changes:** Add end-to-end wire tests over Streamable HTTP `/mcp` (verifying zero SSE streams and `MEM1_AGENT_TOKEN` auth without admin token) and `mem1 mcp-stdio` verifying:
        *   `memory_inspect(target="workspaces")` minimal projection, `'general'`-first ordering, and `limit`/`truncated`.
        *   Unknown-slug `memory_write` returning `-32022 workspace_not_found` with `0` rows inserted into `workspaces` and `raw_inbox`.
        *   `memory_manage(action="create_workspace")` (no token) returning `WorkspaceRef` and unblocking `memory_write`, plus duplicate/`'general'` `-32022` and invalid `inherit_general` `-32602`.
        *   `memory_inspect(target="inbox")` across `pending`, `curated`, `provisional` (decisions omitted), `dead_letter` (coarse `error_code` only), exclusively-cited hard-purged `not_found`, and shared-inbox partial hard-purge—asserting canary inbox content, canary rationales, purged memory IDs, and verbatim `last_error` strings never appear in responses or captured `slog` output.
        *   Inflight saturation returning `-32053` on `memory_inspect` while `memory_recall` continues returning its fail-open `degraded: true` response.
    *   **Rationale:** Verifies end-to-end wire behavior, canary exclusion, and `>= 80.0%` coverage on `internal/mcpserver`.

*   **Phase 4 Checkpoint:** `go test -count=1 -race ./... && go test -p 1 -tags=integration -race ./internal/mcpserver/... ./internal/httpapi/...`

#### Phase 5 — Opt-In GIN Latency Ceiling Gate & Documentation

15. [`tests/load/concurrency_test.go`](../../tests/load/concurrency_test.go) (**Modify**)
    *   **Type / Scope:** Opt-In GIN Latency Ceiling Verification (`//go:build integration && load`)
    *   **Proposed Changes:**
        *   Extract a shared concurrent recall-worker helper from `TestRecallLatencySLO` so concurrent recall load runs on the same store without calling `openLoadStore`'s `TRUNCATE` (which would wipe seeded GIN rows).
        *   Add opt-in `TestInspectInboxGINLatencyCeiling` (invoked via its own `-run TestInspectInboxGINLatencyCeiling` command; `Makefile`'s `loadtest` target stays unmodified and continues running only `TestConcurrencyAndChaos` and `TestRecallLatencySLO`):
            *   Seed 10 recall workspaces, active `memory_manifest` rows, matching `curated` `raw_inbox` rows, and `10,000` `curation_decisions` rows via `pgx.CopyFrom` (overrideable via `MEM1_GIN_BENCH_ROWS=500000` for high-scale runs) whose `target_memory_id` values reference the seeded `memory_manifest` rows, plus one skewed `curated` `inbox_id` with `15` decisions to exercise per-ID truncation.
            *   Run `ANALYZE raw_inbox, memory_manifest, curation_decisions`.
            *   Acquire one pinned `*pgx.Conn` from `ServingPool`, open a `BEGIN READ ONLY` transaction, execute `SET LOCAL plan_cache_mode = force_generic_plan`, and run `EXPLAIN (ANALYZE, BUFFERS)` on the exact `UNNEST ... CROSS JOIN LATERAL` query (`LIMIT 11`) confirming `Bitmap Index Scan on idx_curation_decisions_inbox_gin`.
            *   Run `4` concurrent recall goroutines on the same store while measuring `50` `InspectInboxTx` calls for each batch size (`1`, `10`, `20`), asserting non-empty `Decisions` on curated items and `p95 <= 30 ms`.
    *   **Rationale:** Implements Technical Plan Section 5's GIN latency ceiling check as a repeatable, opt-in PostgreSQL 17 gate while keeping `make loadtest` unchanged and default seed times bounded.

16. [`README.md`](../../README.md) (**Modify**)
    *   **Type / Scope:** Top-Level Repository Blueprint Documentation
    *   **Proposed Changes:** Document the 5-tool MCP surface (`memory_write`, `memory_recall`, `memory_expand`, `memory_manage`, `memory_inspect`), the strict `memory_write` workspace-existence contract (`memory_manage(action="create_workspace")` or `POST /v1/workspaces`), and the single-team workspace-slug exposure boundary.
    *   **Rationale:** Keeps the repository blueprint accurate for operators and downstream agents.

*   **Phase 5 Checkpoint:** Full Verification Plan below.

### Verification Plan

Prerequisites for integration and load suites: a running PostgreSQL 17 instance reachable via a dedicated scratch `MEM1_TEST_DATABASE_URL` (the test helpers apply Migration `0001` automatically on startup).

*   **Compilation and Static Binary Check:**
    *   `make build && ldd bin/mem1` (must succeed and report `not a dynamic executable`).
*   **Static Analysis:**
    *   `go vet ./... && go vet -tags="integration load" ./tests/load/...` (zero warnings or errors).
*   **Offline Unit and Race Suite:**
    *   `go test -count=1 -race ./...` (passes all offline packages, including `internal/curation` `ClassifyDeadLetterError`, `internal/service` `ListWorkspaceRefs`/`InspectInbox`, `internal/httpapi` `fakeService`, and `internal/mcpserver/server_test.go` `tools/list` `<= 958`-token ceiling over the `798`-token baseline).
*   **PostgreSQL 17 Integration and Race Suite:**
    *   `make test-integration` (`go test -p 1 -tags=integration -race ./...` against `MEM1_TEST_DATABASE_URL`, verifying unknown-slug rejection, per-ID `LATERAL` isolation, shared-inbox hard-purge exclusion, `memory_manage(action="create_workspace")`, `memory_inspect` across all 5 states, zero SSE streams on `/mcp`, and `mcp-stdio` subprocess tests).
*   **Per-Package Statement Coverage Gate (`>= 80.0%`):**
    *   `go test -p 1 -tags=integration -coverprofile=coverage.out ./... && go tool cover -func=coverage.out` verifying `internal/storage`, `internal/curation`, `internal/retrieval`, `internal/mcpserver`, `internal/service`, and `internal/httpapi` all remain `>= 80.0%`.
*   **Load, Recall SLO, and Opt-In GIN Ceiling Gate:**
    *   `make loadtest` (`TestConcurrencyAndChaos` passes with `-race`, `TestRecallLatencySLO` stays `p95 <= 100 ms`).
    *   Opt-in GIN ceiling check: `go test -p 1 -timeout 10m -tags="integration load" -v -run TestInspectInboxGINLatencyCeiling ./tests/load/...` confirming `Bitmap Index Scan on idx_curation_decisions_inbox_gin` under `force_generic_plan` and `p95 <= 30 ms` at `MaxInspectInboxIDs` under concurrent recall load (optionally re-run with `MEM1_GIN_BENCH_ROWS=500000` for high-scale verification).

--------------------------------------------------------------------------------

*Drafted with EGM*

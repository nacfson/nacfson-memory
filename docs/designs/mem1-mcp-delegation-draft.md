# mem1 MCP Delegation Surface: Workspace Routing and Pipeline Feedback

*   **Author:** nacfson <nacfson@gmail.com>
*   **Status:** Draft
*   **Date:** 2026-11-28

--------------------------------------------------------------------------------

## Overview

`mem1` exposes four stateless MCP tools (`memory_write`, `memory_recall`, `memory_expand`, `memory_manage`) and one resource template (`mem1://workspaces/{id}/constitution`) over Streamable HTTP (`/mcp`, JSON responses, zero SSE) and `mem1 mcp-stdio`. `memory_write` already offloads curation asynchronously via `raw_inbox` and River, and proposed [mem1 v1.1](./mem1-v1.1-reliability-and-mcp-skills.md) already delivers client workflow instructions over SEP-2640 (`skill://mem1/SKILL.md`) plus metadata-only `slog` telemetry (`curation_llm_call`, `mcp_call`, `embed_call`) for external analytics.

This design addresses the two remaining gaps that force AI clients to guess or fly blind over MCP:

1.  **Client-side workspace routing and typo prevention:** Agents cannot list existing `workspace_id` slugs over MCP, while `memory_write` currently calls `EnsureWorkspace` unconditionally and silently creates a new project workspace on any valid slug typo. This design introduces agent-visible workspace discovery and deliberately supersedes v1's unconditional auto-provisioning on `memory_write` so typos fail fast instead of creating junk workspaces.
2.  **Post-write pipeline feedback for `inbox_id`:** After `memory_write` returns `{accepted, inbox_id, request_id, workspace_revision}`, MCP clients have no way to learn whether that `inbox_id` is still `pending`, was `curated` (and which memory or `noop` resulted), fell back to `provisional`, or moved to `dead_letter`.

Every surface addition is constrained by a narrowing rule: prefer extending the existing four-tool surface (read-only MCP Resources with a tool/`SKILL.md` fallback, optional parameters on existing tools, or v1.1 `SKILL.md` text) over adding net-new MCP tools. A new tool is permitted only where extending the existing surface provably fails across real MCP clients, and the design must state the exact per-turn token and tool-selection cost of whatever is added.

## The Problem

1.  **Blind workspace routing and silent junk-workspace creation:** Today `GET /v1/workspaces` requires `MEM1_ADMIN_TOKEN`, so MCP agents connected with `MEM1_AGENT_TOKEN` or `mem1 mcp-stdio` cannot discover which project workspaces exist. At the same time, `InsertInboxAndEnqueueTx` in `internal/storage/inbox.go` executes `EnsureWorkspace` unconditionally on every `memory_write` (specified in [mem1 v1](./mem1-v1-design.md)). If an agent guesses `payments-api` or mistypes `paymnts` when `payments` already exists, `mem1` silently inserts a new row into `workspaces`, commits the write into `raw_inbox` under the wrong slug, and strands those observations from every future `memory_recall` against `payments`.
2.  **No client-visible feedback after async `memory_write`:** `memory_write` returns an `inbox_id` as soon as the row commits to `raw_inbox`, leaving curation to background River workers. Because no MCP interface exposes `raw_inbox.status` or linked `curation_decisions`, an agent cannot verify whether a write succeeded, fell back to `provisional` during an LLM outage, resolved to `noop`, or moved to `dead_letter` (for example, after schema validation failure). Today that state is visible only through admin-only HTTP endpoints (`/v1/ops/dead-letters`, `/v1/ops/curation-decisions`, `/v1/memories/{id}/explain`).
3.  **Uneven MCP client capabilities and tool-bloat cost:** Adding net-new MCP tools increases JSON schema tokens injected on every turn and lowers model tool-selection accuracy. Conversely, relying solely on MCP Resources (`resources/list` / `resources/read`) fails on many AI clients (including web chat hosts and coding CLIs that do not expose MCP Resources directly to the model without manual user attachment). Any capability offered through a read-only resource must therefore either have a working fallback through existing tools or `SKILL.md` alone, or be treated as additive rather than the primary mechanism.
4.  **Workspace discovery changes the exposure boundary:** In single-tenant v1, `MEM1_AGENT_TOKEN` already permits reading and writing any valid `workspace_id`, so agent-visible workspace discovery grants no new write authority. However, it removes slug obscurity: on a shared single-team deployment, any connected or prompt-injected agent can enumerate every project slug (including sensitive codenames), and in a future multi-tenant v2 deployment, an unscoped workspace catalog would leak Tenant B's slugs to Tenant A unless scoped by `tenant_id`/RLS.

**Proposed Direction:** Keep `/mcp` stateless with JSON responses, add bounded agent-visible workspace discovery (minimal routing metadata only, with documented single-team and multi-tenant boundaries), replace v1's unconditional `EnsureWorkspace`-on-write with an explicit breaking contract that rejects unknown slugs by default while preserving a clear migration path for existing clients, and expose bounded per-`inbox_id` pipeline status over MCP without degrading `memory_recall` latency or adding unbudgeted tool-schema bloat. Specific wire mechanisms for discovery, write-time workspace creation, and `inbox_id` status are left open in `Open Questions` for explicit author architecture decisions in Step 3.

## Goals

*   **Agent-Visible Workspace Discovery Without `MEM1_ADMIN_TOKEN`:** MCP clients can discover existing workspaces (`workspace_id`, `kind`, `inherit_general`) without admin credentials and without relying on MCP Resource support alone (any resource-based exposure must include a working fallback over tools or `SKILL.md`, or be additive).
*   **Explicit Typo Prevention Superseding v1 Auto-Provisioning:** `memory_write` stops silently creating project workspaces on unknown slugs by default. Unknown slugs are rejected before `INSERT INTO raw_inbox`—preserving the PostgreSQL foreign key `raw_inbox.workspace_id REFERENCES workspaces(workspace_id)` so zero junk rows enter `workspaces` and zero rows enter `raw_inbox` for unknown slugs—with an explicit, documented contract for creating legitimate new workspaces and a migration path for existing v1 clients.
*   **Bounded Workspace Exposure Semantics:** Discovery returns only minimal routing fields (`workspace_id`, `kind`, `inherit_general`—no memory bodies, stubs, counts, or timestamps) and explicitly documents single-team slug-obscurity loss and the mandatory `tenant_id`/RLS scoping gate before multi-tenant v2.
*   **Post-Write `inbox_id` Pipeline Feedback Over MCP:** Given an `inbox_id` previously returned by `memory_write`, an MCP client can retrieve its current pipeline status (`pending`, `curated`, `provisional`, `dead_letter`, or not found / purged), along with the resulting curation decision outcome (`action`, `target_memory_id`, `target_version` when curated) or a bounded, secret-safe error summary when dead-lettered—never returning raw inbox content, redacted secrets, or purged data.
*   **Minimal Tool Surface With Quantified Per-Turn Cost:** Prefer read-only MCP Resources (with tool/`SKILL.md` fallback), optional parameters on existing tools, or v1.1 `SKILL.md` updates over net-new MCP tools. Add a new tool only where alternatives provably fail across clients. Quantify exact per-turn input-token overhead (`cl100k_base` schema tokens in `tools/list`) and tool-selection risk in the Technical Plan.
*   **Zero Regressions to v1 and v1.1 Invariants:** Preserve stateless HTTP `/mcp` with JSON responses and zero SSE streams, prefer zero new database migrations and zero new third-party Go dependencies, keep `<= 2,000`-token recall packing, maintain the `p95 <= 100 ms` recall SLO, and keep `>= 80%` per-package statement coverage.

## Non-Goals

*   **Cost, Token, or Usage Telemetry Over MCP:** Owned by v1.1 metadata-only `slog` events (`curation_llm_call`, `mcp_call`, `embed_call`) ingested by external analytics.
*   **Async Job Subscriptions, Push Notifications, or SSE Streams on `/mcp`:** `/mcp` stays stateless request/response JSON with `Tools.ListChanged = false`, `Resources.ListChanged = false`, and `Resources.Subscribe = false`.
*   **Stateful MCP Sessions or Interactive MCP Elicitation:** Out of scope; privileged `memory_manage` actions continue using PostgreSQL-backed single-use `confirmation_token`s.
*   **Re-Litigating Decided v1.1 Work:** Dead-letter `jsonb[]` scan fix, curator prompt typed `depends_on` example and split-vs-revise rule, batch/failed-attempt token accounting, SEP-2640 `skill://mem1/SKILL.md` delivery, and optional coding-CLI hooks guide (`docs/guides/hooks.md`) remain as decided.
*   **Multi-Tenant RBAC, Per-Workspace ACLs, or `tenant_id` Migrations:** Deferred to a dedicated v2 design; this document records the multi-tenant failure mode and release gate without adding multi-tenant schema or auth in v1.x.
*   **Multi-Workspace Fan-Out Recall or Automatic `> 64 KiB` Transcript Slicing:** Out of scope.
*   **Replaying, Retrying, or Deleting Dead-Lettered Inbox Rows Over MCP:** Clients may inspect `inbox_id` status and submit a corrected `memory_write`; operator dead-letter management remains on `/v1/ops/dead-letters` and `mem1 dead-letters`.

## Open Questions

None. All three architectural questions were resolved by the author prior to drafting the Technical Plan.

## Critical User Journeys (CUJs)

### CUJ 1: Agent Discovers Valid Workspaces Before Routing a Memory

*   **Given:** A single-tenant `mem1` instance with workspaces `'general'`, `'payments'`, and `'auth'`. An AI client connects over HTTP `/mcp` (with `MEM1_AGENT_TOKEN`, no `MEM1_ADMIN_TOKEN`) or `mem1 mcp-stdio` in a host that does not expose MCP Resources directly to the model.
*   **When:** The agent needs to route a project decision and checks which workspaces exist before calling `memory_write` or `memory_recall`.
*   **Then:**
    *   The client retrieves the workspace catalog (`[{workspace_id, kind, inherit_general}]`) through the supported non-resource path (and optionally via an additive MCP Resource if the host supports Resources) with zero memory bodies, stubs, counts, or timestamps leaked.
    *   The agent routes the write to `'payments'` instead of inventing `'payments-api'`.

### CUJ 2: Typo in `memory_write` Is Rejected Without Creating a Junk Workspace or Stranded `raw_inbox` Row

*   **Given:** A `mem1` instance containing `'general'` and `'payments'`, running with the new strict-routing write contract that supersedes v1's unconditional `EnsureWorkspace`.
*   **When:** An agent calls `memory_write` with `workspace_id: "paymnts"` (a typo) and does not explicitly request workspace creation.
*   **Then:**
    *   `memory_write` fails before `INSERT INTO raw_inbox` with an actionable JSON-RPC error indicating that workspace `"paymnts"` does not exist (and directing the caller to check existing workspaces or use the explicit workspace-creation path).
    *   Zero rows are inserted into `workspaces`, zero rows are inserted into `raw_inbox`, and zero River curation jobs are enqueued.
    *   Because `raw_inbox.workspace_id` has a `NOT NULL REFERENCES workspaces(workspace_id)` foreign key, PostgreSQL also enforces that no `raw_inbox` row can exist for an unknown slug.

### CUJ 3: Client Inspects Pipeline Outcome of a Previous `inbox_id`

*   **Given:** An agent called `memory_write` for workspace `'payments'` and received `inbox_id` `U1` (still `pending`), `U2` (curated into `memory_id` `M1` v2 via `revise`), `U3` (curated as `noop`), `U4` (fell back to `provisional` during a `Curator` outage), and `U5` (bisected and marked `dead_letter` after 3 failed validation attempts). A sixth `inbox_id` `U6` was physically removed by `hard_purge`.
*   **When:** The client queries pipeline feedback over MCP for each `inbox_id`.
*   **Then:**
    *   `U1` reports `status: "pending"` with no committed decisions yet.
    *   `U2` reports `status: "curated"` with the committed decision (`action: "revise"`, `target_memory_id: M1`, `target_version: 2`).
    *   `U3` reports `status: "curated"` with `action: "noop"` and no target memory.
    *   `U4` reports `status: "provisional"` (noting provisional fallback pending replay).
    *   `U5` reports `status: "dead_letter"` with a bounded, secret-safe error summary (never returning raw inbox content or leaked credentials).
    *   `U6` (and any unknown UUID) returns an explicit not-found result rather than exposing purged rationales or content.
    *   Concurrent `memory_recall` requests remain unaffected within `p95 <= 100 ms` and `<= 2,000` tokens.

### CUJ 4: Existing v1 Client Upgrades Under the Deliberate `memory_write` Contract Change

*   **Given:** An existing v1 client or script that previously relied on `memory_write` auto-provisioning a brand-new project workspace on its first write, alongside existing workspaces (`'general'`, `'payments'`).
*   **When:** The operator upgrades the `mem1` binary with zero database migrations.
*   **Then:**
    *   Writes to `'general'` and all already-existing project workspaces continue working without modification.
    *   Writes to a non-existent workspace slug fail explicitly under the new contract rather than silently creating a workspace, with a documented migration path (pre-provisioning workspaces via `POST /v1/workspaces`, or following the explicit creation mechanism chosen in Question 2) and zero orphaned `raw_inbox` rows.

--------------------------------------------------------------------------------

## Technical Plan (Architecture)

All changes stay inside the existing single-binary Go + PostgreSQL 17 architecture with **zero new database migrations**, **zero new third-party Go dependencies**, and **stateless HTTP `/mcp` JSON responses (zero SSE streams)**. Two author-floated extensions—per-connection default workspace routing and a background dream/reconciliation pass—are out of scope here and recorded as deferred alternatives in `Alternatives Considered`.

### 1. Component Topology & Data Flow

```text
+------------------------------------------------------------------------------+
| MCP Clients (Web Assistants, Desktop Clients, Coding CLIs)                   |
|  Tools (5): memory_write | memory_recall | memory_expand | memory_manage     |
|             | memory_inspect (ReadOnlyHint: true — advisory hint only)       |
|  Additive Resources (optional for Resource-capable hosts):                   |
|             mem1://workspaces/{id}/constitution | mem1://workspaces          |
|             mem1://inbox/{id} | skill://mem1/SKILL.md (v1.1 SEP-2640)        |
+--------------------------------------+---------------------------------------+
                                       | Stateless JSON-RPC (HTTP /mcp or stdio)
                                       | Auth: MEM1_AGENT_TOKEN (no admin token)
                                       v
+------------------------------------------------------------------------------+
| internal/mcpserver                                                           |
|  - memory_inspect(target="workspaces" | "inbox") -> MemoryService            |
|  - memory_write -> strict workspace existence check (no EnsureWorkspace)     |
|  - memory_manage(action="create_workspace", inherit_general?) -> no token    |
|  - Additive resource handlers: mem1://workspaces, mem1://inbox/{id}          |
|  - Dead-letter classifier: last_error -> fixed {error_code, field_hint}      |
|  - Metadata-only slog event: mcp_call (no payloads or raw last_error)        |
+----------------------+-----------------------------------+-------------------+
                       |                                   |
                       v                                   v
+------------------------------------------+  +--------------------------------+
| ServingPool (28 conns serve / 4 stdio,   |  | CurationPool (6 serve / 2      |
| statement_timeout = 100 ms)              |  | stdio, timeout = 5000 ms)      |
|  - memory_recall (p95 <= 100 ms SLO)     |  |  - memory_manage               |
|  - memory_write (check workspaces,       |  |    (incl. create_workspace)    |
|    INSERT raw_inbox + River enqueue)     |  |  - River curation workers      |
|  - memory_inspect:                       |  |  - Admin /v1/* endpoints       |
|    * workspaces: SELECT ... LIMIT N+1    |  |                                |
|    * inbox: PK raw_inbox + GIN           |  |                                |
|      curation_decisions (1..20 IDs)      |  |                                |
+----------------------+-------------------+  +----------------+---------------+
                       |                                       |
                       v                                       v
+------------------------------------------------------------------------------+
| PostgreSQL 17 (Existing Migration 0001 Schema — Zero New Tables/Migrations)  |
|  workspaces (PK workspace_id) | raw_inbox (PK inbox_id, FK workspace_id)     |
|  curation_decisions (GIN idx_curation_decisions_inbox_gin on inbox_ids)      |
+------------------------------------------------------------------------------+
```

### 2. Shared Read-Only Inspection Tool (`memory_inspect`) and Additive Resources

Workspace discovery and `inbox_id` pipeline feedback share **one** read-only MCP tool (`memory_inspect`), keeping the MCP tool count at **5** instead of adding two separate tools.

*   **Tool registration and advisory annotation (`internal/mcpserver/server.go`):**
    *   Register `memory_inspect` with `Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}` (verified on `github.com/modelcontextprotocol/go-sdk v1.8.0`).
    *   **Security note on `ReadOnlyHint`:** `ReadOnlyHint: true` is strictly an **advisory auto-approval hint** for MCP hosts—it is **not** a security control. Server-side read-only safety is enforced by `BEGIN READ ONLY` PostgreSQL transactions, `MEM1_AGENT_TOKEN` authentication, strict field projections, and bounded query limits.
    *   Under `MEM1_MAX_INFLIGHT` saturation (`IsInflightSaturated(ctx)`), `memory_inspect` returns JSON-RPC `-32053` (`service_unavailable`) rather than competing with fail-open `memory_recall`.

*   **Input contract (`InspectInput`):**
    ```go
    type InspectInput struct {
        Target   string   `json:"target" jsonschema:"Read-only inspection target: 'workspaces' or 'inbox'"`
        Limit    int      `json:"limit,omitempty" jsonschema:"Max workspaces to return when target='workspaces' (1..200, default 50)"`
        InboxIDs []string `json:"inbox_ids,omitempty" jsonschema:"1..20 inbox UUIDs returned by memory_write when target='inbox'"`
    }
    ```
    *   `target == "workspaces"`: rejects non-empty `inbox_ids` with `-32602`; defaults `limit <= 0` to `50` and rejects `limit > 200` (or `< 0`) with `-32602`.
    *   `target == "inbox"`: rejects `len(inbox_ids) == 0`, `len(inbox_ids) > MaxInspectInboxIDs` (initially `20`, subject to the measured GIN ceiling in Section 5), or any malformed UUID with `-32602`; rejects non-zero `limit` with `-32602`. Deduplicates repeated UUIDs while preserving first-seen request order.
    *   Any other `target` value returns `-32602`.

*   **Mode 1 — Workspace Catalog (`target: "workspaces"`):**
    *   Executes a single `BEGIN READ ONLY` query on `ServingPool` against `workspaces` only (no join to `memory_manifest`):
        ```sql
        SELECT workspace_id, kind, inherit_general
        FROM workspaces
        ORDER BY (workspace_id <> 'general'), workspace_id ASC
        LIMIT $1
        ```
        passing `limit + 1` as `$1`. If `len(rows) > limit`, trims to `limit` and sets `truncated = true`.
    *   Returns `{target: "workspaces", workspaces: [{workspace_id, kind, inherit_general}], truncated: bool}`.
    *   Exposes zero memory bodies, summary stubs, `active_count`, revision watermarks, or timestamps.

*   **Mode 2 — Pipeline Feedback (`target: "inbox"`):**
    *   Executes one `BEGIN READ ONLY` transaction on `ServingPool` (`statement_timeout = 100ms`):
        1.  **Query 1 (`raw_inbox` PK lookup):**
            ```sql
            SELECT inbox_id, workspace_id, status, COALESCE(last_error, ''), occurred_at, ingested_at
            FROM raw_inbox
            WHERE inbox_id = ANY($1::uuid[])
            ```
            Never selects `raw_inbox.content` or `content_sha256`.
        2.  **Missing / hard-purged rows:** Any requested `inbox_id` absent from Query 1 (including rows deleted by `HardPurgeTx`) is emitted as `{inbox_id, status: "not_found"}` with no `workspace_id`, no timestamps, and no `curation_decisions` lookup—preventing exposure of redacted `[PURGED]` audit entries or workspace membership for purged items.
        3.  **Query 2 (`curation_decisions` GIN lookup, skipped if no found rows are `'curated'` or `'provisional'`):**
            ```sql
            SELECT d.matched_inbox_id, d.action, d.target_memory_id, d.target_version, d.created_at
            FROM (
                SELECT
                    u.inbox_id AS matched_inbox_id,
                    cd.action,
                    cd.target_memory_id,
                    cd.target_version,
                    cd.created_at,
                    ROW_NUMBER() OVER (
                        PARTITION BY u.inbox_id
                        ORDER BY cd.created_at DESC, cd.decision_id DESC
                    ) AS rn
                FROM curation_decisions cd
                CROSS JOIN LATERAL unnest(cd.inbox_ids) AS u(inbox_id)
                WHERE cd.inbox_ids && $1::uuid[]
                  AND u.inbox_id = ANY($1::uuid[])
            ) d
            WHERE d.rn <= 11
            ORDER BY d.matched_inbox_id, d.rn ASC
            ```
            where `$1` contains **only** the found `inbox_id`s whose `raw_inbox.status IN ('curated', 'provisional')`. Never selects `curation_decisions.rationale`, `provider_name`, `model_name`, or token counts. Keeps at most `10` decisions per `inbox_id`; if `rn == 11` appears for an item, sets `decisions_truncated: true` on that item.
        4.  **Dead-letter classification (zero free-form `last_error` text):** When `raw_inbox.status == 'dead_letter'`, Go classifies `last_error` into fixed enum values `{error_code, field_hint}` using deterministic substring/prefix matching against the exact errors produced by `internal/curation/compiler.go` (`CompileRawPlan`) and `internal/curation/interfaces.go` (`ValidatePlan`):

            | Stored `raw_inbox.last_error` Pattern | `error_code` | `field_hint` |
            | :--- | :--- | :--- |
            | Prefix `malformed curator plan` (`ErrMalformedPlan`), JSON decode/type error (`field depends_on...`) | `schema_mismatch` | `depends_on` (if `depends_on` or `expected_to_rev` mentioned), else `unknown` |
            | `body has ... tokens` or `empty body` | `validation_failed` | `body_too_long` |
            | `depends_on`, `self-dependency`, or DAG cycle error | `validation_failed` | `depends_on` |
            | `topic_key` (invalid format, duplicate create, active collision) | `validation_failed` | `topic_key` |
            | `workspace 'general' only permits`, `working durability in 'general'`, or `constitution` | `validation_failed` | `general_policy` |
            | `invalid summary_stub` | `validation_failed` | `summary_stub` |
            | `plan covered ... of ...`, `missing inbox_ids`, or `unclaimed inbox_id` | `validation_failed` | `completeness` |
            | `target_memory_id` | `validation_failed` | `target_memory_id` |
            | Other `plan validation failed` (`ErrPlanValidation`) | `validation_failed` | `unknown` |
            | HTTP/network timeout, `429`, `5xx`, or provider error | `provider_error` | `unknown` |
            | Any unrecognized string | `unknown` | `unknown` |

            Free-form `raw_inbox.last_error` text is **never** serialized into MCP responses or `mcp_call` logs. Operators continue inspecting verbatim error strings via admin `GET /v1/ops/dead-letters` and `./bin/mem1 dead-letters`.

    *   **Output shape (`InspectInboxItem`):**
        ```go
        type InspectDecision struct {
            Action         string     `json:"action"`
            TargetMemoryID *uuid.UUID `json:"target_memory_id,omitempty"`
            TargetVersion  *int       `json:"target_version,omitempty"`
            CreatedAt      time.Time  `json:"created_at"`
        }

        type InspectInboxItem struct {
            InboxID            uuid.UUID         `json:"inbox_id"`
            WorkspaceID        string            `json:"workspace_id,omitempty"`
            Status             string            `json:"status"` // pending | curated | provisional | dead_letter | not_found
            OccurredAt         *time.Time        `json:"occurred_at,omitempty"`
            IngestedAt         *time.Time        `json:"ingested_at,omitempty"`
            Decisions          []InspectDecision `json:"decisions,omitempty"`
            DecisionsTruncated bool              `json:"decisions_truncated,omitempty"`
            ErrorCode          string            `json:"error_code,omitempty"`
            FieldHint          string            `json:"field_hint,omitempty"`
        }
        ```

*   **Additive Read-Only MCP Resources (Never the Sole Mechanism):**
    *   `mem1://workspaces` (static resource registered via `srv.AddResource`, `MIMEType: "application/json"`): calls the same `ServingPool` catalog method with `limit = 50` and returns `{workspaces, truncated}`.
    *   `mem1://inbox/{id}` (resource template registered via `srv.AddResourceTemplate`, `MIMEType: "application/json"`): parses UUID `{id}` and calls the same `ServingPool` single-ID status lookup; returns `mcp.ResourceNotFoundError(uri)` if `{id}` is invalid or `status == "not_found"`.
    *   Clients that do not expose MCP Resources directly to models use `memory_inspect` for both operations without relying on Resource attachment.

### 3. Deliberate Breaking Change to `memory_write` and `memory_manage(action="create_workspace")`

*   **Removing unconditional `EnsureWorkspace` from `memory_write` (`internal/storage/inbox.go`):**
    *   In v1 (`docs/designs/mem1-v1-design.md`), `InsertInboxAndEnqueueTx` calls `EnsureWorkspace(ctx, tx, params.WorkspaceID)` on every write. This design **deliberately supersedes** that behavior for project workspaces.
    *   Inside `InsertInboxAndEnqueueTx` (`ServingPool` transaction):
        *   If `params.WorkspaceID == "general"`, keep `EnsureWorkspace` for `'general'` (which is already seeded by Migration `0001`).
        *   For all project workspace slugs (`params.WorkspaceID != "general"`), execute:
            ```sql
            SELECT manifest_revision FROM workspaces WHERE workspace_id = $1
            ```
            **before** `INSERT INTO raw_inbox`.
        *   If `pgx.ErrNoRows`, roll back the transaction and return a new typed sentinel error `storage.ErrWorkspaceNotFound` (wrapping `storage.ErrNotFound`), mapped in `internal/mcpserver/server.go` to JSON-RPC `-32022` with message:
            `workspace_not_found: workspace "<slug>" does not exist; call memory_inspect(target="workspaces") to list existing workspaces or memory_manage(action="create_workspace") to create a new project workspace`.
    *   **Invariant on `raw_inbox` rows for unknown slugs:** Because the existence check runs before `INSERT INTO raw_inbox` and PostgreSQL Migration `0001` already defines `raw_inbox.workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id)`, rejected writes create **0** rows in `workspaces`, **0** rows in `raw_inbox`, and **0** River jobs. Existing `raw_inbox` rows already reference valid `workspaces` rows and cannot be orphaned by this change.

*   **Explicit workspace creation on `memory_manage` (`internal/mcpserver/server.go`):**
    *   Extend `ManageInput` with one optional parameter:
        ```go
        InheritGeneral string `json:"inherit_general,omitempty" jsonschema:"Inheritance policy for action='create_workspace': constitution_and_durable (default), constitution_only, or none"`
        ```
    *   Add `case "create_workspace":` in `handleManage`:
        *   Requires **no `confirmation_token`** (requiring an admin-minted token would defeat MCP-only project onboarding for clients without `MEM1_ADMIN_TOKEN`).
        *   Validates `in.WorkspaceID` and optional `in.InheritGeneral` (defaulting empty to `"constitution_and_durable"`); rejects `workspace_id == "general"` (`-32022` conflict) and invalid slugs or `inherit_general` values (`-32602`).
        *   Calls existing `svc.CreateWorkspace` (`CurationPool`). Duplicate workspace slugs return `storage.ErrConflict` -> JSON-RPC `-32022` (`workspace "<slug>" already exists`).
        *   On success, returns `ManageOutput` with `WorkspaceID: ws.WorkspaceID`, `InheritGeneral: ws.InheritGeneral`, `Status: "created"`, and `MemoryID: nil` (`*uuid.UUID` with `omitempty` so all 6 existing `memory_manage` actions continue serializing `"memory_id": "<uuid>"` identically on the wire).

*   **v1 Client Migration Story:**
    *   **Zero-migration binary upgrade:** Deploying this change requires replacing the `mem1` binary with no SQL migrations and no data backfill.
    *   **Backward-compatible steady state:** Every existing client writing to `'general'` or any already-existing project workspace continues working with zero changes.
    *   **Deliberate breaking change on first-time slugs:** Any existing client, script, or internal test/eval harness that previously relied on `memory_write` auto-provisioning a brand-new project slug will now receive `-32022 workspace_not_found`. Migration options for callers:
        1.  Operators pre-provision project workspaces once via `POST /v1/workspaces` (`MEM1_ADMIN_TOKEN`), or
        2.  MCP agents inspect existing slugs via `memory_inspect(target="workspaces")` and call `memory_manage(action="create_workspace", workspace_id=...)` once when intentionally starting a new project.
        3.  Internal Go callers (`eval/runner.go` and existing integration tests that write into fresh project slugs) are updated in the implementation plan to call `CreateWorkspace` explicitly before `IngestWrite`.
    *   **Rollback:** Reverting to the previous `mem1` binary restores v1 auto-provisioning with zero schema rollback.

### 4. Workspace Discovery Exposure Boundaries (Single-Team vs. Multi-Tenant v2)

*   **What is exposed:** Both `memory_inspect(target="workspaces")` and `mem1://workspaces` return only `{workspace_id, kind, inherit_general}` plus `truncated`. They omit `active_count`, `manifest_revision`, `constitution_revision`, `created_at`, `updated_at`, memory stubs, and memory bodies.
*   **Single-tenant / single-team failure mode:** In v1, `MEM1_AGENT_TOKEN` already grants instance-wide read/write authority over every workspace, so discovery adds zero new write permissions. However, it removes **slug obscurity**: any agent (or prompt-injected session) holding `MEM1_AGENT_TOKEN` can enumerate all project slugs on a shared team server and then target `memory_recall` against slugs it did not previously know. Teams deploying `mem1` on a shared server must treat `MEM1_AGENT_TOKEN` as instance-wide read/write access and avoid sensitive project codenames in `workspace_id` slugs.
*   **Multi-tenant v2 release blocker:** An unscoped `SELECT workspace_id, kind, inherit_general FROM workspaces` or unscoped `raw_inbox` lookup by `inbox_id` cannot ship in a hosted multi-tenant deployment—Tenant A would enumerate Tenant B's workspace slugs and could probe Tenant B's `inbox_id` status if an ID leaked. Multi-tenant v2 must enforce `tenant_id` isolation (PostgreSQL RLS or mandatory `WHERE tenant_id = $1` bound to the caller's scoped auth token) across `workspaces`, `raw_inbox`, and `curation_decisions` queries as a hard release gate before multi-tenant serving is enabled.

### 5. Performance Guardrails, Measured GIN Ceiling, and Pool-Crowding Fallback

*   **Condition 1 — Measured GIN Ceiling for `inbox_id` Batch Lookups:**
    *   `curation_decisions` has `idx_curation_decisions_inbox_gin` (`GIN (inbox_ids)`), and `memory_inspect(target="inbox")` runs on `ServingPool` (`statement_timeout = 100ms`).
    *   **Required pre-release measurement:** Against local PostgreSQL 17, seed `curation_decisions` at **10,000**, **100,000**, and **500,000** rows (each row carrying 1–32 UUIDs in `inbox_ids`), run `EXPLAIN (ANALYZE, BUFFERS)` to confirm `Bitmap Index Scan on idx_curation_decisions_inbox_gin` (no sequential scan), and run an integration load benchmark measuring p50/p95/p99 latency for `memory_inspect(target="inbox")` at batch sizes **1**, **10**, and **20** concurrently with `TestRecallLatencySLO`.
    *   **Hard ceiling rule:** Target `p95 <= 30 ms` for the maximum batch size (preserving `70 ms` headroom under `ServingPool`'s `100 ms` `statement_timeout` and ensuring `memory_recall` stays `p95 <= 100 ms`). If batch size `20` exceeds `p95 = 30 ms` at `500,000` rows, lower the `MaxInspectInboxIDs` constant and tool schema description to the largest measured batch size (`10` or `5`) that stays `<= 30 ms` rather than extending `statement_timeout` or allowing the recall SLO to slip.

*   **Condition 2 — `ServingPool` Crowding Fallback (Zero Wire-Contract Change):**
    *   Watch `GET /v1/ops/status` (`serving_pool.empty_acquire_count`, `acquired_conns`) and v1.1 `stderr` `mcp_call` logs (`tool="memory_inspect"` rate and `duration_ms`).
    *   If status polling begins crowding `memory_recall` on `ServingPool`, deploy either internal mitigation without altering any MCP tool name, parameter, or response field:
        1.  **Concurrency cap in `internal/mcpserver`:** Gate `memory_inspect` behind a bounded in-process semaphore (e.g., `MEM1_MAX_INFLIGHT_INSPECT`, default `8`) returning JSON-RPC `-32053` on saturation while leaving `memory_recall` unaffected; or
        2.  **Dedicated `InspectPool` in `internal/storage.Store`:** Split a small read-only `pgxpool` (`2–4` conns, `statement_timeout = 100ms`) exclusively for `memory_inspect` and `mem1://workspaces` / `mem1://inbox/{id}` behind `MemoryService`.

### 6. Per-Turn Token and Tool-Selection Cost Accounting

Measured against the current 4-tool `tools/list` schema in `internal/mcpserver/server.go` (`cl100k_base` BPE estimate for JSON Schema output generated by `modelcontextprotocol/go-sdk`):

| Surface Change | Tool Count Delta | Per-Turn `tools/list` Cost (`cl100k_base`) | Session-Once Cost (`SKILL.md`) | Tool-Selection Risk & Mitigation |
| :--- | :--- | :--- | :--- | :--- |
| Add `memory_inspect` (`target`, `limit`, `inbox_ids`, `ReadOnlyHint: true`) | `+1` (`4 -> 5`) | `~95–115` tokens/turn | — | Low confusion with `memory_recall` (content search) and `memory_expand` (memory body fetch) because `memory_inspect` only inspects workspace names and `inbox_id` pipeline states. Sharing one tool avoids a 6th tool (`~65–85` tokens saved vs. two separate tools). |
| Extend `memory_manage` (`action: "create_workspace"`, `inherit_general?`) | `0` | `~25–30` tokens/turn | — | Moderate risk of models confusing `action: "create"` (`constitution` memory, requires `confirmation_token`) with `action: "create_workspace"`. Mitigated by explicit parameter descriptions, distinct runtime validation errors, and `SKILL.md` rules. |
| Update `memory_write` description (workspace must already exist) | `0` | `~10–15` tokens/turn | — | Reduces blind-slug guesses before calling `memory_write`. |
| Additive MCP Resources (`mem1://workspaces`, `mem1://inbox/{id}`) | `0` | `0` tokens/turn | — | Zero `tools/list` cost; only read by Resource-capable hosts. |
| Update v1.1 `skill://mem1/SKILL.md` routing & feedback guidance | `0` | `0` tokens/turn | `~70–90` tokens (once/session) | Instructs agents to check `memory_inspect(target="workspaces")` before first project write, never call `create_workspace` for typos, and avoid tight-loop status polling. |
| **Total Delta** | **`+1` (`4 -> 5`)** | **`~130–160` tokens/turn** | **`~70–90` tokens/session** | Single new tool with clear read-only boundary; exact `tools/list` token count will be asserted in a `mcp_test.go` regression test using `curation.CountTokens`. |

### 7. Interaction with Proposed v1.1 `SKILL.md` and `slog` Telemetry

*   `internal/mcpserver/skills/mem1/SKILL.md` (specced in [mem1 v1.1](./mem1-v1.1-reliability-and-mcp-skills.md)) gains three concise rules (`<= 90` tokens):
    1.  Call `memory_inspect(target="workspaces")` when unsure which project slug exists before calling `memory_recall` or `memory_write`.
    2.  If `memory_write` returns `workspace_not_found`, call `memory_inspect(target="workspaces")` first to check for a typo; call `memory_manage(action="create_workspace")` only when starting a genuinely new project.
    3.  Use `memory_inspect(target="inbox", inbox_ids=[...])` only when confirmation of curation or diagnosis of a failed write is needed—never poll in a tight loop.
*   `memory_inspect` and the additive resource handlers emit the same v1.1 metadata-only `slog.Info("mcp_call", ...)` events (`tool`/`method`, `target`, `item_count`, `truncated`, `outcome`, `duration_ms`), logging zero inbox content, zero memory text, and zero `last_error` strings.

--------------------------------------------------------------------------------

## Alternatives Considered

### Alternative A: Extend `memory_manage` with Read-Only `action: "list_workspaces"`

*   **Pros:** Keeps the MCP tool count at 4, adds only `~15–25` tokens/turn to `tools/list`, and works proactively on clients that do not expose MCP Resources.
*   **Cons:** Mixes a read-only lookup into a 13-parameter mutation tool that also performs destructive `retire` and privileged `purge` actions, weakens static JSON-schema validation for `workspace_id` across mutating actions, and triggers unnecessary human approval prompts on MCP hosts that gate execution approval per tool name.
*   **Reason for Rejection:** Rejected by author: mixing read-only discovery into a destructive mutation tool breaks per-tool read-only auto-approval semantics in MCP hosts.

### Alternative B: Resource-Only Workspace Discovery (`mem1://workspaces`) with Reactive Fallback on Failed Calls

*   **Pros:** Adds `0` tokens/turn to `tools/list`, keeps the tool count at 4, and preserves strict read/write separation on `memory_manage`.
*   **Cons:** Many MCP clients do not expose MCP Resources directly to models without manual user attachment, forcing those clients into a reactive blind round-trip (triggering an error or empty recall first just to learn valid workspace slugs), and stuffing large slug lists into `memory_recall` responses competes with the `<= 2,000`-token packing cap.
*   **Reason for Rejection:** Rejected by author: agents must be able to look up the workspace list proactively before writing, with no reliance on failed calls or MCP Resource attachment.

### Alternative C: Two Separate Dedicated Read-Only Tools (`memory_workspaces` and `memory_inbox_status`)

*   **Pros:** Gives each lookup a narrow single-purpose input schema with no `target` discriminator field.
*   **Cons:** Increases the MCP tool count from `4` to `6` and raises per-turn `tools/list` overhead to `~155–190` tokens/turn instead of `~95–115` tokens/turn, expanding model tool-selection surface without adding capability.
*   **Reason for Rejection:** Rejected by author: workspace discovery and `inbox_id` pipeline status share one dedicated read-only tool (`memory_inspect`) to hold total tool count at 5.

### Alternative D: `create_workspace: true` Boolean Flag on `memory_write`

*   **Pros:** Keeps single-turn autonomous workspace creation on `memory_write` with `~15–20` extra `tools/list` tokens and no extra round-trip.
*   **Cons:** Keeps workspace provisioning on the auto-approved write tool, so a model that ignores `SKILL.md` and retries `workspace_not_found` by setting `create_workspace: true` still creates junk workspaces on typos.
*   **Reason for Rejection:** Rejected by author: a single boolean on an auto-approved write tool can still mint junk workspaces under a retry loop.

### Alternative E: Admin-Only Workspace Creation (`POST /v1/workspaces` Only)

*   **Pros:** Makes agent-created junk workspaces impossible even under prompt injection and adds minimal schema tokens (`~5–10` tokens/turn).
*   **Cons:** Removes all self-service workspace creation over MCP, blocking web chat and desktop clients that lack `MEM1_ADMIN_TOKEN` from starting a new project workspace and pushing users to misroute technical project notes into `'general'`.
*   **Reason for Rejection:** Rejected by author: admin-only creation blocks clients that do not hold `MEM1_ADMIN_TOKEN`.

### Alternative F: Single-ID `inbox_id` Lookup or `CurationPool` with Scrubbed Free-Form `last_error`

*   **Pros:** Single-ID lookup keeps the `curation_decisions` GIN query strictly single-key; routing to `CurationPool` (`5000 ms` timeout) isolates `ServingPool` from status polling and gives verbatim scrubbed error substrings.
*   **Cons:** Single-ID lookup forces N sequential MCP round-trips after a burst of N writes and coarse error codes alone omit actionable field hints; conversely, routing agent polling to `CurationPool` (only `6` conns in `serve` and `2` in `mcp-stdio`) risks starving River curation workers, and scrubbed free-form `last_error` strings can still echo non-secret validation fragments (such as rejected `topic_key` values or JSON snippets) over MCP.
*   **Reason for Rejection:** Rejected by author: bounded batch lookup (`1..20` IDs, subject to measured GIN ceiling) on `ServingPool` with fixed `{error_code, field_hint}` values avoids `CurationPool` starvation, supports multi-write checks in one call, and blocks free-form `last_error` text over MCP.

### Alternative G: Per-Connection Default Workspace Routing (Considered and Deferred)

*   **Pros:** Lets single-repo coding-CLI sessions bind a default workspace once (for example, via a `/mcp` query parameter, custom HTTP header, or `mem1 mcp-stdio --workspace=<slug>` flag) so the model does not pass `workspace_id` on every call.
*   **Cons:** Introduces implicit routing state that blurs the `'general'` vs. project workspace boundary (if the model omits `workspace_id` for a personal preference, it silently lands in the bound project workspace), does not fit multi-project web chat hosts sharing a single `/mcp` endpoint across conversations, and duplicates workspace configuration across HTTP headers, stdio CLI flags, and `SKILL.md`.
*   **Reason for Rejection:** Deferred by author: adds implicit-routing failure modes and cross-transport complexity; revisit only if measured friction after shipping explicit `memory_inspect` discovery justifies it.

### Alternative H: Background Dream / Reconciliation Pass (Considered and Deferred)

*   **Pros:** A scheduled background worker could periodically merge fragmented topics, retire stale working notes missed during incremental curation, and repair cross-topic inconsistencies asynchronously without foreground client cost.
*   **Cons:** Adds recurring LLM token spend on idle workspaces, introduces a new periodic River job that contends for `LockWorkspaceTx` and `CurationPool` connections against live `CurateWorkspaceWorker` batches, risks unintended edits to curator-verified memories without new user turns, and requires offline benchmark validation (`LongMemEval_S` / `MemoryAgentBench`) to verify quality improvement over baseline curation.
*   **Reason for Rejection:** Deferred by author: belongs in a separate background-curation design once baseline benchmark runs establish where incremental curation actually degrades, rather than expanding this MCP delegation change.

### Alternative I: MCP Cost/Usage Telemetry, Async Job Subscriptions/SSE, and Stateful Sessions/Elicitation

*   **Pros:** Could push live curation-completion events to connected clients or expose per-workspace token spend directly over MCP.
*   **Cons:** Duplicates v1.1 metadata-only `slog` telemetry (`curation_llm_call`, `mcp_call`, `embed_call`) designed for external analytics, while SSE streams, resource subscriptions, and stateful sessions violate stateless HTTP `/mcp` JSON responses, pin `MEM1_MAX_INFLIGHT` slots on idle connections, and require sticky sessions or shared session state across replicas.
*   **Reason for Rejection:** Rejected by author: out of scope; v1.1 `slog` events own telemetry, and `/mcp` remains stateless JSON request/response with zero SSE streams.

--------------------------------------------------------------------------------

## Non-Functional Requirements

*   **Security & Privacy:**
    *   **Advisory annotation boundary:** `mcp.ToolAnnotations{ReadOnlyHint: true}` on `memory_inspect` is an advisory hint for MCP host auto-approval UX, not a security control. Read-only enforcement relies on `BEGIN READ ONLY` transactions, `MEM1_AGENT_TOKEN` authentication, and minimal SQL projections.
    *   **Zero content or free-form error leakage:** Neither `memory_inspect` nor `mem1://workspaces` / `mem1://inbox/{id}` ever returns `raw_inbox.content`, `content_sha256`, `curation_decisions.rationale`, `memory_manifest.body`, `summary_stub`, or free-form `raw_inbox.last_error`. Missing and hard-purged `inbox_id`s return `status: "not_found"` without querying `curation_decisions`.
    *   **Workspace discovery exposure:** Single-team deployments lose slug obscurity across all agents sharing `MEM1_AGENT_TOKEN` (operators must not place confidential codenames in workspace slugs). Multi-tenant v2 deployments must enforce `tenant_id` / PostgreSQL RLS scoping on `workspaces`, `raw_inbox`, and `curation_decisions` before multi-tenant serving is enabled.
    *   **Zero-content telemetry:** `mcp_call` `slog` events for `memory_inspect`, `memory_manage(action="create_workspace")`, and additive resource reads log only identifiers, counts, outcomes, and durations—never user content or error strings.
*   **Performance & Latency:**
    *   **Bounded query shapes:** Workspace discovery caps `limit <= 200` (default `50`, `LIMIT N+1` truncation check) with zero joins to `memory_manifest`. Inbox inspection caps `inbox_ids <= 20` (lowered if the `10k`/`100k`/`500k`-row GIN benchmark exceeds `p95 = 30 ms`) and caps returned decisions at `10` per `inbox_id`.
    *   **SLO preservation and crowding fallback:** Both `memory_inspect` modes run under `ServingPool`'s `100 ms` `statement_timeout` and return `-32053` under `MEM1_MAX_INFLIGHT` saturation so fail-open `memory_recall` keeps `p95 <= 100 ms` and `<= 2,000` serialized tokens. If polling crowds `ServingPool`, internal `MEM1_MAX_INFLIGHT_INSPECT` throttling or a dedicated read-only `InspectPool` resolves contention with zero wire-contract change.
    *   **Bounded schema token overhead:** `tools/list` growth stays within `~130–160` `cl100k_base` tokens/turn (`4 -> 5` tools), guarded by a unit test assertion.
*   **Rollout & Rollback:**
    *   **Zero-migration binary update:** No SQL migration (`0002`) and no new third-party Go dependency.
    *   **Breaking change & rollback:** Writes to `'general'` and already-existing project workspaces stay compatible; first-time writes to unprovisioned project slugs deliberately fail with `-32022 workspace_not_found` until created via `memory_manage(action="create_workspace")` or `POST /v1/workspaces`. Rolling back requires only restoring the previous `mem1` binary.

--------------------------------------------------------------------------------

### Additional Resources

*   [mem1 v1 Design Specification](./mem1-v1-design.md)
*   [mem1 v1.1: Live-Eval Reliability Fixes and MCP Skills (SEP-2640)](./mem1-v1.1-reliability-and-mcp-skills.md)
*   [mem1 MCP Delegation Surface — Context Notes](./mem1-mcp-delegation-notes.md)
*   [Repository Blueprint](../../README.md)
*   `github.com/modelcontextprotocol/go-sdk v1.8.0` (`mcp.ToolAnnotations`, `AddResource`, `AddResourceTemplate`)

### Future Improvements

*   **Multi-Tenant Workspace and Inbox Scoping (v2 Blocker):** Bind `tenant_id` (PostgreSQL RLS or scoped `WHERE tenant_id = $1`) across `memory_inspect`, `mem1://workspaces`, `mem1://inbox/{id}`, `memory_write`, and `memory_manage(action="create_workspace")` before enabling multi-tenant hosting.
*   **Adaptive `ServingPool` Isolation:** Activate `MEM1_MAX_INFLIGHT_INSPECT` throttling or a dedicated `InspectPool` if production `serving_pool.empty_acquire_count` rises under `memory_inspect` polling.
*   **Per-Connection Default Workspace Routing (Deferred):** Revisit if single-repo coding-CLI telemetry shows recurring routing friction that `memory_inspect` + `SKILL.md` do not resolve, without compromising `'general'` vs. project separation.
*   **Background Dream / Reconciliation Pass (Deferred):** Evaluate after `LongMemEval_S` and `MemoryAgentBench` baselines quantify incremental curation gaps and justify recurring background LLM spend.

--------------------------------------------------------------------------------

## Detailed Implementation Plan

No database schema migrations (`0002`), no new third-party Go dependencies, and no file deletions are required. Note that `eval/runner.go` and `internal/httpapi/api_integration_test.go` already create their project workspaces explicitly before writing to `raw_inbox` and therefore require no changes.

### Target Files to Create/Modify

#### 1. [`internal/storage/jobs.go`](../../internal/storage/jobs.go) (Modify)

*   **Type / Scope:** Storage Layer Sentinel Errors
*   **Proposed Changes:** Define an exported sentinel error `ErrWorkspaceNotFound` (wrapping `ErrNotFound` via `fmt.Errorf("workspace not found: %w", ErrNotFound)` or checked via `errors.Is`) so callers distinguish missing-workspace rejection on `memory_write` from generic not-found errors without changing HTTP `404` behavior on `/v1/*`.
*   **Rationale:** Allows `internal/mcpserver` to emit a targeted JSON-RPC `-32022 workspace_not_found` remediation message guiding clients to `memory_inspect(target="workspaces")` and `memory_manage(action="create_workspace")` instead of a generic not-found error.

#### 2. [`internal/storage/workspaces.go`](../../internal/storage/workspaces.go) (Modify)

*   **Type / Scope:** Storage Layer Workspace Queries
*   **Proposed Changes:**
    *   Define `WorkspaceRef` (`WorkspaceID`, `Kind`, `InheritGeneral` — omitting `ActiveCount`, revision numbers, and timestamps).
    *   Add `ListWorkspaceRefs(ctx context.Context, db DBTX, limit int) ([]WorkspaceRef, bool, error)` executing `SELECT workspace_id, kind, inherit_general FROM workspaces ORDER BY (workspace_id <> 'general'), workspace_id ASC LIMIT $1` with `limit + 1`. When `len(rows) > limit`, slice to `limit` and return `truncated = true`.
*   **Rationale:** Provides a single-table, join-free, bounded workspace catalog query suitable for `ServingPool`'s `100 ms` statement timeout without exposing memory counts or timestamps over `MEM1_AGENT_TOKEN`.

#### 3. [`internal/storage/inbox.go`](../../internal/storage/inbox.go) (Modify)

*   **Type / Scope:** Storage Layer Inbox Write and Pipeline-Status Queries
*   **Proposed Changes:**
    *   In `InsertInboxAndEnqueueTx`, remove unconditional `EnsureWorkspace(ctx, tx, params.WorkspaceID)` for project workspaces (`params.WorkspaceID != WorkspaceGeneral`). Keep `EnsureWorkspace` only for `'general'` (seeded in Migration `0001`). For non-`'general'` slugs, run `SELECT manifest_revision FROM workspaces WHERE workspace_id = $1` before `INSERT INTO raw_inbox`; if `pgx.ErrNoRows`, roll back and return `fmt.Errorf("workspace %q: %w", params.WorkspaceID, ErrWorkspaceNotFound)`.
    *   Define `InboxRowStatus`, `InboxDecisionRecord`, and `InboxInspectRecord` structs, and implement `(s *Store) InspectInboxTx(ctx context.Context, inboxIDs []uuid.UUID, maxDecisionsPerID int) (map[uuid.UUID]InboxInspectRecord, error)` inside one `BEGIN READ ONLY` transaction on `ServingPool`:
        *   Query 1: `SELECT inbox_id, workspace_id, status, COALESCE(last_error, ''), occurred_at, ingested_at FROM raw_inbox WHERE inbox_id = ANY($1::uuid[])` (never selecting `content` or `content_sha256`).
        *   Query 2 (executed only for found `inbox_id`s whose `status IN ('curated', 'provisional')`): lateral `unnest(cd.inbox_ids)` query filtered by `cd.inbox_ids && $1::uuid[]` (using `idx_curation_decisions_inbox_gin`) and `ROW_NUMBER() OVER (PARTITION BY u.inbox_id ORDER BY cd.created_at DESC, cd.decision_id DESC) <= maxDecisionsPerID + 1`, projecting only `action`, `target_memory_id`, `target_version`, and `created_at` (never `rationale`).
*   **Rationale:** Enforces typo prevention before any `raw_inbox` or `workspaces` insert (backed by the existing FK) and provides atomic, bounded, read-only pipeline-status retrieval on `ServingPool` with zero new migrations.

#### 4. [`internal/storage/integration_test.go`](../../internal/storage/integration_test.go) (Modify)

*   **Type / Scope:** PostgreSQL 17 Integration Tests (Storage)
*   **Proposed Changes:**
    *   Update existing tests that write to fresh project slugs via `InsertInboxAndEnqueueTx` to call `CreateWorkspace` / `EnsureWorkspace` first.
    *   Add integration test cases verifying: (a) `InsertInboxAndEnqueueTx` on an unknown project slug returns `ErrWorkspaceNotFound` and inserts `0` rows into `workspaces` and `raw_inbox`; (b) `ListWorkspaceRefs` orders `'general'` first, returns minimal fields, and sets `truncated = true` when rows exceed `limit`; and (c) `InspectInboxTx` returns exact state across `pending`, `curated` (`create`/`revise`/`noop`), `provisional`, `dead_letter`, missing/hard-purged `inbox_id`s (absent from map, zero `curation_decisions` leakage), and `decisions_truncated` when `> 10` decisions reference one `inbox_id`.
*   **Rationale:** Verifies SQL behavior, foreign-key invariants, and purge safety against live PostgreSQL 17 while keeping `internal/storage` statement coverage `>= 80.0%`.

#### 5. [`internal/service/memory_service.go`](../../internal/service/memory_service.go) (Modify)

*   **Type / Scope:** Application Service Facade and Dead-Letter Classifier
*   **Proposed Changes:**
    *   Define constants `DefaultInspectWorkspaceLimit = 50`, `MaxInspectWorkspaceLimit = 200`, `MaxInspectInboxIDs = 20`, `MaxInspectDecisionsPerID = 10`, and response types `WorkspaceCatalogResult`, `InboxDecisionView`, `InboxStatusItem`, and `InspectInboxResult`.
    *   Add `ClassifyDeadLetterError(raw string) (errorCode, fieldHint string)` implementing the deterministic Technical Plan Section 2 mapping table so free-form `raw_inbox.last_error` text is converted to fixed enum values inside the service layer and never returned to MCP callers.
    *   Add `(s *MemoryService) ListWorkspaceRefs(ctx context.Context, limit int) (WorkspaceCatalogResult, error)` validating `limit` (`<= 0` -> `50`, `> 200` -> `storage.ErrInvalidInput`) and querying `ServingPool` via a `BEGIN READ ONLY` transaction on `pgBackend`.
    *   Add `(s *MemoryService) InspectInbox(ctx context.Context, inboxIDs []uuid.UUID) (InspectInboxResult, error)` validating `1 <= len(inboxIDs) <= MaxInspectInboxIDs` and non-nil UUIDs, deduplicating while preserving request order, calling `pgBackend.InspectInbox` on `ServingPool`, emitting `{InboxID, Status: "not_found"}` for missing/purged IDs, and attaching `ClassifyDeadLetterError` output only for `dead_letter` items.
    *   Extend internal `backend` interface and `pgBackend` with `ListWorkspaceRefs` and `InspectInbox`.
*   **Rationale:** Centralizes validation, deduplication, `ServingPool` routing, and zero-free-form-error classification in `MemoryService` so both MCP tool and additive MCP Resource handlers share one tested implementation.

#### 6. [`internal/service/memory_service_test.go`](../../internal/service/memory_service_test.go) and [`internal/service/memory_service_integration_test.go`](../../internal/service/memory_service_integration_test.go) (Modify)

*   **Type / Scope:** Unit and Integration Tests (Service)
*   **Proposed Changes:**
    *   Update `fakeBackend` in `memory_service_test.go` with `ListWorkspaceRefs` and `InspectInbox` stubs; add unit tests for `ListWorkspaceRefs` limit validation, `InspectInbox` batch-cap validation and UUID deduplication, and `ClassifyDeadLetterError` covering every error pattern from `CompileRawPlan` / `ValidatePlan` / provider errors plus sentinel strings proving raw error text never appears in returned `(errorCode, fieldHint)`.
    *   In `memory_service_integration_test.go`, pre-create project workspaces before calling `svc.IngestWrite`, and add an end-to-end test covering `CreateWorkspace` -> `IngestWrite` -> `InspectInbox` across `pending` and `not_found`.
*   **Rationale:** Locks service-layer validation, classifier determinism, and `>= 80.0%` coverage on `internal/service`.

#### 7. [`internal/curation/worker_integration_test.go`](../../internal/curation/worker_integration_test.go) and [`internal/curation/usage_integration_test.go`](../../internal/curation/usage_integration_test.go) (Modify)

*   **Type / Scope:** PostgreSQL 17 Integration Tests (Curation)
*   **Proposed Changes:** Pre-create test project workspaces (via `storage.CreateWorkspace` or `storage.EnsureWorkspace`) before calling `store.InsertInboxAndEnqueueTx` in existing curation integration test cases.
*   **Rationale:** Aligns existing curation integration tests with the deliberate breaking change that removes unconditional `EnsureWorkspace` from `InsertInboxAndEnqueueTx`.

#### 8. [`internal/mcpserver/server.go`](../../internal/mcpserver/server.go) (Modify)

*   **Type / Scope:** MCP Tool and Additive Resource Surface
*   **Proposed Changes:**
    *   Extend `mcpserver.Service` interface with `CreateWorkspace`, `ListWorkspaceRefs`, and `InspectInbox`.
    *   Define `InspectInput` (`target`, `limit`, `inbox_ids`) and `InspectOutput` (`target`, `workspaces`, `truncated`, `items`) and register the 5th MCP tool `memory_inspect` with `Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}` (documenting in code comments that `ReadOnlyHint` is an advisory auto-approval hint, not a security control). Enforce `IsInflightSaturated(ctx)` -> `-32053`, validate mutually exclusive parameters per `target`, and emit metadata-only `mcp_call` `slog` telemetry (zero payloads or `last_error` text).
    *   Register additive read-only MCP Resources: static `mem1://workspaces` (`srv.AddResource`, calling `svc.ListWorkspaceRefs(ctx, 50)`) and template `mem1://inbox/{id}` (`srv.AddResourceTemplate`, calling `svc.InspectInbox(ctx, []uuid.UUID{id})` and returning `mcp.ResourceNotFoundError(uri)` for invalid UUIDs or `status == "not_found"`).
    *   Update `memory_write` tool description to state that project workspaces must already exist, and map `storage.ErrWorkspaceNotFound` in `mapServiceErr` to JSON-RPC `-32022` with the explicit `workspace_not_found` remediation message.
    *   Update `ManageInput` to add optional `InheritGeneral string`, change `ManageOutput.MemoryID` to `*uuid.UUID` (`json:"memory_id,omitempty"`) and add `InheritGeneral string` (`json:"inherit_general,omitempty"`), and add `case "create_workspace":` in `handleManage` requiring no `confirmation_token` and calling `svc.CreateWorkspace`.
*   **Rationale:** Delivers the 5-tool MCP surface, additive resources, strict `memory_write` typo rejection, and explicit `memory_manage(action="create_workspace")` on both stateless HTTP `/mcp` and `mem1 mcp-stdio`.

#### 9. [`internal/mcpserver/mcp_test.go`](../../internal/mcpserver/mcp_test.go) (Modify)

*   **Type / Scope:** MCP Wire and Subprocess Integration Tests
*   **Proposed Changes:**
    *   Update any existing `memory_write` test calls targeting unprovisioned slugs to create the workspace first.
    *   Add wire tests over both Streamable HTTP `/mcp` (asserting zero SSE streams and `MEM1_AGENT_TOKEN` auth without admin token) and `mem1 mcp-stdio` verifying:
        *   `tools/list` returns exactly 5 tools, `memory_inspect` carries `readOnlyHint: true`, and `curation.CountTokens` on serialized `tools/list` stays within the documented `~130–160` token delta over the 4-tool baseline.
        *   `memory_inspect(target="workspaces")` returns minimal `{workspace_id, kind, inherit_general}` fields with `limit` and `truncated: true`, matching additive `mem1://workspaces`.
        *   `memory_write` on an unknown project slug returns `-32022 workspace_not_found` with `0` rows inserted in `workspaces` and `raw_inbox`; calling `memory_manage(action="create_workspace")` (without `confirmation_token`) succeeds and unblocks `memory_write`; duplicate slug or `'general'` returns `-32022` and invalid `inherit_general` returns `-32602`.
        *   `memory_inspect(target="inbox", inbox_ids=[...])` and additive `mem1://inbox/{id}` accurately report `pending`, `curated` (`revise`/`noop`), `provisional`, `dead_letter` (`{error_code, field_hint}`), and missing/hard-purged `not_found`, asserting that sentinel raw inbox content, audit rationales, and verbatim `last_error` strings never appear in responses or captured `slog` logs.
        *   Inflight saturation returns `-32053` on `memory_inspect` without degrading `memory_recall`.
*   **Rationale:** Proves full wire compliance, zero leakage, token-budget enforcement, and `>= 80.0%` coverage on `internal/mcpserver`.

#### 10. [`tests/load/concurrency_test.go`](../../tests/load/concurrency_test.go) (Modify)

*   **Type / Scope:** Load, Concurrency, and GIN Latency Ceiling Benchmark
*   **Proposed Changes:**
    *   Verify all load-test workspaces (`ws-0..ws-N`) are pre-created before `memory_write` workers start.
    *   Add `TestInspectInboxGINLatencyCeiling` (`//go:build integration && load`) seeding `curation_decisions` at `10,000`, `100,000`, and `500,000` rows (1–32 `inbox_ids` per row), asserting `EXPLAIN (ANALYZE, BUFFERS)` uses `Bitmap Index Scan on idx_curation_decisions_inbox_gin`, and measuring p50/p95/p99 latency for batch sizes `1`, `10`, and `20` concurrently with `TestRecallLatencySLO`. Fail with an explicit report if `p95 > 30 ms` at batch size `20` so `MaxInspectInboxIDs` is lowered before release rather than relaxing `ServingPool`'s `100 ms` timeout.
*   **Rationale:** Implements Gate 3 Condition 1 directly as a repeatable PostgreSQL 17 measurement gate and guards `memory_recall`'s `p95 <= 100 ms` SLO.

#### 11. `internal/mcpserver/skills/mem1/SKILL.md` (Modify — Coordinated with [mem1 v1.1](./mem1-v1.1-reliability-and-mcp-skills.md))

*   **Type / Scope:** Embedded SEP-2640 Agent Skill Asset
*   **Proposed Changes:** Add three concise rules (`<= 90` `cl100k_base` tokens) instructing MCP agents to (1) call `memory_inspect(target="workspaces")` before first project recall/write when uncertain of the slug, (2) check `memory_inspect(target="workspaces")` on `workspace_not_found` and call `memory_manage(action="create_workspace")` only for a genuinely new project, and (3) use `memory_inspect(target="inbox", inbox_ids=[...])` selectively rather than polling in a tight loop.
*   **Rationale:** Keeps workflow guidance aligned with the 5-tool surface and strict write contract across web chat, desktop, and coding-CLI clients.

#### 12. [`README.md`](../../README.md) (Modify)

*   **Type / Scope:** Top-Level Repository Blueprint Documentation
*   **Proposed Changes:** Document the 5-tool MCP surface (`memory_write`, `memory_recall`, `memory_expand`, `memory_manage`, `memory_inspect`), additive `mem1://workspaces` and `mem1://inbox/{id}` resources, the breaking change requiring pre-existing workspaces on `memory_write` (with `memory_manage(action="create_workspace")` or `POST /v1/workspaces`), and the single-team workspace-slug exposure boundary.
*   **Rationale:** Keeps the repository blueprint accurate for operators and downstream agents.

### Verification Plan

*   **Compilation and Static Binary Check:**
    *   `make build && ldd bin/mem1` (must succeed and report `not a dynamic executable`).
*   **Static Analysis:**
    *   `go vet ./... && go vet -tags="integration load" ./tests/load/...` (zero warnings or errors).
*   **Offline Unit and Race Suite:**
    *   `go test -count=1 -race ./...` (all packages pass, including `ClassifyDeadLetterError`, `ListWorkspaceRefs`, `InspectInbox`, and `tools/list` token-budget tests).
*   **PostgreSQL 17 Integration and Race Suite:**
    *   `make test-integration` against a dedicated scratch `MEM1_TEST_DATABASE_URL` (passing unknown-slug rejection with zero `workspaces`/`raw_inbox` inserts, `memory_manage(action="create_workspace")`, `memory_inspect` across all 5 states, sentinel zero-leak checks, and `mcp-stdio` subprocess tests).
*   **Per-Package Statement Coverage Gate (`>= 80.0%`):**
    *   Run `go test -tags=integration -coverprofile=coverage.out ./...` and verify `internal/storage`, `internal/curation`, `internal/retrieval`, `internal/mcpserver`, `internal/service`, and `internal/httpapi` all remain `>= 80.0%`.
*   **Load, Recall SLO, and GIN Ceiling Gate:**
    *   `make loadtest` plus `go test -tags="integration load" -v -run TestInspectInboxGINLatencyCeiling ./tests/load/...` confirming `Bitmap Index Scan on idx_curation_decisions_inbox_gin`, `p95 <= 30 ms` at the configured `MaxInspectInboxIDs` ceiling (at `500,000` `curation_decisions` rows), `TestRecallLatencySLO` `p95 <= 100 ms`, `<= 2,000` token packing, and zero SSE streams.

--------------------------------------------------------------------------------

*Drafted with EGM*

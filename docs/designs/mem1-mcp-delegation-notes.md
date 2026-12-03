# mem1 MCP Delegation Surface — Context Notes

*   **Author:** nacfson <nacfson@gmail.com>
*   **Date:** 2026-11-28
*   **Baseline:** `nacfson-memory` `main` at `abbf4c6` (`docs/designs/mem1-v1-design.md` accepted; `docs/designs/mem1-v1.1-reliability-and-mcp-skills.md` proposed)

## Overview

`mem1` exposes four stateless MCP tools (`memory_write`, `memory_recall`, `memory_expand`, `memory_manage`) and one resource template (`mem1://workspaces/{id}/constitution`) over HTTP `/mcp` and `mem1 mcp-stdio`. `memory_write` already hands curation off asynchronously to `raw_inbox` and River, and v1.1 already adds SEP-2640 workflow skill delivery (`skill://mem1/SKILL.md`) plus metadata-only `slog` telemetry.

Two concrete client-side pipeline gaps remain over MCP:

1.  **Client-side workspace routing:** AI clients cannot discover existing `workspace_id` slugs over MCP (`GET /v1/workspaces` requires `MEM1_ADMIN_TOKEN`), and `InsertInboxAndEnqueueTx` calls `EnsureWorkspace` on every `memory_write`. An agent that guesses a slug or makes a typo silently creates a junk workspace and strands observations away from the real project workspace.
2.  **Pipeline feedback after `memory_write`:** `memory_write` returns `{accepted, inbox_id, request_id, workspace_revision}`, after which the MCP client has no way to learn whether that `inbox_id` is still `pending`, was `curated` (and into which `memory_id` or `noop`), fell back to `provisional`, or moved to `dead_letter` (and why).

## Narrowing Rule & Cost Accounting

Prefer extending the existing four-tool surface—via read-only MCP Resources, optional parameters on existing tools, or v1.1 `SKILL.md` guidance—over adding a net-new MCP tool. Add a new tool only where every alternative fails for real MCP clients (for example, clients that do not expose MCP Resources to the model or cannot pass parameters through static resource URIs).

The design must state the exact per-turn input-token overhead (JSON schema tokens added to `tools/list` or resource/skill metadata) and tool-selection cost of every addition.

## Workspace Discovery Exposure & Failure Modes (Settled)

Today `GET /v1/workspaces` is admin-only (`MEM1_ADMIN_TOKEN`) and returns `WorkspaceSummary` rows: `workspace_id`, `kind`, `inherit_general`, `manifest_revision`, `constitution_revision`, `created_at`, `updated_at`, and `active_count`.

What agent-visible workspace discovery exposes beyond what an MCP caller can already touch:

*   **Authority boundary in v1 (single-tenant):** `mem1` v1 has no per-workspace ACLs and no `tenant_id`. Any caller authenticated with `MEM1_AGENT_TOKEN` (or connected via `mem1 mcp-stdio`) can already call `memory_recall` and `memory_write` against any valid `workspace_id` slug.
*   **What discovery still adds:** Without a catalog, a caller must already know a slug to probe it (security by obscurity). Exposing workspace discovery removes slug obscurity: any agent with `MEM1_AGENT_TOKEN` learns every existing project slug on the server. If fields beyond minimal routing metadata (`workspace_id`, `kind`, `inherit_general`) are included—such as `active_count`, `manifest_revision`, or `updated_at`—the caller also learns activity volume and recency across all projects.
*   **Failure mode — Single-team deployment:** On a shared single-team `mem1` instance where all team agents share one `MEM1_AGENT_TOKEN`, any agent (or prompt-injected session) can enumerate every project slug. If a team creates workspaces with sensitive project codenames (for example, `incident-payroll` or `reorg-q4`), listing all slugs exposes those names to every connected agent, and a prompt-injected agent can then target `memory_recall` against slugs it did not previously know. Mitigation in single-team scope: expose only the minimum routing fields (`workspace_id`, `kind`, `inherit_general`) with no memory bodies, stubs, counts, or timestamps, and document clearly that `MEM1_AGENT_TOKEN` grants instance-wide workspace visibility in single-tenant v1.
*   **Failure mode — Multi-tenant deployment (future v2):** In a hosted multi-tenant deployment, an unscoped workspace catalog becomes a direct cross-tenant information disclosure and horizontal privilege-escalation vector (Tenant A enumerates Tenant B's workspace slugs and probes them). Multi-tenant v2 must scope any workspace-discovery query strictly by authenticated `tenant_id` (via PostgreSQL RLS or mandatory `WHERE tenant_id = $1` bound to the caller's token) before multi-tenant serving is enabled; shipping an unscoped catalog into a shared multi-tenant instance without tenant scoping is a hard release blocker for v2.

## Goals vs. Non-Goals

*   **In-Scope Goals:**
    *   Allow MCP clients to discover valid existing workspaces without `MEM1_ADMIN_TOKEN` and prevent silent junk-workspace creation on `memory_write` typos.
    *   Allow MCP clients to check the curation pipeline outcome of a previously returned `inbox_id` (`pending`, `curated`, `provisional`, `dead_letter`, plus resulting `memory_id`/action or sanitized error summary when applicable).
    *   Keep the MCP surface minimal (prefer read-only MCP Resources, optional parameters on existing tools, or v1.1 `SKILL.md` text over adding tools; justify any new tool with concrete failure cases of alternatives).
    *   Quantify per-turn token overhead and tool-selection impact for the chosen design.
    *   Preserve all v1/v1.1 invariants: stateless HTTP `/mcp` with JSON responses (zero SSE), zero new DB migrations and zero new third-party Go dependencies preferred, `<= 2,000`-token recall packing, `p95 <= 100 ms` recall SLO, and `>= 80%` per-package test coverage.
*   **Out-of-Scope Non-Goals:**
    *   Cost/usage/token telemetry endpoints over MCP (owned by v1.1 `slog` events `curation_llm_call`, `mcp_call`, `embed_call`).
    *   Async job subscriptions, push notifications, or SSE streams on `/mcp`.
    *   Stateful MCP sessions or interactive MCP Elicitation.
    *   Re-litigating decided v1.1 items: dead-letter `jsonb[]` scan fix, curator prompt typed `depends_on` + split-vs-revise rule, batch/failed-attempt token accounting, SEP-2640 skills-over-MCP, and optional coding-CLI hooks guide.
    *   Multi-tenant RBAC, per-workspace ACLs, or `tenant_id` schema migrations (deferred to v2, though multi-tenant failure modes are explicitly documented).

## Codebase Tensions Flagged for Drafting

1.  **Breaking v1 auto-provisioning on `memory_write`:** `internal/storage/inbox.go` (`InsertInboxAndEnqueueTx`) currently calls `EnsureWorkspace(ctx, tx, params.WorkspaceID)` unconditionally, and `docs/designs/mem1-v1-design.md` specifies auto-provisioning on `memory_write`. Stopping silent junk-workspace creation on typos changes this contract for existing callers that rely on first-write workspace creation. The Technical Plan must present explicit options (e.g., opt-in creation flag on `memory_write`, explicit create action on `memory_manage`, or admin-only creation) to the author.
2.  **MCP Resource support across real AI clients:** Many MCP clients (including web chat assistants and several coding CLIs) expose MCP *Tools* automatically to the LLM while either ignoring MCP *Resources* or requiring manual user attachment. Choosing between a Resource-only design and a tool/parameter extension involves a direct trade-off between zero tool-schema token cost and client compatibility.
3.  **Pool and latency isolation for `inbox_id` lookups:** `raw_inbox` primary key lookup by `inbox_id` is `O(1)` (`PRIMARY KEY`), and `curation_decisions` has `idx_curation_decisions_inbox_gin` (`GIN (inbox_ids)`). The Technical Plan must specify which pool (`ServingPool` vs `CurationPool`) serves status lookups and bound response size/fields so `memory_recall` `p95 <= 100 ms` and `<= 2,000` token limits are unaffected, and ensure dead-letter error messages or purged inbox records do not leak redacted secrets or purged content.

## Alternatives Weighed

*   **MCP cost and token telemetry endpoints:** Rejected by author — v1.1 metadata-only `slog` events (`curation_llm_call`, `mcp_call`, `embed_call`) already feed external analytics without adding MCP tool surface or turning PostgreSQL into a billing store.
*   **Async job subscriptions / SSE / stateful MCP sessions / Elicitation:** Rejected by author — violates stateless HTTP `/mcp` with JSON responses, consumes `MEM1_MAX_INFLIGHT` slots on idle streams, and requires sticky sessions or shared state across replicas.
*   **Adding multiple specialized MCP tools by default:** Rejected by author — increases per-turn prompt token overhead and degrades model tool-selection accuracy; net-new tools are allowed only if extending existing tools, read-only MCP Resources, or `SKILL.md` provably fails.

## Key Decisions & Staging for Next Steps

During drafting (`docs/designs/mem1-mcp-delegation-draft.md`), the Technical Plan will resolve three architecture choices via explicit Author-decides gates before finalizing the plan:

1.  **Workspace discovery surface** (Resource vs. parameter/action on existing tool vs. dedicated tool, plus exact fields exposed).
2.  **Typo-prevention contract on `memory_write`** (how new project workspaces are legitimately created without allowing typos to silently create junk workspaces, and backward compatibility for existing clients).
3.  **Pipeline feedback surface for `inbox_id`** (Resource template vs. extending an existing tool vs. dedicated status tool, and what fields are returned for `pending`/`curated`/`provisional`/`dead_letter`/`purged` items).

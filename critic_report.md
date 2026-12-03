# Goldfish Review Report — Stage 7 (Critic Review)

**Target:** [docs/designs/mem1-v1-design.md](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md) (`FeatureRange`: Lines 1–650)  
**Standards & Lenses:** `feature-spec-standard.md` (`egm-design`, `egm-structural`), Style Goldfish vectors (`egm-style`)

## Reviewer Status

| Reviewer | Scope | Status |
| --- | --- | --- |
| `egm-design` | FeatureRange (Lines 1–650) | completed |
| `egm-structural` | FeatureRange (Lines 1–650) | completed |
| `egm-style` | FeatureRange (Lines 1–650) | completed |

## Prioritized Findings (Blockers -> Major -> Nits)

### 🔴 Blockers

#### [S7-F01] `raw_inbox` Idempotency Unique Index Never Deduplicates Retries — Severity: Blocker
* **Source Finding IDs:** `S7-design-1`
* **Reviewer Lens:** `egm-design`
* **Affected Scope:** [Technical Plan §3 (`raw_inbox`, `idx_raw_inbox_idempotency`)](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L195-L221), [§7A (`memory_write`)](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L468)
* **Discrepancy Description:** `raw_inbox` is partitioned by `RANGE (ingested_at)` (`DEFAULT now()`), forcing `idx_raw_inbox_idempotency` onto `(tenant_id, workspace_id, idempotency_key, ingested_at)`. Retried requests generate new `now()` timestamps and never trigger conflict deduplication (also failing across month boundaries).
* **Recommendation:** Extract idempotency keys into an unpartitioned `inbox_idempotency` table keyed by `PRIMARY KEY (tenant_id, workspace_id, idempotency_key)` storing `inbox_id`, `content_sha256`, and `created_at`, updated atomically inside the `raw_inbox` + `river.InsertTx` transaction (matching the pattern noted in [mem1-architecture-and-research-report.html](file:///home/nacfson/Projects/nacfson-memory/mem1-architecture-and-research-report.html#L1186)).

#### [S7-F02] `raw_inbox` `'processing'` State Causes Silent Message Loss on Worker Crash — Severity: Blocker
* **Source Finding IDs:** `S7-design-2`
* **Reviewer Lens:** `egm-design`
* **Affected Scope:** [Technical Plan §3 (`raw_inbox.status`, `idx_raw_inbox_pending`)](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L208-L217), [§5](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L433-L438)
* **Discrepancy Description:** Phase A moves rows from `'pending'` to `'processing'` and releases its DB connection before Phase B (external LLM/Embedder calls). On `SIGKILL`/OOM crash mid-Phase B, River restarts the job, which queries only `status = 'pending'`. With no `lease_expires_at` or reaper, crashed rows stay stranded in `'processing'` permanently.
* **Recommendation:** Keep rows in `'pending'` across Phases A and B (relying on River's single active workspace job guarantee) and transition atomically in Phase C, or add `lease_expires_at` + a stale-claim recovery query.

#### [S7-F03] Phase A/B/C TOCTOU Races Across Concurrent Workers and Manual `user_explicit` Edits — Severity: Blocker
* **Source Finding IDs:** `S7-design-3`
* **Reviewer Lens:** `egm-design`
* **Affected Scope:** [Technical Plan §2](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L165-L169), [§5](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L431-L442), [§7A (`memory_manage`)](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L471), [§7B](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L488-L492)
* **Discrepancy Description:** Because Phase B holds zero locks, manual `user_explicit` writes/edits/reverts/purges, `ReverifyDependentsJob`, and `ProvisionalReplaySweeper` can mutate `memory_manifest` mid-flight, causing Phase C to clobber manual edits, trip `CHECK`/FK errors (dead-lettering valid inbox batches), or resurrect purged content. Moreover, manual create/edit/revert paths call `Embedder`, yet the spec never assigns them away from `servingPool`'s `100 ms` timeout nor enforces pre-transaction embedding + CAS `expected_version`.
* **Recommendation:** Enforce optimistic version, `durability <> 'constitution'`, and `purged_records` re-checks inside Phase C; route manual embedding mutations to `curationPool` with pre-tx `Embedder` calls and CAS `expected_version`; and consolidate replay through `CurateWorkspaceJob`.

#### [S7-F04] Prompt-Injected `user_explicit` Escalation on `memory_manage` & Unauthenticated MCP Server — Severity: Blocker
* **Source Finding IDs:** `S7-design-4`
* **Reviewer Lens:** `egm-design`
* **Affected Scope:** [Goals](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L39), [Technical Plan §7A–7B](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L463-L475), [NFRs](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L611-L613)
* **Discrepancy Description:** `memory_manage` exposes `constitution` mutations and hard purges as an agent-callable MCP tool while only stating `"Requires source_authority = 'user_explicit'"` without server-side credential separation. Additionally, the Streamable HTTP MCP server (`MEM1_MCP_ADDR`, which web assistants must call remotely over HTTPS) specifies no Bearer/OAuth auth, no `Origin`/`Host` DNS-rebinding checks, and no server-side binding of caller `agent_id`.
* **Recommendation:** Enforce `Origin`/`Host` validation and Bearer/OAuth auth on Streamable HTTP MCP whenever bound or proxied externally, bind `agent_id` and `source_authority` from authenticated session credentials rather than tool arguments, and restrict `constitution`/`purge` mutations to operator APIs or explicit user-confirmation tokens.

#### [S7-F05] `workspace:general` + `inherit_general = 'constitution_only'` Catch-22 Drops Agent-Inferred Preferences — Severity: Blocker
* **Source Finding IDs:** `S7-design-5`
* **Reviewer Lens:** `egm-design`
* **Affected Scope:** [Goals](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L38-L39), [CUJ 3](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L85-L88), [§3 (`memory_manifest CHECK`)](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L246), [§6 (`Query 1`)](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L450)
* **Discrepancy Description:** Agent-observed personal preferences curated into `workspace:general` must land in `durable` or `working` (`constitution` requires `user_explicit`), yet project workspaces default to `inherit_general = 'constitution_only'` and Query 1 reads only `constitution` from `workspace:general`. Agent-learned user profile facts are therefore invisible from project workspaces and cross-project preference recalls.
* **Recommendation:** Expand `inherit_general` (e.g., `'constitution_and_durable'`) or define an explicit user promotion/approval flow for `workspace:general` candidates, and clarify which workspace `LongMemEval_S` queries target.

#### [S7-F06] Broken `hard_purge` Suppression (`purged_records`), Unindexed `raw_inbox` Cleanup, and `status = 'purged'` Contradiction — Severity: Blocker
* **Source Finding IDs:** `S7-design-6`
* **Reviewer Lens:** `egm-design`
* **Affected Scope:** [Technical Plan §3 (`memory_manifest.status`, `memory_citations`, `purged_records`)](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L232-L380), [§5](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L433), [§7B (`POST /v1/memories/{id}/purge`)](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L492)
* **Discrepancy Description:** `memory_manifest` has no `content_sha256` column, so hashing distilled LLM prose does not match `raw_inbox.content_sha256` checked against `purged_records` in Phase A; `POST /v1/memories/{id}/purge` also leaves `raw_inbox.content` and `curation_decisions.rationale` unredacted, contradicts `memory_manifest.status = 'purged'` by physically deleting rows, and triggers FK failures on `memory_citations`, `memory_edges`, and `supersedes_*` columns lacking `ON DELETE` clauses.
* **Recommendation:** Reconcile delete vs. tombstone semantics (add `ON DELETE CASCADE`/`SET NULL` or delete children + null self-FKs), collect cited `raw_inbox.content_sha256` hashes via `memory_citations` into `purged_records`, and delete/redact originating `raw_inbox` and `curation_decisions` text.

---

### 🟡 Majors

#### [S7-F07] Coupled-Topic Uniqueness Bug, `> 2,000`-Token Topic Bloat, and Missing `agent_private` Isolation — Severity: Major
* **Source Finding IDs:** `S7-design-7`
* **Reviewer Lens:** `egm-design`
* **Affected Scope:** [Technical Plan §3 (`memory_manifest`, `memory_embeddings`)](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L228-L319), [§6–7A](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L448-L470)
* **Discrepancy Description:** `idx_manifest_coupled_topic_active` lacks `CHECK ((visibility_scope = 'workspace' AND agent_id IS NULL) OR (visibility_scope = 'agent_private' AND agent_id IS NOT NULL))`, risking uncoupled per-agent rows on shared topics. Coupled topic bodies have no per-memory token cap (`> 2,000` tokens breaks `memory_expand`), `§6` omits `agent_private` filtering on Queries 1–4 and `memory_embeddings`, and `ProvisionalFallback` specifies no `topic_key` prefix avoiding collisions with verified entries.
* **Recommendation:** Enforce the `agent_id IS NULL` constraint on `'workspace'` rows, cap single-memory body size (`<= 1,500` tokens or paginated `memory_expand`), namespace provisional topic keys (`provisional:<inbox_id>`), and enforce `(visibility_scope, agent_id)` isolation end-to-end across Queries 1–4.

#### [S7-F08] Revision-Pinned `DEPENDS_ON` Bugs on `SUPERSEDES`, Minor `revise`, `revert`, and Cascade Fan-Out — Severity: Major
* **Source Finding IDs:** `S7-design-8`
* **Reviewer Lens:** `egm-design`
* **Affected Scope:** [CUJ 2](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L77-L81), [Technical Plan §3 (`memory_edges`)](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L322-L345), [§5](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L437-L438), [§6 (`Query 4`)](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L453)
* **Discrepancy Description:** `LookupOutgoing` joins obsolete `Mem A` rather than `Mem A'` after `SUPERSEDES`; routine additive `revise` edits (`v1 -> v2`) unnecessarily trigger `premise_drifted: true` and `ReverifyDependentsJob` cascades; `memory_edges` lacks uniqueness per `(from_memory_id, from_rev, to_memory_id, edge_type)` and `revert` edge-restoration rules; and cascade hops are uncapped.
* **Recommendation:** Resolve `superseded_by_memory_id` in `LookupOutgoing`, distinguish non-breaking revisions from premise-changing edits (or limit cascades), define edge versioning/uniqueness and in-place `expected_to_rev` updates on passing checks, and cap `ReverifyDependentsJob` depth (`<= 3`).

#### [S7-F09] Retrieval `<= 100 ms` SLO and Connection Pool Contradiction Under Remote `Embedder` — Severity: Major
* **Source Finding IDs:** `S7-design-9`
* **Reviewer Lens:** `egm-design`
* **Affected Scope:** [Open Questions](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L63), [Technical Plan §2](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L165), [§6](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L449-L453), [NFRs](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L616)
* **Discrepancy Description:** Remote `/v1/embeddings` calls (`80–300 ms`) conflict with the `<= 100 ms` recall deadline when no query-embedding cache or sub-100ms embedder timeout + lexical fallback is defined, and running Queries 1–3 in parallel consumes 3 `servingPool` connections per concurrent `memory_recall` (`~8–10` max concurrent recalls in a `24–32` pool).
* **Recommendation:** Bound remote query embedding with an LRU cache + short timeout falling back to lexical recall, and pipeline Queries 1–3 on 1 `servingPool` connection per request.

#### [S7-F10] Missing Token/Quota Economics, Single-Worker Burst Bottleneck, and Unspecified Operational Limits — Severity: Major
* **Source Finding IDs:** `S7-design-10`
* **Reviewer Lens:** `egm-design`
* **Affected Scope:** [Technical Plan §3](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L181-L213), [L368-L396](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L368-L396), [§5–§7B](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L433-L458), [L490](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L490)
* **Discrepancy Description:** Multiple quantitative limits are missing or inconsistent: single-workspace curation saturates well below `250–500` RPS; Phase A cites `topic_hint` coalescing absent from `raw_inbox`; `ProvisionalReplaySweeper` (`<= 10`/min) creates multi-hour replay tails; `hourly_token_budget` lacks pause-vs-fallback rules and a tenant-level time index; `constitution` overflow `summary_stub` entries lack a cap inside `<= 2,000` tokens; and `workspaces` lacks `general` check/auto-provisioning rules, pruned `revert` errors (`body_pruned = TRUE`), and HNSW/storage retention ceilings.
* **Recommendation:** Document curation throughput and LLM token/cost estimates, clarify `topic_hint` and `hourly_token_budget` behavior, strictly enforce `<= 2,000` tokens even over `constitution` stubs, and define `workspaces`, pruned `revert`, and storage-growth bounds.

#### [S7-F11] `memory_embeddings` Hardcodes `HALFVEC(1536)` & Omits `embedding_space_id` Re-Index Migration — Severity: Major
* **Source Finding IDs:** `S7-design-11`
* **Reviewer Lens:** `egm-design`
* **Affected Scope:** [Technical Plan §3 (`memory_embeddings`, `idx_embeddings_active_hnsw`)](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L306-L319), [§4 (`Embedder`)](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L408-L412), [§6 (`Query 2`)](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L451)
* **Discrepancy Description:** Hardcoding `HALFVEC(1536)` blocks switching to non-1536-dim models without DDL changes, and changing `MEM1_EMBED_SPACE_ID` hides all older embeddings from `Query 2` (`WHERE embedding_space_id = $current`) because no backfill worker exists.
* **Recommendation:** State the fixed `1536`-dim v1 boundary explicitly (or use untyped `HALFVEC` + per-space partial indexes) and add an embedding backfill workflow before switching `MEM1_EMBED_SPACE_ID`.

#### [S7-F12] Unenforceable Free-Tier URL Validation & Incomplete `SecretScrubber` Guardrails — Severity: Major
* **Source Finding IDs:** `S7-design-12`
* **Reviewer Lens:** `egm-design`
* **Affected Scope:** [Goals](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L42), [Technical Plan §2](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L163), [NFRs](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L609-L610)
* **Discrepancy Description:** Major providers serve both Free-Tier training-enabled keys and Paid Zero-Data-Retention keys on the same base URL, so startup URL checks cannot guarantee key billing/training tiers; furthermore, `SecretScrubber` is omitted from manual `user_explicit` writes and uses Shannon entropy without exemptions for Git SHAs, UUIDs, and hex digests.
* **Recommendation:** Narrow the URL check to known unauthenticated/free-only domains plus explicit operator ZDR config attestation, run `SecretScrubber` on manual writes too, and exclude benign developer hashes/UUIDs from entropy redaction.

#### [S7-F13] Missing Evaluation of Key Alternatives (`The Alternatives Rule`) — Severity: Major
* **Source Finding IDs:** `S7-design-13`
* **Reviewer Lens:** `egm-design`
* **Affected Scope:** [Alternatives Considered](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L512-L603)
* **Discrepancy Description:** Neither mutable coupled topic rows (`idx_manifest_coupled_topic_active`) vs. atomic fact nodes + read-time topic grouping nor `riverqueue/river` vs. `PGMQ` / zero-dependency `SKIP LOCKED` is evaluated under `Alternatives Considered`.
* **Recommendation:** Add explicit alternatives documenting trade-offs and rejection criteria for both decisions.

#### [S7-F14] Maintainer Attribution and Rejection Labeling in `Alternatives Considered` — Severity: Major
* **Source Finding IDs:** `S7-struct-2`, `S7-design-16` (part 1), `S7-style-13`
* **Reviewer Lenses:** `egm-structural`, `egm-design`, `egm-style`
* **Affected Scope:** [Alternatives Considered — Alternatives 1–18](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L512-L603)
* **Discrepancy Description:** Every entry uses `"Reason for Rejection: Rejected by author:"` (or `"Deferred by author:"` under `"Reason for Rejection:"`). Attributing rejections to the project author/maintainer without linking an issue, discussion, or PR violates **The Alternatives Rule**, doubles the rejection verb, and mislabels deferrals (`L562`, `L572`).
* **Recommendation:** Replace `"Reason for Rejection: Rejected by author:"` / `"Deferred by author:"` with `"**Decision & Rationale:** Rejected — ..."` / `"Deferred — ..."` stating technical/scope trade-offs directly (and linking [concepts_brief.md](file:///home/nacfson/Projects/nacfson-memory/concepts_brief.md) where appropriate).

#### [S7-F15] Heading Hierarchy Error & Cross-Section Bloat (`H3` Under NFRs, `Goals` Duplication, `Future Improvements`) — Severity: Major
* **Source Finding IDs:** `S7-struct-1`, `S7-style-6`
* **Reviewer Lenses:** `egm-structural`, `egm-style`
* **Affected Scope:** [Goals](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L35-L43), [Non-Functional Requirements](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L606), [Additional Resources](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L629-L636), [Future Improvements](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L638-L647)
* **Discrepancy Description:** `### Additional Resources` and `### Future Improvements` sit after a section divider (`L627`) as `H3` headings nested under `## Non-Functional Requirements` despite not being NFRs. `Goals` ([L35-L43](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L35-L43)) embeds long implementation paragraphs duplicating Sections 1–7, and `Future Improvements` ([L638-L647](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L638-L647)) duplicates `Non-Goals`/`Alternatives` with vague exit caveats (`"once API contracts stabilize"` — `CALIBRATE`/`DROP`).
* **Recommendation:** Promote `Additional Resources` and `Future Improvements` to `H2` (or prune redundant `Future Improvements` bullets into `Non-Goals`), trim `Goals` to concise outcomes, and replace vague exit caveats with concrete re-entry triggers.

#### [S7-F16] Fragmented Risks & Limits Coverage (`Feature Specification Standard`) — Severity: Major
* **Source Finding IDs:** `S7-struct-3`, `S7-design-16` (part 2)
* **Reviewer Lenses:** `egm-structural`, `egm-design`
* **Affected Scope:** [Technical Plan §8](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L499-L510), [Non-Functional Requirements](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L606-L625)
* **Discrepancy Description:** Failure modes live under Architecture `### 8` while security and throughput limits sit under `## Non-Functional Requirements`, leaving systemic operational limits (single PG node availability, curation lag under bursts, `64 KiB` ceiling, extraction quality risk) without a consolidated `## Risks & Limits` / `## Risks & Mitigations` section.
* **Recommendation:** Add a dedicated `## Risks & Limits` (or `## Risks & Mitigations`) H2 section summarizing failure modes, security boundaries, scalability bounds, and mitigations.

#### [S7-F17] Misaligned Anchor Link in `## Non-Goals` (`concepts_brief.md#L144-L147`) — Severity: Major
* **Source Finding IDs:** `S7-struct-4`, `S7-style-10`
* **Reviewer Lenses:** `egm-structural`, `egm-style`
* **Affected Scope:** [Non-Goals](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L49) (`[concepts_brief.md](../../concepts_brief.md#L144-L147)`)
* **Discrepancy Description:** Lines `L144–L146` in `concepts_brief.md` belong to `Zero-Output-Token Decision Models`, whereas `Targeted Per-Agent Conflict Alerting System (memory_alerts)` spans `#L147-L150`.
* **Recommendation:** Update the anchor to `#L147-L150`.

#### [S7-F18] Overstated Concurrency and `"Lock-Free"` Claims — Severity: Major
* **Source Finding IDs:** `S7-style-1`
* **Reviewer Lens:** `egm-style`
* **Affected Scope:** [Overview](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L13), [The Problem](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L31), [Goals](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L36), [L40](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L40), [CUJ 1–2](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L72-L80), [§1–§3](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L113-L194), [Alternative 6](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L542)
* **Discrepancy Description (`CALIBRATE`):** Describes `raw_inbox` inserts and `river.InsertTx` as `"lock-free"` and claims foreground traffic `"share[s] no locks"` with background curation, whereas PG `INSERT` acquires index/relation latches and River uniqueness locks, and curation Phases A/C touch `raw_inbox`, `river_job`, `memory_manifest`, and `workspaces`. Only Phase B holds zero DB locks/connections, and reads avoid row locks via MVCC.
* **Recommendation (`CALIBRATE`):** Replace `"lock-free"` / `"zero locks"` with `"append-only without memory_manifest row locks or 409 retries"` and `"without row locks"`, and state accurately that Phase B holds zero DB connections.

#### [S7-F19] Schema & RLS Claim Contradicts Migration `0001` DDL — Severity: Major
* **Source Finding IDs:** `S7-style-2`
* **Reviewer Lens:** `egm-style`
* **Affected Scope:** [Goals](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L42), [Technical Plan §3](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L173), [Alternative 16](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L592), [Future Improvements](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L645)
* **Discrepancy Description (`CALIBRATE`):** Asserts `"All primary tables carry leading (tenant_id, workspace_id) columns"` and `"switchable later without table rewrites"`, but 6 tables put UUID primary keys first, `memory_revisions`/`memory_embeddings` omit `(tenant_id, workspace_id)` indexes, `runtime_controls` has no `workspace_id`, and `memory_citations` omits both `tenant_id` and `workspace_id`.
* **Recommendation (`CALIBRATE`):** State accurately which tables carry `(tenant_id, workspace_id)` columns/indexes and note that `memory_citations` derives isolation via foreign key (requiring join RLS or adding `tenant_id` later).

#### [S7-F20] Contradicted `"Everywhere"` Scope Claim for `max_tokens <= 2,000` — Severity: Major
* **Source Finding IDs:** `S7-style-3`
* **Reviewer Lens:** `egm-style`
* **Affected Scope:** [Goals](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L40), [Alternative 11](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L567), [NFRs](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L617)
* **Discrepancy Description (`CALIBRATE`):** Claims `max_tokens <= 2,000` is enforced `"everywhere"`, contradicting explicit HTTP inspection and export exemptions ([L41](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L41), [L96](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L96), [L481](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L481)).
* **Recommendation (`CALIBRATE`):** Narrow to `"on all agent context retrieval (memory_recall, memory_expand, preview-context) and benchmark queries"`.

#### [S7-F21] Ambiguous & Unverified `<= 250–500 RPS` Throughput Ceiling — Severity: Major
* **Source Finding IDs:** `S7-style-4`
* **Reviewer Lens:** `egm-style`
* **Affected Scope:** [Goals](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L43), [NFRs](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L615)
* **Discrepancy Description (`CALIBRATE`):** Pairs `<=` with a 2x range (`<= 250–500 RPS`) unbacked by `evaluation.md` and unverified by any Priority 2 RPS gate.
* **Recommendation (`CALIBRATE`):** Either define a single testable target RPS ceiling or remove the unverified `250–500 RPS` range.

#### [S7-F22] `GET /v1/ops/status` Overclaims Poison-Pill Operator Remediation — Severity: Major
* **Source Finding IDs:** `S7-style-5`
* **Reviewer Lens:** `egm-style`
* **Affected Scope:** [Technical Plan §8](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L508) (cf. [§7B](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L493))
* **Discrepancy Description (`CALIBRATE`):** Claims an operator uses `GET /v1/ops/status` to inspect and fix/purge poisoned `raw_inbox` items, whereas §7B specifies only aggregate metrics (`dead-letter count`) on `/v1/ops/status` and defines no `raw_inbox` inspect/retry/purge endpoint.
* **Recommendation (`CALIBRATE`):** Limit the claim to surfacing `dead_letter` counts and specify the actual remediation mechanism.

#### [S7-F23] Uncalibrated Runtime & Wire Claims (`RAM`, `Goroutines`, `stdio` Headers) — Severity: Major
* **Source Finding IDs:** `S7-style-7`
* **Reviewer Lens:** `egm-style`
* **Affected Scope:** [CUJ 4](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L96), [Technical Plan §2](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L162), [§7A](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L464)
* **Discrepancy Description (`CALIBRATE`):** Overstates bounded export streaming (`"without spiking Go RAM"`), misattributes listener goroutine creation vs handler admission (`"spawning unbounded goroutines"`), and promises HTTP headers on MCP responses covering `stdio` transport as well as Streamable HTTP.
* **Recommendation (`CALIBRATE`):** State row-by-row cursor/NDJSON streaming, clarify that `MEM1_MAX_INFLIGHT` bounds handler execution rather than TCP accept goroutines, and distinguish JSON fields (`stdio` + HTTP) from Streamable HTTP headers.

---

### 🟢 Nits

#### [S7-F24] `AccessTouchFlusher` Unread `last_accessed_at` Write Amplification — Severity: Nit
* **Source Finding IDs:** `S7-design-14`
* **Reviewer Lens:** `egm-design`
* **Affected Scope:** [Technical Plan §1, §3, §6](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L145-L459)
* **Recommendation:** Drop `AccessTouchFlusher` / `last_accessed_at` until a ranking or retirement consumer reads it, or document its consumer.

#### [S7-F25] 32-Bit `hashtext` Lock Key & `stdio` / `constitution` Degradation Contract — Severity: Nit
* **Source Finding IDs:** `S7-design-15`
* **Reviewer Lens:** `egm-design`
* **Affected Scope:** [Technical Plan §5, §7A, §8](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L438-L506)
* **Recommendation:** Use 64-bit `hashtextextended(..., 0)` (or two-key `hashtext`) for advisory locks, and clarify `stdio` JSON-RPC `degraded: true` + `mem1://workspaces/{id}/constitution` PG-outage behavior.

#### [S7-F26] Misplaced Normative Defaults Inside `## Open Questions` — Severity: Nit
* **Source Finding IDs:** `S7-struct-5`, `S7-style-12`
* **Reviewer Lenses:** `egm-structural`, `egm-style`
* **Affected Scope:** [Open Questions](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L58-L63)
* **Recommendation (`RELOCATE`):** Move the three resolved defaults/eval thresholds into Architecture/NFRs/Verification and leave `Open Questions` as `"None."`.

#### [S7-F27] Trailing CLI Paragraph Nested Inside HTTP API Subsection — Severity: Nit
* **Source Finding IDs:** `S7-struct-6`
* **Reviewer Lens:** `egm-structural`
* **Affected Scope:** [Technical Plan §7B](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L497)
* **Recommendation:** Split `mem1` CLI subcommands (`serve`, `migrate`, `eval`, etc.) out of `#### B. ... HTTP JSON API` into `#### C. CLI Surface`.

#### [S7-F28] Markdown Spacing, Heading Separators, and Horizontal Rule Consistency — Severity: Nit
* **Source Finding IDs:** `S7-struct-7`
* **Reviewer Lens:** `egm-structural`
* **Affected Scope:** Lines [15–16](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L15-L16), [60–61](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L60-L61), [107–108](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L107-L108), [392–393](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L392-L393), [463–464](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L463-L464), [474–475](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L474-L475), [510–604](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L510-L604), [627](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L627), [647–649](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L647-L649)
* **Recommendation:** Add blank lines after `#### A.`, `#### B.`, and `### Alternative N:` headings and before lists; normalize double blank lines and horizontal-rule usage.

#### [S7-F29] Present-Tense Implementation Framing in `Overview` (`"built in"`) — Severity: Nit
* **Source Finding IDs:** `S7-style-8`
* **Reviewer Lens:** `egm-style`
* **Affected Scope:** [Overview](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L11)
* **Recommendation (`CALIBRATE`):** Change `"(built in the nacfson-memory repository and Go module)"` to `"to be built in"` so it matches `Status: Proposed` and greenfield [README.md](file:///home/nacfson/Projects/nacfson-memory/README.md#L4).

#### [S7-F30] Overgeneralized SQLite WAL Comparison in `The Problem` — Severity: Nit
* **Source Finding IDs:** `S7-style-9`
* **Reviewer Lens:** `egm-style`
* **Affected Scope:** [The Problem](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L29)
* **Recommendation (`CALIBRATE`):** Clarify that SQLite WAL fails under concurrent *writes* (`SQLITE_BUSY`) and linear vector scans rather than concurrent requests generally.

#### [S7-F31] Vague Schema Rollback Caveat in `Non-Functional Requirements` — Severity: Nit
* **Source Finding IDs:** `S7-style-11`
* **Reviewer Lens:** `egm-style`
* **Affected Scope:** [Non-Functional Requirements](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L625)
* **Recommendation (`RELOCATE` / `CALIBRATE`):** Replace `"during early development"` and `"gate"` with concrete pre-migration backup / local down-migration rules.

#### [S7-F32] Subjective Modifiers, Leftover TRIZ Jargon, Informal Slang, and Wordiness — Severity: Nit
* **Source Finding IDs:** `S7-style-14`
* **Reviewer Lens:** `egm-style`
* **Affected Scope:** Multiple lines ([13](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L13), [26](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L26), [28](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L28), [31](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L31), [36](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L36), [40](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L40), [50](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L50), [72](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L72), [89](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L89), [162](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L162), [346](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L346), [396](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L396), [455](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L455), [481](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L481), [517](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L517), [526](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L526), [552](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L552), [581](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L581), [617](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L617), [619](file:///home/nacfson/Projects/nacfson-memory/docs/designs/mem1-v1-design.md#L619))
* **Recommendation:** Replace `"return immediately"`, `"naive"`, `"by accident"`/`"by chance"`, `"fast"`, `"lightweight"`, `"inverted to"`, `"anyway"`, `"omitted completely"`, `"3 AM"`, `"minimizes"`, `"faster iteration"`, and `"Heavy operational sprawl"` with direct neutral mechanisms.

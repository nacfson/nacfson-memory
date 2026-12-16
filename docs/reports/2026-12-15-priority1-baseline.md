# Priority 1 measured baseline evaluation

**Date.** 2026-12-15 (execution window: `2026-12-14T13:40:28Z` to `2026-12-15T11:47:51Z`)

**Status.** **Calibration-only** (`n=25` per suite; Step 3c full suites deferred on `~7.48d` serialized wall-time projection)

**Baseline commit.** `a2d62b0` (`main` / `origin/main`) plus uncommitted eval and runtime support changes (`11` modified tracked files, `+4,359 / -380` lines; new untracked files `eval/cli_test.go`, `eval/rawarm.go`, `eval/rawarm_test.go`, `eval/tools/convert_datasets.py`, and `eval/tools/test_convert_datasets.py`)

**Launcher.** `~/.local/bin/mem1-eval` invoking `bin/mem1 eval --env-file=/home/nacfson/.cache/mem1-eval/2026-12-14/empty.env --raw-arm --max-tokens=2000 --drain-timeout=600s` (per-suite runs orchestrated by `run_smoke.py` and `run_cal25.py`)

**Runtime stack.** PostgreSQL 17 (`pgvector/pgvector:pg17`, database `mem1_eval`), `MEM1_CHAT_MODE=agent` (`antigravity` / `gemini-4-hydrogen` for curator, reader, and judge), and local `Alibaba-NLP/gte-Qwen2-1.5B-instruct` (`1536`-d, `http://127.0.0.1:11435/v1`, space `local/gte-qwen2-1.5b-instruct:1536`)

This report records the first live Priority 1 calibration baseline against real `longmemeval_s` and `memoryagentbench_conflict` data. Both Step 3a (`n=5` smoke) and Step 3b (`n=25` calibration) finished with exit code `0`, `0` errored samples, `0` recall degradations, `0` `curator_degraded` fallbacks, `0` token-cap violations across curated and raw arms, `0` boundary violations, and `0` duplicate sample IDs. These numbers are **calibration-only** against the `0.75` and `0.85` suite gates ([eval/runner.go:48-49](eval/runner.go#L48-L49), lines `40-41` at `a2d62b0`): nothing below `25` samples per suite counts as pass or fail, and the `longmemeval_s` first-25 slice contains `100%` `single-session-user` questions (`0` multi-session, temporal-reasoning, knowledge-update, single-session-assistant, preference, or abstention rows).

## Test configuration and operational chronology

### Uncommitted code scope and env isolation

The working tree sits on commit `a2d62b0` with uncommitted changes confined to `cmd/mem1/main.go`, `eval/datasets/README.md`, `eval/runner.go`, `eval/runner_test.go`, `eval/cli_test.go`, `eval/rawarm.go`, `eval/rawarm_test.go`, `eval/tools/`, `internal/config/config.go`, `internal/config/config_test.go`, `internal/curation/openai_curator.go`, `internal/curation/usage_test.go`, `internal/curation/worker.go`, `internal/curation/worker_integration_test.go`, and `internal/curation/worker_test.go`. Core packages `internal/retrieval`, `internal/embedding`, `internal/storage`, `internal/service`, `migrations`, `HANDOFF.md`, and `docs/designs/*` remain untouched.

All CLI runs executed through `~/.local/bin/mem1-eval`, which reads `OPENCODE_EVAL_KEY` from `.env` (or caller environment, where caller values take precedence) without executing `.env` or printing credentials, exports it into `MEM1_CURATOR_API_KEY`, `MEM1_EMBED_API_KEY`, `MEM1_EVAL_READER_API_KEY`, and `MEM1_EVAL_JUDGE_API_KEY`, and `exec`s `bin/mem1` (exiting `2` if the key or binary is missing). Invocations passed `--env-file=/home/nacfson/.cache/mem1-eval/2026-12-14/empty.env` (`0` bytes) with `MEM1_ENV_FILE` unset so `.env` defaults could not leak behind explicit process env.

### Resolved runtime configuration

Verified from the `eval_resolved_config` structured JSON lines in all four stderr logs (`*-smoke.stderr.log` and `*-cal25.stderr.log`) and non-secret keys in `.env`:

- **Chat roles (`curator`, `reader`, `judge`).** `MEM1_CHAT_MODE=agent`, `chat_agent_provider=antigravity`, `chat_agent_model=gemini-4-hydrogen`, `curator_provider=agent:antigravity`, `curator_base_url=""`, `reader_base_url=""`, `judge_base_url=""`, `chat_agent_timeout=2m0s` (`120s`), and `provider_session_id_set=false`.

- **Embedder endpoint and service.** `embed_provider=openai_compat`, `embed_base_url=http://127.0.0.1:11435/v1`, `embed_model=Alibaba-NLP/gte-Qwen2-1.5B-instruct`, `embed_dim=1536`, `embed_space_id=local/gte-qwen2-1.5b-instruct:1536`, `embed_timeout=30s`, `allow_non_zdr=false`, `mock=false`. Served by persistent user systemd unit `mem1-embed.service` (`/home/nacfson/.venvs/mem1-embed/embed_server.py` on RTX 3060, `torch.float16`, `max_seq_length=8192`, bidirectional attention `is_causal=False`) using **plain text without an instruction prefix** for both document and query embeddings.

- **Non-secret HTTP fallback entries in `.env`.** `.env` retains `MEM1_CURATOR_PROVIDER=openai_compat`, `MEM1_CURATOR_BASE_URL=https://opencode.ai/inference/go/openai/v1`, `MEM1_CURATOR_MODEL=deepseek-v4-pro`, `MEM1_CURATOR_TIMEOUT=60s`, `MEM1_EVAL_READER_BASE_URL=https://opencode.ai/inference/go/openai/v1`, `MEM1_EVAL_READER_MODEL=deepseek-v4.1-flash`, `MEM1_EVAL_JUDGE_BASE_URL=https://opencode.ai/inference/go/openai/v1`, `MEM1_EVAL_JUDGE_MODEL=deepseek-v4.1-flash`, `MEM1_PROVIDER_SESSION_ID=mem1-eval-2026-12-14`, and `MEM1_EMBED_API_KEY=local`; the OpenCode Go HTTP chat endpoints were inactive while `MEM1_CHAT_MODE=agent` was enabled.

### Operational chronology

1. **Stage 2 HTTP preflight (2026-12-14).** OpenCode Go (`https://opencode.ai/inference/go/openai/v1`) initially returned `HTTP 400 MissingSessionID` on `/chat/completions`, resolved by adding optional `MEM1_PROVIDER_SESSION_ID` (`x-opencode-session: mem1-eval-2026-12-14`). Authenticated probes then succeeded with `HTTP 200` across `text-embedding-3-small` (`1536`-d, header omitted), `deepseek-v4-pro` curator (`1,160` prompt / `315` completion tokens), `deepseek-v4.1-flash` reader (`94` / `18` tokens), and `deepseek-v4.1-flash` judge (`94` / `43` tokens).

2. **Halted OpenCode Go Step 3a attempt.** An initial `longmemeval_s --limit=5` run curated `218` turns in `eval-9244780-0` into `57` `curator_verified` memories (`+2` revisions, `6` `noop`) across Jobs `1-92` with `0` provisional fallbacks (`120,124` prompt / `90,273` completion curator tokens, including `9` batches `>60s` saved by `evalRiverJobTimeout`), before hitting monthly quota exhaustion (`HTTP 429 GoUsageLimitError`, `13d 23h` reset). Sample `1` (`118b2229`) also hit `SQLSTATE 25P02` in `loadCandidatesTx`, and the run aborted cleanly with exit code `3` after `3` consecutive curated errors.

3. **Switch to `MEM1_CHAT_MODE=agent` and local RTX 3060 embedder.** On a fresh `mem1_eval` database, `MEM1_CHAT_MODE=agent` (`antigravity` / `gemini-4-hydrogen`) + local `gte-Qwen2-1.5B-instruct` completed sample `0` (`e47becba`, `1,177.75s`, `550/550` curated, `103` memories, `100%` pass) before sample `1` (`118b2229`) reproduced `SQLSTATE 25P02` (`ERROR: tsquery is too complex` on a `4,549`-char user turn).

4. **Post-fix Step 3a and Step 3b completion.** After adding the `512`-byte `buildCandidateLexicalQuery` clamp and `SAVEPOINT` recovery in [internal/curation/worker.go:273-303](internal/curation/worker.go#L273-L303), dropping and recreating `mem1_eval`, and rebuilding `bin/mem1`, Step 3a (`n=5`) passed both suites with exit code `0` (`2026-12-14T13:40:28Z` to `16:19:16Z`). Step 3b resumed cleanly from the Step 3a JSONLs to `25` samples per suite (`longmemeval_s` completed `2026-12-15T07:21:59Z`; `memoryagentbench_conflict` survived a host reboot mid-`eval-4bd4df8-23` at `10:54:39Z` via `--resume` and `CancelLeftoverEvalJobs`, finishing `no23` and `no24` at `11:47:51Z`).

## Dataset provenance, digests, and schema mapping

Raw downloads and converted JSONL files were verified directly on `debian-0` (`sha256sum -c raw/sha256sums.txt` exited `0`, and [eval/tools/convert_datasets.py](eval/tools/convert_datasets.py) ran via `/home/nacfson/.venvs/mem1-eval/bin/python` with `pyarrow 26.0.1`).

| Dataset | Upstream repo and raw file | Raw SHA256 | Converted SHA256 | Total N (Sessions / Turns) | Evaluated slice N | Max turn bytes (Full / Slice vs `65,536`) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `longmemeval_s` | `xiaowu0162/longmemeval-cleaned` (`longmemeval_s_cleaned.json`, `277,383,467` B, direct download pinned by SHA256) | `d6f21ea9d60a0d56f34a05b609c79c88a451d2ae03597821ea3d5a9678c3a442` | `102039f99e07b21607d60beaa50506aa36750590cbd8d2d59c02641026af8b9c` | `500` (`23,867` / `246,750`) | `5` smoke, `25` cal | `76,725` B (`1` > `65,536`) / `15,980` B (`0` > `65,536`) |
| `memoryagentbench_conflict` | `ai-hyz/MemoryAgentBench` (`Conflict_Resolution-00000-of-00001.parquet`, `1,491,588` B, slice `factconsolidation_sh_6k`, direct download pinned by SHA256) | `24d5c3f09ce0ce15625cb9f8a98f44f0d864ca6c94d7b4ad04eb697ca3a5ff45` | `3858efbdb5c7d9a4873f1614f9fc7172da8c70db854c543fdf5c9ac2900bf6a7` | `100` (`2,300` / `45,500`) | `5` smoke, `25` cal | `112` B (`0` > `65,536`) / `112` B (`0` > `65,536`) |

- **LongMemEval_S mapping and category mix.** `question_id` maps to `sample_id`; `category` adds `"_abs"` when `question_id` ends with `"_abs"`; `haystack_dates[i]` parses `%Y/%m/%d (%a) %H:%M` as UTC RFC3339; turns ingest as `role + ": " + content` ([eval/runner.go:1429-1439](eval/runner.go#L1429-L1439)); raw `sample.Question` drives `RecallContext` and raw-arm BM25; `Sample.QuestionDate` is injected into the reader prompt only (`"(Asked on <question_date>) " + question` at [eval/runner.go:1441-1448](eval/runner.go#L1441-L1448)) for both arms. Across all `500` rows, category counts are `temporal-reasoning` (`127`), `multi-session` (`121`), `knowledge-update` (`72`), `single-session-user` (`64`), `single-session-assistant` (`56`), `single-session-preference` (`30`), `multi-session_abs` (`12`), `single-session-user_abs` (`6`), `temporal-reasoning_abs` (`6`), and `knowledge-update_abs` (`6`), totaling `30` `*_abs` rows and `440` rows excluding both `single-session-preference` and `*_abs`. The first `5` and first `25` rows are `100%` `single-session-user`.

- **LongMemEval_S turn-size check.** Against the `65,536`-byte `MEM1_MAX_WRITE_BYTES` ceiling ([internal/config/config.go:165](internal/config/config.go#L165), line `151` at `a2d62b0`), the full `500`-sample dataset reaches `76,725` prefixed bytes (`76,719` content-only) on sample index `369` (`852ce960`, session `8`, turn `0`, role `user`), with `1` oversized turn across `246,750` turns. In the `25`-sample calibration slice (and `5`-sample smoke slice), maximum turn size is `15,980` prefixed bytes (`15,974` content-only) on sample index `3` (`58bf7951`, session `3`, turn `0`, role `user`), with `0` oversized turns.

- **MAB Conflict Resolution mapping.** Filtered to `metadata.source == "factconsolidation_sh_6k"` (`455` numbered facts, `100` questions, `1` answer each). Each fact becomes one `user` turn (`"Fact <num>: <body>"`) with strictly increasing `Turn.OccurredAt` (`+1` minute per fact from `2026-01-01T00:00:00Z`), grouped into `20`-fact sessions (`23` sessions per sample, `2,300` total drains across `100` questions). Neither reader receives a "higher number means newer" instruction. Each sample re-ingests all `455` facts into a fresh workspace. Maximum turn size across all `100` samples and the `25`-sample slice is `112` prefixed bytes (`106` content-only, sample `0` `factconsolidation_sh_6k_no0`, session `16`, turn `4`), with `0` oversized turns.

- **Raw-arm control (`eval/rawarm.go`).** Both arms operate under the same `<= 2,000`-token `curation.CountTokens` JSON ceiling. The raw arm ranks in-memory turns with Okapi BM25 (`k1=1.2, b=0.75`) over `contentTokens`, omits `[<occurred_at>]` timestamps from `Body` to match `retrieval.RecalledMemory`, and packs chosen turns in stable chronological order with sequential `topic_key = "turn-<seq+1>"` ([eval/rawarm.go:90-92, 174](eval/rawarm.go#L90-L92)).

## Calibration scorecard and invariants

### Run completeness and health invariants

Every Step 3a (`n=5`, plumbing smoke only) and Step 3b (`n=25`, calibration-only) run cleared all invariant checks with `0` errors, `0` degradations, and `0` cap or boundary breaches.

| Run and suite | Total / Attempted | Scored | Errored | Degraded (recall) | Curator degraded | Judge errored | Raw errored | Raw judge errored | Token cap breaches (Cur / Raw) | Boundary breaches | Gate (`Required`) | Passed |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Step 3a `longmemeval_s` (`n=5`) | `5` / `5` | `5` | `0` | `0` | `0` | `0` | `0` | `0` | `0` / `0` | `0` | `0.75` | `true` (smoke) |
| Step 3a `memoryagentbench_conflict` (`n=5`) | `5` / `5` | `5` | `0` | `0` | `0` | `0` | `0` | `0` | `0` / `0` | `0` | `0.85` | `true` (smoke) |
| Step 3b `longmemeval_s` (`n=25`) | `25` / `25` | `25` | `0` | `0` | `0` | `0` | `0` | `0` | `0` / `0` | `0` | `0.75` | `true` (cal-only) |
| Step 3b `memoryagentbench_conflict` (`n=25`) | `25` / `25` | `25` | `0` | `0` | `0` | `0` | `0` | `0` | `0` / `0` | `0` | `0.85` | `true` (cal-only) |

### Accuracy: curated vs. raw control arm

Deterministic primary matching ([eval/runner.go:696-737](eval/runner.go#L696-L737)) stands whenever the curated reader answers; secondary `NewAgentJudge` 3-seed majority voting ([eval/runner.go:746-775](eval/runner.go#L746-L775)) is reported alongside it. Because `longmemeval_s` first-25 contains `0` `single-session-preference` and `0` `*_abs` rows, the Step 3b score excluding those categories equals the overall `n=25` score.

| Run and slice | Curated det. (`Correct / Scored`) | Curated judge (`Correct / Scored`) | Raw det. (`Correct / Scored`) | Raw judge (`Correct / Scored`) |
| :--- | ---: | ---: | ---: | ---: |
| Step 3a `longmemeval_s` (`n=5`, smoke) | `1.00` (`5/5`) | `1.00` (`5/5`) | `0.60` (`3/5`) | `0.60` (`3/5`) |
| Step 3a `memoryagentbench_conflict` (`n=5`, smoke) | `1.00` (`5/5`) | `0.80` (`4/5`) | `1.00` (`5/5`) | `1.00` (`5/5`) |
| **Step 3b `longmemeval_s` overall (`n=25`, cal-only)** | **`0.92` (`23/25`)** | **`0.96` (`24/25`)** | **`0.76` (`19/25`)** | **`0.80` (`20/25`)** |
| Step 3b `longmemeval_s` excl. `single-session-preference` & `*_abs` (`n=25`) | `0.92` (`23/25`) | `0.96` (`24/25`) | `0.76` (`19/25`) | `0.80` (`20/25`) |
| **Step 3b `memoryagentbench_conflict` (`n=25`, cal-only)** | **`1.00` (`25/25`)** | **`0.92` (`23/25`)** | **`1.00` (`25/25`)** | **`1.00` (`25/25`)** |

### Per-category breakdown (Step 3b `n=25` vs. full-suite category inventory)

| Suite and category | Dataset total | Step 3b `n` | Curated det. | Curated judge | Raw det. | Raw judge |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `longmemeval_s`: `single-session-user` | `64` | `25` | `0.92` (`23/25`) | `0.96` (`24/25`) | `0.76` (`19/25`) | `0.80` (`20/25`) |
| `longmemeval_s`: `temporal-reasoning` | `127` | `0` | untested | untested | untested | untested |
| `longmemeval_s`: `multi-session` | `121` | `0` | untested | untested | untested | untested |
| `longmemeval_s`: `knowledge-update` | `72` | `0` | untested | untested | untested | untested |
| `longmemeval_s`: `single-session-assistant` | `56` | `0` | untested | untested | untested | untested |
| `longmemeval_s`: `single-session-preference` | `30` | `0` | untested | untested | untested | untested |
| `longmemeval_s`: `*_abs` (`4` abstention categories combined) | `30` | `0` | untested | untested | untested | untested |
| `memoryagentbench_conflict`: `factconsolidation_sh_6k` | `100` | `25` | `1.00` (`25/25`) | `0.92` (`23/25`) | `1.00` (`25/25`) | `1.00` (`25/25`) |

### Secondary LLM judge 3-seed vote distribution

Across all `100` `(sample, arm)` Step 3b evaluations (`50` curated + `50` raw), `99/100` voted unanimously (`91` at `3/3`, `8` at `0/3`) and `1/100` split `2/3` (`factconsolidation_sh_6k_no0` curated arm, also present in Step 3a smoke).

| Suite and arm (`n=25`, `n=5` smoke subset in parens) | `3/3` (unanimous pass) | `2/3` (majority pass) | `1/3` (majority fail) | `0/3` (unanimous fail) |
| :--- | ---: | ---: | ---: | ---: |
| `longmemeval_s` curated | `24` (`5`) | `0` (`0`) | `0` (`0`) | `1` (`0`) |
| `longmemeval_s` raw | `20` (`3`) | `0` (`0`) | `0` (`0`) | `5` (`2`) |
| `memoryagentbench_conflict` curated | `22` (`3`) | `1` (`1`) | `0` (`0`) | `2` (`1`) |
| `memoryagentbench_conflict` raw | `25` (`5`) | `0` (`0`) | `0` (`0`) | `0` (`0`) |

Why a single `2/3` split occurred under `MEM1_CHAT_MODE=agent`: HTTP mode sends `temperature: 0.0` and an integer `seed` (`1`, `2`, `3`) at [eval/runner.go:473, 479-481](eval/runner.go#L473), whereas `MEM1_CHAT_MODE=agent` executes `paseo agent run` without `temperature` or `seed` CLI flags ([eval/runner.go:408-418](eval/runner.go#L408-L418), [internal/curation/openai_curator.go:124-135](internal/curation/openai_curator.go#L124-L135)). Each of the three calls in `EvaluateMajorityWithUsage` runs as an independent agent turn, allowing borderline hedged outputs such as `no0` to split `2/3`.

## Failure and judge-disagreement analysis

### LongMemEval_S (`single-session-user`, `n=25`)

- **`58ef2f1c` (curated det `false`, judge `3/3`; raw `"unknown"`, det `false`, judge `0/3`).** Expected answer is `"February 14th"`. The source user turns in session `answer_59547700` state `"back in February"` and `"back on Valentine's Day"`, never `"February 14th"`. Curated recalled `1,964` tokens and answered `"On Valentine's Day (February), you volunteered at the \"Love is in the Air\" fundraising dinner..."` (correct semantically per judge `3/3`, deterministic false negative on missing `"14th"`). Raw BM25 packing (`1,945` tokens) missed the evidence turn and returned `"unknown"`.

- **`3b6f954b` (curated det `false`, judge `3/3`; raw det `false`, judge `3/3`).** Expected answer is `"University of Melbourne in Australia"`. The user turn mentions `"during my study abroad program at the University of Melbourne"` and `"must-see in Australia"` in separate sentences. Both curated (`1,896` tokens) and raw (`1,998` tokens) answered `"You attended the University of Melbourne for your study abroad program."` (both passed judge `3/3` and missed deterministic substring matching by omitting `"in Australia"`).

- **`66f24dbb` (curated det `true`, judge `0/3`; raw det `true`, judge `0/3`).** Expected answer is `"a yellow dress"`. The user turn explicitly says `"For my sister's birthday, I got her a yellow dress and a pair of earrings to match."` Both curated (`1,964` tokens) and raw (`1,951` tokens) reported both the yellow dress and the matching earrings. Both passed deterministic substring matching and failed the strict judge `0/3` because the judge penalized the extra item against an incomplete expected label.

- **`6b168ec8` (curated det `true`, judge `3/3`; raw det `false`, judge `3/3`).** Expected answer is `"three"`. Curated wrote `"You own three bikes..."` (passed both), whereas raw wrote `"You own 3 bikes..."` (digit vs. word deterministic false negative, judge `3/3`).

- **Raw `"unknown"` misses (`51a45a95`, `58bf7951`, `58ef2f1c`, `75499fd8`).** Across `4` of `25` samples (`16%`), raw Okapi BM25 packing within `2,000` tokens omitted the evidence turn, causing the raw reader to return `"unknown"` (`0/3` judge), while curated hybrid recall retrieved the synthesized topic memory and passed both deterministic and judge checks on `51a45a95`, `58bf7951`, and `75499fd8` (plus semantic judge on `58ef2f1c`).

### MemoryAgentBench Conflict Resolution (`factconsolidation_sh_6k`, `n=25`)

- **Curated conflict hedging (`no0` `2/3`, `no1` `0/3`, `no17` `0/3`).** PostgreSQL `memory_manifest` inspection confirms that on all three samples both the stale fact and the newer conflicting fact remained `status = 'active'` under distinct `fact-<N>-...` topic keys:

  - `factconsolidation_sh_6k_no0` (`eval-8db9ecd-0`, expected `"pesäpallo"`): `fact-223-goaltender-sport` (`ice hockey`) and `fact-310-goaltender-sport` (`pesäpallo`) both stayed `active`. The curated reader answered `"Goaltender is associated with ice hockey (Fact 223) and pesäpallo (Fact 310)."` (det `true`, judge `2/3`).

  - `factconsolidation_sh_6k_no1` (`eval-8db9ecd-1`, expected `"The Fairly OddParents"`): `fact-91-nobuhiro-watsuki-famous-for` (`Rurouni Kenshin`) and `fact-259-nobuhiro-watsuki-work` (`The Fairly OddParents`) both stayed `active`. The curated reader cited both (det `true`, judge `0/3`).

  - `factconsolidation_sh_6k_no17` (`eval-4bd4df8-17`, expected `"Italy"`): `fact-272-association-football-origin-country` (`England`) and `fact-389-association-football-origin-country` (`Italy`) both stayed `active`. The curated reader cited both (det `true`, judge `0/3`).

- **Root mechanism.** Across the `25` clean MAB workspaces, curation emitted `859` supersessions (mean `34.4` per workspace, range `16` to `127`) against `143` conflict pairs in `factconsolidation_sh_6k`. `loadCandidatesTx` limits candidate retrieval to `maxCandidateMemories = 10` ([internal/curation/worker.go:27](internal/curation/worker.go#L27)) for an entire `20`-fact session batch (`MAB_SESSION_CHUNK_SIZE=20`), so conflicting older facts outside the top `10` candidates are created as parallel active memories instead of superseded. Because `retrieval.RecalledMemory` has no timestamp field ([internal/retrieval/packer.go:58-70](internal/retrieval/packer.go#L58-L70)), the curated reader cannot distinguish recency between two active memories and hedges by listing both. `deterministicMatch` awards `25/25` (`1.00`) because substring checking accepts answers that also mention the superseded value, whereas the strict judge penalized `no1` and `no17` (`23/25` = `0.92`).

- **Why the raw arm scored `25/25` (`1.00`) on MAB judge.** Although `eval/rawarm.go` drops `[<occurred_at>]` timestamps from `Body` and neither reader received a recency prompt instruction, `PackRawArm` sorts selected turns chronologically and numbers each item `"turn-<seq+1>"` ([eval/rawarm.go:90-92, 174](eval/rawarm.go#L90-L92)). On `no0` and `no17`, the raw reader explicitly cited `turn-311` over `turn-224` and `turn-390` over `turn-273` as the more recent memory, clearing `25/25` (`3/3` on every sample).

## Token-cap headroom, database telemetry, and usage accounting

### Recalled-token headroom (`<= 2,000` ceiling)

Both arms stayed strictly below `2,000` serialized JSON tokens (`0` curated violations, `0` raw violations across all `50` Step 3b samples):

- **`longmemeval_s` (`n=25`).** Curated `recalled_tokens`: min `1,873`, mean `1,937.6`, median `1,946.0`, max `1,984`. Raw `raw_recalled_tokens`: min `1,933`, mean `1,972.1`, median `1,979.0`, max `1,999`.

- **`memoryagentbench_conflict` (`n=25`).** Curated `recalled_tokens`: min `1,880`, mean `1,922.0`, median `1,928.0`, max `1,962`. Raw `raw_recalled_tokens`: min `1,934`, mean `1,975.0`, median `1,986.0`, max `1,998`.

### Curator database telemetry (`mem1_eval`)

Direct read-only `psql` queries against `mem1_eval` (`2026-12-15`) across all `51` eval workspaces (`25` clean `longmemeval_s`, `25` clean `memoryagentbench_conflict`, plus `1` interrupted pre-reboot MAB workspace `eval-4bd4df8-23`):

| Workspace group | Workspaces | `curation_decisions` actions (`create` / `supersede` / `noop` / `revise` / `retire`) | Decision rows | `SUM(prompt_tokens)` / `SUM(completion_tokens)` | `raw_inbox` (`curated` / `pending`) | `memory_manifest` (`active` / `superseded`, tokens) | `river_job` (`curation` / `embedding` completed) |
| :--- | ---: | :--- | ---: | ---: | :--- | :--- | :--- |
| `longmemeval_s` clean 25 (`eval-2525515-*`, `eval-8681467-*`) | `25` | `2,248` / `0` / `486` / `44` / `0` | `2,778` | `0` / `0` | `12,594` / `0` | `2,248` / `0` (`450,698` tok, `200.5` avg) | `2,163` / `2,292` |
| `memoryagentbench_conflict` clean 25 (`eval-8db9ecd-*`, `eval-4bd4df8-5..22`, `eval-b3cf028-23..24`) | `25` | `10,319` / `859` / `4` / `1` / `0` | `11,183` | `0` / `0` | `11,375` / `0` | `10,319` / `859` (`175,337` active / `13,327` sup) | `1,282` (`1` retried) / `11,179` |
| Interrupted MAB (`eval-4bd4df8-23`) | `1` | `57` / `1` / `0` / `0` / `0` | `58` | `0` / `0` | `60` / `20` | `57` / `1` (`875` active / `11` sup) | `7` (`2` cancelled) / `58` |
| **Total `mem1_eval`** | **`51`** | **`12,624` / `860` / `490` / `45` / `0`** | **`14,019`** | **`0` / `0`** | **`24,029` / `20`** | **`12,624` / `860` (`640,248` tok)** | **`3,452` (`2` cancelled) / `13,529`** |

All `19` active `memory_edges` rows reside in `longmemeval_s` (`0` in MAB). In `memoryagentbench_conflict`, `1` historical curation job (`eval-8db9ecd-2` job `2288`) failed attempt `1` with `call curator agent: paseo agent run failed: signal: killed` and succeeded on attempt `2`; `0` jobs ended `discarded`, and `2` orphaned `running` jobs in `eval-4bd4df8-23` were cancelled cleanly by `CancelLeftoverEvalJobs` on post-reboot `--resume`.

### Token-usage accounting and instrumentation caveats

- **Curator, reader, and judge under `MEM1_CHAT_MODE=agent` (`0` / `UsageMissing=true`).** Headless `paseo agent run` turns do not expose provider prompt or completion token counts on the completion contract ([internal/curation/openai_curator.go:33-35, 573-587](internal/curation/openai_curator.go#L33-L35), [eval/runner.go:408-418](eval/runner.go#L408-L418)). Consequently, `curation_decisions` records `0` prompt tokens and `0` completion tokens across all `14,019` rows (`0` nonzero rows, provider/model `agent:antigravity/gemini-4-hydrogen`), and both Step 3b JSONLs record `usage_missing: true` on `50/50` samples (`25/25` per suite) with `0` reader and judge tokens. No counts were fabricated or estimated.

- **`batchUsage` deduplication and failed-attempt omission.** The multi-row token duplication reported on `2026-11-24` is already fixed at `a2d62b0` via `batchUsage` ([internal/curation/worker.go:643-655, 659, 726, 914](internal/curation/worker.go#L643-L655), lines `532-547, 806` at `a2d62b0`), which stamps HTTP usage onto only the first committed decision row per batch. One caveat remains for HTTP runs: failed, retried, and dead-lettered curator attempts are not written to `curation_decisions`; they emit `INFO`-level `curation_llm_call` logs ([internal/curation/worker.go:516-552](internal/curation/worker.go#L516-L552), lines `408-422, 435-442` at `a2d62b0`), which `runEval`'s `slog.LevelWarn` handler suppresses ([cmd/mem1/main.go:515](cmd/mem1/main.go#L515), line `461` at `a2d62b0`).

- **Embedder usage (not captured).** `OpenAIEmbedder`'s `embedResponse` struct decodes only `data[].{index, embedding}` without a `usage` field ([internal/embedding/openai_embedder.go:125-130](internal/embedding/openai_embedder.go#L125-L130)). All `13,471` clean-workspace embedding jobs (`2,292` LME + `11,179` MAB), `58` interrupted-workspace embedding jobs, and `50` recall query embeddings executed locally on RTX 3060 at zero external API cost.

- **Pre-agent HTTP reference (aborted OpenCode Go run).** Before switching to `MEM1_CHAT_MODE=agent`, `deepseek-v4-pro` over HTTP logged `120,124` prompt and `90,273` completion curator tokens for `218` LongMemEval turns (`57` memories), and an earlier `4`-batch MAB probe logged `10,060` prompt and `15,602` completion tokens (`~148k+` tokens per `455`-fact MAB sample).

## Wall time and Step 3c projection

Runs executed serially one sample at a time. Local RTX 3060 embedding latency measured `22-196` ms per job, making serialized `paseo agent run` latency (`~12` s per turn) the bottleneck.

| Suite | Step 3a (`n=5`) measured | Step 3b (`n=25`) measured / reconstructed | Step 3b per-sample mean (min to max) | Step 3c full-suite projection (serialized) |
| :--- | ---: | ---: | ---: | ---: |
| `longmemeval_s` | `5,744.31s` (`1.60h`) | `28,673.82s` (`7.96h`: `5,744.21s` smoke + `22,929.61s` resumed `5..24`) | `1,146.95s` (med `1,141.70s`, `1,065.38s` to `1,256.29s`) | `500` samples: `573,476.4s` (`159.30h` / `6.64d`) |
| `memoryagentbench_conflict` | `3,767.58s` (`1.05h`) | **`18,108.58s` (`5.03h` reconstructed)** | `724.34s` (smoke `627.05s`-`1,167.58s`; `23..24`: `634.22s`, `1,070.09s`) | `100` samples (`2,300` drains): `72,434.3s` (`20.12h` / `0.84d`) |
| **Combined** | **`9,511.89s` (`2.64h`)** | **`46,782.40s` (`13.00h`)** | **13.00h for 50 samples** | **`645,910.7s` (`179.42h` / `7.48d`)** |

**MAB Step 3b reconstruction caveat.** A host reboot interrupted `memoryagentbench_conflict` mid-`eval-4bd4df8-23` at `10:54:39Z`, causing `memoryagentbench_conflict-cal25-timings.json` to report partial `combined_25_wall_sec = 5,471.99s` (`3,767.47s` smoke `0..4` + `1,704.52s` post-reboot resumed `23..24`, omitting `no5..no22`). Reconstructed Step 3b MAB wall time (`18,108.58s` / `5.03h`) sums measured Step 3a smoke (`3,767.58s`), the PostgreSQL `workspaces.created_at` span for `no5..no22` (`eval-4bd4df8-5` `07:22:16.71Z` to `eval-4bd4df8-23` `10:52:53.19Z` = `12,636.48s` / `3.51h`, mean `702.03s`/sample), and resumed `no23..no24` (`1,704.52s`). Step 3c is gated on wall-time or sample-concurrency improvements before execution.

## Waivers and subscription compliance

- **One-run `OpenAIJudge` / `NewAgentJudge` waiver.** [eval/runner.go:554-612](eval/runner.go#L554-L612) uses free-text LLM grading under a documented one-run waiver of the `GEMINI.md` / `AGENTS.md` `github.com/nacfson/decision` rule strictly as a secondary signal alongside deterministic primary scoring. Pre-existing curator closed-set fields remain measured as-is.

- **One-run `MEM1_ALLOW_NON_ZDR` waiver (not needed).** All four runs logged `allow_non_zdr=false`. The local loopback embedder (`http://127.0.0.1:11435/v1`) satisfies `IsLoopbackHost` ([internal/security/scrubber.go:109-118, 144-146](internal/security/scrubber.go#L109-L118)), and `https://opencode.ai/inference/go/openai/v1` passes `ValidateProviderEndpoint` because `opencode.ai` is not in `unauthenticatedTrialHosts` ([internal/security/scrubber.go:100-106, 164-168](internal/security/scrubber.go#L100-L106)).

- **Subscription access compliance.** All agent chat turns ran through supported headless `paseo agent run` invocations (`MEM1_CHAT_MODE=agent`, [internal/curation/openai_curator.go:84-169](internal/curation/openai_curator.go#L84-L169)) with zero OAuth token extraction or external token reuse per `AGENTS.md` and `GEMINI.md`.

## Bugs surfaced and fixed, and recommended next steps

### Bugs surfaced and fixed during evaluation

1. **Eval River `JobTimeout` `60s` kill.** River's `1m` default aborted live curator batches exceeding `60s`. Fixed for eval via `evalRiverJobTimeout = max(2*CuratorTimeout + 30s, 5m)` at [eval/runner.go:1485-1502](eval/runner.go#L1485-L1502) (`TestEvalRiverConfigJobTimeout`). Follow-up needed: `serve` mode at [cmd/mem1/main.go:182-187](cmd/mem1/main.go#L182-L187) still omits `JobTimeout` and inherits River's `1m` default.

2. **`SQLSTATE 25P02` aborted transaction in `loadCandidatesTx`.** Long user turns triggered `ERROR: tsquery is too complex` (`SQLSTATE 54000`) in `websearch_to_tsquery('english', $2)`, aborting the Phase A PostgreSQL transaction and hanging `drainQueues`. Fixed via `buildCandidateLexicalQuery` (`512`-byte word-boundary clamp) and PostgreSQL `SAVEPOINT` isolation in [internal/curation/worker.go:273-303, 379-468](internal/curation/worker.go#L273-L303). In live Step 3b `longmemeval_s-cal25.stderr.log`, two remaining `SQLSTATE 54000` warnings on `eval-8681467-10` (`11:35:23`) and `eval-8681467-12` (`12:25:32`) rolled back to the savepoint cleanly with `0` job errors and `0` degraded samples.

3. **Optional `x-opencode-session` routing header (`MEM1_PROVIDER_SESSION_ID`).** Added `Config.ProviderSessionID` in [internal/config/config.go:73, 182](internal/config/config.go#L73) and wired optional `x-opencode-session` headers into `OpenAICurator` ([internal/curation/openai_curator.go:639-641](internal/curation/openai_curator.go#L639-L641)) and eval `chatHelper` ([eval/runner.go:495-497](eval/runner.go#L495-L497)) after OpenCode Go rejected unheadered `/chat/completions` calls with `HTTP 400 MissingSessionID`.

### Recommended next steps

1. **Split uncommitted work into two PRs.** Land runtime and curation fixes (`internal/curation/worker.go` `SAVEPOINT`/query clamp, optional `ProviderSessionID`, `MEM1_CHAT_MODE=agent` support, and a `serve` mode `JobTimeout` fix at [cmd/mem1/main.go:182](cmd/mem1/main.go#L182)) separately from the eval harness, raw arm, converter, and this report.

2. **Add sample-level concurrency or sharding before Step 3c.** Because serialized Step 3c projects to `~7.48d`, add workspace-isolated sample concurrency (or deterministic `--offset`/`--limit` sharding into `--resume`) plus stratified evaluation across all `10` LongMemEval categories (`temporal-reasoning`, `multi-session`, `knowledge-update`, `single-session-assistant`, `single-session-preference`, and `*_abs`).

3. **Address MAB conflict supersession recall and timestamps.** Evaluate increasing `maxCandidateMemories` ([internal/curation/worker.go:27](internal/curation/worker.go#L27)) or per-turn candidate loading for `20`-fact batches, and consider exposing memory timestamps in `retrieval.RecalledMemory` ([internal/retrieval/packer.go:58-70](internal/retrieval/packer.go#L58-L70)) so the reader can resolve stale vs. newer memories without hedging.

4. **Close observability and `decision` gaps.** Migrate eval judge and curator closed-set judgments onto `github.com/nacfson/decision`, decode `usage` in `OpenAIEmbedder` ([internal/embedding/openai_embedder.go:125-130](internal/embedding/openai_embedder.go#L125-L130)), and record failed-attempt curator usage into persistent telemetry.

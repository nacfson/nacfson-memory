# `mem1` Priority 1 Evaluation Datasets

Put downloaded evaluation benchmark files in this directory (`*.jsonl`, `*.json`, and `*.parquet` are gitignored via [.gitignore](../../.gitignore)), or pass an external directory via `--dataset-dir` when converting full datasets outside the repository with `eval/tools/convert_datasets.py`.

## Supported Files

- `longmemeval_s.jsonl` (`LongMemEval_S`, `>= 75%` calibration gate)
- `memoryagentbench_conflict.jsonl` (`MemoryAgentBench` Conflict Resolution slice, `>= 85%` calibration gate)

## JSONL Line Schema

Each line in a dataset JSONL file must match:

```json
{
  "sample_id": "sample-001",
  "dataset": "memoryagentbench_conflict",
  "category": "conflict_resolution",
  "question_date": "2026/10/10 (Sat) 09:00",
  "sessions": [
    {
      "session_id": "s1",
      "occurred_at": "2026-10-01T10:00:00Z",
      "turns": [
        {
          "role": "user",
          "content": "Primary database is SQLite.",
          "occurred_at": "2026-10-01T10:00:00Z"
        }
      ]
    }
  ],
  "question": "What is our primary database?",
  "expected_answer": "PostgreSQL 17",
  "expected_answer_aliases": ["Postgres 17"]
}
```

Optional fields:

- `question_date`: injected into the reader prompt only (`"(Asked on <question_date>) " + question`), keeping recall and raw-arm queries unmodified.
- `turns[].occurred_at`: optional per-turn timestamp overriding `session.occurred_at` on ingest (used to preserve strict chronological order across turns within a session).
- `expected_answer_aliases`: alternative accepted answers checked by the deterministic primary scorer.

## Running Evaluations

Offline pipeline smoke test (no external LLM/embedding keys needed, uses 4 embedded synthetic samples):

```bash
export MEM1_DATABASE_URL="postgres://mem1:mem1@127.0.0.1:5432/mem1?sslmode=disable"
./bin/mem1 migrate
./bin/mem1 eval --mock
```

Live calibrated or full benchmark run (**run one invocation per suite** — `--limit` applies across all suites in one invocation, so a combined `--suite=longmemeval_s,memoryagentbench_conflict --limit=25` evaluates zero MAB samples once `longmemeval_s.jsonl` has 25+ rows):

```bash
# Pass an empty --env-file to prevent repo .env values from leaking behind process env.
./bin/mem1 eval \
  --env-file=/path/to/empty.env \
  --expect-curator-base=https://opencode.ai/zen/go/v1 \
  --suite=longmemeval_s \
  --max-tokens=2000 \
  --dataset-dir=/path/to/datasets \
  --limit=25 \
  --raw-arm \
  --drain-timeout=90s \
  --results-out=/path/to/longmemeval_s-cal25.jsonl

./bin/mem1 eval \
  --env-file=/path/to/empty.env \
  --expect-curator-base=https://opencode.ai/zen/go/v1 \
  --suite=memoryagentbench_conflict \
  --max-tokens=2000 \
  --dataset-dir=/path/to/datasets \
  --limit=25 \
  --raw-arm \
  --drain-timeout=90s \
  --results-out=/path/to/mab-cal25.jsonl
```

Key flags:

- `--raw-arm`: runs the in-memory Okapi BM25 raw-turn control arm at `--max-tokens` alongside the curated arm.
- `--results-out=<path>`: writes a `config_fingerprint` header and appends+fsyncs one JSONL `SampleResult` per sample.
- `--resume`: resumes from `--results-out`, verifying the `config_fingerprint`, cancelling leftover `eval-*` jobs, skipping clean or `NonRetryable` samples, and retrying errored or `CuratorDegraded` samples.
- `--drain-timeout=<duration>`: overrides the default `90s` per-session queue drain timeout.
- `--expect-curator-base=<url>`: fails loudly before startup if the resolved curator base URL does not match.

Exit codes:

- `0`: completed run with zero errors, zero violations, and all evaluated suites passing their gates.
- `1`: completed run whose gates or invariants failed, or startup/configuration error.
- `2`: invalid CLI flags or arguments.
- `3`: aborted/incomplete run (3 consecutive transient curated-arm errors or signal/cancellation); re-run the identical command with `--resume`.

### Headless Agent Chat Mode (Opt-In)

When HTTP chat endpoints are quota-exhausted, you can route curator, eval reader, and eval judge chat turns through single headless `paseo` agent turns by setting `MEM1_CHAT_MODE=agent` (default is `http`, unchanged):

- `MEM1_CHAT_MODE=agent` (values: `http` default, `agent`)
- `MEM1_CHAT_AGENT_PROVIDER` (optional, default `antigravity`)
- `MEM1_CHAT_AGENT_MODEL` (optional, default `gemini-4-hydrogen`)
- `MEM1_CHAT_AGENT_TIMEOUT` (optional single-turn duration, default `120s`)

Notes and caveats for `MEM1_CHAT_MODE=agent`:

- HTTP curator/reader/judge endpoint settings, `MEM1_PROVIDER_SESSION_ID` (`x-opencode-session`), and `--expect-curator-base` are not used in `agent` mode (do not pass `--expect-curator-base` when `MEM1_CHAT_MODE=agent`).
- **Usage accounting:** headless agent turns do not return provider prompt/completion token counts; `SampleResult.UsageMissing` is set to `true` with `0` reader/judge tokens, and curator `CurateUsage` records `0` prompt/completion tokens alongside `api_calls` (token counts are never fabricated).
- **Embeddings remain HTTP-only:** `MEM1_EMBED_*` configuration, ZDR validation, and HTTP calls in `internal/embedding` are unchanged, so live eval runs still require an active embeddings endpoint/key.

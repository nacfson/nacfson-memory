#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["pyarrow"]
# ///
"""Offline dataset converter for LongMemEval_S and MemoryAgentBench Conflict Resolution."""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import re
import sys
from typing import Any

DEFAULT_MAX_WRITE_BYTES = 65536
DEFAULT_MAB_SLICE = "factconsolidation_sh_6k"
MAB_SESSION_CHUNK_SIZE = 20
_FACT_MARKER_RE = re.compile(r"(?m)^\s*(?:Fact\s+)?(\d+)\s*[:.)]\s+")


def ingest_turn_bytes(role: str, content: str) -> int:
    """Return the UTF-8 byte length after runner role-prefixing."""
    r = role.strip()
    c = content.strip()
    formatted = f"{r}: {c}" if r else c
    return len(formatted.encode("utf-8"))


def parse_longmemeval_date(raw: Any) -> str:
    """Parse LongMemEval '%Y/%m/%d (%a) %H:%M' timestamp as UTC and emit RFC3339."""
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError(f"invalid LongMemEval haystack date: {raw!r}")
    try:
        dt = datetime.strptime(raw.strip(), "%Y/%m/%d (%a) %H:%M").replace(tzinfo=timezone.utc)
    except ValueError as exc:
        raise ValueError(f"unparseable LongMemEval date {raw!r}: {exc}") from exc
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _extract_answer_fields(raw_answer: Any, context_label: str) -> tuple[str, list[str]]:
    if raw_answer is None:
        raise ValueError(f"{context_label}: answer must not be None")
    if isinstance(raw_answer, list):
        if not raw_answer:
            raise ValueError(f"{context_label}: answer list is empty")
        primary = str(raw_answer[0])
        aliases = [str(item) for item in raw_answer[1:] if str(item).strip()]
        return primary, aliases
    return str(raw_answer), []


def split_numbered_facts(context: str) -> list[str]:
    """Split a numbered MAB context string into 'Fact <num>: <body>' entries."""
    if not isinstance(context, str) or not context.strip():
        raise ValueError("MAB context must be a non-empty string")
    matches = list(_FACT_MARKER_RE.finditer(context))
    if not matches:
        raise ValueError("MAB context contains no numbered fact markers")

    facts: list[str] = []
    for idx, m in enumerate(matches):
        num = m.group(1)
        start = m.end()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(context)
        body = context[start:end].strip()
        if not body:
            raise ValueError(f"MAB fact {num} has an empty body")
        facts.append(f"Fact {num}: {body}")
    return facts


def _load_json_records(path: Path) -> list[dict[str, Any]]:
    with path.open("r", encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, list) or not data:
        raise ValueError(f"{path}: expected non-empty JSON array")
    for idx, row in enumerate(data):
        if not isinstance(row, dict):
            raise ValueError(f"{path}: record {idx} is not a JSON object")
    return data


def _load_mab_records(path: Path, slice_name: str) -> list[dict[str, Any]]:
    suffix = path.suffix.lower()
    if suffix == ".parquet":
        try:
            import pyarrow.parquet as pq
        except ImportError as exc:
            raise RuntimeError(
                "pyarrow is required to read .parquet files; run via 'uv run --with pyarrow'"
            ) from exc
        rows = pq.read_table(path).to_pylist()
    elif suffix == ".jsonl":
        rows = []
        with path.open("r", encoding="utf-8") as fh:
            for line_no, raw in enumerate(fh, start=1):
                stripped = raw.strip()
                if not stripped:
                    continue
                obj = json.loads(stripped)
                if not isinstance(obj, dict):
                    raise ValueError(f"{path}:{line_no}: expected JSON object")
                rows.append(obj)
    elif suffix == ".json":
        with path.open("r", encoding="utf-8") as fh:
            data = json.load(fh)
        if isinstance(data, list):
            rows = data
        elif isinstance(data, dict):
            if slice_name in data and isinstance(data[slice_name], list):
                rows = data[slice_name]
            else:
                rows = []
                for v in data.values():
                    if isinstance(v, list):
                        rows.extend(v)
        else:
            raise ValueError(f"{path}: unexpected JSON top-level type {type(data).__name__}")
    else:
        raise ValueError(f"{path}: unsupported MAB file extension {suffix!r}")

    if not rows:
        raise ValueError(f"{path}: loaded 0 MAB records")
    for idx, row in enumerate(rows):
        if not isinstance(row, dict):
            raise ValueError(f"{path}: record {idx} is not an object")
    return rows


def convert_longmemeval(
    input_path: Path,
    out_dir: Path,
    max_write_bytes: int = DEFAULT_MAX_WRITE_BYTES,
) -> dict[str, Any]:
    """Convert LongMemEval_S JSON into runner JSONL schema."""
    rows = _load_json_records(input_path)
    print(f"longmemeval top-level keys: {sorted(rows[0].keys())}")

    required = {
        "question_id",
        "question_type",
        "question_date",
        "question",
        "answer",
        "haystack_sessions",
        "haystack_dates",
    }

    out_path = out_dir / "longmemeval_s.jsonl"
    out_dir.mkdir(parents=True, exist_ok=True)

    max_turn_bytes = 0
    oversized_turns = 0
    total_turns = 0
    sample_count = 0

    with out_path.open("w", encoding="utf-8") as out_fh:
        for idx, row in enumerate(rows):
            missing = sorted(required - row.keys())
            if missing:
                raise ValueError(f"longmemeval record {idx}: missing required keys {missing}")

            sample_id = str(row["question_id"]).strip()
            if not sample_id:
                raise ValueError(f"longmemeval record {idx}: empty question_id")

            qtype = str(row["question_type"]).strip()
            if not qtype:
                raise ValueError(f"longmemeval record {idx} ({sample_id}): empty question_type")
            category = f"{qtype}_abs" if sample_id.endswith("_abs") and not qtype.endswith("_abs") else qtype

            if row["question_date"] is None:
                raise ValueError(f"longmemeval record {idx} ({sample_id}): question_date is None")
            question_date = str(row["question_date"]).strip()
            if not question_date:
                raise ValueError(f"longmemeval record {idx} ({sample_id}): empty question_date")

            if row["question"] is None or not str(row["question"]).strip():
                raise ValueError(f"longmemeval record {idx} ({sample_id}): empty question")
            question = str(row["question"])

            expected_answer, aliases = _extract_answer_fields(
                row["answer"], f"longmemeval record {idx} ({sample_id})"
            )

            haystack_sessions = row["haystack_sessions"]
            haystack_dates = row["haystack_dates"]
            if not isinstance(haystack_sessions, list) or not isinstance(haystack_dates, list):
                raise ValueError(
                    f"longmemeval record {idx} ({sample_id}): haystack_sessions/dates must be lists"
                )
            if len(haystack_sessions) != len(haystack_dates):
                raise ValueError(
                    f"longmemeval record {idx} ({sample_id}): haystack_sessions ({len(haystack_sessions)}) != haystack_dates ({len(haystack_dates)})"
                )

            session_ids = row.get("haystack_session_ids")
            sessions: list[dict[str, Any]] = []
            for s_idx, (raw_turns, raw_date) in enumerate(zip(haystack_sessions, haystack_dates)):
                if not isinstance(raw_turns, list):
                    raise ValueError(
                        f"longmemeval record {idx} ({sample_id}) session {s_idx}: turns must be a list"
                    )
                occurred_at = parse_longmemeval_date(raw_date)
                sid = f"s{s_idx + 1}"
                if isinstance(session_ids, list) and s_idx < len(session_ids) and str(session_ids[s_idx]).strip():
                    sid = str(session_ids[s_idx]).strip()

                turns: list[dict[str, Any]] = []
                for t_idx, t in enumerate(raw_turns):
                    if not isinstance(t, dict) or "role" not in t or "content" not in t:
                        raise ValueError(
                            f"longmemeval record {idx} ({sample_id}) session {s_idx} turn {t_idx}: missing role/content"
                        )
                    role = str(t["role"]).strip()
                    content = str(t["content"])
                    total_turns += 1
                    nbytes = ingest_turn_bytes(role, content)
                    if nbytes > max_turn_bytes:
                        max_turn_bytes = nbytes
                    if nbytes > max_write_bytes:
                        oversized_turns += 1
                    turns.append({"role": role, "content": content})

                sessions.append(
                    {
                        "session_id": sid,
                        "occurred_at": occurred_at,
                        "turns": turns,
                    }
                )

            sample: dict[str, Any] = {
                "sample_id": sample_id,
                "dataset": "longmemeval_s",
                "category": category,
                "sessions": sessions,
                "question": question,
                "question_date": question_date,
                "expected_answer": expected_answer,
            }
            if aliases:
                sample["expected_answer_aliases"] = aliases

            out_fh.write(json.dumps(sample, ensure_ascii=False) + "\n")
            sample_count += 1

    stats = {
        "out_path": str(out_path),
        "samples": sample_count,
        "turns": total_turns,
        "max_turn_bytes": max_turn_bytes,
        "oversized_turns": oversized_turns,
        "max_write_bytes": max_write_bytes,
    }
    print(
        f"longmemeval converted: samples={sample_count} turns={total_turns} "
        f"max_turn_bytes={max_turn_bytes} oversized_turns={oversized_turns} "
        f"(limit={max_write_bytes}) -> {out_path}"
    )
    return stats


def _extract_mab_source(row: dict[str, Any]) -> str:
    meta = row.get("metadata")
    if isinstance(meta, dict) and meta.get("source") is not None:
        return str(meta["source"]).strip()
    if row.get("source") is not None:
        return str(row["source"]).strip()
    return ""


def convert_mab(
    input_path: Path,
    out_dir: Path,
    slice_name: str = DEFAULT_MAB_SLICE,
    max_write_bytes: int = DEFAULT_MAX_WRITE_BYTES,
) -> dict[str, Any]:
    """Convert MemoryAgentBench Conflict_Resolution slice into runner JSONL schema."""
    rows = _load_mab_records(input_path, slice_name)
    print(f"mab top-level keys: {sorted(rows[0].keys())}")

    filtered = [r for r in rows if _extract_mab_source(r) == slice_name]
    if not filtered:
        available = sorted({_extract_mab_source(r) for r in rows if _extract_mab_source(r)})
        raise ValueError(
            f"MAB slice {slice_name!r} matched 0 rows in {input_path}; available sources: {available}"
        )

    out_path = out_dir / "memoryagentbench_conflict.jsonl"
    out_dir.mkdir(parents=True, exist_ok=True)

    base_ts = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    total_facts = 0
    total_sessions = 0
    total_questions = 0
    max_turn_bytes = 0
    oversized_turns = 0

    with out_path.open("w", encoding="utf-8") as out_fh:
        for row_idx, row in enumerate(filtered):
            for req_key in ("context", "questions", "answers", "metadata"):
                if req_key not in row:
                    raise ValueError(f"MAB row {row_idx}: missing required key {req_key!r}")

            meta = row["metadata"]
            if not isinstance(meta, dict):
                raise ValueError(f"MAB row {row_idx}: metadata must be a dict")
            for meta_key in ("source", "qa_pair_ids"):
                if meta_key not in meta:
                    raise ValueError(f"MAB row {row_idx}: metadata missing {meta_key!r}")

            questions = row["questions"]
            answers = row["answers"]
            qa_pair_ids = meta["qa_pair_ids"]
            if not isinstance(questions, list) or not isinstance(answers, list) or not isinstance(qa_pair_ids, list):
                raise ValueError(f"MAB row {row_idx}: questions, answers, and qa_pair_ids must be lists")
            if not questions:
                raise ValueError(f"MAB row {row_idx}: questions list is empty")
            if not (len(questions) == len(answers) == len(qa_pair_ids)):
                raise ValueError(
                    f"MAB row {row_idx}: length mismatch questions={len(questions)} answers={len(answers)} qa_pair_ids={len(qa_pair_ids)}"
                )

            facts = split_numbered_facts(row["context"])
            total_facts += len(facts)
            fact_turns: list[dict[str, Any]] = []
            for f_idx, fact_text in enumerate(facts):
                fact_ts = (base_ts + timedelta(minutes=f_idx)).strftime("%Y-%m-%dT%H:%M:%SZ")
                nbytes = ingest_turn_bytes("user", fact_text)
                if nbytes > max_turn_bytes:
                    max_turn_bytes = nbytes
                if nbytes > max_write_bytes:
                    oversized_turns += 1
                fact_turns.append(
                    {
                        "role": "user",
                        "content": fact_text,
                        "occurred_at": fact_ts,
                    }
                )

            sessions: list[dict[str, Any]] = []
            for c_idx in range(0, len(fact_turns), MAB_SESSION_CHUNK_SIZE):
                chunk = fact_turns[c_idx : c_idx + MAB_SESSION_CHUNK_SIZE]
                sessions.append(
                    {
                        "session_id": f"s{len(sessions) + 1}",
                        "occurred_at": chunk[0]["occurred_at"],
                        "turns": chunk,
                    }
                )
            total_sessions += len(sessions)

            category = str(meta["source"]).strip()
            for q_idx, (raw_q, raw_a, raw_qid) in enumerate(zip(questions, answers, qa_pair_ids)):
                sample_id = str(raw_qid).strip()
                if not sample_id:
                    raise ValueError(f"MAB row {row_idx} question {q_idx}: empty qa_pair_id")
                if raw_q is None or not str(raw_q).strip():
                    raise ValueError(f"MAB row {row_idx} ({sample_id}): empty question")
                expected_answer, aliases = _extract_answer_fields(
                    raw_a, f"MAB row {row_idx} ({sample_id})"
                )

                sample: dict[str, Any] = {
                    "sample_id": sample_id,
                    "dataset": "memoryagentbench_conflict",
                    "category": category,
                    "sessions": sessions,
                    "question": str(raw_q),
                    "expected_answer": expected_answer,
                }
                if aliases:
                    sample["expected_answer_aliases"] = aliases

                out_fh.write(json.dumps(sample, ensure_ascii=False) + "\n")
                total_questions += 1

    stats = {
        "out_path": str(out_path),
        "slice": slice_name,
        "contexts": len(filtered),
        "facts": total_facts,
        "sessions_per_context_total": total_sessions,
        "samples": total_questions,
        "max_turn_bytes": max_turn_bytes,
        "oversized_turns": oversized_turns,
        "max_write_bytes": max_write_bytes,
    }
    print(
        f"mab converted: slice={slice_name} contexts={len(filtered)} facts={total_facts} "
        f"sessions={total_sessions} questions={total_questions} "
        f"max_turn_bytes={max_turn_bytes} oversized_turns={oversized_turns} "
        f"(limit={max_write_bytes}) -> {out_path}"
    )
    return stats


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Convert LongMemEval_S and MemoryAgentBench Conflict Resolution datasets to mem1 eval JSONL."
    )
    parser.add_argument("--longmemeval", type=Path, help="Path to longmemeval_s_cleaned.json")
    parser.add_argument("--mab", type=Path, help="Path to MAB Conflict_Resolution file (.parquet/.json/.jsonl)")
    parser.add_argument(
        "--mab-slice",
        default=DEFAULT_MAB_SLICE,
        help=f"MAB slice source name to extract (default: {DEFAULT_MAB_SLICE})",
    )
    parser.add_argument("--out-dir", type=Path, required=True, help="Output directory outside repo")
    parser.add_argument(
        "--max-write-bytes",
        type=int,
        default=DEFAULT_MAX_WRITE_BYTES,
        help=f"Write byte threshold for oversized turn reporting (default: {DEFAULT_MAX_WRITE_BYTES})",
    )
    args = parser.parse_args(argv)

    if args.longmemeval is None and args.mab is None:
        parser.error("at least one of --longmemeval or --mab is required")
    if args.max_write_bytes < 1:
        parser.error("--max-write-bytes must be >= 1")

    if args.longmemeval is not None:
        convert_longmemeval(args.longmemeval, args.out_dir, args.max_write_bytes)
    if args.mab is not None:
        convert_mab(args.mab, args.out_dir, args.mab_slice, args.max_write_bytes)
    return 0


if __name__ == "__main__":
    sys.exit(main())

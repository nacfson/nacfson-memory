"""Offline unit tests for eval/tools/convert_datasets.py."""

from __future__ import annotations

from datetime import datetime
import json
from pathlib import Path
import sys
import tempfile
import types
import unittest

TOOLS_DIR = Path(__file__).resolve().parent
if str(TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(TOOLS_DIR))

import convert_datasets as cd


class ConvertDatasetsTest(unittest.TestCase):
    def test_longmemeval_mapping_dates_abs_question_date_and_oversized(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            src = tmp_path / "longmemeval_s_cleaned.json"
            out_dir = tmp_path / "out"
            big_content = "x" * 65532  # "user: " (6 bytes) + 65532 = 65538 > 65536
            records = [
                {
                    "question_id": "q_100",
                    "question_type": "single-session-user",
                    "question_date": "2023/05/21 (Sun) 19:42",
                    "question": "What database did I choose?",
                    "answer": 17,
                    "haystack_session_ids": ["sess-a", "sess-b"],
                    "haystack_dates": ["2023/05/20 (Sat) 09:15", "2023/05/21 (Sun) 10:00"],
                    "haystack_sessions": [
                        [
                            {"role": "user", "content": "We picked Postgres 17."},
                            {"role": "assistant", "content": "Noted Postgres 17."},
                        ],
                        [
                            {"role": "user", "content": big_content},
                        ],
                    ],
                },
                {
                    "question_id": "q_200_abs",
                    "question_type": "knowledge-update",
                    "question_date": "2023/06/01 (Thu) 08:00",
                    "question": "Where is my secret bike parked?",
                    "answer": ["unknown", "not mentioned"],
                    "haystack_dates": ["2023/05/30 (Tue) 12:00"],
                    "haystack_sessions": [
                        [{"role": "user", "content": "I rode my scooter."}],
                    ],
                },
            ]
            src.write_text(json.dumps(records), encoding="utf-8")

            stats = cd.convert_longmemeval(src, out_dir)
            self.assertEqual(stats["samples"], 2)
            self.assertEqual(stats["oversized_turns"], 1)
            self.assertEqual(stats["max_turn_bytes"], 6 + 65532)

            lines = (out_dir / "longmemeval_s.jsonl").read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 2)

            first = json.loads(lines[0])
            self.assertEqual(first["sample_id"], "q_100")
            self.assertEqual(first["dataset"], "longmemeval_s")
            self.assertEqual(first["category"], "single-session-user")
            self.assertEqual(first["question"], "What database did I choose?")
            self.assertEqual(first["question_date"], "2023/05/21 (Sun) 19:42")
            self.assertEqual(first["expected_answer"], "17")
            self.assertNotIn("expected_answer_aliases", first)
            self.assertEqual(first["sessions"][0]["session_id"], "sess-a")
            self.assertEqual(first["sessions"][0]["occurred_at"], "2023-05-20T09:15:00Z")
            self.assertEqual(first["sessions"][1]["occurred_at"], "2023-05-21T10:00:00Z")

            second = json.loads(lines[1])
            self.assertEqual(second["sample_id"], "q_200_abs")
            self.assertEqual(second["category"], "knowledge-update_abs")
            self.assertEqual(second["expected_answer"], "unknown")
            self.assertEqual(second["expected_answer_aliases"], ["not mentioned"])

    def test_longmemeval_fails_loudly_on_missing_field_or_bad_date(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            out_dir = tmp_path / "out"

            bad_missing = tmp_path / "missing.json"
            bad_missing.write_text(json.dumps([{"question_id": "x"}]), encoding="utf-8")
            with self.assertRaises(ValueError):
                cd.convert_longmemeval(bad_missing, out_dir)

            bad_date = tmp_path / "bad_date.json"
            bad_date.write_text(
                json.dumps(
                    [
                        {
                            "question_id": "q1",
                            "question_type": "single-session-user",
                            "question_date": "2023/05/21 (Sun) 10:00",
                            "question": "Q?",
                            "answer": "A",
                            "haystack_dates": ["not-a-date"],
                            "haystack_sessions": [[{"role": "user", "content": "hi"}]],
                        }
                    ]
                ),
                encoding="utf-8",
            )
            with self.assertRaises(ValueError):
                cd.convert_longmemeval(bad_date, out_dir)

    def test_mab_mapping_with_mocked_parquet_and_json(self) -> None:
        facts_lines = [f"Fact {i}: Entity {i} uses color_{i}." for i in range(1, 26)]
        context = "\n".join(facts_lines)
        rows = [
            {
                "context": "Fact 1: Ignore larger slice.",
                "questions": ["Ignore?"],
                "answers": ["Ignore"],
                "metadata": {"source": "factconsolidation_sh_32k", "qa_pair_ids": ["skip-1"]},
            },
            {
                "context": context,
                "questions": ["What color does Entity 5 use?", "What color does Entity 25 use?"],
                "answers": [["color_5", "colour_5"], "color_25"],
                "metadata": {
                    "source": "factconsolidation_sh_6k",
                    "qa_pair_ids": ["mab-q1", "mab-q2"],
                },
            },
        ]

        fake_table = types.SimpleNamespace(to_pylist=lambda: rows)
        fake_pq = types.ModuleType("pyarrow.parquet")
        fake_pq.read_table = lambda _path: fake_table
        fake_pa = types.ModuleType("pyarrow")
        fake_pa.parquet = fake_pq

        orig_pa = sys.modules.get("pyarrow")
        orig_pq = sys.modules.get("pyarrow.parquet")
        sys.modules["pyarrow"] = fake_pa
        sys.modules["pyarrow.parquet"] = fake_pq
        try:
            with tempfile.TemporaryDirectory() as tmp:
                tmp_path = Path(tmp)
                parquet_path = tmp_path / "mab.parquet"
                parquet_path.write_bytes(b"mock-parquet")
                out_dir = tmp_path / "out"

                stats = cd.convert_mab(parquet_path, out_dir)
                self.assertEqual(stats["slice"], "factconsolidation_sh_6k")
                self.assertEqual(stats["facts"], 25)
                self.assertEqual(stats["samples"], 2)

                lines = (out_dir / "memoryagentbench_conflict.jsonl").read_text(encoding="utf-8").splitlines()
                self.assertEqual(len(lines), 2)

                s1 = json.loads(lines[0])
                self.assertEqual(s1["sample_id"], "mab-q1")
                self.assertEqual(s1["dataset"], "memoryagentbench_conflict")
                self.assertEqual(s1["category"], "factconsolidation_sh_6k")
                self.assertEqual(s1["expected_answer"], "color_5")
                self.assertEqual(s1["expected_answer_aliases"], ["colour_5"])
                self.assertNotIn("higher number", json.dumps(s1).lower())
                self.assertEqual(len(s1["sessions"]), 2)
                self.assertEqual(len(s1["sessions"][0]["turns"]), 20)
                self.assertEqual(len(s1["sessions"][1]["turns"]), 5)

                timestamps: list[datetime] = []
                turn_idx = 0
                for sess in s1["sessions"]:
                    for turn in sess["turns"]:
                        turn_idx += 1
                        self.assertEqual(turn["role"], "user")
                        self.assertTrue(turn["content"].startswith(f"Fact {turn_idx}: "))
                        timestamps.append(datetime.fromisoformat(turn["occurred_at"].replace("Z", "+00:00")))
                for prev, curr in zip(timestamps, timestamps[1:]):
                    self.assertLess(prev, curr)

                s2 = json.loads(lines[1])
                self.assertEqual(s2["sample_id"], "mab-q2")
                self.assertEqual(s2["expected_answer"], "color_25")
                self.assertNotIn("expected_answer_aliases", s2)
        finally:
            if orig_pa is None:
                sys.modules.pop("pyarrow", None)
            else:
                sys.modules["pyarrow"] = orig_pa
            if orig_pq is None:
                sys.modules.pop("pyarrow.parquet", None)
            else:
                sys.modules["pyarrow.parquet"] = orig_pq

    def test_mab_fails_on_missing_slice_or_bad_metadata(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bad = tmp_path / "mab.json"
            bad.write_text(
                json.dumps(
                    [
                        {
                            "context": "Fact 1: ok",
                            "questions": ["q"],
                            "answers": ["a"],
                            "metadata": {"source": "other_slice", "qa_pair_ids": ["1"]},
                        }
                    ]
                ),
                encoding="utf-8",
            )
            with self.assertRaises(ValueError):
                cd.convert_mab(bad, tmp_path / "out")


if __name__ == "__main__":
    unittest.main()

package eval

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/nacfson/nacfson-memory/internal/curation"
	"github.com/nacfson/nacfson-memory/internal/retrieval"
)

func TestPackRawArmBM25RankingAndChronologicalOrderNoTimestamps(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 10, 0, 0, 0, time.UTC)
	sample := Sample{
		SampleID:     "raw-1",
		Dataset:      SuiteLongMemEval,
		QuestionDate: "2026/10/10 (Sat) 12:00",
		Sessions: []Session{
			{
				SessionID:  "s1",
				OccurredAt: t0,
				Turns: []Turn{
					{Role: "user", Content: "Saturday breakfast had oatmeal and berries."},
					{Role: "assistant", Content: "The nightly PostgreSQL backup runs at 02:30 UTC."},
				},
			},
			{
				SessionID:  "s2",
				OccurredAt: t0.Add(24 * time.Hour),
				Turns: []Turn{
					{Role: "user", Content: "Let us talk about weather and hiking trails."},
					{Role: "user", Content: "PostgreSQL backup retention keeps 14 daily snapshots."},
				},
			},
		},
		Question:       "What time does the nightly PostgreSQL backup run?",
		ExpectedAnswer: "02:30 UTC",
	}

	// Budget tight enough to fit only the top evidence turn, verifying BM25 picks s1 turn 2 first.
	respTight, jsonTight, toksTight, err := PackRawArm(sample, 150)
	if err != nil {
		t.Fatalf("PackRawArm tight: %v", err)
	}
	if toksTight > 150 || curation.CountTokens(jsonTight) != toksTight {
		t.Fatalf("unexpected tight token accounting: toks=%d count=%d", toksTight, curation.CountTokens(jsonTight))
	}
	if len(respTight.Memories) != 1 || !strings.Contains(respTight.Memories[0].Body, "02:30 UTC") {
		t.Fatalf("expected BM25 to rank 02:30 UTC evidence turn first, got %+v", respTight.Memories)
	}

	// Larger budget packs multiple turns in stable chronological order without timestamps in Body.
	respFull, jsonFull, toksFull, err := PackRawArm(sample, 2000)
	if err != nil {
		t.Fatalf("PackRawArm full: %v", err)
	}
	if toksFull > 2000 {
		t.Fatalf("expected <= 2000 tokens, got %d", toksFull)
	}
	if len(respFull.Memories) != 4 {
		t.Fatalf("expected all 4 turns to pack at 2000 budget, got %d", len(respFull.Memories))
	}
	wantOrder := []string{
		"user: Saturday breakfast had oatmeal and berries.",
		"assistant: The nightly PostgreSQL backup runs at 02:30 UTC.",
		"user: Let us talk about weather and hiking trails.",
		"user: PostgreSQL backup retention keeps 14 daily snapshots.",
	}
	for i, m := range respFull.Memories {
		if m.Body != wantOrder[i] {
			t.Fatalf("turn %d out of chronological order: got %q, want %q", i, m.Body, wantOrder[i])
		}
		if strings.Contains(m.Body, "2026-10") || strings.Contains(m.Body, "2026/10") || strings.Contains(m.Body, "[") {
			t.Fatalf("raw Body must not carry occurred_at or question_date timestamps: %q", m.Body)
		}
	}

	var parsed retrieval.RecallResponse
	if err := json.Unmarshal([]byte(jsonFull), &parsed); err != nil {
		t.Fatalf("unmarshal RecallResponse: %v", err)
	}
	ans, err := (MockReader{}).Answer(context.Background(), sample.Question, jsonTight)
	if err != nil {
		t.Fatalf("MockReader.Answer: %v", err)
	}
	ok, _ := deterministicMatch(sample.ExpectedAnswer, nil, ans)
	if !ok {
		t.Fatalf("expected MockReader + deterministicMatch to pass on %q", ans)
	}
}

func TestPackRawArmTokenBudgetsAndSkipOversizedTurn(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 10, 0, 0, 0, time.UTC)
	hugeFiller := strings.Repeat("alpha beta gamma delta ", 120)
	sample := Sample{
		SampleID: "raw-budget",
		Dataset:  SuiteLongMemEval,
		Sessions: []Session{
			{
				SessionID:  "s1",
				OccurredAt: t0,
				Turns: []Turn{
					{Role: "user", Content: "alpha beta " + hugeFiller},
					{Role: "user", Content: "alpha target answer is bluebird."},
					{Role: "assistant", Content: "Confirmed bluebird."},
				},
			},
		},
		Question:       "alpha beta target answer",
		ExpectedAnswer: "bluebird",
	}

	for _, budget := range []int{50, 500, 2000} {
		resp, rawJSON, toks, err := PackRawArm(sample, budget)
		if err != nil {
			t.Fatalf("PackRawArm(%d): %v", budget, err)
		}
		if toks > budget {
			t.Fatalf("budget %d breached: got %d tokens", budget, toks)
		}
		if got := curation.CountTokens(rawJSON); got != toks {
			t.Fatalf("budget %d token mismatch: returned %d, CountTokens=%d", budget, toks, got)
		}
		if budget == 500 {
			joined := ""
			for _, m := range resp.Memories {
				joined += m.Body + "\n"
			}
			if !strings.Contains(joined, "bluebird") {
				t.Fatalf("expected oversized first turn to be skipped so smaller turn packs at budget=500; got %q", joined)
			}
		}
	}
}

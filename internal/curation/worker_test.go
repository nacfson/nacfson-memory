package curation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/pkoukk/tiktoken-go"
	tiktoken_loader "github.com/pkoukk/tiktoken-go-loader"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"github.com/nacfson/nacfson-memory/internal/graph"
	"github.com/nacfson/nacfson-memory/internal/search"
	"github.com/nacfson/nacfson-memory/internal/storage"
)

func TestTokenCountingTruncationAndSpecialTokens(t *testing.T) {
	// Special tokens like <|endoftext|> must never fail or panic under EncodeOrdinary.
	special := "alpha beta <|endoftext|> gamma delta " + strings.Repeat("word ", 200)
	n := CountTokens(special)
	if n <= 150 {
		t.Fatalf("expected > 150 tokens, got %d", n)
	}
	if CountTokens("") != 0 {
		t.Fatalf("expected 0 tokens for empty string")
	}

	trunc, didTrunc := TruncateTokens(special, 25)
	if !didTrunc || CountTokens(trunc) > 25 {
		t.Fatalf("expected truncated <= 25 tokens, got didTrunc=%v tokens=%d", didTrunc, CountTokens(trunc))
	}
	if _, didZero := TruncateTokens("hello", 0); !didZero {
		t.Fatalf("expected maxTokens=0 on non-empty string to report truncated")
	}

	// Concurrent safety under -race.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				if c := CountTokens("PostgreSQL 17 halfvec index <|endoftext|>"); c == 0 {
					t.Errorf("unexpected zero count")
				}
			}
		}()
	}
	wg.Wait()
}

func TestTruncateProvisionalBodyAndSummary(t *testing.T) {
	short, n := TruncateProvisionalBody("  short note  ")
	if short != "short note" || n != CountTokens("short note") {
		t.Fatalf("unexpected short provisional body: %q (%d)", short, n)
	}

	huge := strings.Repeat("postgres pgvector curation backoff retry configuration detail ", 350)
	trunc, tn := TruncateProvisionalBody(huge)
	if !strings.HasSuffix(trunc, ProvisionalTruncatedSuffix) {
		t.Fatalf("expected truncated suffix, got tail %q", trunc[len(trunc)-50:])
	}
	if tn > MaxBodyTokens || CountTokens(trunc) > MaxBodyTokens {
		t.Fatalf("provisional body exceeded %d tokens: %d", MaxBodyTokens, tn)
	}

	stub := ExtractProvisionalSummary("line one\n\nline two\r\n  " + strings.Repeat("x", 200))
	if !IsValidSummaryStub(stub) {
		t.Fatalf("expected valid single-line <= 180 rune stub, got %q", stub)
	}
	if ExtractProvisionalSummary("   ") != "provisional note" {
		t.Fatalf("expected default stub for whitespace")
	}
}

func TestBreakerTransitionsWithMockClock(t *testing.T) {
	now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	b := NewBreakerWithClock(3, 60*time.Second, func() time.Time { return now })

	if !b.Allow() || b.IsOpen() {
		t.Fatalf("new breaker should allow calls")
	}
	if b.RecordFailure(errors.New("err1")) || b.IsOpen() {
		t.Fatalf("1st failure must not open breaker")
	}
	if b.RecordFailure(errors.New("err2")) || b.IsOpen() {
		t.Fatalf("2nd failure must not open breaker")
	}
	if !b.RecordFailure(errors.New("err3")) || !b.IsOpen() || b.Allow() {
		t.Fatalf("3rd failure must open breaker and block calls")
	}
	if st := b.Status(); st.State != BreakerOpen || st.CooldownRemainingMs <= 0 {
		t.Fatalf("unexpected open status: %+v", st)
	}

	// Advance past cooldown -> Allow transitions to half_open.
	now = now.Add(61 * time.Second)
	if b.IsOpen() || !b.Allow() {
		t.Fatalf("breaker should transition to half_open after cooldown")
	}
	if st := b.Status(); st.State != BreakerHalfOpen {
		t.Fatalf("expected half_open state, got %+v", st)
	}

	// Failure in half_open immediately re-opens breaker.
	if !b.RecordFailure(errors.New("probe fail")) || !b.IsOpen() {
		t.Fatalf("failure in half_open should re-open breaker")
	}

	// Recover -> closed.
	now = now.Add(61 * time.Second)
	if !b.Allow() {
		t.Fatalf("expected half_open allow after 2nd cooldown")
	}
	b.RecordSuccess()
	if st := b.Status(); st.State != BreakerClosed || st.ConsecutiveFailures != 0 {
		t.Fatalf("expected closed reset status, got %+v", st)
	}
}

func TestValidatePlanAllRules(t *testing.T) {
	in1 := uuid.New()
	in2 := uuid.New()
	memA := uuid.New()
	memB := uuid.New()
	memConst := uuid.New()

	baseProjectVctx := ValidationContext{
		WorkspaceID:     "payments",
		WorkspaceKind:   storage.KindProject,
		SourceAuthority: "agent_observed",
		ClaimedInboxIDs: []uuid.UUID{in1, in2},
		ActiveCandidates: map[uuid.UUID]CandidateView{
			memA: {
				MemoryID: memA, Durability: storage.DurabilityDurable, TopicKey: "primary-db", CurrentVersion: 2,
			},
			memB: {
				MemoryID: memB, Durability: storage.DurabilityWorking, TopicKey: "wal-pragma", CurrentVersion: 1,
			},
			memConst: {
				MemoryID: memConst, Durability: storage.DurabilityConstitution, TopicKey: "rule-const", CurrentVersion: 1,
			},
		},
		ExistingEdges: map[uuid.UUID][]uuid.UUID{
			memB: {memA}, // B -> A
		},
	}

	validPlan := CuratePlan{
		Mutations: []CurateMutation{
			{
				InboxIDs:       []uuid.UUID{in1},
				Action:         ActionRevise,
				Category:       CategoryProjectTechnical,
				TargetMemoryID: &memA,
				Durability:     storage.DurabilityDurable,
				TopicKey:       "primary-db",
				SummaryStub:    "Primary DB updated details",
				Body:           "PostgreSQL 17 with streaming replication",
				Rationale:      "additive update",
			},
			{
				InboxIDs:  []uuid.UUID{in2},
				Action:    ActionNoop,
				Category:  CategoryWorkflowNote,
				Rationale: "filler skipped",
			},
		},
	}
	if err := ValidatePlan(baseProjectVctx, validPlan); err != nil {
		t.Fatalf("expected valid plan to pass, got %v", err)
	}

	invalidCases := []struct {
		name string
		vctx ValidationContext
		plan CuratePlan
		want string
	}{
		{
			name: "missing inbox coverage",
			vctx: baseProjectVctx,
			plan: CuratePlan{Mutations: validPlan.Mutations[:1]},
			want: "covered 1 of 2",
		},
		{
			name: "unclaimed inbox id",
			vctx: baseProjectVctx,
			plan: CuratePlan{Mutations: []CurateMutation{
				{InboxIDs: []uuid.UUID{in1, in2, uuid.New()}, Action: ActionNoop, Rationale: "extra"},
			}},
			want: "unclaimed inbox_id",
		},
		{
			name: "constitution write forbidden",
			vctx: baseProjectVctx,
			plan: CuratePlan{Mutations: []CurateMutation{
				{
					InboxIDs: []uuid.UUID{in1, in2}, Action: ActionCreate, Category: CategoryProjectTechnical,
					Durability: storage.DurabilityConstitution, TopicKey: "forbidden", SummaryStub: "S", Body: "B", Rationale: "R",
				},
			}},
			want: "constitution",
		},
		{
			name: "cannot mutate constitution candidate",
			vctx: baseProjectVctx,
			plan: CuratePlan{Mutations: []CurateMutation{
				{
					InboxIDs: []uuid.UUID{in1, in2}, Action: ActionRevise, Category: CategoryProjectTechnical,
					TargetMemoryID: &memConst, Durability: storage.DurabilityDurable, TopicKey: "rule-const", SummaryStub: "S", Body: "B", Rationale: "R",
				},
			}},
			want: "cannot modify constitution",
		},
		{
			name: "general workspace rejects project_technical",
			vctx: ValidationContext{
				WorkspaceID:     storage.WorkspaceGeneral,
				WorkspaceKind:   storage.KindGeneral,
				ClaimedInboxIDs: []uuid.UUID{in1},
			},
			plan: CuratePlan{Mutations: []CurateMutation{
				{
					InboxIDs: []uuid.UUID{in1}, Action: ActionCreate, Category: CategoryProjectTechnical,
					Durability: storage.DurabilityDurable, TopicKey: "bad-general", SummaryStub: "S", Body: "B", Rationale: "R",
				},
			}},
			want: "personal_profile or personal_preference",
		},
		{
			name: "general workspace rejects working durability",
			vctx: ValidationContext{
				WorkspaceID:     storage.WorkspaceGeneral,
				WorkspaceKind:   storage.KindGeneral,
				ClaimedInboxIDs: []uuid.UUID{in1},
			},
			plan: CuratePlan{Mutations: []CurateMutation{
				{
					InboxIDs: []uuid.UUID{in1}, Action: ActionCreate, Category: CategoryPersonalProfile,
					Durability: storage.DurabilityWorking, TopicKey: "user-loc", SummaryStub: "S", Body: "B", Rationale: "R",
				},
			}},
			want: "working durability",
		},
		{
			name: "bad topic_key regex",
			vctx: baseProjectVctx,
			plan: CuratePlan{Mutations: []CurateMutation{
				{
					InboxIDs: []uuid.UUID{in1, in2}, Action: ActionCreate, Category: CategoryProjectTechnical,
					Durability: storage.DurabilityDurable, TopicKey: "UPPER_CASE", SummaryStub: "S", Body: "B", Rationale: "R",
				},
			}},
			want: "topic_key",
		},
		{
			name: "multiline summary_stub rejected",
			vctx: baseProjectVctx,
			plan: CuratePlan{Mutations: []CurateMutation{
				{
					InboxIDs: []uuid.UUID{in1, in2}, Action: ActionCreate, Category: CategoryProjectTechnical,
					Durability: storage.DurabilityDurable, TopicKey: "good-slug", SummaryStub: "line1\nline2", Body: "B", Rationale: "R",
				},
			}},
			want: "summary_stub",
		},
		{
			name: "oversized body > 1500 tokens",
			vctx: baseProjectVctx,
			plan: CuratePlan{Mutations: []CurateMutation{
				{
					InboxIDs: []uuid.UUID{in1, in2}, Action: ActionCreate, Category: CategoryProjectTechnical,
					Durability: storage.DurabilityDurable, TopicKey: "big-body", SummaryStub: "Stub",
					Body: strings.Repeat("token ", 1600), Rationale: "R",
				},
			}},
			want: "1500",
		},
		{
			name: "duplicate create topic_key in batch",
			vctx: baseProjectVctx,
			plan: CuratePlan{Mutations: []CurateMutation{
				{
					InboxIDs: []uuid.UUID{in1}, Action: ActionCreate, Category: CategoryProjectTechnical,
					Durability: storage.DurabilityDurable, TopicKey: "same-topic", SummaryStub: "S1", Body: "B1", Rationale: "R1",
				},
				{
					InboxIDs: []uuid.UUID{in2}, Action: ActionCreate, Category: CategoryProjectTechnical,
					Durability: storage.DurabilityDurable, TopicKey: "same-topic", SummaryStub: "S2", Body: "B2", Rationale: "R2",
				},
			}},
			want: "duplicate create topic_key",
		},
		{
			name: "dag cycle detected via existing edge B->A + proposed A->B",
			vctx: baseProjectVctx,
			plan: CuratePlan{Mutations: []CurateMutation{
				{
					InboxIDs: []uuid.UUID{in1, in2}, Action: ActionRevise, Category: CategoryProjectTechnical,
					TargetMemoryID: &memA, Durability: storage.DurabilityDurable, TopicKey: "primary-db", SummaryStub: "A", Body: "A",
					DependsOn: []EdgeSpec{{TargetMemoryID: memB, ExpectedToRev: 1, Rationale: "closes cycle"}},
					Rationale: "R",
				},
			}},
			want: "cycle",
		},
		{
			name: "exceeds 5 depends_on edges",
			vctx: baseProjectVctx,
			plan: CuratePlan{Mutations: []CurateMutation{
				{
					InboxIDs: []uuid.UUID{in1, in2}, Action: ActionCreate, Category: CategoryProjectTechnical,
					Durability: storage.DurabilityDurable, TopicKey: "many-edges", SummaryStub: "S", Body: "B",
					DependsOn: make([]EdgeSpec, graph.MaxActiveOutgoingEdges+1),
					Rationale: "R",
				},
			}},
			want: "depends_on",
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidatePlan(tc.vctx, tc.plan)
			if !errors.Is(err, ErrPlanValidation) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got err=%v, want ErrPlanValidation containing %q", err, tc.want)
			}
		})
	}
}

func TestOpenAICuratorAndMockCurator(t *testing.T) {
	ctx := context.Background()
	in1 := uuid.New()
	in2 := uuid.New()
	candID := uuid.New()

	// Valid structured completion server.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer sk-cur" {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		planJSON, _ := json.Marshal(map[string]any{
			"mutations": []map[string]any{
				{
					"inbox_ids":        []string{in1.String()},
					"action":           "create",
					"category":         "project_technical",
					"target_memory_id": "",
					"durability":       "durable",
					"topic_key":        "queue-engine",
					"summary_stub":     "Use River on PostgreSQL 17",
					"body":             "River handles curation and embedding queues.",
					"depends_on":       nil,
					"rationale":        "durable architecture choice",
				},
			},
		})
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{"message": map[string]any{"content": "```json\n" + string(planJSON) + "\n```"}},
			},
			"usage": map[string]int{"prompt_tokens": 120, "completion_tokens": 45},
		})
	}))
	defer srv.Close()

	cur, err := NewOpenAICurator(OpenAICuratorConfig{
		BaseURL:      srv.URL + "/v1",
		APIKey:       "sk-cur",
		Model:        "gpt-4.1-mini",
		ProviderName: "openai",
		Timeout:      2 * time.Second,
	})
	if err != nil {
		t.Fatalf("new curator: %v", err)
	}
	plan, err := cur.CurateBatch(ctx, CurateRequest{
		WorkspaceID:     "app",
		WorkspaceKind:   storage.KindProject,
		SourceAuthority: "agent_observed",
		InboxItems:      []InboxItemView{{InboxID: in1, Content: "Use River on Postgres 17"}},
	})
	if err != nil {
		t.Fatalf("CurateBatch failed: %v", err)
	}
	if plan.PromptTokens != 120 || plan.CompletionTokens != 45 || len(plan.Mutations) != 1 || plan.Mutations[0].TargetMemoryID != nil {
		t.Fatalf("unexpected decoded plan: %+v", plan)
	}

	// Malformed JSON -> ErrMalformedPlan (wraps ErrPlanValidation).
	malSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"content": "{bad"}}},
		})
	}))
	defer malSrv.Close()
	malCur, _ := NewOpenAICurator(OpenAICuratorConfig{BaseURL: malSrv.URL, Model: "m"})
	if _, err := malCur.CurateBatch(ctx, CurateRequest{}); !errors.Is(err, ErrPlanValidation) {
		t.Fatalf("expected ErrPlanValidation on malformed output, got %v", err)
	}

	// HTTP 500 -> transient error (NOT ErrPlanValidation).
	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "upstream overloaded", http.StatusServiceUnavailable)
	}))
	defer errSrv.Close()
	errCur, _ := NewOpenAICurator(OpenAICuratorConfig{BaseURL: errSrv.URL, Model: "m"})
	if _, err := errCur.CurateBatch(ctx, CurateRequest{}); err == nil || errors.Is(err, ErrPlanValidation) {
		t.Fatalf("expected non-validation transient error on HTTP 503, got %v", err)
	}

	// MockCurator: 'general' boundary drops technical item to noop, preserves personal fact,
	// and project workspace emits supersede / retire / create cleanly.
	mc := NewMockCurator()
	genPlan, err := mc.CurateBatch(ctx, CurateRequest{
		WorkspaceID:   storage.WorkspaceGeneral,
		WorkspaceKind: storage.KindGeneral,
		InboxItems: []InboxItemView{
			{InboxID: in1, Content: "User timezone is Asia/Seoul"},
			{InboxID: in2, Content: "Deploy Postgres 17 API container in Kubernetes"},
		},
	})
	if err != nil {
		t.Fatalf("MockCurator general failed: %v", err)
	}
	if err := ValidatePlan(ValidationContext{
		WorkspaceID: storage.WorkspaceGeneral, WorkspaceKind: storage.KindGeneral, ClaimedInboxIDs: []uuid.UUID{in1, in2},
	}, genPlan); err != nil {
		t.Fatalf("MockCurator general plan failed ValidatePlan: %v", err)
	}

	projPlan, err := mc.CurateBatch(ctx, CurateRequest{
		WorkspaceID:   "app",
		WorkspaceKind: storage.KindProject,
		InboxItems: []InboxItemView{
			{InboxID: in1, Content: "topic:primary-db Switched primary database from SQLite to PostgreSQL 17"},
			{InboxID: in2, Content: "[NOOP] ok sounds good"},
		},
		Candidates: []CandidateView{
			{MemoryID: candID, Durability: storage.DurabilityDurable, TopicKey: "primary-db", CurrentVersion: 1, SummaryStub: "SQLite", Body: "Use SQLite"},
		},
	})
	if err != nil {
		t.Fatalf("MockCurator project failed: %v", err)
	}
	if projPlan.Mutations[0].Action != ActionSupersede || projPlan.Mutations[1].Action != ActionNoop {
		t.Fatalf("unexpected mock project mutations: %+v", projPlan.Mutations)
	}

	// Verify PeriodicJobs constructor & interval.
	pJobs := PeriodicJobs()
	if len(pJobs) != 1 {
		t.Fatalf("expected 1 periodic job, got %d", len(pJobs))
	}

	// OpenAICurator validation errors on config & bad UUID payloads.
	if _, err := NewOpenAICurator(OpenAICuratorConfig{Model: "m"}); err == nil {
		t.Fatalf("expected error on missing curator baseURL")
	}
	if _, err := NewOpenAICurator(OpenAICuratorConfig{BaseURL: "https://api.openai.com/v1"}); err == nil {
		t.Fatalf("expected error on missing curator model")
	}
	badUUIDSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{"message": map[string]any{"content": `{"mutations":[{"inbox_ids":["not-a-uuid"],"action":"noop","rationale":"x"}]}`}},
			},
		})
	}))
	defer badUUIDSrv.Close()
	badCur, _ := NewOpenAICurator(OpenAICuratorConfig{BaseURL: badUUIDSrv.URL, Model: "m"})
	if _, err := badCur.CurateBatch(ctx, CurateRequest{}); !errors.Is(err, ErrMalformedPlan) {
		t.Fatalf("expected ErrMalformedPlan on invalid inbox_id UUID, got %v", err)
	}

	// json_schema unsupported HTTP 400 automatically falls back to json_object and remembers setting.
	var seenFormats []string
	fallbackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			ResponseFormat struct {
				Type string `json:"type"`
			} `json:"response_format"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		seenFormats = append(seenFormats, body.ResponseFormat.Type)
		if body.ResponseFormat.Type == "json_schema" {
			http.Error(w, `{"error":{"message":"response_format json_schema is unavailable"}}`, http.StatusBadRequest)
			return
		}
		planJSON, _ := json.Marshal(map[string]any{
			"mutations": []map[string]any{
				{
					"inbox_ids":  []string{in1.String()},
					"action":     "noop",
					"category":   "project_technical",
					"rationale":  "fallback ok",
					"depends_on": []any{},
				},
			},
		})
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"content": string(planJSON)}}},
		})
	}))
	defer fallbackSrv.Close()

	fbCur, _ := NewOpenAICurator(OpenAICuratorConfig{BaseURL: fallbackSrv.URL, Model: "deepseek-chat"})
	if plan, err := fbCur.CurateBatch(ctx, CurateRequest{InboxItems: []InboxItemView{{InboxID: in1, Content: "ok"}}}); err != nil || len(plan.Mutations) != 1 {
		t.Fatalf("expected json_object fallback success, got plan=%+v err=%v", plan, err)
	}
	if _, err := fbCur.CurateBatch(ctx, CurateRequest{InboxItems: []InboxItemView{{InboxID: in1, Content: "ok"}}}); err != nil {
		t.Fatalf("second call with cached json_object failed: %v", err)
	}
	if len(seenFormats) != 3 || seenFormats[0] != "json_schema" || seenFormats[1] != "json_object" || seenFormats[2] != "json_object" {
		t.Fatalf("unexpected response_format sequence: %v", seenFormats)
	}
}

func TestCountTokensMatchesTiktokenExact(t *testing.T) {
	tiktoken.SetBpeLoader(tiktoken_loader.NewOfflineLoader())
	enc, err := tiktoken.GetEncoding("cl100k_base")
	if err != nil {
		t.Fatalf("load cl100k_base reference encoding: %v", err)
	}

	samples := []string{
		"",
		"a",
		"'",
		"''",
		"'''",
		"'s",
		"'S",
		"'t",
		"'T",
		"'re",
		"'RE",
		"'Re",
		"'ve",
		"'VE",
		"'m",
		"'M",
		"'ll",
		"'LL",
		"'d",
		"'D",
		"'sfoo",
		"'REALLY",
		"'a",
		"'1",
		"I'M",
		"wouldn't've",
		"hello world",
		"I'll verify it's working; they're testing what we've built and shouldn't skip edge-cases.",
		`{"memories":[{"memory_id":"019a0000-0000-7000-8000-000000000111","workspace_id":"ws-1","durability":"durable","topic_key":"primary-db","summary_stub":"PG 17","body":"Primary DB is PostgreSQL 17 with pgvector HALFVEC(1536)."}],"stubs":[],"manifest_etag":"W/\"ws:1+gen:0\"","workspace_revision":1,"degraded":false}`,
		" ",
		"  ",
		"   ",
		" 1",
		"  1",
		"   123",
		"   1234",
		"\t",
		"\t1",
		"\t\t 1",
		"\t  foo",
		"   foo",
		"\u00a0foo",
		"\u3000\u30001",
		"\r\n",
		"\n\r",
		"  \r\n",
		" \r\n  ",
		"  \r\n  foo",
		" \n \n  foo",
		"!",
		" !",
		"  !",
		"!foo",
		" !foo",
		"!?\r\n\n  bar",
		" !\r\n\r",
		"1234567890 42 3.1415926535 100ms 1536 HALFVEC(1536) ²³⁴",
		"서울특별시 PostgreSQL 17 메모리 테스트 🚀✨ — em-dash & non-ASCII naïve résumé",
		"alpha <|endoftext|> beta \r\n\t   gamma   \n\n\ndelta",
		strings.Repeat("PostgreSQL 17 HNSW vector search & GIN lexical retrieval ", 40),
		strings.Repeat("a", 1000),
		strings.Repeat("ab", 350),
		strings.Repeat("한글", 200),
	}

	rng := rand.New(rand.NewSource(42))
	frags := []string{
		"a", "Foo", "BAR", "0", "42", "9999", " ", "  ", "\t", "\r", "\n", "\r\n",
		"'s", "'S", "'RE", "'ve", "'ll", "'m", "'d", "'", "!", "!?", ",", ":", "{", "}", `"`,
		"한글", "🚀", "\u00a0", "\u3000", "memory_id", "_", "-", "\n  ", "  1",
	}
	for i := 0; i < 300; i++ {
		var b strings.Builder
		parts := 1 + rng.Intn(14)
		for j := 0; j < parts; j++ {
			b.WriteString(frags[rng.Intn(len(frags))])
		}
		samples = append(samples, b.String())
	}

	for i, s := range samples {
		want := len(enc.EncodeOrdinary(s))
		got := CountTokens(s)
		if got != want {
			t.Fatalf("sample[%d] token mismatch: CountTokens=%d want=%d text=%q", i, got, want, s)
		}
	}

	// Verify lock-free concurrent execution under -race.
	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				s := samples[(id+j)%len(samples)]
				want := len(enc.EncodeOrdinary(s))
				if got := CountTokens(s); got != want {
					t.Errorf("concurrent mismatch (%d,%d): got=%d want=%d", id, j, got, want)
				}
			}
		}(g)
	}
	wg.Wait()

	// Verify O(N log N) long unbroken piece performance and pure-Go TruncateTokens invariants.
	start := time.Now()
	longToks := CountTokens(strings.Repeat("a", 65536))
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond || longToks == 0 {
		t.Fatalf("unexpected 64KiB single-piece BPE performance: toks=%d elapsed=%s", longToks, elapsed)
	}
	for _, tc := range []struct {
		text      string
		maxTokens int
	}{
		{"hello 🚀 world 🎉 and more tokens", 4},
		{strings.Repeat("한글테스트", 60), 20},
		{strings.Repeat("a", 500), 10},
	} {
		trunc, did := TruncateTokens(tc.text, tc.maxTokens)
		if !did || CountTokens(trunc) > tc.maxTokens || CountTokens(trunc) != len(enc.EncodeOrdinary(trunc)) {
			t.Fatalf("TruncateTokens(%d) invalid: did=%v got=%d enc=%d", tc.maxTokens, did, CountTokens(trunc), len(enc.EncodeOrdinary(trunc)))
		}
	}
}

func TestBuildCandidateLexicalQuery(t *testing.T) {
	t.Parallel()

	if got := buildCandidateLexicalQuery(nil, maxCandidateLexicalQueryBytes); got != "" {
		t.Fatalf("empty batch: got %q, want empty", got)
	}
	if got := buildCandidateLexicalQuery([]storage.InboxItem{{Content: "hello"}}, 0); got != "" {
		t.Fatalf("zero budget: got %q, want empty", got)
	}

	// Short single-turn and multi-turn batches (<= 512 bytes) remain byte-identical.
	shortBatch := []storage.InboxItem{
		{Content: "topic:db PostgreSQL 17 & pgvector"},
		{Content: "line one\nline two — naïve café"},
	}
	wantShort := shortBatch[0].Content + " " + shortBatch[1].Content
	if len(wantShort) > maxCandidateLexicalQueryBytes {
		t.Fatalf("test setup exceeded budget: %d", len(wantShort))
	}
	if got := buildCandidateLexicalQuery(shortBatch, maxCandidateLexicalQueryBytes); got != wantShort {
		t.Fatalf("short batch changed:\n got: %q\nwant: %q", got, wantShort)
	}

	// Exact 512-byte single turn and exact 512-byte multi-turn boundary.
	exact512 := strings.Repeat("a", maxCandidateLexicalQueryBytes)
	if got := buildCandidateLexicalQuery([]storage.InboxItem{
		{Content: exact512},
		{Content: "ignored second turn"},
	}, maxCandidateLexicalQueryBytes); got != exact512 {
		t.Fatalf("exact 512 turn mismatch: len=%d want=%d", len(got), len(exact512))
	}

	exactMulti := []storage.InboxItem{
		{Content: strings.Repeat("b", 255)},
		{Content: strings.Repeat("c", 256)},
		{Content: "ignored third"},
	}
	wantMulti512 := exactMulti[0].Content + " " + exactMulti[1].Content
	if len(wantMulti512) != maxCandidateLexicalQueryBytes {
		t.Fatalf("test setup length=%d want=%d", len(wantMulti512), maxCandidateLexicalQueryBytes)
	}
	if got := buildCandidateLexicalQuery(exactMulti, maxCandidateLexicalQueryBytes); got != wantMulti512 {
		t.Fatalf("exact 512 multi-turn mismatch: got len=%d want=%d", len(got), len(wantMulti512))
	}

	// Oversized single turn (> 4,549 chars) with a 47-hyphen divider past byte 512.
	prefix := strings.Repeat("financial management decision making assignment ", 10) // 480 bytes
	boundaryWord := "capitalbudgetingmetricsandprojections"                          // 37 bytes -> crosses byte 512
	if len(prefix) >= maxCandidateLexicalQueryBytes || len(prefix)+1+len(boundaryWord) <= maxCandidateLexicalQueryBytes {
		t.Fatalf("test setup boundary check failed: prefix=%d combined=%d", len(prefix), len(prefix)+1+len(boundaryWord))
	}
	divider := strings.Repeat("-", 47)
	oversized := prefix + " " + boundaryWord + "\n" + divider + "\n" + strings.Repeat("trailing context detail ", 200)
	if len(oversized) <= 4549 {
		t.Fatalf("expected oversized turn > 4549 bytes, got %d", len(oversized))
	}
	gotOversized := buildCandidateLexicalQuery([]storage.InboxItem{{Content: oversized}}, maxCandidateLexicalQueryBytes)
	if len(gotOversized) > maxCandidateLexicalQueryBytes || !utf8.ValidString(gotOversized) {
		t.Fatalf("oversized query invalid: len=%d validUTF8=%v", len(gotOversized), utf8.ValidString(gotOversized))
	}
	if strings.Contains(gotOversized, "capitalbudgeting") {
		t.Fatalf("expected word crossing byte 512 not to be split mid-token, got tail %q", gotOversized[len(gotOversized)-40:])
	}
	if strings.Contains(gotOversized, "---") {
		t.Fatalf("expected hyphen divider past byte 512 to be excluded")
	}

	// Multi-turn accumulation: Turn 0 fits, Turn 1 clamped at word boundary, Turn 2 skipped.
	turn0 := strings.Repeat("alpha beta ", 27) + "end" // 300 bytes
	turn1 := strings.Repeat("gamma delta ", 20)        // 240 bytes -> remaining budget after space is 211
	gotAccum := buildCandidateLexicalQuery([]storage.InboxItem{
		{Content: turn0},
		{Content: turn1},
		{Content: "turn2 never included"},
	}, maxCandidateLexicalQueryBytes)
	if len(gotAccum) > maxCandidateLexicalQueryBytes {
		t.Fatalf("accumulated query exceeded %d bytes: %d", maxCandidateLexicalQueryBytes, len(gotAccum))
	}
	if !strings.HasPrefix(gotAccum, turn0+" ") {
		t.Fatalf("expected turn0 preserved verbatim, got %q", gotAccum)
	}
	if strings.Contains(gotAccum, "turn2") {
		t.Fatalf("expected turn2 excluded, got %q", gotAccum)
	}
	if strings.HasSuffix(gotAccum, "gam") || strings.HasSuffix(gotAccum, "del") || strings.HasSuffix(gotAccum, " ") {
		t.Fatalf("expected word-boundary clamp without partial token or trailing space, got %q", gotAccum[len(gotAccum)-20:])
	}

	// Multi-turn where remaining budget after Turn 0 cannot fit Turn 1's first token: no dangling space.
	turn505 := strings.Repeat("x", 505)
	if got := buildCandidateLexicalQuery([]storage.InboxItem{
		{Content: turn505},
		{Content: "superlongtoken next"},
	}, maxCandidateLexicalQueryBytes); got != turn505 {
		t.Fatalf("expected turn505 untouched without dangling space, got len=%d %q", len(got), got)
	}

	// Turn 0 at 511 bytes + non-empty Turn 1 -> stays 511 bytes; + empty Turn 1 -> exact 512 bytes.
	turn511 := strings.Repeat("y", 511)
	if got := buildCandidateLexicalQuery([]storage.InboxItem{
		{Content: turn511},
		{Content: "hello"},
	}, maxCandidateLexicalQueryBytes); got != turn511 {
		t.Fatalf("511 + hello: got len=%d want 511", len(got))
	}
	if got := buildCandidateLexicalQuery([]storage.InboxItem{
		{Content: turn511},
		{Content: ""},
	}, maxCandidateLexicalQueryBytes); got != turn511+" " {
		t.Fatalf("511 + empty: got len=%d want 512", len(got))
	}

	// Single unbroken token > 512 bytes (ASCII, 3-byte Hangul, 4-byte emoji) stays valid UTF-8 and <= 512.
	for _, tc := range []struct {
		name string
		text string
	}{
		{"ascii", strings.Repeat("z", 700)},
		{"hangul_3byte", strings.Repeat("가", 200)},
		{"emoji_4byte", strings.Repeat("🚀", 150)},
		{"straddle_utf8", strings.Repeat("w ", 255) + "가나다"},
	} {
		got := buildCandidateLexicalQuery([]storage.InboxItem{{Content: tc.text}}, maxCandidateLexicalQueryBytes)
		if got == "" || len(got) > maxCandidateLexicalQueryBytes || !utf8.ValidString(got) {
			t.Fatalf("%s: invalid clamped output len=%d validUTF8=%v", tc.name, len(got), utf8.ValidString(got))
		}
	}
}

type fakeCandidateTx struct {
	aborted              bool
	savepointsStarted    int
	savepointsCommitted  int
	savepointsRolledBack int
	capturedLexQueries   []string
	failLexQuery         func(query string) error
	lexHits              []search.LexicalHit
	recentMemories       []storage.Memory
}

func (tx *fakeCandidateTx) Begin(context.Context) (pgx.Tx, error) {
	if tx.aborted {
		return nil, &pgconn.PgError{Code: "25P02", Message: "current transaction is aborted, commands ignored until end of transaction block"}
	}
	tx.savepointsStarted++
	return &fakeCandidateSavepoint{parent: tx, parentAborted: tx.aborted}, nil
}

func (tx *fakeCandidateTx) Commit(context.Context) error   { return nil }
func (tx *fakeCandidateTx) Rollback(context.Context) error { return nil }
func (tx *fakeCandidateTx) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, nil
}
func (tx *fakeCandidateTx) SendBatch(context.Context, *pgx.Batch) pgx.BatchResults { return nil }
func (tx *fakeCandidateTx) LargeObjects() pgx.LargeObjects                         { return pgx.LargeObjects{} }
func (tx *fakeCandidateTx) Prepare(context.Context, string, string) (*pgconn.StatementDescription, error) {
	return nil, nil
}
func (tx *fakeCandidateTx) Conn() *pgx.Conn { return nil }

func (tx *fakeCandidateTx) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	if tx.aborted {
		return pgconn.CommandTag{}, &pgconn.PgError{Code: "25P02", Message: "current transaction is aborted, commands ignored until end of transaction block"}
	}
	return pgconn.CommandTag{}, nil
}

func (tx *fakeCandidateTx) QueryRow(context.Context, string, ...any) pgx.Row {
	if tx.aborted {
		return fakeCandidateRowErr{err: &pgconn.PgError{Code: "25P02", Message: "current transaction is aborted, commands ignored until end of transaction block"}}
	}
	return fakeCandidateRowErr{err: pgx.ErrNoRows}
}

func (tx *fakeCandidateTx) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	if tx.aborted {
		return nil, &pgconn.PgError{Code: "25P02", Message: "current transaction is aborted, commands ignored until end of transaction block"}
	}
	if strings.Contains(sql, "websearch_to_tsquery") || strings.Contains(sql, "plainto_tsquery") {
		q, _ := args[1].(string)
		tx.capturedLexQueries = append(tx.capturedLexQueries, q)
		if tx.failLexQuery != nil {
			if err := tx.failLexQuery(q); err != nil {
				tx.aborted = true
				return nil, err
			}
		}
		return &fakeCandidateRows{kind: "lexical", lexHits: tx.lexHits, idx: -1}, nil
	}
	if strings.Contains(sql, "FROM memory_manifest") {
		if strings.Contains(sql, "ts_rank_cd") {
			tx.capturedLexQueries = append(tx.capturedLexQueries, "")
			return &fakeCandidateRows{kind: "lexical", lexHits: tx.lexHits, idx: -1}, nil
		}
		return &fakeCandidateRows{kind: "recent", memories: tx.recentMemories, idx: -1}, nil
	}
	if strings.Contains(sql, "FROM memory_edges") {
		return &fakeCandidateRows{kind: "edges", idx: -1}, nil
	}
	return nil, fmt.Errorf("unexpected query in fakeCandidateTx: %s", sql)
}

type fakeCandidateSavepoint struct {
	parent        *fakeCandidateTx
	parentAborted bool
	closed        bool
}

func (sp *fakeCandidateSavepoint) Begin(context.Context) (pgx.Tx, error) {
	return sp.parent.Begin(context.Background())
}

func (sp *fakeCandidateSavepoint) Commit(context.Context) error {
	if sp.closed {
		return pgx.ErrTxClosed
	}
	if sp.parent.aborted {
		return &pgconn.PgError{Code: "25P02", Message: "current transaction is aborted, commands ignored until end of transaction block"}
	}
	sp.closed = true
	sp.parent.savepointsCommitted++
	return nil
}

func (sp *fakeCandidateSavepoint) Rollback(context.Context) error {
	if sp.closed {
		return pgx.ErrTxClosed
	}
	sp.closed = true
	sp.parent.aborted = sp.parentAborted
	sp.parent.savepointsRolledBack++
	return nil
}

func (sp *fakeCandidateSavepoint) CopyFrom(ctx context.Context, table pgx.Identifier, cols []string, src pgx.CopyFromSource) (int64, error) {
	return sp.parent.CopyFrom(ctx, table, cols, src)
}
func (sp *fakeCandidateSavepoint) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	return sp.parent.SendBatch(ctx, b)
}
func (sp *fakeCandidateSavepoint) LargeObjects() pgx.LargeObjects { return sp.parent.LargeObjects() }
func (sp *fakeCandidateSavepoint) Prepare(ctx context.Context, name, sql string) (*pgconn.StatementDescription, error) {
	return sp.parent.Prepare(ctx, name, sql)
}
func (sp *fakeCandidateSavepoint) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return sp.parent.Exec(ctx, sql, args...)
}
func (sp *fakeCandidateSavepoint) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return sp.parent.Query(ctx, sql, args...)
}
func (sp *fakeCandidateSavepoint) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return sp.parent.QueryRow(ctx, sql, args...)
}
func (sp *fakeCandidateSavepoint) Conn() *pgx.Conn { return nil }

type fakeCandidateRowErr struct{ err error }

func (r fakeCandidateRowErr) Scan(...any) error { return r.err }

type fakeCandidateRows struct {
	kind     string
	lexHits  []search.LexicalHit
	memories []storage.Memory
	idx      int
}

func (r *fakeCandidateRows) Close()                                       {}
func (r *fakeCandidateRows) Err() error                                   { return nil }
func (r *fakeCandidateRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *fakeCandidateRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *fakeCandidateRows) Values() ([]any, error)                       { return nil, nil }
func (r *fakeCandidateRows) RawValues() [][]byte                          { return nil }
func (r *fakeCandidateRows) Conn() *pgx.Conn                              { return nil }
func (r *fakeCandidateRows) TypeMap() *pgtype.Map                         { return nil }

func (r *fakeCandidateRows) Next() bool {
	r.idx++
	switch r.kind {
	case "lexical":
		return r.idx < len(r.lexHits)
	case "recent":
		return r.idx < len(r.memories)
	default:
		return false
	}
}

func (r *fakeCandidateRows) Scan(dest ...any) error {
	switch r.kind {
	case "lexical":
		h := r.lexHits[r.idx]
		*(dest[0].(*uuid.UUID)) = h.Memory.MemoryID
		*(dest[1].(*string)) = h.Memory.WorkspaceID
		*(dest[2].(*string)) = h.Memory.Durability
		*(dest[3].(*string)) = h.Memory.TopicKey
		*(dest[4].(*string)) = h.Memory.Status
		*(dest[5].(*string)) = h.Memory.CurationState
		*(dest[6].(*int)) = h.Memory.CurrentVersion
		*(dest[7].(*string)) = h.Memory.SummaryStub
		*(dest[8].(*string)) = h.Memory.Body
		*(dest[9].(*int)) = h.Memory.TokenCount
		*(dest[10].(*string)) = h.Memory.EmbeddingSpaceID
		*(dest[11].(**uuid.UUID)) = h.Memory.SupersedesMemoryID
		*(dest[12].(**uuid.UUID)) = h.Memory.SupersededByMemoryID
		*(dest[13].(*int)) = h.Memory.LastRevertedVersion
		*(dest[14].(*bool)) = h.Memory.PremiseDrifted
		*(dest[15].(*time.Time)) = h.Memory.CreatedAt
		*(dest[16].(*time.Time)) = h.Memory.UpdatedAt
		*(dest[17].(*float64)) = h.TSRank
		*(dest[18].(*float64)) = h.TrgmSim
		*(dest[19].(*float64)) = h.Score
		return nil
	case "recent":
		m := r.memories[r.idx]
		*(dest[0].(*uuid.UUID)) = m.MemoryID
		*(dest[1].(*string)) = m.WorkspaceID
		*(dest[2].(*string)) = m.Durability
		*(dest[3].(*string)) = m.TopicKey
		*(dest[4].(*string)) = m.Status
		*(dest[5].(*string)) = m.CurationState
		*(dest[6].(*int)) = m.CurrentVersion
		*(dest[7].(*string)) = m.SummaryStub
		*(dest[8].(*string)) = m.Body
		*(dest[9].(*int)) = m.TokenCount
		*(dest[10].(*string)) = m.EmbeddingSpaceID
		*(dest[11].(**uuid.UUID)) = m.SupersedesMemoryID
		*(dest[12].(**uuid.UUID)) = m.SupersededByMemoryID
		*(dest[13].(*int)) = m.LastRevertedVersion
		*(dest[14].(*time.Time)) = m.CreatedAt
		*(dest[15].(*time.Time)) = m.UpdatedAt
		return nil
	default:
		return nil
	}
}

func TestLoadCandidatesTxOversizedTurnNo25P02(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	lexID := uuid.New()
	recentID := uuid.New()

	longTurn := strings.Repeat("Financial Management assignment reflection notes ", 12) + // 564 bytes
		"\n" + strings.Repeat("-", 47) + "\n" +
		strings.Repeat("Corporate valuation capital budgeting curriculum detail ", 80)
	if len(longTurn) <= 4549 {
		t.Fatalf("expected test turn > 4549 bytes, got %d", len(longTurn))
	}

	ftx := &fakeCandidateTx{
		failLexQuery: func(q string) error {
			if len(q) > maxCandidateLexicalQueryBytes || strings.Contains(q, strings.Repeat("-", 32)) {
				return &pgconn.PgError{Code: "54000", Message: "tsquery is too complex"}
			}
			return nil
		},
		lexHits: []search.LexicalHit{{
			Memory: storage.Memory{
				MemoryID: lexID, WorkspaceID: "ws", Durability: storage.DurabilityDurable,
				TopicKey: "fin-lex", Status: storage.StatusActive, CurationState: storage.CurationCuratorVerified,
				CurrentVersion: 1, SummaryStub: "Lex match", Body: "Lex body",
			},
			Score: 0.9,
		}},
		recentMemories: []storage.Memory{{
			MemoryID: recentID, WorkspaceID: "ws", Durability: storage.DurabilityDurable,
			TopicKey: "fin-recent", Status: storage.StatusActive, CurationState: storage.CurationCuratorVerified,
			CurrentVersion: 1, SummaryStub: "Recent match", Body: "Recent body",
		}},
	}

	w := NewCurateWorkspaceWorker(WorkerDeps{})
	cands, byID, err := w.loadCandidatesTx(ctx, ftx, "ws", []storage.InboxItem{{InboxID: uuid.New(), Content: longTurn}}, nil)
	if err != nil {
		t.Fatalf("loadCandidatesTx returned unexpected error: %v", err)
	}
	if ftx.aborted {
		t.Fatalf("outer tx ended in aborted state")
	}
	if ftx.savepointsStarted != 1 || ftx.savepointsCommitted != 1 || ftx.savepointsRolledBack != 0 {
		t.Fatalf("unexpected savepoint counters: started=%d committed=%d rolledBack=%d", ftx.savepointsStarted, ftx.savepointsCommitted, ftx.savepointsRolledBack)
	}
	if len(ftx.capturedLexQueries) == 0 {
		t.Fatalf("expected lexical query to be executed")
	}
	for _, q := range ftx.capturedLexQueries {
		if len(q) > maxCandidateLexicalQueryBytes {
			t.Fatalf("captured lexical query exceeded %d bytes: %d", maxCandidateLexicalQueryBytes, len(q))
		}
	}
	if len(cands) != 2 || byID[lexID].TopicKey != "fin-lex" || byID[recentID].TopicKey != "fin-recent" {
		t.Fatalf("unexpected candidates: %+v", cands)
	}
	if _, err := loadActiveWorkspaceEdgesTx(ctx, ftx, "ws"); err != nil {
		t.Fatalf("follow-up loadActiveWorkspaceEdgesTx failed with %v", err)
	}
}

func TestLoadCandidatesTxSavepointIsolatesLexicalFailure(t *testing.T) {
	t.Parallel()

	t.Run("short hyphen rule recovers via savepoint", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		recentID := uuid.New()
		shortAdversarial := "header\n" + strings.Repeat("-", 47) + "\nfooter"
		if len(shortAdversarial) > maxCandidateLexicalQueryBytes {
			t.Fatalf("expected short turn <= %d bytes", maxCandidateLexicalQueryBytes)
		}

		ftx := &fakeCandidateTx{
			failLexQuery: func(q string) error {
				if strings.Contains(q, strings.Repeat("-", 32)) {
					return &pgconn.PgError{Code: "54000", Message: "tsquery is too complex"}
				}
				return nil
			},
			recentMemories: []storage.Memory{{
				MemoryID: recentID, WorkspaceID: "ws", Durability: storage.DurabilityDurable,
				TopicKey: "fallback-recent", Status: storage.StatusActive, CurationState: storage.CurationCuratorVerified,
				CurrentVersion: 1, SummaryStub: "Fallback recent", Body: "Recent body",
			}},
		}

		w := NewCurateWorkspaceWorker(WorkerDeps{})
		cands, byID, err := w.loadCandidatesTx(ctx, ftx, "ws", []storage.InboxItem{{InboxID: uuid.New(), Content: shortAdversarial}}, nil)
		if err != nil {
			t.Fatalf("expected lexical 54000 inside savepoint to recover cleanly, got err=%v", err)
		}
		if ftx.aborted {
			t.Fatalf("outer tx should not remain aborted after savepoint rollback")
		}
		if ftx.savepointsStarted != 1 || ftx.savepointsCommitted != 0 || ftx.savepointsRolledBack != 1 {
			t.Fatalf("unexpected savepoint counters: started=%d committed=%d rolledBack=%d", ftx.savepointsStarted, ftx.savepointsCommitted, ftx.savepointsRolledBack)
		}
		if len(cands) != 1 || byID[recentID].TopicKey != "fallback-recent" {
			t.Fatalf("expected recent fallback candidate after lexical savepoint rollback, got %+v", cands)
		}
		if _, err := loadActiveWorkspaceEdgesTx(ctx, ftx, "ws"); err != nil {
			t.Fatalf("follow-up loadActiveWorkspaceEdgesTx failed with %v", err)
		}
	})

	t.Run("context cancellation surfaces error", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		ftx := &fakeCandidateTx{
			failLexQuery: func(string) error {
				cancel()
				return context.Canceled
			},
		}

		w := NewCurateWorkspaceWorker(WorkerDeps{})
		if _, _, err := w.loadCandidatesTx(ctx, ftx, "ws", []storage.InboxItem{{InboxID: uuid.New(), Content: "normal note"}}, nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled to surface, got %v", err)
		}
	})
}

func TestLoadCandidatesTxShortBatchUnchanged(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	lexID := uuid.New()
	recentID := uuid.New()
	items := []storage.InboxItem{
		{InboxID: uuid.New(), Content: "topic:db Primary engine PostgreSQL 17"},
		{InboxID: uuid.New(), Content: "Use halfvec(1536) HNSW index"},
	}
	wantQuery := items[0].Content + " " + items[1].Content

	ftx := &fakeCandidateTx{
		lexHits: []search.LexicalHit{{
			Memory: storage.Memory{
				MemoryID: lexID, WorkspaceID: "ws", Durability: storage.DurabilityDurable,
				TopicKey: "primary-db", Status: storage.StatusActive, CurationState: storage.CurationCuratorVerified,
				CurrentVersion: 1, SummaryStub: "PG 17", Body: "PostgreSQL 17",
			},
			Score: 0.95,
		}},
		recentMemories: []storage.Memory{{
			MemoryID: recentID, WorkspaceID: "ws", Durability: storage.DurabilityDurable,
			TopicKey: "other-note", Status: storage.StatusActive, CurationState: storage.CurationCuratorVerified,
			CurrentVersion: 1, SummaryStub: "Other", Body: "Other body",
		}},
	}

	w := NewCurateWorkspaceWorker(WorkerDeps{})
	cands, _, err := w.loadCandidatesTx(ctx, ftx, "ws", items, nil)
	if err != nil {
		t.Fatalf("loadCandidatesTx short batch failed: %v", err)
	}
	if len(ftx.capturedLexQueries) == 0 || ftx.capturedLexQueries[0] != wantQuery {
		t.Fatalf("short batch query altered: got %v want %q", ftx.capturedLexQueries, wantQuery)
	}
	if len(cands) != 2 || cands[0].MemoryID != lexID || cands[1].MemoryID != recentID {
		t.Fatalf("unexpected candidate order: %+v", cands)
	}
}

func TestCurateWorkspaceWorkerPromptTooLargeBisectsAndDeadLetters(t *testing.T) {
	ctx := context.Background()
	snap := phaseASnapshot{
		workspace: storage.Workspace{
			WorkspaceID: "ws-ptl",
			Kind:        storage.KindProject,
		},
	}
	job := &river.Job[storage.CurateWorkspaceJobArgs]{
		JobRow: &rivertype.JobRow{Attempt: 1, MaxAttempts: 5},
		Args:   storage.CurateWorkspaceJobArgs{WorkspaceID: "ws-ptl"},
	}

	t.Run("multi-item oversized batch bisects cleanly without tripping CuratorBreaker", func(t *testing.T) {
		var turnCalls int
		cur, err := NewAgentCurator(AgentCuratorConfig{
			ProviderName: "agent:antigravity",
			Model:        "gemini-4-hydrogen",
			Timeout:      30 * time.Second,
			Turn: func(_ context.Context, _ string) (string, error) {
				turnCalls++
				return `{"mutations":[{"inbox_ids":["I1"],"action":"noop","category":"project_technical","target_memory_id":null,"durability":"","topic_key":"","summary_stub":"","body":"","depends_on":[],"rationale":"bisected ok"}]}`, nil
			},
		})
		if err != nil {
			t.Fatalf("NewAgentCurator: %v", err)
		}

		breaker := NewBreaker(3, 60*time.Second)
		var committed [][]uuid.UUID
		var deadLettered []uuid.UUID
		w := NewCurateWorkspaceWorker(WorkerDeps{
			Curator:        cur,
			CuratorBreaker: breaker,
		})
		w.commitBatchFn = func(_ context.Context, _ phaseASnapshot, subItems []storage.InboxItem, _ CuratePlan) error {
			ids := make([]uuid.UUID, len(subItems))
			for i, it := range subItems {
				ids[i] = it.InboxID
			}
			committed = append(committed, ids)
			return nil
		}
		w.deadLetterItemFn = func(_ context.Context, _ string, inboxID uuid.UUID, _ string) error {
			deadLettered = append(deadLettered, inboxID)
			return nil
		}

		items := []storage.InboxItem{
			{InboxID: uuid.New(), AgentID: "a1", Content: strings.Repeat("A", 55*1024), OccurredAt: time.Unix(1, 0).UTC()},
			{InboxID: uuid.New(), AgentID: "a1", Content: strings.Repeat("B", 55*1024), OccurredAt: time.Unix(2, 0).UTC()},
		}
		if err := w.processBatch(ctx, job, snap, items, nil); err != nil {
			t.Fatalf("expected bisected batch to succeed, got %v", err)
		}
		if turnCalls != 2 || len(committed) != 2 || len(deadLettered) != 0 {
			t.Fatalf("unexpected counts turnCalls=%d committed=%d deadLettered=%d", turnCalls, len(committed), len(deadLettered))
		}
		if breaker.IsOpen() || breaker.Status().ConsecutiveFailures != 0 {
			t.Fatalf("CuratorBreaker should remain clean after bisection, got %+v", breaker.Status())
		}
	})

	t.Run("single irreducible oversized item dead-letters immediately via JobCancel without tripping breaker", func(t *testing.T) {
		var turnCalls int
		cur, err := NewAgentCurator(AgentCuratorConfig{
			ProviderName: "agent:antigravity",
			Model:        "gemini-4-hydrogen",
			Timeout:      30 * time.Second,
			Turn: func(_ context.Context, _ string) (string, error) {
				turnCalls++
				return `{"mutations":[]}`, nil
			},
		})
		if err != nil {
			t.Fatalf("NewAgentCurator: %v", err)
		}

		breaker := NewBreaker(3, 60*time.Second)
		var deadLettered []uuid.UUID
		w := NewCurateWorkspaceWorker(WorkerDeps{
			Curator:        cur,
			CuratorBreaker: breaker,
		})
		w.deadLetterItemFn = func(_ context.Context, _ string, inboxID uuid.UUID, _ string) error {
			deadLettered = append(deadLettered, inboxID)
			return nil
		}

		oversizedID := uuid.New()
		err = w.processBatch(ctx, job, snap, []storage.InboxItem{
			{InboxID: oversizedID, AgentID: "a1", Content: strings.Repeat("X", 110*1024), OccurredAt: time.Unix(1, 0).UTC()},
		}, nil)
		if !errors.Is(err, ErrPromptTooLarge) {
			t.Fatalf("expected ErrPromptTooLarge, got %v", err)
		}
		var cancelErr *river.JobCancelError
		if !errors.As(err, &cancelErr) {
			t.Fatalf("expected *river.JobCancelError for immediate dead-letter cancel, got %T: %v", err, err)
		}
		if turnCalls != 0 || len(deadLettered) != 1 || deadLettered[0] != oversizedID {
			t.Fatalf("expected 0 turnCalls and single deadLetter %s, got turnCalls=%d deadLettered=%v", oversizedID, turnCalls, deadLettered)
		}
		if breaker.IsOpen() || breaker.Status().ConsecutiveFailures != 0 {
			t.Fatalf("CuratorBreaker should not record prompt-size failures, got %+v", breaker.Status())
		}
	})

	t.Run("mixed batch with oversized left item and retryable right error dead-letters left and retries right", func(t *testing.T) {
		var turnCalls int
		cur, err := NewAgentCurator(AgentCuratorConfig{
			ProviderName: "agent:antigravity",
			Model:        "gemini-4-hydrogen",
			Timeout:      30 * time.Second,
			Turn: func(_ context.Context, _ string) (string, error) {
				turnCalls++
				return "", errors.New("temporary outage")
			},
		})
		if err != nil {
			t.Fatalf("NewAgentCurator: %v", err)
		}

		breaker := NewBreaker(3, 60*time.Second)
		var deadLettered []uuid.UUID
		w := NewCurateWorkspaceWorker(WorkerDeps{
			Curator:        cur,
			CuratorBreaker: breaker,
		})
		w.deadLetterItemFn = func(_ context.Context, _ string, inboxID uuid.UUID, _ string) error {
			deadLettered = append(deadLettered, inboxID)
			return nil
		}

		leftID := uuid.New()
		rightID := uuid.New()
		err = w.processBatch(ctx, job, snap, []storage.InboxItem{
			{InboxID: leftID, AgentID: "a1", Content: strings.Repeat("L", 110*1024), OccurredAt: time.Unix(1, 0).UTC()},
			{InboxID: rightID, AgentID: "a1", Content: strings.Repeat("R", 1024), OccurredAt: time.Unix(2, 0).UTC()},
		}, nil)
		if err == nil || !strings.Contains(err.Error(), "temporary outage") {
			t.Fatalf("expected retryable right-half error, got %v", err)
		}
		var cancelErr *river.JobCancelError
		if errors.As(err, &cancelErr) || errors.Is(err, ErrPromptTooLarge) {
			t.Fatalf("mixed batch with retryable right error must not be cancelled as ErrPromptTooLarge: %v", err)
		}
		if turnCalls != 1 || len(deadLettered) != 1 || deadLettered[0] != leftID {
			t.Fatalf("expected left dead-lettered and right attempted once, turnCalls=%d deadLettered=%v", turnCalls, deadLettered)
		}
		if breaker.IsOpen() || breaker.Status().ConsecutiveFailures != 1 {
			t.Fatalf("expected breaker failure count 1 (only from right transient error), got %+v", breaker.Status())
		}
	})
}

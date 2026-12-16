package eval

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/riverqueue/river"

	"github.com/nacfson/nacfson-memory/internal/config"
	"github.com/nacfson/nacfson-memory/internal/curation"
	"github.com/nacfson/nacfson-memory/internal/retrieval"
	"github.com/nacfson/nacfson-memory/internal/service"
)

func TestLoadSamplesAndMockFixtures(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, SuiteLongMemEval+".jsonl")
	raw := "{\"sample_id\":\"s1\",\"sessions\":[{\"session_id\":\"1\",\"occurred_at\":\"2026-10-01T00:00:00Z\",\"turns\":[{\"role\":\"user\",\"content\":\"hello\"}]}],\"question\":\"q1\",\"expected_answer\":\"a1\"}\n\n" +
		"{\"sample_id\":\"s2\",\"sessions\":[],\"question\":\"q2\",\"expected_answer\":\"a2\"}\n"
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatalf("write jsonl: %v", err)
	}

	all, err := LoadSamples(dir, SuiteLongMemEval, 0)
	if err != nil || len(all) != 2 || all[0].Dataset != SuiteLongMemEval {
		t.Fatalf("expected 2 samples, got %+v err=%v", all, err)
	}
	limited, err := LoadSamples(dir, SuiteLongMemEval, 1)
	if err != nil || len(limited) != 1 || limited[0].SampleID != "s1" {
		t.Fatalf("expected 1 limited sample, got %+v err=%v", limited, err)
	}

	if _, err := LoadSamples(dir, "missing", 0); err == nil {
		t.Fatalf("expected error on missing dataset file")
	}

	fixtures := MockFixtures()
	if len(fixtures) != 4 {
		t.Fatalf("expected 4 mock fixtures, got %d", len(fixtures))
	}
}

func TestWaitForQueueDrain(t *testing.T) {
	ctx := context.Background()
	var calls atomic.Int32

	err := WaitForQueueDrain(ctx, 10*time.Millisecond, time.Second, func(context.Context) (int64, int64, error) {
		n := calls.Add(1)
		if n < 3 {
			return 1, 1, nil
		}
		return 0, 0, nil
	})
	if err != nil || calls.Load() != 3 {
		t.Fatalf("expected drain after 3 polls, calls=%d err=%v", calls.Load(), err)
	}

	errTimeout := WaitForQueueDrain(ctx, 10*time.Millisecond, 35*time.Millisecond, func(context.Context) (int64, int64, error) {
		return 2, 0, nil
	})
	if errTimeout == nil {
		t.Fatalf("expected timeout error when queues stay non-empty")
	}
}

type scriptedJudge struct {
	outcomes map[int64]bool
	errAt    int64
}

func (s scriptedJudge) Grade(_ context.Context, _, _, _ string, seed int64) (bool, string, error) {
	if s.errAt == seed {
		return false, "", errors.New("judge failed")
	}
	return s.outcomes[seed], "ok", nil
}

func TestEvaluateMajorityThreeSeedVoting(t *testing.T) {
	ctx := context.Background()

	passed, votes, err := EvaluateMajority(ctx, scriptedJudge{
		outcomes: map[int64]bool{1: true, 2: false, 3: true},
	}, "q", "exp", "pred")
	if err != nil || !passed || votes != 2 {
		t.Fatalf("expected 2/3 majority pass, passed=%v votes=%d err=%v", passed, votes, err)
	}

	passedLow, votesLow, err := EvaluateMajority(ctx, scriptedJudge{
		outcomes: map[int64]bool{1: false, 2: true, 3: false},
	}, "q", "exp", "pred")
	if err != nil || passedLow || votesLow != 1 {
		t.Fatalf("expected 1/3 fail, passed=%v votes=%d err=%v", passedLow, votesLow, err)
	}

	if _, _, err := EvaluateMajority(ctx, scriptedJudge{errAt: 2}, "q", "exp", "pred"); err == nil {
		t.Fatalf("expected error propagation from judge")
	}
}

func TestOpenAIReaderJudgeAndMockReaderJudge(t *testing.T) {
	ctx := context.Background()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Seed *int64 `json:"seed"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		content := "PostgreSQL 17"
		if body.Seed != nil {
			content = `{"verdict":"correct","rationale":"matches"}`
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"content": content}}},
			"usage":   map[string]any{"prompt_tokens": 10, "completion_tokens": 3},
		})
	}))
	defer srv.Close()

	reader, err := NewOpenAIReader(OpenAIChatConfig{BaseURL: srv.URL, Model: "gpt-4.1-mini", APIKey: "k"})
	if err != nil {
		t.Fatalf("NewOpenAIReader: %v", err)
	}
	ans, err := reader.Answer(ctx, "What DB?", `{"memories":[{"body":"PostgreSQL 17"}]}`)
	if err != nil || ans != "PostgreSQL 17" {
		t.Fatalf("unexpected reader answer: %q err=%v", ans, err)
	}

	judge, err := NewOpenAIJudge(OpenAIChatConfig{BaseURL: srv.URL, Model: "gpt-4.1", APIKey: "k"})
	if err != nil {
		t.Fatalf("NewOpenAIJudge: %v", err)
	}
	passed, votes, err := EvaluateMajority(ctx, judge, "What DB?", "PostgreSQL 17", ans)
	if err != nil || !passed || votes != 3 {
		t.Fatalf("expected 3/3 OpenAIJudge pass, passed=%v votes=%d err=%v", passed, votes, err)
	}

	// MockReader & MockJudge offline checks.
	mr := MockReader{}
	mj := MockJudge{}
	mockAns, err := mr.Answer(ctx, "What time does the backup run?", `{"memories":[{"body":"Nightly PostgreSQL backup runs at 02:30 UTC."}]}`)
	if err != nil {
		t.Fatalf("MockReader: %v", err)
	}
	ok, _, err := mj.Grade(ctx, "What time?", "02:30 UTC", mockAns, 1)
	if err != nil || !ok {
		t.Fatalf("MockJudge failed on mock answer %q: ok=%v err=%v", mockAns, ok, err)
	}
}

func TestFinalizeReportGates(t *testing.T) {
	passReport := EvalReport{
		Results: []SampleResult{
			{Dataset: SuiteLongMemEval, SampleID: "1", Passed: true, JudgePassed: true, RawEnabled: true, RawPassed: true},
			{Dataset: SuiteLongMemEval, SampleID: "2", Passed: true, JudgePassed: true, RawEnabled: true, RawPassed: false},
			{Dataset: SuiteLongMemEval, SampleID: "3", Passed: true, JudgePassed: false, RawEnabled: true, RawPassed: true},
			{Dataset: SuiteLongMemEval, SampleID: "4", Passed: false, JudgePassed: false, RawEnabled: true, RawPassed: false},
			{Dataset: SuiteMemoryAgentBenchConfl, SampleID: "m1", Passed: true, JudgePassed: true},
		},
		Suites: make(map[string]SuiteSummary),
	}
	if !finalizeReport(&passReport) {
		t.Fatalf("expected report meeting 75%% and 100%% gates to pass: %+v", passReport)
	}
	lme := passReport.Suites[SuiteLongMemEval]
	if lme.Attempted != 4 || lme.Scored != 4 || lme.Errored != 0 || lme.RawScored != 4 || lme.RawAccuracy != 0.5 || lme.JudgeAccuracy != 0.5 {
		t.Fatalf("unexpected LME summary: %+v", lme)
	}

	failCap := EvalReport{
		Results: append(append([]SampleResult(nil), passReport.Results...), SampleResult{
			Dataset: SuiteMemoryAgentBenchConfl, SampleID: "m2", Passed: true, TokenCapBreach: true,
		}),
	}
	if finalizeReport(&failCap) || failCap.TokenCapViolations != 1 {
		t.Fatalf("expected token cap violation recomputation to fail report: violations=%d", failCap.TokenCapViolations)
	}

	failRawCap := EvalReport{
		Results: append(append([]SampleResult(nil), passReport.Results...), SampleResult{
			Dataset: SuiteMemoryAgentBenchConfl, SampleID: "m2", Passed: true, RawEnabled: true, RawTokenCapBreach: true,
		}),
	}
	if finalizeReport(&failRawCap) || failRawCap.RawTokenCapViolations != 1 {
		t.Fatalf("expected raw token cap violation recomputation to fail report: violations=%d", failRawCap.RawTokenCapViolations)
	}

	failBoundary := EvalReport{
		Results: append(append([]SampleResult(nil), passReport.Results...), SampleResult{
			Dataset: SuiteMemoryAgentBenchConfl, SampleID: "m2", Passed: true, BoundaryBreach: true,
		}),
	}
	if finalizeReport(&failBoundary) || failBoundary.BoundaryViolations != 1 {
		t.Fatalf("expected boundary violation recomputation to fail report: violations=%d", failBoundary.BoundaryViolations)
	}

	failErrored := EvalReport{
		Results: []SampleResult{
			{Dataset: SuiteMemoryAgentBenchConfl, SampleID: "m1", Passed: true},
			{Dataset: SuiteMemoryAgentBenchConfl, SampleID: "m2", Error: "drain timeout"},
		},
	}
	if finalizeReport(&failErrored) || failErrored.Suites[SuiteMemoryAgentBenchConfl].Passed || failErrored.Suites[SuiteMemoryAgentBenchConfl].Errored != 1 {
		t.Fatalf("expected errored sample to fail suite gate: %+v", failErrored.Suites[SuiteMemoryAgentBenchConfl])
	}

	failCuratorDeg := EvalReport{
		Results: []SampleResult{
			{Dataset: SuiteMemoryAgentBenchConfl, SampleID: "m1", Passed: true},
			{Dataset: SuiteMemoryAgentBenchConfl, SampleID: "m2", Passed: true, CuratorDegraded: 1},
		},
	}
	if finalizeReport(&failCuratorDeg) || failCuratorDeg.Suites[SuiteMemoryAgentBenchConfl].Passed || failCuratorDeg.Suites[SuiteMemoryAgentBenchConfl].CuratorDegraded != 1 || failCuratorDeg.Suites[SuiteMemoryAgentBenchConfl].Scored != 1 {
		t.Fatalf("expected CuratorDegraded sample to exclude from scored and fail suite gate: %+v", failCuratorDeg.Suites[SuiteMemoryAgentBenchConfl])
	}
}

func TestDeterministicMatchAndMockJudgeAgreement(t *testing.T) {
	ctx := context.Background()
	mj := MockJudge{}

	cases := []struct {
		expected  string
		aliases   []string
		predicted string
		want      bool
	}{
		{expected: "PostgreSQL 17", predicted: "We use PostgreSQL 17 in production.", want: true},
		{expected: "dark mode", predicted: "user prefers concise Go and dark mode", want: true},
		{expected: "02:30 UTC", predicted: "UTC backup runs at 02:30", want: true},
		{expected: "PostgreSQL 17", aliases: []string{"Postgres 17"}, predicted: "Switched to Postgres 17.", want: true},
		{expected: "9090", predicted: "Listen port is 8080.", want: false},
		{expected: "", predicted: "anything", want: false},
	}
	for _, tc := range cases {
		got, reason := deterministicMatch(tc.expected, tc.aliases, tc.predicted)
		if got != tc.want {
			t.Fatalf("deterministicMatch(%q, %v, %q) = %v (%s), want %v", tc.expected, tc.aliases, tc.predicted, got, reason, tc.want)
		}
		if len(tc.aliases) == 0 {
			jGot, jReason, err := mj.Grade(ctx, "q", tc.expected, tc.predicted, 1)
			if err != nil {
				t.Fatalf("MockJudge.Grade error: %v", err)
			}
			if jGot != got || jReason != reason {
				t.Fatalf("MockJudge mismatch: got (%v,%q), deterministicMatch (%v,%q)", jGot, jReason, got, reason)
			}
		}
	}
}

func TestConvertDatasetsRoundTripLoadSamples(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not installed")
	}

	tmpDir := t.TempDir()
	lmePath := filepath.Join(tmpDir, "longmemeval_s_cleaned.json")
	mabPath := filepath.Join(tmpDir, "mab.json")
	outDir := filepath.Join(tmpDir, "converted")

	lmeJSON := `[
		{
			"question_id": "lme_1",
			"question_type": "temporal-reasoning",
			"question_date": "2023/06/10 (Sat) 14:00",
			"question": "Which city did I visit?",
			"answer": "Seoul",
			"haystack_dates": ["2023/06/01 (Thu) 09:30"],
			"haystack_sessions": [[{"role": "user", "content": "I flew to Seoul."}]]
		},
		{
			"question_id": "lme_2_abs",
			"question_type": "single-session-user",
			"question_date": "2023/06/11 (Sun) 10:00",
			"question": "What car do I own?",
			"answer": ["unknown", "not provided"],
			"haystack_dates": ["2023/06/02 (Fri) 11:00"],
			"haystack_sessions": [[{"role": "assistant", "content": "You mentioned taking the train."}]]
		}
	]`
	mabJSON := `[
		{
			"context": "Fact 1: Alpha uses blue.\nFact 2: Alpha switched to green.",
			"questions": ["What color does Alpha use?"],
			"answers": [["green", "emerald"]],
			"metadata": {"source": "factconsolidation_sh_6k", "qa_pair_ids": ["mab_1"]}
		}
	]`
	if err := os.WriteFile(lmePath, []byte(lmeJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(mabPath, []byte(mabJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command("python3", "tools/convert_datasets.py",
		"--longmemeval", lmePath,
		"--mab", mabPath,
		"--out-dir", outDir,
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("convert_datasets.py failed: %v\n%s", err, string(out))
	}

	lmeSamples, err := LoadSamples(outDir, SuiteLongMemEval, 0)
	if err != nil || len(lmeSamples) != 2 {
		t.Fatalf("LoadSamples LongMemEval: len=%d err=%v", len(lmeSamples), err)
	}
	if lmeSamples[0].Question != "Which city did I visit?" ||
		lmeSamples[0].QuestionDate != "2023/06/10 (Sat) 14:00" ||
		formatReaderQuestion(lmeSamples[0]) != "(Asked on 2023/06/10 (Sat) 14:00) Which city did I visit?" {
		t.Fatalf("unexpected LME sample 0 question fields: %+v", lmeSamples[0])
	}
	if wantTS := time.Date(2023, 6, 1, 9, 30, 0, 0, time.UTC); !lmeSamples[0].Sessions[0].OccurredAt.Equal(wantTS) {
		t.Fatalf("LME occurred_at = %v, want %v", lmeSamples[0].Sessions[0].OccurredAt, wantTS)
	}
	if lmeSamples[1].Category != "single-session-user_abs" || len(lmeSamples[1].ExpectedAnswerAliases) != 1 || lmeSamples[1].ExpectedAnswerAliases[0] != "not provided" {
		t.Fatalf("unexpected LME abs sample: %+v", lmeSamples[1])
	}

	mabSamples, err := LoadSamples(outDir, SuiteMemoryAgentBenchConfl, 0)
	if err != nil || len(mabSamples) != 1 {
		t.Fatalf("LoadSamples MAB: len=%d err=%v", len(mabSamples), err)
	}
	m := mabSamples[0]
	if m.SampleID != "mab_1" || m.Category != "factconsolidation_sh_6k" || len(m.Sessions) != 1 || len(m.Sessions[0].Turns) != 2 {
		t.Fatalf("unexpected MAB sample metadata/turns: %+v", m)
	}
	t1, t2 := m.Sessions[0].Turns[0], m.Sessions[0].Turns[1]
	if t1.OccurredAt == nil || t2.OccurredAt == nil || !t1.OccurredAt.Before(*t2.OccurredAt) {
		t.Fatalf("expected strictly increasing per-turn occurred_at: t1=%v t2=%v", t1.OccurredAt, t2.OccurredAt)
	}
	if !strings.HasPrefix(t1.Content, "Fact 1:") || !strings.HasPrefix(t2.Content, "Fact 2:") {
		t.Fatalf("expected preserved fact numbers: %q, %q", t1.Content, t2.Content)
	}
}

type fakeDBOps struct {
	mu                       sync.Mutex
	drainCalls               [][]string
	leftoverOldWorkspace     string
	pendingCountForWorkspace map[string]int64
	curatorDegradedBySample  map[int]int
	curatedSampleIndex       int
	cancelledWorkspaces      []string
	leftoverCancelled        int
	boundaryViolation        bool
}

func (f *fakeDBOps) CountPendingForWorkspaces(_ context.Context, workspaces []string) (int64, int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := append([]string(nil), workspaces...)
	f.drainCalls = append(f.drainCalls, cp)
	var total int64
	for _, ws := range workspaces {
		total += f.pendingCountForWorkspace[ws]
	}
	// Never count f.leftoverOldWorkspace unless caller accidentally requested it.
	return total, 0, nil
}

func (f *fakeDBOps) CountBoundaryViolations(_ context.Context, _ string, _ []uuid.UUID) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.boundaryViolation, nil
}

func (f *fakeDBOps) CountCuratorDegraded(_ context.Context, _ string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	idx := f.curatedSampleIndex
	f.curatedSampleIndex++
	if f.curatorDegradedBySample != nil {
		return f.curatorDegradedBySample[idx], nil
	}
	return 0, nil
}

func (f *fakeDBOps) CancelWorkspaceJobs(_ context.Context, wsID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelledWorkspaces = append(f.cancelledWorkspaces, wsID)
	return nil
}

func (f *fakeDBOps) CancelLeftoverEvalJobs(_ context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.leftoverCancelled++
	return nil
}

type ingestCall struct {
	workspaceID string
	content     string
	occurredAt  time.Time
}

type fakeServiceOps struct {
	mu                sync.Mutex
	workspaces        []string
	ingests           []ingestCall
	recallQueries     []string
	createWorkspaceFn func(ctx context.Context, callIdx int, wsID string) error
	ingestFn          func(callIdx int, req service.IngestWriteRequest) error
	recallFn          func(req retrieval.RecallRequest) (retrieval.RecallResponse, error)
}

func (f *fakeServiceOps) CreateWorkspace(ctx context.Context, wsID string) error {
	f.mu.Lock()
	idx := len(f.workspaces)
	f.workspaces = append(f.workspaces, wsID)
	fn := f.createWorkspaceFn
	f.mu.Unlock()

	if fn != nil {
		return fn(ctx, idx, wsID)
	}
	return nil
}

func (f *fakeServiceOps) IngestWrite(_ context.Context, req service.IngestWriteRequest) (service.IngestWriteResult, error) {
	f.mu.Lock()
	idx := len(f.ingests)
	f.ingests = append(f.ingests, ingestCall{
		workspaceID: req.WorkspaceID,
		content:     req.Content,
		occurredAt:  req.OccurredAt,
	})
	fn := f.ingestFn
	f.mu.Unlock()

	if fn != nil {
		if err := fn(idx, req); err != nil {
			return service.IngestWriteResult{}, err
		}
	}
	return service.IngestWriteResult{Accepted: true, InboxID: uuid.New()}, nil
}

func (f *fakeServiceOps) RecallContext(_ context.Context, req retrieval.RecallRequest) (retrieval.RecallResponse, error) {
	f.mu.Lock()
	f.recallQueries = append(f.recallQueries, req.Query)
	fn := f.recallFn
	f.mu.Unlock()

	if fn != nil {
		return fn(req)
	}
	return retrieval.RecallResponse{
		Memories: []retrieval.RecalledMemory{{Body: "02:30 UTC"}},
		Stubs:    []retrieval.MemoryStub{},
	}, nil
}

func TestWorkspaceScopedDrainAndLeftoverCleanup(t *testing.T) {
	// Verify SQL constants explicitly scope by workspace_id.
	for _, sqlText := range []string{sqlCountPendingInboxByWorkspace, sqlCountActiveJobsByWorkspace, sqlSelectActiveWorkspaceJobs, sqlCancelAllWorkspaceJobs, sqlCancelLeftoverEvalJobs} {
		if !strings.Contains(sqlText, "workspace_id") {
			t.Fatalf("expected workspace_id predicate in SQL: %s", sqlText)
		}
	}

	dbOps := &fakeDBOps{
		leftoverOldWorkspace:     "eval-dead-0",
		pendingCountForWorkspace: map[string]int64{"eval-dead-0": 99},
	}

	// Drain on sample workspace without GeneralTurns must only poll [wsID].
	if err := drainQueuesForWorkspaces(context.Background(), dbOps, []string{"eval-live-1"}, 5*time.Millisecond, 50*time.Millisecond); err != nil {
		t.Fatalf("workspace-scoped drain unexpectedly stalled by dead workspace: %v", err)
	}
	if len(dbOps.drainCalls) == 0 || len(dbOps.drainCalls[0]) != 1 || dbOps.drainCalls[0][0] != "eval-live-1" {
		t.Fatalf("unexpected drain workspace filter: %+v", dbOps.drainCalls)
	}

	// Simulate drain timeout on sample 0, clean run on sample 1, with GeneralTurns on sample 1.
	svcOps := &fakeServiceOps{}
	dbOps2 := &fakeDBOps{
		pendingCountForWorkspace: map[string]int64{},
	}
	var callNum atomic.Int32
	runner := NewRunner(config.Config{CuratorModel: "m", EmbedModel: "e", EmbedSpaceID: "sp"}, nil, nil, nil, MockReader{}, MockJudge{}, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	runner.svcOps = svcOps
	runner.dbOps = &scopedDrainTimeoutDBOps{
		fakeDBOps: dbOps2,
		failSample0: func(workspaces []string) bool {
			return callNum.Add(1) <= 100 && strings.HasSuffix(workspaces[0], "-0")
		},
	}

	report, err := runner.Run(context.Background(), RunOptions{
		Suites:          []string{SuiteLongMemEval},
		Mock:            true,
		Limit:           2,
		DrainPollPeriod: 5 * time.Millisecond,
		DrainTimeout:    25 * time.Millisecond,
		Resume:          true,
		ResultsPath:     filepath.Join(t.TempDir(), "res.jsonl"),
	})
	if err != nil {
		t.Fatalf("Runner.Run failed: %v", err)
	}
	if report.Passed {
		t.Fatalf("expected report to fail when sample 0 errored")
	}
	if dbOps2.leftoverCancelled != 1 {
		t.Fatalf("expected CancelLeftoverEvalJobs called once on Resume, got %d", dbOps2.leftoverCancelled)
	}
	if len(dbOps2.cancelledWorkspaces) != 1 || !strings.HasSuffix(dbOps2.cancelledWorkspaces[0], "-0") {
		t.Fatalf("expected CancelWorkspaceJobs on sample 0 workspace only, got %+v", dbOps2.cancelledWorkspaces)
	}
	// Sample 1 in MockFixtures (index 3 in fixtures? No, index 1 for SuiteLongMemEval is mock-lme-boundary-2 with GeneralTurns!)
	foundGeneral := false
	for _, wsSlice := range dbOps2.drainCalls {
		for _, ws := range wsSlice {
			if ws == "general" {
				foundGeneral = true
			}
		}
	}
	if !foundGeneral {
		t.Fatalf("expected drainQueuesForWorkspaces to include 'general' when GeneralTurns present: %+v", dbOps2.drainCalls)
	}
}

type scopedDrainTimeoutDBOps struct {
	*fakeDBOps
	failSample0 func(workspaces []string) bool
}

func (s *scopedDrainTimeoutDBOps) CountPendingForWorkspaces(ctx context.Context, workspaces []string) (int64, int64, error) {
	_, _, _ = s.fakeDBOps.CountPendingForWorkspaces(ctx, workspaces)
	if s.failSample0(workspaces) {
		return 1, 1, nil
	}
	return 0, 0, nil
}

func TestCuratorDegradedDetectionAndResumeRetry(t *testing.T) {
	tmp := t.TempDir()
	resPath := filepath.Join(tmp, "curator-degraded.jsonl")
	cfg := config.Config{CuratorModel: "c", EvalReaderModel: "r", EvalJudgeModel: "j", EmbedModel: "e", EmbedSpaceID: "sp"}

	svc1 := &fakeServiceOps{
		recallFn: func(req retrieval.RecallRequest) (retrieval.RecallResponse, error) {
			return retrieval.RecallResponse{
				Memories: []retrieval.RecalledMemory{{Body: "02:30 UTC dark mode"}},
				Stubs:    []retrieval.MemoryStub{},
			}, nil
		},
	}
	db1 := &fakeDBOps{
		curatorDegradedBySample: map[int]int{0: 0, 1: 2},
	}
	r1 := NewRunner(cfg, nil, nil, nil, MockReader{}, MockJudge{}, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	r1.svcOps = svc1
	r1.dbOps = db1

	rep1, err := r1.Run(context.Background(), RunOptions{
		Suites:          []string{SuiteLongMemEval},
		Mock:            true,
		Limit:           2,
		ResultsPath:     resPath,
		DrainPollPeriod: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("run 1 failed: %v", err)
	}
	if rep1.Passed {
		t.Fatalf("expected CuratorDegraded sample to fail suite gate")
	}
	if rep1.Results[1].CuratorDegraded != 2 {
		t.Fatalf("expected sample 1 CuratorDegraded=2, got %d", rep1.Results[1].CuratorDegraded)
	}

	// Resume: sample 0 (clean) is skipped; sample 1 (CuratorDegraded > 0) is retried and succeeds cleanly.
	svc2 := &fakeServiceOps{recallFn: svc1.recallFn}
	db2 := &fakeDBOps{curatorDegradedBySample: map[int]int{0: 0}}
	r2 := NewRunner(cfg, nil, nil, nil, MockReader{}, MockJudge{}, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	r2.svcOps = svc2
	r2.dbOps = db2

	rep2, err := r2.Run(context.Background(), RunOptions{
		Suites:          []string{SuiteLongMemEval},
		Mock:            true,
		Limit:           2,
		ResultsPath:     resPath,
		Resume:          true,
		DrainPollPeriod: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("resume run 2 failed: %v", err)
	}
	if !rep2.Passed {
		t.Fatalf("expected resume after fixing CuratorDegraded to pass: %+v", rep2.Suites)
	}
	if len(svc2.workspaces) != 1 {
		t.Fatalf("expected only 1 retried sample workspace on resume, got %d (%+v)", len(svc2.workspaces), svc2.workspaces)
	}
	if len(rep2.Results) != 2 {
		t.Fatalf("expected deduplicated 2 results after resume, got %d", len(rep2.Results))
	}
}

type failingOnCallJudge struct {
	failCurated bool
	failRaw     bool
	calls       atomic.Int32
}

func (j *failingOnCallJudge) Grade(ctx context.Context, q, exp, pred string, seed int64) (bool, string, error) {
	n := j.calls.Add(1)
	if j.failCurated && n == 1 {
		return false, "", errors.New("judge timeout")
	}
	if j.failRaw && strings.Contains(q, "raw") {
		return false, "", errors.New("raw judge timeout")
	}
	return MockJudge{}.Grade(ctx, q, exp, pred, seed)
}

type selectiveRawFailReader struct{}

func (selectiveRawFailReader) Answer(ctx context.Context, question, recalledJSON string) (string, error) {
	if strings.Contains(recalledJSON, `"workspace_id":"raw-arm"`) {
		return "", errors.New("raw reader HTTP 502")
	}
	return MockReader{}.Answer(ctx, question, recalledJSON)
}

func TestErrorSeparationAndJudgeFailurePreservesPrimaryScore(t *testing.T) {
	tmp := t.TempDir()
	resPath := filepath.Join(tmp, "err-sep.jsonl")
	cfg := config.Config{CuratorModel: "c", EvalReaderModel: "r", EvalJudgeModel: "j", EmbedModel: "e", EmbedSpaceID: "sp"}

	svc1 := &fakeServiceOps{
		recallFn: func(req retrieval.RecallRequest) (retrieval.RecallResponse, error) {
			return retrieval.RecallResponse{
				Memories: []retrieval.RecalledMemory{{Body: "02:30 UTC dark mode"}},
				Stubs:    []retrieval.MemoryStub{},
			}, nil
		},
	}
	db1 := &fakeDBOps{}
	judge1 := &failingOnCallJudge{failCurated: true}

	r1 := NewRunner(cfg, nil, nil, nil, selectiveRawFailReader{}, judge1, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	r1.svcOps = svc1
	r1.dbOps = db1

	rep1, err := r1.Run(context.Background(), RunOptions{
		Suites:          []string{SuiteLongMemEval},
		Mock:            true,
		RawArm:          true,
		Limit:           2,
		ResultsPath:     resPath,
		DrainPollPeriod: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Runner.Run failed: %v", err)
	}
	if !rep1.Passed {
		t.Fatalf("expected deterministic score to pass despite JudgeError and RawError: %+v", rep1)
	}
	if rep1.Results[0].Error != "" || !rep1.Results[0].Passed || rep1.Results[0].JudgeError == "" {
		t.Fatalf("expected sample 0 Error=='' Passed==true JudgeError!='', got %+v", rep1.Results[0])
	}
	if rep1.Results[0].RawError == "" || rep1.Results[1].RawError == "" {
		t.Fatalf("expected RawError populated on both samples: %+v", rep1.Results)
	}
	if rep1.Suites[SuiteLongMemEval].Errored != 0 || rep1.Suites[SuiteLongMemEval].Scored != 2 || rep1.Suites[SuiteLongMemEval].JudgeScored != 1 || rep1.Suites[SuiteLongMemEval].RawScored != 0 {
		t.Fatalf("unexpected suite counts: %+v", rep1.Suites[SuiteLongMemEval])
	}

	// Resume must skip both samples without re-curating since curated Error == "" and CuratorDegraded == 0.
	svc2 := &fakeServiceOps{recallFn: svc1.recallFn}
	r2 := NewRunner(cfg, nil, nil, nil, MockReader{}, MockJudge{}, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	r2.svcOps = svc2
	r2.dbOps = &fakeDBOps{}

	rep2, err := r2.Run(context.Background(), RunOptions{
		Suites:          []string{SuiteLongMemEval},
		Mock:            true,
		RawArm:          true,
		Limit:           2,
		ResultsPath:     resPath,
		Resume:          true,
		DrainPollPeriod: time.Millisecond,
	})
	if err != nil || !rep2.Passed {
		t.Fatalf("resume failed: rep=%+v err=%v", rep2, err)
	}
	if len(svc2.workspaces) != 0 || len(svc2.ingests) != 0 {
		t.Fatalf("expected zero re-curated workspaces/ingests on resume when only JudgeError/RawError occurred, got ws=%d ingest=%d", len(svc2.workspaces), len(svc2.ingests))
	}
}

func TestOversizedWriteNonRetryable(t *testing.T) {
	tmp := t.TempDir()
	resPath := filepath.Join(tmp, "oversized.jsonl")
	cfg := config.Config{CuratorModel: "c", EvalReaderModel: "r", EvalJudgeModel: "j", EmbedModel: "e", EmbedSpaceID: "sp"}

	svc1 := &fakeServiceOps{
		ingestFn: func(_ int, _ service.IngestWriteRequest) error {
			return fmt.Errorf("too big: %w", service.ErrPayloadTooLarge)
		},
	}
	db1 := &fakeDBOps{}
	r1 := NewRunner(cfg, nil, nil, nil, MockReader{}, MockJudge{}, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	r1.svcOps = svc1
	r1.dbOps = db1

	// All 4 MockFixtures fail with ErrPayloadTooLarge; must NOT abort at 3 consecutive errors!
	rep1, err := r1.Run(context.Background(), RunOptions{
		Mock:            true,
		ResultsPath:     resPath,
		DrainPollPeriod: time.Millisecond,
		MaxConsecErrors: 3,
	})
	if errors.Is(err, ErrRunIncomplete) || err != nil {
		t.Fatalf("oversized non-retryable writes must not trigger ErrRunIncomplete, got err=%v", err)
	}
	if len(rep1.Results) != 4 {
		t.Fatalf("expected all 4 samples attempted, got %d", len(rep1.Results))
	}
	for _, res := range rep1.Results {
		if !res.NonRetryable || res.Error == "" {
			t.Fatalf("expected NonRetryable=true and Error populated, got %+v", res)
		}
	}

	// Resume must skip all 4 NonRetryable samples.
	svc2 := &fakeServiceOps{}
	r2 := NewRunner(cfg, nil, nil, nil, MockReader{}, MockJudge{}, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	r2.svcOps = svc2
	r2.dbOps = &fakeDBOps{}
	rep2, err := r2.Run(context.Background(), RunOptions{
		Mock:            true,
		ResultsPath:     resPath,
		Resume:          true,
		DrainPollPeriod: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("resume failed: %v", err)
	}
	if len(svc2.workspaces) != 0 || len(rep2.Results) != 4 {
		t.Fatalf("expected 0 retried samples and 4 preserved results, got ws=%d results=%d", len(svc2.workspaces), len(rep2.Results))
	}
}

func TestPersistenceResumeDedupTruncatedLineFingerprintAndRecompute(t *testing.T) {
	tmp := t.TempDir()
	resPath := filepath.Join(tmp, "resume.jsonl")
	cfg := config.Config{CuratorModel: "c", EvalReaderModel: "r", EvalJudgeModel: "j", EmbedModel: "e", EmbedSpaceID: "sp"}

	// Case A: 3 consecutive transient errors trigger ErrRunIncomplete (exit code 3).
	svcAbort := &fakeServiceOps{
		ingestFn: func(_ int, _ service.IngestWriteRequest) error {
			return errors.New("upstream 503")
		},
	}
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	r1 := NewRunner(cfg, nil, nil, nil, MockReader{}, MockJudge{}, logger)
	r1.svcOps = svcAbort
	r1.dbOps = &fakeDBOps{}

	rep1, err := r1.Run(context.Background(), RunOptions{
		Mock:            true,
		ResultsPath:     resPath,
		DrainPollPeriod: time.Millisecond,
		MaxConsecErrors: 3,
	})
	if !errors.Is(err, ErrRunIncomplete) || !rep1.Incomplete {
		t.Fatalf("expected ErrRunIncomplete after 3 consecutive errors, got rep=%+v err=%v", rep1, err)
	}
	if code := ExitCodeForEval(rep1, err); code != ExitCodeIncomplete {
		t.Fatalf("ExitCodeForEval = %d, want %d", code, ExitCodeIncomplete)
	}
	if len(rep1.Results) != 3 {
		t.Fatalf("expected 3 persisted failed samples before abort, got %d", len(rep1.Results))
	}

	// Case B: Append a truncated final line without newline, then resume and verify warning, dedup, and recomputation.
	f, err := os.OpenFile(resPath, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"sample_id":"crashed-mid-write"`); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	// Sample 0 has TokenCapBreach (SerializedTokens > MaxTokens) so recomputation is tested across resumed+fresh results.
	var recallCalls atomic.Int32
	svcOK := &fakeServiceOps{
		recallFn: func(req retrieval.RecallRequest) (retrieval.RecallResponse, error) {
			n := recallCalls.Add(1)
			resp := retrieval.RecallResponse{
				Memories: []retrieval.RecalledMemory{{Body: "02:30 UTC PostgreSQL 17 9090 dark mode"}},
				Stubs:    []retrieval.MemoryStub{},
			}
			if n == 1 {
				resp.SerializedTokens = 2500
			}
			return resp, nil
		},
	}
	logBuf.Reset()
	r2 := NewRunner(cfg, nil, nil, nil, MockReader{}, MockJudge{}, logger)
	r2.svcOps = svcOK
	r2.dbOps = &fakeDBOps{}

	rep2, err := r2.Run(context.Background(), RunOptions{
		Mock:            true,
		ResultsPath:     resPath,
		Resume:          true,
		DrainPollPeriod: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("resume failed: %v", err)
	}
	if !strings.Contains(logBuf.String(), "skipping truncated final line") {
		t.Fatalf("expected warning for truncated final line, logs=%s", logBuf.String())
	}
	if len(rep2.Results) != 4 {
		t.Fatalf("expected deduped 4 results after retry, got %d", len(rep2.Results))
	}
	if rep2.TokenCapViolations != 1 || rep2.Passed {
		t.Fatalf("expected recomputed TokenCapViolations==1 and Passed==false, got violations=%d passed=%v", rep2.TokenCapViolations, rep2.Passed)
	}

	// Changing Limit alone (e.g. 2 -> 4) must be permitted by fingerprint; changing CuratorModel must fail loudly.
	rMismatch := NewRunner(config.Config{CuratorModel: "different-model", EvalReaderModel: "r", EvalJudgeModel: "j", EmbedModel: "e", EmbedSpaceID: "sp"}, nil, nil, nil, MockReader{}, MockJudge{}, logger)
	rMismatch.svcOps = &fakeServiceOps{}
	rMismatch.dbOps = &fakeDBOps{}
	if _, err := rMismatch.Run(context.Background(), RunOptions{
		Mock:        true,
		ResultsPath: resPath,
		Resume:      true,
	}); err == nil || !strings.Contains(err.Error(), "fingerprint mismatch") {
		t.Fatalf("expected fingerprint mismatch error, got %v", err)
	}

	// Corrupt non-final line must fail loudly.
	corruptPath := filepath.Join(tmp, "corrupt-mid.jsonl")
	rawBytes, err := os.ReadFile(resPath)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(rawBytes)), "\n")
	lines[1] = "{bad-json-mid-file"
	if err := os.WriteFile(corruptPath, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	rCorrupt := NewRunner(cfg, nil, nil, nil, MockReader{}, MockJudge{}, logger)
	rCorrupt.svcOps = &fakeServiceOps{}
	rCorrupt.dbOps = &fakeDBOps{}
	if _, err := rCorrupt.Run(context.Background(), RunOptions{
		Mock:        true,
		ResultsPath: corruptPath,
		Resume:      true,
	}); err == nil || !strings.Contains(err.Error(), "corrupt result line") {
		t.Fatalf("expected corrupt mid-file line error, got %v", err)
	}
}

func TestDoubleResumeAfterTruncatedFinalLine(t *testing.T) {
	cfg := config.Config{CuratorModel: "c", EvalReaderModel: "r", EvalJudgeModel: "j", EmbedModel: "e", EmbedSpaceID: "sp"}

	cases := []struct {
		name         string
		corruptTail  string
		wantWarnSub  string
	}{
		{
			name:        "malformed truncated JSON without newline",
			corruptTail: `{"sample_id":"crashed-mid-write"`,
			wantWarnSub: "skipping truncated final line",
		},
		{
			name:        "incomplete record missing sample_id with trailing newline",
			corruptTail: `{"dataset":"longmemeval_s"}` + "\n",
			wantWarnSub: "skipping incomplete final result record missing sample_id",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resPath := filepath.Join(t.TempDir(), "double-resume.jsonl")
			svcOK := &fakeServiceOps{
				recallFn: func(retrieval.RecallRequest) (retrieval.RecallResponse, error) {
					return retrieval.RecallResponse{
						Memories: []retrieval.RecalledMemory{{Body: "02:30 UTC PostgreSQL 17 9090 dark mode"}},
						Stubs:    []retrieval.MemoryStub{},
					}, nil
				},
			}
			var logBuf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logBuf, nil))

			// Run 1: persist sample 0 only.
			r1 := NewRunner(cfg, nil, nil, nil, MockReader{}, MockJudge{}, logger)
			r1.svcOps = svcOK
			r1.dbOps = &fakeDBOps{}
			rep1, err := r1.Run(context.Background(), RunOptions{
				Mock:            true,
				Limit:           1,
				ResultsPath:     resPath,
				DrainPollPeriod: time.Millisecond,
			})
			if err != nil || len(rep1.Results) != 1 {
				t.Fatalf("initial run failed: len=%d err=%v", len(rep1.Results), err)
			}

			// Simulate crash leaving a corrupt final line on disk.
			f, err := os.OpenFile(resPath, os.O_WRONLY|os.O_APPEND, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.WriteString(tc.corruptTail); err != nil {
				t.Fatal(err)
			}
			_ = f.Close()

			// Resume 1: strip corrupt final line atomically and append sample 1.
			logBuf.Reset()
			r2 := NewRunner(cfg, nil, nil, nil, MockReader{}, MockJudge{}, logger)
			r2.svcOps = svcOK
			r2.dbOps = &fakeDBOps{}
			rep2, err := r2.Run(context.Background(), RunOptions{
				Mock:            true,
				Limit:           2,
				ResultsPath:     resPath,
				Resume:          true,
				DrainPollPeriod: time.Millisecond,
			})
			if err != nil || len(rep2.Results) != 2 {
				t.Fatalf("first resume failed: len=%d err=%v", len(rep2.Results), err)
			}
			if !strings.Contains(logBuf.String(), tc.wantWarnSub) {
				t.Fatalf("expected warning %q on first resume, logs=%s", tc.wantWarnSub, logBuf.String())
			}

			// Resume 2: must succeed cleanly with zero corrupt-line errors or warnings.
			logBuf.Reset()
			r3 := NewRunner(cfg, nil, nil, nil, MockReader{}, MockJudge{}, logger)
			r3.svcOps = svcOK
			r3.dbOps = &fakeDBOps{}
			rep3, err := r3.Run(context.Background(), RunOptions{
				Mock:            true,
				ResultsPath:     resPath,
				Resume:          true,
				DrainPollPeriod: time.Millisecond,
			})
			if err != nil {
				t.Fatalf("second resume failed: %v", err)
			}
			if strings.Contains(logBuf.String(), "skipping") {
				t.Fatalf("unexpected truncated-line warning on second resume: %s", logBuf.String())
			}
			if len(rep3.Results) != 4 || !rep3.Passed {
				t.Fatalf("expected all 4 mock results passing on second resume, got len=%d passed=%v", len(rep3.Results), rep3.Passed)
			}
			if got := len(svcOK.workspaces); got != 4 {
				t.Fatalf("expected exactly 4 workspaces ingested across 3 runs (1+1+2), got %d", got)
			}
		})
	}
}

func TestChatHelperUsageDecoding(t *testing.T) {
	ctx := context.Background()
	var includeUsage atomic.Bool
	includeUsage.Store(true)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Seed *int64 `json:"seed"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		resp := map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"content": "02:30 UTC"}}},
		}
		if body.Seed != nil {
			resp["choices"] = []map[string]any{{"message": map[string]any{"content": `{"verdict":"correct","rationale":"ok"}`}}}
		}
		if includeUsage.Load() {
			if body.Seed != nil {
				resp["usage"] = map[string]any{"prompt_tokens": 50, "completion_tokens": 5}
			} else {
				resp["usage"] = map[string]any{"prompt_tokens": 120, "completion_tokens": 15}
			}
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	reader, err := NewOpenAIReader(OpenAIChatConfig{BaseURL: srv.URL, Model: "r", APIKey: "k"})
	if err != nil {
		t.Fatal(err)
	}
	judge, err := NewOpenAIJudge(OpenAIChatConfig{BaseURL: srv.URL, Model: "j", APIKey: "k"})
	if err != nil {
		t.Fatal(err)
	}

	cfg := config.Config{CuratorModel: "c", EvalReaderModel: "r", EvalJudgeModel: "j", EmbedModel: "e", EmbedSpaceID: "sp"}
	svc := &fakeServiceOps{}

	// Run 1: usage present.
	r1 := NewRunner(cfg, nil, nil, nil, reader, judge, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	r1.svcOps = svc
	r1.dbOps = &fakeDBOps{}
	rep1, err := r1.Run(ctx, RunOptions{Suites: []string{SuiteLongMemEval}, Mock: true, Limit: 1, DrainPollPeriod: time.Millisecond})
	if err != nil {
		t.Fatalf("run with usage failed: %v", err)
	}
	got1 := rep1.Results[0]
	if got1.UsageMissing || got1.ReaderPromptTokens != 120 || got1.ReaderCompletionTokens != 15 || got1.JudgePromptTokens != 150 || got1.JudgeCompletionTokens != 15 {
		t.Fatalf("unexpected decoded usage: %+v", got1)
	}

	// Run 2: usage omitted -> 0 counts and UsageMissing=true.
	includeUsage.Store(false)
	r2 := NewRunner(cfg, nil, nil, nil, reader, judge, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	r2.svcOps = svc
	r2.dbOps = &fakeDBOps{}
	rep2, err := r2.Run(ctx, RunOptions{Suites: []string{SuiteLongMemEval}, Mock: true, Limit: 1, DrainPollPeriod: time.Millisecond})
	if err != nil {
		t.Fatalf("run without usage failed: %v", err)
	}
	got2 := rep2.Results[0]
	if !got2.UsageMissing || got2.ReaderPromptTokens != 0 || got2.JudgePromptTokens != 0 {
		t.Fatalf("expected UsageMissing=true and 0 tokens when usage absent: %+v", got2)
	}
}

type capturePromptReader struct {
	mu        sync.Mutex
	questions []string
}

func (c *capturePromptReader) Answer(_ context.Context, question, recalledJSON string) (string, error) {
	c.mu.Lock()
	c.questions = append(c.questions, question)
	c.mu.Unlock()
	return MockReader{}.Answer(context.Background(), question, recalledJSON)
}

func TestQuestionDateReaderPromptOnlyAndTurnMetadata(t *testing.T) {
	dir := t.TempDir()
	turnTime := time.Date(2026, 2, 1, 12, 34, 0, 0, time.UTC)
	sessTime := time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC)

	sample := Sample{
		SampleID:       "qd-1",
		Dataset:        SuiteLongMemEval,
		Category:       "single-session-user",
		Question:       "What city did I move to?",
		QuestionDate:   "2026/02/15 (Sun) 09:00",
		ExpectedAnswer: "Busan",
		Sessions: []Session{
			{
				SessionID:  "s1",
				OccurredAt: sessTime,
				Turns: []Turn{
					{Role: "user", Content: "I moved to Busan.", OccurredAt: &turnTime},
					{Role: "assistant", Content: "Congrats on Busan!"},
				},
			},
		},
	}
	line, err := json.Marshal(sample)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, SuiteLongMemEval+".jsonl"), append(line, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}

	svc := &fakeServiceOps{
		recallFn: func(req retrieval.RecallRequest) (retrieval.RecallResponse, error) {
			return retrieval.RecallResponse{
				Memories: []retrieval.RecalledMemory{{Body: "user: I moved to Busan."}},
				Stubs:    []retrieval.MemoryStub{},
			}, nil
		},
	}
	reader := &capturePromptReader{}
	r := NewRunner(config.Config{CuratorModel: "c", EvalReaderModel: "r", EvalJudgeModel: "j", EmbedModel: "e", EmbedSpaceID: "sp"}, nil, nil, nil, reader, MockJudge{}, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	r.svcOps = svc
	r.dbOps = &fakeDBOps{}

	rep, err := r.Run(context.Background(), RunOptions{
		Suites:          []string{SuiteLongMemEval},
		DatasetDir:      dir,
		RawArm:          true,
		DrainPollPeriod: time.Millisecond,
	})
	if err != nil || !rep.Passed {
		t.Fatalf("Runner.Run failed: rep=%+v err=%v", rep, err)
	}

	// RecallContext must receive raw Question without QuestionDate.
	if len(svc.recallQueries) != 1 || svc.recallQueries[0] != "What city did I move to?" {
		t.Fatalf("expected raw Question in RecallContext, got %+v", svc.recallQueries)
	}
	// Both curated and raw readers must receive QuestionDate prefix.
	wantPrompt := "(Asked on 2026/02/15 (Sun) 09:00) What city did I move to?"
	if len(reader.questions) != 2 || reader.questions[0] != wantPrompt || reader.questions[1] != wantPrompt {
		t.Fatalf("expected QuestionDate in both reader prompts, got %+v", reader.questions)
	}
	// Ingest turns must preserve role prefix and per-turn OccurredAt fallback.
	if len(svc.ingests) != 2 {
		t.Fatalf("expected 2 ingested turns, got %d", len(svc.ingests))
	}
	if svc.ingests[0].content != "user: I moved to Busan." || !svc.ingests[0].occurredAt.Equal(turnTime) {
		t.Fatalf("turn 0 ingest mismatch: %+v", svc.ingests[0])
	}
	if svc.ingests[1].content != "assistant: Congrats on Busan!" || !svc.ingests[1].occurredAt.Equal(sessTime) {
		t.Fatalf("turn 1 ingest mismatch: %+v", svc.ingests[1])
	}
}

func TestOpenAIChatHelperProviderSessionHeader(t *testing.T) {
	cases := []struct {
		name      string
		sessionID string
		wantSet   bool
		wantVal   string
	}{
		{name: "empty omitted", sessionID: "", wantSet: false},
		{name: "whitespace omitted", sessionID: "  \t ", wantSet: false},
		{name: "configured trimmed header", sessionID: "  mem1-eval-2026-12-14  ", wantSet: true, wantVal: "mem1-eval-2026-12-14"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			type captured struct {
				present bool
				val     string
			}
			var mu sync.Mutex
			var calls []captured
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				vals, ok := r.Header[http.CanonicalHeaderKey("x-opencode-session")]
				c := captured{present: ok}
				if len(vals) > 0 {
					c.val = vals[0]
				}
				mu.Lock()
				calls = append(calls, c)
				mu.Unlock()
				_ = json.NewEncoder(w).Encode(map[string]any{
					"choices": []map[string]any{{"message": map[string]any{"content": `{"verdict":"correct","rationale":"exact match"}`}}},
				})
			}))
			defer srv.Close()

			reader, err := NewOpenAIReader(OpenAIChatConfig{
				BaseURL:           srv.URL,
				APIKey:            "sk-reader",
				Model:             "deepseek-v4.1-flash",
				ProviderSessionID: tc.sessionID,
			})
			if err != nil {
				t.Fatalf("NewOpenAIReader: %v", err)
			}
			if _, err := reader.Answer(context.Background(), "q?", "{}"); err != nil {
				t.Fatalf("reader.Answer: %v", err)
			}

			judge, err := NewOpenAIJudge(OpenAIChatConfig{
				BaseURL:           srv.URL,
				APIKey:            "sk-judge",
				Model:             "deepseek-v4.1-flash",
				ProviderSessionID: tc.sessionID,
			})
			if err != nil {
				t.Fatalf("NewOpenAIJudge: %v", err)
			}
			if _, _, err := judge.Grade(context.Background(), "q?", "a", "a", 11); err != nil {
				t.Fatalf("judge.Grade: %v", err)
			}

			if len(calls) != 2 {
				t.Fatalf("expected 2 requests (reader + judge), got %d", len(calls))
			}
			for i, role := range []string{"reader", "judge"} {
				if calls[i].present != tc.wantSet {
					t.Fatalf("%s: x-opencode-session present = %v, want %v", role, calls[i].present, tc.wantSet)
				}
				if tc.wantSet && calls[i].val != tc.wantVal {
					t.Fatalf("%s: x-opencode-session = %q, want %q", role, calls[i].val, tc.wantVal)
				}
			}
		})
	}
}

func TestEvalRiverConfigJobTimeout(t *testing.T) {
	cases := []struct {
		name           string
		curatorTimeout time.Duration
		want           time.Duration
	}{
		{name: "zero defaults to 5m floor", curatorTimeout: 0, want: 5 * time.Minute},
		{name: "30s clamps to 5m floor", curatorTimeout: 30 * time.Second, want: 5 * time.Minute},
		{name: "60s clamps to 5m floor", curatorTimeout: 60 * time.Second, want: 5 * time.Minute},
		{name: "120s clamps to 5m floor", curatorTimeout: 120 * time.Second, want: 5 * time.Minute},
		{name: "180s scales above 5m", curatorTimeout: 180 * time.Second, want: 6*time.Minute + 30*time.Second},
		{name: "5m scales to 10m30s", curatorTimeout: 5 * time.Minute, want: 10*time.Minute + 30*time.Second},
	}

	workers := river.NewWorkers()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := evalRiverConfig(workers, tc.curatorTimeout)
			if cfg.JobTimeout != tc.want {
				t.Fatalf("JobTimeout(%s) = %s, want %s", tc.curatorTimeout, cfg.JobTimeout, tc.want)
			}
			if cfg.JobTimeout < 2*tc.curatorTimeout {
				t.Fatalf("JobTimeout(%s) = %s, must be >= 2*curatorTimeout (%s)", tc.curatorTimeout, cfg.JobTimeout, 2*tc.curatorTimeout)
			}
			if cfg.JobTimeout < 5*time.Minute {
				t.Fatalf("JobTimeout(%s) = %s, must be >= 5m", tc.curatorTimeout, cfg.JobTimeout)
			}
		})
	}
}

func TestAgentReaderAndJudgeWithStubbedTurn(t *testing.T) {
	ctx := context.Background()

	if _, err := NewAgentReader(AgentChatConfig{}); err == nil {
		t.Fatal("expected error for nil Turn in NewAgentReader")
	}
	if _, err := NewAgentJudge(AgentChatConfig{}); err == nil {
		t.Fatal("expected error for nil Turn in NewAgentJudge")
	}

	var readerPrompt string
	reader, err := NewAgentReader(AgentChatConfig{
		Timeout: 5 * time.Second,
		Turn: func(_ context.Context, prompt string) (string, error) {
			readerPrompt = prompt
			return "02:30 UTC", nil
		},
	})
	if err != nil {
		t.Fatalf("NewAgentReader: %v", err)
	}

	ans, rUsage, err := reader.AnswerWithUsage(ctx, "What time does the nightly backup run?", `{"memories":[{"body":"02:30 UTC"}]}`)
	if err != nil {
		t.Fatalf("AnswerWithUsage: %v", err)
	}
	if ans != "02:30 UTC" {
		t.Fatalf("reader answer = %q, want %q", ans, "02:30 UTC")
	}
	if rUsage.Present || rUsage.PromptTokens != 0 || rUsage.CompletionTokens != 0 {
		t.Fatalf("expected UsageMissing (Present=false, 0 tokens) in agent reader mode, got %+v", rUsage)
	}
	if !strings.Contains(readerPrompt, "Do not use any tools") ||
		!strings.Contains(readerPrompt, "What time does the nightly backup run?") ||
		!strings.Contains(readerPrompt, "02:30 UTC") {
		t.Fatalf("unexpected reader prompt:\n%s", readerPrompt)
	}

	var judgeCalls int
	judge, err := NewAgentJudge(AgentChatConfig{
		Timeout: 5 * time.Second,
		Turn: func(_ context.Context, prompt string) (string, error) {
			judgeCalls++
			if !strings.Contains(prompt, "Do not use any tools") {
				t.Fatalf("judge prompt missing no-tool instruction:\n%s", prompt)
			}
			if judgeCalls == 2 {
				return `{"verdict":"incorrect","rationale":"mismatch"}`, nil
			}
			return "```json\n{\"verdict\":\"correct\",\"rationale\":\"matches\"}\n```", nil
		},
	})
	if err != nil {
		t.Fatalf("NewAgentJudge: %v", err)
	}

	passed, votes, jUsage, err := EvaluateMajorityWithUsage(ctx, judge, "What time?", "02:30 UTC", ans)
	if err != nil {
		t.Fatalf("EvaluateMajorityWithUsage: %v", err)
	}
	if !passed || votes != 2 || judgeCalls != 3 {
		t.Fatalf("expected 2/3 majority across 3 calls, passed=%v votes=%d calls=%d", passed, votes, judgeCalls)
	}
	if jUsage.Present || jUsage.PromptTokens != 0 || jUsage.CompletionTokens != 0 {
		t.Fatalf("expected Present=false and 0 tokens in agent judge mode, got %+v", jUsage)
	}

	// Runner integration records UsageMissing=true and zero tokens.
	cfg := config.Config{
		ChatMode:          config.ChatModeAgent,
		ChatAgentProvider: "antigravity",
		ChatAgentModel:    "gemini-4-hydrogen",
		ChatAgentTimeout:  5 * time.Second,
		EmbedModel:        "text-embedding-3-small",
		EmbedSpaceID:      "sp",
	}
	r := NewRunner(cfg, nil, nil, nil, reader, judge, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	r.svcOps = &fakeServiceOps{}
	r.dbOps = &fakeDBOps{}
	rep, err := r.Run(ctx, RunOptions{Suites: []string{SuiteLongMemEval}, Mock: true, Limit: 1, DrainPollPeriod: time.Millisecond})
	if err != nil {
		t.Fatalf("Runner.Run with agent reader/judge failed: %v", err)
	}
	got := rep.Results[0]
	if !got.UsageMissing || !got.Passed || !got.JudgePassed ||
		got.ReaderPromptTokens != 0 || got.ReaderCompletionTokens != 0 ||
		got.JudgePromptTokens != 0 || got.JudgeCompletionTokens != 0 {
		t.Fatalf("unexpected sample result in agent mode: %+v", got)
	}

	// Malformed/empty/error outputs never panic and surface clean errors.
	emptyReader, _ := NewAgentReader(AgentChatConfig{Turn: func(context.Context, string) (string, error) { return "   ", nil }})
	if _, _, err := emptyReader.AnswerWithUsage(ctx, "q", "{}"); err == nil {
		t.Fatal("expected error for empty agent reader output")
	}
	badJudge, _ := NewAgentJudge(AgentChatConfig{Turn: func(context.Context, string) (string, error) { return "not a verdict", nil }})
	if _, _, _, err := badJudge.GradeWithUsage(ctx, "q", "a", "b", 1); err == nil || !strings.Contains(err.Error(), "unrecognized judge output") {
		t.Fatalf("expected unrecognized judge output error, got %v", err)
	}
	emptyJudge, _ := NewAgentJudge(AgentChatConfig{Turn: func(context.Context, string) (string, error) { return "", nil }})
	if _, _, _, err := emptyJudge.GradeWithUsage(ctx, "q", "a", "b", 1); err == nil {
		t.Fatal("expected error for empty agent judge output")
	}
	errReader, _ := NewAgentReader(AgentChatConfig{Turn: func(context.Context, string) (string, error) { return "", errors.New("agent timeout") }})
	if _, _, err := errReader.AnswerWithUsage(ctx, "q", "{}"); err == nil || !strings.Contains(err.Error(), "agent timeout") {
		t.Fatalf("expected transport error, got %v", err)
	}
}

func TestRunFingerprintAgentMode(t *testing.T) {
	opts := RunOptions{Mock: true, MaxTokens: 2000}
	suites := []string{SuiteLongMemEval}

	httpCfg := config.Config{
		ChatMode:        config.ChatModeHTTP,
		CuratorModel:    "deepseek-v4-pro",
		EvalReaderModel: "deepseek-v4.1-flash",
		EvalJudgeModel:  "deepseek-v4.1-flash",
		EmbedModel:      "text-embedding-3-small",
		EmbedSpaceID:    "sp",
	}
	httpFP, err := computeRunFingerprint(httpCfg, opts, 2000, suites)
	if err != nil {
		t.Fatal(err)
	}
	if httpFP.ChatMode != "" || httpFP.ChatAgentProvider != "" {
		t.Fatalf("http fingerprint must leave agent fields empty for backward compatibility: %+v", httpFP)
	}

	agentCfg1 := config.Config{
		ChatMode:          config.ChatModeAgent,
		ChatAgentProvider: "antigravity",
		ChatAgentModel:    "gemini-4-hydrogen",
		EmbedModel:        "text-embedding-3-small",
		EmbedSpaceID:      "sp",
	}
	agentFP1, err := computeRunFingerprint(agentCfg1, opts, 2000, suites)
	if err != nil {
		t.Fatal(err)
	}
	if agentFP1.ChatMode != config.ChatModeAgent ||
		agentFP1.ChatAgentProvider != "antigravity" ||
		agentFP1.CuratorModel != "gemini-4-hydrogen" ||
		agentFP1.ReaderModel != "gemini-4-hydrogen" ||
		agentFP1.JudgeModel != "gemini-4-hydrogen" {
		t.Fatalf("unexpected agent fingerprint: %+v", agentFP1)
	}

	agentCfg2 := agentCfg1
	agentCfg2.ChatAgentModel = "gemini-4-neon"
	agentFP2, err := computeRunFingerprint(agentCfg2, opts, 2000, suites)
	if err != nil {
		t.Fatal(err)
	}

	tmp := t.TempDir()
	resPath := filepath.Join(tmp, "agent-fp.jsonl")
	r1 := NewRunner(agentCfg1, nil, nil, nil, MockReader{}, MockJudge{}, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	r1.svcOps = &fakeServiceOps{}
	r1.dbOps = &fakeDBOps{}
	if _, err := r1.Run(context.Background(), RunOptions{Suites: suites, Mock: true, Limit: 1, ResultsPath: resPath, DrainPollPeriod: time.Millisecond}); err != nil {
		t.Fatalf("initial run failed: %v", err)
	}

	// Resuming with HTTP config or different agent model must fail fingerprint check.
	for name, badCfg := range map[string]config.Config{"http mismatch": httpCfg, "agent model mismatch": agentCfg2} {
		_ = agentFP2
		rBad := NewRunner(badCfg, nil, nil, nil, MockReader{}, MockJudge{}, slog.New(slog.NewTextHandler(os.Stderr, nil)))
		rBad.svcOps = &fakeServiceOps{}
		rBad.dbOps = &fakeDBOps{}
		if _, err := rBad.Run(context.Background(), RunOptions{Suites: suites, Mock: true, Limit: 1, ResultsPath: resPath, Resume: true}); err == nil || !strings.Contains(err.Error(), "fingerprint mismatch") {
			t.Fatalf("%s: expected fingerprint mismatch, got %v", name, err)
		}
	}
}

func TestAgentReaderAndJudgeBoundOversizedPrompts(t *testing.T) {
	ctx := context.Background()

	t.Run("structured RecallResponse JSON over 128 KiB is bounded and remains valid JSON", func(t *testing.T) {
		memories := make([]retrieval.RecalledMemory, 20)
		for i := range memories {
			memories[i] = retrieval.RecalledMemory{
				MemoryID:      uuid.New(),
				WorkspaceID:   "ws-eval",
				Durability:    "durable",
				TopicKey:      fmt.Sprintf("topic-%02d", i),
				CurationState: "curated",
				Version:       1,
				SummaryStub:   "Postgres port note",
				Body:          strings.Repeat("M", 8*1024),
			}
		}
		stubs := []retrieval.MemoryStub{
			{
				MemoryID:      uuid.New(),
				WorkspaceID:   "ws-eval",
				Durability:    "working",
				TopicKey:      "stub-1",
				CurationState: "curated",
				Version:       1,
				SummaryStub:   "Overflow stub",
				Expandable:    true,
			},
		}
		resp := retrieval.RecallResponse{
			Memories: memories,
			Stubs:    stubs,
		}
		rawBytes, err := json.Marshal(resp)
		if err != nil {
			t.Fatalf("marshal RecallResponse: %v", err)
		}
		if len(rawBytes) <= 128*1024 {
			t.Fatalf("expected oversized RecallResponse > 128 KiB, got %d", len(rawBytes))
		}

		var capturedPrompt string
		reader, err := NewAgentReader(AgentChatConfig{
			Turn: func(_ context.Context, prompt string) (string, error) {
				capturedPrompt = prompt
				return "5432", nil
			},
		})
		if err != nil {
			t.Fatalf("NewAgentReader: %v", err)
		}

		const question = "What port is Postgres on?"
		ans, _, err := reader.AnswerWithUsage(ctx, question, string(rawBytes))
		if err != nil {
			t.Fatalf("AnswerWithUsage failed on oversized RecallResponse: %v", err)
		}
		if ans != "5432" {
			t.Fatalf("unexpected answer %q", ans)
		}
		if len(capturedPrompt) > curation.MaxPaseoAgentPromptBytes {
			t.Fatalf("capturedPrompt size %d exceeds MaxPaseoAgentPromptBytes %d", len(capturedPrompt), curation.MaxPaseoAgentPromptBytes)
		}
		const wantSuffix = "\n\nQuestion: " + question
		if !strings.HasSuffix(capturedPrompt, wantSuffix) {
			t.Fatalf("capturedPrompt did not preserve question suffix")
		}
		const ctxMarker = "Recalled Context JSON:\n"
		ctxStart := strings.Index(capturedPrompt, ctxMarker)
		if ctxStart < 0 {
			t.Fatal("missing recalled context marker")
		}
		jsonSlice := capturedPrompt[ctxStart+len(ctxMarker) : len(capturedPrompt)-len(wantSuffix)]
		var parsed retrieval.RecallResponse
		if err := json.Unmarshal([]byte(jsonSlice), &parsed); err != nil {
			t.Fatalf("bounded recalled context is not valid RecallResponse JSON: %v", err)
		}
		if len(parsed.Stubs) != 0 {
			t.Fatalf("expected stubs dropped first, got %d stubs", len(parsed.Stubs))
		}
		if len(parsed.Memories) == 0 {
			t.Fatal("expected bounded RecallResponse to retain memories")
		}
	})

	t.Run("unstructured oversized recalledContextJSON is clamped below argv limit", func(t *testing.T) {
		var capturedPrompt string
		reader, err := NewAgentReader(AgentChatConfig{
			Turn: func(_ context.Context, prompt string) (string, error) {
				capturedPrompt = prompt
				return "unknown", nil
			},
		})
		if err != nil {
			t.Fatalf("NewAgentReader: %v", err)
		}

		const question = "What port is Postgres on?"
		oversizedRaw := strings.Repeat("R", 140*1024)
		ans, _, err := reader.AnswerWithUsage(ctx, question, oversizedRaw)
		if err != nil || ans != "unknown" {
			t.Fatalf("AnswerWithUsage failed: ans=%q err=%v", ans, err)
		}
		if len(capturedPrompt) > curation.MaxPaseoAgentPromptBytes {
			t.Fatalf("capturedPrompt size %d exceeds MaxPaseoAgentPromptBytes %d", len(capturedPrompt), curation.MaxPaseoAgentPromptBytes)
		}
		if !strings.HasSuffix(capturedPrompt, "\n\nQuestion: "+question) {
			t.Fatalf("capturedPrompt did not preserve Question verbatim")
		}
	})

	t.Run("oversized judge predicted answer is clamped below argv limit", func(t *testing.T) {
		var capturedPrompt string
		judge, err := NewAgentJudge(AgentChatConfig{
			Turn: func(_ context.Context, prompt string) (string, error) {
				capturedPrompt = prompt
				return `{"verdict":"correct","rationale":"matches"}`, nil
			},
		})
		if err != nil {
			t.Fatalf("NewAgentJudge: %v", err)
		}

		const question = "What port is Postgres on?"
		const expected = "5432"
		predicted := strings.Repeat("P", 140*1024)
		ok, _, _, err := judge.GradeWithUsage(ctx, question, expected, predicted, 1)
		if err != nil || !ok {
			t.Fatalf("GradeWithUsage failed: ok=%v err=%v", ok, err)
		}
		if len(capturedPrompt) > curation.MaxPaseoAgentPromptBytes {
			t.Fatalf("capturedPrompt size %d exceeds MaxPaseoAgentPromptBytes %d", len(capturedPrompt), curation.MaxPaseoAgentPromptBytes)
		}
		wantHeader := fmt.Sprintf("Question: %s\nExpected Answer: %s\nPredicted Answer: ", question, expected)
		if !strings.Contains(capturedPrompt, wantHeader) {
			t.Fatalf("capturedPrompt did not preserve Question and Expected Answer verbatim")
		}
	})

	t.Run("irreducible oversized question fails explicitly before calling Turn", func(t *testing.T) {
		var called bool
		turn := func(_ context.Context, _ string) (string, error) {
			called = true
			return "should not run", nil
		}
		reader, err := NewAgentReader(AgentChatConfig{Turn: turn})
		if err != nil {
			t.Fatalf("NewAgentReader: %v", err)
		}
		judge, err := NewAgentJudge(AgentChatConfig{Turn: turn})
		if err != nil {
			t.Fatalf("NewAgentJudge: %v", err)
		}

		hugeQuestion := strings.Repeat("q", curation.MaxPaseoAgentPromptBytes+1)
		if _, _, err := reader.AnswerWithUsage(ctx, hugeQuestion, "{}"); err == nil || !strings.Contains(err.Error(), "argv limit") {
			t.Fatalf("expected reader argv limit error, got %v", err)
		}
		if _, _, _, err := judge.GradeWithUsage(ctx, hugeQuestion, "5432", "5432", 1); err == nil || !strings.Contains(err.Error(), "argv limit") {
			t.Fatalf("expected judge argv limit error, got %v", err)
		}
		if called {
			t.Fatal("expected irreducible oversized prompts rejected before invoking Turn")
		}
	})
}

func TestEvalDrainTimeout(t *testing.T) {
	if got := evalDrainTimeout(25*time.Second, 3*time.Minute); got != 25*time.Second {
		t.Fatalf("explicit drain timeout = %s, want 25s", got)
	}
	if got := evalDrainTimeout(0, 30*time.Second); got != 5*time.Minute {
		t.Fatalf("default drain timeout for 30s HTTP curator = %s, want 5m0s", got)
	}
	if got := evalDrainTimeout(0, config.DefaultChatAgentTimeout); got != 5*time.Minute {
		t.Fatalf("default drain timeout for 120s agent = %s, want 5m0s", got)
	}
	if got := evalDrainTimeout(0, 3*time.Minute); got != 6*time.Minute+30*time.Second {
		t.Fatalf("default drain timeout for 3m agent = %s, want 6m30s", got)
	}
}

func TestRunnerRunCancellationReturnsErrRunIncomplete(t *testing.T) {
	cfg := config.Config{CuratorModel: "c", EvalReaderModel: "r", EvalJudgeModel: "j", EmbedModel: "e", EmbedSpaceID: "sp"}

	t.Run("cancel during final sample evaluateSample returns ErrRunIncomplete", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		svc := &fakeServiceOps{
			ingestFn: func(_ int, _ service.IngestWriteRequest) error {
				cancel()
				return ctx.Err()
			},
		}
		r := NewRunner(cfg, nil, nil, nil, MockReader{}, MockJudge{}, slog.New(slog.NewTextHandler(os.Stderr, nil)))
		r.svcOps = svc
		r.dbOps = &fakeDBOps{}

		rep, err := r.Run(ctx, RunOptions{
			Mock:            true,
			Limit:           1,
			DrainPollPeriod: time.Millisecond,
			MaxConsecErrors: 3,
		})
		if !errors.Is(err, ErrRunIncomplete) || !rep.Incomplete || !strings.Contains(rep.AbortReason, "interrupted") || rep.Passed {
			t.Fatalf("expected incomplete interrupted failed report, got rep=%+v err=%v", rep, err)
		}
		if code := ExitCodeForEval(rep, err); code != ExitCodeIncomplete {
			t.Fatalf("ExitCodeForEval = %d, want %d", code, ExitCodeIncomplete)
		}
		if len(rep.Results) != 1 {
			t.Fatalf("expected 1 interrupted sample result preserved, got %d", len(rep.Results))
		}
	})

	t.Run("cancel during last unskipped sample with trailing skipped samples returns ErrRunIncomplete", func(t *testing.T) {
		tmp := t.TempDir()
		resPath := filepath.Join(tmp, "cancel-resume.jsonl")

		svc1 := &fakeServiceOps{
			ingestFn: func(_ int, req service.IngestWriteRequest) error {
				if strings.HasSuffix(req.WorkspaceID, "-0") {
					return errors.New("transient sample 0")
				}
				return nil
			},
		}
		r1 := NewRunner(cfg, nil, nil, nil, MockReader{}, MockJudge{}, slog.New(slog.NewTextHandler(os.Stderr, nil)))
		r1.svcOps = svc1
		r1.dbOps = &fakeDBOps{}
		if _, err := r1.Run(context.Background(), RunOptions{
			Mock:            true,
			ResultsPath:     resPath,
			DrainPollPeriod: time.Millisecond,
			MaxConsecErrors: 3,
		}); err != nil {
			t.Fatalf("initial run failed: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		svc2 := &fakeServiceOps{
			ingestFn: func(_ int, _ service.IngestWriteRequest) error {
				cancel()
				return ctx.Err()
			},
		}
		r2 := NewRunner(cfg, nil, nil, nil, MockReader{}, MockJudge{}, slog.New(slog.NewTextHandler(os.Stderr, nil)))
		r2.svcOps = svc2
		r2.dbOps = &fakeDBOps{}
		rep2, err := r2.Run(ctx, RunOptions{
			Mock:            true,
			ResultsPath:     resPath,
			Resume:          true,
			DrainPollPeriod: time.Millisecond,
			MaxConsecErrors: 3,
		})
		if !errors.Is(err, ErrRunIncomplete) || !rep2.Incomplete || !strings.Contains(rep2.AbortReason, "interrupted") || rep2.Passed {
			t.Fatalf("expected ErrRunIncomplete on trailing-skipped resume cancel, got rep=%+v err=%v", rep2, err)
		}
		if code := ExitCodeForEval(rep2, err); code != ExitCodeIncomplete {
			t.Fatalf("ExitCodeForEval = %d, want %d", code, ExitCodeIncomplete)
		}
		if len(svc2.workspaces) != 1 || len(rep2.Results) != 4 {
			t.Fatalf("expected 1 retried workspace and 4 merged results, got ws=%d results=%d", len(svc2.workspaces), len(rep2.Results))
		}
	})

	t.Run("cancel during CreateWorkspace preserves prior results and returns ErrRunIncomplete", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		svc := &fakeServiceOps{
			createWorkspaceFn: func(_ context.Context, callIdx int, _ string) error {
				if callIdx == 1 {
					cancel()
					return ctx.Err()
				}
				return nil
			},
		}
		r := NewRunner(cfg, nil, nil, nil, MockReader{}, MockJudge{}, slog.New(slog.NewTextHandler(os.Stderr, nil)))
		r.svcOps = svc
		r.dbOps = &fakeDBOps{}

		rep, err := r.Run(ctx, RunOptions{
			Mock:            true,
			Limit:           2,
			DrainPollPeriod: time.Millisecond,
		})
		if !errors.Is(err, ErrRunIncomplete) || !rep.Incomplete || !strings.Contains(rep.AbortReason, "interrupted") || rep.Passed {
			t.Fatalf("expected ErrRunIncomplete on CreateWorkspace cancel, got rep=%+v err=%v", rep, err)
		}
		if code := ExitCodeForEval(rep, err); code != ExitCodeIncomplete {
			t.Fatalf("ExitCodeForEval = %d, want %d", code, ExitCodeIncomplete)
		}
		if len(rep.Results) != 1 {
			t.Fatalf("expected first completed sample result preserved, got %d", len(rep.Results))
		}
	})

	t.Run("non-cancellation CreateWorkspace error remains fatal", func(t *testing.T) {
		svc := &fakeServiceOps{
			createWorkspaceFn: func(_ context.Context, _ int, _ string) error {
				return errors.New("db down")
			},
		}
		r := NewRunner(cfg, nil, nil, nil, MockReader{}, MockJudge{}, slog.New(slog.NewTextHandler(os.Stderr, nil)))
		r.svcOps = svc
		r.dbOps = &fakeDBOps{}

		rep, err := r.Run(context.Background(), RunOptions{
			Mock:            true,
			Limit:           1,
			DrainPollPeriod: time.Millisecond,
		})
		if err == nil || errors.Is(err, ErrRunIncomplete) {
			t.Fatalf("expected non-ErrRunIncomplete fatal error, got %v", err)
		}
		if code := ExitCodeForEval(rep, err); code != ExitCodeFail {
			t.Fatalf("ExitCodeForEval = %d, want %d", code, ExitCodeFail)
		}
	})
}

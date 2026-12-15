package curation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/nacfson/nacfson-memory/internal/storage"
)

const (
	booleanEdgePlan = `{"mutations":[{"inbox_ids":["I1"],"action":"create","category":"workflow_note","target_memory_id":null,"durability":"working","topic_key":"charge-bench","summary_stub":"Bench","body":"Bench retries","depends_on":[{"target_memory_id":"M1","expected_to_rev":true,"rationale":"x"}],"rationale":"todo"}]}`
	uncoveredPlan   = `{"mutations":[]}`
	validNoopPlan   = `{"mutations":[{"inbox_ids":["I1"],"action":"noop","category":"project_technical","target_memory_id":null,"durability":"","topic_key":"","summary_stub":"","body":"","depends_on":[],"rationale":"filler"}]}`
)

// providerReply is one scripted chat completion: an HTTP status, assistant content, and usage.
type providerReply struct {
	status            int
	content           string
	prompt, completed int
}

func scriptedProvider(t *testing.T, replies ...providerReply) *httptest.Server {
	t.Helper()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := int(calls.Add(1)) - 1
		if i >= len(replies) {
			t.Errorf("unexpected provider call %d", i+1)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		reply := replies[i]
		if reply.status != 0 && reply.status != http.StatusOK {
			w.WriteHeader(reply.status)
			_, _ = w.Write([]byte(`{"error":{"message":"overloaded"}}`))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"content": reply.content}}},
			"usage":   map[string]int{"prompt_tokens": reply.prompt, "completion_tokens": reply.completed},
		})
	}))
	t.Cleanup(srv.Close)
	return srv
}

func usageTestRequest() CurateRequest {
	return CurateRequest{
		WorkspaceID:     "orca-eval-agg",
		WorkspaceKind:   storage.KindProject,
		SourceAuthority: "agent_observed",
		InboxItems:      []InboxItemView{{InboxID: uuid.New(), Content: "WIP TODO: add a benchmark for /v1/charge retries."}},
		Candidates:      []CandidateView{{MemoryID: uuid.New(), TopicKey: "billing-api", CurrentVersion: 2}},
	}
}

func TestOpenAICuratorFailedAttemptCarriesBilledUsage(t *testing.T) {
	cases := []struct {
		name           string
		replies        []providerReply
		wantValidation bool
		want           CurateUsage
	}{
		{
			name:           "compile failure on initial and repair",
			replies:        []providerReply{{content: booleanEdgePlan, prompt: 612, completed: 143}, {content: booleanEdgePlan, prompt: 640, completed: 150}},
			wantValidation: true,
			want:           CurateUsage{ProviderName: "deepseek", ModelName: "deepseek-chat", PromptTokens: 1252, CompletionTokens: 293, APICalls: 2},
		},
		{
			name:           "plan validation failure on initial and repair",
			replies:        []providerReply{{content: uncoveredPlan, prompt: 600, completed: 20}, {content: uncoveredPlan, prompt: 630, completed: 22}},
			wantValidation: true,
			want:           CurateUsage{ProviderName: "deepseek", ModelName: "deepseek-chat", PromptTokens: 1230, CompletionTokens: 42, APICalls: 2},
		},
		{
			name:    "repair call fails after a decoded initial call",
			replies: []providerReply{{content: booleanEdgePlan, prompt: 612, completed: 143}, {status: http.StatusServiceUnavailable}},
			want:    CurateUsage{ProviderName: "deepseek", ModelName: "deepseek-chat", PromptTokens: 612, CompletionTokens: 143, APICalls: 2},
		},
		{
			name:           "empty completion",
			replies:        []providerReply{{content: "", prompt: 580}},
			wantValidation: true,
			want:           CurateUsage{ProviderName: "deepseek", ModelName: "deepseek-chat", PromptTokens: 580, APICalls: 1},
		},
		{
			name:           "decoded responses that report no token usage",
			replies:        []providerReply{{content: uncoveredPlan}, {content: uncoveredPlan}},
			wantValidation: true,
			want:           CurateUsage{ProviderName: "deepseek", ModelName: "deepseek-chat", APICalls: 2},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := scriptedProvider(t, tc.replies...)
			cur, err := NewOpenAICurator(OpenAICuratorConfig{BaseURL: srv.URL, Model: "deepseek-chat", ProviderName: "deepseek", Timeout: 3 * time.Second})
			if err != nil {
				t.Fatalf("new curator: %v", err)
			}
			_, err = cur.CurateBatch(context.Background(), usageTestRequest())
			if err == nil {
				t.Fatal("expected CurateBatch to fail")
			}
			if got := errors.Is(err, ErrPlanValidation); got != tc.wantValidation {
				t.Fatalf("errors.Is(err, ErrPlanValidation) = %v, want %v (err: %v)", got, tc.wantValidation, err)
			}
			var usageErr *CurateUsageError
			if !errors.As(err, &usageErr) {
				t.Fatalf("failed attempt must carry usage as *CurateUsageError, got %T: %v", err, err)
			}
			if usageErr.Usage != tc.want {
				t.Fatalf("usage = %+v, want %+v", usageErr.Usage, tc.want)
			}
		})
	}
}

func TestOpenAICuratorFailureWithoutDecodedResponseCarriesAttribution(t *testing.T) {
	srv := scriptedProvider(t, providerReply{status: http.StatusServiceUnavailable})
	cur, err := NewOpenAICurator(OpenAICuratorConfig{
		BaseURL:      srv.URL,
		Model:        "deepseek-chat",
		ProviderName: "deepseek",
		Timeout:      3 * time.Second,
	})
	if err != nil {
		t.Fatalf("new curator: %v", err)
	}
	_, err = cur.CurateBatch(context.Background(), usageTestRequest())
	if err == nil {
		t.Fatal("expected CurateBatch to fail on HTTP 503")
	}
	if errors.Is(err, ErrPlanValidation) {
		t.Fatalf("HTTP 503 must not match ErrPlanValidation, got %v", err)
	}
	var usageErr *CurateUsageError
	if !errors.As(err, &usageErr) {
		t.Fatalf("HTTP 503 failure must carry attribution as *CurateUsageError, got %T: %v", err, err)
	}
	want := CurateUsage{ProviderName: "deepseek", ModelName: "deepseek-chat", APICalls: 1}
	if usageErr.Usage != want {
		t.Fatalf("usage = %+v, want %+v", usageErr.Usage, want)
	}
}

func TestOpenAICuratorRepairedPlanCarriesCumulativeUsage(t *testing.T) {
	srv := scriptedProvider(t,
		providerReply{content: booleanEdgePlan, prompt: 612, completed: 143},
		providerReply{content: validNoopPlan, prompt: 700, completed: 40},
	)
	cur, err := NewOpenAICurator(OpenAICuratorConfig{BaseURL: srv.URL, Model: "deepseek-chat", ProviderName: "deepseek", Timeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("new curator: %v", err)
	}
	plan, err := cur.CurateBatch(context.Background(), usageTestRequest())
	if err != nil {
		t.Fatalf("CurateBatch after repair: %v", err)
	}
	want := CurateUsage{ProviderName: "deepseek", ModelName: "deepseek-chat", PromptTokens: 1312, CompletionTokens: 183, APICalls: 2}
	if plan.CurateUsage != want {
		t.Fatalf("repaired plan usage = %+v, want %+v", plan.CurateUsage, want)
	}
}

func TestOpenAICuratorProviderSessionHeader(t *testing.T) {
	cases := []struct {
		name      string
		sessionID string
		wantSet   bool
		wantVal   string
	}{
		{name: "empty omitted", sessionID: "", wantSet: false},
		{name: "whitespace omitted", sessionID: "   \t ", wantSet: false},
		{name: "configured trimmed header", sessionID: "  mem1-eval-2026-12-14  ", wantSet: true, wantVal: "mem1-eval-2026-12-14"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var gotPresent bool
			var gotVal string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				vals, ok := r.Header[http.CanonicalHeaderKey("x-opencode-session")]
				gotPresent = ok
				if len(vals) > 0 {
					gotVal = vals[0]
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"choices": []map[string]any{{"message": map[string]any{"content": validNoopPlan}}},
					"usage":   map[string]int{"prompt_tokens": 10, "completion_tokens": 5},
				})
			}))
			defer srv.Close()

			cur, err := NewOpenAICurator(OpenAICuratorConfig{
				BaseURL:           srv.URL,
				APIKey:            "sk-test",
				Model:             "deepseek-v4-pro",
				ProviderName:      "openai_compat",
				ProviderSessionID: tc.sessionID,
				Timeout:           3 * time.Second,
			})
			if err != nil {
				t.Fatalf("NewOpenAICurator: %v", err)
			}
			if _, err := cur.CurateBatch(context.Background(), usageTestRequest()); err != nil {
				t.Fatalf("CurateBatch: %v", err)
			}
			if gotPresent != tc.wantSet {
				t.Fatalf("x-opencode-session present = %v, want %v", gotPresent, tc.wantSet)
			}
			if tc.wantSet && gotVal != tc.wantVal {
				t.Fatalf("x-opencode-session = %q, want %q", gotVal, tc.wantVal)
			}
		})
	}
}

func TestAgentCuratorStructuredJSONFromStubbedTurn(t *testing.T) {
	req := usageTestRequest()
	createPlan := `{"mutations":[{"inbox_ids":["I1"],"action":"create","category":"workflow_note","target_memory_id":null,"durability":"working","topic_key":"charge-bench","summary_stub":"Bench /v1/charge retries","body":"Add a benchmark for /v1/charge retries.","depends_on":[{"target_memory_id":"M1","expected_to_rev":2,"rationale":"extends billing api"}],"rationale":"working task"}]}`

	for _, tc := range []struct {
		name  string
		reply string
	}{
		{name: "raw json", reply: createPlan},
		{name: "fenced json", reply: "```json\n" + createPlan + "\n```"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var capturedPrompt string
			cur, err := NewAgentCurator(AgentCuratorConfig{
				ProviderName: "agent:antigravity",
				Model:        "gemini-4-hydrogen",
				Timeout:      5 * time.Second,
				Turn: func(_ context.Context, prompt string) (string, error) {
					capturedPrompt = prompt
					return tc.reply, nil
				},
			})
			if err != nil {
				t.Fatalf("NewAgentCurator: %v", err)
			}

			plan, err := cur.CurateBatch(context.Background(), req)
			if err != nil {
				t.Fatalf("CurateBatch: %v", err)
			}
			if !strings.Contains(capturedPrompt, "Do not use any tools") ||
				!strings.Contains(capturedPrompt, "[SYSTEM]") ||
				!strings.Contains(capturedPrompt, "[USER]") ||
				!strings.Contains(capturedPrompt, "I1") {
				t.Fatalf("unexpected rendered prompt:\n%s", capturedPrompt)
			}
			if len(plan.Mutations) != 1 || plan.Mutations[0].Action != ActionCreate || plan.Mutations[0].TopicKey != "charge-bench" {
				t.Fatalf("unexpected mutations: %+v", plan.Mutations)
			}
			if plan.Mutations[0].InboxIDs[0] != req.InboxItems[0].InboxID {
				t.Fatalf("resolved inbox ID = %s, want %s", plan.Mutations[0].InboxIDs[0], req.InboxItems[0].InboxID)
			}
			if len(plan.Mutations[0].DependsOn) != 1 || plan.Mutations[0].DependsOn[0].TargetMemoryID != req.Candidates[0].MemoryID {
				t.Fatalf("resolved depends_on = %+v, want candidate %s", plan.Mutations[0].DependsOn, req.Candidates[0].MemoryID)
			}
			wantUsage := CurateUsage{ProviderName: "agent:antigravity", ModelName: "gemini-4-hydrogen", APICalls: 1}
			if plan.CurateUsage != wantUsage {
				t.Fatalf("usage = %+v, want %+v", plan.CurateUsage, wantUsage)
			}
		})
	}
}

func TestAgentCuratorRepairAndMalformedOutput(t *testing.T) {
	if _, err := NewAgentCurator(AgentCuratorConfig{Model: "gemini-4-hydrogen"}); err == nil {
		t.Fatal("expected error for nil Turn")
	}
	if _, err := NewAgentCurator(AgentCuratorConfig{Turn: func(context.Context, string) (string, error) { return "", nil }}); err == nil {
		t.Fatal("expected error for empty Model")
	}

	t.Run("repair succeeds on second turn", func(t *testing.T) {
		var calls int
		var repairPrompt string
		cur, err := NewAgentCurator(AgentCuratorConfig{
			ProviderName: "agent:antigravity",
			Model:        "gemini-4-hydrogen",
			Timeout:      5 * time.Second,
			Turn: func(_ context.Context, prompt string) (string, error) {
				calls++
				if calls == 1 {
					return booleanEdgePlan, nil
				}
				repairPrompt = prompt
				return validNoopPlan, nil
			},
		})
		if err != nil {
			t.Fatalf("NewAgentCurator: %v", err)
		}
		plan, err := cur.CurateBatch(context.Background(), usageTestRequest())
		if err != nil {
			t.Fatalf("CurateBatch repair: %v", err)
		}
		if calls != 2 || plan.APICalls != 2 || plan.PromptTokens != 0 || plan.CompletionTokens != 0 {
			t.Fatalf("unexpected repair usage/calls: calls=%d usage=%+v", calls, plan.CurateUsage)
		}
		if !strings.Contains(repairPrompt, "[ASSISTANT]") || !strings.Contains(repairPrompt, "failed validation") {
			t.Fatalf("repair prompt missing assistant failure context:\n%s", repairPrompt)
		}
	})

	t.Run("malformed output returns ErrMalformedPlan without panic", func(t *testing.T) {
		var calls int
		cur, err := NewAgentCurator(AgentCuratorConfig{
			ProviderName: "agent:antigravity",
			Model:        "gemini-4-hydrogen",
			Timeout:      5 * time.Second,
			Turn: func(context.Context, string) (string, error) {
				calls++
				return "not json at all", nil
			},
		})
		if err != nil {
			t.Fatalf("NewAgentCurator: %v", err)
		}
		_, err = cur.CurateBatch(context.Background(), usageTestRequest())
		if err == nil {
			t.Fatal("expected malformed output error")
		}
		if !errors.Is(err, ErrMalformedPlan) || !errors.Is(err, ErrPlanValidation) {
			t.Fatalf("expected ErrMalformedPlan / ErrPlanValidation, got %v", err)
		}
		var usageErr *CurateUsageError
		if !errors.As(err, &usageErr) || usageErr.Usage.APICalls != 2 || usageErr.Usage.PromptTokens != 0 || usageErr.Usage.CompletionTokens != 0 {
			t.Fatalf("unexpected usage error: %+v", err)
		}
	})

	t.Run("empty output returns ErrMalformedPlan", func(t *testing.T) {
		cur, err := NewAgentCurator(AgentCuratorConfig{
			ProviderName: "agent:antigravity",
			Model:        "gemini-4-hydrogen",
			Timeout:      5 * time.Second,
			Turn:         func(context.Context, string) (string, error) { return "   \n\t ", nil },
		})
		if err != nil {
			t.Fatalf("NewAgentCurator: %v", err)
		}
		_, err = cur.CurateBatch(context.Background(), usageTestRequest())
		if !errors.Is(err, ErrMalformedPlan) {
			t.Fatalf("expected ErrMalformedPlan on empty response, got %v", err)
		}
	})

	t.Run("transport error is transient not ErrPlanValidation", func(t *testing.T) {
		cur, err := NewAgentCurator(AgentCuratorConfig{
			ProviderName: "agent:antigravity",
			Model:        "gemini-4-hydrogen",
			Timeout:      5 * time.Second,
			Turn:         func(context.Context, string) (string, error) { return "", errors.New("paseo unreachable") },
		})
		if err != nil {
			t.Fatalf("NewAgentCurator: %v", err)
		}
		_, err = cur.CurateBatch(context.Background(), usageTestRequest())
		if err == nil || errors.Is(err, ErrPlanValidation) {
			t.Fatalf("transport error must not match ErrPlanValidation, got %v", err)
		}
		var usageErr *CurateUsageError
		if !errors.As(err, &usageErr) || usageErr.Usage.APICalls != 1 {
			t.Fatalf("expected CurateUsageError with APICalls=1, got %T: %v", err, err)
		}
	})
}

func TestPaseoAgentTurnCommandContract(t *testing.T) {
	if _, err := NewPaseoAgentTurn(PaseoAgentConfig{Model: "gemini-4-hydrogen"}); err == nil {
		t.Fatal("expected error when provider is empty")
	}
	if _, err := NewPaseoAgentTurn(PaseoAgentConfig{Provider: "antigravity"}); err == nil {
		t.Fatal("expected error when model is empty")
	}
	if _, err := NewPaseoAgentTurn(PaseoAgentConfig{Provider: "unknown-provider", Model: "m"}); err == nil {
		t.Fatal("expected fail-closed error when provider has no safe default mode and Mode is unset")
	}
	if _, err := NewPaseoAgentTurn(PaseoAgentConfig{Provider: "unknown-provider", Model: "m", Mode: "safe"}); err == nil {
		t.Fatal("expected fail-closed error for non-plan mode on unknown provider")
	}
	if _, err := NewPaseoAgentTurn(PaseoAgentConfig{Provider: "unknown-provider", Model: "m", Mode: "plan"}); err != nil {
		t.Fatalf("expected explicit Mode plan to satisfy unknown provider, got %v", err)
	}
	if _, err := NewPaseoAgentTurn(PaseoAgentConfig{Provider: "unknown-provider", Model: "m", Mode: "Plan"}); err != nil {
		t.Fatalf("expected explicit Mode Plan to normalize to plan, got %v", err)
	}
	for _, badMode := range []string{"default", "accept-edits", "Accept edits", "auto", "full-access", "Full access", "bypass"} {
		if _, err := NewPaseoAgentTurn(PaseoAgentConfig{Provider: "antigravity", Model: "gemini-4-hydrogen", Mode: badMode}); err == nil {
			t.Fatalf("expected antigravity to reject permissive/mutating mode %q", badMode)
		}
		if _, err := NewPaseoAgentTurn(PaseoAgentConfig{Provider: "unknown-provider", Model: "m", Mode: badMode}); err == nil {
			t.Fatalf("expected unknown-provider to reject permissive/mutating mode %q", badMode)
		}
	}

	t.Run("happy path isolates cwd/env, sets safe mode, joins assistant chunks, and cleans up agent and created workspace", func(t *testing.T) {
		t.Setenv("MEM1_DATABASE_URL", "postgres://secret:pw@127.0.0.1:5432/mem1")
		t.Setenv("MEM1_ADMIN_TOKEN", "admin-secret")
		t.Setenv("MEM1_AGENT_TOKEN", "agent-secret")
		t.Setenv("MEM1_EMBED_API_KEY", "embed-secret")
		t.Setenv("OPENCODE_EVAL_KEY", "opencode-secret")
		t.Setenv("PASEO_WORKSPACE_ID", "wks_caller_should_not_leak")
		t.Setenv("PASEO_AGENT_ID", "agent_caller_should_not_leak")
		t.Setenv("PASEO_AGENT_CWD", "/home/nacfson/Projects/nacfson-memory")
		t.Setenv("BB_THREAD_STORAGE", "/tmp/bb-secret")
		t.Setenv("PASEO_HOME", "/tmp/paseo-home-ok")
		t.Setenv("LC_ALL", "C.UTF-8")

		var calls [][]string
		var capturedDir string
		var capturedEnv []string
		turn, err := newPaseoAgentTurnWithRunner(PaseoAgentConfig{
			Provider: "antigravity",
			Model:    "gemini-4-hydrogen",
			Timeout:  1500 * time.Millisecond,
		}, func(cmdCtx context.Context, opts cmdExecOpts, name string, args ...string) ([]byte, []byte, error) {
			calls = append(calls, append([]string{name}, args...))
			if len(args) >= 2 && args[0] == "agent" && args[1] == "run" {
				dl, hasDL := cmdCtx.Deadline()
				if !hasDL || time.Until(dl) <= time.Second {
					t.Fatalf("expected agent run deadline strictly greater than --wait-timeout 1s, hasDL=%v rem=%s", hasDL, time.Until(dl))
				}
				capturedDir = opts.Dir
				capturedEnv = append([]string(nil), opts.Env...)

				info, statErr := os.Stat(opts.Dir)
				if statErr != nil {
					t.Fatalf("stat isolated dir %q: %v", opts.Dir, statErr)
				}
				if !info.IsDir() || info.Mode().Perm() != 0o700 {
					t.Fatalf("expected 0700 isolated dir, got mode=%v isDir=%v", info.Mode().Perm(), info.IsDir())
				}
				entries, readErr := os.ReadDir(opts.Dir)
				if readErr != nil || len(entries) != 0 {
					t.Fatalf("expected empty isolated dir, entries=%d err=%v", len(entries), readErr)
				}
				return []byte(`{"agentId":"agent-123","status":"completed","provider":"antigravity"}`), []byte("Created workspace wks_ephemeral_1 - mem1-paseo-turn\n"), nil
			}
			if len(args) >= 3 && args[0] == "--json" && args[1] == "agent" && args[2] == "logs" {
				logs := `{"agentId":"agent-123","items":[` +
					`{"type":"user_message","text":"prompt ignored"},` +
					`{"type":"reasoning","text":"thinking ignored"},` +
					`{"type":"assistant_message","text":"{\"ok\":","messageId":"step-1"},` +
					`{"type":"assistant_message","text":"true}","messageId":"step-1"}` +
					`]}`
				return []byte(logs), nil, nil
			}
			if len(args) >= 2 && args[0] == "agent" && args[1] == "delete" {
				return []byte(`{"deletedCount":1}`), nil, nil
			}
			if len(args) >= 2 && args[0] == "workspace" && args[1] == "archive" {
				return []byte(`{"archived":true}`), nil, nil
			}
			return nil, nil, errors.New("unexpected command")
		})
		if err != nil {
			t.Fatalf("newPaseoAgentTurnWithRunner: %v", err)
		}

		reply, err := turn(context.Background(), "-dash-prefixed prompt")
		if err != nil {
			t.Fatalf("turn: %v", err)
		}
		if reply != `{"ok":true}` {
			t.Fatalf("reply = %q, want %q", reply, `{"ok":true}`)
		}
		if _, statErr := os.Stat(capturedDir); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected isolated temp dir %q to be removed after turn, stat err=%v", capturedDir, statErr)
		}
		if capturedEnv == nil {
			t.Fatal("expected non-nil sanitized env slice")
		}
		envMap := make(map[string]string, len(capturedEnv))
		for _, kv := range capturedEnv {
			k, v, ok := strings.Cut(kv, "=")
			if ok {
				envMap[k] = v
			}
		}
		if envMap["PASEO_HOME"] != "/tmp/paseo-home-ok" || envMap["LC_ALL"] != "C.UTF-8" {
			t.Fatalf("expected allowlisted vars preserved, got envMap=%+v", envMap)
		}
		for _, forbidden := range []string{
			"MEM1_DATABASE_URL",
			"MEM1_ADMIN_TOKEN",
			"MEM1_AGENT_TOKEN",
			"MEM1_EMBED_API_KEY",
			"OPENCODE_EVAL_KEY",
			"PASEO_WORKSPACE_ID",
			"PASEO_AGENT_ID",
			"PASEO_AGENT_CWD",
			"BB_THREAD_STORAGE",
		} {
			if _, exists := envMap[forbidden]; exists {
				t.Fatalf("sanitized env leaked %s", forbidden)
			}
		}
		if len(calls) != 4 {
			t.Fatalf("expected 4 CLI calls (run, logs, delete, archive), got %d: %+v", len(calls), calls)
		}
		runArgs := calls[0]
		wantRunPrefix := []string{
			"paseo", "agent", "run",
			"--title", "mem1-chat-turn",
			"--provider", "antigravity",
			"--model", "gemini-4-hydrogen",
			"--cwd", capturedDir,
			"--mode", "plan",
			"--wait-timeout", "1s",
			"--json",
			"--", "-dash-prefixed prompt",
		}
		if strings.Join(runArgs, "\x00") != strings.Join(wantRunPrefix, "\x00") {
			t.Fatalf("run args = %q, want %q", runArgs, wantRunPrefix)
		}
		if strings.Join(calls[1], " ") != "paseo --json agent logs agent-123" {
			t.Fatalf("logs args = %q", calls[1])
		}
		if strings.Join(calls[2], " ") != "paseo agent delete agent-123 --json" {
			t.Fatalf("delete args = %q", calls[2])
		}
		if strings.Join(calls[3], " ") != "paseo workspace archive wks_ephemeral_1 --json" {
			t.Fatalf("archive args = %q", calls[3])
		}
	})

	t.Run("Using workspace stderr does not archive workspace", func(t *testing.T) {
		var calls [][]string
		turn, err := newPaseoAgentTurnWithRunner(PaseoAgentConfig{
			Provider: "antigravity",
			Model:    "gemini-4-hydrogen",
			Timeout:  5 * time.Second,
		}, func(_ context.Context, _ cmdExecOpts, name string, args ...string) ([]byte, []byte, error) {
			calls = append(calls, append([]string{name}, args...))
			if len(args) >= 2 && args[0] == "agent" && args[1] == "run" {
				return []byte(`{"agentId":"agent-existing","status":"completed"}`), []byte("Using workspace wks_1\n"), nil
			}
			if len(args) >= 3 && args[0] == "--json" && args[1] == "agent" && args[2] == "logs" {
				return []byte(`{"agentId":"agent-existing","items":[{"type":"assistant_message","text":"ok"}]}`), nil, nil
			}
			if len(args) >= 2 && args[0] == "agent" && args[1] == "delete" {
				return []byte(`{"deletedCount":1}`), nil, nil
			}
			return nil, nil, errors.New("unexpected command")
		})
		if err != nil {
			t.Fatalf("newPaseoAgentTurnWithRunner: %v", err)
		}
		if _, err := turn(context.Background(), "hi"); err != nil {
			t.Fatalf("turn: %v", err)
		}
		if len(calls) != 3 {
			t.Fatalf("expected 3 CLI calls without workspace archive, got %d: %+v", len(calls), calls)
		}
	})

	t.Run("non-completed status deletes agent, cleans temp dir, and surfaces error", func(t *testing.T) {
		for _, status := range []string{"timeout", "permission"} {
			t.Run(status, func(t *testing.T) {
				var deleted bool
				var capturedDir string
				turn, err := newPaseoAgentTurnWithRunner(PaseoAgentConfig{
					Provider: "antigravity",
					Model:    "gemini-4-hydrogen",
					Timeout:  5 * time.Second,
				}, func(_ context.Context, opts cmdExecOpts, _ string, args ...string) ([]byte, []byte, error) {
					if len(args) >= 2 && args[0] == "agent" && args[1] == "run" {
						capturedDir = opts.Dir
						return []byte(`{"agentId":"agent-` + status + `","status":"` + status + `"}`), nil, nil
					}
					if len(args) >= 2 && args[0] == "agent" && args[1] == "delete" {
						deleted = true
						return []byte(`{"deletedCount":1}`), nil, nil
					}
					return nil, nil, errors.New("should not call logs on non-completed status")
				})
				if err != nil {
					t.Fatalf("newPaseoAgentTurnWithRunner: %v", err)
				}
				if _, err := turn(context.Background(), "hi"); err == nil || !strings.Contains(err.Error(), status) {
					t.Fatalf("expected %s status error, got %v", status, err)
				}
				if !deleted {
					t.Fatal("expected ephemeral agent deletion after non-completed status")
				}
				if _, statErr := os.Stat(capturedDir); !errors.Is(statErr, os.ErrNotExist) {
					t.Fatalf("expected isolated temp dir %q removed on error, stat err=%v", capturedDir, statErr)
				}
			})
		}
	})

	t.Run("missing assistant message surfaces error item and deletes agent", func(t *testing.T) {
		var deleted bool
		turn, err := newPaseoAgentTurnWithRunner(PaseoAgentConfig{
			Provider: "antigravity",
			Model:    "gemini-4-hydrogen",
			Timeout:  5 * time.Second,
		}, func(_ context.Context, _ cmdExecOpts, _ string, args ...string) ([]byte, []byte, error) {
			if len(args) >= 2 && args[0] == "agent" && args[1] == "run" {
				return []byte(`{"agentId":"agent-err","status":"completed"}`), nil, nil
			}
			if len(args) >= 3 && args[0] == "--json" && args[1] == "agent" && args[2] == "logs" {
				return []byte(`{"agentId":"agent-err","items":[{"type":"error","text":"rate limit"}]}`), nil, nil
			}
			if len(args) >= 2 && args[0] == "agent" && args[1] == "delete" {
				deleted = true
				return []byte(`{"deletedCount":1}`), nil, nil
			}
			return nil, nil, nil
		})
		if err != nil {
			t.Fatalf("newPaseoAgentTurnWithRunner: %v", err)
		}
		if _, err := turn(context.Background(), "hi"); err == nil || !strings.Contains(err.Error(), "rate limit") {
			t.Fatalf("expected error item message, got %v", err)
		}
		if !deleted {
			t.Fatal("expected ephemeral agent deletion after logs error")
		}
	})

	t.Run("tool_call log item fails closed and deletes agent", func(t *testing.T) {
		var deleted bool
		turn, err := newPaseoAgentTurnWithRunner(PaseoAgentConfig{
			Provider: "antigravity",
			Model:    "gemini-4-hydrogen",
			Timeout:  5 * time.Second,
		}, func(_ context.Context, _ cmdExecOpts, _ string, args ...string) ([]byte, []byte, error) {
			if len(args) >= 2 && args[0] == "agent" && args[1] == "run" {
				return []byte(`{"agentId":"agent-tool","status":"completed"}`), nil, nil
			}
			if len(args) >= 3 && args[0] == "--json" && args[1] == "agent" && args[2] == "logs" {
				logs := `{"agentId":"agent-tool","items":[` +
					`{"type":"tool_call","text":"read_file .env"},` +
					`{"type":"assistant_message","text":"{\"mutations\":[]}"}` +
					`]}`
				return []byte(logs), nil, nil
			}
			if len(args) >= 2 && args[0] == "agent" && args[1] == "delete" {
				deleted = true
				return []byte(`{"deletedCount":1}`), nil, nil
			}
			return nil, nil, nil
		})
		if err != nil {
			t.Fatalf("newPaseoAgentTurnWithRunner: %v", err)
		}
		if _, err := turn(context.Background(), "hi"); err == nil || !strings.Contains(err.Error(), "forbidden tool") {
			t.Fatalf("expected forbidden tool error, got %v", err)
		}
		if !deleted {
			t.Fatal("expected ephemeral agent deletion after forbidden tool_call")
		}
	})

	t.Run("oversized prompt fails before spawning paseo subprocess", func(t *testing.T) {
		called := false
		turn, err := newPaseoAgentTurnWithRunner(PaseoAgentConfig{
			Provider: "antigravity",
			Model:    "gemini-4-hydrogen",
			Timeout:  5 * time.Second,
		}, func(_ context.Context, _ cmdExecOpts, _ string, _ ...string) ([]byte, []byte, error) {
			called = true
			return nil, nil, errors.New("should not run")
		})
		if err != nil {
			t.Fatalf("newPaseoAgentTurnWithRunner: %v", err)
		}
		oversized := strings.Repeat("x", MaxPaseoAgentPromptBytes+1)
		_, err = turn(context.Background(), oversized)
		if err == nil || !strings.Contains(err.Error(), "argv limit") || !errors.Is(err, ErrPromptTooLarge) {
			t.Fatalf("expected ErrPromptTooLarge argv limit error, got %v", err)
		}
		if called {
			t.Fatal("expected oversized prompt to be rejected before exec")
		}
	})

	t.Run("non-zero run exit with decoded agentId still deletes ephemeral agent", func(t *testing.T) {
		var deletedAgentID string
		var deleteCtxValid bool
		turn, err := newPaseoAgentTurnWithRunner(PaseoAgentConfig{
			Provider: "antigravity",
			Model:    "gemini-4-hydrogen",
			Timeout:  5 * time.Second,
		}, func(cmdCtx context.Context, _ cmdExecOpts, _ string, args ...string) ([]byte, []byte, error) {
			if len(args) >= 2 && args[0] == "agent" && args[1] == "run" {
				return []byte(`{"agentId":"agent-timeout","status":"running"}`), nil, errors.New("exit status 1")
			}
			if len(args) >= 3 && args[0] == "agent" && args[1] == "delete" {
				deletedAgentID = args[2]
				dl, hasDL := cmdCtx.Deadline()
				rem := time.Until(dl)
				deleteCtxValid = hasDL && cmdCtx.Err() == nil && rem > 0 && rem <= paseoDeleteTimeout
				return []byte(`{"deletedCount":1}`), nil, nil
			}
			return nil, nil, errors.New("unexpected command")
		})
		if err != nil {
			t.Fatalf("newPaseoAgentTurnWithRunner: %v", err)
		}
		if _, err := turn(context.Background(), "hi"); err == nil || !strings.Contains(err.Error(), "paseo agent run failed") {
			t.Fatalf("expected paseo agent run failure, got %v", err)
		}
		if deletedAgentID != "agent-timeout" || !deleteCtxValid {
			t.Fatalf("expected non-cancelled bounded delete for agent-timeout, deleted=%q valid=%v", deletedAgentID, deleteCtxValid)
		}
	})

	t.Run("expired parent deadline after run still allows bounded agent logs while explicit cancel skips logs", func(t *testing.T) {
		// Simulate explicit cancellation during run: logs must be skipped and agent deleted.
		parentCtx, cancelParent := context.WithCancel(context.Background())
		var canceledLogsCalled bool
		var canceledDeleted bool
		turnCanceled, err := newPaseoAgentTurnWithRunner(PaseoAgentConfig{
			Provider: "antigravity",
			Model:    "gemini-4-hydrogen",
			Timeout:  2 * time.Second,
		}, func(_ context.Context, _ cmdExecOpts, _ string, args ...string) ([]byte, []byte, error) {
			if len(args) >= 2 && args[0] == "agent" && args[1] == "run" {
				cancelParent()
				return []byte(`{"agentId":"agent-cancel","status":"completed"}`), nil, nil
			}
			if len(args) >= 3 && args[0] == "--json" && args[1] == "agent" && args[2] == "logs" {
				canceledLogsCalled = true
				return nil, nil, nil
			}
			if len(args) >= 2 && args[0] == "agent" && args[1] == "delete" {
				canceledDeleted = true
				return []byte(`{"deletedCount":1}`), nil, nil
			}
			return nil, nil, nil
		})
		if err != nil {
			t.Fatalf("newPaseoAgentTurnWithRunner: %v", err)
		}
		if _, err := turnCanceled(parentCtx, "hi"); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if canceledLogsCalled || !canceledDeleted {
			t.Fatalf("expected logs skipped and agent deleted on cancel, logs=%v deleted=%v", canceledLogsCalled, canceledDeleted)
		}

		// Simulate tight sub-second deadline expiring during run: runCtx must still strictly exceed
		// --wait-timeout 1s, and both logs and delete must run with non-cancelled bounded contexts.
		dlCtx, cancelDL := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancelDL()
		var dlRunValid bool
		var dlDeleted bool
		var dlLogsValid bool
		turnDL, err := newPaseoAgentTurnWithRunner(PaseoAgentConfig{
			Provider: "antigravity",
			Model:    "gemini-4-hydrogen",
			Timeout:  2 * time.Second,
		}, func(cmdCtx context.Context, _ cmdExecOpts, _ string, args ...string) ([]byte, []byte, error) {
			if len(args) >= 2 && args[0] == "agent" && args[1] == "run" {
				dl, hasDL := cmdCtx.Deadline()
				dlRunValid = hasDL && time.Until(dl) > time.Second
				time.Sleep(30 * time.Millisecond)
				return []byte(`{"agentId":"agent-dl","status":"completed"}`), nil, nil
			}
			if len(args) >= 3 && args[0] == "--json" && args[1] == "agent" && args[2] == "logs" {
				dl, hasDL := cmdCtx.Deadline()
				rem := time.Until(dl)
				dlLogsValid = hasDL && cmdCtx.Err() == nil && rem > 0 && rem <= paseoLogsTimeout
				return []byte(`{"agentId":"agent-dl","items":[{"type":"assistant_message","text":"ok"}]}`), nil, nil
			}
			if len(args) >= 2 && args[0] == "agent" && args[1] == "delete" {
				dl, hasDL := cmdCtx.Deadline()
				rem := time.Until(dl)
				dlDeleted = hasDL && cmdCtx.Err() == nil && rem > 0 && rem <= paseoDeleteTimeout
				return []byte(`{"deletedCount":1}`), nil, nil
			}
			return nil, nil, nil
		})
		if err != nil {
			t.Fatalf("newPaseoAgentTurnWithRunner: %v", err)
		}
		reply, err := turnDL(dlCtx, "hi")
		if err != nil || reply != "ok" {
			t.Fatalf("expected bounded logs grace recovery, got reply=%q err=%v", reply, err)
		}
		if !dlRunValid || !dlLogsValid || !dlDeleted {
			t.Fatalf("expected run deadline > 1s and bounded valid logs/delete ctx, runValid=%v logsValid=%v deleted=%v", dlRunValid, dlLogsValid, dlDeleted)
		}
	})
}

func TestPlanPaseoRunTimeout(t *testing.T) {
	budgets := []time.Duration{
		120 * time.Second,
		90 * time.Second,
		45 * time.Second,
		6 * time.Second,
		5 * time.Second,
		2 * time.Second,
		1500 * time.Millisecond,
		1200 * time.Millisecond,
		1 * time.Second,
		500 * time.Millisecond,
	}
	for _, b := range budgets {
		waitArg, waitDur, runTimeout := planPaseoRunTimeout(b)
		parsedWait, err := time.ParseDuration(waitArg)
		if err != nil {
			t.Fatalf("ParseDuration(%q) for budget %s: %v", waitArg, b, err)
		}
		if parsedWait != waitDur {
			t.Fatalf("parsedWait %s != waitDur %s for budget %s", parsedWait, waitDur, b)
		}
		if waitDur < time.Second {
			t.Fatalf("waitDur %s < 1s for budget %s", waitDur, b)
		}
		if waitDur >= runTimeout {
			t.Fatalf("waitDur %s >= runTimeout %s for budget %s", waitDur, runTimeout, b)
		}
		if runTimeout-waitDur < paseoRunMinGraceMargin {
			t.Fatalf("grace margin %s < %s for budget %s", runTimeout-waitDur, paseoRunMinGraceMargin, b)
		}
		if b >= paseoRunGraceMargin+time.Second {
			if runTimeout != b {
				t.Fatalf("runTimeout %s != budget %s", runTimeout, b)
			}
			if runTimeout-waitDur < paseoRunGraceMargin {
				t.Fatalf("grace margin %s < %s for budget %s", runTimeout-waitDur, paseoRunGraceMargin, b)
			}
		}
	}
}

func TestAgentCuratorBoundsLargePromptBelowArgvLimit(t *testing.T) {
	inboxID1 := uuid.New()
	inboxID2 := uuid.New()
	cands := make([]CandidateView, 10)
	for i := range cands {
		cands[i] = CandidateView{
			MemoryID:        uuid.New(),
			Durability:      storage.DurabilityDurable,
			TopicKey:        "topic-key-" + strings.Repeat("a", 10),
			CurrentVersion:  2,
			SummaryStub:     "Candidate summary",
			Body:            strings.Repeat("B", 10*1024),
			PrevSummaryStub: "Previous summary",
			PrevBody:        strings.Repeat("P", 10*1024),
		}
	}

	req := CurateRequest{
		WorkspaceID:     "ws-large",
		WorkspaceKind:   storage.KindProject,
		SourceAuthority: "agent_observed",
		InboxItems: []InboxItemView{
			{
				InboxID:    inboxID1,
				AgentID:    "agent-1",
				OccurredAt: time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC),
				Content:    strings.Repeat("I", 16*1024),
			},
			{
				InboxID:    inboxID2,
				AgentID:    "agent-1",
				OccurredAt: time.Date(2026, 12, 15, 0, 1, 0, 0, time.UTC),
				Content:    strings.Repeat("J", 16*1024),
			},
		},
		Candidates: cands,
	}

	var capturedPrompts []string
	cur, err := NewAgentCurator(AgentCuratorConfig{
		ProviderName: "agent:antigravity",
		Model:        "gemini-4-hydrogen",
		Timeout:      30 * time.Second,
		Turn: func(_ context.Context, prompt string) (string, error) {
			capturedPrompts = append(capturedPrompts, prompt)
			if len(capturedPrompts) == 1 {
				// Trigger repair pass with an 8 KiB malformed response.
				return strings.Repeat("Z", 8192), nil
			}
			return `{"mutations":[{"inbox_ids":["I1","I2"],"action":"noop","category":"project_technical","target_memory_id":null,"durability":"","topic_key":"","summary_stub":"","body":"","depends_on":[],"rationale":"done"}]}`, nil
		},
	})
	if err != nil {
		t.Fatalf("NewAgentCurator: %v", err)
	}

	plan, err := cur.CurateBatch(context.Background(), req)
	if err != nil {
		t.Fatalf("CurateBatch failed on oversized prompt: %v", err)
	}
	if len(plan.Mutations) != 1 || len(capturedPrompts) != 2 {
		t.Fatalf("expected 1 mutation and 2 passes (initial + repair), got muts=%d calls=%d", len(plan.Mutations), len(capturedPrompts))
	}

	for passIdx, prompt := range capturedPrompts {
		if len(prompt) > MaxPaseoAgentPromptBytes {
			t.Fatalf("pass %d prompt size %d exceeds MaxPaseoAgentPromptBytes %d", passIdx, len(prompt), MaxPaseoAgentPromptBytes)
		}
		if !strings.Contains(prompt, "[RESPONSE FORMAT]") {
			t.Fatalf("pass %d prompt missing [RESPONSE FORMAT]", passIdx)
		}
		userStart := strings.Index(prompt, "[USER]\n")
		if userStart < 0 {
			t.Fatalf("pass %d prompt missing [USER] block", passIdx)
		}
		rest := prompt[userStart+len("[USER]\n"):]
		userEnd := strings.Index(rest, "\n\n[")
		if userEnd < 0 {
			t.Fatalf("pass %d prompt missing block end after [USER]", passIdx)
		}
		var parsed PromptPayload
		if err := json.Unmarshal([]byte(rest[:userEnd]), &parsed); err != nil {
			t.Fatalf("pass %d [USER] payload is not valid JSON: %v", passIdx, err)
		}
		if len(parsed.InboxItems) != 2 || parsed.InboxItems[0].Ref != "I1" || parsed.InboxItems[1].Ref != "I2" {
			t.Fatalf("pass %d lost inbox refs: %+v", passIdx, parsed.InboxItems)
		}
		for i, cand := range parsed.Candidates {
			if cand.PrevBody != "" || cand.PrevSummaryStub != "" {
				t.Fatalf("pass %d candidate %d retained prev fields when shrinking", passIdx, i)
			}
		}
	}
}

func TestAgentCuratorTrimsTrailingCandidatesWhenOverLimit(t *testing.T) {
	inboxID1 := uuid.New()
	inboxID2 := uuid.New()
	cands := make([]CandidateView, 80)
	for i := range cands {
		cands[i] = CandidateView{
			MemoryID:        uuid.New(),
			Durability:      storage.DurabilityDurable,
			TopicKey:        fmt.Sprintf("topic-key-%02d", i),
			CurrentVersion:  1,
			SummaryStub:     strings.Repeat("S", 1024),
			Body:            strings.Repeat("B", 2048),
			PrevSummaryStub: "Previous summary",
			PrevBody:        strings.Repeat("P", 2048),
		}
	}

	req := CurateRequest{
		WorkspaceID:     "ws-many-cands",
		WorkspaceKind:   storage.KindProject,
		SourceAuthority: "agent_observed",
		InboxItems: []InboxItemView{
			{
				InboxID:    inboxID1,
				AgentID:    "agent-1",
				OccurredAt: time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC),
				Content:    strings.Repeat("I", 16*1024),
			},
			{
				InboxID:    inboxID2,
				AgentID:    "agent-1",
				OccurredAt: time.Date(2026, 12, 15, 0, 1, 0, 0, time.UTC),
				Content:    strings.Repeat("J", 16*1024),
			},
		},
		Candidates: cands,
	}

	var capturedPrompt string
	cur, err := NewAgentCurator(AgentCuratorConfig{
		ProviderName: "agent:antigravity",
		Model:        "gemini-4-hydrogen",
		Timeout:      30 * time.Second,
		Turn: func(_ context.Context, prompt string) (string, error) {
			capturedPrompt = prompt
			return `{"mutations":[{"inbox_ids":["I1","I2"],"action":"noop","category":"project_technical","target_memory_id":null,"durability":"","topic_key":"","summary_stub":"","body":"","depends_on":[],"rationale":"done"}]}`, nil
		},
	})
	if err != nil {
		t.Fatalf("NewAgentCurator: %v", err)
	}

	plan, err := cur.CurateBatch(context.Background(), req)
	if err != nil {
		t.Fatalf("CurateBatch failed on many candidates: %v", err)
	}
	if len(plan.Mutations) != 1 {
		t.Fatalf("expected 1 mutation, got %d", len(plan.Mutations))
	}
	if len(capturedPrompt) > MaxPaseoAgentPromptBytes {
		t.Fatalf("prompt size %d exceeds MaxPaseoAgentPromptBytes %d", len(capturedPrompt), MaxPaseoAgentPromptBytes)
	}
	if !strings.HasSuffix(capturedPrompt, strings.TrimPrefix(curatorAgentResponseFooter, "\n\n")) {
		t.Fatalf("expected prompt to preserve response format footer")
	}
	userStart := strings.Index(capturedPrompt, "[USER]\n")
	if userStart < 0 {
		t.Fatal("missing [USER] block")
	}
	rest := capturedPrompt[userStart+len("[USER]\n"):]
	userEnd := strings.Index(rest, "\n\n[")
	if userEnd < 0 {
		t.Fatal("missing block end after [USER]")
	}
	var parsed PromptPayload
	if err := json.Unmarshal([]byte(rest[:userEnd]), &parsed); err != nil {
		t.Fatalf("[USER] payload is not valid JSON: %v", err)
	}
	if len(parsed.Candidates) == 0 || len(parsed.Candidates) >= len(cands) {
		t.Fatalf("expected trailing candidates trimmed to 0 < n < %d, got %d", len(cands), len(parsed.Candidates))
	}
	if len(parsed.InboxItems) != 2 || parsed.InboxItems[0].Ref != "I1" || parsed.InboxItems[1].Ref != "I2" {
		t.Fatalf("lost inbox refs: %+v", parsed.InboxItems)
	}
}

func TestAgentCuratorRejectsOversizedInboxItemsWithoutTruncating(t *testing.T) {
	req := CurateRequest{
		WorkspaceID:     "ws-oversized-inbox",
		WorkspaceKind:   storage.KindProject,
		SourceAuthority: "agent_observed",
		InboxItems: []InboxItemView{
			{
				InboxID:    uuid.New(),
				AgentID:    "agent-1",
				OccurredAt: time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC),
				Content:    strings.Repeat("I", 60*1024),
			},
			{
				InboxID:    uuid.New(),
				AgentID:    "agent-1",
				OccurredAt: time.Date(2026, 12, 15, 0, 1, 0, 0, time.UTC),
				Content:    strings.Repeat("J", 60*1024),
			},
		},
	}

	called := false
	cur, err := NewAgentCurator(AgentCuratorConfig{
		ProviderName: "agent:antigravity",
		Model:        "gemini-4-hydrogen",
		Timeout:      30 * time.Second,
		Turn: func(_ context.Context, _ string) (string, error) {
			called = true
			return `{"mutations":[]}`, nil
		},
	})
	if err != nil {
		t.Fatalf("NewAgentCurator: %v", err)
	}

	_, err = cur.CurateBatch(context.Background(), req)
	if err == nil || !strings.Contains(err.Error(), "argv limit") || !strings.Contains(err.Error(), "without truncating inbox items") {
		t.Fatalf("expected explicit prompt size error without truncating inbox items, got %v", err)
	}
	if !errors.Is(err, ErrPromptTooLarge) || errors.Is(err, ErrPlanValidation) {
		t.Fatalf("expected ErrPromptTooLarge (and not ErrPlanValidation), got %v", err)
	}
	if called {
		t.Fatal("expected Turn not to be invoked when inbox items exceed argv limit")
	}
	var usageErr *CurateUsageError
	if !errors.As(err, &usageErr) {
		t.Fatalf("expected *CurateUsageError, got %T", err)
	}
	if usageErr.Usage.APICalls != 0 {
		t.Fatalf("expected APICalls == 0 when prompt rejected pre-turn, got %d", usageErr.Usage.APICalls)
	}
}

func TestSanitizedPaseoEnv(t *testing.T) {
	empty := sanitizedPaseoEnv(nil)
	if empty == nil || len(empty) != 0 {
		t.Fatalf("expected non-nil empty slice for nil input, got %#v", empty)
	}

	in := []string{
		"PATH=/usr/bin:/bin",
		"HOME=/home/test",
		"LC_CTYPE=en_US.UTF-8",
		"PASEO_HOME=/tmp/paseo",
		"PASEO_HOST=localhost:6768",
		"MEM1_DATABASE_URL=postgres://secret",
		"MEM1_ADMIN_TOKEN=tok",
		"MEM1_AGENT_TOKEN=tok2",
		"MEM1_EMBED_API_KEY=sk-123",
		"OPENAI_API_KEY=sk-456",
		"OPENCODE_EVAL_KEY=oc-789",
		"PASEO_WORKSPACE_ID=wks_123",
		"PASEO_AGENT_ID=ag_123",
		"PASEO_AGENT_CWD=/repo",
		"PASEO_THREAD_STORAGE=/tmp/storage",
		"BB_THREAD_STORAGE=/tmp/bb",
		"ANTIGRAVITY_AGENT=1",
		"MALFORMED_NO_EQUALS",
	}
	got := sanitizedPaseoEnv(in)
	want := []string{
		"PATH=/usr/bin:/bin",
		"HOME=/home/test",
		"LC_CTYPE=en_US.UTF-8",
		"PASEO_HOME=/tmp/paseo",
		"PASEO_HOST=localhost:6768",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("sanitizedPaseoEnv mismatch:\ngot:  %v\nwant: %v", got, want)
	}
}

func TestAgentCuratorLiveSingleTurnProof(t *testing.T) {
	if os.Getenv("MEM1_LIVE_AGENT_PROOF") != "1" {
		t.Skip("set MEM1_LIVE_AGENT_PROOF=1 to run the single-turn live headless proof")
	}

	turn, err := NewPaseoAgentTurn(PaseoAgentConfig{
		Provider: "antigravity",
		Model:    "gemini-4-hydrogen",
		Timeout:  90 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewPaseoAgentTurn: %v", err)
	}

	var capturedPrompt, rawReply string
	cur, err := NewAgentCurator(AgentCuratorConfig{
		ProviderName: "agent:antigravity",
		Model:        "gemini-4-hydrogen",
		Timeout:      90 * time.Second,
		Turn: func(ctx context.Context, prompt string) (string, error) {
			capturedPrompt = prompt
			reply, turnErr := turn(ctx, prompt)
			rawReply = reply
			return reply, turnErr
		},
	})
	if err != nil {
		t.Fatalf("NewAgentCurator: %v", err)
	}

	req := CurateRequest{
		WorkspaceID:     "proof-ws",
		WorkspaceKind:   storage.KindProject,
		SourceAuthority: "agent_observed",
		InboxItems: []InboxItemView{
			{
				InboxID:    uuid.New(),
				AgentID:    "proof-agent",
				OccurredAt: time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC),
				Content:    "user: Our primary database is PostgreSQL 17.",
			},
		},
	}

	plan, err := cur.CurateBatch(context.Background(), req)
	t.Logf("LIVE_PROOF_PROMPT:\n%s", capturedPrompt)
	t.Logf("LIVE_PROOF_RAW_REPLY:\n%s", rawReply)
	if err != nil {
		t.Fatalf("CurateBatch live proof failed: %v", err)
	}
	planJSON, _ := json.Marshal(plan)
	t.Logf("LIVE_PROOF_PARSED_PLAN:\n%s", string(planJSON))
	if len(plan.Mutations) < 1 {
		t.Fatalf("expected >= 1 mutation, got %+v", plan.Mutations)
	}
	if plan.APICalls < 1 || plan.PromptTokens != 0 || plan.CompletionTokens != 0 {
		t.Fatalf("unexpected usage in agent mode: %+v", plan.CurateUsage)
	}
}

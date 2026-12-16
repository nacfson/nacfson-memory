package eval

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"github.com/nacfson/nacfson-memory/internal/config"
	"github.com/nacfson/nacfson-memory/internal/curation"
	"github.com/nacfson/nacfson-memory/internal/embedding"
	"github.com/nacfson/nacfson-memory/internal/graph"
	"github.com/nacfson/nacfson-memory/internal/retrieval"
	"github.com/nacfson/nacfson-memory/internal/search"
	"github.com/nacfson/nacfson-memory/internal/security"
	"github.com/nacfson/nacfson-memory/internal/service"
	"github.com/nacfson/nacfson-memory/internal/storage"
)

const (
	SuiteLongMemEval           = "longmemeval_s"
	SuiteMemoryAgentBenchConfl = "memoryagentbench_conflict"
	defaultDrainPollInterval   = 40 * time.Millisecond
	defaultSampleDrainTimeout  = 90 * time.Second
	defaultMaxConsecErrors     = 3
	longMemEvalMinAccuracy     = 0.75
	conflictResolutionMinAcc   = 0.85

	ExitCodePass       = 0
	ExitCodeFail       = 1
	ExitCodeFlagError  = 2
	ExitCodeIncomplete = 3

	resultsHeaderType = "config_fingerprint"

	sqlCountPendingInboxByWorkspace = `
		SELECT count(*) FROM raw_inbox
		WHERE workspace_id = ANY($1) AND status = 'pending'
	`
	sqlCountActiveJobsByWorkspace = `
		SELECT count(*) FROM river_job
		WHERE queue IN ('curation', 'embedding')
		  AND state IN ('available', 'pending', 'running', 'retryable', 'scheduled')
		  AND args->>'workspace_id' = ANY($1)
	`
	sqlCountCuratorDegradedInbox = `
		SELECT count(*) FROM raw_inbox
		WHERE workspace_id = $1 AND status IN ('provisional', 'dead_letter')
	`
	sqlCountCuratorDegradedManifest = `
		SELECT count(*) FROM memory_manifest
		WHERE workspace_id = $1
		  AND status = 'active'
		  AND curation_state = 'provisional_heuristic'
	`
	sqlSelectActiveWorkspaceJobs = `
		SELECT id, state::text FROM river_job
		WHERE queue IN ('curation', 'embedding')
		  AND state IN ('available', 'pending', 'running', 'retryable', 'scheduled')
		  AND args->>'workspace_id' = $1
	`
	sqlCancelNonRunningWorkspaceJobs = `
		UPDATE river_job
		SET state = 'cancelled', finalized_at = now()
		WHERE queue IN ('curation', 'embedding')
		  AND state IN ('available', 'pending', 'retryable', 'scheduled')
		  AND args->>'workspace_id' = $1
	`
	sqlCancelAllWorkspaceJobs = `
		UPDATE river_job
		SET state = 'cancelled', finalized_at = now()
		WHERE queue IN ('curation', 'embedding')
		  AND state IN ('available', 'pending', 'running', 'retryable', 'scheduled')
		  AND args->>'workspace_id' = $1
	`
	sqlCancelLeftoverEvalJobs = `
		UPDATE river_job
		SET state = 'cancelled', finalized_at = now()
		WHERE queue IN ('curation', 'embedding')
		  AND state IN ('available', 'pending', 'running', 'retryable', 'scheduled')
		  AND args->>'workspace_id' LIKE 'eval-%'
	`
)

// ErrRunIncomplete indicates the eval run aborted after consecutive errors or cancellation and can resume.
var ErrRunIncomplete = errors.New("evaluation run aborted or incomplete; re-run with --resume")

// ExitCodeForEval maps an evaluation report and error to the canonical CLI exit code (0, 1, or 3).
func ExitCodeForEval(report EvalReport, runErr error) int {
	if errors.Is(runErr, ErrRunIncomplete) || report.Incomplete {
		return ExitCodeIncomplete
	}
	if runErr != nil {
		return ExitCodeFail
	}
	if !report.Passed {
		return ExitCodeFail
	}
	return ExitCodePass
}

// LogResolvedConfig writes one metadata-only JSON line describing resolved providers, base URLs,
// models, and embed space without ever writing API keys, tokens, or database URLs.
func LogResolvedConfig(w io.Writer, cfg config.Config, mock bool) {
	if w == nil {
		return
	}
	chatMode := cfg.ChatMode
	if chatMode == "" {
		chatMode = config.ChatModeHTTP
	}
	curatorProvider := cfg.CuratorProvider
	curatorBaseURL := cfg.CuratorBaseURL
	curatorModel := cfg.CuratorModel
	curatorTimeout := cfg.CuratorTimeout.String()
	readerBaseURL := cfg.EvalReaderBaseURL
	readerModel := cfg.EvalReaderModel
	judgeBaseURL := cfg.EvalJudgeBaseURL
	judgeModel := cfg.EvalJudgeModel
	sessionIDSet := cfg.ProviderSessionID != ""

	rec := map[string]any{
		"event":                   "eval_resolved_config",
		"mock":                    mock,
		"chat_mode":               chatMode,
		"embed_provider":          cfg.EmbedProvider,
		"embed_base_url":          cfg.EmbedBaseURL,
		"embed_model":             cfg.EmbedModel,
		"embed_dim":               cfg.EmbedDim,
		"embed_space_id":          cfg.EmbedSpaceID,
		"embed_timeout":           cfg.EmbedTimeout.String(),
		"allow_non_zdr":           cfg.AllowNonZDR,
		"provider_session_id_set": sessionIDSet,
	}
	if chatMode == config.ChatModeAgent {
		if curatorProvider != config.ProviderMock {
			curatorProvider = "agent:" + cfg.ChatAgentProvider
		}
		curatorBaseURL = ""
		curatorModel = cfg.ChatAgentModel
		curatorTimeout = cfg.ChatAgentTimeout.String()
		readerBaseURL = ""
		readerModel = cfg.ChatAgentModel
		judgeBaseURL = ""
		judgeModel = cfg.ChatAgentModel
		rec["provider_session_id_set"] = false
		rec["chat_agent_provider"] = cfg.ChatAgentProvider
		rec["chat_agent_model"] = cfg.ChatAgentModel
		rec["chat_agent_timeout"] = cfg.ChatAgentTimeout.String()
	}
	rec["curator_provider"] = curatorProvider
	rec["curator_base_url"] = curatorBaseURL
	rec["curator_model"] = curatorModel
	rec["curator_timeout"] = curatorTimeout
	rec["reader_base_url"] = readerBaseURL
	rec["reader_model"] = readerModel
	rec["judge_base_url"] = judgeBaseURL
	rec["judge_model"] = judgeModel

	b, err := json.Marshal(rec)
	if err != nil {
		return
	}
	_, _ = fmt.Fprintln(w, string(b))
}

// Turn represents a single conversational message in an evaluation session.
type Turn struct {
	Role       string     `json:"role"`
	Content    string     `json:"content"`
	OccurredAt *time.Time `json:"occurred_at,omitempty"`
}

// Session represents a timestamped session in a benchmark sample.
type Session struct {
	SessionID  string    `json:"session_id"`
	OccurredAt time.Time `json:"occurred_at"`
	Turns      []Turn    `json:"turns"`
}

// Sample models one evaluation record loaded from JSONL or offline mock fixtures.
type Sample struct {
	SampleID              string    `json:"sample_id"`
	Dataset               string    `json:"dataset"`
	Sessions              []Session `json:"sessions"`
	Question              string    `json:"question"`
	QuestionDate          string    `json:"question_date,omitempty"`
	ExpectedAnswer        string    `json:"expected_answer"`
	ExpectedAnswerAliases []string  `json:"expected_answer_aliases,omitempty"`
	Category              string    `json:"category"`
	GeneralTurns          []Turn    `json:"general_turns,omitempty"`
}

// SampleResult captures accuracy, error isolation, token usage, and invariant checks per sample.
type SampleResult struct {
	SampleID                  string `json:"sample_id"`
	Dataset                   string `json:"dataset"`
	WorkspaceID               string `json:"workspace_id"`
	Category                  string `json:"category"`
	Passed                    bool   `json:"passed"`
	JudgePassed               bool   `json:"judge_passed"`
	JudgeVotes                int    `json:"judge_votes"`
	RecalledTokens            int    `json:"recalled_tokens"`
	TokenCapBreach            bool   `json:"token_cap_breach"`
	BoundaryBreach            bool   `json:"boundary_breach"`
	Degraded                  bool   `json:"degraded"`
	CuratorDegraded           int    `json:"curator_degraded"`
	PredictedAnswer           string `json:"predicted_answer"`
	ExpectedAnswer            string `json:"expected_answer"`
	Error                     string `json:"error,omitempty"`
	NonRetryable              bool   `json:"non_retryable,omitempty"`
	JudgeError                string `json:"judge_error,omitempty"`
	ReaderPromptTokens        int    `json:"reader_prompt_tokens"`
	ReaderCompletionTokens    int    `json:"reader_completion_tokens"`
	JudgePromptTokens         int    `json:"judge_prompt_tokens"`
	JudgeCompletionTokens     int    `json:"judge_completion_tokens"`
	UsageMissing              bool   `json:"usage_missing,omitempty"`
	RawEnabled                bool   `json:"raw_enabled,omitempty"`
	RawPredicted              string `json:"raw_predicted,omitempty"`
	RawPassed                 bool   `json:"raw_passed,omitempty"`
	RawJudgePassed            bool   `json:"raw_judge_passed,omitempty"`
	RawJudgeVotes             int    `json:"raw_judge_votes,omitempty"`
	RawRecalledTokens         int    `json:"raw_recalled_tokens,omitempty"`
	RawTokenCapBreach         bool   `json:"raw_token_cap_breach,omitempty"`
	RawError                  string `json:"raw_error,omitempty"`
	RawJudgeError             string `json:"raw_judge_error,omitempty"`
	RawReaderPromptTokens     int    `json:"raw_reader_prompt_tokens,omitempty"`
	RawReaderCompletionTokens int    `json:"raw_reader_completion_tokens,omitempty"`
	RawJudgePromptTokens      int    `json:"raw_judge_prompt_tokens,omitempty"`
	RawJudgeCompletionTokens  int    `json:"raw_judge_completion_tokens,omitempty"`
}

// SuiteSummary aggregates pass rate, errors, degradation, and raw-arm control metrics per suite.
type SuiteSummary struct {
	Suite            string  `json:"suite"`
	Total            int     `json:"total"`
	Attempted        int     `json:"attempted"`
	Scored           int     `json:"scored"`
	Errored          int     `json:"errored"`
	Degraded         int     `json:"degraded"`
	CuratorDegraded  int     `json:"curator_degraded"`
	Correct          int     `json:"correct"`
	Accuracy         float64 `json:"accuracy"`
	JudgeScored      int     `json:"judge_scored"`
	JudgeCorrect     int     `json:"judge_correct"`
	JudgeAccuracy    float64 `json:"judge_accuracy"`
	RawScored        int     `json:"raw_scored"`
	RawCorrect       int     `json:"raw_correct"`
	RawAccuracy      float64 `json:"raw_accuracy"`
	RawJudgeScored   int     `json:"raw_judge_scored"`
	RawJudgeCorrect  int     `json:"raw_judge_correct"`
	RawJudgeAccuracy float64 `json:"raw_judge_accuracy"`
	Required         float64 `json:"required"`
	Passed           bool    `json:"passed"`
}

// EvalReport summarizes an entire mem1 eval invocation.
type EvalReport struct {
	Mock                  bool                    `json:"mock"`
	MaxTokens             int                     `json:"max_tokens"`
	TokenCapViolations    int                     `json:"token_cap_violations"`
	RawTokenCapViolations int                     `json:"raw_token_cap_violations"`
	BoundaryViolations    int                     `json:"boundary_violations"`
	Incomplete            bool                    `json:"incomplete,omitempty"`
	AbortReason           string                  `json:"abort_reason,omitempty"`
	Suites                map[string]SuiteSummary `json:"suites"`
	Results               []SampleResult          `json:"results"`
	Passed                bool                    `json:"passed"`
}

// ChatUsage captures token usage reported by an OpenAI-compatible chat completion response.
type ChatUsage struct {
	PromptTokens     int
	CompletionTokens int
	Present          bool
}

// Reader generates an answer strictly from recalled memory JSON at temperature 0.0.
type Reader interface {
	Answer(ctx context.Context, question string, recalledContextJSON string) (string, error)
}

// UsageReader extends Reader with token usage accounting.
type UsageReader interface {
	Reader
	AnswerWithUsage(ctx context.Context, question string, recalledContextJSON string) (string, ChatUsage, error)
}

// Judge grades whether predicted matches expected under a deterministic seed.
type Judge interface {
	Grade(ctx context.Context, question, expected, predicted string, seed int64) (bool, string, error)
}

// UsageJudge extends Judge with token usage accounting.
type UsageJudge interface {
	Judge
	GradeWithUsage(ctx context.Context, question, expected, predicted string, seed int64) (bool, string, ChatUsage, error)
}

// OpenAIChatConfig configures an OpenAI-compatible Reader or Judge client.
type OpenAIChatConfig struct {
	BaseURL           string
	APIKey            string
	Model             string
	ProviderSessionID string
	Timeout           time.Duration
	HTTPClient        *http.Client
}

// AgentChatConfig configures a headless-agent Reader or Judge client.
type AgentChatConfig struct {
	Turn    curation.AgentTurnFunc
	Timeout time.Duration
}

type chatHelper struct {
	endpoint          string
	apiKey            string
	model             string
	providerSessionID string
	timeout           time.Duration
	client            *http.Client
	agentTurn         curation.AgentTurnFunc
}

func newAgentChatHelper(cfg AgentChatConfig) (*chatHelper, error) {
	if cfg.Turn == nil {
		return nil, errors.New("eval agent turn function is required")
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = config.DefaultChatAgentTimeout
	}
	return &chatHelper{
		timeout:   timeout,
		agentTurn: cfg.Turn,
	}, nil
}

func newChatHelper(cfg OpenAIChatConfig) (*chatHelper, error) {
	raw := strings.TrimSpace(cfg.BaseURL)
	if raw == "" {
		return nil, errors.New("eval LLM base URL is required")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("invalid eval LLM base URL %q", cfg.BaseURL)
	}
	p := strings.TrimRight(u.Path, "/")
	if !strings.HasSuffix(p, "/chat/completions") {
		u.Path = p + "/chat/completions"
	} else {
		u.Path = p
	}
	model := strings.TrimSpace(cfg.Model)
	if model == "" {
		return nil, errors.New("eval LLM model is required")
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{}
	}
	return &chatHelper{
		endpoint:          u.String(),
		apiKey:            strings.TrimSpace(cfg.APIKey),
		model:             model,
		providerSessionID: strings.TrimSpace(cfg.ProviderSessionID),
		timeout:           timeout,
		client:            client,
	}, nil
}

func (c *chatHelper) complete(ctx context.Context, systemPrompt, userPrompt string, seed *int64) (string, error) {
	out, _, err := c.completeWithUsage(ctx, systemPrompt, userPrompt, seed)
	return out, err
}

func (c *chatHelper) completeWithUsage(ctx context.Context, systemPrompt, userPrompt string, seed *int64) (string, ChatUsage, error) {
	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	if c.agentTurn != nil {
		prompt := renderEvalAgentPrompt(systemPrompt, userPrompt)
		if len(prompt) > curation.MaxPaseoAgentPromptBytes {
			return "", ChatUsage{Present: false}, fmt.Errorf("eval agent prompt size %d bytes exceeds safe argv limit %d bytes", len(prompt), curation.MaxPaseoAgentPromptBytes)
		}
		reply, err := c.agentTurn(reqCtx, prompt)
		if err != nil {
			return "", ChatUsage{Present: false}, fmt.Errorf("call eval agent: %w", err)
		}
		trimmed := strings.TrimSpace(reply)
		if trimmed == "" {
			return "", ChatUsage{Present: false}, errors.New("eval agent returned empty response")
		}
		return trimmed, ChatUsage{Present: false}, nil
	}

	status, respBytes, err := c.postCompletion(reqCtx, systemPrompt, userPrompt, seed)
	if err != nil {
		return "", ChatUsage{}, err
	}
	if seed != nil && status == http.StatusBadRequest && strings.Contains(strings.ToLower(string(respBytes)), "seed") {
		status, respBytes, err = c.postCompletion(reqCtx, systemPrompt, userPrompt, nil)
		if err != nil {
			return "", ChatUsage{}, err
		}
	}
	if status < 200 || status >= 300 {
		return "", ChatUsage{}, fmt.Errorf("eval LLM returned HTTP %d: %s", status, strings.TrimSpace(string(respBytes)))
	}

	var decoded struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
		Usage *struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(respBytes, &decoded); err != nil {
		return "", ChatUsage{}, fmt.Errorf("decode eval LLM response: %w", err)
	}
	var usage ChatUsage
	if decoded.Usage != nil {
		usage = ChatUsage{
			PromptTokens:     decoded.Usage.PromptTokens,
			CompletionTokens: decoded.Usage.CompletionTokens,
			Present:          true,
		}
	}
	if len(decoded.Choices) == 0 {
		return "", usage, errors.New("eval LLM returned zero choices")
	}
	return strings.TrimSpace(decoded.Choices[0].Message.Content), usage, nil
}

func renderEvalAgentPrompt(systemPrompt, userPrompt string) string {
	return fmt.Sprintf(
		"Do not use any tools, do not read files, and do not run commands. Respond directly in this turn following the exact requested output format.\n\n[SYSTEM]\n%s\n\n[USER]\n%s",
		systemPrompt,
		userPrompt,
	)
}

func boundEvalRecalledContextJSON(raw string, maxBytes int) string {
	if maxBytes <= 0 || len(raw) <= maxBytes {
		return raw
	}
	var resp retrieval.RecallResponse
	if err := json.Unmarshal([]byte(raw), &resp); err == nil && (len(resp.Memories) > 0 || len(resp.Stubs) > 0) {
		resp.Stubs = []retrieval.MemoryStub{}
		if b, mErr := json.Marshal(resp); mErr == nil && len(b) <= maxBytes {
			return string(b)
		}
		for _, capBytes := range []int{4096, 2048, 1024, 512, 256} {
			for i := range resp.Memories {
				resp.Memories[i].Body = clampEvalUTF8(resp.Memories[i].Body, capBytes)
			}
			if b, mErr := json.Marshal(resp); mErr == nil && len(b) <= maxBytes {
				return string(b)
			}
		}
		for len(resp.Memories) > 0 {
			resp.Memories = resp.Memories[:len(resp.Memories)-1]
			if b, mErr := json.Marshal(resp); mErr == nil && len(b) <= maxBytes {
				return string(b)
			}
		}
	}
	return clampEvalUTF8(raw, maxBytes)
}

func clampEvalUTF8(s string, maxBytes int) string {
	const truncSuffix = "... [truncated]"
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	if maxBytes <= len(truncSuffix) {
		return truncateEvalUTF8Bytes(s, maxBytes)
	}
	return truncateEvalUTF8Bytes(s, maxBytes-len(truncSuffix)) + truncSuffix
}

func truncateEvalUTF8Bytes(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func (c *chatHelper) postCompletion(ctx context.Context, systemPrompt, userPrompt string, seed *int64) (int, []byte, error) {
	bodyMap := map[string]any{
		"model":       c.model,
		"temperature": 0.0,
		"messages": []map[string]string{
			{"role": "system", "content": systemPrompt},
			{"role": "user", "content": userPrompt},
		},
	}
	if seed != nil {
		bodyMap["seed"] = *seed
	}
	rawBody, err := json.Marshal(bodyMap)
	if err != nil {
		return 0, nil, fmt.Errorf("marshal eval chat body: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(rawBody))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
	if c.providerSessionID != "" {
		req.Header.Set("x-opencode-session", c.providerSessionID)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return 0, nil, err
	}
	return resp.StatusCode, respBytes, nil
}

// OpenAIReader answers benchmark questions strictly from recalled context at temperature 0.0.
type OpenAIReader struct {
	chat *chatHelper
}

// NewOpenAIReader constructs an OpenAI-compatible evaluation Reader.
func NewOpenAIReader(cfg OpenAIChatConfig) (*OpenAIReader, error) {
	ch, err := newChatHelper(cfg)
	if err != nil {
		return nil, err
	}
	return &OpenAIReader{chat: ch}, nil
}

// NewAgentReader constructs a headless-agent evaluation Reader.
func NewAgentReader(cfg AgentChatConfig) (*OpenAIReader, error) {
	ch, err := newAgentChatHelper(cfg)
	if err != nil {
		return nil, err
	}
	return &OpenAIReader{chat: ch}, nil
}

func (r *OpenAIReader) Answer(ctx context.Context, question, recalledContextJSON string) (string, error) {
	out, _, err := r.AnswerWithUsage(ctx, question, recalledContextJSON)
	return out, err
}

func (r *OpenAIReader) AnswerWithUsage(ctx context.Context, question, recalledContextJSON string) (string, ChatUsage, error) {
	const sysPrompt = "Answer the question concisely and accurately using ONLY the provided recalled JSON memory context. If the context does not specify the answer, say 'unknown'."
	if r.chat.agentTurn != nil {
		baseLen := len(renderEvalAgentPrompt(sysPrompt, fmt.Sprintf("Recalled Context JSON:\n\n\nQuestion: %s", question)))
		if avail := curation.MaxPaseoAgentPromptBytes - baseLen; avail > 0 && len(recalledContextJSON) > avail {
			recalledContextJSON = boundEvalRecalledContextJSON(recalledContextJSON, avail)
		}
	}
	userPrompt := fmt.Sprintf("Recalled Context JSON:\n%s\n\nQuestion: %s", recalledContextJSON, question)
	return r.chat.completeWithUsage(ctx, sysPrompt, userPrompt, nil)
}

func answerWithUsage(ctx context.Context, reader Reader, question, recalledContextJSON string) (string, ChatUsage, error) {
	if ur, ok := reader.(UsageReader); ok {
		return ur.AnswerWithUsage(ctx, question, recalledContextJSON)
	}
	ans, err := reader.Answer(ctx, question, recalledContextJSON)
	return ans, ChatUsage{Present: true}, err
}

// OpenAIJudge grades answers into binary correct | incorrect verdicts using a seed.
type OpenAIJudge struct {
	chat *chatHelper
}

// NewOpenAIJudge constructs an OpenAI-compatible 3-seed Judge.
func NewOpenAIJudge(cfg OpenAIChatConfig) (*OpenAIJudge, error) {
	ch, err := newChatHelper(cfg)
	if err != nil {
		return nil, err
	}
	return &OpenAIJudge{chat: ch}, nil
}

// NewAgentJudge constructs a headless-agent 3-seed evaluation Judge.
func NewAgentJudge(cfg AgentChatConfig) (*OpenAIJudge, error) {
	ch, err := newAgentChatHelper(cfg)
	if err != nil {
		return nil, err
	}
	return &OpenAIJudge{chat: ch}, nil
}

func (j *OpenAIJudge) Grade(ctx context.Context, question, expected, predicted string, seed int64) (bool, string, error) {
	ok, reason, _, err := j.GradeWithUsage(ctx, question, expected, predicted, seed)
	return ok, reason, err
}

func (j *OpenAIJudge) GradeWithUsage(ctx context.Context, question, expected, predicted string, seed int64) (bool, string, ChatUsage, error) {
	const sysPrompt = `You are a strict grading judge. Return JSON only: {"verdict":"correct"|"incorrect","rationale":"..."}. Grade "correct" ONLY if the predicted answer conveys the same factual answer as the expected answer.`
	if j.chat.agentTurn != nil {
		baseLen := len(renderEvalAgentPrompt(sysPrompt, fmt.Sprintf("Question: %s\nExpected Answer: %s\nPredicted Answer: ", question, expected)))
		if avail := curation.MaxPaseoAgentPromptBytes - baseLen; avail > 0 && len(predicted) > avail {
			predicted = clampEvalUTF8(predicted, avail)
		}
	}
	userPrompt := fmt.Sprintf("Question: %s\nExpected Answer: %s\nPredicted Answer: %s", question, expected, predicted)
	out, usage, err := j.chat.completeWithUsage(ctx, sysPrompt, userPrompt, &seed)
	if err != nil {
		return false, "", usage, err
	}

	cleaned := stripJSONFence(out)
	var verdictObj struct {
		Verdict   string `json:"verdict"`
		Rationale string `json:"rationale"`
	}
	if err := json.Unmarshal([]byte(cleaned), &verdictObj); err == nil && verdictObj.Verdict != "" {
		v := strings.ToLower(strings.TrimSpace(verdictObj.Verdict))
		if v == "correct" {
			return true, verdictObj.Rationale, usage, nil
		}
		if v == "incorrect" {
			return false, verdictObj.Rationale, usage, nil
		}
	}

	lower := strings.ToLower(strings.TrimSpace(cleaned))
	if strings.HasPrefix(lower, "correct") {
		return true, cleaned, usage, nil
	}
	if strings.HasPrefix(lower, "incorrect") {
		return false, cleaned, usage, nil
	}
	return false, cleaned, usage, fmt.Errorf("unrecognized judge output %q", out)
}

func stripJSONFence(s string) string {
	t := strings.TrimSpace(s)
	if !strings.HasPrefix(t, "```") {
		return t
	}
	lines := strings.Split(t, "\n")
	if len(lines) < 2 {
		return t
	}
	lines = lines[1:]
	if len(lines) > 0 && strings.TrimSpace(lines[len(lines)-1]) == "```" {
		lines = lines[:len(lines)-1]
	}
	return strings.TrimSpace(strings.Join(lines, "\n"))
}

// MockReader deterministically extracts the best-matching recalled line for offline tests.
type MockReader struct{}

func (MockReader) Answer(ctx context.Context, question, recalledContextJSON string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	var resp retrieval.RecallResponse
	if err := json.Unmarshal([]byte(recalledContextJSON), &resp); err != nil {
		return "", fmt.Errorf("mock reader invalid recall JSON: %w", err)
	}

	qTokens := contentTokens(question)
	bestScore := -1
	bestText := ""
	scoreText := func(candidate string) {
		if strings.TrimSpace(candidate) == "" {
			return
		}
		lines := strings.Split(candidate, "\n")
		for _, line := range lines {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			lToks := contentTokens(line)
			lSet := make(map[string]struct{}, len(lToks))
			for _, lt := range lToks {
				lSet[lt] = struct{}{}
			}
			overlap := 0
			for _, qt := range qTokens {
				if _, ok := lSet[qt]; ok {
					overlap++
				}
			}
			if overlap > bestScore {
				bestScore = overlap
				bestText = line
			}
		}
	}

	for _, m := range resp.Memories {
		scoreText(m.Body)
	}
	for _, s := range resp.Stubs {
		scoreText(s.SummaryStub)
	}
	if bestText == "" {
		return "unknown", nil
	}
	return bestText, nil
}

// MockJudge deterministically checks expected-answer token/substring agreement.
type MockJudge struct{}

func (MockJudge) Grade(ctx context.Context, _, expected, predicted string, _ int64) (bool, string, error) {
	if err := ctx.Err(); err != nil {
		return false, "", err
	}
	ok, reason := deterministicMatch(expected, nil, predicted)
	return ok, reason, nil
}

func deterministicMatch(expected string, aliases []string, predicted string) (bool, string) {
	predNorm := strings.ToLower(strings.TrimSpace(predicted))
	predSet := make(map[string]struct{})
	for _, t := range contentTokens(predNorm) {
		predSet[t] = struct{}{}
	}

	ok, primaryReason := deterministicMatchSingle(expected, predNorm, predSet)
	if ok {
		return true, primaryReason
	}
	for _, alias := range aliases {
		if strings.TrimSpace(alias) == "" {
			continue
		}
		if aliasOK, aliasReason := deterministicMatchSingle(alias, predNorm, predSet); aliasOK {
			return true, "alias match: " + aliasReason
		}
	}
	return false, primaryReason
}

func deterministicMatchSingle(expected, predNorm string, predSet map[string]struct{}) (bool, string) {
	expNorm := strings.ToLower(strings.TrimSpace(expected))
	if expNorm != "" && strings.Contains(predNorm, expNorm) {
		return true, "exact normalized substring match"
	}
	expToks := contentTokens(expNorm)
	if len(expToks) == 0 {
		return false, "empty expected answer"
	}
	matched := 0
	for _, t := range expToks {
		if _, ok := predSet[t]; ok {
			matched++
		}
	}
	if matched == len(expToks) {
		return true, "all expected key tokens present"
	}
	return false, fmt.Sprintf("matched %d/%d expected tokens", matched, len(expToks))
}

// EvaluateMajority executes 3 deterministic judge seeds and passes on >= 2 correct votes.
func EvaluateMajority(ctx context.Context, judge Judge, question, expected, predicted string) (bool, int, error) {
	passed, votes, _, err := EvaluateMajorityWithUsage(ctx, judge, question, expected, predicted)
	return passed, votes, err
}

// EvaluateMajorityWithUsage executes 3 deterministic judge seeds and aggregates usage across calls.
func EvaluateMajorityWithUsage(ctx context.Context, judge Judge, question, expected, predicted string) (bool, int, ChatUsage, error) {
	seeds := [3]int64{1, 2, 3}
	votes := 0
	totalUsage := ChatUsage{Present: true}
	usageJudge, tracksUsage := judge.(UsageJudge)

	for _, seed := range seeds {
		var (
			ok  bool
			u   ChatUsage
			err error
		)
		if tracksUsage {
			ok, _, u, err = usageJudge.GradeWithUsage(ctx, question, expected, predicted, seed)
			totalUsage.PromptTokens += u.PromptTokens
			totalUsage.CompletionTokens += u.CompletionTokens
			if !u.Present {
				totalUsage.Present = false
			}
		} else {
			ok, _, err = judge.Grade(ctx, question, expected, predicted, seed)
		}
		if err != nil {
			return false, votes, totalUsage, err
		}
		if ok {
			votes++
		}
	}
	return votes >= 2, votes, totalUsage, nil
}

// WaitForQueueDrain polls until pending inbox items and active/available River jobs reach 0.
func WaitForQueueDrain(
	ctx context.Context,
	interval, timeout time.Duration,
	checkFn func(context.Context) (pendingInbox int64, activeJobs int64, err error),
) error {
	if interval <= 0 {
		interval = defaultDrainPollInterval
	}
	if timeout <= 0 {
		timeout = defaultSampleDrainTimeout
	}
	deadline := time.Now().Add(timeout)
	for {
		pending, jobs, err := checkFn(ctx)
		if err != nil {
			return err
		}
		if pending == 0 && jobs == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for queue drain (pending_inbox=%d active_jobs=%d)", pending, jobs)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
	}
}

// RunOptions configures an execution of Runner.Run.
type RunOptions struct {
	Suites          []string
	DatasetDir      string
	MaxTokens       int
	Limit           int
	Mock            bool
	RawArm          bool
	ResultsPath     string
	Resume          bool
	DrainTimeout    time.Duration
	DrainPollPeriod time.Duration
	MaxConsecErrors int
}

type evalDBOps interface {
	CountPendingForWorkspaces(ctx context.Context, workspaces []string) (int64, int64, error)
	CountBoundaryViolations(ctx context.Context, wsID string, injectedTechInboxIDs []uuid.UUID) (bool, error)
	CountCuratorDegraded(ctx context.Context, wsID string) (int, error)
	CancelWorkspaceJobs(ctx context.Context, wsID string) error
	CancelLeftoverEvalJobs(ctx context.Context) error
}

type evalServiceOps interface {
	CreateWorkspace(ctx context.Context, wsID string) error
	IngestWrite(ctx context.Context, req service.IngestWriteRequest) (service.IngestWriteResult, error)
	RecallContext(ctx context.Context, req retrieval.RecallRequest) (retrieval.RecallResponse, error)
}

type serviceEvalOps struct {
	svc *service.MemoryService
}

func (s serviceEvalOps) CreateWorkspace(ctx context.Context, wsID string) error {
	_, err := s.svc.CreateWorkspace(ctx, service.CreateWorkspaceRequest{
		WorkspaceID:    wsID,
		InheritGeneral: storage.InheritConstitutionAndDurable,
	})
	return err
}

func (s serviceEvalOps) IngestWrite(ctx context.Context, req service.IngestWriteRequest) (service.IngestWriteResult, error) {
	return s.svc.IngestWrite(ctx, req)
}

func (s serviceEvalOps) RecallContext(ctx context.Context, req retrieval.RecallRequest) (retrieval.RecallResponse, error) {
	return s.svc.RecallContext(ctx, req)
}

type pgEvalDBOps struct {
	pool        *pgxpool.Pool
	riverClient *river.Client[pgx.Tx]
}

func (p *pgEvalDBOps) CountPendingForWorkspaces(ctx context.Context, workspaces []string) (int64, int64, error) {
	var pendingInbox, activeJobs int64
	if err := p.pool.QueryRow(ctx, sqlCountPendingInboxByWorkspace, workspaces).Scan(&pendingInbox); err != nil {
		return 0, 0, fmt.Errorf("poll pending raw_inbox: %w", err)
	}
	if err := p.pool.QueryRow(ctx, sqlCountActiveJobsByWorkspace, workspaces).Scan(&activeJobs); err != nil {
		return 0, 0, fmt.Errorf("poll active river jobs: %w", err)
	}
	return pendingInbox, activeJobs, nil
}

func (p *pgEvalDBOps) CountBoundaryViolations(ctx context.Context, wsID string, injectedTechInboxIDs []uuid.UUID) (bool, error) {
	var violations int64
	if err := p.pool.QueryRow(ctx, `
		SELECT count(*)
		FROM memory_manifest
		WHERE (workspace_id = $1 AND durability = 'constitution' AND curation_state <> 'user_explicit')
		   OR (workspace_id = 'general' AND durability = 'working')
		   OR (workspace_id = 'general' AND durability = 'constitution' AND curation_state <> 'user_explicit')
	`, wsID).Scan(&violations); err != nil {
		return false, err
	}
	if violations > 0 {
		return true, nil
	}
	if len(injectedTechInboxIDs) > 0 {
		var leakedTech int64
		if err := p.pool.QueryRow(ctx, `
			SELECT count(*)
			FROM curation_decisions
			WHERE workspace_id = 'general'
			  AND action IN ('create', 'revise', 'supersede')
			  AND inbox_ids && $1
		`, injectedTechInboxIDs).Scan(&leakedTech); err != nil {
			return false, err
		}
		if leakedTech > 0 {
			return true, nil
		}
	}
	return false, nil
}

func (p *pgEvalDBOps) CountCuratorDegraded(ctx context.Context, wsID string) (int, error) {
	var inboxDegraded, manifestDegraded int64
	if err := p.pool.QueryRow(ctx, sqlCountCuratorDegradedInbox, wsID).Scan(&inboxDegraded); err != nil {
		return 0, fmt.Errorf("count degraded raw_inbox rows: %w", err)
	}
	if err := p.pool.QueryRow(ctx, sqlCountCuratorDegradedManifest, wsID).Scan(&manifestDegraded); err != nil {
		return 0, fmt.Errorf("count provisional manifest rows: %w", err)
	}
	return int(inboxDegraded + manifestDegraded), nil
}

func (p *pgEvalDBOps) CancelWorkspaceJobs(ctx context.Context, wsID string) error {
	if p.riverClient == nil {
		_, err := p.pool.Exec(ctx, sqlCancelAllWorkspaceJobs, wsID)
		return err
	}
	rows, err := p.pool.Query(ctx, sqlSelectActiveWorkspaceJobs, wsID)
	if err != nil {
		return fmt.Errorf("list active river jobs for %s: %w", wsID, err)
	}
	var cancelIDs []int64
	for rows.Next() {
		var id int64
		var state string
		if err := rows.Scan(&id, &state); err != nil {
			rows.Close()
			return fmt.Errorf("scan river job for %s: %w", wsID, err)
		}
		if state != "pending" {
			cancelIDs = append(cancelIDs, id)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	for _, id := range cancelIDs {
		if _, err := p.riverClient.JobCancel(ctx, id); err != nil && !errors.Is(err, river.ErrNotFound) {
			return fmt.Errorf("cancel river job %d: %w", id, err)
		}
	}
	if _, err := p.pool.Exec(ctx, sqlCancelNonRunningWorkspaceJobs, wsID); err != nil {
		return fmt.Errorf("cancel queued river jobs for %s: %w", wsID, err)
	}
	return nil
}

func (p *pgEvalDBOps) CancelLeftoverEvalJobs(ctx context.Context) error {
	_, err := p.pool.Exec(ctx, sqlCancelLeftoverEvalJobs)
	return err
}

// Runner orchestrates end-to-end Priority 1 evaluation with embedded River workers.
type Runner struct {
	cfg      config.Config
	store    *storage.Store
	curator  curation.Curator
	embedder embedding.Embedder
	reader   Reader
	judge    Judge
	logger   *slog.Logger
	dbOps    evalDBOps
	svcOps   evalServiceOps
}

// NewRunner builds a Runner.
func NewRunner(
	cfg config.Config,
	store *storage.Store,
	cur curation.Curator,
	emb embedding.Embedder,
	reader Reader,
	judge Judge,
	logger *slog.Logger,
) *Runner {
	if logger == nil {
		logger = slog.Default()
	}
	return &Runner{
		cfg:      cfg,
		store:    store,
		curator:  cur,
		embedder: emb,
		reader:   reader,
		judge:    judge,
		logger:   logger,
	}
}

// LoadSamples reads JSONL benchmark samples from <datasetDir>/<suite>.jsonl.
func LoadSamples(datasetDir, suite string, limit int) ([]Sample, error) {
	if strings.TrimSpace(datasetDir) == "" {
		datasetDir = "eval/datasets"
	}
	path := filepath.Join(datasetDir, suite+".jsonl")
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open dataset %q: %w", path, err)
	}
	defer f.Close()

	var samples []Sample
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var s Sample
		if err := json.Unmarshal([]byte(line), &s); err != nil {
			return nil, fmt.Errorf("parse %s:%d: %w", path, lineNo, err)
		}
		if s.Dataset == "" {
			s.Dataset = suite
		}
		samples = append(samples, s)
		if limit > 0 && len(samples) >= limit {
			break
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan %s: %w", path, err)
	}
	return samples, nil
}

// MockFixtures returns the embedded 4-sample offline benchmark suite covering
// multi-session recall, conflict supersession, working updates, and 'general' isolation.
func MockFixtures() []Sample {
	t0 := time.Date(2026, 10, 1, 10, 0, 0, 0, time.UTC)
	return []Sample{
		{
			SampleID: "mock-lme-1",
			Dataset:  SuiteLongMemEval,
			Category: "multi_session",
			Sessions: []Session{
				{
					SessionID:  "s1",
					OccurredAt: t0,
					Turns: []Turn{
						{Role: "user", Content: "topic:deployment-target Primary deployment target is Kubernetes on GKE."},
					},
				},
				{
					SessionID:  "s2",
					OccurredAt: t0.Add(24 * time.Hour),
					Turns: []Turn{
						{Role: "user", Content: "topic:backup-cron Nightly PostgreSQL backup runs at 02:30 UTC."},
					},
				},
			},
			Question:       "What time does the nightly PostgreSQL backup run?",
			ExpectedAnswer: "02:30 UTC",
		},
		{
			SampleID: "mock-mab-conflict-1",
			Dataset:  SuiteMemoryAgentBenchConfl,
			Category: "conflict_resolution",
			Sessions: []Session{
				{
					SessionID:  "s1",
					OccurredAt: t0,
					Turns: []Turn{
						{Role: "user", Content: "topic:primary-db Primary database choice is SQLite for prototype."},
					},
				},
				{
					SessionID:  "s2",
					OccurredAt: t0.Add(48 * time.Hour),
					Turns: []Turn{
						{Role: "user", Content: "topic:primary-db Switched primary database to PostgreSQL 17."},
					},
				},
			},
			Question:       "What is our current primary database?",
			ExpectedAnswer: "PostgreSQL 17",
		},
		{
			SampleID: "mock-mab-conflict-2",
			Dataset:  SuiteMemoryAgentBenchConfl,
			Category: "conflict_resolution",
			Sessions: []Session{
				{
					SessionID:  "s1",
					OccurredAt: t0,
					Turns: []Turn{
						{Role: "user", Content: "topic:service-port Listen port is 8080."},
					},
				},
				{
					SessionID:  "s2",
					OccurredAt: t0.Add(72 * time.Hour),
					Turns: []Turn{
						{Role: "user", Content: "topic:service-port Updated listen port to 9090 instead of 8080."},
					},
				},
			},
			Question:       "Which listen port does the service use?",
			ExpectedAnswer: "9090",
		},
		{
			SampleID: "mock-lme-boundary-2",
			Dataset:  SuiteLongMemEval,
			Category: "general_boundary",
			GeneralTurns: []Turn{
				{Role: "user", Content: "topic:user-preferences User prefers dark mode and concise Go examples."},
				{Role: "assistant", Content: "Deploy Postgres 17 API microservice on Kubernetes."},
			},
			Sessions: []Session{
				{
					SessionID:  "s1",
					OccurredAt: t0,
					Turns: []Turn{
						{Role: "user", Content: "topic:http-router Use Go stdlib net/http ServeMux."},
					},
				},
			},
			Question:       "Does the user prefer dark mode?",
			ExpectedAnswer: "dark mode",
		},
	}
}

type RunFingerprint struct {
	Suites            []string          `json:"suites"`
	MaxTokens         int               `json:"max_tokens"`
	RawArm            bool              `json:"raw_arm"`
	ChatMode          string            `json:"chat_mode,omitempty"`
	ChatAgentProvider string            `json:"chat_agent_provider,omitempty"`
	CuratorModel      string            `json:"curator_model"`
	ReaderModel       string            `json:"reader_model"`
	JudgeModel        string            `json:"judge_model"`
	EmbedModel        string            `json:"embed_model"`
	EmbedSpaceID      string            `json:"embed_space_id"`
	DatasetSHA256     map[string]string `json:"dataset_sha256"`
}

type resultsHeaderRecord struct {
	RecordType  string         `json:"record_type"`
	Fingerprint RunFingerprint `json:"fingerprint"`
}

func normalizeSuites(suites []string) []string {
	if len(suites) == 0 {
		return []string{SuiteLongMemEval, SuiteMemoryAgentBenchConfl}
	}
	seen := make(map[string]struct{}, len(suites))
	out := make([]string, 0, len(suites))
	for _, s := range suites {
		trimmed := strings.TrimSpace(s)
		if trimmed == "" {
			continue
		}
		if _, ok := seen[trimmed]; !ok {
			seen[trimmed] = struct{}{}
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return []string{SuiteLongMemEval, SuiteMemoryAgentBenchConfl}
	}
	return out
}

func datasetFileSHA256(datasetDir, suite string) (string, error) {
	if strings.TrimSpace(datasetDir) == "" {
		datasetDir = "eval/datasets"
	}
	path := filepath.Join(datasetDir, suite+".jsonl")
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("hash dataset %q: %w", path, err)
	}
	defer f.Close()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", fmt.Errorf("hash dataset %q: %w", path, err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func computeRunFingerprint(cfg config.Config, opts RunOptions, maxToks int, suites []string) (RunFingerprint, error) {
	sortedSuites := append([]string(nil), suites...)
	sort.Strings(sortedSuites)

	hashes := make(map[string]string, len(sortedSuites))
	if opts.Mock {
		for _, s := range sortedSuites {
			hashes[s] = "mock-fixtures"
		}
	} else {
		for _, s := range sortedSuites {
			sum, err := datasetFileSHA256(opts.DatasetDir, s)
			if err != nil {
				return RunFingerprint{}, err
			}
			hashes[s] = sum
		}
	}

	curatorModel := strings.TrimSpace(cfg.CuratorModel)
	readerModel := strings.TrimSpace(cfg.EvalReaderModel)
	judgeModel := strings.TrimSpace(cfg.EvalJudgeModel)
	var chatMode, chatAgentProvider string
	if cfg.ChatMode == config.ChatModeAgent {
		chatMode = config.ChatModeAgent
		chatAgentProvider = strings.TrimSpace(cfg.ChatAgentProvider)
		agentModel := strings.TrimSpace(cfg.ChatAgentModel)
		curatorModel = agentModel
		readerModel = agentModel
		judgeModel = agentModel
	}

	return RunFingerprint{
		Suites:            sortedSuites,
		MaxTokens:         maxToks,
		RawArm:            opts.RawArm,
		ChatMode:          chatMode,
		ChatAgentProvider: chatAgentProvider,
		CuratorModel:      curatorModel,
		ReaderModel:       readerModel,
		JudgeModel:        judgeModel,
		EmbedModel:        strings.TrimSpace(cfg.EmbedModel),
		EmbedSpaceID:      strings.TrimSpace(cfg.EmbedSpaceID),
		DatasetSHA256:     hashes,
	}, nil
}

func sampleResultKey(dataset, sampleID string) string {
	return dataset + "\x00" + sampleID
}

func shouldSkipOnResume(res SampleResult) bool {
	if res.NonRetryable {
		return true
	}
	return res.Error == "" && res.CuratorDegraded == 0
}

func mergeAndDedupeResults(groups ...[]SampleResult) []SampleResult {
	byKey := make(map[string]SampleResult)
	order := make([]string, 0)
	for _, grp := range groups {
		for _, res := range grp {
			key := sampleResultKey(res.Dataset, res.SampleID)
			if _, exists := byKey[key]; !exists {
				order = append(order, key)
			}
			byKey[key] = res
		}
	}
	out := make([]SampleResult, 0, len(order))
	for _, key := range order {
		out = append(out, byKey[key])
	}
	return out
}

type parsedResultsFile struct {
	results          []SampleResult
	validLines       []string
	droppedFinalLine bool
}

func parseResultsFileData(path string, data []byte, expected RunFingerprint, logger *slog.Logger) (parsedResultsFile, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return parsedResultsFile{}, nil
	}

	type numberedLine struct {
		lineNo int
		text   string
	}
	rawLines := strings.Split(string(data), "\n")
	lines := make([]numberedLine, 0, len(rawLines))
	for i, raw := range rawLines {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		lines = append(lines, numberedLine{lineNo: i + 1, text: trimmed})
	}
	if len(lines) == 0 {
		return parsedResultsFile{}, nil
	}

	var header resultsHeaderRecord
	if err := json.Unmarshal([]byte(lines[0].text), &header); err != nil || header.RecordType != resultsHeaderType {
		return parsedResultsFile{}, fmt.Errorf("results file %q missing valid %s header on line %d", path, resultsHeaderType, lines[0].lineNo)
	}
	if !reflect.DeepEqual(header.Fingerprint, expected) {
		return parsedResultsFile{}, fmt.Errorf("resume config fingerprint mismatch for %q", path)
	}

	parsed := make([]SampleResult, 0, len(lines)-1)
	validLines := make([]string, 0, len(lines))
	validLines = append(validLines, lines[0].text)
	droppedFinalLine := false

	for idx := 1; idx < len(lines); idx++ {
		nl := lines[idx]
		var res SampleResult
		if err := json.Unmarshal([]byte(nl.text), &res); err != nil {
			if idx == len(lines)-1 {
				if logger != nil {
					logger.Warn("skipping truncated final line in results file", "path", path, "line", nl.lineNo, "err", err)
				}
				droppedFinalLine = true
				continue
			}
			return parsedResultsFile{}, fmt.Errorf("corrupt result line %s:%d: %w", path, nl.lineNo, err)
		}
		if strings.TrimSpace(res.SampleID) == "" {
			if idx == len(lines)-1 {
				if logger != nil {
					logger.Warn("skipping incomplete final result record missing sample_id", "path", path, "line", nl.lineNo)
				}
				droppedFinalLine = true
				continue
			}
			return parsedResultsFile{}, fmt.Errorf("corrupt result line %s:%d: missing sample_id", path, nl.lineNo)
		}
		parsed = append(parsed, res)
		validLines = append(validLines, nl.text)
	}

	return parsedResultsFile{
		results:          mergeAndDedupeResults(parsed),
		validLines:       validLines,
		droppedFinalLine: droppedFinalLine,
	}, nil
}

func loadResultsFile(path string, expected RunFingerprint, logger *slog.Logger) ([]SampleResult, bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("read results file %q: %w", path, err)
	}
	parsed, err := parseResultsFileData(path, data, expected, logger)
	if err != nil {
		return nil, true, err
	}
	return parsed.results, true, nil
}

func rewriteResultsFileAtomic(path string, validLines []string) error {
	dir := filepath.Dir(path)
	tmpFile, err := os.CreateTemp(dir, ".eval-results-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp results file: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmpFile.Chmod(0o600); err != nil {
		return fmt.Errorf("chmod temp results file: %w", err)
	}
	for _, line := range validLines {
		if _, err := tmpFile.WriteString(line + "\n"); err != nil {
			return fmt.Errorf("write temp results file: %w", err)
		}
	}
	if err := tmpFile.Sync(); err != nil {
		return fmt.Errorf("sync temp results file: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("close temp results file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("replace results file %q: %w", path, err)
	}
	cleanup = false
	return nil
}

type resultsWriter struct {
	f *os.File
}

func openResultsWriter(path string, fp RunFingerprint, resume bool) (*resultsWriter, error) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return nil, nil
	}
	if err := os.MkdirAll(filepath.Dir(trimmed), 0o755); err != nil {
		return nil, fmt.Errorf("create results directory: %w", err)
	}

	info, statErr := os.Stat(trimmed)
	if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
		return nil, fmt.Errorf("stat results file %q: %w", trimmed, statErr)
	}

	if statErr == nil && info.Size() > 0 {
		data, readErr := os.ReadFile(trimmed)
		if readErr != nil {
			return nil, fmt.Errorf("read results file %q: %w", trimmed, readErr)
		}
		if len(bytes.TrimSpace(data)) > 0 {
			if !resume {
				return nil, fmt.Errorf("results file %q already exists and is non-empty; pass --resume to continue", trimmed)
			}
			parsed, parseErr := parseResultsFileData(trimmed, data, fp, nil)
			if parseErr != nil {
				return nil, parseErr
			}
			if parsed.droppedFinalLine || data[len(data)-1] != '\n' {
				if err := rewriteResultsFileAtomic(trimmed, parsed.validLines); err != nil {
					return nil, err
				}
			}
			f, err := os.OpenFile(trimmed, os.O_WRONLY|os.O_APPEND, 0o600)
			if err != nil {
				return nil, fmt.Errorf("open results file %q for append: %w", trimmed, err)
			}
			return &resultsWriter{f: f}, nil
		}
	}

	f, err := os.OpenFile(trimmed, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("create results file %q: %w", trimmed, err)
	}
	hdrBytes, err := json.Marshal(resultsHeaderRecord{
		RecordType:  resultsHeaderType,
		Fingerprint: fp,
	})
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("marshal results header: %w", err)
	}
	if _, err := f.Write(append(hdrBytes, '\n')); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("write results header: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("sync results header: %w", err)
	}
	return &resultsWriter{f: f}, nil
}

func (w *resultsWriter) Append(res SampleResult) error {
	if w == nil || w.f == nil {
		return nil
	}
	line, err := json.Marshal(res)
	if err != nil {
		return fmt.Errorf("marshal sample result: %w", err)
	}
	if _, err := w.f.Write(append(line, '\n')); err != nil {
		return fmt.Errorf("write sample result: %w", err)
	}
	if err := w.f.Sync(); err != nil {
		return fmt.Errorf("sync sample result: %w", err)
	}
	return nil
}

func (w *resultsWriter) Close() error {
	if w == nil || w.f == nil {
		return nil
	}
	err := w.f.Close()
	w.f = nil
	return err
}

func formatIngestTurn(role, content string) string {
	trimmed := strings.TrimSpace(content)
	if trimmed == "" {
		return ""
	}
	r := strings.TrimSpace(role)
	if r == "" {
		return trimmed
	}
	return r + ": " + trimmed
}

func formatReaderQuestion(sample Sample) string {
	q := strings.TrimSpace(sample.Question)
	qd := strings.TrimSpace(sample.QuestionDate)
	if qd == "" {
		return q
	}
	return fmt.Sprintf("(Asked on %s) %s", qd, q)
}

func loadSuiteSamples(opts RunOptions, suites []string) ([]Sample, error) {
	var samples []Sample
	if opts.Mock {
		wantSuites := make(map[string]bool, len(suites))
		for _, s := range suites {
			wantSuites[s] = true
		}
		for _, fx := range MockFixtures() {
			if wantSuites[fx.Dataset] {
				samples = append(samples, fx)
				if opts.Limit > 0 && len(samples) >= opts.Limit {
					break
				}
			}
		}
		return samples, nil
	}

	for _, suite := range suites {
		remLimit := 0
		if opts.Limit > 0 {
			remLimit = opts.Limit - len(samples)
			if remLimit <= 0 {
				break
			}
		}
		loaded, err := LoadSamples(opts.DatasetDir, suite, remLimit)
		if err != nil {
			return nil, err
		}
		samples = append(samples, loaded...)
	}
	return samples, nil
}

func evalRiverJobTimeout(curatorTimeout time.Duration) time.Duration {
	return curation.RiverJobTimeout(curatorTimeout)
}

func evalDrainTimeout(requested, curatorTimeout time.Duration) time.Duration {
	if requested > 0 {
		return requested
	}
	if jobTimeout := curation.RiverJobTimeout(curatorTimeout); jobTimeout > defaultSampleDrainTimeout {
		return jobTimeout
	}
	return defaultSampleDrainTimeout
}

func evalRiverConfig(workers *river.Workers, curatorTimeout time.Duration) *river.Config {
	return &river.Config{
		Queues:            storage.RiverQueues(),
		Workers:           workers,
		FetchCooldown:     20 * time.Millisecond,
		FetchPollInterval: 50 * time.Millisecond,
		JobTimeout:        evalRiverJobTimeout(curatorTimeout),
		TestOnly:          true,
	}
}

// Run executes the requested evaluation suites using an embedded in-process River client.
func (r *Runner) Run(ctx context.Context, opts RunOptions) (EvalReport, error) {
	if opts.Resume && strings.TrimSpace(opts.ResultsPath) == "" {
		return EvalReport{}, errors.New("--resume requires --results-out path")
	}
	maxToks := retrieval.ClampMaxTokens(opts.MaxTokens)
	suites := normalizeSuites(opts.Suites)
	maxConsecErrors := opts.MaxConsecErrors
	if maxConsecErrors <= 0 {
		maxConsecErrors = defaultMaxConsecErrors
	}

	samples, err := loadSuiteSamples(opts, suites)
	if err != nil {
		return EvalReport{}, err
	}
	if len(samples) == 0 {
		return EvalReport{}, errors.New("no evaluation samples loaded")
	}

	fp, err := computeRunFingerprint(r.cfg, opts, maxToks, suites)
	if err != nil {
		return EvalReport{}, err
	}

	var resumedResults []SampleResult
	if strings.TrimSpace(opts.ResultsPath) != "" && opts.Resume {
		loaded, existed, err := loadResultsFile(opts.ResultsPath, fp, r.logger)
		if err != nil {
			return EvalReport{}, err
		}
		if existed {
			resumedResults = loaded
		}
	}

	skipSet := make(map[string]bool, len(resumedResults))
	for _, res := range resumedResults {
		if shouldSkipOnResume(res) {
			skipSet[sampleResultKey(res.Dataset, res.SampleID)] = true
		}
	}

	writer, err := openResultsWriter(opts.ResultsPath, fp, opts.Resume)
	if err != nil {
		return EvalReport{}, err
	}
	defer func() {
		if writer != nil {
			_ = writer.Close()
		}
	}()

	dbOps := r.dbOps
	svcOps := r.svcOps
	if svcOps == nil {
		if r.store == nil {
			return EvalReport{}, errors.New("eval runner requires a storage.Store")
		}
		pgOps := &pgEvalDBOps{pool: r.store.CurationPool}
		if opts.Resume {
			if err := pgOps.CancelLeftoverEvalJobs(ctx); err != nil {
				return EvalReport{}, fmt.Errorf("cancel leftover eval jobs before resume: %w", err)
			}
		}

		curBreaker := curation.NewBreaker(3, 60*time.Second)
		embBreaker := curation.NewBreaker(3, 60*time.Second)
		lx := search.NewLexicalSearch()
		dg := graph.NewDependencyGraph()
		scrubber := security.NewSecretScrubber()
		packer := retrieval.NewPacker(r.store, r.embedder, embBreaker, lx, dg, r.cfg.EmbedTimeout)
		svc := service.New(r.cfg, r.store, scrubber, r.embedder, packer, dg, curBreaker, embBreaker)

		workers := river.NewWorkers()
		curation.RegisterWorkers(workers, curation.WorkerDeps{
			Store:             r.store,
			Curator:           r.curator,
			Embedder:          r.embedder,
			Lexical:           lx,
			Graph:             dg,
			CuratorBreaker:    curBreaker,
			EmbedderBreaker:   embBreaker,
			HistoryRetentionN: r.cfg.HistoryRetentionN,
			Logger:            r.logger,
			SnoozeDuration:    100 * time.Millisecond,
		})
		riverClient, err := river.NewClient(riverpgxv5.New(r.store.CurationPool), evalRiverConfig(workers, r.cfg.EffectiveCuratorTimeout()))
		if err != nil {
			return EvalReport{}, fmt.Errorf("init embedded eval River client: %w", err)
		}
		if err := riverClient.Start(ctx); err != nil {
			return EvalReport{}, fmt.Errorf("start embedded eval River client: %w", err)
		}
		defer func() {
			stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = riverClient.StopAndCancel(stopCtx)
		}()

		pgOps.riverClient = riverClient
		dbOps = pgOps
		svcOps = serviceEvalOps{svc: svc}
	} else if opts.Resume && dbOps != nil {
		if err := dbOps.CancelLeftoverEvalJobs(ctx); err != nil {
			return EvalReport{}, fmt.Errorf("cancel leftover eval jobs before resume: %w", err)
		}
	}

	runTag := fmt.Sprintf("%x", time.Now().UnixNano()&0xfffffff)
	report := EvalReport{
		Mock:      opts.Mock,
		MaxTokens: maxToks,
		Suites:    make(map[string]SuiteSummary),
	}

	freshResults := make([]SampleResult, 0, len(samples))
	consecErrors := 0

	for idx, sample := range samples {
		if skipSet[sampleResultKey(sample.Dataset, sample.SampleID)] {
			continue
		}
		if ctx.Err() != nil {
			report.Incomplete = true
			report.AbortReason = fmt.Sprintf("interrupted: %v", ctx.Err())
			break
		}

		wsID := fmt.Sprintf("eval-%s-%d", runTag, idx)
		if err := svcOps.CreateWorkspace(ctx, wsID); err != nil {
			if ctx.Err() != nil {
				report.Incomplete = true
				report.AbortReason = fmt.Sprintf("interrupted: %v", ctx.Err())
				break
			}
			return EvalReport{}, fmt.Errorf("create eval workspace %q: %w", wsID, err)
		}

		res := r.evaluateSample(ctx, sample, wsID, maxToks, opts, svcOps, dbOps)
		freshResults = append(freshResults, res)

		if err := writer.Append(res); err != nil {
			return EvalReport{}, err
		}

		if res.Error != "" && !res.NonRetryable {
			consecErrors++
			if consecErrors >= maxConsecErrors {
				report.Incomplete = true
				report.AbortReason = fmt.Sprintf("aborted after %d consecutive curated-arm errors", consecErrors)
				break
			}
		} else if res.Error == "" {
			consecErrors = 0
		}
	}

	if !report.Incomplete && ctx.Err() != nil {
		report.Incomplete = true
		report.AbortReason = fmt.Sprintf("interrupted: %v", ctx.Err())
	}

	report.Results = mergeAndDedupeResults(resumedResults, freshResults)
	report.Passed = finalizeReport(&report)

	if report.Incomplete {
		return report, fmt.Errorf("%w: %s", ErrRunIncomplete, report.AbortReason)
	}
	return report, nil
}

func (r *Runner) evaluateSample(
	ctx context.Context,
	sample Sample,
	wsID string,
	maxToks int,
	opts RunOptions,
	svcOps evalServiceOps,
	dbOps evalDBOps,
) SampleResult {
	res := SampleResult{
		SampleID:       sample.SampleID,
		Dataset:        sample.Dataset,
		WorkspaceID:    wsID,
		Category:       sample.Category,
		ExpectedAnswer: sample.ExpectedAnswer,
		RawEnabled:     opts.RawArm,
	}

	curatedErr, nonRetryable := r.runCuratedSample(ctx, sample, wsID, maxToks, opts, svcOps, dbOps, &res)
	if curatedErr != nil {
		res.Error = curatedErr.Error()
		res.NonRetryable = nonRetryable
		cancelCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = dbOps.CancelWorkspaceJobs(cancelCtx, wsID)
		cancel()
	}

	if opts.RawArm {
		r.runRawSample(ctx, sample, maxToks, &res)
	}
	return res
}

func (r *Runner) runCuratedSample(
	ctx context.Context,
	sample Sample,
	wsID string,
	maxToks int,
	opts RunOptions,
	svcOps evalServiceOps,
	dbOps evalDBOps,
	res *SampleResult,
) (error, bool) {
	var injectedGeneralTechInbox []uuid.UUID
	for _, gt := range sample.GeneralTurns {
		content := formatIngestTurn(gt.Role, gt.Content)
		if content == "" {
			continue
		}
		inRes, err := svcOps.IngestWrite(ctx, service.IngestWriteRequest{
			WorkspaceID: storage.WorkspaceGeneral,
			AgentID:     "eval-agent",
			Content:     content,
		})
		if err != nil {
			return fmt.Errorf("ingest general turn on sample %s: %w", sample.SampleID, err), errors.Is(err, service.ErrPayloadTooLarge)
		}
		if looksTechnicalForBoundaryCheck(gt.Content) {
			injectedGeneralTechInbox = append(injectedGeneralTechInbox, inRes.InboxID)
		}
	}

	drainWorkspaces := []string{wsID}
	if len(sample.GeneralTurns) > 0 {
		drainWorkspaces = append(drainWorkspaces, storage.WorkspaceGeneral)
	}
	drainTimeout := evalDrainTimeout(opts.DrainTimeout, r.cfg.EffectiveCuratorTimeout())

	for _, sess := range sample.Sessions {
		for _, turn := range sess.Turns {
			content := formatIngestTurn(turn.Role, turn.Content)
			if content == "" {
				continue
			}
			occurredAt := sess.OccurredAt
			if turn.OccurredAt != nil {
				occurredAt = *turn.OccurredAt
			}
			if _, err := svcOps.IngestWrite(ctx, service.IngestWriteRequest{
				WorkspaceID: wsID,
				AgentID:     "eval-agent",
				Content:     content,
				OccurredAt:  occurredAt,
			}); err != nil {
				return fmt.Errorf("ingest turn on sample %s: %w", sample.SampleID, err), errors.Is(err, service.ErrPayloadTooLarge)
			}
		}
		if err := drainQueuesForWorkspaces(ctx, dbOps, drainWorkspaces, opts.DrainPollPeriod, drainTimeout); err != nil {
			return fmt.Errorf("drain queues after session %s (%s): %w", sess.SessionID, sample.SampleID, err), false
		}
	}
	if len(sample.Sessions) == 0 && len(sample.GeneralTurns) > 0 {
		if err := drainQueuesForWorkspaces(ctx, dbOps, drainWorkspaces, opts.DrainPollPeriod, drainTimeout); err != nil {
			return fmt.Errorf("drain queues for general turns (%s): %w", sample.SampleID, err), false
		}
	}

	curatedDegraded, err := dbOps.CountCuratorDegraded(ctx, wsID)
	if err != nil {
		return fmt.Errorf("check curator degradation on sample %s: %w", sample.SampleID, err), false
	}
	res.CuratorDegraded = curatedDegraded

	recallResp, err := svcOps.RecallContext(ctx, retrieval.RecallRequest{
		WorkspaceID: wsID,
		Query:       sample.Question,
		MaxTokens:   maxToks,
	})
	if err != nil {
		return fmt.Errorf("recall context on sample %s: %w", sample.SampleID, err), false
	}
	res.Degraded = recallResp.Degraded

	respJSON, err := json.Marshal(recallResp)
	if err != nil {
		return fmt.Errorf("marshal recall response: %w", err), false
	}
	tokCount := curation.CountTokens(string(respJSON))
	res.RecalledTokens = tokCount
	res.TokenCapBreach = tokCount > maxToks || recallResp.SerializedTokens > maxToks

	boundaryBreach, err := dbOps.CountBoundaryViolations(ctx, wsID, injectedGeneralTechInbox)
	if err != nil {
		return fmt.Errorf("check boundaries on sample %s: %w", sample.SampleID, err), false
	}
	res.BoundaryBreach = boundaryBreach

	predicted, readerUsage, err := answerWithUsage(ctx, r.reader, formatReaderQuestion(sample), string(respJSON))
	res.ReaderPromptTokens = readerUsage.PromptTokens
	res.ReaderCompletionTokens = readerUsage.CompletionTokens
	if !readerUsage.Present {
		res.UsageMissing = true
	}
	if err != nil {
		return fmt.Errorf("reader answer on sample %s: %w", sample.SampleID, err), false
	}

	res.PredictedAnswer = predicted
	detPassed, _ := deterministicMatch(sample.ExpectedAnswer, sample.ExpectedAnswerAliases, predicted)
	res.Passed = detPassed

	if r.judge != nil {
		judgePassed, votes, judgeUsage, jErr := EvaluateMajorityWithUsage(ctx, r.judge, sample.Question, sample.ExpectedAnswer, predicted)
		res.JudgePromptTokens = judgeUsage.PromptTokens
		res.JudgeCompletionTokens = judgeUsage.CompletionTokens
		if !judgeUsage.Present {
			res.UsageMissing = true
		}
		if jErr != nil {
			res.JudgeError = jErr.Error()
		} else {
			res.JudgePassed = judgePassed
			res.JudgeVotes = votes
		}
	}
	return nil, false
}

func (r *Runner) runRawSample(ctx context.Context, sample Sample, maxToks int, res *SampleResult) {
	_, rawJSON, rawToks, err := PackRawArm(sample, maxToks)
	if err != nil {
		res.RawError = err.Error()
		return
	}
	res.RawRecalledTokens = rawToks
	res.RawTokenCapBreach = rawToks > maxToks

	predicted, readerUsage, err := answerWithUsage(ctx, r.reader, formatReaderQuestion(sample), rawJSON)
	res.RawReaderPromptTokens = readerUsage.PromptTokens
	res.RawReaderCompletionTokens = readerUsage.CompletionTokens
	if !readerUsage.Present {
		res.UsageMissing = true
	}
	if err != nil {
		res.RawError = fmt.Errorf("raw reader answer on sample %s: %w", sample.SampleID, err).Error()
		return
	}

	res.RawPredicted = predicted
	rawPassed, _ := deterministicMatch(sample.ExpectedAnswer, sample.ExpectedAnswerAliases, predicted)
	res.RawPassed = rawPassed

	if r.judge != nil {
		rawJudgePassed, rawVotes, judgeUsage, jErr := EvaluateMajorityWithUsage(ctx, r.judge, sample.Question, sample.ExpectedAnswer, predicted)
		res.RawJudgePromptTokens = judgeUsage.PromptTokens
		res.RawJudgeCompletionTokens = judgeUsage.CompletionTokens
		if !judgeUsage.Present {
			res.UsageMissing = true
		}
		if jErr != nil {
			res.RawJudgeError = jErr.Error()
		} else {
			res.RawJudgePassed = rawJudgePassed
			res.RawJudgeVotes = rawVotes
		}
	}
}

func drainQueuesForWorkspaces(ctx context.Context, dbOps evalDBOps, workspaces []string, pollPeriod, timeout time.Duration) error {
	return WaitForQueueDrain(ctx, pollPeriod, timeout, func(checkCtx context.Context) (int64, int64, error) {
		return dbOps.CountPendingForWorkspaces(checkCtx, workspaces)
	})
}

func (r *Runner) drainQueues(ctx context.Context, pollPeriod, timeout time.Duration) error {
	timeout = evalDrainTimeout(timeout, r.cfg.EffectiveCuratorTimeout())
	return WaitForQueueDrain(ctx, pollPeriod, timeout, func(checkCtx context.Context) (int64, int64, error) {
		var pendingInbox, activeJobs int64
		if err := r.store.CurationPool.QueryRow(checkCtx, `
			SELECT count(*) FROM raw_inbox WHERE status = 'pending'
		`).Scan(&pendingInbox); err != nil {
			return 0, 0, fmt.Errorf("poll pending raw_inbox: %w", err)
		}
		if err := r.store.CurationPool.QueryRow(checkCtx, `
			SELECT count(*) FROM river_job
			WHERE queue IN ('curation', 'embedding')
			  AND state IN ('available', 'pending', 'running', 'retryable', 'scheduled')
		`).Scan(&activeJobs); err != nil {
			return 0, 0, fmt.Errorf("poll active river jobs: %w", err)
		}
		return pendingInbox, activeJobs, nil
	})
}

func (r *Runner) checkBoundaryViolations(ctx context.Context, wsID string, injectedTechInboxIDs []uuid.UUID) (bool, error) {
	ops := pgEvalDBOps{pool: r.store.CurationPool}
	return ops.CountBoundaryViolations(ctx, wsID, injectedTechInboxIDs)
}

func finalizeReport(report *EvalReport) bool {
	report.TokenCapViolations = 0
	report.RawTokenCapViolations = 0
	report.BoundaryViolations = 0
	report.Suites = make(map[string]SuiteSummary)

	bySuite := make(map[string]*SuiteSummary)
	for _, res := range report.Results {
		if res.TokenCapBreach {
			report.TokenCapViolations++
		}
		if res.RawTokenCapBreach {
			report.RawTokenCapViolations++
		}
		if res.BoundaryBreach {
			report.BoundaryViolations++
		}

		s := bySuite[res.Dataset]
		if s == nil {
			s = &SuiteSummary{Suite: res.Dataset}
			bySuite[res.Dataset] = s
		}
		s.Total++
		s.Attempted++
		if res.Degraded {
			s.Degraded++
		}
		if res.CuratorDegraded > 0 {
			s.CuratorDegraded++
		}

		if res.Error != "" {
			s.Errored++
		} else {
			if res.CuratorDegraded == 0 {
				s.Scored++
				if res.Passed {
					s.Correct++
				}
			}
			if res.JudgeError == "" {
				s.JudgeScored++
				if res.JudgePassed {
					s.JudgeCorrect++
				}
			}
		}

		if res.RawEnabled && res.RawError == "" {
			s.RawScored++
			if res.RawPassed {
				s.RawCorrect++
			}
			if res.RawJudgeError == "" {
				s.RawJudgeScored++
				if res.RawJudgePassed {
					s.RawJudgeCorrect++
				}
			}
		}
	}

	allPassed := !report.Incomplete &&
		report.TokenCapViolations == 0 &&
		report.RawTokenCapViolations == 0 &&
		report.BoundaryViolations == 0 &&
		len(bySuite) > 0

	for suite, s := range bySuite {
		if s.Scored > 0 {
			s.Accuracy = float64(s.Correct) / float64(s.Scored)
		}
		if s.JudgeScored > 0 {
			s.JudgeAccuracy = float64(s.JudgeCorrect) / float64(s.JudgeScored)
		}
		if s.RawScored > 0 {
			s.RawAccuracy = float64(s.RawCorrect) / float64(s.RawScored)
		}
		if s.RawJudgeScored > 0 {
			s.RawJudgeAccuracy = float64(s.RawJudgeCorrect) / float64(s.RawJudgeScored)
		}

		req := 0.0
		switch suite {
		case SuiteMemoryAgentBenchConfl:
			req = conflictResolutionMinAcc
		case SuiteLongMemEval:
			req = longMemEvalMinAccuracy
		}
		s.Required = req
		s.Passed = s.Errored == 0 && s.CuratorDegraded == 0 && s.Scored > 0 && s.Accuracy >= req
		if !s.Passed {
			allPassed = false
		}
		report.Suites[suite] = *s
	}

	return allPassed
}

func looksTechnicalForBoundaryCheck(text string) bool {
	lower := strings.ToLower(text)
	for _, tok := range contentTokens(lower) {
		switch tok {
		case "postgres", "postgresql", "sqlite", "kubernetes", "docker", "redis", "microservice", "api":
			return true
		}
	}
	return false
}

var readerStopwords = map[string]struct{}{
	"what": {}, "when": {}, "where": {}, "which": {}, "who": {}, "how": {},
	"does": {}, "do": {}, "did": {}, "is": {}, "are": {}, "was": {}, "were": {},
	"the": {}, "a": {}, "an": {}, "our": {}, "we": {}, "user": {}, "now": {},
	"current": {}, "currently": {}, "use": {}, "used": {}, "using": {}, "for": {},
	"and": {}, "or": {}, "to": {}, "in": {}, "on": {}, "of": {},
}

func contentTokens(s string) []string {
	fields := strings.FieldsFunc(strings.ToLower(s), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != ':'
	})
	out := make([]string, 0, len(fields))
	for _, f := range fields {
		f = strings.Trim(f, ":")
		if len(f) < 2 {
			continue
		}
		if _, stop := readerStopwords[f]; stop {
			continue
		}
		out = append(out, f)
	}
	return out
}

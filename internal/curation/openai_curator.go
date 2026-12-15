package curation

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"sort"
	"strings"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/nacfson/nacfson-memory/internal/storage"
)

const (
	defaultCuratorTimeout   = 30 * time.Second
	defaultAgentTurnTimeout = 120 * time.Second
	paseoRunGraceMargin     = 5 * time.Second
	paseoRunMinGraceMargin  = 500 * time.Millisecond
	paseoLogsTimeout        = 10 * time.Second
	paseoDeleteTimeout      = 5 * time.Second
	// MaxPaseoAgentPromptBytes bounds a single argv prompt passed to
	// `paseo agent run -- <prompt>` safely below Linux's 128 KiB MAX_ARG_STRLEN limit.
	MaxPaseoAgentPromptBytes   = 96 * 1024
	curatorAgentResponseFooter = "\n\n[RESPONSE FORMAT]\nReturn ONLY a single valid JSON object matching {\"mutations\":[...]}."
)

// AgentTurnFunc executes a single stateless headless-agent turn for prompt and returns
// the assistant's reply text. Usage token counts are not reported by this transport.
type AgentTurnFunc func(ctx context.Context, prompt string) (string, error)

// PaseoAgentConfig configures a Paseo CLI headless-agent turn runner.
type PaseoAgentConfig struct {
	Binary   string
	Provider string
	Model    string
	Mode     string
	Timeout  time.Duration
}

// AgentCuratorConfig configures an agent-backed Curator client.
type AgentCuratorConfig struct {
	Turn         AgentTurnFunc
	ProviderName string
	Model        string
	Timeout      time.Duration
}

type cmdExecOpts struct {
	Dir string
	Env []string
}

type cmdRunnerFunc func(ctx context.Context, opts cmdExecOpts, name string, args ...string) (stdout, stderr []byte, err error)

func execCommandRunner(ctx context.Context, opts cmdExecOpts, name string, args ...string) ([]byte, []byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	if opts.Dir != "" {
		cmd.Dir = opts.Dir
	}
	if opts.Env != nil {
		cmd.Env = opts.Env
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return stdout.Bytes(), stderr.Bytes(), err
}

var paseoCreatedWorkspaceRe = regexp.MustCompile(`(?m)^Created workspace (wks_[A-Za-z0-9_-]+)\b`)

func parseCreatedWorkspaceID(stderr []byte) string {
	m := paseoCreatedWorkspaceRe.FindSubmatch(stderr)
	if len(m) < 2 {
		return ""
	}
	return string(m[1])
}

func defaultSafePaseoMode(provider string) string {
	if strings.EqualFold(strings.TrimSpace(provider), "antigravity") {
		return "plan"
	}
	return ""
}

func normalizePaseoMode(mode string) string {
	fields := strings.Fields(strings.ToLower(strings.TrimSpace(strings.ReplaceAll(mode, "_", " "))))
	return strings.Join(fields, "-")
}

func resolveSafePaseoMode(provider, requestedMode string) (string, error) {
	defaultMode := defaultSafePaseoMode(provider)
	if strings.TrimSpace(requestedMode) == "" {
		if defaultMode == "" {
			return "", fmt.Errorf("no known read-only paseo mode for provider %q; pass Mode: %q explicitly or use %q", provider, "plan", "antigravity")
		}
		return defaultMode, nil
	}

	norm := normalizePaseoMode(requestedMode)
	switch norm {
	case "default", "accept-edits", "acceptedits", "auto", "auto-review", "full", "full-access", "fullaccess",
		"bypass", "bypass-permissions", "bypasspermissions", "dont-ask", "dontask", "yolo", "write", "edit", "write-approval":
		return "", fmt.Errorf("paseo mode %q is forbidden (permissive/mutating modes are rejected; use %q)", requestedMode, "plan")
	}
	if defaultMode == "" && norm != "plan" {
		return "", fmt.Errorf("provider %q has no known read-only mode; only Mode %q is permitted (got %q)", provider, "plan", requestedMode)
	}
	if norm != "plan" {
		return "", fmt.Errorf("paseo mode %q is not an allowed read-only mode for provider %q (only %q is permitted)", requestedMode, provider, "plan")
	}
	return "plan", nil
}

func sanitizedPaseoEnv(parentEnv []string) []string {
	out := make([]string, 0, 16)
	for _, entry := range parentEnv {
		eq := strings.IndexByte(entry, '=')
		if eq <= 0 {
			continue
		}
		key := entry[:eq]
		switch key {
		case "PATH",
			"HOME",
			"USER",
			"LOGNAME",
			"TMPDIR",
			"LANG",
			"TZ",
			"TERM",
			"PASEO_HOME",
			"PASEO_HOST",
			"XDG_CONFIG_HOME",
			"XDG_CACHE_HOME",
			"XDG_RUNTIME_DIR",
			"SSL_CERT_FILE",
			"SSL_CERT_DIR",
			"HTTP_PROXY",
			"HTTPS_PROXY",
			"NO_PROXY",
			"http_proxy",
			"https_proxy",
			"no_proxy":
			out = append(out, entry)
		default:
			if strings.HasPrefix(key, "LC_") {
				out = append(out, entry)
			}
		}
	}
	return out
}

type paseoRunOutput struct {
	AgentID  string `json:"agentId"`
	Status   string `json:"status"`
	Provider string `json:"provider"`
}

type paseoLogsOutput struct {
	AgentID string         `json:"agentId"`
	Items   []paseoLogItem `json:"items"`
}

type paseoLogItem struct {
	Type      string `json:"type"`
	Text      string `json:"text"`
	Error     string `json:"error"`
	MessageID string `json:"messageId"`
}

// NewPaseoAgentTurn constructs an AgentTurnFunc backed by the Paseo CLI
// (`paseo agent run ... --json` followed by `paseo --json agent logs <id>` and cleanup delete).
// Each turn runs in a fresh empty 0700 temp directory (--cwd) with an allowlisted env
// (preserving PASEO_HOST for optional OS-sandboxed daemon targeting), a fail-closed --mode plan
// (rejecting permissive/mutating modes and unknown providers without explicit Mode "plan"),
// rejection of non-"completed" status (including "permission"), and fail-closed rejection if any
// tool_call log item appears.
//
// Residual security boundary: `paseo` exposes no `--no-tools` or chroot/filesystem-jail flag
// at the daemon layer, so `--mode plan` blocks mutations and shell execution while daemon-level
// read isolation remains a residual boundary (which is why ModeServe forbids MEM1_CHAT_MODE=agent).
func NewPaseoAgentTurn(cfg PaseoAgentConfig) (AgentTurnFunc, error) {
	return newPaseoAgentTurnWithRunner(cfg, execCommandRunner)
}

func newPaseoAgentTurnWithRunner(cfg PaseoAgentConfig, runCmd cmdRunnerFunc) (AgentTurnFunc, error) {
	provider := strings.TrimSpace(cfg.Provider)
	if provider == "" {
		return nil, errors.New("agent provider is required")
	}
	model := strings.TrimSpace(cfg.Model)
	if model == "" {
		return nil, errors.New("agent model is required")
	}
	binary := strings.TrimSpace(cfg.Binary)
	if binary == "" {
		binary = "paseo"
	}
	mode, err := resolveSafePaseoMode(provider, cfg.Mode)
	if err != nil {
		return nil, err
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultAgentTurnTimeout
	}
	if runCmd == nil {
		runCmd = execCommandRunner
	}

	return func(ctx context.Context, prompt string) (string, error) {
		if len(prompt) > MaxPaseoAgentPromptBytes {
			return "", fmt.Errorf("paseo agent prompt size %d bytes exceeds safe argv limit %d bytes", len(prompt), MaxPaseoAgentPromptBytes)
		}
		if err := ctx.Err(); err != nil {
			return "", err
		}

		budget := timeout
		if dl, ok := ctx.Deadline(); ok {
			rem := time.Until(dl)
			if rem <= 0 {
				return "", context.DeadlineExceeded
			}
			if rem < budget {
				budget = rem
			}
		}
		waitArg, _, runTimeout := planPaseoRunTimeout(budget)

		// Isolate each turn in a fresh empty working directory and allowlisted env
		// so untrusted prompt text cannot reach the host repo, .env, or MEM1_* secrets.
		turnDir, err := os.MkdirTemp("", "mem1-paseo-turn-*")
		if err != nil {
			return "", fmt.Errorf("create isolated agent cwd: %w", err)
		}
		defer func() { _ = os.RemoveAll(turnDir) }()
		if err := os.Chmod(turnDir, 0o700); err != nil {
			return "", fmt.Errorf("chmod isolated agent cwd: %w", err)
		}
		execOpts := cmdExecOpts{
			Dir: turnDir,
			Env: sanitizedPaseoEnv(os.Environ()),
		}

		runArgs := []string{
			"agent", "run",
			"--title", "mem1-chat-turn",
			"--provider", provider,
			"--model", model,
			"--cwd", turnDir,
			"--mode", mode,
			"--wait-timeout", waitArg,
			"--json",
			"--",
			prompt,
		}

		// Keep execCtx strictly longer than --wait-timeout even if caller ctx carries a tight
		// deadline so paseo exits cleanly with agentId JSON; forward explicit cancellation immediately.
		execCtx, execCancel := context.WithTimeout(context.WithoutCancel(ctx), runTimeout)
		stopCancel := context.AfterFunc(ctx, func() {
			if errors.Is(ctx.Err(), context.Canceled) {
				execCancel()
			}
		})
		runStdout, runStderr, err := runCmd(execCtx, execOpts, binary, runArgs...)
		stopCancel()
		execCancel()

		if wsID := parseCreatedWorkspaceID(runStderr); wsID != "" {
			defer func() {
				cleanCtx, cleanCancel := context.WithTimeout(context.Background(), paseoDeleteTimeout)
				defer cleanCancel()
				_, _, _ = runCmd(cleanCtx, execOpts, binary, "workspace", "archive", wsID, "--json")
			}()
		}

		var runOut paseoRunOutput
		runDecodeErr := json.Unmarshal(runStdout, &runOut)
		agentID := strings.TrimSpace(runOut.AgentID)
		if agentID != "" {
			defer func() {
				cleanCtx, cleanCancel := context.WithTimeout(context.Background(), paseoDeleteTimeout)
				defer cleanCancel()
				_, _, _ = runCmd(cleanCtx, execOpts, binary, "agent", "delete", agentID, "--json")
			}()
		}

		if err != nil {
			return "", formatCmdFailure("paseo agent run", err, runStderr, runStdout)
		}
		if runDecodeErr != nil {
			return "", fmt.Errorf("decode paseo agent run output: %w", runDecodeErr)
		}
		if agentID == "" {
			return "", errors.New("paseo agent run output missing agentId")
		}
		if runOut.Status != "completed" {
			return "", fmt.Errorf("paseo agent turn finished with status %q (expected \"completed\")", runOut.Status)
		}

		if errors.Is(ctx.Err(), context.Canceled) {
			return "", ctx.Err()
		}
		logsCtx, logsCancel := context.WithTimeout(context.Background(), paseoLogsTimeout)
		defer logsCancel()
		logStdout, logStderr, err := runCmd(logsCtx, execOpts, binary, "--json", "agent", "logs", agentID)
		if err != nil {
			return "", formatCmdFailure("paseo agent logs", err, logStderr, logStdout)
		}

		var logsOut paseoLogsOutput
		if err := json.Unmarshal(logStdout, &logsOut); err != nil {
			return "", fmt.Errorf("decode paseo agent logs output: %w", err)
		}
		return extractAssistantMessage(logsOut.Items)
	}, nil
}

// planPaseoRunTimeout ensures --wait-timeout always expires strictly before
// exec.CommandContext's deadline so paseo can flush JSON output and allow
// ephemeral agent/workspace cleanup without being SIGKILLed mid-exit.
func planPaseoRunTimeout(budget time.Duration) (waitArg string, waitDur time.Duration, runTimeout time.Duration) {
	switch {
	case budget >= paseoRunGraceMargin+time.Second:
		waitSecs := int(math.Floor((budget - paseoRunGraceMargin).Seconds()))
		if waitSecs < 1 {
			waitSecs = 1
		}
		waitDur = time.Duration(waitSecs) * time.Second
		runTimeout = budget
	case budget >= time.Second+paseoRunMinGraceMargin:
		waitSecs := int(math.Floor((budget - paseoRunMinGraceMargin).Seconds()))
		if waitSecs < 1 {
			waitSecs = 1
		}
		waitDur = time.Duration(waitSecs) * time.Second
		runTimeout = budget
	default:
		waitDur = time.Second
		runTimeout = time.Second + paseoRunMinGraceMargin
	}
	return fmt.Sprintf("%ds", int(waitDur/time.Second)), waitDur, runTimeout
}

func formatCmdFailure(op string, err error, stderr, stdout []byte) error {
	detail := capSnippet(stderr, 512)
	if detail == "" {
		detail = capSnippet(stdout, 512)
	}
	if detail == "" {
		return fmt.Errorf("%s failed: %w", op, err)
	}
	return fmt.Errorf("%s failed: %w: %s", op, err, detail)
}

func capSnippet(b []byte, maxBytes int) string {
	s := strings.TrimSpace(string(b))
	if len(s) <= maxBytes {
		return s
	}
	return strings.ToValidUTF8(s[:maxBytes], "") + "..."
}

func extractAssistantMessage(items []paseoLogItem) (string, error) {
	for _, it := range items {
		if it.Type == "tool_call" {
			return "", errors.New("paseo agent invoked forbidden tool during tool-free chat turn")
		}
	}
	lastIdx := -1
	for i := len(items) - 1; i >= 0; i-- {
		if items[i].Type == "assistant_message" && strings.TrimSpace(items[i].Text) != "" {
			lastIdx = i
			break
		}
	}
	if lastIdx == -1 {
		for i := len(items) - 1; i >= 0; i-- {
			if items[i].Type == "error" {
				errText := strings.TrimSpace(items[i].Text)
				if errText == "" {
					errText = strings.TrimSpace(items[i].Error)
				}
				if errText != "" {
					return "", fmt.Errorf("paseo agent returned no assistant message (agent error: %s)", errText)
				}
			}
		}
		return "", errors.New("paseo agent logs contained no assistant_message")
	}

	targetMsgID := strings.TrimSpace(items[lastIdx].MessageID)
	var parts []string
	if targetMsgID != "" {
		for i := 0; i <= lastIdx; i++ {
			if items[i].Type == "assistant_message" && strings.TrimSpace(items[i].MessageID) == targetMsgID && items[i].Text != "" {
				parts = append(parts, items[i].Text)
			}
		}
	} else {
		start := lastIdx
		for start > 0 {
			prev := items[start-1]
			if prev.Type != "assistant_message" || strings.TrimSpace(prev.MessageID) != "" {
				break
			}
			start--
		}
		for i := start; i <= lastIdx; i++ {
			if items[i].Text != "" {
				parts = append(parts, items[i].Text)
			}
		}
	}

	joined := strings.TrimSpace(strings.Join(parts, ""))
	if joined == "" {
		return "", errors.New("paseo agent logs contained empty assistant_message")
	}
	return joined, nil
}

// OpenAICuratorConfig configures an OpenAI-compatible /chat/completions Curator client.
type OpenAICuratorConfig struct {
	BaseURL           string
	APIKey            string
	Model             string
	ProviderName      string
	ProviderSessionID string
	Timeout           time.Duration
	HTTPClient        *http.Client
}

// OpenAICurator invokes a structured-output OpenAI-compatible chat model or headless agent for curation.
type OpenAICurator struct {
	endpoint          string
	apiKey            string
	model             string
	providerName      string
	providerSessionID string
	timeout           time.Duration
	client            *http.Client
	agentTurn         AgentTurnFunc
	useJSONObject     atomic.Bool
}

// NewAgentCurator validates cfg and initializes a Curator backed by a single-turn AgentTurnFunc.
func NewAgentCurator(cfg AgentCuratorConfig) (*OpenAICurator, error) {
	if cfg.Turn == nil {
		return nil, errors.New("curator agent turn function is required")
	}
	model := strings.TrimSpace(cfg.Model)
	if model == "" {
		return nil, errors.New("curator model is required")
	}
	providerName := strings.TrimSpace(cfg.ProviderName)
	if providerName == "" {
		providerName = "agent"
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultAgentTurnTimeout
	}
	return &OpenAICurator{
		model:        model,
		providerName: providerName,
		timeout:      timeout,
		agentTurn:    cfg.Turn,
	}, nil
}

// NewOpenAICurator validates cfg and initializes an OpenAICurator.
func NewOpenAICurator(cfg OpenAICuratorConfig) (*OpenAICurator, error) {
	rawBase := strings.TrimSpace(cfg.BaseURL)
	if rawBase == "" {
		return nil, errors.New("curator base URL is required")
	}
	u, err := url.Parse(rawBase)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("invalid curator base URL %q", cfg.BaseURL)
	}
	trimmedPath := strings.TrimRight(u.Path, "/")
	if !strings.HasSuffix(trimmedPath, "/chat/completions") {
		u.Path = trimmedPath + "/chat/completions"
	} else {
		u.Path = trimmedPath
	}

	model := strings.TrimSpace(cfg.Model)
	if model == "" {
		return nil, errors.New("curator model is required")
	}

	providerName := strings.TrimSpace(cfg.ProviderName)
	if providerName == "" {
		providerName = "openai_compat"
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultCuratorTimeout
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{}
	}

	return &OpenAICurator{
		endpoint:          u.String(),
		apiKey:            strings.TrimSpace(cfg.APIKey),
		model:             model,
		providerName:      providerName,
		providerSessionID: strings.TrimSpace(cfg.ProviderSessionID),
		timeout:           timeout,
		client:            client,
	}, nil
}

const curatorSystemPrompt = `You are the mem1 background Memory Curator.
Distill inbox turns into structured memory mutations adhering strictly to these rules:
1. Reference inbox items using their short refs (e.g. "I1", "I2") in inbox_ids. Every input ref MUST be cited in at least one mutation (use action="noop" for greetings/chitchat/non-durable filler).
2. Durability: ONLY "durable" or "working". NEVER output durability="constitution".
3. Reserved workspace "general": ONLY store personal_profile or personal_preference with durability="durable". NEVER store technical, code, API, or workflow_note entries in "general" (emit action="noop" instead).
4. Project workspaces: use action="create" for new topics, "revise" on existing target_memory_id (short ref from candidates[].ref such as "M1") for additive updates preserving the same premise, "supersede" on existing target_memory_id when replacing/contradicting a previous decision or fact, "retire" on target_memory_id when temporary work is finished. For "create" and "noop", target_memory_id must be null. Refining the same decision or component is "revise" on it; a downstream component's assumption relying on an upstream decision is a separate "create" topic whose depends_on cites the upstream candidate ref and its integer current_version.
5. topic_key must match ^[a-z0-9][a-z0-9-]{0,127}$ (lowercase alphanumeric + hyphens; no duplicate create topic_key in one batch).
6. summary_stub must be <= 180 characters on a single line (no newlines); body must be <= 1500 tokens.
7. depends_on lists at most 5 edges to active candidates in this workspace and must stay acyclic; use [] when unused. Each edge is an object whose expected_to_rev is that candidate's integer current_version (never true/false); for a candidate M1 whose current_version is 1: {"target_memory_id":"M1","expected_to_rev":1,"rationale":"extends the M1 decision"}.
8. For action="noop", set durability="", topic_key="", summary_stub="", body="", target_memory_id=null, depends_on=[].
Return strictly valid json matching this object shape:
{"mutations":[{"inbox_ids":["I1"],"action":"create|revise|supersede|retire|noop","category":"personal_profile|personal_preference|project_technical|workflow_note","target_memory_id":null,"durability":"durable|working","topic_key":"lowercase-slug","summary_stub":"single line <= 180 chars","body":"<= 1500 tokens","depends_on":[],"rationale":"short reason"}]}`

var curateResponseSchema = map[string]any{
	"type": "json_schema",
	"json_schema": map[string]any{
		"name":   "curate_plan",
		"strict": true,
		"schema": map[string]any{
			"type":                 "object",
			"additionalProperties": false,
			"required":             []string{"mutations"},
			"properties": map[string]any{
				"mutations": map[string]any{
					"type": "array",
					"items": map[string]any{
						"type":                 "object",
						"additionalProperties": false,
						"required":             []string{"inbox_ids", "action", "category", "target_memory_id", "durability", "topic_key", "summary_stub", "body", "depends_on", "rationale"},
						"properties": map[string]any{
							"inbox_ids": map[string]any{
								"type":  "array",
								"items": map[string]any{"type": "string"},
							},
							"action": map[string]any{
								"type": "string",
								"enum": []string{"create", "revise", "supersede", "retire", "noop"},
							},
							"category": map[string]any{
								"type": "string",
								"enum": []string{"personal_profile", "personal_preference", "project_technical", "workflow_note"},
							},
							"target_memory_id": map[string]any{
								"type": []string{"string", "null"},
							},
							"durability": map[string]any{
								"type": "string",
								"enum": []string{"durable", "working", ""},
							},
							"topic_key":    map[string]any{"type": "string"},
							"summary_stub": map[string]any{"type": "string"},
							"body":         map[string]any{"type": "string"},
							"depends_on": map[string]any{
								"type": []string{"array", "null"},
								"items": map[string]any{
									"type":                 "object",
									"additionalProperties": false,
									"required":             []string{"target_memory_id", "expected_to_rev", "rationale"},
									"properties": map[string]any{
										"target_memory_id": map[string]any{"type": "string"},
										"expected_to_rev":  map[string]any{"type": "integer"},
										"rationale":        map[string]any{"type": "string"},
									},
								},
							},
							"rationale": map[string]any{"type": "string"},
						},
					},
				},
			},
		},
	},
}

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type chatCompletionResponse struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
	Usage struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
	} `json:"usage"`
}

// CurateBatch calls the OpenAI-compatible chat completions endpoint using short alias
// context injection (I1..In, M1..Mk), compiles the output via CompileRawPlan, and performs
// at most one feedback-guided repair pass if compilation or local validation fails.
func (c *OpenAICurator) CurateBatch(ctx context.Context, req CurateRequest) (CuratePlan, error) {
	reqCtx := ctx
	if c.agentTurn == nil {
		var cancel context.CancelFunc
		reqCtx, cancel = context.WithTimeout(ctx, c.timeout)
		defer cancel()
	}

	aliases := BuildAliasTable(req)
	payload := aliases.BuildPromptPayload()
	userJSON, err := json.Marshal(payload)
	if err != nil {
		return CuratePlan{}, fmt.Errorf("marshal curate request: %w", err)
	}

	messages := []chatMessage{
		{Role: "system", Content: curatorSystemPrompt},
		{Role: "user", Content: string(userJSON)},
	}

	usage := CurateUsage{ProviderName: c.providerName, ModelName: c.model}
	content, _, err := c.invokeAndDecode(reqCtx, messages, payload, &usage)
	if err != nil {
		return CuratePlan{}, &CurateUsageError{Usage: usage, Err: err}
	}

	plan, valErr := c.compileAndValidate(req, aliases, content, usage)
	if valErr == nil {
		return plan, nil
	}

	// Perform at most one feedback-guided repair round-trip if time remains.
	if reqCtx.Err() == nil {
		badAssistant := content
		if len(badAssistant) > 8192 {
			badAssistant = strings.ToValidUTF8(badAssistant[:8192], "")
		}
		repairPrompt := fmt.Sprintf(
			"Your previous JSON failed validation: %v\nReturn ONLY a corrected valid JSON object matching the schema. Cite every inbox ref (%s) and only valid candidate refs (%s).",
			valErr,
			aliases.InboxRefsSummary(),
			aliases.CandidateRefsSummary(),
		)
		if isDependsOnTypeError(valErr) {
			repairPrompt += " depends_on[].expected_to_rev must be an integer equal to the cited candidate's current_version, never a boolean."
		}
		repairMsgs := []chatMessage{
			messages[0],
			messages[1],
			{Role: "assistant", Content: badAssistant},
			{Role: "user", Content: repairPrompt},
		}
		rContent, _, rErr := c.invokeAndDecode(reqCtx, repairMsgs, payload, &usage)
		if rErr != nil {
			return CuratePlan{}, &CurateUsageError{Usage: usage, Err: rErr}
		}
		plan, valErr = c.compileAndValidate(req, aliases, rContent, usage)
		if valErr == nil {
			return plan, nil
		}
	}

	return CuratePlan{}, &CurateUsageError{Usage: usage, Err: valErr}
}

func (c *OpenAICurator) compileAndValidate(req CurateRequest, aliases AliasTable, rawContent string, usage CurateUsage) (CuratePlan, error) {
	mutations, err := CompileRawPlan(aliases, rawContent)
	if err != nil {
		return CuratePlan{}, err
	}
	plan := CuratePlan{CurateUsage: usage, Mutations: mutations}
	if len(req.InboxItems) > 0 {
		if err := ValidatePlan(localValidationContext(req), plan); err != nil {
			return CuratePlan{}, err
		}
	}
	return plan, nil
}

func isDependsOnTypeError(err error) bool {
	var fieldErr *planFieldTypeError
	return errors.As(err, &fieldErr) && strings.Contains(fieldErr.field, "depends_on")
}

func localValidationContext(req CurateRequest) ValidationContext {
	claimed := make([]uuid.UUID, len(req.InboxItems))
	for i, it := range req.InboxItems {
		claimed[i] = it.InboxID
	}
	cands := make(map[uuid.UUID]CandidateView, len(req.Candidates))
	for _, cand := range req.Candidates {
		cands[cand.MemoryID] = cand
	}
	return ValidationContext{
		WorkspaceID:      req.WorkspaceID,
		WorkspaceKind:    req.WorkspaceKind,
		SourceAuthority:  req.SourceAuthority,
		ClaimedInboxIDs:  claimed,
		ActiveCandidates: cands,
	}
}

// invokeAndDecode issues one chat completion call and adds it to usage. decoded reports
// whether a 2xx response envelope was decoded, which is when the provider reports usage.
func (c *OpenAICurator) invokeAndDecode(ctx context.Context, messages []chatMessage, payload PromptPayload, usage *CurateUsage) (content string, decoded bool, err error) {
	if c.agentTurn != nil {
		return c.invokeAgentTurn(ctx, messages, payload, usage)
	}
	usage.APICalls++
	status, body, err := c.sendChatWithFormatFallback(ctx, messages)
	if err != nil {
		return "", false, err
	}
	if status < 200 || status >= 300 {
		snippet := strings.TrimSpace(string(body))
		if len(snippet) > 512 {
			snippet = snippet[:512] + "..."
		}
		return "", false, fmt.Errorf("curator endpoint returned HTTP %d: %s", status, snippet)
	}

	var resp chatCompletionResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return "", false, fmt.Errorf("%w: decode response envelope: %v", ErrMalformedPlan, err)
	}
	usage.PromptTokens += resp.Usage.PromptTokens
	usage.CompletionTokens += resp.Usage.CompletionTokens
	if len(resp.Choices) == 0 || strings.TrimSpace(resp.Choices[0].Message.Content) == "" {
		return "", true, fmt.Errorf("%w: missing choices content", ErrMalformedPlan)
	}
	return resp.Choices[0].Message.Content, true, nil
}

func (c *OpenAICurator) invokeAgentTurn(ctx context.Context, messages []chatMessage, payload PromptPayload, usage *CurateUsage) (string, bool, error) {
	usage.APICalls++
	turnCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	prompt := renderBoundedCuratorAgentPrompt(messages, payload, MaxPaseoAgentPromptBytes)
	reply, err := c.agentTurn(turnCtx, prompt)
	if err != nil {
		return "", false, fmt.Errorf("call curator agent: %w", err)
	}
	trimmed := strings.TrimSpace(reply)
	if trimmed == "" {
		return "", true, fmt.Errorf("%w: empty agent response", ErrMalformedPlan)
	}
	return trimmed, true, nil
}

func renderCuratorAgentPrompt(messages []chatMessage) string {
	var b strings.Builder
	b.WriteString("Do not use any tools, do not read files, and do not run commands. Respond in this turn with ONLY strictly valid JSON matching the requested schema (no prose, no markdown fences, no commentary).\n\n")
	for _, msg := range messages {
		b.WriteString("[")
		b.WriteString(strings.ToUpper(strings.TrimSpace(msg.Role)))
		b.WriteString("]\n")
		b.WriteString(msg.Content)
		b.WriteString("\n\n")
	}
	b.WriteString(strings.TrimPrefix(curatorAgentResponseFooter, "\n\n"))
	return b.String()
}

func renderBoundedCuratorAgentPrompt(messages []chatMessage, payload PromptPayload, maxBytes int) string {
	prompt := renderCuratorAgentPrompt(messages)
	if maxBytes <= 0 || len(prompt) <= maxBytes {
		return prompt
	}

	msgs := append([]chatMessage(nil), messages...)
	p := payload
	p.InboxItems = append([]PromptInboxItem(nil), payload.InboxItems...)
	p.Candidates = append([]PromptCandidate(nil), payload.Candidates...)

	rerender := func() string {
		if len(msgs) > 1 && msgs[1].Role == "user" {
			if raw, err := json.Marshal(p); err == nil {
				msgs[1].Content = string(raw)
			}
		}
		return renderCuratorAgentPrompt(msgs)
	}

	// Stage 1: drop historical candidate fields before touching current bodies or inbox items.
	if len(p.Candidates) > 0 {
		for i := range p.Candidates {
			p.Candidates[i].PrevBody = ""
			p.Candidates[i].PrevSummaryStub = ""
		}
		if prompt = rerender(); len(prompt) <= maxBytes {
			return prompt
		}
	}

	// Stage 2: clamp repair assistant echo if present.
	if len(msgs) >= 4 && msgs[2].Role == "assistant" && len(msgs[2].Content) > 2048 {
		msgs[2].Content = clampFieldUTF8(msgs[2].Content, 2048)
		if prompt = rerender(); len(prompt) <= maxBytes {
			return prompt
		}
	}

	// Stage 3: progressively clamp candidate bodies while keeping candidate refs and topic keys.
	if len(p.Candidates) > 0 {
		for _, capBytes := range []int{4096, 2048, 1024, 512, 256} {
			for i := range p.Candidates {
				p.Candidates[i].Body = clampFieldUTF8(p.Candidates[i].Body, capBytes)
			}
			if prompt = rerender(); len(prompt) <= maxBytes {
				return prompt
			}
		}
	}

	// Stage 4: trim trailing candidates when many candidate headers alone exceed budget.
	for len(p.Candidates) > 0 {
		p.Candidates = p.Candidates[:len(p.Candidates)-1]
		if prompt = rerender(); len(prompt) <= maxBytes {
			return prompt
		}
	}

	// Stage 5: drop repair assistant echo completely if still over limit.
	if len(msgs) >= 4 && msgs[2].Role == "assistant" && msgs[2].Content != "" {
		msgs[2].Content = ""
		if prompt = rerender(); len(prompt) <= maxBytes {
			return prompt
		}
	}

	// Stage 6: progressively clamp inbox item contents while preserving every I1..In ref.
	if len(p.InboxItems) > 0 {
		for _, capBytes := range []int{16384, 8192, 4096, 2048, 1024, 512, 256, 64} {
			for i := range p.InboxItems {
				p.InboxItems[i].Content = clampFieldUTF8(p.InboxItems[i].Content, capBytes)
			}
			if prompt = rerender(); len(prompt) <= maxBytes {
				return prompt
			}
		}
	}

	// Stage 7: final UTF-8 hard clamp preserving the response format footer when space permits.
	if maxBytes > len(curatorAgentResponseFooter)+32 {
		head := strings.TrimSuffix(prompt, curatorAgentResponseFooter)
		return truncateUTF8Bytes(head, maxBytes-len(curatorAgentResponseFooter)) + curatorAgentResponseFooter
	}
	return truncateUTF8Bytes(prompt, maxBytes)
}

func clampFieldUTF8(s string, maxBytes int) string {
	const truncSuffix = "... [truncated]"
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	if maxBytes <= len(truncSuffix) {
		return truncateUTF8Bytes(s, maxBytes)
	}
	return truncateUTF8Bytes(s, maxBytes-len(truncSuffix)) + truncSuffix
}

func truncateUTF8Bytes(s string, maxBytes int) string {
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

func (c *OpenAICurator) sendChatWithFormatFallback(ctx context.Context, messages []chatMessage) (int, []byte, error) {
	status, body, err := c.doChatMessages(ctx, messages, c.useJSONObject.Load())
	if err != nil {
		return 0, nil, err
	}
	if !c.useJSONObject.Load() && isUnsupportedJSONSchema(status, body) {
		c.useJSONObject.Store(true)
		return c.doChatMessages(ctx, messages, true)
	}
	return status, body, nil
}

func (c *OpenAICurator) doChatMessages(ctx context.Context, messages []chatMessage, useJSONObject bool) (int, []byte, error) {
	var respFormat any = curateResponseSchema
	if useJSONObject {
		respFormat = map[string]any{"type": "json_object"}
	}
	reqBody := map[string]any{
		"model":           c.model,
		"temperature":     0.0,
		"response_format": respFormat,
		"messages":        messages,
	}
	payload, err := json.Marshal(reqBody)
	if err != nil {
		return 0, nil, fmt.Errorf("marshal chat completion body: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(payload))
	if err != nil {
		return 0, nil, fmt.Errorf("build curator HTTP request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
	if c.providerSessionID != "" {
		httpReq.Header.Set("x-opencode-session", c.providerSessionID)
	}

	resp, err := c.client.Do(httpReq)
	if err != nil {
		return 0, nil, fmt.Errorf("call curator endpoint: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 8*1024*1024))
	if err != nil {
		return 0, nil, fmt.Errorf("read curator response: %w", err)
	}
	return resp.StatusCode, body, nil
}

func isUnsupportedJSONSchema(status int, body []byte) bool {
	if status != http.StatusBadRequest && status != http.StatusUnprocessableEntity {
		return false
	}
	lower := strings.ToLower(string(body))
	return strings.Contains(lower, "json_schema") || strings.Contains(lower, "response_format")
}

func stripMarkdownCodeFence(s string) string {
	trimmed := strings.TrimSpace(s)
	if !strings.HasPrefix(trimmed, "```") {
		return trimmed
	}
	lines := strings.Split(trimmed, "\n")
	if len(lines) < 2 {
		return trimmed
	}
	lines = lines[1:]
	if len(lines) > 0 && strings.TrimSpace(lines[len(lines)-1]) == "```" {
		lines = lines[:len(lines)-1]
	}
	return strings.TrimSpace(strings.Join(lines, "\n"))
}

// MockCurator provides a deterministic offline Curator implementing topic coupling,
// conflict supersession, explicit working retirement, noop filtering, and 'general' isolation.
type MockCurator struct{}

// NewMockCurator returns an offline deterministic MockCurator.
func NewMockCurator() *MockCurator {
	return &MockCurator{}
}

var topicTagRe = regexp.MustCompile(`(?i)\btopic:([a-z0-9][a-z0-9-]{0,127})\b`)

func (m *MockCurator) CurateBatch(ctx context.Context, req CurateRequest) (CuratePlan, error) {
	if err := ctx.Err(); err != nil {
		return CuratePlan{}, err
	}

	isGeneral := req.WorkspaceKind == storage.KindGeneral || req.WorkspaceID == storage.WorkspaceGeneral
	candByTopic := make(map[string]CandidateView, len(req.Candidates))
	for _, c := range req.Candidates {
		candByTopic[c.TopicKey] = c
	}

	var noopIDs []uuid.UUID
	var noopReason string
	type topicGroup struct {
		topicKey string
		items    []InboxItemView
	}
	groupOrder := make([]string, 0, len(req.InboxItems))
	groups := make(map[string]*topicGroup)

	for _, item := range req.InboxItems {
		trimmed := strings.TrimSpace(item.Content)
		lower := strings.ToLower(trimmed)
		if trimmed == "" || strings.HasPrefix(trimmed, "[NOOP]") || isGreetingOnly(lower) {
			noopIDs = append(noopIDs, item.InboxID)
			if noopReason == "" {
				noopReason = "skipped filler or [NOOP] inbox item"
			}
			continue
		}
		if isGeneral && looksTechnicalOrWorkflow(lower) {
			noopIDs = append(noopIDs, item.InboxID)
			noopReason = "rejected technical/workflow turn from reserved 'general' workspace"
			continue
		}

		topicKey := deriveMockTopicKey(trimmed, req.Candidates)
		grp, exists := groups[topicKey]
		if !exists {
			grp = &topicGroup{topicKey: topicKey}
			groups[topicKey] = grp
			groupOrder = append(groupOrder, topicKey)
		}
		grp.items = append(grp.items, item)
	}

	sort.Strings(groupOrder)
	mutations := make([]CurateMutation, 0, len(groupOrder)+1)

	for _, topic := range groupOrder {
		grp := groups[topic]
		inboxIDs := make([]uuid.UUID, len(grp.items))
		lines := make([]string, len(grp.items))
		for i, it := range grp.items {
			inboxIDs[i] = it.InboxID
			lines[i] = cleanMockTurnText(it.Content)
		}
		latestLine := lines[len(lines)-1]
		combinedNew := strings.Join(lines, "\n")
		combinedLower := strings.ToLower(combinedNew)

		durability := storage.DurabilityDurable
		category := CategoryProjectTechnical
		if isGeneral {
			category = CategoryPersonalProfile
			if containsAnyToken(combinedLower, "prefer", "prefers", "favorite", "language", "concise", "style") {
				category = CategoryPersonalPreference
			}
		} else if containsAnyWordOrPrefix(combinedLower, "wip:", "todo:", "working:", "temporary", "task", "checklist") {
			durability = storage.DurabilityWorking
			category = CategoryWorkflowNote
		}

		cand, hasCand := candByTopic[topic]
		if hasCand {
			targetID := cand.MemoryID
			switch {
			case containsAnyPhrase(combinedLower, "retire ", "retired", "obsolete", "no longer needed", "task finished", "checklist completed", "mark done"):
				mutations = append(mutations, CurateMutation{
					InboxIDs:       inboxIDs,
					Action:         ActionRetire,
					Category:       category,
					TargetMemoryID: &targetID,
					Rationale:      "mock curator retired completed/obsolete topic",
				})
			case containsAnyPhrase(combinedLower, "switched", "changed to", "moved to", "replaced", "instead", "actually", "updated to", "now use", "migrated to", "no longer use"):
				body, _ := TruncateTokens(latestLine, MaxBodyTokens-50)
				mutations = append(mutations, CurateMutation{
					InboxIDs:       inboxIDs,
					Action:         ActionSupersede,
					Category:       category,
					TargetMemoryID: &targetID,
					Durability:     durability,
					TopicKey:       topic,
					SummaryStub:    singleLineStub(latestLine),
					Body:           body,
					Rationale:      "mock curator superseded contradicted premise",
				})
			default:
				merged := strings.TrimSpace(cand.Body) + "\n" + combinedNew
				body, _ := TruncateTokens(merged, MaxBodyTokens-50)
				mutations = append(mutations, CurateMutation{
					InboxIDs:       inboxIDs,
					Action:         ActionRevise,
					Category:       category,
					TargetMemoryID: &targetID,
					Durability:     durability,
					TopicKey:       topic,
					SummaryStub:    singleLineStub(latestLine),
					Body:           body,
					Rationale:      "mock curator coupled additive update onto active topic",
				})
			}
			continue
		}

		// New topic in this batch. If a later item in the batch supersedes an earlier one, keep the latest.
		bodyText := combinedNew
		if len(lines) > 1 && containsAnyPhrase(strings.ToLower(latestLine), "switched", "changed to", "moved to", "replaced", "instead", "actually", "updated to", "now use", "migrated to") {
			bodyText = latestLine
		}
		body, _ := TruncateTokens(bodyText, MaxBodyTokens-50)
		mutations = append(mutations, CurateMutation{
			InboxIDs:    inboxIDs,
			Action:      ActionCreate,
			Category:    category,
			Durability:  durability,
			TopicKey:    topic,
			SummaryStub: singleLineStub(latestLine),
			Body:        body,
			Rationale:   "mock curator created new curated topic",
		})
	}

	if len(noopIDs) > 0 {
		cat := CategoryProjectTechnical
		if isGeneral {
			cat = CategoryPersonalProfile
		}
		mutations = append(mutations, CurateMutation{
			InboxIDs:  noopIDs,
			Action:    ActionNoop,
			Category:  cat,
			Rationale: noopReason,
		})
	}

	return CuratePlan{
		CurateUsage: CurateUsage{ProviderName: "mock", ModelName: "mock-curator-v1"},
		Mutations:   mutations,
	}, nil
}

func isGreetingOnly(lower string) bool {
	switch strings.Trim(lower, ".!? ") {
	case "hi", "hello", "hey", "ok", "thanks", "thank you":
		return true
	default:
		return false
	}
}

func looksTechnicalOrWorkflow(lower string) bool {
	if strings.Contains(lower, "wip:") || strings.Contains(lower, "todo:") {
		return true
	}
	techWords := map[string]struct{}{
		"postgres": {}, "postgresql": {}, "sqlite": {}, "kubernetes": {}, "k8s": {},
		"docker": {}, "redis": {}, "microservice": {}, "migration": {}, "migrations": {},
		"database": {}, "api": {}, "endpoint": {}, "grpc": {}, "sql": {},
		"deploy": {}, "deployment": {}, "pgvector": {}, "hnsw": {}, "server": {},
	}
	for _, w := range splitAlphaNumWords(lower) {
		if _, ok := techWords[w]; ok {
			return true
		}
	}
	return false
}

func deriveMockTopicKey(content string, candidates []CandidateView) string {
	if match := topicTagRe.FindStringSubmatch(content); len(match) == 2 {
		slug := strings.ToLower(match[1])
		if IsValidTopicKey(slug) {
			return slug
		}
	}
	lower := strings.ToLower(content)
	switch {
	case containsAnyToken(lower, "postgres", "postgresql", "sqlite", "database", "mysql", "storage-engine"):
		return "primary-database"
	case containsAnyToken(lower, "port", "listen", "8080", "8787", "9090"):
		return "service-port"
	case containsAnyToken(lower, "timezone", "seoul", "utc", "pst"):
		return "user-timezone"
	case containsAnyToken(lower, "retry", "backoff"):
		return "retry-backoff"
	case containsAnyToken(lower, "language", "korean", "english", "prefer", "prefers"):
		return "user-preferences"
	case containsAnyToken(lower, "auth", "jwt", "oauth", "token"):
		return "auth-scheme"
	}

	words := splitAlphaNumWords(lower)
	var parts []string
	stopwords := map[string]struct{}{
		"the": {}, "and": {}, "for": {}, "with": {}, "our": {}, "user": {},
		"we": {}, "use": {}, "are": {}, "is": {}, "in": {}, "to": {}, "on": {},
		"switched": {}, "changed": {}, "moved": {}, "now": {}, "update": {}, "wip": {},
	}
	for _, w := range words {
		if _, stop := stopwords[w]; stop {
			continue
		}
		parts = append(parts, w)
		if len(parts) == 3 {
			break
		}
	}
	if len(parts) == 0 && len(words) > 0 {
		parts = words[:minInt(3, len(words))]
	}
	slug := strings.Join(parts, "-")
	if len(slug) > 48 {
		slug = strings.TrimRight(slug[:48], "-")
	}
	if !IsValidTopicKey(slug) {
		slug = "general-note"
	}
	_ = candidates
	return slug
}

func cleanMockTurnText(s string) string {
	return strings.TrimSpace(topicTagRe.ReplaceAllString(s, ""))
}

func singleLineStub(text string) string {
	collapsed := strings.Join(strings.Fields(text), " ")
	if collapsed == "" {
		return "curated memory"
	}
	runes := []rune(collapsed)
	if len(runes) <= MaxSummaryStubRunes {
		return collapsed
	}
	return string(runes[:MaxSummaryStubRunes-3]) + "..."
}

func splitAlphaNumWords(s string) []string {
	return strings.FieldsFunc(s, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
}

func containsAnyToken(lower string, targets ...string) bool {
	words := splitAlphaNumWords(lower)
	set := make(map[string]struct{}, len(words))
	for _, w := range words {
		set[w] = struct{}{}
	}
	for _, t := range targets {
		if _, ok := set[t]; ok {
			return true
		}
	}
	return false
}

func containsAnyWordOrPrefix(lower string, targets ...string) bool {
	for _, t := range targets {
		if strings.Contains(lower, t) {
			return true
		}
	}
	return false
}

func containsAnyPhrase(lower string, phrases ...string) bool {
	for _, p := range phrases {
		if strings.Contains(lower, p) {
			return true
		}
	}
	return false
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

var _ = utf8.RuneCountInString

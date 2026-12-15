package eval

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func buildTestMem1Binary(t *testing.T) string {
	t.Helper()
	binPath := filepath.Join(t.TempDir(), "mem1-test")
	cmd := exec.Command("go", "build", "-o", binPath, "../cmd/mem1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build mem1 binary: %v\n%s", err, string(out))
	}
	return binPath
}

func runMem1CLI(t *testing.T, binPath string, extraEnv map[string]string, args ...string) (int, string, string) {
	t.Helper()
	cmd := exec.Command(binPath, args...)
	env := []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + os.Getenv("HOME"),
	}
	for k, v := range extraEnv {
		env = append(env, k+"="+v)
	}
	cmd.Env = env

	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err == nil {
		return 0, stdout.String(), stderr.String()
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode(), stdout.String(), stderr.String()
	}
	t.Fatalf("run mem1 CLI: %v", err)
	return -1, "", ""
}

func TestEvalCLIGuardsFlagsAndResolvedConfigLogging(t *testing.T) {
	binPath := buildTestMem1Binary(t)
	emptyEnv := filepath.Join(t.TempDir(), "empty.env")
	if err := os.WriteFile(emptyEnv, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	baseEnv := map[string]string{
		"MEM1_DATABASE_URL":        "postgres://mem1:secret-db-pass@127.0.0.1:1/mem1?sslmode=disable",
		"MEM1_CURATOR_PROVIDER":    "openai_compat",
		"MEM1_CURATOR_BASE_URL":    "https://opencode.ai/zen/go/v1",
		"MEM1_CURATOR_MODEL":       "deepseek-v4-pro",
		"MEM1_CURATOR_API_KEY":     "secret-curator-key",
		"MEM1_EMBED_PROVIDER":      "openai_compat",
		"MEM1_EMBED_BASE_URL":      "https://opencode.ai/zen/go/v1",
		"MEM1_EMBED_MODEL":         "text-embedding-3-small",
		"MEM1_EMBED_SPACE_ID":      "opencode-go/text-embedding-3-small:1536",
		"MEM1_EMBED_API_KEY":       "secret-embed-key",
		"MEM1_EVAL_READER_BASE_URL": "https://opencode.ai/zen/go/v1",
		"MEM1_EVAL_READER_MODEL":   "deepseek-v4.1-flash",
		"MEM1_EVAL_READER_API_KEY": "secret-reader-key",
		"MEM1_EVAL_JUDGE_BASE_URL": "https://opencode.ai/zen/go/v1",
		"MEM1_EVAL_JUDGE_MODEL":    "deepseek-v4-pro",
		"MEM1_EVAL_JUDGE_API_KEY":  "secret-judge-key",
		"MEM1_ALLOW_NON_ZDR":       "true",
	}

	// 1. Live mode rejects mock embed provider (exit 1).
	mockEmbedEnv := copyEnvMap(baseEnv)
	mockEmbedEnv["MEM1_EMBED_PROVIDER"] = "mock"
	code, _, stderr := runMem1CLI(t, binPath, mockEmbedEnv, "--env-file="+emptyEnv, "eval")
	if code != 1 || !strings.Contains(stderr, "mock provider is forbidden in live mode") {
		t.Fatalf("expected mock embed guard exit 1, got code=%d stderr=%s", code, stderr)
	}

	// 2. Live mode rejects mock curator provider (exit 1).
	mockCurEnv := copyEnvMap(baseEnv)
	mockCurEnv["MEM1_CURATOR_PROVIDER"] = "mock"
	code, _, stderr = runMem1CLI(t, binPath, mockCurEnv, "--env-file="+emptyEnv, "eval")
	if code != 1 || !strings.Contains(stderr, "mock provider is forbidden in live mode") {
		t.Fatalf("expected mock curator guard exit 1, got code=%d stderr=%s", code, stderr)
	}

	// 3. Invalid --drain-timeout and --resume without --results-out exit 2.
	for _, args := range [][]string{
		{"--env-file=" + emptyEnv, "eval", "--drain-timeout=-5s"},
		{"--env-file=" + emptyEnv, "eval", "--drain-timeout=soon"},
		{"--env-file=" + emptyEnv, "eval", "--resume"},
	} {
		code, _, stderr = runMem1CLI(t, binPath, baseEnv, args...)
		if code != 2 {
			t.Fatalf("args %v expected exit 2, got %d (stderr=%s)", args, code, stderr)
		}
	}

	// 4. --expect-curator-base rejects misaligned curator base URL loudly (exit 1).
	wrongCurEnv := copyEnvMap(baseEnv)
	wrongCurEnv["MEM1_CURATOR_BASE_URL"] = "https://api.deepseek.com/v1"
	code, _, stderr = runMem1CLI(t, binPath, wrongCurEnv,
		"--env-file="+emptyEnv, "eval",
		"--expect-curator-base=https://opencode.ai/zen/go/v1",
	)
	if code != 1 || !strings.Contains(stderr, "--expect-curator-base") {
		t.Fatalf("expected --expect-curator-base mismatch exit 1, got code=%d stderr=%s", code, stderr)
	}

	// 5. Valid live flags parse cleanly and log resolved config to stderr without any secrets
	// before failing fast on unreachable local DB port 127.0.0.1:1.
	resOut := filepath.Join(t.TempDir(), "out.jsonl")
	code, _, stderr = runMem1CLI(t, binPath, baseEnv,
		"--env-file="+emptyEnv, "eval",
		"--raw-arm",
		"--drain-timeout=45s",
		"--results-out="+resOut,
		"--expect-curator-base=https://opencode.ai/zen/go/v1",
	)
	if code != 1 {
		t.Fatalf("expected DB-connect failure exit 1, got %d (stderr=%s)", code, stderr)
	}
	for _, want := range []string{
		`"event":"eval_resolved_config"`,
		`"curator_base_url":"https://opencode.ai/zen/go/v1"`,
		`"curator_model":"deepseek-v4-pro"`,
		`"embed_model":"text-embedding-3-small"`,
		`"embed_space_id":"opencode-go/text-embedding-3-small:1536"`,
		`"reader_model":"deepseek-v4.1-flash"`,
		`"judge_model":"deepseek-v4-pro"`,
	} {
		if !strings.Contains(stderr, want) {
			t.Fatalf("resolved config stderr missing %q:\n%s", want, stderr)
		}
	}
	for _, secret := range []string{
		"secret-curator-key",
		"secret-embed-key",
		"secret-reader-key",
		"secret-judge-key",
		"secret-db-pass",
	} {
		if strings.Contains(stderr, secret) {
			t.Fatalf("resolved config stderr leaked secret %q", secret)
		}
	}
}

func TestExitCodeForEval(t *testing.T) {
	if got := ExitCodeForEval(EvalReport{Passed: true}, nil); got != ExitCodePass {
		t.Fatalf("ExitCodeForEval pass = %d, want %d", got, ExitCodePass)
	}
	if got := ExitCodeForEval(EvalReport{Passed: false}, nil); got != ExitCodeFail {
		t.Fatalf("ExitCodeForEval gate fail = %d, want %d", got, ExitCodeFail)
	}
	if got := ExitCodeForEval(EvalReport{}, errors.New("boom")); got != ExitCodeFail {
		t.Fatalf("ExitCodeForEval fatal err = %d, want %d", got, ExitCodeFail)
	}
	if got := ExitCodeForEval(EvalReport{Incomplete: true}, ErrRunIncomplete); got != ExitCodeIncomplete {
		t.Fatalf("ExitCodeForEval incomplete = %d, want %d", got, ExitCodeIncomplete)
	}
}

func copyEnvMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func TestEvalCLIAgentModeConfigAndGuards(t *testing.T) {
	binPath := buildTestMem1Binary(t)
	emptyEnv := filepath.Join(t.TempDir(), "empty.env")
	if err := os.WriteFile(emptyEnv, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	agentEnv := map[string]string{
		"MEM1_DATABASE_URL":       "postgres://mem1:secret-db-pass@127.0.0.1:1/mem1?sslmode=disable",
		"MEM1_CHAT_MODE":          "agent",
		"MEM1_EMBED_PROVIDER":     "openai_compat",
		"MEM1_EMBED_BASE_URL":     "https://opencode.ai/zen/go/v1",
		"MEM1_EMBED_MODEL":        "text-embedding-3-small",
		"MEM1_EMBED_SPACE_ID":     "opencode-go/text-embedding-3-small:1536",
		"MEM1_EMBED_API_KEY":      "secret-embed-key",
		"MEM1_PROVIDER_SESSION_ID": "ignored-in-agent-mode",
		"MEM1_ALLOW_NON_ZDR":      "true",
	}

	// 1. Valid agent mode passes config/live validation without HTTP curator/reader/judge env vars
	// and logs agent resolved config without leaking embed/DB secrets before failing on DB connect.
	code, _, stderr := runMem1CLI(t, binPath, agentEnv, "--env-file="+emptyEnv, "eval")
	if code != 1 {
		t.Fatalf("expected DB-connect failure exit 1, got %d (stderr=%s)", code, stderr)
	}
	for _, want := range []string{
		`"event":"eval_resolved_config"`,
		`"chat_mode":"agent"`,
		`"chat_agent_provider":"antigravity"`,
		`"chat_agent_model":"gemini-4-hydrogen"`,
		`"curator_provider":"agent:antigravity"`,
		`"curator_model":"gemini-4-hydrogen"`,
		`"reader_model":"gemini-4-hydrogen"`,
		`"judge_model":"gemini-4-hydrogen"`,
		`"provider_session_id_set":false`,
		`"embed_model":"text-embedding-3-small"`,
	} {
		if !strings.Contains(stderr, want) {
			t.Fatalf("agent resolved config stderr missing %q:\n%s", want, stderr)
		}
	}
	for _, secret := range []string{"secret-embed-key", "secret-db-pass"} {
		if strings.Contains(stderr, secret) {
			t.Fatalf("resolved config stderr leaked secret %q", secret)
		}
	}

	// 2. --expect-curator-base rejects agent mode loudly (no HTTP curator base URL).
	code, _, stderr = runMem1CLI(t, binPath, agentEnv,
		"--env-file="+emptyEnv, "eval",
		"--expect-curator-base=https://opencode.ai/zen/go/v1",
	)
	if code != 1 || !strings.Contains(stderr, "MEM1_CHAT_MODE=agent") {
		t.Fatalf("expected --expect-curator-base rejection in agent mode, got code=%d stderr=%s", code, stderr)
	}

	// 3. Garbage MEM1_CHAT_MODE fails loudly.
	badModeEnv := copyEnvMap(agentEnv)
	badModeEnv["MEM1_CHAT_MODE"] = "garbage"
	code, _, stderr = runMem1CLI(t, binPath, badModeEnv, "--env-file="+emptyEnv, "eval")
	if code != 1 || !strings.Contains(stderr, "MEM1_CHAT_MODE") {
		t.Fatalf("expected MEM1_CHAT_MODE error exit 1, got code=%d stderr=%s", code, stderr)
	}

	// 4. Live agent mode still forbids mock embedder.
	mockEmbedEnv := copyEnvMap(agentEnv)
	mockEmbedEnv["MEM1_EMBED_PROVIDER"] = "mock"
	code, _, stderr = runMem1CLI(t, binPath, mockEmbedEnv, "--env-file="+emptyEnv, "eval")
	if code != 1 || !strings.Contains(stderr, "mock provider is forbidden in live mode") {
		t.Fatalf("expected mock embedder rejection in live agent mode, got code=%d stderr=%s", code, stderr)
	}
}

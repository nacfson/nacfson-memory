package config

import (
	"strings"
	"testing"
	"time"
)

func envLookup(values map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := values[k]
		return v, ok
	}
}

func baseValidServeEnv() map[string]string {
	return map[string]string{
		"MEM1_DATABASE_URL":      "postgres://mem1:mem1@127.0.0.1:5432/mem1?sslmode=disable",
		"MEM1_ADMIN_TOKEN":       "admin-secret-token",
		"MEM1_CURATOR_BASE_URL":  "https://api.openai.com/v1",
		"MEM1_CURATOR_MODEL":     "gpt-4.1-mini",
		"MEM1_CURATOR_API_KEY":   "sk-curator-key",
		"MEM1_EMBED_BASE_URL":    "https://api.openai.com/v1",
		"MEM1_EMBED_API_KEY":     "sk-embed-key",
	}
}

func TestLoadMigrateModeAllowsMissingLLMTokensAndHTTPAuth(t *testing.T) {
	cfg, err := LoadFromLookup(ModeMigrate, envLookup(map[string]string{
		"MEM1_DATABASE_URL": "postgres://mem1:mem1@127.0.0.1:5432/mem1?sslmode=disable",
	}))
	if err != nil {
		t.Fatalf("unexpected error in migrate mode: %v", err)
	}
	if cfg.EmbedDim != 1536 || cfg.ServingMaxConns != 28 || cfg.CurationMaxConns != 6 ||
		cfg.StdioServingMaxConns != 4 || cfg.StdioCurationMaxConns != 2 ||
		cfg.MaxInflight != 512 || cfg.MaxWriteBytes != 65536 || cfg.HistoryRetentionN != 20 ||
		cfg.CuratorTimeout != 30*time.Second || cfg.EmbedTimeout != 2*time.Second ||
		cfg.EmbedSpaceID != "openai/text-embedding-3-small:1536" {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if cfg.EffectiveServingMaxConns() != 28 || cfg.EffectiveCurationMaxConns() != 6 {
		t.Fatalf("unexpected effective pool sizes in migrate mode")
	}
}

func TestLoadServeValidationAndLoopbackRules(t *testing.T) {
	// Missing MEM1_ADMIN_TOKEN fails serve mode.
	env := baseValidServeEnv()
	delete(env, "MEM1_ADMIN_TOKEN")
	if _, err := LoadFromLookup(ModeServe, envLookup(env)); err == nil || !strings.Contains(err.Error(), "MEM1_ADMIN_TOKEN") {
		t.Fatalf("expected MEM1_ADMIN_TOKEN error, got %v", err)
	}

	// Loopback addresses succeed without MEM1_AGENT_TOKEN.
	for _, addr := range []string{"127.0.0.1:8787", "localhost:8787", "[::1]:8787"} {
		env = baseValidServeEnv()
		env["MEM1_HTTP_ADDR"] = addr
		if _, err := LoadFromLookup(ModeServe, envLookup(env)); err != nil {
			t.Fatalf("loopback %q failed unexpectedly: %v", addr, err)
		}
	}

	// Non-loopback bindings require MEM1_AGENT_TOKEN.
	for _, addr := range []string{":8787", "0.0.0.0:8787", "10.0.0.5:8787"} {
		env = baseValidServeEnv()
		env["MEM1_HTTP_ADDR"] = addr
		if _, err := LoadFromLookup(ModeServe, envLookup(env)); err == nil || !strings.Contains(err.Error(), "MEM1_AGENT_TOKEN") {
			t.Fatalf("non-loopback %q should fail without MEM1_AGENT_TOKEN, got %v", addr, err)
		}
		env["MEM1_AGENT_TOKEN"] = "agent-secret-token"
		if _, err := LoadFromLookup(ModeServe, envLookup(env)); err != nil {
			t.Fatalf("non-loopback %q with MEM1_AGENT_TOKEN failed: %v", addr, err)
		}
	}
}

func TestLoadMCPStdioAndReindexAndEvalModes(t *testing.T) {
	// mcp-stdio requires embedder (unless mock), NOT admin token or curator keys.
	cfg, err := LoadFromLookup(ModeMCPStdio, envLookup(map[string]string{
		"MEM1_DATABASE_URL":   "postgresql://mem1:mem1@127.0.0.1:5432/mem1",
		"MEM1_EMBED_BASE_URL": "http://127.0.0.1:11434/v1",
		"MEM1_EMBED_API_KEY":  "local-key",
	}))
	if err != nil {
		t.Fatalf("mcp-stdio failed: %v", err)
	}
	if cfg.EffectiveServingMaxConns() != 4 || cfg.EffectiveCurationMaxConns() != 2 {
		t.Fatalf("expected stdio pool sizes 4/2, got %d/%d", cfg.EffectiveServingMaxConns(), cfg.EffectiveCurationMaxConns())
	}

	// reindex passes with mock embedder.
	if _, err := LoadFromLookup(ModeReindex, envLookup(map[string]string{
		"MEM1_DATABASE_URL":   "postgres://mem1:mem1@127.0.0.1:5432/mem1",
		"MEM1_EMBED_PROVIDER": "mock",
	})); err != nil {
		t.Fatalf("reindex with mock embedder failed: %v", err)
	}

	// eval with mock providers succeeds; ValidateEvalLive fails until reader/judge set.
	evalCfg, err := LoadFromLookup(ModeEval, envLookup(map[string]string{
		"MEM1_DATABASE_URL":     "postgres://mem1:mem1@127.0.0.1:5432/mem1",
		"MEM1_CURATOR_PROVIDER": "mock",
		"MEM1_EMBED_PROVIDER":   "mock",
	}))
	if err != nil {
		t.Fatalf("eval with mock providers failed: %v", err)
	}
	if err := evalCfg.ValidateEvalLive(); err == nil {
		t.Fatalf("expected ValidateEvalLive error when reader/judge fields empty")
	}

	liveEvalCfg, err := LoadFromLookup(ModeEval, envLookup(map[string]string{
		"MEM1_DATABASE_URL":           "postgres://mem1:mem1@127.0.0.1:5432/mem1",
		"MEM1_CURATOR_PROVIDER":       "mock",
		"MEM1_EMBED_PROVIDER":         "mock",
		"MEM1_EVAL_READER_BASE_URL":   "https://api.openai.com/v1",
		"MEM1_EVAL_READER_MODEL":      "gpt-4.1-mini",
		"MEM1_EVAL_READER_API_KEY":    "sk-reader",
		"MEM1_EVAL_JUDGE_BASE_URL":    "https://api.openai.com/v1",
		"MEM1_EVAL_JUDGE_MODEL":       "gpt-4.1",
		"MEM1_EVAL_JUDGE_API_KEY":     "sk-judge",
	}))
	if err != nil {
		t.Fatalf("eval load failed: %v", err)
	}
	if err := liveEvalCfg.ValidateEvalLive(); err != nil {
		t.Fatalf("ValidateEvalLive failed on valid config: %v", err)
	}
}

func TestLoadValidationErrorsAndZDR(t *testing.T) {
	if _, err := LoadFromLookup("invalid-mode", envLookup(nil)); err == nil {
		t.Fatalf("expected error on unknown mode")
	}

	cases := []struct {
		name   string
		mutate func(map[string]string)
		want   string
	}{
		{
			name:   "missing database url",
			mutate: func(m map[string]string) { delete(m, "MEM1_DATABASE_URL") },
			want:   "MEM1_DATABASE_URL",
		},
		{
			name:   "bad database scheme",
			mutate: func(m map[string]string) { m["MEM1_DATABASE_URL"] = "mysql://root@localhost/db" },
			want:   "postgres://",
		},
		{
			name:   "embed dim != 1536",
			mutate: func(m map[string]string) { m["MEM1_EMBED_DIM"] = "768" },
			want:   "1536",
		},
		{
			name:   "negative history retention",
			mutate: func(m map[string]string) { m["MEM1_HISTORY_RETENTION_N"] = "-1" },
			want:   "MEM1_HISTORY_RETENTION_N",
		},
		{
			name:   "invalid int",
			mutate: func(m map[string]string) { m["MEM1_MAX_INFLIGHT"] = "abc" },
			want:   "MEM1_MAX_INFLIGHT",
		},
		{
			name:   "invalid bool",
			mutate: func(m map[string]string) { m["MEM1_ALLOW_NON_ZDR"] = "notabool" },
			want:   "MEM1_ALLOW_NON_ZDR",
		},
		{
			name:   "invalid duration",
			mutate: func(m map[string]string) { m["MEM1_EMBED_TIMEOUT"] = "soon" },
			want:   "MEM1_EMBED_TIMEOUT",
		},
		{
			name:   "invalid curator provider",
			mutate: func(m map[string]string) { m["MEM1_CURATOR_PROVIDER"] = "unknown" },
			want:   "MEM1_CURATOR_PROVIDER",
		},
		{
			name:   "zdr rejects openrouter free model",
			mutate: func(m map[string]string) { m["MEM1_CURATOR_MODEL"] = "meta-llama/llama:free" },
			want:   "endpoint policy",
		},
		{
			name:   "invalid http addr",
			mutate: func(m map[string]string) { m["MEM1_HTTP_ADDR"] = "not-host-port" },
			want:   "MEM1_HTTP_ADDR",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := baseValidServeEnv()
			tc.mutate(env)
			_, err := LoadFromLookup(ModeServe, envLookup(env))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got err=%v, want substring %q", err, tc.want)
			}
		})
	}

	// MEM1_ALLOW_NON_ZDR=true permits non-ZDR curator model.
	env := baseValidServeEnv()
	env["MEM1_CURATOR_BASE_URL"] = "https://openrouter.ai/api/v1"
	env["MEM1_CURATOR_MODEL"] = "meta-llama/llama:free"
	env["MEM1_ALLOW_NON_ZDR"] = "true"
	if _, err := LoadFromLookup(ModeServe, envLookup(env)); err != nil {
		t.Fatalf("expected allowNonZDR override to succeed, got %v", err)
	}
}

func TestLoadProviderSessionIDOptional(t *testing.T) {
	liveEvalEnv := func() map[string]string {
		return map[string]string{
			"MEM1_DATABASE_URL":         "postgres://mem1:mem1@127.0.0.1:5432/mem1",
			"MEM1_CURATOR_PROVIDER":     ProviderOpenAICompat,
			"MEM1_CURATOR_BASE_URL":     "https://api.openai.com/v1",
			"MEM1_CURATOR_MODEL":        "gpt-4.1-mini",
			"MEM1_CURATOR_API_KEY":      "sk-curator",
			"MEM1_EMBED_PROVIDER":       ProviderOpenAICompat,
			"MEM1_EMBED_BASE_URL":       "https://api.openai.com/v1",
			"MEM1_EMBED_API_KEY":        "sk-embed",
			"MEM1_EVAL_READER_BASE_URL": "https://api.openai.com/v1",
			"MEM1_EVAL_READER_MODEL":    "gpt-4.1-mini",
			"MEM1_EVAL_READER_API_KEY":  "sk-reader",
			"MEM1_EVAL_JUDGE_BASE_URL":  "https://api.openai.com/v1",
			"MEM1_EVAL_JUDGE_MODEL":     "gpt-4.1",
			"MEM1_EVAL_JUDGE_API_KEY":   "sk-judge",
		}
	}

	// Absent and whitespace-only values leave ProviderSessionID empty and stay valid across modes.
	for _, raw := range []string{"", "   \t  "} {
		for _, tc := range []struct {
			mode string
			env  map[string]string
		}{
			{mode: ModeMigrate, env: map[string]string{"MEM1_DATABASE_URL": "postgres://mem1:mem1@127.0.0.1:5432/mem1"}},
			{mode: ModeServe, env: baseValidServeEnv()},
			{mode: ModeEval, env: liveEvalEnv()},
		} {
			if raw != "" {
				tc.env["MEM1_PROVIDER_SESSION_ID"] = raw
			}
			cfg, err := LoadFromLookup(tc.mode, envLookup(tc.env))
			if err != nil {
				t.Fatalf("mode %s with raw=%q failed unexpectedly: %v", tc.mode, raw, err)
			}
			if cfg.ProviderSessionID != "" {
				t.Fatalf("mode %s expected empty ProviderSessionID, got %q", tc.mode, cfg.ProviderSessionID)
			}
			if tc.mode == ModeEval {
				if err := cfg.ValidateEvalLive(); err != nil {
					t.Fatalf("ValidateEvalLive failed without MEM1_PROVIDER_SESSION_ID: %v", err)
				}
			}
		}
	}

	// Non-empty value is parsed and trimmed.
	env := liveEvalEnv()
	env["MEM1_PROVIDER_SESSION_ID"] = "  mem1-eval-2026-12-14  "
	cfg, err := LoadFromLookup(ModeEval, envLookup(env))
	if err != nil {
		t.Fatalf("LoadFromLookup(ModeEval) failed: %v", err)
	}
	if cfg.ProviderSessionID != "mem1-eval-2026-12-14" {
		t.Fatalf("ProviderSessionID = %q, want %q", cfg.ProviderSessionID, "mem1-eval-2026-12-14")
	}
	if err := cfg.ValidateEvalLive(); err != nil {
		t.Fatalf("ValidateEvalLive failed with MEM1_PROVIDER_SESSION_ID set: %v", err)
	}
}

func TestLoadChatModeConfig(t *testing.T) {
	// Absent MEM1_CHAT_MODE defaults to http and retains HTTP curator/eval validation.
	httpCfg, err := LoadFromLookup(ModeServe, envLookup(baseValidServeEnv()))
	if err != nil {
		t.Fatalf("LoadFromLookup(ModeServe) failed: %v", err)
	}
	if httpCfg.ChatMode != ChatModeHTTP ||
		httpCfg.ChatAgentProvider != DefaultChatAgentProvider ||
		httpCfg.ChatAgentModel != DefaultChatAgentModel ||
		httpCfg.ChatAgentTimeout != DefaultChatAgentTimeout {
		t.Fatalf("unexpected default chat mode config: %+v", httpCfg)
	}
	if got := httpCfg.EffectiveCuratorTimeout(); got != httpCfg.CuratorTimeout {
		t.Fatalf("EffectiveCuratorTimeout() = %s, want %s in http mode", got, httpCfg.CuratorTimeout)
	}

	// Explicit MEM1_CHAT_MODE=http behaves identically to absent.
	explicitHTTPEnv := baseValidServeEnv()
	explicitHTTPEnv["MEM1_CHAT_MODE"] = "http"
	explicitHTTPCfg, err := LoadFromLookup(ModeServe, envLookup(explicitHTTPEnv))
	if err != nil {
		t.Fatalf("explicit MEM1_CHAT_MODE=http failed: %v", err)
	}
	if explicitHTTPCfg.ChatMode != ChatModeHTTP {
		t.Fatalf("ChatMode = %q, want %q", explicitHTTPCfg.ChatMode, ChatModeHTTP)
	}

	// Agent mode is rejected in serve mode so untrusted HTTP traffic cannot invoke coding agents.
	agentServeEnv := map[string]string{
		"MEM1_DATABASE_URL":   "postgres://mem1:mem1@127.0.0.1:5432/mem1",
		"MEM1_ADMIN_TOKEN":    "admin-secret-token",
		"MEM1_CHAT_MODE":      "agent",
		"MEM1_EMBED_BASE_URL": "https://api.openai.com/v1",
		"MEM1_EMBED_API_KEY":  "sk-embed-key",
	}
	if _, err := LoadFromLookup(ModeServe, envLookup(agentServeEnv)); err == nil ||
		!strings.Contains(err.Error(), "MEM1_CHAT_MODE=agent") ||
		!strings.Contains(err.Error(), "eval") {
		t.Fatalf("expected serve-mode MEM1_CHAT_MODE=agent rejection, got %v", err)
	}

	// Agent mode works in eval without HTTP curator/reader/judge or session ID,
	// while still enforcing HTTP embedder validation.
	agentDefaultEvalEnv := map[string]string{
		"MEM1_DATABASE_URL":   "postgres://mem1:mem1@127.0.0.1:5432/mem1",
		"MEM1_CHAT_MODE":      "agent",
		"MEM1_EMBED_BASE_URL": "https://api.openai.com/v1",
		"MEM1_EMBED_API_KEY":  "sk-embed-key",
	}
	agentDefaultEvalCfg, err := LoadFromLookup(ModeEval, envLookup(agentDefaultEvalEnv))
	if err != nil {
		t.Fatalf("MEM1_CHAT_MODE=agent eval defaults failed: %v", err)
	}
	if agentDefaultEvalCfg.ChatMode != ChatModeAgent ||
		agentDefaultEvalCfg.ChatAgentProvider != "antigravity" ||
		agentDefaultEvalCfg.ChatAgentModel != "gemini-4-hydrogen" ||
		agentDefaultEvalCfg.ChatAgentTimeout != 120*time.Second {
		t.Fatalf("unexpected agent defaults: %+v", agentDefaultEvalCfg)
	}

	agentEvalEnv := map[string]string{
		"MEM1_DATABASE_URL":        "postgres://mem1:mem1@127.0.0.1:5432/mem1",
		"MEM1_CHAT_MODE":           "agent",
		"MEM1_CHAT_AGENT_PROVIDER": "antigravity",
		"MEM1_CHAT_AGENT_MODEL":    "gemini-4-neon",
		"MEM1_CHAT_AGENT_TIMEOUT":  "45s",
		"MEM1_EMBED_BASE_URL":      "https://api.openai.com/v1",
		"MEM1_EMBED_API_KEY":       "sk-embed-key",
	}
	agentEvalCfg, err := LoadFromLookup(ModeEval, envLookup(agentEvalEnv))
	if err != nil {
		t.Fatalf("MEM1_CHAT_MODE=agent eval failed: %v", err)
	}
	if agentEvalCfg.ChatAgentModel != "gemini-4-neon" || agentEvalCfg.ChatAgentTimeout != 45*time.Second {
		t.Fatalf("unexpected custom agent fields: %+v", agentEvalCfg)
	}
	if got := agentEvalCfg.EffectiveCuratorTimeout(); got != 45*time.Second {
		t.Fatalf("EffectiveCuratorTimeout() = %s, want 45s in agent mode", got)
	}
	// On PR #6, runEval still builds HTTP OpenAIReader/OpenAIJudge, so ValidateEvalLive
	// must still require MEM1_EVAL_READER_* and MEM1_EVAL_JUDGE_* and enforce ZDR checks.
	if err := agentEvalCfg.ValidateEvalLive(); err == nil ||
		!strings.Contains(err.Error(), "MEM1_EVAL_READER") ||
		!strings.Contains(err.Error(), "MEM1_EVAL_JUDGE") {
		t.Fatalf("expected ValidateEvalLive to require HTTP Reader/Judge in PR #6, got %v", err)
	}
	nonZDRAgentEvalCfg := agentEvalCfg
	nonZDRAgentEvalCfg.EvalReaderBaseURL = "http://insecure.example.com/v1"
	nonZDRAgentEvalCfg.EvalReaderModel = "gpt-4o-mini"
	nonZDRAgentEvalCfg.EvalReaderAPIKey = "sk-reader"
	nonZDRAgentEvalCfg.EvalJudgeBaseURL = "https://api.openai.com/v1"
	nonZDRAgentEvalCfg.EvalJudgeModel = "gpt-4o-mini"
	nonZDRAgentEvalCfg.EvalJudgeAPIKey = "sk-judge"
	if err := nonZDRAgentEvalCfg.ValidateEvalLive(); err == nil ||
		!strings.Contains(err.Error(), "MEM1_EVAL_READER") ||
		!strings.Contains(err.Error(), "endpoint policy violation") {
		t.Fatalf("expected ZDR rejection on non-HTTPS eval reader in agent mode, got %v", err)
	}
	validAgentEvalCfg := nonZDRAgentEvalCfg
	validAgentEvalCfg.EvalReaderBaseURL = "https://api.openai.com/v1"
	if err := validAgentEvalCfg.ValidateEvalLive(); err != nil {
		t.Fatalf("expected ValidateEvalLive to pass with valid ZDR Reader/Judge in agent mode, got %v", err)
	}

	// Agent mode still requires HTTP embedder credentials.
	missingEmbedEnv := map[string]string{
		"MEM1_DATABASE_URL": "postgres://mem1:mem1@127.0.0.1:5432/mem1",
		"MEM1_CHAT_MODE":    "agent",
	}
	if _, err := LoadFromLookup(ModeEval, envLookup(missingEmbedEnv)); err == nil || !strings.Contains(err.Error(), "MEM1_EMBED_BASE_URL") {
		t.Fatalf("expected MEM1_EMBED_BASE_URL error in agent mode, got %v", err)
	}

	// Garbage MEM1_CHAT_MODE values fail validation.
	for _, badMode := range []string{"garbage", "AGENT", "paseo"} {
		badEnv := baseValidServeEnv()
		badEnv["MEM1_CHAT_MODE"] = badMode
		if _, err := LoadFromLookup(ModeServe, envLookup(badEnv)); err == nil || !strings.Contains(err.Error(), "MEM1_CHAT_MODE") {
			t.Fatalf("expected MEM1_CHAT_MODE error for %q, got %v", badMode, err)
		}
	}

	// Invalid or non-positive MEM1_CHAT_AGENT_TIMEOUT values fail validation.
	for _, badTimeout := range []string{"soon", "0s", "-5s"} {
		badEnv := map[string]string{
			"MEM1_DATABASE_URL":       "postgres://mem1:mem1@127.0.0.1:5432/mem1",
			"MEM1_CHAT_MODE":          "agent",
			"MEM1_CHAT_AGENT_TIMEOUT": badTimeout,
			"MEM1_EMBED_BASE_URL":     "https://api.openai.com/v1",
			"MEM1_EMBED_API_KEY":      "sk-embed-key",
		}
		if _, err := LoadFromLookup(ModeEval, envLookup(badEnv)); err == nil || !strings.Contains(err.Error(), "MEM1_CHAT_AGENT_TIMEOUT") {
			t.Fatalf("expected MEM1_CHAT_AGENT_TIMEOUT error for %q, got %v", badTimeout, err)
		}
	}
}

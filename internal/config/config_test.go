package config

import (
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseCodexTOMLText(t *testing.T) {
	raw := `
# Top-level defaults
model_provider = "custom-gw"
model = "gpt-5.4"
model_reasoning_effort = "high"

[model_providers.other]
base_url = "https://other.example/v1"
env_key = "OTHER_KEY"

[model_providers."custom-gw"]
base_url = "https://gw.example/v1"
env_key = "CUSTOM_GW_KEY"
wire_api = "responses"
remote_compaction = "v2"

[model_providers."custom-gw".nested]
base_url = "https://nested.example/ignored"
`
	cfg := ParseCodexTOMLText(raw)
	if cfg == nil {
		t.Fatal("expected non-nil CodexConfig")
	}
	assertPtr := func(name string, got *string, want string) {
		t.Helper()
		if got == nil || *got != want {
			var g string
			if got != nil {
				g = *got
			}
			t.Errorf("%s: got %q, want %q", name, g, want)
		}
	}
	assertPtr("ModelProvider", cfg.ModelProvider, "custom-gw")
	assertPtr("Model", cfg.Model, "gpt-5.4")
	assertPtr("ModelReasoningEffort", cfg.ModelReasoningEffort, "high")
	assertPtr("BaseURL", cfg.BaseURL, "https://gw.example/v1")
	assertPtr("EnvKey", cfg.EnvKey, "CUSTOM_GW_KEY")
	assertPtr("WireAPI", cfg.WireAPI, "responses")
	assertPtr("RemoteCompaction", cfg.RemoteCompaction, "v2")

	// Capabilities table fallback with bool remote_compaction & single-quoted TOML strings.
	capRaw := `
model_provider = 'cap-gw'
model = 'gpt-5.4-mini'

[model_providers.cap-gw]
base_url = 'https://cap.example/v1'
[model_providers.cap-gw.capabilities]
remote_compaction = true
`
	capCfg := ParseCodexTOMLText(capRaw)
	assertPtr("CapProvider", capCfg.ModelProvider, "cap-gw")
	assertPtr("CapBaseURL", capCfg.BaseURL, "https://cap.example/v1")
	assertPtr("CapRemoteCompaction", capCfg.RemoteCompaction, "true")

	// Malformed TOML returns an empty config without panicking.
	badCfg := ParseCodexTOMLText("model = [unclosed")
	if badCfg == nil || badCfg.Model != nil || badCfg.BaseURL != nil {
		t.Fatalf("expected empty CodexConfig on invalid TOML, got %#v", badCfg)
	}
}

func TestConfigMtimeCacheInvalidation(t *testing.T) {
	ClearConfigCaches()
	t.Cleanup(ClearConfigCaches)

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.toml")
	if err := os.WriteFile(cfgPath, []byte("model = \"gpt-5.3\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	fp1 := GetConfigFingerprint(cfgPath)
	cfg1 := ParseDefaultCodexConfig(cfgPath)
	if cfg1 == nil || cfg1.Model == nil || *cfg1.Model != "gpt-5.3" {
		t.Fatalf("expected gpt-5.3, got %#v", cfg1)
	}

	// Modify content and bump mtime explicitly to guarantee filesystem timestamp change.
	if err := os.WriteFile(cfgPath, []byte("model = \"gpt-5.4-turbo\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(cfgPath, future, future); err != nil {
		t.Fatal(err)
	}

	fp2 := GetConfigFingerprint(cfgPath)
	if fp1 == fp2 {
		t.Fatalf("expected config fingerprint to change: %q == %q", fp1, fp2)
	}
	cfg2 := ParseDefaultCodexConfig(cfgPath)
	if cfg2 == nil || cfg2.Model == nil || *cfg2.Model != "gpt-5.4-turbo" {
		t.Fatalf("expected updated gpt-5.4-turbo after mtime change, got %#v", cfg2)
	}

	// Removing the file invalidates cache and reports missing fingerprint.
	if err := os.Remove(cfgPath); err != nil {
		t.Fatal(err)
	}
	if fp3 := GetConfigFingerprint(cfgPath); fp3 != "missing" {
		t.Fatalf("expected missing fingerprint after removal, got %q", fp3)
	}
	if cfg3 := ParseDefaultCodexConfig(cfgPath); cfg3 != nil {
		t.Fatalf("expected nil config after file removal, got %#v", cfg3)
	}
}

func TestBuildChildEnvPathNoProxyAndSanitization(t *testing.T) {
	ClearConfigCaches()
	t.Cleanup(ClearConfigCaches)

	tmpHome := t.TempDir()
	localBin := filepath.Join(tmpHome, ".local", "bin")
	if err := os.MkdirAll(localBin, 0o755); err != nil {
		t.Fatal(err)
	}

	lanHost := netip.AddrFrom4([4]byte{10, 0, 0, 55}).String()
	cfgPath := filepath.Join(tmpHome, "config.toml")
	toml := fmt.Sprintf(`
model_provider = "lan"
[model_providers.lan]
base_url = "http://%s:8080/v1"
env_key = "LAN_TEST_KEY"
`, lanHost)
	if err := os.WriteFile(cfgPath, []byte(toml), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("HOME", tmpHome)
	t.Setenv("CODEX_MCP_CONFIG_FILE", cfgPath)
	t.Setenv("CODEX_MCP_UPSTREAM_URL", "http://box.local:9000/v1")
	t.Setenv("CODEX_MCP_MAGPIE_URL", "http://127.0.0.1:3425/v1")
	t.Setenv("LAN_TEST_KEY", "sk-super-secret-lan-key-12345")
	t.Setenv("HAPPYCLAW_INTERNAL", "should-be-stripped")
	t.Setenv("CLAUDECODE", "1")
	t.Setenv("NO_PROXY", "existing.internal")
	t.Setenv("PATH", "/usr/bin:/bin")

	envList, err := BuildChildEnv("default")
	if err != nil {
		t.Fatalf("BuildChildEnv failed: %v", err)
	}
	envMap := make(map[string]string, len(envList))
	for _, kv := range envList {
		k, v, ok := strings.Cut(kv, "=")
		if ok {
			envMap[k] = v
		}
	}

	if _, exists := envMap["HAPPYCLAW_INTERNAL"]; exists {
		t.Error("expected HAPPYCLAW_INTERNAL to be stripped from child env")
	}
	if _, exists := envMap["CLAUDECODE"]; exists {
		t.Error("expected CLAUDECODE to be stripped from child env")
	}
	if !strings.HasPrefix(envMap["PATH"], localBin+string(os.PathListSeparator)) {
		t.Errorf("expected PATH to start with %q, got %q", localBin, envMap["PATH"])
	}
	noProxy := envMap["NO_PROXY"]
	for _, want := range []string{"existing.internal", "127.0.0.1", "localhost", "::1", lanHost, "box.local"} {
		if !strings.Contains(noProxy, want) {
			t.Errorf("expected NO_PROXY %q to contain %q", noProxy, want)
		}
	}
	if envMap["no_proxy"] != noProxy {
		t.Errorf("expected no_proxy to mirror NO_PROXY")
	}
	if envMap["LAN_TEST_KEY"] != "sk-super-secret-lan-key-12345" {
		t.Errorf("expected provider env key to be preserved")
	}
}

func TestSecretCollectionAndRedaction(t *testing.T) {
	ClearConfigCaches()
	t.Cleanup(ClearConfigCaches)

	dir := t.TempDir()
	keyFile := filepath.Join(dir, "api.key")
	if err := os.WriteFile(keyFile, []byte("sk-provider-secret-987654\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	magpieFile := filepath.Join(dir, "magpie.json")
	if err := os.WriteFile(magpieFile, []byte(`{"lanKey":"magpie-secret-token-abcdef"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("CODEX_MCP_CONFIG_FILE", filepath.Join(dir, "missing.toml"))
	t.Setenv("CODEX_MCP_API_KEY_FILE", keyFile)
	t.Setenv("CODEX_MCP_MAGPIE_SETTINGS", magpieFile)
	t.Setenv("MAGPIE_API_KEY", "")
	t.Setenv("CODEX_MCP_WEBHOOK_SECRET", "whsec-very-secret-123456")
	t.Setenv("CODEX_MCP_HTTP_TOKEN", "http-bearer-secret-777777")

	sample := "keys: sk-provider-secret-987654, magpie-secret-token-abcdef, whsec-very-secret-123456, http-bearer-secret-777777, safe"
	redacted := RedactText(sample)
	for _, secret := range []string{
		"sk-provider-secret-987654",
		"magpie-secret-token-abcdef",
		"whsec-very-secret-123456",
		"http-bearer-secret-777777",
	} {
		if strings.Contains(redacted, secret) {
			t.Errorf("secret %q leaked in redacted output: %q", secret, redacted)
		}
	}
	if strings.Count(redacted, "[REDACTED]") != 4 {
		t.Errorf("expected 4 [REDACTED] replacements, got %q", redacted)
	}
}

func TestConcurrencyAndTimeoutDefaults(t *testing.T) {
	t.Setenv("CODEX_MCP_MAX_CONCURRENT_TURNS", "")
	t.Setenv("CODEX_MCP_REVIEW_RESERVED_SLOTS", "")
	t.Setenv("CODEX_MCP_QUEUE_WAIT_SEC", "")

	if got := GetMaxConcurrentTurns(); got != DefaultMaxConcurrentTurns {
		t.Errorf("default max concurrent: got %d, want %d", got, DefaultMaxConcurrentTurns)
	}
	if got := GetReviewReservedSlots(); got != DefaultReviewReservedSlots {
		t.Errorf("default review reserved: got %d, want %d", got, DefaultReviewReservedSlots)
	}
	if got := GetQueueWaitSec(); got != DefaultQueueWaitSec {
		t.Errorf("default queue wait: got %d, want %d", got, DefaultQueueWaitSec)
	}

	// Reserved slots clamped to max - 1.
	t.Setenv("CODEX_MCP_MAX_CONCURRENT_TURNS", "3")
	t.Setenv("CODEX_MCP_REVIEW_RESERVED_SLOTS", "5")
	if got := GetReviewReservedSlots(); got != 2 {
		t.Errorf("expected reserved clamped to 2 when max=3, got %d", got)
	}

	// ClampTimeout bounds [10s, MaxTimeoutSec].
	small := 1.0
	if got := ClampTimeout(&small); got != 10*time.Second {
		t.Errorf("expected 10s floor, got %v", got)
	}
	huge := 99999.0
	if got := ClampTimeout(&huge); got != time.Duration(MaxTimeoutSec)*time.Second {
		t.Errorf("expected %ds ceiling, got %v", MaxTimeoutSec, got)
	}
	if got := ClampTimeout(nil); got != time.Duration(DefaultTimeoutSec)*time.Second {
		t.Errorf("expected default %ds, got %v", DefaultTimeoutSec, got)
	}
}

func TestRuntimeSecretAndSecondarySourcesRedacted(t *testing.T) {
	ClearConfigCaches()
	ClearRuntimeSecrets()
	t.Cleanup(func() {
		ClearConfigCaches()
		ClearRuntimeSecrets()
	})

	dir := t.TempDir()
	apiKeyFile := filepath.Join(dir, "api.key")
	if err := os.WriteFile(apiKeyFile, []byte("sk-primary-file-key-111111\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	whFile := filepath.Join(dir, "wh.secret")
	if err := os.WriteFile(whFile, []byte("whsec-file-secret-222222\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	magpieFile := filepath.Join(dir, "magpie.json")
	if err := os.WriteFile(magpieFile, []byte(`{"lanKey":"magpie-file-lankey-333333"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("CODEX_MCP_CONFIG_FILE", filepath.Join(dir, "missing.toml"))
	t.Setenv("CODEX_MCP_API_KEY_FILE", apiKeyFile)
	t.Setenv("OPENAI_API_KEY", "sk-secondary-openai-444444")
	t.Setenv("CODEX_MCP_WEBHOOK_SECRET_FILE", whFile)
	t.Setenv("CODEX_MCP_WEBHOOK_SECRET", "whsec-secondary-env-555555")
	t.Setenv("CODEX_MCP_MAGPIE_SETTINGS", magpieFile)
	t.Setenv("MAGPIE_API_KEY", "magpie-env-primary-666666")
	t.Setenv("CODEX_MCP_HTTP_TOKEN", "")

	// Simulate HTTP Bearer token loaded via --token-file (not in env).
	RegisterRuntimeSecret("http-token-file-secret-777777")

	secrets := []string{
		"sk-primary-file-key-111111",
		"sk-secondary-openai-444444",
		"whsec-file-secret-222222",
		"whsec-secondary-env-555555",
		"magpie-file-lankey-333333",
		"magpie-env-primary-666666",
		"http-token-file-secret-777777",
	}
	sample := strings.Join(secrets, " | ")
	redacted := RedactText(sample)
	for _, s := range secrets {
		if strings.Contains(redacted, s) {
			t.Errorf("secret %q leaked in redacted output: %q", s, redacted)
		}
	}
}

func TestBuildChildEnvStripsDaemonSecretsAndIsolatesGateways(t *testing.T) {
	ClearConfigCaches()
	t.Cleanup(ClearConfigCaches)

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.toml")
	toml := `
model_provider = "custom"
[model_providers.custom]
base_url = "https://api.example.com/v1"
env_key = "CUSTOM_PROVIDER_SECRET"
`
	if err := os.WriteFile(cfgPath, []byte(toml), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("CODEX_MCP_CONFIG_FILE", cfgPath)
	t.Setenv("CODEX_MCP_HTTP_TOKEN", "daemon-http-token-secret")
	t.Setenv("CODEX_MCP_WEBHOOK_SECRET", "daemon-webhook-secret")
	t.Setenv("CODEX_MCP_WEBHOOK_SECRET_FILE", "/tmp/fake-wh-file")
	t.Setenv("CODEX_MCP_API_KEY_FILE", "/tmp/fake-api-key-file")
	t.Setenv("CODEX_MCP_CG_KEY_FILE", "/tmp/fake-cg-key-file")
	t.Setenv("CUSTOM_PROVIDER_SECRET", "provider-key-default-12345")
	t.Setenv("OPENAI_API_KEY", "openai-key-default-12345")
	t.Setenv("MAGPIE_API_KEY", "magpie-key-secret-12345")

	toMap := func(env []string) map[string]string {
		m := make(map[string]string, len(env))
		for _, kv := range env {
			if k, v, ok := strings.Cut(kv, "="); ok {
				m[k] = v
			}
		}
		return m
	}

	// Default gateway child: strips daemon-only vars and MAGPIE_API_KEY.
	defEnv, err := BuildChildEnv("default")
	if err != nil {
		t.Fatalf("BuildChildEnv(default): %v", err)
	}
	defMap := toMap(defEnv)
	for _, forbidden := range []string{
		"CODEX_MCP_HTTP_TOKEN",
		"CODEX_MCP_WEBHOOK_SECRET",
		"CODEX_MCP_WEBHOOK_SECRET_FILE",
		"CODEX_MCP_API_KEY_FILE",
		"CODEX_MCP_CG_KEY_FILE",
		"MAGPIE_API_KEY",
	} {
		if _, ok := defMap[forbidden]; ok {
			t.Errorf("default child env leaked %s", forbidden)
		}
	}
	if defMap["CUSTOM_PROVIDER_SECRET"] != "provider-key-default-12345" {
		t.Errorf("default child env missing CUSTOM_PROVIDER_SECRET")
	}

	// Magpie gateway child: strips daemon-only vars and default provider keys.
	magEnv, err := BuildChildEnv("magpie")
	if err != nil {
		t.Fatalf("BuildChildEnv(magpie): %v", err)
	}
	magMap := toMap(magEnv)
	for _, forbidden := range []string{
		"CODEX_MCP_HTTP_TOKEN",
		"CODEX_MCP_WEBHOOK_SECRET",
		"CODEX_MCP_WEBHOOK_SECRET_FILE",
		"CODEX_MCP_API_KEY_FILE",
		"CODEX_MCP_CG_KEY_FILE",
		"OPENAI_API_KEY",
		"CUSTOM_PROVIDER_SECRET",
	} {
		if _, ok := magMap[forbidden]; ok {
			t.Errorf("magpie child env leaked %s", forbidden)
		}
	}
	if magMap["MAGPIE_API_KEY"] != "magpie-key-secret-12345" {
		t.Errorf("magpie child env missing MAGPIE_API_KEY")
	}
}


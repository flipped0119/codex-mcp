// Package config provides dynamic mtime-cached configuration parsing,
// credential resolution, NO_PROXY derivation, and secret redaction for codex-mcp.
//
// Zero hardcoded private IPs, paths, or provider names: everything is derived
// dynamically from ~/.codex/config.toml and explicit environment variables.
package config

import (
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/BurntSushi/toml"
)

const (
	ServerName    = "codex-mcp"
	ServerVersion = "3.1.0"

	DefaultTimeoutSec = 300
	MaxTimeoutSec     = 1800
	MaxOutputChars    = 60000
	MaxEventsSummary  = 40
	MaxRecentEvents   = 25
	MaxTrackedTurns   = 100

	DefaultMaxConcurrentTurns    = 16
	DefaultReviewReservedSlots   = 4
	DefaultQueueWaitSec          = 30
	DefaultMaxReviewRoundsPerCWD = 4
	DefaultMaxExecRoundsPerCWD   = 8
	DefaultMaxTurnsPerThread     = 8
	DefaultRoundWindowSec        = 3600
	DefaultIdleTTLSec            = 1800
	DefaultDaemonIdleTTLSec      = 3600
	DefaultCatalogTTLSec         = 300
)

// CodexConfig holds dynamically parsed fields from ~/.codex/config.toml.
type CodexConfig struct {
	ModelProvider        *string `json:"model_provider"`
	Model                *string `json:"model"`
	ModelReasoningEffort *string `json:"model_reasoning_effort"`
	BaseURL              *string `json:"base_url"`
	EnvKey               *string `json:"env_key"`
	WireAPI              *string `json:"wire_api"`
	RemoteCompaction     *string `json:"remote_compaction"`
}

func homeDir() string {
	h, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return h
}

// CodexConfigFile returns the configured Codex TOML config path.
func CodexConfigFile() string {
	if v := strings.TrimSpace(os.Getenv("CODEX_MCP_CONFIG_FILE")); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv("CODEX_CONFIG_FILE")); v != "" {
		return v
	}
	return filepath.Join(homeDir(), ".codex", "config.toml")
}

// MagpieSettingsFile returns the configured Magpie settings JSON path.
func MagpieSettingsFile() string {
	if v := strings.TrimSpace(os.Getenv("CODEX_MCP_MAGPIE_SETTINGS")); v != "" {
		return v
	}
	return filepath.Join(homeDir(), ".config", "magpie", "settings.json")
}

// MagpieBaseURL returns the normalized Magpie API base URL.
func MagpieBaseURL() string {
	raw := strings.TrimSpace(os.Getenv("CODEX_MCP_MAGPIE_URL"))
	if raw == "" {
		raw = "http://127.0.0.1:3425/v1"
	}
	return strings.TrimRight(raw, "/")
}

// StateRunsDir returns the directory for persisted session NDJSON and latest snapshots.
func StateRunsDir() string {
	if v := strings.TrimSpace(os.Getenv("CODEX_MCP_STATE_DIR")); v != "" {
		return v
	}
	return filepath.Join(homeDir(), ".local", "state", "codex-mcp", "runs")
}

func isExecutableFile(p string) bool {
	st, err := os.Stat(p)
	if err != nil || st.IsDir() {
		return false
	}
	return st.Mode().Perm()&0o111 != 0
}

// ResolveCodexBin resolves the codex CLI binary path using the standard lookup order.
func ResolveCodexBin() string {
	return ResolveCodexBinFromEnv(os.Getenv)
}

// ResolveCodexBinFromEnv resolves the codex CLI binary path using a custom getenv function.
func ResolveCodexBinFromEnv(getenv func(string) string) string {
	if explicit := strings.TrimSpace(getenv("CODEX_MCP_BIN")); explicit != "" {
		return explicit
	}
	candidates := []string{
		filepath.Join(homeDir(), ".local", "share", "fnm", "aliases", "default", "bin", "codex"),
		"/opt/homebrew/bin/codex",
		"/usr/local/bin/codex",
	}
	for _, c := range candidates {
		if c != "" && isExecutableFile(c) {
			return c
		}
	}
	if found, err := exec.LookPath("codex"); err == nil && found != "" {
		return found
	}
	return "codex"
}

// ─── mtime+size cached file reader ──────────────────────────────────────────

type cachedFileEntry struct {
	mtimeNano int64
	size      int64
	raw       string
}

var (
	fileCacheMu sync.Mutex
	fileCache   = make(map[string]cachedFileEntry)
)

func readCachedRaw(filePath string) (string, bool) {
	if filePath == "" {
		return "", false
	}
	st, err := os.Stat(filePath)
	if err != nil {
		fileCacheMu.Lock()
		delete(fileCache, filePath)
		fileCacheMu.Unlock()
		return "", false
	}
	mtime := st.ModTime().UnixNano()
	size := st.Size()

	fileCacheMu.Lock()
	if prev, ok := fileCache[filePath]; ok && prev.mtimeNano == mtime && prev.size == size {
		fileCacheMu.Unlock()
		return prev.raw, true
	}
	fileCacheMu.Unlock()

	data, err := os.ReadFile(filePath)
	if err != nil {
		fileCacheMu.Lock()
		delete(fileCache, filePath)
		fileCacheMu.Unlock()
		return "", false
	}
	raw := string(data)
	fileCacheMu.Lock()
	fileCache[filePath] = cachedFileEntry{mtimeNano: mtime, size: size, raw: raw}
	fileCacheMu.Unlock()
	return raw, true
}

// ClearConfigCaches clears the mtime+size file cache.
func ClearConfigCaches() {
	fileCacheMu.Lock()
	clear(fileCache)
	fileCacheMu.Unlock()
}

// ReadTrimmedFile reads a file through the mtime cache and returns its trimmed content.
func ReadTrimmedFile(filePath string) string {
	raw, ok := readCachedRaw(filePath)
	if !ok {
		return ""
	}
	return strings.TrimSpace(raw)
}

func strPtr(s string) *string {
	if s == "" {
		return nil
	}
	v := s
	return &v
}

func formatRemoteCompaction(v any) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case bool:
		return strconv.FormatBool(x)
	default:
		return ""
	}
}

type tomlProviderCapabilities struct {
	RemoteCompaction any `toml:"remote_compaction"`
}

type tomlProviderConfig struct {
	BaseURL          string                   `toml:"base_url"`
	EnvKey           string                   `toml:"env_key"`
	WireAPI          string                   `toml:"wire_api"`
	RemoteCompaction any                      `toml:"remote_compaction"`
	Capabilities     tomlProviderCapabilities `toml:"capabilities"`
}

type tomlCodexFile struct {
	ModelProvider        string                        `toml:"model_provider"`
	Model                string                        `toml:"model"`
	ModelReasoningEffort string                        `toml:"model_reasoning_effort"`
	BaseURL              string                        `toml:"base_url"`
	EnvKey               string                        `toml:"env_key"`
	WireAPI              string                        `toml:"wire_api"`
	RemoteCompaction     any                           `toml:"remote_compaction"`
	Capabilities         tomlProviderCapabilities      `toml:"capabilities"`
	ModelProviders       map[string]tomlProviderConfig `toml:"model_providers"`
}

// ParseCodexTOMLText parses ~/.codex/config.toml using BurntSushi/toml.
func ParseCodexTOMLText(raw string) *CodexConfig {
	cfg := &CodexConfig{}
	var parsed tomlCodexFile
	if _, err := toml.Decode(raw, &parsed); err != nil {
		return cfg
	}

	cfg.ModelProvider = strPtr(strings.TrimSpace(parsed.ModelProvider))
	cfg.Model = strPtr(strings.TrimSpace(parsed.Model))
	cfg.ModelReasoningEffort = strPtr(strings.TrimSpace(parsed.ModelReasoningEffort))

	chosen := tomlProviderConfig{
		BaseURL:          parsed.BaseURL,
		EnvKey:           parsed.EnvKey,
		WireAPI:          parsed.WireAPI,
		RemoteCompaction: parsed.RemoteCompaction,
		Capabilities:     parsed.Capabilities,
	}
	if cfg.ModelProvider != nil {
		if prov, ok := parsed.ModelProviders[*cfg.ModelProvider]; ok {
			chosen = prov
		}
	}

	rc := formatRemoteCompaction(chosen.RemoteCompaction)
	if rc == "" {
		rc = formatRemoteCompaction(chosen.Capabilities.RemoteCompaction)
	}
	cfg.BaseURL = strPtr(strings.TrimSpace(chosen.BaseURL))
	cfg.EnvKey = strPtr(strings.TrimSpace(chosen.EnvKey))
	cfg.WireAPI = strPtr(strings.TrimSpace(chosen.WireAPI))
	cfg.RemoteCompaction = strPtr(rc)
	return cfg
}

// ParseDefaultCodexConfig reads and parses ~/.codex/config.toml (or custom path) via mtime cache.
func ParseDefaultCodexConfig(configFile ...string) *CodexConfig {
	p := CodexConfigFile()
	if len(configFile) > 0 && strings.TrimSpace(configFile[0]) != "" {
		p = strings.TrimSpace(configFile[0])
	}
	raw, ok := readCachedRaw(p)
	if !ok {
		return nil
	}
	return ParseCodexTOMLText(raw)
}

// GetConfigFingerprint returns a stable mtime+size fingerprint for config.toml.
func GetConfigFingerprint(configFile ...string) string {
	p := CodexConfigFile()
	if len(configFile) > 0 && strings.TrimSpace(configFile[0]) != "" {
		p = strings.TrimSpace(configFile[0])
	}
	st, err := os.Stat(p)
	if err != nil {
		return "missing"
	}
	return fmt.Sprintf("%d:%d", st.ModTime().UnixNano(), st.Size())
}

// ReadProviderAPIKey resolves the API key for the default Codex provider.
func ReadProviderAPIKey(cfg *CodexConfig) string {
	if cfg == nil {
		cfg = ParseDefaultCodexConfig()
	}
	keyFile := strings.TrimSpace(os.Getenv("CODEX_MCP_API_KEY_FILE"))
	if keyFile == "" {
		keyFile = strings.TrimSpace(os.Getenv("CODEX_MCP_CG_KEY_FILE"))
	}
	if keyFile != "" {
		if v := ReadTrimmedFile(keyFile); v != "" {
			return v
		}
	}
	if cfg != nil && cfg.EnvKey != nil {
		if envName := strings.TrimSpace(*cfg.EnvKey); envName != "" {
			if v := strings.TrimSpace(os.Getenv(envName)); v != "" {
				return v
			}
		}
	}
	if v := strings.TrimSpace(os.Getenv("OPENAI_API_KEY")); v != "" {
		return v
	}
	return ""
}

// ReadMagpieAPIKey resolves the Magpie API key from MAGPIE_API_KEY or settings.json.
func ReadMagpieAPIKey() string {
	if v := strings.TrimSpace(os.Getenv("MAGPIE_API_KEY")); v != "" {
		return v
	}
	raw, ok := readCachedRaw(MagpieSettingsFile())
	if !ok {
		return ""
	}
	var parsed struct {
		LanKey string `json:"lanKey"`
	}
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
		return ""
	}
	return strings.TrimSpace(parsed.LanKey)
}

// ReadWebhookSecret resolves the optional HMAC-SHA256 webhook signing secret.
func ReadWebhookSecret() string {
	if f := strings.TrimSpace(os.Getenv("CODEX_MCP_WEBHOOK_SECRET_FILE")); f != "" {
		return ReadTrimmedFile(f)
	}
	return strings.TrimSpace(os.Getenv("CODEX_MCP_WEBHOOK_SECRET"))
}

var (
	runtimeSecretsMu sync.RWMutex
	runtimeSecrets   []string
)

// RegisterRuntimeSecret adds an in-memory secret (such as a token loaded from --token-file)
// so CollectSecretsToRedact and RedactText always mask it.
func RegisterRuntimeSecret(secret string) {
	s := strings.TrimSpace(secret)
	if len(s) < 8 {
		return
	}
	runtimeSecretsMu.Lock()
	defer runtimeSecretsMu.Unlock()
	for _, existing := range runtimeSecrets {
		if existing == s {
			return
		}
	}
	runtimeSecrets = append(runtimeSecrets, s)
}

// ClearRuntimeSecrets clears registered runtime secrets (primarily for test isolation).
func ClearRuntimeSecrets() {
	runtimeSecretsMu.Lock()
	runtimeSecrets = nil
	runtimeSecretsMu.Unlock()
}

// CollectSecretsToRedact returns all configured secrets (length >= 8) for redaction,
// including all non-empty file/env sources and runtime-registered secrets.
func CollectSecretsToRedact() []string {
	var secrets []string
	seen := make(map[string]bool)
	add := func(s string) {
		s = strings.TrimSpace(s)
		if len(s) >= 8 && !seen[s] {
			seen[s] = true
			secrets = append(secrets, s)
		}
	}

	cfg := ParseDefaultCodexConfig()
	// All provider API key sources (not just the first winning source).
	if f := strings.TrimSpace(os.Getenv("CODEX_MCP_API_KEY_FILE")); f != "" {
		add(ReadTrimmedFile(f))
	}
	if f := strings.TrimSpace(os.Getenv("CODEX_MCP_CG_KEY_FILE")); f != "" {
		add(ReadTrimmedFile(f))
	}
	if cfg != nil && cfg.EnvKey != nil {
		if envName := strings.TrimSpace(*cfg.EnvKey); envName != "" {
			add(os.Getenv(envName))
		}
	}
	add(os.Getenv("OPENAI_API_KEY"))

	// All Magpie key sources.
	add(os.Getenv("MAGPIE_API_KEY"))
	if raw, ok := readCachedRaw(MagpieSettingsFile()); ok {
		var parsed struct {
			LanKey string `json:"lanKey"`
		}
		if json.Unmarshal([]byte(raw), &parsed) == nil {
			add(parsed.LanKey)
		}
	}

	// All webhook secret sources.
	if f := strings.TrimSpace(os.Getenv("CODEX_MCP_WEBHOOK_SECRET_FILE")); f != "" {
		add(ReadTrimmedFile(f))
	}
	add(os.Getenv("CODEX_MCP_WEBHOOK_SECRET"))

	// HTTP Bearer token from env or registered runtime secrets (e.g. --token-file).
	add(os.Getenv("CODEX_MCP_HTTP_TOKEN"))
	runtimeSecretsMu.RLock()
	for _, rs := range runtimeSecrets {
		add(rs)
	}
	runtimeSecretsMu.RUnlock()

	return secrets
}

// RedactText replaces all secret substrings with [REDACTED].
func RedactText(text string, secretsOverride ...[]string) string {
	if text == "" {
		return ""
	}
	var secrets []string
	if len(secretsOverride) > 0 {
		secrets = secretsOverride[0]
	} else {
		secrets = CollectSecretsToRedact()
	}
	out := text
	for _, s := range secrets {
		if s != "" && strings.Contains(out, s) {
			out = strings.ReplaceAll(out, s, "[REDACTED]")
		}
	}
	return out
}

// TruncateText truncates text safely on UTF-8 rune boundaries to maxChars runes.
func TruncateText(text string, maxChars int) string {
	if maxChars <= 0 {
		maxChars = MaxOutputChars
	}
	total := utf8.RuneCountInString(text)
	if total <= maxChars {
		return text
	}
	runes := []rune(text)
	omitted := total - maxChars
	return fmt.Sprintf("%s\n\n...[truncated %d chars]", string(runes[:maxChars]), omitted)
}

// TruncateInline truncates an inline string to maxChars runes cleanly.
func TruncateInline(text string, maxChars int) string {
	if maxChars <= 0 || utf8.RuneCountInString(text) <= maxChars {
		return text
	}
	runes := []rune(text)
	return string(runes[:maxChars])
}

// TOMLString formats a Go string as a valid TOML basic string literal.
func TOMLString(value string) string {
	b, err := json.Marshal(value)
	if err != nil {
		return strconv.Quote(value)
	}
	return string(b)
}

// IsLoopbackHostname reports whether hostname is a loopback host literal.
func IsLoopbackHostname(hostname string) bool {
	h := strings.ToLower(strings.TrimSpace(hostname))
	h = strings.TrimPrefix(strings.TrimSuffix(h, "]"), "[")
	if h == "localhost" {
		return true
	}
	if ip := net.ParseIP(h); ip != nil {
		return ip.IsLoopback()
	}
	return false
}

// IsLocalOrPrivateHost reports whether hostname is loopback, RFC1918/private IP, link-local, or .local.
func IsLocalOrPrivateHost(hostname string) bool {
	h := strings.ToLower(strings.TrimSpace(hostname))
	h = strings.TrimPrefix(strings.TrimSuffix(h, "]"), "[")
	if IsLoopbackHostname(h) {
		return true
	}
	if strings.HasSuffix(h, ".local") {
		return true
	}
	if ip := net.ParseIP(h); ip != nil {
		return ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast()
	}
	return false
}

func extractHostname(rawURL string) string {
	if strings.TrimSpace(rawURL) == "" {
		return ""
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return strings.ToLower(u.Hostname())
}

// ValidateDirectory resolves rawCwd relative to defaultCwd and verifies it is an existing directory.
func ValidateDirectory(rawCwd, defaultCwd string) (string, error) {
	base := defaultCwd
	if strings.TrimSpace(base) == "" {
		var err error
		base, err = os.Getwd()
		if err != nil {
			base = "."
		}
	}
	base, err := filepath.Abs(base)
	if err != nil {
		return "", fmt.Errorf("failed to resolve base directory: %w", err)
	}
	target := base
	if strings.TrimSpace(rawCwd) != "" {
		if filepath.IsAbs(rawCwd) {
			target = filepath.Clean(rawCwd)
		} else {
			target = filepath.Join(base, rawCwd)
		}
	}
	st, err := os.Stat(target)
	if err != nil {
		return "", fmt.Errorf("Working directory does not exist: %s", target)
	}
	if !st.IsDir() {
		return "", fmt.Errorf("Working directory is not a directory: %s", target)
	}
	return target, nil
}

// ClampTimeout clamps an optional timeout in seconds into [10s, MaxTimeoutSec].
func ClampTimeout(rawSec *float64) time.Duration {
	sec := DefaultTimeoutSec
	if rawSec != nil && *rawSec > 0 {
		v := int(*rawSec)
		if v < 10 {
			v = 10
		}
		if v > MaxTimeoutSec {
			v = MaxTimeoutSec
		}
		sec = v
	}
	return time.Duration(sec) * time.Second
}

// GetIdleTTL returns the app-server idle auto-reclaim duration (0 disables).
func GetIdleTTL() time.Duration {
	raw := strings.TrimSpace(os.Getenv("CODEX_MCP_IDLE_TTL_SEC"))
	if raw == "0" {
		return 0
	}
	if v, err := strconv.Atoi(raw); err == nil && v >= 30 {
		return time.Duration(v) * time.Second
	}
	return time.Duration(DefaultIdleTTLSec) * time.Second
}

// GetDaemonIdleTTL returns the daemon idle auto-exit duration (0 disables).
func GetDaemonIdleTTL() time.Duration {
	raw := strings.TrimSpace(os.Getenv("CODEX_MCP_DAEMON_IDLE_TTL_SEC"))
	if raw == "0" {
		return 0
	}
	if v, err := strconv.Atoi(raw); err == nil && v >= 1 {
		return time.Duration(v) * time.Second
	}
	return time.Duration(DefaultDaemonIdleTTLSec) * time.Second
}

// GetMaxConcurrentTurns returns the global concurrent turn limit (1..64, default 16).
func GetMaxConcurrentTurns() int {
	raw := strings.TrimSpace(os.Getenv("CODEX_MCP_MAX_CONCURRENT_TURNS"))
	if v, err := strconv.Atoi(raw); err == nil && v >= 1 && v <= 64 {
		return v
	}
	return DefaultMaxConcurrentTurns
}

// GetReviewReservedSlots returns the number of slots reserved for review fast-lane (0..max-1, default 4).
func GetReviewReservedSlots() int {
	maxSlots := GetMaxConcurrentTurns()
	if maxSlots <= 1 {
		return 0
	}
	reserved := DefaultReviewReservedSlots
	raw := strings.TrimSpace(os.Getenv("CODEX_MCP_REVIEW_RESERVED_SLOTS"))
	if raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v >= 0 {
			reserved = v
		}
	}
	if reserved >= maxSlots {
		reserved = maxSlots - 1
	}
	if reserved < 0 {
		reserved = 0
	}
	return reserved
}

// GetQueueWaitSec returns the default concurrency slot queue wait seconds (0..120, default 30).
func GetQueueWaitSec() int {
	raw := strings.TrimSpace(os.Getenv("CODEX_MCP_QUEUE_WAIT_SEC"))
	if raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v >= 0 && v <= 120 {
			return v
		}
	}
	return DefaultQueueWaitSec
}

// GetCatalogTTL returns the model catalog cache TTL duration (10s..86400s, default 300s).
func GetCatalogTTL() time.Duration {
	raw := strings.TrimSpace(os.Getenv("CODEX_MCP_CATALOG_TTL_SEC"))
	if v, err := strconv.Atoi(raw); err == nil && v >= 10 && v <= 86400 {
		return time.Duration(v) * time.Second
	}
	return time.Duration(DefaultCatalogTTLSec) * time.Second
}

// GetMaxReviewRoundsPerCWD returns the max codex_review rounds per cwd within
// the rolling window (0 disables, default 4).
func GetMaxReviewRoundsPerCWD() int {
	raw := strings.TrimSpace(os.Getenv("CODEX_MCP_MAX_REVIEW_ROUNDS_PER_CWD"))
	if raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v >= 0 && v <= 1000 {
			return v
		}
	}
	return DefaultMaxReviewRoundsPerCWD
}

// GetMaxExecRoundsPerCWD returns the max codex_exec starts per cwd within
// the rolling window (0 disables, default 8).
func GetMaxExecRoundsPerCWD() int {
	raw := strings.TrimSpace(os.Getenv("CODEX_MCP_MAX_EXEC_ROUNDS_PER_CWD"))
	if raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v >= 0 && v <= 1000 {
			return v
		}
	}
	return DefaultMaxExecRoundsPerCWD
}

// GetMaxTurnsPerThread returns the max total turns (exec + resume) per Codex
// thread/session_id (0 disables, default 8).
func GetMaxTurnsPerThread() int {
	raw := strings.TrimSpace(os.Getenv("CODEX_MCP_MAX_TURNS_PER_THREAD"))
	if raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v >= 0 && v <= 1000 {
			return v
		}
	}
	return DefaultMaxTurnsPerThread
}

// GetRoundWindow returns the rolling time window for per-cwd round limits
// (60s..86400s, default 3600s).
func GetRoundWindow() time.Duration {
	raw := strings.TrimSpace(os.Getenv("CODEX_MCP_ROUND_WINDOW_SEC"))
	if raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v >= 60 && v <= 86400 {
			return time.Duration(v) * time.Second
		}
	}
	return time.Duration(DefaultRoundWindowSec) * time.Second
}

// BuildChildEnv constructs the sanitized child environment for codex app-server.
func BuildChildEnv(gateway string) ([]string, error) {
	daemonOnlyEnv := map[string]bool{
		"CLAUDECODE":                    true,
		"XPC_FLAGS":                     true,
		"CODEX_MCP_HTTP_TOKEN":          true,
		"CODEX_MCP_WEBHOOK_SECRET":      true,
		"CODEX_MCP_WEBHOOK_SECRET_FILE": true,
		"CODEX_MCP_API_KEY_FILE":        true,
		"CODEX_MCP_CG_KEY_FILE":         true,
	}
	envMap := make(map[string]string)
	for _, kv := range os.Environ() {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		if strings.HasPrefix(k, "HAPPYCLAW_") || daemonOnlyEnv[k] {
			continue
		}
		envMap[k] = v
	}

	var pathParts []string
	seenPath := make(map[string]bool)
	addPath := func(dir string) {
		dir = strings.TrimSpace(dir)
		if dir == "" || dir == "." || seenPath[dir] {
			return
		}
		seenPath[dir] = true
		pathParts = append(pathParts, dir)
	}

	localBin := filepath.Join(homeDir(), ".local", "bin")
	if st, err := os.Stat(localBin); err == nil && st.IsDir() {
		addPath(localBin)
	}
	codexBin := ResolveCodexBin()
	if strings.Contains(codexBin, string(os.PathSeparator)) {
		addPath(filepath.Dir(codexBin))
	}
	currentPath := envMap["PATH"]
	if currentPath == "" {
		currentPath = "/usr/bin:/bin"
	}
	for _, p := range filepath.SplitList(currentPath) {
		addPath(p)
	}
	envMap["PATH"] = strings.Join(pathParts, string(os.PathListSeparator))

	cfg := ParseDefaultCodexConfig()
	noProxySeen := make(map[string]bool)
	var noProxyList []string
	addNoProxy := func(h string) {
		h = strings.TrimSpace(h)
		if h == "" || noProxySeen[h] {
			return
		}
		noProxySeen[h] = true
		noProxyList = append(noProxyList, h)
	}
	existingNoProxy := envMap["NO_PROXY"]
	if existingNoProxy == "" {
		existingNoProxy = envMap["no_proxy"]
	}
	for _, entry := range strings.Split(existingNoProxy, ",") {
		addNoProxy(entry)
	}
	for _, host := range []string{"127.0.0.1", "localhost", "::1"} {
		addNoProxy(host)
	}
	var cfgBaseURL string
	if cfg != nil && cfg.BaseURL != nil {
		cfgBaseURL = *cfg.BaseURL
	}
	for _, rawURL := range []string{
		cfgBaseURL,
		strings.TrimSpace(os.Getenv("CODEX_MCP_UPSTREAM_URL")),
		MagpieBaseURL(),
	} {
		if h := extractHostname(rawURL); h != "" && IsLocalOrPrivateHost(h) {
			addNoProxy(h)
		}
	}
	noProxyValue := strings.Join(noProxyList, ",")
	envMap["NO_PROXY"] = noProxyValue
	envMap["no_proxy"] = noProxyValue

	if gateway == "magpie" {
		// Prevent default-gateway provider keys from leaking into Magpie child processes.
		delete(envMap, "OPENAI_API_KEY")
		if cfg != nil && cfg.EnvKey != nil {
			if k := strings.TrimSpace(*cfg.EnvKey); k != "" && k != "MAGPIE_API_KEY" {
				delete(envMap, k)
			}
		}
		magpieKey := ReadMagpieAPIKey()
		if magpieKey == "" {
			return nil, fmt.Errorf("Magpie gateway selected, but no key found in MAGPIE_API_KEY or %s (lanKey)", MagpieSettingsFile())
		}
		envMap["MAGPIE_API_KEY"] = magpieKey
	} else {
		targetEnvKey := "OPENAI_API_KEY"
		if cfg != nil && cfg.EnvKey != nil && strings.TrimSpace(*cfg.EnvKey) != "" {
			targetEnvKey = strings.TrimSpace(*cfg.EnvKey)
		}
		// Prevent MAGPIE_API_KEY from leaking into default-gateway child processes
		// unless explicitly configured as the provider's env_key.
		if targetEnvKey != "MAGPIE_API_KEY" {
			delete(envMap, "MAGPIE_API_KEY")
		}
		if providerKey := ReadProviderAPIKey(cfg); providerKey != "" {
			envMap[targetEnvKey] = providerKey
		}
	}

	out := make([]string, 0, len(envMap))
	for k, v := range envMap {
		out = append(out, k+"="+v)
	}
	return out, nil
}

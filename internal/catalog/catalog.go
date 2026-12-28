// Package catalog implements TTL-cached model catalog discovery for default
// OpenAI-compatible gateways and local Magpie gateways.
package catalog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/flipped0119/codex-mcp/internal/config"
)

const catalogHTTPTimeout = 4 * time.Second

// DefaultGatewayCatalog represents the /models discovery response for the default gateway.
type DefaultGatewayCatalog struct {
	Reachable   bool     `json:"reachable"`
	Status      int      `json:"status,omitempty"`
	TotalModels int      `json:"total_models,omitempty"`
	CodexModels []string `json:"codex_models,omitempty"`
	Error       string   `json:"error,omitempty"`
	Cached      bool     `json:"cached,omitempty"`
}

// MagpieModelEntry describes a single model from Magpie's /v1/codex/models catalog.
type MagpieModelEntry struct {
	Slug                     string   `json:"slug"`
	DisplayName              string   `json:"display_name"`
	DefaultReasoningLevel    *string  `json:"default_reasoning_level"`
	SupportedReasoningLevels []string `json:"supported_reasoning_levels"`
}

// MagpieCatalog represents the Magpie model catalog discovery response.
type MagpieCatalog struct {
	Reachable   bool               `json:"reachable"`
	Status      int                `json:"status,omitempty"`
	TotalModels int                `json:"total_models,omitempty"`
	Models      []MagpieModelEntry `json:"models,omitempty"`
	CatalogHash string             `json:"catalog_hash,omitempty"`
	Error       string             `json:"error,omitempty"`
	Cached      bool               `json:"cached,omitempty"`
}

var (
	cacheMu sync.Mutex

	defaultCacheKey     string
	defaultCacheExpires time.Time
	defaultCacheVal     *DefaultGatewayCatalog

	magpieCacheURL     string
	magpieCacheExpires time.Time
	magpieCacheVal     *MagpieCatalog
	magpieCacheRaw     []byte
	magpieCacheHash    string
)

var (
	excludeModelRe = regexp.MustCompile(`(?i)image|video|tts|whisper|embed|moderation|audio`)
	codexModelRe   = regexp.MustCompile(`(?i)^(gpt|codex|o[1-9])`)
	magpieSkipRe   = regexp.MustCompile(`(?i)image|video|nano-banana`)
)

// IsCodexTextModelID reports whether an OpenAI model ID is a text/Codex model.
func IsCodexTextModelID(id string) bool {
	if id == "" {
		return false
	}
	if excludeModelRe.MatchString(id) {
		return false
	}
	return codexModelRe.MatchString(id)
}

func fetchWithTimeout(ctx context.Context, rawURL string, authBearer string) (status int, body []byte, err error) {
	reqCtx, cancel := context.WithTimeout(ctx, catalogHTTPTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, rawURL, nil)
	if err != nil {
		return 0, nil, err
	}
	if authBearer != "" {
		req.Header.Set("Authorization", "Bearer "+authBearer)
	}
	client := &http.Client{Timeout: catalogHTTPTimeout}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, data, nil
}

// DiscoverDefaultGatewayModels fetches and caches /models from the default upstream gateway.
func DiscoverDefaultGatewayModels(ctx context.Context, baseURL string, forceRefresh bool) *DefaultGatewayCatalog {
	normalized := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if normalized == "" {
		return &DefaultGatewayCatalog{
			Reachable: false,
			Error:     "no upstream base_url configured",
		}
	}

	now := time.Now()
	cacheMu.Lock()
	if !forceRefresh && defaultCacheKey == normalized && defaultCacheVal != nil && now.Before(defaultCacheExpires) {
		cp := *defaultCacheVal
		cp.Cached = true
		cacheMu.Unlock()
		return &cp
	}
	cacheMu.Unlock()

	cfg := config.ParseDefaultCodexConfig()
	key := config.ReadProviderAPIKey(cfg)
	status, body, err := fetchWithTimeout(ctx, normalized+"/models", key)
	if err != nil {
		return &DefaultGatewayCatalog{
			Reachable: false,
			Error:     err.Error(),
		}
	}

	var parsed struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	_ = json.Unmarshal(body, &parsed)

	allCount := 0
	var codexModels []string
	for _, m := range parsed.Data {
		if m.ID == "" {
			continue
		}
		allCount++
		if IsCodexTextModelID(m.ID) {
			codexModels = append(codexModels, m.ID)
		}
	}
	sort.Strings(codexModels)
	if codexModels == nil {
		codexModels = []string{}
	}

	val := &DefaultGatewayCatalog{
		Reachable:   true,
		Status:      status,
		TotalModels: allCount,
		CodexModels: codexModels,
	}

	cacheMu.Lock()
	defaultCacheKey = normalized
	defaultCacheVal = val
	defaultCacheExpires = time.Now().Add(config.GetCatalogTTL())
	cacheMu.Unlock()

	cp := *val
	return &cp
}

// DiscoverMagpieModels fetches and caches /codex/models from the configured Magpie gateway.
func DiscoverMagpieModels(ctx context.Context, forceRefresh bool) *MagpieCatalog {
	baseURL := config.MagpieBaseURL()
	now := time.Now()

	cacheMu.Lock()
	if !forceRefresh && magpieCacheURL == baseURL && magpieCacheVal != nil && now.Before(magpieCacheExpires) {
		cp := *magpieCacheVal
		cp.CatalogHash = magpieCacheHash
		cp.Cached = true
		cacheMu.Unlock()
		return &cp
	}
	cacheMu.Unlock()

	key := config.ReadMagpieAPIKey()
	status, body, err := fetchWithTimeout(ctx, baseURL+"/codex/models", key)
	if err != nil {
		return &MagpieCatalog{
			Reachable: false,
			Error:     err.Error(),
		}
	}

	var parsed struct {
		Models []struct {
			Slug                     string            `json:"slug"`
			DisplayName              string            `json:"display_name"`
			DefaultReasoningLevel    *string           `json:"default_reasoning_level"`
			SupportedReasoningLevels []json.RawMessage `json:"supported_reasoning_levels"`
		} `json:"models"`
	}
	_ = json.Unmarshal(body, &parsed)

	models := make([]MagpieModelEntry, 0, len(parsed.Models))
	for _, m := range parsed.Models {
		if m.Slug == "" || magpieSkipRe.MatchString(m.Slug) {
			continue
		}
		display := m.DisplayName
		if display == "" {
			display = m.Slug
		}
		levels := make([]string, 0, len(m.SupportedReasoningLevels))
		for _, rawLvl := range m.SupportedReasoningLevels {
			var s string
			if json.Unmarshal(rawLvl, &s) == nil && s != "" {
				levels = append(levels, s)
				continue
			}
			var obj struct {
				Effort string `json:"effort"`
			}
			if json.Unmarshal(rawLvl, &obj) == nil && obj.Effort != "" {
				levels = append(levels, obj.Effort)
			}
		}
		models = append(models, MagpieModelEntry{
			Slug:                     m.Slug,
			DisplayName:              display,
			DefaultReasoningLevel:    m.DefaultReasoningLevel,
			SupportedReasoningLevels: levels,
		})
	}

	var hash string
	var rawCopy []byte
	if len(parsed.Models) > 0 {
		sum := sha256.Sum256(body)
		hash = hex.EncodeToString(sum[:])[:16]
		rawCopy = append([]byte(nil), body...)
	}

	val := &MagpieCatalog{
		Reachable:   true,
		Status:      status,
		TotalModels: len(parsed.Models),
		Models:      models,
		CatalogHash: hash,
	}

	cacheMu.Lock()
	magpieCacheURL = baseURL
	magpieCacheVal = val
	magpieCacheRaw = rawCopy
	magpieCacheHash = hash
	magpieCacheExpires = time.Now().Add(config.GetCatalogTTL())
	cacheMu.Unlock()

	cp := *val
	return &cp
}

// EnsureMagpieCatalogFile writes the latest Magpie catalog atomically (0600) into tmpDir.
func EnsureMagpieCatalogFile(ctx context.Context, tmpDir string, forceRefresh bool) (filePath string, hash string, err error) {
	DiscoverMagpieModels(ctx, forceRefresh)

	cacheMu.Lock()
	raw := magpieCacheRaw
	h := magpieCacheHash
	cacheMu.Unlock()

	if len(raw) == 0 {
		return "", "", nil
	}

	catalogPath := filepath.Join(tmpDir, "magpie-codex-models.json")
	tmpFile := catalogPath + ".tmp"
	if err := os.WriteFile(tmpFile, raw, 0o600); err != nil {
		return "", "", fmt.Errorf("write magpie catalog temp file: %w", err)
	}
	if err := os.Rename(tmpFile, catalogPath); err != nil {
		_ = os.Remove(tmpFile)
		return "", "", fmt.Errorf("rename magpie catalog file: %w", err)
	}
	return catalogPath, h, nil
}

// ClearCatalogCaches resets cached gateway catalogs.
func ClearCatalogCaches() {
	cacheMu.Lock()
	defaultCacheKey = ""
	defaultCacheExpires = time.Time{}
	defaultCacheVal = nil
	magpieCacheURL = ""
	magpieCacheExpires = time.Time{}
	magpieCacheVal = nil
	magpieCacheRaw = nil
	magpieCacheHash = ""
	cacheMu.Unlock()
}

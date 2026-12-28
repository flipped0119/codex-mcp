package daemon

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"time"

	mcpgoserver "github.com/mark3labs/mcp-go/server"

	"github.com/flipped0119/codex-mcp/internal/config"
	"github.com/flipped0119/codex-mcp/internal/mcp"
)

const maxHTTPBodyBytes = 32 * 1024 * 1024

// HTTPConfig configures the Streamable HTTP MCP listener.
type HTTPConfig struct {
	Addr        string
	TokenFile   string
	BaseContext context.Context
}

// HTTPTransport serves Streamable HTTP MCP (/mcp) via mark3labs/mcp-go and /healthz.
type HTTPTransport struct {
	mcpServer      *mcp.Server
	addr           string
	token          string
	isLoopbackBind bool
	ln             net.Listener
	boundAddr      string
	httpServer     *http.Server
	streamable     *mcpgoserver.StreamableHTTPServer
	inflight       atomic.Int64
}

func isAllowNonLoopbackEnabled() bool {
	v := strings.TrimSpace(os.Getenv("CODEX_MCP_HTTP_ALLOW_NON_LOOPBACK"))
	return v == "1" || strings.EqualFold(v, "true")
}

func validateHTTPAddr(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid --http address %q (expected host:port): %w", addr, err)
	}
	if isAllowNonLoopbackEnabled() {
		return nil
	}
	if host == "" || !config.IsLoopbackHostname(host) {
		return fmt.Errorf("refusing non-loopback HTTP bind address %q (use 127.0.0.1:<port> or [::1]:<port>, or set CODEX_MCP_HTTP_ALLOW_NON_LOOPBACK=1)", addr)
	}
	return nil
}

func resolveHTTPToken(tokenFile string) (string, error) {
	if tf := strings.TrimSpace(tokenFile); tf != "" {
		data, err := os.ReadFile(tf)
		if err != nil {
			return "", fmt.Errorf("failed to read --token-file %s: %w", tf, err)
		}
		tok := strings.TrimSpace(string(data))
		if tok == "" {
			return "", fmt.Errorf("--token-file %s is empty", tf)
		}
		return tok, nil
	}
	return strings.TrimSpace(os.Getenv("CODEX_MCP_HTTP_TOKEN")), nil
}

// NewHTTPTransport validates config and constructs a Streamable HTTP MCP server backed by mcp-go.
func NewHTTPTransport(srv *mcp.Server, cfg HTTPConfig) (*HTTPTransport, error) {
	if err := validateHTTPAddr(cfg.Addr); err != nil {
		return nil, err
	}
	tok, err := resolveHTTPToken(cfg.TokenFile)
	if err != nil {
		return nil, err
	}
	if isAllowNonLoopbackEnabled() && tok == "" {
		return nil, errors.New("refusing HTTP transport with CODEX_MCP_HTTP_ALLOW_NON_LOOPBACK enabled without a Bearer token (provide --token-file or CODEX_MCP_HTTP_TOKEN)")
	}
	if tok != "" {
		config.RegisterRuntimeSecret(tok)
	}

	bindHost, _, _ := net.SplitHostPort(cfg.Addr)
	isLoopbackBind := bindHost != "" && config.IsLoopbackHostname(bindHost)

	ht := &HTTPTransport{
		mcpServer:      srv,
		addr:           cfg.Addr,
		token:          tok,
		isLoopbackBind: isLoopbackBind,
	}

	mux := http.NewServeMux()
	ht.httpServer = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		// MUST be 0 so long 180s-300s SSE polls are never severed by Go's WriteTimeout.
		WriteTimeout: 0,
	}
	if cfg.BaseContext != nil {
		baseCtx := cfg.BaseContext
		ht.httpServer.BaseContext = func(net.Listener) context.Context {
			return baseCtx
		}
	}

	ht.streamable = mcpgoserver.NewStreamableHTTPServer(
		srv.MCPServer(),
		mcpgoserver.WithEndpointPath("/mcp"),
		mcpgoserver.WithStateful(true),
		mcpgoserver.WithHeartbeatInterval(15*time.Second),
		mcpgoserver.WithSessionIdleTTL(2*time.Hour),
		mcpgoserver.WithMaxRequestBodyBytes(maxHTTPBodyBytes),
		mcpgoserver.WithStreamableHTTPServer(ht.httpServer),
		mcpgoserver.WithHTTPContextFunc(func(ctx context.Context, r *http.Request) context.Context {
			if cwd := strings.TrimSpace(r.Header.Get("X-Client-Cwd")); cwd != "" {
				return mcp.WithClientCWD(ctx, cwd)
			}
			return ctx
		}),
		mcpgoserver.WithStreamableHTTPLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	)

	mux.HandleFunc("/healthz", ht.handleHealthz)
	mux.Handle("/mcp", ht.mcpMiddleware(ht.streamable))
	return ht, nil
}

// Listen binds the TCP socket for the HTTP transport.
func (h *HTTPTransport) Listen() error {
	ln, err := net.Listen("tcp", h.addr)
	if err != nil {
		return err
	}
	h.ln = ln
	h.boundAddr = ln.Addr().String()
	return nil
}

// BoundAddr returns the actual bound host:port string.
func (h *HTTPTransport) BoundAddr() string {
	return h.boundAddr
}

// Serve runs the HTTP server loop until Shutdown is called.
func (h *HTTPTransport) Serve() error {
	if h.ln == nil {
		return errors.New("HTTP transport not listening")
	}
	err := h.httpServer.Serve(h.ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// InflightCount returns the number of currently active HTTP requests and SSE streams.
func (h *HTTPTransport) InflightCount() int64 {
	return h.inflight.Load()
}

// Shutdown gracefully closes SSE streams, active sessions, and the HTTP server.
func (h *HTTPTransport) Shutdown(ctx context.Context) error {
	return h.streamable.Shutdown(ctx)
}

func (h *HTTPTransport) checkAuth(w http.ResponseWriter, r *http.Request) bool {
	if h.token == "" {
		return true
	}
	auth := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if !strings.HasPrefix(auth, prefix) {
		writeHTTPJSON(w, http.StatusUnauthorized, map[string]any{"error": "missing or invalid Bearer token"})
		return false
	}
	provided := strings.TrimSpace(strings.TrimPrefix(auth, prefix))
	if subtle.ConstantTimeCompare([]byte(provided), []byte(h.token)) != 1 {
		writeHTTPJSON(w, http.StatusUnauthorized, map[string]any{"error": "invalid Bearer token"})
		return false
	}
	return true
}

func extractRequestHostname(hostPort string) string {
	h := strings.TrimSpace(hostPort)
	if h == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(h); err == nil {
		return strings.TrimPrefix(strings.TrimSuffix(host, "]"), "[")
	}
	return strings.TrimPrefix(strings.TrimSuffix(h, "]"), "[")
}

func isOriginAllowed(rawOrigin string) bool {
	origin := strings.TrimSpace(rawOrigin)
	if origin == "" {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return false
	}
	if config.IsLoopbackHostname(u.Hostname()) {
		return true
	}
	normalizedOrigin := strings.ToLower(u.Scheme + "://" + u.Host)
	originHost := strings.ToLower(u.Hostname())
	for _, entry := range strings.Split(os.Getenv("CODEX_MCP_HTTP_ALLOW_ORIGINS"), ",") {
		e := strings.ToLower(strings.TrimSpace(entry))
		if e == "" {
			continue
		}
		if e == normalizedOrigin || e == originHost {
			return true
		}
	}
	return false
}

func (h *HTTPTransport) checkOriginAndHost(w http.ResponseWriter, r *http.Request) bool {
	if h.isLoopbackBind {
		reqHost := extractRequestHostname(r.Host)
		if !config.IsLoopbackHostname(reqHost) {
			writeHTTPJSON(w, http.StatusForbidden, map[string]any{"error": "forbidden Host header"})
			return false
		}
	}
	if origin := r.Header.Get("Origin"); origin != "" {
		if !isOriginAllowed(origin) {
			writeHTTPJSON(w, http.StatusForbidden, map[string]any{"error": "forbidden Origin header"})
			return false
		}
	}
	return true
}

func (h *HTTPTransport) mcpMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !h.checkOriginAndHost(w, r) {
			return
		}
		if !h.checkAuth(w, r) {
			return
		}
		h.inflight.Add(1)
		defer h.inflight.Add(-1)
		next.ServeHTTP(w, r)
	})
}

func (h *HTTPTransport) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	stats := h.mcpServer.SlotStats()
	writeHTTPJSON(w, http.StatusOK, map[string]any{
		"ok":                true,
		"version":           config.ServerVersion,
		"pid":               os.Getpid(),
		"active_turns":      stats.ActiveTotal,
		"queued_turns":      stats.Queued,
		"max_concurrent":    stats.MaxConcurrent,
		"review_reserved":   stats.ReviewReserved,
		"round_limits":      h.mcpServer.RoundLimits(),
		"connected_clients": h.mcpServer.ConnectedClientCount(),
	})
}

func writeHTTPJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

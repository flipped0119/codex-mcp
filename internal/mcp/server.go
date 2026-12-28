// Package mcp implements the codex-mcp v3.2.0 MCP server powered by
// github.com/mark3labs/mcp-go, with semaphore-backed review-reserved
// concurrency queueing, fsnotify config hot-reloading, native MCP Tasks,
// interactive approval/user-input bridging, thread forking & discovery,
// and all 5 Codex MCP tools.
package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mcpgolib "github.com/mark3labs/mcp-go/mcp"
	mcpgoserver "github.com/mark3labs/mcp-go/server"

	"github.com/flipped0119/codex-mcp/internal/appserver"
	"github.com/flipped0119/codex-mcp/internal/catalog"
	"github.com/flipped0119/codex-mcp/internal/config"
	"github.com/flipped0119/codex-mcp/internal/persistence"
	"github.com/flipped0119/codex-mcp/internal/relay"
)

const (
	maxBatchPollSessions   = 16
	codexVersionCmdTimeout = 5 * time.Second
)

var (
	clampTimeoutFn        = config.ClampTimeout
	pollHeartbeatInterval = 15 * time.Second
	pollHeartbeatMu       sync.RWMutex
	expectedActiveTurnRe  = regexp.MustCompile("(?i)expected\\s+active\\s+turn\\s+id\\s+[\"'`]?([^\\s\"'`,;.)]+)[\"'`]?\\s*,?\\s*but\\s+found\\s+[\"'`]?([^\\s\"'`,;.)]+)[\"'`]?")
)

// SetPollHeartbeatInterval overrides the periodic SSE keepalive/progress
// heartbeat interval used during long waits (intended for tests; <=0 disables).
func SetPollHeartbeatInterval(d time.Duration) func() {
	pollHeartbeatMu.Lock()
	prev := pollHeartbeatInterval
	pollHeartbeatInterval = d
	pollHeartbeatMu.Unlock()
	return func() {
		pollHeartbeatMu.Lock()
		pollHeartbeatInterval = prev
		pollHeartbeatMu.Unlock()
	}
}

func getPollHeartbeatInterval() time.Duration {
	pollHeartbeatMu.RLock()
	d := pollHeartbeatInterval
	pollHeartbeatMu.RUnlock()
	return d
}

// DaemonRuntimeInfo holds runtime daemon metadata surfaced in codex_status.
type DaemonRuntimeInfo struct {
	Mode     string `json:"mode"`
	PID      int    `json:"pid"`
	Socket   string `json:"socket,omitempty"`
	HTTPAddr string `json:"http_addr,omitempty"`
}

type clientCWDContextKey struct{}

// WithClientCWD attaches a default client working directory to ctx.
func WithClientCWD(ctx context.Context, cwd string) context.Context {
	trimmed := strings.TrimSpace(cwd)
	if trimmed == "" {
		return ctx
	}
	if abs, err := filepath.Abs(trimmed); err == nil {
		trimmed = abs
	}
	return context.WithValue(ctx, clientCWDContextKey{}, trimmed)
}

// ClientCWDFromContext retrieves the default client working directory from ctx, if set.
func ClientCWDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(clientCWDContextKey{}).(string); ok {
		return v
	}
	return ""
}

// Server hosts the shared mcp-go MCPServer, semaphore concurrency gate,
// fsnotify config watcher, and warm app-server manager.
type Server struct {
	Mgr *appserver.Manager

	mcpServer *mcpgoserver.MCPServer
	slots     *SlotLimiter
	rounds    *RoundGuard
	watcher   *configWatcher

	runtimeMu   sync.Mutex
	runtimeInfo DaemonRuntimeInfo

	connectedClients atomic.Int64
	nextSocketID     atomic.Int64
	sessionCWDs      sync.Map // sessionID -> abs cwd

	// Cached `codex --version`
	verMu         sync.Mutex
	codexVerDone  bool
	codexVerCache string

	shutdownCtx    context.Context
	cancelShutdown context.CancelFunc
	shutdownOnce   sync.Once
}

// NewServer constructs a ready-to-use MCP Server backed by mark3labs/mcp-go.
func NewServer() *Server {
	shutdownCtx, cancelShutdown := context.WithCancel(context.Background())
	s := &Server{
		slots:  NewSlotLimiter(),
		rounds: NewRoundGuard(),
		runtimeInfo: DaemonRuntimeInfo{
			Mode: "standalone",
			PID:  os.Getpid(),
		},
		shutdownCtx:    shutdownCtx,
		cancelShutdown: cancelShutdown,
	}
	s.Mgr = appserver.NewManager(nil)

	hooks := &mcpgoserver.Hooks{}
	hooks.AddOnRegisterSession(func(_ context.Context, _ mcpgoserver.ClientSession) {
		s.connectedClients.Add(1)
	})
	hooks.AddOnUnregisterSession(func(_ context.Context, sess mcpgoserver.ClientSession) {
		s.connectedClients.Add(-1)
		if sess != nil {
			s.sessionCWDs.Delete(sess.SessionID())
		}
	})
	hooks.AddAfterInitialize(func(_ context.Context, _ any, _ *mcpgolib.InitializeRequest, _ *mcpgolib.InitializeResult) {
		s.StartConfigWatcher()
	})

	s.mcpServer = mcpgoserver.NewMCPServer(
		config.ServerName,
		config.ServerVersion,
		mcpgoserver.WithToolCapabilities(true),
		mcpgoserver.WithTaskCapabilities(true, true, true),
		mcpgoserver.WithRecovery(),
		mcpgoserver.WithHooks(hooks),
	)

	// Register client CWD hello notification handlers (for Unix-socket stdio proxy).
	helloHandler := func(ctx context.Context, notif mcpgolib.JSONRPCNotification) {
		sess := mcpgoserver.ClientSessionFromContext(ctx)
		if sess == nil {
			return
		}
		if rawCWD, ok := notif.Params.AdditionalFields["cwd"].(string); ok {
			s.SetSessionCWD(sess.SessionID(), rawCWD)
		}
	}
	s.mcpServer.AddNotificationHandler("codex_mcp/hello", helloHandler)
	s.mcpServer.AddNotificationHandler("codex-mcp/clientHello", helloHandler)

	// Initial tool registration (no clients connected yet, so no list_changed broadcast).
	s.mcpServer.SetTools(s.buildServerTools()...)

	// fsnotify config watcher updates live tool descriptions & broadcasts tools/list_changed.
	s.watcher = newConfigWatcher(func() {
		s.RefreshTools()
	})

	return s
}

// MCPServer returns the underlying mark3labs/mcp-go server for transport adapters.
func (s *Server) MCPServer() *mcpgoserver.MCPServer {
	return s.mcpServer
}

// RefreshTools rebuilds tool definitions from the current config.toml and
// notifies all initialized clients via notifications/tools/list_changed.
func (s *Server) RefreshTools() {
	s.mcpServer.SetTools(s.buildServerTools()...)
}

// StartConfigWatcher starts the fsnotify watcher on config.toml's directory.
func (s *Server) StartConfigWatcher() {
	s.watcher.Start()
}

// SetDaemonRuntimeInfo updates daemon mode/socket/HTTP info reported by codex_status.
func (s *Server) SetDaemonRuntimeInfo(info DaemonRuntimeInfo) {
	s.runtimeMu.Lock()
	if info.Mode != "" {
		s.runtimeInfo.Mode = info.Mode
	}
	if info.PID > 0 {
		s.runtimeInfo.PID = info.PID
	}
	s.runtimeInfo.Socket = info.Socket
	s.runtimeInfo.HTTPAddr = info.HTTPAddr
	s.runtimeMu.Unlock()
}

// SetSessionCWD stores a default working directory for sessionID.
func (s *Server) SetSessionCWD(sessionID, cwd string) {
	trimmed := strings.TrimSpace(cwd)
	if sessionID == "" || trimmed == "" {
		return
	}
	if abs, err := filepath.Abs(trimmed); err == nil {
		trimmed = abs
	}
	s.sessionCWDs.Store(sessionID, trimmed)
}

func (s *Server) resolveDefaultCWD(ctx context.Context) string {
	if cwd := ClientCWDFromContext(ctx); cwd != "" {
		return cwd
	}
	if sess := mcpgoserver.ClientSessionFromContext(ctx); sess != nil {
		if v, ok := s.sessionCWDs.Load(sess.SessionID()); ok {
			if cwd, ok := v.(string); ok && cwd != "" {
				return cwd
			}
		}
	}
	if wd, err := os.Getwd(); err == nil {
		return wd
	}
	return "."
}

// ConnectedClientCount returns the number of currently registered MCP sessions.
func (s *Server) ConnectedClientCount() int {
	n := int(s.connectedClients.Load())
	if n < 0 {
		return 0
	}
	return n
}

// ActiveTurnCount returns the number of currently in-progress Codex turns.
func (s *Server) ActiveTurnCount() int {
	total, _, _ := s.Mgr.CountActiveTurns()
	return total
}

// SlotStats returns live concurrency slot breakdown from the semaphore limiter.
func (s *Server) SlotStats() ConcurrencyStats {
	return s.slots.Stats()
}

// RoundLimits returns the active server-side round-limit guardrails.
func (s *Server) RoundLimits() RoundLimits {
	return s.rounds.Limits()
}

func (s *Server) withShutdownContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if s.shutdownCtx == nil {
		return ctx, func() {}
	}
	merged, cancel := context.WithCancel(ctx)
	if s.shutdownCtx.Err() != nil {
		cancel()
		return merged, cancel
	}
	stop := context.AfterFunc(s.shutdownCtx, cancel)
	return merged, func() {
		stop()
		cancel()
	}
}

// Shutdown stops the config watcher, flushes active turns synchronously to disk,
// and closes app-servers, relays, and MCP server resources.
func (s *Server) Shutdown(reason string) {
	s.shutdownOnce.Do(func() {
		// Prevent any new app-server spawns or watcher restarts immediately.
		s.Mgr.MarkClosing()
		s.watcher.Stop()
		if s.cancelShutdown != nil {
			s.cancelShutdown()
		}
		s.Mgr.FinalizeActiveTurnsSync(reason)
		s.Mgr.CloseAll()
		relay.CloseAll()
		_ = s.mcpServer.Close()
	})
}

// ─── Stdio & Multi-Client Unix Socket Transports (100% mcp-go framed) ───────

// ServeStdio runs the standalone in-process MCP server over os.Stdin/os.Stdout
// using mcp-go's native StdioServer.
func (s *Server) ServeStdio(ctx context.Context, initialLines [][]byte) error {
	s.SetDaemonRuntimeInfo(DaemonRuntimeInfo{
		Mode: "standalone",
		PID:  os.Getpid(),
	})
	defer s.Shutdown("mcp_server_shutdown")

	var reader io.Reader = os.Stdin
	if len(initialLines) > 0 {
		var buf bytes.Buffer
		for _, line := range initialLines {
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) > 0 {
				buf.Write(trimmed)
				buf.WriteByte('\n')
			}
		}
		reader = io.MultiReader(&buf, os.Stdin)
	}

	stdioSrv := mcpgoserver.NewStdioServer(s.mcpServer)
	stdioSrv.SetErrorLogger(log.New(io.Discard, "", 0))
	if wd, err := os.Getwd(); err == nil && wd != "" {
		stdioSrv.SetContextFunc(func(c context.Context) context.Context {
			return WithClientCWD(c, wd)
		})
	}
	err := stdioSrv.Listen(ctx, reader, os.Stdout)
	if errors.Is(err, context.Canceled) || errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

// socketSession implements mcpgoserver.ClientSession for an accepted Unix socket
// connection so unlimited concurrent clients share one *mcpgoserver.MCPServer
// (avoiding StdioServer's package-level singleton "stdio" session ID).
type socketSession struct {
	id            string
	initialized   atomic.Bool
	notifications chan mcpgolib.JSONRPCNotification
}

func (s *socketSession) SessionID() string                                        { return s.id }
func (s *socketSession) Initialize()                                              { s.initialized.Store(true) }
func (s *socketSession) Initialized() bool                                        { return s.initialized.Load() }
func (s *socketSession) NotificationChannel() chan<- mcpgolib.JSONRPCNotification { return s.notifications }

func normalizeRPCID(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	var strVal string
	if err := json.Unmarshal(trimmed, &strVal); err == nil {
		return "s:" + strVal
	}
	var intVal int64
	if err := json.Unmarshal(trimmed, &intVal); err == nil {
		return fmt.Sprintf("n:%d", intVal)
	}
	var floatVal float64
	if err := json.Unmarshal(trimmed, &floatVal); err == nil {
		if floatVal == math.Trunc(floatVal) {
			return fmt.Sprintf("n:%d", int64(floatVal))
		}
		return fmt.Sprintf("f:%g", floatVal)
	}
	return "raw:" + string(trimmed)
}

type reqCancelEntry struct {
	cancel context.CancelFunc
}

// ServeConn serves a single NDJSON MCP connection (such as an accepted Unix socket)
// through mcp-go's MCPServer.HandleMessage with an isolated ClientSession.
// Disconnecting cancels only pending waits/polls on this connection, never Codex turns.
func (s *Server) ServeConn(ctx context.Context, r io.Reader, w io.Writer, defaultCWD string) error {
	sess := &socketSession{
		id:            fmt.Sprintf("unix-%d", s.nextSocketID.Add(1)),
		notifications: make(chan mcpgolib.JSONRPCNotification, 100),
	}
	if err := s.mcpServer.RegisterSession(ctx, sess); err != nil {
		return err
	}
	defer s.mcpServer.UnregisterSession(context.Background(), sess.SessionID())

	if defaultCWD != "" {
		s.SetSessionCWD(sess.SessionID(), defaultCWD)
	}

	connCtx, cancelConn := s.withShutdownContext(s.mcpServer.WithContext(ctx, sess))
	defer cancelConn()

	var writeMu sync.Mutex
	writeMsg := func(msg any) error {
		raw, err := json.Marshal(msg)
		if err != nil {
			return err
		}
		raw = append(raw, '\n')
		writeMu.Lock()
		defer writeMu.Unlock()
		_, err = w.Write(raw)
		return err
	}

	notifDone := make(chan struct{})
	go func() {
		defer close(notifDone)
		for {
			select {
			case nt := <-sess.notifications:
				_ = writeMsg(nt)
			case <-connCtx.Done():
				return
			}
		}
	}()

	var (
		inflightMu sync.Mutex
		inflight   = make(map[string]*reqCancelEntry)
	)

	var wg sync.WaitGroup
	reader := bufio.NewReaderSize(r, 256*1024)
	for {
		line, rerr := reader.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			// Optional proxy CWD prefix frame: #codex-mcp-cwd:<base64>
			if bytes.HasPrefix(trimmed, []byte("#codex-mcp-cwd:")) {
				encoded := string(bytes.TrimPrefix(trimmed, []byte("#codex-mcp-cwd:")))
				if decoded, derr := base64.StdEncoding.DecodeString(strings.TrimSpace(encoded)); derr == nil {
					s.SetSessionCWD(sess.SessionID(), string(decoded))
				}
			} else {
				var env struct {
					ID     json.RawMessage `json:"id"`
					Method string          `json:"method"`
					Params struct {
						RequestID json.RawMessage `json:"requestId"`
					} `json:"params"`
				}
				_ = json.Unmarshal(trimmed, &env)
				idTrim := bytes.TrimSpace(env.ID)
				isNotification := len(idTrim) == 0 || bytes.Equal(idTrim, []byte("null"))

				rawCopy := append(json.RawMessage(nil), trimmed...)
				if isNotification {
					// Cancel matching in-flight request context immediately so pipelined
					// notifications/cancelled never races ahead of goroutine HandleMessage entry.
					if env.Method == string(mcpgolib.MethodNotificationCancelled) {
						if targetKey := normalizeRPCID(env.Params.RequestID); targetKey != "" {
							inflightMu.Lock()
							entry := inflight[targetKey]
							inflightMu.Unlock()
							if entry != nil {
								entry.cancel()
							}
						}
					}
					// Handle notifications inline so codex_mcp/hello and notifications/cancelled
					// apply immediately without queueing behind requests.
					if resp := s.mcpServer.HandleMessage(connCtx, rawCopy); resp != nil {
						_ = writeMsg(resp)
					}
				} else if env.Method == string(mcpgolib.MethodInitialize) {
					// Handle initialize synchronously so pipelined notifications/initialized
					// cannot overtake session initialization.
					if resp := s.mcpServer.HandleMessage(connCtx, rawCopy); resp != nil {
						_ = writeMsg(resp)
					}
				} else {
					reqCtx, cancelReq := context.WithCancel(connCtx)
					reqKey := normalizeRPCID(idTrim)
					var entry *reqCancelEntry
					if reqKey != "" {
						entry = &reqCancelEntry{cancel: cancelReq}
						inflightMu.Lock()
						inflight[reqKey] = entry
						inflightMu.Unlock()
					}
					wg.Add(1)
					go func(msg json.RawMessage, rctx context.Context, cancel context.CancelFunc, key string, ent *reqCancelEntry) {
						defer wg.Done()
						defer func() {
							if key != "" {
								inflightMu.Lock()
								if inflight[key] == ent {
									delete(inflight, key)
								}
								inflightMu.Unlock()
							}
							cancel()
						}()
						if resp := s.mcpServer.HandleMessage(rctx, msg); resp != nil {
							_ = writeMsg(resp)
						}
					}(rawCopy, reqCtx, cancelReq, reqKey, entry)
				}
			}
		}
		if rerr != nil {
			break
		}
	}

	cancelConn()
	wg.Wait()
	<-notifDone
	return nil
}

// ─── Helper Parsers & Formatters ────────────────────────────────────────────

func argString(args map[string]any, key string) string {
	if args == nil {
		return ""
	}
	if s, ok := args[key].(string); ok {
		return strings.TrimSpace(s)
	}
	return ""
}

func argBoolPtr(args map[string]any, key string) *bool {
	if args == nil {
		return nil
	}
	if b, ok := args[key].(bool); ok {
		return &b
	}
	return nil
}

func argBool(args map[string]any, key string, def bool) bool {
	if p := argBoolPtr(args, key); p != nil {
		return *p
	}
	return def
}

func argFloatPtr(args map[string]any, key string) *float64 {
	if args == nil {
		return nil
	}
	raw, ok := args[key]
	if !ok || raw == nil {
		return nil
	}
	switch v := raw.(type) {
	case float64:
		if !math.IsNaN(v) && !math.IsInf(v, 0) {
			return &v
		}
	case int:
		f := float64(v)
		return &f
	case int64:
		f := float64(v)
		return &f
	}
	return nil
}

func parseSinceCursorVal(raw any) *int {
	if raw == nil {
		return nil
	}
	switch v := raw.(type) {
	case float64:
		if v >= 0 && v == math.Trunc(v) {
			n := int(v)
			return &n
		}
	case int:
		if v >= 0 {
			n := v
			return &n
		}
	}
	return nil
}

func parseQueueWaitSec(args map[string]any) int {
	if p := argFloatPtr(args, "queue_wait_sec"); p != nil {
		v := int(*p)
		if v < 0 {
			return 0
		}
		if v > 120 {
			return 120
		}
		return v
	}
	return config.GetQueueWaitSec()
}

func parseReasoningEffort(raw string) string {
	switch strings.TrimSpace(raw) {
	case "low", "medium", "high", "xhigh":
		return strings.TrimSpace(raw)
	default:
		return ""
	}
}

func parseOutputSchema(args map[string]any) (map[string]any, error) {
	if args == nil {
		return nil, nil
	}
	raw, exists := args["output_schema"]
	if !exists || raw == nil {
		return nil, nil
	}
	schema, ok := raw.(map[string]any)
	if !ok || schema == nil {
		return nil, errors.New("`output_schema` must be a JSON object")
	}
	return schema, nil
}

func parseApprovalPolicy(args map[string]any, fallback string) (string, error) {
	raw := argString(args, "approval_policy")
	if raw == "" {
		switch fallback {
		case "never", "on-request", "untrusted":
			return fallback, nil
		default:
			return "never", nil
		}
	}
	switch raw {
	case "never", "on-request", "untrusted":
		return raw, nil
	default:
		return "", fmt.Errorf("invalid `approval_policy` %q: expected one of \"never\", \"on-request\", \"untrusted\"", raw)
	}
}

func buildUserInput(prompt string, rawImages any, cwd string) []map[string]any {
	input := []map[string]any{
		{
			"type":          "text",
			"text":          prompt,
			"text_elements": []any{},
		},
	}
	if imgs, ok := rawImages.([]any); ok {
		for _, item := range imgs {
			if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
				imgPath := strings.TrimSpace(s)
				if !filepath.IsAbs(imgPath) {
					imgPath = filepath.Join(cwd, imgPath)
				}
				input = append(input, map[string]any{
					"type": "localImage",
					"path": filepath.Clean(imgPath),
				})
			}
		}
	}
	return input
}

func formatJSONToolResult(payload any, isError bool) *mcpgolib.CallToolResult {
	raw, _ := json.MarshalIndent(payload, "", "  ")
	res := mcpgolib.NewToolResultText(config.RedactText(string(raw)))
	res.IsError = isError
	return res
}

func formatTurnToolResult(rec *appserver.TurnRecord, opts appserver.TurnPayloadOptions) *mcpgolib.CallToolResult {
	return formatTurnToolResultWithBudget(rec, opts, nil)
}

func formatTurnToolResultWithBudget(rec *appserver.TurnRecord, opts appserver.TurnPayloadOptions, budget *RoundBudget) *mcpgolib.CallToolResult {
	return formatTurnToolResultWithExtras(rec, opts, budget, nil)
}

func formatTurnToolResultWithExtras(rec *appserver.TurnRecord, opts appserver.TurnPayloadOptions, budget *RoundBudget, extras map[string]any) *mcpgolib.CallToolResult {
	payload := appserver.BuildTurnPayloadObject(rec, opts)
	if budget != nil {
		payload["round_budget"] = budget
	}
	for k, v := range extras {
		payload[k] = v
	}
	okVal, _ := payload["ok"].(bool)
	return formatJSONToolResult(payload, !okVal)
}

func toolErrorResult(err error) (*mcpgolib.CallToolResult, error) {
	raw, _ := json.Marshal(map[string]any{
		"ok":    false,
		"error": config.RedactText(err.Error()),
	})
	res := mcpgolib.NewToolResultText(string(raw))
	res.IsError = true
	return res, nil
}

func runGatewayPreChecks(ctx context.Context, gateway, model string) error {
	if gateway == "default" {
		cfg := config.ParseDefaultCodexConfig()
		if cfg != nil && cfg.EnvKey != nil && strings.TrimSpace(*cfg.EnvKey) != "" {
			envKeyName := strings.TrimSpace(*cfg.EnvKey)
			if config.ReadProviderAPIKey(cfg) == "" {
				return fmt.Errorf("Missing API key for default provider: config.toml specifies env_key=%q, but neither %s, OPENAI_API_KEY, nor CODEX_MCP_API_KEY_FILE is set.", envKeyName, envKeyName)
			}
		}
		return nil
	}
	if gateway == "magpie" && model != "" {
		cat := catalog.DiscoverMagpieModels(ctx, false)
		if cat != nil && cat.Reachable && len(cat.Models) > 0 {
			slugs := make([]string, 0, len(cat.Models))
			found := false
			for _, m := range cat.Models {
				slugs = append(slugs, m.Slug)
				if m.Slug == model {
					found = true
				}
			}
			if !found {
				return fmt.Errorf("Unknown Magpie model %q. Available models: %s", model, strings.Join(slugs, ", "))
			}
		}
	}
	return nil
}

// ─── Active Turn ID Auto-Retry Helpers ──────────────────────────────────────

func extractActualTurnID(err error, sentTurnID string) string {
	if err == nil {
		return ""
	}
	m := expectedActiveTurnRe.FindStringSubmatch(err.Error())
	if len(m) >= 3 {
		first := strings.TrimSpace(m[1])
		second := strings.TrimSpace(m[2])
		if second != "" && second != sentTurnID {
			return second
		}
		if first != "" && first != sentTurnID {
			return first
		}
	}
	return ""
}

func steerTurnWithRetry(ctx context.Context, client *appserver.Client, rec *appserver.TurnRecord, threadID, turnID string, input []map[string]any) (string, error) {
	doSteer := func(tid string) (string, error) {
		raw, err := client.Request(ctx, "turn/steer", map[string]any{
			"threadId":       threadID,
			"expectedTurnId": tid,
			"input":          input,
		}, 30*time.Second, nil)
		if err != nil {
			return "", err
		}
		var res struct {
			TurnID string `json:"turnId"`
		}
		_ = json.Unmarshal(raw, &res)
		if res.TurnID != "" {
			return res.TurnID, nil
		}
		return tid, nil
	}

	outID, err := doSteer(turnID)
	if err != nil {
		if actualID := extractActualTurnID(err, turnID); actualID != "" && actualID != turnID {
			client.AliasTurnID(rec, actualID)
			return doSteer(actualID)
		}
		return "", err
	}
	return outID, nil
}

func interruptTurnWithRetry(ctx context.Context, client *appserver.Client, rec *appserver.TurnRecord, threadID, turnID string) (string, error) {
	doInterrupt := func(tid string) error {
		_, err := client.Request(ctx, "turn/interrupt", map[string]any{
			"threadId": threadID,
			"turnId":   tid,
		}, 30*time.Second, nil)
		return err
	}

	if err := doInterrupt(turnID); err != nil {
		if actualID := extractActualTurnID(err, turnID); actualID != "" && actualID != turnID {
			client.AliasTurnID(rec, actualID)
			if rerr := doInterrupt(actualID); rerr != nil {
				return actualID, rerr
			}
			return actualID, nil
		}
		return turnID, err
	}
	return turnID, nil
}

// ─── Sync Wait, Task Wait & Disk Recovery ───────────────────────────────────

func (s *Server) startWaitHeartbeat(ctx context.Context, req mcpgolib.CallToolRequest, seqFn func() int, statusFn func() string) func() {
	interval := getPollHeartbeatInterval()
	if interval <= 0 {
		return func() {}
	}
	var progressToken any
	if req.Params.Meta != nil && req.Params.Meta.ProgressToken != nil {
		progressToken = req.Params.Meta.ProgressToken
	}

	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	go func() {
		defer close(doneCh)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		localSeq := 0
		for {
			select {
			case <-stopCh:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				var seq int
				if seqFn != nil {
					seq = seqFn()
				} else {
					localSeq++
					seq = localSeq
				}
				msg := "codex working"
				if statusFn != nil {
					if m := strings.TrimSpace(statusFn()); m != "" {
						msg = config.RedactText(m)
					}
				}
				if progressToken != nil {
					_ = s.mcpServer.SendNotificationToClient(ctx, string(mcpgolib.MethodNotificationProgress), map[string]any{
						"progressToken": progressToken,
						"progress":      seq,
						"message":       msg,
					})
				} else {
					_ = s.mcpServer.SendNotificationToClient(ctx, "notifications/message", map[string]any{
						"level":  "debug",
						"logger": config.ServerName,
						"data":   msg,
					})
				}
			}
		}
	}()

	var once sync.Once
	return func() {
		once.Do(func() {
			close(stopCh)
			<-doneCh
		})
	}
}

func formatTurnHeartbeat(rec *appserver.TurnRecord) string {
	if rec == nil {
		return "codex working"
	}
	payload := appserver.BuildTurnPayloadObject(rec, appserver.TurnPayloadOptions{IsPoll: true})
	phase, _ := payload["phase"].(string)
	if phase == "" {
		phase = "working"
	}
	idleSec, _ := payload["idle_sec"].(float64)
	cmdsTotal, _ := payload["commands_total"].(int)
	ansChars, _ := payload["answer_chars"].(int)
	if ansChars > 0 {
		return fmt.Sprintf("codex %s (idle %.0fs, cmds %d, answer %d chars)", phase, idleSec, cmdsTotal, ansChars)
	}
	return fmt.Sprintf("codex %s (idle %.0fs, cmds %d)", phase, idleSec, cmdsTotal)
}

func (s *Server) waitForTurnOrTimeout(ctx context.Context, req mcpgolib.CallToolRequest, client *appserver.Client, rec *appserver.TurnRecord, timeout time.Duration, onTimeout string) (timedOut, detached bool) {
	defer rec.ClearProgress()
	if st, _ := rec.StatusAndWakeCh(); st == "waitingForInput" {
		return false, false
	}
	stopHB := s.startWaitHeartbeat(ctx, req, rec.NextProgressSeq, func() string { return formatTurnHeartbeat(rec) })
	defer stopHB()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		status, wakeCh := rec.StatusAndWakeCh()
		if status == "waitingForInput" {
			return false, false
		}
		if status != "inProgress" {
			select {
			case <-rec.DoneCh:
			case <-ctx.Done():
			case <-timer.C:
			}
			return false, false
		}
		select {
		case <-rec.DoneCh:
			return false, false
		case <-wakeCh:
			// Re-check status atomically at top of loop.
		case <-ctx.Done():
			// Client disconnect/cancellation NEVER interrupts the Codex turn.
			return false, rec.GetStatus() == "inProgress"
		case <-timer.C:
			st := rec.GetStatus()
			if st != "inProgress" {
				if st != "waitingForInput" {
					select {
					case <-rec.DoneCh:
					case <-ctx.Done():
					case <-time.After(2 * time.Second):
					}
				}
				return false, false
			}
			if onTimeout == "interrupt" {
				intCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_, _ = interruptTurnWithRetry(intCtx, client, rec, rec.ThreadID, rec.GetActiveTurnID())
				cancel()
				return true, false
			}
			return false, true
		}
	}
}

func (s *Server) waitForTaskTurn(ctx context.Context, client *appserver.Client, rec *appserver.TurnRecord) error {
	defer rec.ClearProgress()

	select {
	case <-rec.DoneCh:
		return nil
	case <-ctx.Done():
		// If cancelled due to server shutdown, let FinalizeActiveTurnsSync record the shutdown reason cleanly.
		if s.shutdownCtx != nil && s.shutdownCtx.Err() != nil {
			return ctx.Err()
		}
		// Native MCP tasks/cancel (or TTL expiry) cancels ctx -> interrupt Codex turn cleanly.
		if rec.IsActive() {
			intCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, _ = interruptTurnWithRetry(intCtx, client, rec, rec.ThreadID, rec.GetActiveTurnID())
			cancel()
			if rec.IsActive() {
				timer := time.NewTimer(2 * time.Second)
				select {
				case <-rec.DoneCh:
				case <-timer.C:
				}
				timer.Stop()
			}
			if rec.IsActive() {
				client.ForceMarkInterrupted(rec)
			}
		}
		return ctx.Err()
	}
}

func resolveDiskTurn(threadID string) map[string]any {
	fromDisk := persistence.ReadDiskLatest(threadID)
	if fromDisk == nil {
		return nil
	}
	status, _ := fromDisk["status"].(string)
	ownerPID := 0
	if v, ok := fromDisk["owner_pid"].(float64); ok {
		ownerPID = int(v)
	}
	hasAppServerPID := false
	appServerPID := 0
	if v, ok := fromDisk["app_server_pid"].(float64); ok && v > 0 {
		hasAppServerPID = true
		appServerPID = int(v)
	}

	isOrphaned := appserver.IsActiveStatus(status) && (ownerPID == os.Getpid() ||
		!persistence.IsProcessAlive(ownerPID) ||
		(hasAppServerPID && !persistence.IsProcessAlive(appServerPID)))

	if isOrphaned {
		orphanMsg := "Owning codex-mcp process is no longer running; use codex_resume with this session_id to continue."
		var errs []string
		if rawErrs, ok := fromDisk["errors"].([]any); ok {
			for _, e := range rawErrs {
				if s, ok := e.(string); ok {
					errs = append(errs, s)
				}
			}
		}
		found := false
		for _, e := range errs {
			if e == orphanMsg {
				found = true
				break
			}
		}
		if !found {
			errs = append(errs, orphanMsg)
		}
		toPersist := make(map[string]any, len(fromDisk)+4)
		for k, v := range fromDisk {
			toPersist[k] = v
		}
		toPersist["ok"] = false
		toPersist["status"] = "orphaned"
		toPersist["resumable"] = true
		toPersist["errors"] = errs
		persistence.WriteDiskLatest(threadID, toPersist)

		out := make(map[string]any, len(toPersist)+1)
		for k, v := range toPersist {
			out[k] = v
		}
		out["restored_from_disk"] = true
		return out
	}

	out := make(map[string]any, len(fromDisk)+1)
	for k, v := range fromDisk {
		out[k] = v
	}
	out["restored_from_disk"] = true
	return out
}

func (s *Server) makeProgressEmitter(ctx context.Context, req mcpgolib.CallToolRequest, enabled bool) (token any, emit func(any, int, string)) {
	if !enabled || req.Params.Meta == nil || req.Params.Meta.ProgressToken == nil {
		return nil, nil
	}
	token = req.Params.Meta.ProgressToken
	emit = func(tok any, progress int, message string) {
		_ = s.mcpServer.SendNotificationToClient(ctx, string(mcpgolib.MethodNotificationProgress), map[string]any{
			"progressToken": tok,
			"progress":      progress,
			"message":       message,
		})
	}
	return token, emit
}

// ─── Tool Handlers ──────────────────────────────────────────────────────────

func (s *Server) handleCodexExec(ctx context.Context, req mcpgolib.CallToolRequest) (*mcpgolib.CallToolResult, error) {
	ctx, cancelShutdown := s.withShutdownContext(ctx)
	defer cancelShutdown()

	args := req.GetArguments()
	isTask := req.Params.Task != nil

	prompt := argString(args, "prompt")
	if prompt == "" {
		return toolErrorResult(errors.New("`prompt` is required and must be a non-empty string"))
	}
	cwd, err := config.ValidateDirectory(argString(args, "cwd"), s.resolveDefaultCWD(ctx))
	if err != nil {
		return toolErrorResult(err)
	}
	gateway := "default"
	if argString(args, "gateway") == "magpie" {
		gateway = "magpie"
	}
	sandbox := "workspace-write"
	switch argString(args, "sandbox") {
	case "read-only", "workspace-write", "danger-full-access":
		sandbox = argString(args, "sandbox")
	}
	approvalPolicy, err := parseApprovalPolicy(args, "never")
	if err != nil {
		return toolErrorResult(err)
	}
	outputSchema, err := parseOutputSchema(args)
	if err != nil {
		return toolErrorResult(err)
	}
	model := argString(args, "model")
	effort := parseReasoningEffort(argString(args, "reasoning_effort"))
	background := argBool(args, "background", false)
	onTimeout := "detach"
	if argString(args, "on_timeout") == "interrupt" {
		onTimeout = "interrupt"
	}
	verbose := argBool(args, "verbose", false)
	disableNestedMCP := argBool(args, "disable_nested_mcp", false)
	webhookURL, err := persistence.ResolveAndValidateWebhookURL(argString(args, "webhook_url"))
	if err != nil {
		return toolErrorResult(err)
	}
	timeout := clampTimeoutFn(argFloatPtr(args, "timeout_sec"))
	queueWaitSec := parseQueueWaitSec(args)
	force := argBool(args, "force", false)

	roundBudget, rollbackRound, err := s.rounds.ReserveExec(cwd, force)
	if err != nil {
		return toolErrorResult(err)
	}
	roundCommitted := false
	defer func() {
		if !roundCommitted {
			rollbackRound()
		}
	}()

	releaseSlot, err := s.slots.Acquire(ctx, false, queueWaitSec)
	if err != nil {
		if isTask && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return toolErrorResult(err)
	}
	slotOwnedByTurn := false
	defer func() {
		if !slotOwnedByTurn {
			releaseSlot()
		}
	}()

	if err := runGatewayPreChecks(ctx, gateway, model); err != nil {
		return toolErrorResult(err)
	}
	client, err := s.Mgr.GetClient(ctx, gateway, disableNestedMCP)
	if err != nil {
		return toolErrorResult(err)
	}

	threadParams := map[string]any{
		"cwd":            cwd,
		"approvalPolicy": approvalPolicy,
		"sandbox":        sandbox,
		"ephemeral":      false,
	}
	if model != "" {
		threadParams["model"] = model
	} else {
		threadParams["model"] = nil
	}
	rawThread, err := client.Request(ctx, "thread/start", threadParams, 30*time.Second, nil)
	if err != nil {
		return toolErrorResult(err)
	}
	var threadRes struct {
		Thread struct {
			ID string `json:"id"`
		} `json:"thread"`
		Model           string `json:"model"`
		ReasoningEffort string `json:"reasoningEffort"`
	}
	_ = json.Unmarshal(rawThread, &threadRes)
	threadID := threadRes.Thread.ID
	if threadID == "" {
		return toolErrorResult(errors.New("codex app-server thread/start did not return thread.id"))
	}
	s.Mgr.MarkThreadLoaded(client.ClientKey, threadID)
	s.Mgr.RecordThreadMeta(threadID, gateway, approvalPolicy)

	turnParams := map[string]any{
		"threadId":       threadID,
		"input":          buildUserInput(prompt, args["images"], cwd),
		"cwd":            cwd,
		"approvalPolicy": approvalPolicy,
	}
	if model != "" {
		turnParams["model"] = model
	}
	if effort != "" {
		turnParams["effort"] = effort
	}
	if outputSchema != nil {
		turnParams["outputSchema"] = outputSchema
	}

	progressToken, emitProgress := s.makeProgressEmitter(ctx, req, !background || isTask)
	effModel := model
	if effModel == "" {
		effModel = threadRes.Model
	}
	effEffort := effort
	if effEffort == "" {
		effEffort = threadRes.ReasoningEffort
	}

	var rec *appserver.TurnRecord
	registerFromResp := func(raw json.RawMessage) error {
		var tr struct {
			Turn struct {
				ID string `json:"id"`
			} `json:"turn"`
		}
		_ = json.Unmarshal(raw, &tr)
		if tr.Turn.ID == "" {
			return nil
		}
		rec = appserver.CreateTurnRecord(appserver.TurnParams{
			ThreadID:         threadID,
			TurnID:           tr.Turn.ID,
			Gateway:          gateway,
			Tool:             "exec",
			Sandbox:          sandbox,
			ApprovalPolicy:   approvalPolicy,
			DisableNestedMCP: disableNestedMCP,
			AppServerPID:     client.PID(),
			Model:            effModel,
			ReasoningEffort:  effEffort,
			CWD:              cwd,
			ProgressToken:    progressToken,
			EmitProgress:     emitProgress,
			WebhookURL:       webhookURL,
		}, releaseSlot)
		slotOwnedByTurn = true
		roundCommitted = true
		s.rounds.RecordThreadInitialTurn(threadID)
		client.RegisterTurn(rec)
		return nil
	}

	rawTurn, err := client.Request(ctx, "turn/start", turnParams, 30*time.Second, registerFromResp)
	if err != nil {
		return toolErrorResult(err)
	}
	if rec == nil {
		_ = registerFromResp(rawTurn)
	}
	if rec == nil {
		return toolErrorResult(errors.New("codex app-server turn/start did not return turn.id"))
	}

	if isTask {
		if err := s.waitForTaskTurn(ctx, client, rec); err != nil {
			return nil, err
		}
		return formatTurnToolResultWithBudget(rec, appserver.TurnPayloadOptions{Verbose: verbose}, roundBudget), nil
	}
	if background {
		return formatTurnToolResultWithBudget(rec, appserver.TurnPayloadOptions{IsBackgroundStart: true}, roundBudget), nil
	}
	timedOut, detached := s.waitForTurnOrTimeout(ctx, req, client, rec, timeout, onTimeout)
	return formatTurnToolResultWithBudget(rec, appserver.TurnPayloadOptions{
		TimedOut:          timedOut,
		DetachedOnTimeout: detached,
		Verbose:           verbose,
	}, roundBudget), nil
}

func (s *Server) handleCodexResume(ctx context.Context, req mcpgolib.CallToolRequest) (*mcpgolib.CallToolResult, error) {
	ctx, cancelShutdown := s.withShutdownContext(ctx)
	defer cancelShutdown()

	args := req.GetArguments()
	isTask := req.Params.Task != nil

	threadID := argString(args, "session_id")
	prompt := argString(args, "prompt")
	if threadID == "" {
		return toolErrorResult(errors.New("`session_id` (from a prior codex_exec call) is required"))
	}
	if prompt == "" {
		return toolErrorResult(errors.New("`prompt` is required and must be a non-empty string"))
	}
	cwd, err := config.ValidateDirectory(argString(args, "cwd"), s.resolveDefaultCWD(ctx))
	if err != nil {
		return toolErrorResult(err)
	}

	prevRec := s.Mgr.GetLatestTurn(threadID)
	if prevRec != nil && prevRec.IsActive() {
		if prevRec.IsFinalizing() {
			waitTimer := time.NewTimer(2 * time.Second)
			select {
			case <-prevRec.DoneCh:
			case <-waitTimer.C:
			case <-ctx.Done():
				waitTimer.Stop()
				if isTask {
					return nil, ctx.Err()
				}
				return toolErrorResult(ctx.Err())
			}
			waitTimer.Stop()
		}
		if prevRec.IsActive() {
			if prevRec.GetStatus() == "waitingForInput" {
				return toolErrorResult(fmt.Errorf("session %s is paused waiting for approval/input on turn %s; answer via codex_control(action=\"respond\") or interrupt before calling codex_resume", threadID, prevRec.GetActiveTurnID()))
			}
			return toolErrorResult(fmt.Errorf("session %s still has an active turn (%s) in progress; use codex_control(action=\"steer\" or \"interrupt\") or wait for it to finish before calling codex_resume", threadID, prevRec.GetActiveTurnID()))
		}
	}
	var diskLatest map[string]any
	readDiskOnce := func() map[string]any {
		if diskLatest == nil {
			diskLatest = persistence.ReadDiskLatest(threadID)
		}
		return diskLatest
	}
	gateway := argString(args, "gateway")
	if gateway != "magpie" && gateway != "default" {
		if prevRec != nil && prevRec.Gateway != "" {
			gateway = prevRec.Gateway
		} else if gw := s.Mgr.GetGatewayForThread(threadID); gw != "" {
			gateway = gw
		} else if disk := readDiskOnce(); disk != nil {
			if gw, ok := disk["gateway"].(string); ok && gw != "" {
				gateway = gw
			}
		}
		if gateway != "magpie" {
			gateway = "default"
		}
	}

	fallbackApproval := ""
	if prevRec != nil && prevRec.ApprovalPolicy != "" {
		fallbackApproval = prevRec.ApprovalPolicy
	} else if ap := s.Mgr.GetApprovalPolicyForThread(threadID); ap != "" {
		fallbackApproval = ap
	} else if disk := readDiskOnce(); disk != nil {
		if ap, ok := disk["approval_policy"].(string); ok && ap != "" {
			fallbackApproval = ap
		}
	}
	approvalPolicy, err := parseApprovalPolicy(args, fallbackApproval)
	if err != nil {
		return toolErrorResult(err)
	}
	outputSchema, err := parseOutputSchema(args)
	if err != nil {
		return toolErrorResult(err)
	}

	model := argString(args, "model")
	effort := parseReasoningEffort(argString(args, "reasoning_effort"))
	background := argBool(args, "background", false)
	onTimeout := "detach"
	if argString(args, "on_timeout") == "interrupt" {
		onTimeout = "interrupt"
	}
	verbose := argBool(args, "verbose", false)
	disableNestedMCP := argBool(args, "disable_nested_mcp", false)
	webhookURL, err := persistence.ResolveAndValidateWebhookURL(argString(args, "webhook_url"))
	if err != nil {
		return toolErrorResult(err)
	}
	timeout := clampTimeoutFn(argFloatPtr(args, "timeout_sec"))
	queueWaitSec := parseQueueWaitSec(args)
	force := argBool(args, "force", false)

	roundBudget, rollbackRound, err := s.rounds.ReserveResume(threadID, force)
	if err != nil {
		return toolErrorResult(err)
	}
	roundCommitted := false
	defer func() {
		if !roundCommitted {
			rollbackRound()
		}
	}()

	releaseSlot, err := s.slots.Acquire(ctx, false, queueWaitSec)
	if err != nil {
		if isTask && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return toolErrorResult(err)
	}
	slotOwnedByTurn := false
	defer func() {
		if !slotOwnedByTurn {
			releaseSlot()
		}
	}()

	if err := runGatewayPreChecks(ctx, gateway, model); err != nil {
		return toolErrorResult(err)
	}
	client, err := s.Mgr.GetClient(ctx, gateway, disableNestedMCP)
	if err != nil {
		return toolErrorResult(err)
	}

	var resumedModel, resumedEffort string
	if !s.Mgr.IsThreadLoaded(client.ClientKey, threadID) {
		resumeParams := map[string]any{
			"threadId":       threadID,
			"cwd":            cwd,
			"approvalPolicy": approvalPolicy,
			"excludeTurns":   true,
		}
		if model != "" {
			resumeParams["model"] = model
		}
		rawRes, err := client.Request(ctx, "thread/resume", resumeParams, 30*time.Second, nil)
		if err != nil {
			return toolErrorResult(err)
		}
		var rr struct {
			Model           string `json:"model"`
			ReasoningEffort string `json:"reasoningEffort"`
		}
		_ = json.Unmarshal(rawRes, &rr)
		resumedModel = rr.Model
		resumedEffort = rr.ReasoningEffort
		s.Mgr.MarkThreadLoaded(client.ClientKey, threadID)
	} else if prevRec != nil {
		resumedModel = prevRec.Model
		resumedEffort = prevRec.ReasoningEffort
	}
	s.Mgr.RecordThreadMeta(threadID, gateway, approvalPolicy)

	turnParams := map[string]any{
		"threadId":       threadID,
		"input":          buildUserInput(prompt, args["images"], cwd),
		"cwd":            cwd,
		"approvalPolicy": approvalPolicy,
	}
	if model != "" {
		turnParams["model"] = model
	}
	if effort != "" {
		turnParams["effort"] = effort
	}
	if outputSchema != nil {
		turnParams["outputSchema"] = outputSchema
	}

	progressToken, emitProgress := s.makeProgressEmitter(ctx, req, !background || isTask)
	effModel := model
	if effModel == "" {
		effModel = resumedModel
	}
	effEffort := effort
	if effEffort == "" {
		effEffort = resumedEffort
	}
	sandbox := ""
	if prevRec != nil {
		sandbox = prevRec.Sandbox
	}

	var rec *appserver.TurnRecord
	registerFromResp := func(raw json.RawMessage) error {
		var tr struct {
			Turn struct {
				ID string `json:"id"`
			} `json:"turn"`
		}
		_ = json.Unmarshal(raw, &tr)
		if tr.Turn.ID == "" {
			return nil
		}
		rec = appserver.CreateTurnRecord(appserver.TurnParams{
			ThreadID:         threadID,
			TurnID:           tr.Turn.ID,
			Gateway:          gateway,
			Tool:             "resume",
			Sandbox:          sandbox,
			ApprovalPolicy:   approvalPolicy,
			DisableNestedMCP: disableNestedMCP,
			AppServerPID:     client.PID(),
			Model:            effModel,
			ReasoningEffort:  effEffort,
			CWD:              cwd,
			ProgressToken:    progressToken,
			EmitProgress:     emitProgress,
			WebhookURL:       webhookURL,
		}, releaseSlot)
		slotOwnedByTurn = true
		roundCommitted = true
		client.RegisterTurn(rec)
		return nil
	}

	rawTurn, err := client.Request(ctx, "turn/start", turnParams, 30*time.Second, registerFromResp)
	if err != nil {
		return toolErrorResult(err)
	}
	if rec == nil {
		_ = registerFromResp(rawTurn)
	}
	if rec == nil {
		return toolErrorResult(errors.New("codex app-server turn/start did not return turn.id"))
	}

	if isTask {
		if err := s.waitForTaskTurn(ctx, client, rec); err != nil {
			return nil, err
		}
		return formatTurnToolResultWithBudget(rec, appserver.TurnPayloadOptions{Verbose: verbose}, roundBudget), nil
	}
	if background {
		return formatTurnToolResultWithBudget(rec, appserver.TurnPayloadOptions{IsBackgroundStart: true}, roundBudget), nil
	}
	timedOut, detached := s.waitForTurnOrTimeout(ctx, req, client, rec, timeout, onTimeout)
	return formatTurnToolResultWithBudget(rec, appserver.TurnPayloadOptions{
		TimedOut:          timedOut,
		DetachedOnTimeout: detached,
		Verbose:           verbose,
	}, roundBudget), nil
}

const adversarialReviewRubric = `Conduct an adversarial code review:
- Challenge core architectural assumptions, concurrency/race conditions, failure modes, security/trust boundaries, data-integrity edge cases, and unnecessary complexity or dead abstractions.
- Report only concrete, evidence-backed findings with file/line references: prioritize blocking P0/P1 defects and concise P2 notes. Omit style nits and speculative complaints.`

func buildReviewTarget(base, commit, title, prompt string, uncommitted *bool, adversarial bool) (map[string]any, error) {
	if base != "" && commit != "" {
		return nil, errors.New("Cannot specify both `base` and `commit` in codex_review; choose one review target.")
	}
	if uncommitted != nil && *uncommitted && (base != "" || commit != "") {
		return nil, errors.New("Cannot combine `uncommitted: true` with `base` or `commit` in codex_review; choose one review target.")
	}
	if uncommitted != nil && !*uncommitted && base == "" && commit == "" && prompt == "" {
		return nil, errors.New("Cannot set `uncommitted: false` without specifying `base`, `commit`, or `prompt` in codex_review.")
	}
	if adversarial {
		var scope string
		switch {
		case commit != "":
			titlePart := ""
			if title != "" {
				titlePart = fmt.Sprintf(" (%s)", title)
			}
			scope = fmt.Sprintf("Review the changes introduced by commit %s%s (inspect via `git show %s`).", commit, titlePart, commit)
		case base != "":
			scope = fmt.Sprintf("Review all changes on the current branch relative to base branch %q (inspect via `git diff %s...HEAD`).", base, base)
		case (uncommitted != nil && *uncommitted) || (uncommitted == nil && prompt == ""):
			scope = "Review all uncommitted changes (staged, unstaged, and untracked files; inspect via `git status` and `git diff`)."
		}
		var instructions string
		if scope != "" {
			instructions = scope + "\n\n" + adversarialReviewRubric
			if prompt != "" {
				instructions += "\n\nAdditional review instructions:\n\n" + prompt
			}
		} else {
			instructions = adversarialReviewRubric + "\n\nReview instructions:\n\n" + prompt
		}
		return map[string]any{
			"type":         "custom",
			"instructions": instructions,
		}, nil
	}
	if prompt != "" && commit != "" {
		titlePart := ""
		if title != "" {
			titlePart = fmt.Sprintf(" (%s)", title)
		}
		return map[string]any{
			"type":         "custom",
			"instructions": fmt.Sprintf("Review the changes introduced by commit %s%s (inspect via `git show %s`). Follow these review instructions:\n\n%s", commit, titlePart, commit, prompt),
		}, nil
	}
	if prompt != "" && base != "" {
		return map[string]any{
			"type":         "custom",
			"instructions": fmt.Sprintf("Review all changes on the current branch relative to base branch %q (inspect via `git diff %s...HEAD`). Follow these review instructions:\n\n%s", base, base, prompt),
		}, nil
	}
	if prompt != "" && uncommitted != nil && *uncommitted {
		return map[string]any{
			"type":         "custom",
			"instructions": fmt.Sprintf("Review all uncommitted changes (staged, unstaged, and untracked files; inspect via `git status` and `git diff`). Follow these review instructions:\n\n%s", prompt),
		}, nil
	}
	if commit != "" {
		var titleVal any
		if title != "" {
			titleVal = title
		}
		return map[string]any{"type": "commit", "sha": commit, "title": titleVal}, nil
	}
	if base != "" {
		return map[string]any{"type": "baseBranch", "branch": base}, nil
	}
	if prompt != "" {
		return map[string]any{"type": "custom", "instructions": prompt}, nil
	}
	return map[string]any{"type": "uncommittedChanges"}, nil
}

func (s *Server) handleCodexReview(ctx context.Context, req mcpgolib.CallToolRequest) (*mcpgolib.CallToolResult, error) {
	ctx, cancelShutdown := s.withShutdownContext(ctx)
	defer cancelShutdown()

	args := req.GetArguments()
	isTask := req.Params.Task != nil

	cwd, err := config.ValidateDirectory(argString(args, "cwd"), s.resolveDefaultCWD(ctx))
	if err != nil {
		return toolErrorResult(err)
	}
	gateway := "default"
	if argString(args, "gateway") == "magpie" {
		gateway = "magpie"
	}
	model := argString(args, "model")
	effort := parseReasoningEffort(argString(args, "reasoning_effort"))
	background := argBool(args, "background", false)
	onTimeout := "detach"
	if argString(args, "on_timeout") == "interrupt" {
		onTimeout = "interrupt"
	}
	verbose := argBool(args, "verbose", false)
	// Default true for codex_review!
	disableNestedMCP := argBool(args, "disable_nested_mcp", true)
	webhookURL, err := persistence.ResolveAndValidateWebhookURL(argString(args, "webhook_url"))
	if err != nil {
		return toolErrorResult(err)
	}
	timeout := clampTimeoutFn(argFloatPtr(args, "timeout_sec"))
	queueWaitSec := parseQueueWaitSec(args)

	target, err := buildReviewTarget(
		argString(args, "base"),
		argString(args, "commit"),
		argString(args, "title"),
		argString(args, "prompt"),
		argBoolPtr(args, "uncommitted"),
		argBool(args, "adversarial", false),
	)
	if err != nil {
		return toolErrorResult(err)
	}

	force := argBool(args, "force", false)
	roundBudget, rollbackRound, err := s.rounds.ReserveReview(cwd, force)
	if err != nil {
		return toolErrorResult(err)
	}
	roundCommitted := false
	defer func() {
		if !roundCommitted {
			rollbackRound()
		}
	}()

	releaseSlot, err := s.slots.Acquire(ctx, true, queueWaitSec)
	if err != nil {
		if isTask && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return toolErrorResult(err)
	}
	slotOwnedByTurn := false
	defer func() {
		if !slotOwnedByTurn {
			releaseSlot()
		}
	}()

	if err := runGatewayPreChecks(ctx, gateway, model); err != nil {
		return toolErrorResult(err)
	}
	client, err := s.Mgr.GetClient(ctx, gateway, disableNestedMCP)
	if err != nil {
		return toolErrorResult(err)
	}

	threadParams := map[string]any{
		"cwd":            cwd,
		"approvalPolicy": "never",
		"sandbox":        "read-only",
		"ephemeral":      false,
	}
	if model != "" {
		threadParams["model"] = model
	} else {
		threadParams["model"] = nil
	}
	if effort != "" {
		threadParams["config"] = map[string]any{"model_reasoning_effort": effort}
	}

	rawThread, err := client.Request(ctx, "thread/start", threadParams, 30*time.Second, nil)
	if err != nil {
		return toolErrorResult(err)
	}
	var threadRes struct {
		Thread struct {
			ID string `json:"id"`
		} `json:"thread"`
		Model           string `json:"model"`
		ReasoningEffort string `json:"reasoningEffort"`
	}
	_ = json.Unmarshal(rawThread, &threadRes)
	threadID := threadRes.Thread.ID
	if threadID == "" {
		return toolErrorResult(errors.New("codex app-server thread/start did not return thread.id"))
	}
	s.Mgr.MarkThreadLoaded(client.ClientKey, threadID)

	progressToken, emitProgress := s.makeProgressEmitter(ctx, req, !background || isTask)
	effModel := model
	if effModel == "" {
		effModel = threadRes.Model
	}
	effEffort := effort
	if effEffort == "" {
		effEffort = threadRes.ReasoningEffort
	}

	var rec *appserver.TurnRecord
	registerFromResp := func(raw json.RawMessage) error {
		var rr struct {
			ReviewThreadID string `json:"reviewThreadId"`
			Turn           struct {
				ID string `json:"id"`
			} `json:"turn"`
		}
		_ = json.Unmarshal(raw, &rr)
		if rr.Turn.ID == "" {
			return nil
		}
		reviewThreadID := rr.ReviewThreadID
		if reviewThreadID == "" {
			reviewThreadID = threadID
		}
		if reviewThreadID != threadID {
			s.Mgr.MarkThreadLoaded(client.ClientKey, reviewThreadID)
		}
		rec = appserver.CreateTurnRecord(appserver.TurnParams{
			ThreadID:         reviewThreadID,
			TurnID:           rr.Turn.ID,
			Gateway:          gateway,
			Tool:             "review",
			Sandbox:          "read-only",
			DisableNestedMCP: disableNestedMCP,
			AppServerPID:     client.PID(),
			Model:            effModel,
			ReasoningEffort:  effEffort,
			CWD:              cwd,
			ProgressToken:    progressToken,
			EmitProgress:     emitProgress,
			WebhookURL:       webhookURL,
		}, releaseSlot)
		slotOwnedByTurn = true
		roundCommitted = true
		client.RegisterTurn(rec)
		return nil
	}

	rawReview, err := client.Request(ctx, "review/start", map[string]any{
		"threadId": threadID,
		"target":   target,
		"delivery": "inline",
	}, 30*time.Second, registerFromResp)
	if err != nil {
		return toolErrorResult(err)
	}
	if rec == nil {
		_ = registerFromResp(rawReview)
	}
	if rec == nil {
		return toolErrorResult(errors.New("codex app-server review/start did not return turn.id"))
	}

	if isTask {
		if err := s.waitForTaskTurn(ctx, client, rec); err != nil {
			return nil, err
		}
		return formatTurnToolResultWithBudget(rec, appserver.TurnPayloadOptions{Verbose: verbose}, roundBudget), nil
	}
	if background {
		return formatTurnToolResultWithBudget(rec, appserver.TurnPayloadOptions{IsBackgroundStart: true}, roundBudget), nil
	}
	timedOut, detached := s.waitForTurnOrTimeout(ctx, req, client, rec, timeout, onTimeout)
	return formatTurnToolResultWithBudget(rec, appserver.TurnPayloadOptions{
		TimedOut:          timedOut,
		DetachedOnTimeout: detached,
		Verbose:           verbose,
	}, roundBudget), nil
}

// ─── codex_control (poll, batch poll, steer, interrupt, compact) ────────────

func (s *Server) handleBatchPoll(ctx context.Context, req mcpgolib.CallToolRequest, args map[string]any) (*mcpgolib.CallToolResult, error) {
	rawList, ok := args["session_ids"].([]any)
	if !ok || len(rawList) == 0 {
		return toolErrorResult(errors.New("`session_ids` must be a non-empty array of 1 to 16 session IDs"))
	}
	seen := make(map[string]bool)
	sessionIDs := make([]string, 0, len(rawList))
	for _, item := range rawList {
		if str, ok := item.(string); ok {
			trimmed := strings.TrimSpace(str)
			if trimmed != "" && !seen[trimmed] {
				seen[trimmed] = true
				sessionIDs = append(sessionIDs, trimmed)
			}
		}
	}
	if len(sessionIDs) == 0 || len(sessionIDs) > maxBatchPollSessions {
		return toolErrorResult(fmt.Errorf("`session_ids` must contain between 1 and %d non-empty session IDs", maxBatchPollSessions))
	}

	waitMode := "any"
	if argString(args, "wait_mode") == "all" {
		waitMode = "all"
	}
	waitSecPtr := argFloatPtr(args, "wait_sec")
	verbose := argBool(args, "verbose", false)
	globalCursor := parseSinceCursorVal(args["since_cursor"])

	perSessionCursors := make(map[string]*int)
	if rawMap, ok := args["since_cursors"].(map[string]any); ok {
		for sid, val := range rawMap {
			if c := parseSinceCursorVal(val); c != nil {
				perSessionCursors[sid] = c
			}
		}
	}

	diskCache := make(map[string]map[string]any)
	var liveInProgress []*appserver.TurnRecord
	alreadyReadyCount := 0

	for _, sid := range sessionIDs {
		rec := s.Mgr.GetLatestTurn(sid)
		if rec != nil {
			st := rec.GetStatus()
			if st == "inProgress" {
				liveInProgress = append(liveInProgress, rec)
			} else if st == "waitingForInput" {
				// waitingForInput: already ready for caller attention.
				alreadyReadyCount++
			} else {
				// Terminal status: only count as ready once closeDone() has finished
				// finalization and slot release.
				select {
				case <-rec.DoneCh:
					alreadyReadyCount++
				default:
					liveInProgress = append(liveInProgress, rec)
				}
			}
		} else {
			fromDisk := resolveDiskTurn(sid)
			diskCache[sid] = fromDisk
			if fromDisk == nil || fromDisk["status"] != "inProgress" {
				alreadyReadyCount++
			}
		}
	}

	shouldWait := waitSecPtr != nil && *waitSecPtr > 0 && len(liveInProgress) > 0 &&
		!(waitMode == "any" && alreadyReadyCount > 0)

	if shouldWait {
		clampedSec := *waitSecPtr
		if clampedSec < 1 {
			clampedSec = 1
		}
		if clampedSec > 300 {
			clampedSec = 300
		}
		waitCtx, cancel := context.WithTimeout(ctx, time.Duration(clampedSec*float64(time.Second)))
		stopHB := s.startWaitHeartbeat(waitCtx, req, nil, func() string {
			running := 0
			for _, r := range liveInProgress {
				if r.GetStatus() == "inProgress" {
					running++
				}
			}
			return fmt.Sprintf("codex batch poll: %d/%d inProgress", running, len(sessionIDs))
		})
		waitOne := func(r *appserver.TurnRecord) bool {
			for {
				st, wakeCh := r.StatusAndWakeCh()
				if st == "waitingForInput" {
					return true
				}
				if st != "inProgress" {
					select {
					case <-r.DoneCh:
						return true
					case <-waitCtx.Done():
						return false
					}
				}
				select {
				case <-r.DoneCh:
					return true
				case <-wakeCh:
				case <-waitCtx.Done():
					return false
				}
			}
		}
		if waitMode == "all" {
			for _, rec := range liveInProgress {
				if !waitOne(rec) || waitCtx.Err() != nil {
					break
				}
			}
		} else {
			anyDone := make(chan struct{}, len(liveInProgress))
			var wg sync.WaitGroup
			for _, rec := range liveInProgress {
				wg.Add(1)
				go func(r *appserver.TurnRecord) {
					defer wg.Done()
					if !waitOne(r) {
						return
					}
					select {
					case anyDone <- struct{}{}:
					default:
					}
				}(rec)
			}
			select {
			case <-anyDone:
			case <-waitCtx.Done():
			}
			cancel()
			wg.Wait()
		}
		stopHB()
		cancel()
	}

	results := make(map[string]any, len(sessionIDs))
	completedIDs := make([]string, 0)
	failedIDs := make([]string, 0)
	inProgressIDs := make([]string, 0)
	waitingInputIDs := make([]string, 0)

	for _, sid := range sessionIDs {
		cursor := globalCursor
		if c, ok := perSessionCursors[sid]; ok {
			cursor = c
		}
		rec := s.Mgr.GetLatestTurn(sid)
		var entryPayload map[string]any
		if rec != nil {
			entryPayload = appserver.BuildTurnPayloadObject(rec, appserver.TurnPayloadOptions{
				IsPoll:      true,
				Verbose:     verbose,
				SinceCursor: cursor,
			})
		} else {
			var fromDisk map[string]any
			if !shouldWait {
				fromDisk = diskCache[sid]
			} else {
				fromDisk = resolveDiskTurn(sid)
			}
			if fromDisk != nil {
				entryPayload = fromDisk
			} else {
				entryPayload = map[string]any{
					"ok":         false,
					"status":     "not_found",
					"session_id": sid,
					"error":      fmt.Sprintf("No tracked turn found for session_id: %s", sid),
				}
			}
		}
		results[sid] = entryPayload
		st, _ := entryPayload["status"].(string)
		okFlag, _ := entryPayload["ok"].(bool)
		if st == "inProgress" {
			inProgressIDs = append(inProgressIDs, sid)
		} else if st == "waitingForInput" {
			waitingInputIDs = append(waitingInputIDs, sid)
		} else if st == "completed" && okFlag {
			completedIDs = append(completedIDs, sid)
		} else {
			failedIDs = append(failedIDs, sid)
		}
	}

	out := map[string]any{
		"ok":              true,
		"action":          "poll",
		"wait_mode":       waitMode,
		"completed_ids":   completedIDs,
		"failed_ids":      failedIDs,
		"in_progress_ids": inProgressIDs,
		"results":         results,
	}
	if len(waitingInputIDs) > 0 {
		out["waiting_input_ids"] = waitingInputIDs
	}
	if ctx.Err() != nil {
		out["poll_cancelled"] = true
	}
	return formatJSONToolResult(out, false), nil
}

func (s *Server) handleCodexFork(ctx context.Context, req mcpgolib.CallToolRequest, args map[string]any, parentThreadID string, prevRec *appserver.TurnRecord, gateway string, disableNestedMCP bool) (*mcpgolib.CallToolResult, error) {
	isTask := req.Params.Task != nil

	var diskLatest map[string]any
	diskRead := false
	readDiskOnce := func() map[string]any {
		if !diskRead {
			diskRead = true
			diskLatest = persistence.ReadDiskLatest(parentThreadID)
		}
		return diskLatest
	}

	explicitCWD := argString(args, "cwd")
	defaultCWD := s.resolveDefaultCWD(ctx)
	if prevRec != nil && prevRec.CWD != "" {
		defaultCWD = prevRec.CWD
	} else if disk := readDiskOnce(); disk != nil {
		if dCWD, ok := disk["cwd"].(string); ok && dCWD != "" {
			defaultCWD = dCWD
		}
	}
	cwd, err := config.ValidateDirectory(explicitCWD, defaultCWD)
	if err != nil {
		return toolErrorResult(err)
	}

	model := argString(args, "model")
	effort := parseReasoningEffort(argString(args, "reasoning_effort"))

	sandbox := ""
	switch rawSandbox := argString(args, "sandbox"); rawSandbox {
	case "read-only", "workspace-write", "danger-full-access":
		sandbox = rawSandbox
	case "":
		if prevRec != nil && prevRec.Sandbox != "" {
			sandbox = prevRec.Sandbox
		}
	default:
		return toolErrorResult(fmt.Errorf("invalid `sandbox` %q: expected one of \"read-only\", \"workspace-write\", \"danger-full-access\"", rawSandbox))
	}

	fallbackApproval := ""
	if prevRec != nil && prevRec.ApprovalPolicy != "" {
		fallbackApproval = prevRec.ApprovalPolicy
	} else if ap := s.Mgr.GetApprovalPolicyForThread(parentThreadID); ap != "" {
		fallbackApproval = ap
	} else if disk := readDiskOnce(); disk != nil {
		if ap, ok := disk["approval_policy"].(string); ok && ap != "" {
			fallbackApproval = ap
		}
	}
	approvalPolicy, err := parseApprovalPolicy(args, fallbackApproval)
	if err != nil {
		return toolErrorResult(err)
	}

	prompt := argString(args, "prompt")
	var outputSchema map[string]any
	var webhookURL string
	var roundBudget *RoundBudget
	rollbackRound := func() {}
	roundCommitted := false
	releaseSlot := func() {}
	slotOwnedByTurn := false

	background := argBool(args, "background", false)
	onTimeout := "detach"
	if argString(args, "on_timeout") == "interrupt" {
		onTimeout = "interrupt"
	}
	verbose := argBool(args, "verbose", false)
	timeout := clampTimeoutFn(argFloatPtr(args, "timeout_sec"))
	queueWaitSec := parseQueueWaitSec(args)
	force := argBool(args, "force", false)

	if prompt != "" {
		outputSchema, err = parseOutputSchema(args)
		if err != nil {
			return toolErrorResult(err)
		}
		webhookURL, err = persistence.ResolveAndValidateWebhookURL(argString(args, "webhook_url"))
		if err != nil {
			return toolErrorResult(err)
		}
		roundBudget, rollbackRound, err = s.rounds.ReserveExec(cwd, force)
		if err != nil {
			return toolErrorResult(err)
		}
		defer func() {
			if !roundCommitted {
				rollbackRound()
			}
		}()

		releaseSlot, err = s.slots.Acquire(ctx, false, queueWaitSec)
		if err != nil {
			if isTask && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return toolErrorResult(err)
		}
		defer func() {
			if !slotOwnedByTurn {
				releaseSlot()
			}
		}()
	}

	if err := runGatewayPreChecks(ctx, gateway, model); err != nil {
		return toolErrorResult(err)
	}
	client, err := s.Mgr.GetClient(ctx, gateway, disableNestedMCP)
	if err != nil {
		return toolErrorResult(err)
	}

	forkParams := map[string]any{
		"threadId":       parentThreadID,
		"approvalPolicy": approvalPolicy,
	}
	if explicitCWD != "" {
		forkParams["cwd"] = cwd
	}
	if model != "" {
		forkParams["model"] = model
	}
	if sandbox != "" {
		forkParams["sandbox"] = sandbox
	}

	rawFork, err := client.Request(ctx, "thread/fork", forkParams, 30*time.Second, nil)
	if err != nil {
		return toolErrorResult(err)
	}
	var forkRes struct {
		Thread struct {
			ID  string `json:"id"`
			CWD string `json:"cwd"`
		} `json:"thread"`
		CWD             string `json:"cwd"`
		Model           string `json:"model"`
		ReasoningEffort string `json:"reasoningEffort"`
	}
	_ = json.Unmarshal(rawFork, &forkRes)
	newThreadID := forkRes.Thread.ID
	if newThreadID == "" {
		return toolErrorResult(errors.New("codex app-server thread/fork did not return thread.id"))
	}
	if explicitCWD == "" {
		if forkRes.CWD != "" {
			cwd = forkRes.CWD
		} else if forkRes.Thread.CWD != "" {
			cwd = forkRes.Thread.CWD
		}
	}
	s.Mgr.MarkThreadLoaded(client.ClientKey, newThreadID)
	s.Mgr.RecordThreadMeta(newThreadID, gateway, approvalPolicy)

	effModel := model
	if effModel == "" {
		effModel = forkRes.Model
	}
	if effModel == "" && prevRec != nil {
		effModel = prevRec.Model
	}
	effEffort := effort
	if effEffort == "" {
		effEffort = forkRes.ReasoningEffort
	}
	if effEffort == "" && prevRec != nil {
		effEffort = prevRec.ReasoningEffort
	}

	if prompt == "" {
		out := map[string]any{
			"ok":                true,
			"action":            "fork",
			"parent_session_id": parentThreadID,
			"session_id":        newThreadID,
			"cwd":               cwd,
			"model":             effModel,
			"reasoning_effort":  effEffort,
			"gateway":           gateway,
			"approval_policy":   approvalPolicy,
		}
		if sandbox != "" {
			out["sandbox"] = sandbox
		}
		return formatJSONToolResult(out, false), nil
	}

	turnParams := map[string]any{
		"threadId":       newThreadID,
		"input":          buildUserInput(prompt, args["images"], cwd),
		"cwd":            cwd,
		"approvalPolicy": approvalPolicy,
	}
	if model != "" {
		turnParams["model"] = model
	}
	if effort != "" {
		turnParams["effort"] = effort
	}
	if outputSchema != nil {
		turnParams["outputSchema"] = outputSchema
	}

	progressToken, emitProgress := s.makeProgressEmitter(ctx, req, !background || isTask)

	var rec *appserver.TurnRecord
	registerFromResp := func(raw json.RawMessage) error {
		var tr struct {
			Turn struct {
				ID string `json:"id"`
			} `json:"turn"`
		}
		_ = json.Unmarshal(raw, &tr)
		if tr.Turn.ID == "" {
			return nil
		}
		rec = appserver.CreateTurnRecord(appserver.TurnParams{
			ThreadID:         newThreadID,
			ParentSessionID:  parentThreadID,
			TurnID:           tr.Turn.ID,
			Gateway:          gateway,
			Tool:             "fork",
			Sandbox:          sandbox,
			ApprovalPolicy:   approvalPolicy,
			DisableNestedMCP: disableNestedMCP,
			AppServerPID:     client.PID(),
			Model:            effModel,
			ReasoningEffort:  effEffort,
			CWD:              cwd,
			ProgressToken:    progressToken,
			EmitProgress:     emitProgress,
			WebhookURL:       webhookURL,
		}, releaseSlot)
		slotOwnedByTurn = true
		roundCommitted = true
		s.rounds.RecordThreadInitialTurn(newThreadID)
		client.RegisterTurn(rec)
		return nil
	}

	rawTurn, err := client.Request(ctx, "turn/start", turnParams, 30*time.Second, registerFromResp)
	if err != nil {
		return toolErrorResult(err)
	}
	if rec == nil {
		_ = registerFromResp(rawTurn)
	}
	if rec == nil {
		return toolErrorResult(errors.New("codex app-server turn/start did not return turn.id"))
	}

	extras := map[string]any{"parent_session_id": parentThreadID}
	if isTask {
		if err := s.waitForTaskTurn(ctx, client, rec); err != nil {
			return nil, err
		}
		return formatTurnToolResultWithExtras(rec, appserver.TurnPayloadOptions{Verbose: verbose}, roundBudget, extras), nil
	}
	if background {
		return formatTurnToolResultWithExtras(rec, appserver.TurnPayloadOptions{IsBackgroundStart: true}, roundBudget, extras), nil
	}
	timedOut, detached := s.waitForTurnOrTimeout(ctx, req, client, rec, timeout, onTimeout)
	return formatTurnToolResultWithExtras(rec, appserver.TurnPayloadOptions{
		TimedOut:          timedOut,
		DetachedOnTimeout: detached,
		Verbose:           verbose,
	}, roundBudget, extras), nil
}

func (s *Server) handleCodexControl(ctx context.Context, req mcpgolib.CallToolRequest) (*mcpgolib.CallToolResult, error) {
	ctx, cancelShutdown := s.withShutdownContext(ctx)
	defer cancelShutdown()

	args := req.GetArguments()
	action := argString(args, "action")
	if action == "poll" {
		if _, hasList := args["session_ids"]; hasList {
			return s.handleBatchPoll(ctx, req, args)
		}
	}

	threadID := argString(args, "session_id")
	if threadID == "" {
		if action == "poll" {
			return toolErrorResult(errors.New("`session_id` (or `session_ids`) is required when action=\"poll\""))
		}
		return toolErrorResult(errors.New("`session_id` is required"))
	}

	rec := s.Mgr.GetLatestTurn(threadID)
	gateway := argString(args, "gateway")
	if gateway != "magpie" && gateway != "default" {
		if rec != nil && rec.Gateway != "" {
			gateway = rec.Gateway
		} else if gw := s.Mgr.GetGatewayForThread(threadID); gw != "" {
			gateway = gw
		} else if disk := persistence.ReadDiskLatest(threadID); disk != nil {
			if gw, ok := disk["gateway"].(string); ok && gw != "" {
				gateway = gw
			}
		}
		if gateway != "magpie" {
			gateway = "default"
		}
	}
	verbose := argBool(args, "verbose", false)
	sinceCursor := parseSinceCursorVal(args["since_cursor"])

	if action == "poll" {
		if rec == nil {
			if fromDisk := resolveDiskTurn(threadID); fromDisk != nil {
				okVal, _ := fromDisk["ok"].(bool)
				return formatJSONToolResult(fromDisk, !okVal), nil
			}
			return toolErrorResult(fmt.Errorf("No tracked turn found for session_id: %s", threadID))
		}
		if waitSecPtr := argFloatPtr(args, "wait_sec"); waitSecPtr != nil && *waitSecPtr > 0 {
			st, _ := rec.StatusAndWakeCh()
			if st != "waitingForInput" {
				needWait := st == "inProgress"
				if !needWait {
					select {
					case <-rec.DoneCh:
					default:
						needWait = true
					}
				}
				if needWait {
					clamped := *waitSecPtr
					if clamped < 1 {
						clamped = 1
					}
					if clamped > 300 {
						clamped = 300
					}
					stopHB := s.startWaitHeartbeat(ctx, req, nil, func() string { return formatTurnHeartbeat(rec) })
					timer := time.NewTimer(time.Duration(clamped * float64(time.Second)))
					for {
						curSt, wakeCh := rec.StatusAndWakeCh()
						if curSt == "waitingForInput" {
							break
						}
						if curSt != "inProgress" {
							select {
							case <-rec.DoneCh:
							case <-timer.C:
							case <-ctx.Done():
							}
							break
						}
						select {
						case <-rec.DoneCh:
							goto pollWaitDone
						case <-wakeCh:
						case <-timer.C:
							goto pollWaitDone
						case <-ctx.Done():
							goto pollWaitDone
						}
					}
				pollWaitDone:
					timer.Stop()
					stopHB()
				}
			}
		}
		return formatTurnToolResult(rec, appserver.TurnPayloadOptions{
			IsPoll:        true,
			PollCancelled: ctx.Err() != nil,
			Verbose:       verbose,
			SinceCursor:   sinceCursor,
		}), nil
	}

	disableNestedMCP := false
	if b := argBoolPtr(args, "disable_nested_mcp"); b != nil {
		disableNestedMCP = *b
	} else if rec != nil {
		disableNestedMCP = rec.DisableNestedMCP
	}

	if action == "fork" {
		return s.handleCodexFork(ctx, req, args, threadID, rec, gateway, disableNestedMCP)
	}

	if action == "respond" {
		client := s.Mgr.GetExistingClient(gateway, disableNestedMCP)
		if client == nil {
			return toolErrorResult(fmt.Errorf("no active app-server client with pending requests for session %s", threadID))
		}
		reqID, remaining, err := client.RespondToServerRequest(
			threadID,
			argString(args, "request_id"),
			argString(args, "decision"),
			args["answers"],
		)
		if err != nil {
			return toolErrorResult(err)
		}
		return formatJSONToolResult(map[string]any{
			"ok":                         true,
			"action":                     "respond",
			"session_id":                 threadID,
			"request_id":                 reqID,
			"remaining_pending_requests": remaining,
		}, false), nil
	}

	client, err := s.Mgr.GetClient(ctx, gateway, disableNestedMCP)
	if err != nil {
		return toolErrorResult(err)
	}

	switch action {
	case "steer":
		prompt := argString(args, "prompt")
		if prompt == "" {
			return toolErrorResult(errors.New("`prompt` is required when action=\"steer\""))
		}
		activeTurnID := argString(args, "turn_id")
		if activeTurnID == "" && rec != nil && rec.IsActive() {
			activeTurnID = rec.GetActiveTurnID()
		}
		if activeTurnID == "" {
			return toolErrorResult(fmt.Errorf("Session %s has no active in-progress turn to steer (use codex_resume instead)", threadID))
		}
		cwd := s.resolveDefaultCWD(ctx)
		if rec != nil && rec.CWD != "" {
			cwd = rec.CWD
		}
		actualTurnID, err := steerTurnWithRetry(ctx, client, rec, threadID, activeTurnID, buildUserInput(prompt, args["images"], cwd))
		if err != nil {
			return toolErrorResult(err)
		}
		if rec != nil {
			rec.PushRecentEvent("steered: " + config.TruncateInline(prompt, 100))
		}
		return formatJSONToolResult(map[string]any{
			"ok":         true,
			"action":     "steer",
			"session_id": threadID,
			"turn_id":    actualTurnID,
		}, false), nil

	case "interrupt":
		activeTurnID := argString(args, "turn_id")
		if activeTurnID == "" && rec != nil && rec.IsActive() {
			activeTurnID = rec.GetActiveTurnID()
		}
		if activeTurnID == "" {
			st := "idle"
			if rec != nil {
				st = rec.GetStatus()
			}
			return formatJSONToolResult(map[string]any{
				"ok":          true,
				"action":      "interrupt",
				"session_id":  threadID,
				"interrupted": false,
				"status":      st,
			}, false), nil
		}
		actualTurnID, err := interruptTurnWithRetry(ctx, client, rec, threadID, activeTurnID)
		if err != nil {
			return toolErrorResult(err)
		}
		if rec != nil {
			client.MarkInterruptRequested(rec)
		}
		return formatJSONToolResult(map[string]any{
			"ok":          true,
			"action":      "interrupt",
			"session_id":  threadID,
			"turn_id":     actualTurnID,
			"interrupted": true,
		}, false), nil

	case "compact":
		if !s.Mgr.IsThreadLoaded(client.ClientKey, threadID) {
			if _, err := client.Request(ctx, "thread/resume", map[string]any{
				"threadId":       threadID,
				"approvalPolicy": "never",
				"excludeTurns":   true,
			}, 30*time.Second, nil); err != nil {
				return toolErrorResult(err)
			}
			s.Mgr.MarkThreadLoaded(client.ClientKey, threadID)
		}
		if _, err := client.Request(ctx, "thread/compact/start", map[string]any{
			"threadId": threadID,
		}, 30*time.Second, nil); err != nil {
			return toolErrorResult(err)
		}
		return formatJSONToolResult(map[string]any{
			"ok":         true,
			"action":     "compact",
			"session_id": threadID,
			"started":    true,
		}, false), nil

	default:
		return toolErrorResult(fmt.Errorf("Unknown action %q. Expected one of: poll, steer, interrupt, compact, respond, fork", action))
	}
}

// ─── codex_status ───────────────────────────────────────────────────────────

func (s *Server) getCodexCLIVersion(forceRefresh bool) string {
	s.verMu.Lock()
	if !forceRefresh && s.codexVerDone {
		v := s.codexVerCache
		s.verMu.Unlock()
		return v
	}
	s.verMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), codexVersionCmdTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, config.ResolveCodexBin(), "--version")
	out, err := cmd.Output()
	ver := ""
	if err == nil {
		ver = strings.TrimSpace(string(out))
	}

	s.verMu.Lock()
	s.codexVerCache = ver
	s.codexVerDone = true
	s.verMu.Unlock()
	return ver
}

func fetchCompactThreads(ctx context.Context, client *appserver.Client, limit int, cwdFilter, searchTerm string) ([]map[string]any, any, error) {
	listParams := map[string]any{
		"limit":         limit,
		"sortKey":       "updated_at",
		"sortDirection": "desc",
	}
	if cwdFilter != "" {
		listParams["cwd"] = cwdFilter
	}
	if searchTerm != "" {
		listParams["searchTerm"] = searchTerm
	}
	raw, err := client.Request(ctx, "thread/list", listParams, 8*time.Second, nil)
	if err != nil {
		return nil, nil, err
	}
	var parsed struct {
		Data       []map[string]any `json:"data"`
		Threads    []map[string]any `json:"threads"`
		NextCursor any              `json:"nextCursor"`
		NextCur2   any              `json:"next_cursor"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, nil, err
	}
	items := parsed.Data
	if len(items) == 0 && len(parsed.Threads) > 0 {
		items = parsed.Threads
	}
	nextCursor := parsed.NextCursor
	if nextCursor == nil {
		nextCursor = parsed.NextCur2
	}

	secrets := config.CollectSecretsToRedact()
	firstStr := func(m map[string]any, keys ...string) string {
		for _, k := range keys {
			if s, ok := m[k].(string); ok && strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
		}
		return ""
	}
	firstAny := func(m map[string]any, keys ...string) any {
		for _, k := range keys {
			if v, ok := m[k]; ok && v != nil {
				return v
			}
		}
		return nil
	}

	threads := make([]map[string]any, 0, len(items))
	for _, it := range items {
		sid := firstStr(it, "id", "threadId", "session_id")
		if sid == "" {
			continue
		}
		title := firstStr(it, "title", "preview", "firstMessage", "name")
		if title != "" {
			title = config.TruncateInline(config.RedactText(title, secrets), 120)
		}
		entry := map[string]any{
			"session_id": sid,
		}
		if v := firstStr(it, "cwd"); v != "" {
			entry["cwd"] = config.RedactText(v, secrets)
		}
		if v := firstStr(it, "model"); v != "" {
			entry["model"] = v
		}
		if v := firstStr(it, "reasoningEffort", "reasoning_effort", "effort"); v != "" {
			entry["reasoning_effort"] = v
		}
		if v := firstStr(it, "source"); v != "" {
			entry["source"] = v
		}
		if v := firstStr(it, "originator"); v != "" {
			entry["originator"] = v
		}
		if title != "" {
			entry["title"] = title
		}
		if v := firstAny(it, "updatedAt", "updated_at"); v != nil {
			entry["updated_at"] = v
		}
		if v := firstAny(it, "tokensUsed", "tokens_used"); v != nil {
			entry["tokens_used"] = v
		}
		threads = append(threads, entry)
	}
	return threads, nextCursor, nil
}

func (s *Server) handleCodexStatus(ctx context.Context, req mcpgolib.CallToolRequest) (*mcpgolib.CallToolResult, error) {
	ctx, cancelShutdown := s.withShutdownContext(ctx)
	defer cancelShutdown()

	args := req.GetArguments()
	forceRefresh := argBool(args, "force_refresh", false)
	rawDetail := argString(args, "detail")
	detail := "summary"
	switch rawDetail {
	case "summary", "models", "threads", "full":
		detail = rawDetail
	default:
		if forceRefresh {
			detail = "full"
		}
	}
	includeModels := detail == "models" || detail == "full" || forceRefresh
	includeThreads := detail == "threads" || detail == "full"

	threadLimit := 15
	if p := argFloatPtr(args, "limit"); p != nil {
		v := int(*p)
		if v < 1 {
			v = 1
		}
		if v > 50 {
			v = 50
		}
		threadLimit = v
	}
	searchTerm := argString(args, "search")

	cwdFilter := argString(args, "cwd")
	if cwdFilter != "" {
		if filepath.IsAbs(cwdFilter) {
			cwdFilter = filepath.Clean(cwdFilter)
		} else {
			base := s.resolveDefaultCWD(ctx)
			if absBase, err := filepath.Abs(base); err == nil {
				base = absBase
			}
			cwdFilter = filepath.Clean(filepath.Join(base, cwdFilter))
		}
	}

	cfg := config.ParseDefaultCodexConfig()
	effectiveDefaultURL := strings.TrimSpace(os.Getenv("CODEX_MCP_UPSTREAM_URL"))
	if effectiveDefaultURL == "" && cfg != nil && cfg.BaseURL != nil {
		effectiveDefaultURL = strings.TrimSpace(*cfg.BaseURL)
	}
	var defaultURLVal any
	if effectiveDefaultURL != "" {
		defaultURLVal = effectiveDefaultURL
	}

	var codexVersion string
	var appServerInfo map[string]any
	var gateways map[string]any
	var threadsList []map[string]any
	var nextCursor any
	var threadsErr string

	if !includeModels && !includeThreads {
		codexVersion = s.getCodexCLIVersion(false)
		existing := s.Mgr.GetExistingClient("default", false)
		running := false
		var pid any
		var ua any
		if existing != nil {
			r, p, u := existing.StatusInfo()
			running = r
			if r && p > 0 {
				pid = p
			}
			if u != "" {
				ua = u
			}
		}
		appServerInfo = map[string]any{
			"running":              running,
			"pid":                  pid,
			"user_agent":           ua,
			"idle_ttl_sec":         int(config.GetIdleTTL().Seconds()),
			"max_concurrent_turns": config.GetMaxConcurrentTurns(),
		}
		gateways = map[string]any{
			"default": map[string]any{"base_url": defaultURLVal},
			"magpie":  map[string]any{"base_url": config.MagpieBaseURL()},
		}
	} else if includeThreads && !includeModels {
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			codexVersion = s.getCodexCLIVersion(false)
		}()
		go func() {
			defer wg.Done()
			client, err := s.Mgr.GetClient(ctx, "default", false)
			if err != nil {
				appServerInfo = map[string]any{"running": false, "error": err.Error()}
				threadsList = []map[string]any{}
				threadsErr = err.Error()
				return
			}
			running, pid, ua := client.StatusInfo()
			var pidVal, uaVal any
			if running && pid > 0 {
				pidVal = pid
			}
			if ua != "" {
				uaVal = ua
			}
			appServerInfo = map[string]any{
				"running":              running,
				"pid":                  pidVal,
				"user_agent":           uaVal,
				"idle_ttl_sec":         int(config.GetIdleTTL().Seconds()),
				"max_concurrent_turns": config.GetMaxConcurrentTurns(),
			}
			tl, nc, terr := fetchCompactThreads(ctx, client, threadLimit, cwdFilter, searchTerm)
			if terr != nil {
				threadsList = []map[string]any{}
				threadsErr = terr.Error()
				return
			}
			threadsList = tl
			nextCursor = nc
		}()
		wg.Wait()
		gateways = map[string]any{
			"default": map[string]any{"base_url": defaultURLVal},
			"magpie":  map[string]any{"base_url": config.MagpieBaseURL()},
		}
	} else {
		var wg sync.WaitGroup
		var verOut string
		var appOut map[string]any
		var magpieOut *catalog.MagpieCatalog
		var defaultOut *catalog.DefaultGatewayCatalog

		wg.Add(4)
		go func() {
			defer wg.Done()
			verOut = s.getCodexCLIVersion(forceRefresh)
		}()
		go func() {
			defer wg.Done()
			client, err := s.Mgr.GetClient(ctx, "default", false)
			if err != nil {
				appOut = map[string]any{"running": false, "error": err.Error()}
				if includeThreads {
					threadsList = []map[string]any{}
					threadsErr = err.Error()
				}
				return
			}
			var innerWG sync.WaitGroup
			var modelsOut []map[string]any
			var modelsErr error
			innerWG.Add(1)
			go func() {
				defer innerWG.Done()
				rawList, lerr := client.Request(ctx, "model/list", map[string]any{"limit": 50}, 8*time.Second, nil)
				if lerr != nil {
					modelsErr = lerr
					return
				}
				var parsed struct {
					Data []struct {
						ID                     string  `json:"id"`
						Model                  string  `json:"model"`
						DisplayName            string  `json:"displayName"`
						IsDefault              bool    `json:"isDefault"`
						DefaultReasoningEffort *string `json:"defaultReasoningEffort"`
					} `json:"data"`
				}
				_ = json.Unmarshal(rawList, &parsed)
				modelsOut = make([]map[string]any, 0, len(parsed.Data))
				for _, m := range parsed.Data {
					id := m.ID
					if id == "" {
						id = m.Model
					}
					disp := m.DisplayName
					if disp == "" {
						disp = id
					}
					modelsOut = append(modelsOut, map[string]any{
						"id":             id,
						"display_name":   disp,
						"is_default":     m.IsDefault,
						"default_effort": m.DefaultReasoningEffort,
					})
				}
			}()
			if includeThreads {
				innerWG.Add(1)
				go func() {
					defer innerWG.Done()
					tl, nc, terr := fetchCompactThreads(ctx, client, threadLimit, cwdFilter, searchTerm)
					if terr != nil {
						threadsList = []map[string]any{}
						threadsErr = terr.Error()
						return
					}
					threadsList = tl
					nextCursor = nc
				}()
			}
			innerWG.Wait()

			if modelsErr != nil {
				appOut = map[string]any{"running": false, "error": modelsErr.Error()}
				return
			}
			_, pid, ua := client.StatusInfo()
			appOut = map[string]any{
				"running":              true,
				"pid":                  pid,
				"user_agent":           ua,
				"idle_ttl_sec":         int(config.GetIdleTTL().Seconds()),
				"max_concurrent_turns": config.GetMaxConcurrentTurns(),
				"models":               modelsOut,
			}
		}()
		go func() {
			defer wg.Done()
			magpieOut = catalog.DiscoverMagpieModels(ctx, forceRefresh)
		}()
		go func() {
			defer wg.Done()
			defaultOut = catalog.DiscoverDefaultGatewayModels(ctx, effectiveDefaultURL, forceRefresh)
		}()
		wg.Wait()

		codexVersion = verOut
		appServerInfo = appOut

		defMap := structToMap(defaultOut)
		defMap["base_url"] = defaultURLVal
		magMap := structToMap(magpieOut)
		magMap["base_url"] = config.MagpieBaseURL()
		gateways = map[string]any{
			"default": defMap,
			"magpie":  magMap,
		}
	}

	activeList := s.Mgr.ActiveTurns()
	activeTurns := make([]map[string]any, 0, len(activeList))
	for _, t := range activeList {
		if cwdFilter != "" && !hasPathPrefix(t.CWD, cwdFilter) {
			continue
		}
		payload := appserver.BuildTurnPayloadObject(t, appserver.TurnPayloadOptions{IsPoll: true})
		elapsedMs, _ := payload["duration_ms"].(int64)
		elapsedSec := math.Round(float64(elapsedMs)/100.0) / 10.0
		var effortVal any
		if t.ReasoningEffort != "" {
			effortVal = t.ReasoningEffort
		}
		item := map[string]any{
			"session_id":       t.ThreadID,
			"turn_id":          t.GetActiveTurnID(),
			"status":           t.GetStatus(),
			"tool":             t.Tool,
			"cwd":              t.CWD,
			"gateway":          t.Gateway,
			"model":            t.Model,
			"reasoning_effort": effortVal,
			"started_at":       t.CreatedAt,
			"elapsed_sec":      elapsedSec,
			"elapsed_ms":       elapsedMs,
			"phase":            payload["phase"],
			"idle_sec":         payload["idle_sec"],
			"answer_chars":     payload["answer_chars"],
			"recent_events":    appserver.RecentEventSummary(t, 2, nil, 80),
		}
		if ac, ok := payload["active_cmd"]; ok {
			item["active_cmd"] = ac
		}
		if pr, ok := payload["pending_requests"]; ok {
			item["pending_requests"] = pr
		}
		activeTurns = append(activeTurns, item)
	}

	s.runtimeMu.Lock()
	dInfo := s.runtimeInfo
	s.runtimeMu.Unlock()

	var sockVal, httpVal any
	if dInfo.Socket != "" {
		sockVal = dInfo.Socket
	}
	if dInfo.HTTPAddr != "" {
		httpVal = dInfo.HTTPAddr
	}
	var verVal any
	if codexVersion != "" {
		verVal = codexVersion
	}

	status := map[string]any{
		"backend":        "codex-app-server",
		"server_version": config.ServerVersion,
		"detail":         detail,
		"daemon": map[string]any{
			"mode":              dInfo.Mode,
			"pid":               dInfo.PID,
			"socket":            sockVal,
			"http_addr":         httpVal,
			"connected_clients": s.ConnectedClientCount(),
		},
		"concurrency":    s.SlotStats(),
		"round_limits":   s.RoundLimits(),
		"codex_bin":      config.ResolveCodexBin(),
		"codex_version":  verVal,
		"default_config": cfg,
		"app_server":     appServerInfo,
		"active_turns":   activeTurns,
		"keys": map[string]any{
			"provider_key_present": config.ReadProviderAPIKey(cfg) != "",
			"magpie_key_present":   config.ReadMagpieAPIKey() != "",
		},
		"gateways": gateways,
	}
	if includeThreads {
		if threadsList == nil {
			threadsList = []map[string]any{}
		}
		status["threads"] = threadsList
		status["next_cursor"] = nextCursor
		if threadsErr != "" {
			status["threads_error"] = config.RedactText(threadsErr)
		}
	}
	return formatJSONToolResult(status, false), nil
}

func hasPathPrefix(target, prefix string) bool {
	if target == prefix {
		return true
	}
	cleanTarget := filepath.Clean(target)
	cleanPrefix := filepath.Clean(prefix)
	if cleanTarget == cleanPrefix {
		return true
	}
	if !strings.HasSuffix(cleanPrefix, string(filepath.Separator)) {
		cleanPrefix += string(filepath.Separator)
	}
	return strings.HasPrefix(cleanTarget, cleanPrefix)
}

func structToMap(v any) map[string]any {
	out := make(map[string]any)
	raw, err := json.Marshal(v)
	if err != nil {
		return out
	}
	_ = json.Unmarshal(raw, &out)
	return out
}

// ─── Dynamic mcp-go Tool Registration ───────────────────────────────────────

func (s *Server) buildServerTools() []mcpgoserver.ServerTool {
	cfg := config.ParseDefaultCodexConfig()
	defaultModel := "default"
	if cfg != nil && cfg.Model != nil && *cfg.Model != "" {
		defaultModel = *cfg.Model
	}
	defaultEffort := "medium"
	if cfg != nil && cfg.ModelReasoningEffort != nil && *cfg.ModelReasoningEffort != "" {
		defaultEffort = *cfg.ModelReasoningEffort
	}

	queueWaitDesc := fmt.Sprintf("Seconds to wait if all concurrency slots are full (0-120, default %d; 0 fails immediately).", config.GetQueueWaitSec())

	execTool := mcpgolib.NewTool("codex_exec",
		mcpgolib.WithDescription(fmt.Sprintf("Run a coding, debugging, refactoring, or research task via persistent native OpenAI `codex app-server` (zero cold-start, dynamic cwd across repos/worktrees, native harness/AGENTS.md/remote_compaction; default model=%s, effort=%s). Supports structured JSON output (`output_schema`), interactive approvals (`approval_policy`), sync wait (default `on_timeout: \"detach\"`), or `background: true` / MCP Tasks. Returns `session_id` for multi-turn `codex_resume` or `codex_control(action=\"fork\")`.", defaultModel, defaultEffort)),
		mcpgolib.WithTaskSupport(mcpgolib.TaskSupportOptional),
		mcpgolib.WithString("prompt", mcpgolib.Required(), mcpgolib.Description("Self-contained instructions for Codex.")),
		mcpgolib.WithString("cwd", mcpgolib.Description("Absolute path to the target project or git worktree directory (dynamically loaded per thread; defaults to current directory).")),
		mcpgolib.WithString("model", mcpgolib.Description(fmt.Sprintf("Optional model override (live default from ~/.codex/config.toml: %q; call `codex_status(detail=\"models\")` to discover available models).", defaultModel))),
		mcpgolib.WithString("reasoning_effort", mcpgolib.Enum("low", "medium", "high", "xhigh"), mcpgolib.Description(fmt.Sprintf("Optional reasoning effort override (live default: %q).", defaultEffort))),
		mcpgolib.WithString("sandbox", mcpgolib.Enum("read-only", "workspace-write", "danger-full-access"), mcpgolib.Description("Sandbox policy for shell commands (default: \"workspace-write\"; use \"read-only\" for audits/analysis).")),
		mcpgolib.WithString("approval_policy", mcpgolib.Enum("never", "on-request", "untrusted"), mcpgolib.Description("Command/file approval policy: \"never\" (default for autonomous runs), \"on-request\", or \"untrusted\". When paused for approval/input, answer via codex_control(action=\"respond\").")),
		mcpgolib.WithObject("output_schema", mcpgolib.Description("Optional JSON Schema object forwarded to `turn/start` (`outputSchema`) to enforce structured JSON final output.")),
		mcpgolib.WithString("gateway", mcpgolib.Enum("default", "magpie"), mcpgolib.Description("Gateway backend: \"default\" uses ~/.codex/config.toml provider; \"magpie\" routes through local Magpie gateway with dynamic model catalog.")),
		mcpgolib.WithBoolean("background", mcpgolib.Description("When true, starts asynchronously and returns session_id for codex_control(poll) (or use MCP task augmentation via params.task).")),
		mcpgolib.WithString("webhook_url", mcpgolib.Description("Optional HTTP(S) callback URL notified on turn completion (loopback allowed by default; other hosts require CODEX_MCP_WEBHOOK_ALLOW_HOSTS).")),
		mcpgolib.WithArray("images", mcpgolib.WithStringItems(), mcpgolib.Description("Optional local image file paths to attach.")),
		mcpgolib.WithBoolean("disable_nested_mcp", mcpgolib.Description("Opt-in: disable ~/.codex/config.toml nested MCP servers (default false = zero config injection).")),
		mcpgolib.WithNumber("timeout_sec", mcpgolib.Description(fmt.Sprintf("Synchronous wait timeout in seconds (default %d, max %d; ignored when background=true).", config.DefaultTimeoutSec, config.MaxTimeoutSec))),
		mcpgolib.WithString("on_timeout", mcpgolib.Enum("detach", "interrupt"), mcpgolib.Description("Behavior if synchronous timeout_sec elapses while turn is still running: \"detach\" (default, keeps turn running in background) or \"interrupt\" (sends turn/interrupt).")),
		mcpgolib.WithNumber("queue_wait_sec", mcpgolib.Description(queueWaitDesc)),
		mcpgolib.WithBoolean("force", mcpgolib.Description("Only set true when the user explicitly authorizes exceeding the per-cwd exec round limit.")),
		mcpgolib.WithBoolean("verbose", mcpgolib.Description("Include full command history and detailed arrays in the MCP response (default false for compact summaries).")),
	)

	resumeTool := mcpgolib.NewTool("codex_resume",
		mcpgolib.WithDescription("Continue a previous native Codex thread by `session_id` on the persistent `codex app-server` (preserving full thread context, `approval_policy`, and remote compaction). Supports `output_schema`, sync (default `on_timeout: \"detach\"`), or `background: true` / MCP Tasks."),
		mcpgolib.WithTaskSupport(mcpgolib.TaskSupportOptional),
		mcpgolib.WithString("session_id", mcpgolib.Required(), mcpgolib.Description("Thread ID returned by a prior codex_exec, codex_review, or codex_control(action=\"fork\") call.")),
		mcpgolib.WithString("prompt", mcpgolib.Required(), mcpgolib.Description("Follow-up instruction for the resumed Codex thread.")),
		mcpgolib.WithString("cwd", mcpgolib.Description("Working directory (should match the original repo/worktree).")),
		mcpgolib.WithString("model", mcpgolib.Description(fmt.Sprintf("Optional model override (live default: %q).", defaultModel))),
		mcpgolib.WithString("reasoning_effort", mcpgolib.Enum("low", "medium", "high", "xhigh")),
		mcpgolib.WithString("approval_policy", mcpgolib.Enum("never", "on-request", "untrusted"), mcpgolib.Description("Optional approval policy override (inherits prior thread policy if omitted, defaulting to \"never\").")),
		mcpgolib.WithObject("output_schema", mcpgolib.Description("Optional JSON Schema object forwarded to `turn/start` (`outputSchema`) to enforce structured JSON final output.")),
		mcpgolib.WithString("gateway", mcpgolib.Enum("default", "magpie")),
		mcpgolib.WithBoolean("background"),
		mcpgolib.WithString("webhook_url"),
		mcpgolib.WithArray("images", mcpgolib.WithStringItems()),
		mcpgolib.WithBoolean("disable_nested_mcp"),
		mcpgolib.WithNumber("timeout_sec"),
		mcpgolib.WithString("on_timeout", mcpgolib.Enum("detach", "interrupt"), mcpgolib.Description("Behavior on sync timeout: \"detach\" (default) keeps running in background; \"interrupt\" stops the turn.")),
		mcpgolib.WithNumber("queue_wait_sec", mcpgolib.Description(queueWaitDesc)),
		mcpgolib.WithBoolean("force", mcpgolib.Description("Only set true when the user explicitly authorizes exceeding the per-thread turn limit.")),
		mcpgolib.WithBoolean("verbose"),
	)

	reviewTool := mcpgolib.NewTool("codex_review",
		mcpgolib.WithDescription(fmt.Sprintf("Run a read-only native Codex code review via `codex app-server` `review/start` (live default model=%s) against uncommitted changes, a base branch, a commit SHA, or custom instructions (can combine `prompt` with `base`, `commit`, or `uncommitted: true`, and enable `adversarial: true` to challenge assumptions/concurrency/security boundaries). Uses reserved review fast-lane slots and enforces a server-side per-cwd review round limit (check `round_budget` in response). Supports sync or `background: true` / MCP Tasks.", defaultModel)),
		mcpgolib.WithReadOnlyHintAnnotation(true),
		mcpgolib.WithDestructiveHintAnnotation(false),
		mcpgolib.WithTaskSupport(mcpgolib.TaskSupportOptional),
		mcpgolib.WithString("cwd", mcpgolib.Description("Absolute path to the Git repository/worktree.")),
		mcpgolib.WithBoolean("uncommitted", mcpgolib.Description("Review staged, unstaged, and untracked changes (default when base/commit/prompt are omitted; can combine with prompt).")),
		mcpgolib.WithString("base", mcpgolib.Description("Review diff against this base branch (e.g. \"main\"; can combine with prompt).")),
		mcpgolib.WithString("commit", mcpgolib.Description("Review changes introduced by this commit SHA (can combine with prompt).")),
		mcpgolib.WithString("title", mcpgolib.Description("Optional commit/review title.")),
		mcpgolib.WithString("prompt", mcpgolib.Description("Optional custom review instructions / checklist (combinable with base, commit, or uncommitted: true).")),
		mcpgolib.WithBoolean("adversarial", mcpgolib.Description("When true, challenges core architectural assumptions, concurrency/failure modes, security boundaries, and unnecessary complexity; reports only concrete evidence-backed P0/P1 findings and concise P2 notes (default false).")),
		mcpgolib.WithString("model", mcpgolib.Description(fmt.Sprintf("Optional model override (live default: %q).", defaultModel))),
		mcpgolib.WithString("reasoning_effort", mcpgolib.Enum("low", "medium", "high", "xhigh")),
		mcpgolib.WithString("gateway", mcpgolib.Enum("default", "magpie")),
		mcpgolib.WithBoolean("background"),
		mcpgolib.WithString("webhook_url"),
		mcpgolib.WithBoolean("disable_nested_mcp", mcpgolib.Description("Disable nested MCP servers during read-only review (default true; pass false to enable them).")),
		mcpgolib.WithNumber("timeout_sec"),
		mcpgolib.WithString("on_timeout", mcpgolib.Enum("detach", "interrupt")),
		mcpgolib.WithNumber("queue_wait_sec", mcpgolib.Description(queueWaitDesc)),
		mcpgolib.WithBoolean("force", mcpgolib.Description("Only set true when the user explicitly authorizes exceeding the per-cwd review round limit.")),
		mcpgolib.WithBoolean("verbose"),
	)

	controlTool := mcpgolib.NewTool("codex_control",
		mcpgolib.WithDescription("Lifecycle & interactive bridge for Codex threads: `poll` (compact liveness/results, wakes immediately on `waitingForInput`, single `session_id` or batch `session_ids` with `wait_mode: \"any\" | \"all\"`, disk recovery with orphan detection, and incremental `since_cursor` / `since_cursors`; recommend `wait_sec: 180`), `respond` (answer pending command/file-change approvals or user-input questions), `fork` (branch an existing thread via `thread/fork`, optionally starting a turn with `prompt`), `steer` (guide a running turn), `interrupt` (stop it), or `compact` (compress the thread)."),
		mcpgolib.WithString("action", mcpgolib.Required(), mcpgolib.Enum("poll", "steer", "interrupt", "compact", "respond", "fork"), mcpgolib.Description("Lifecycle action to perform.")),
		mcpgolib.WithString("session_id", mcpgolib.Description("Thread ID returned by codex_exec / codex_review / fork (required unless action=\"poll\" with session_ids).")),
		mcpgolib.WithArray("session_ids", mcpgolib.WithStringItems(), mcpgolib.MinItems(1), mcpgolib.MaxItems(maxBatchPollSessions), mcpgolib.Description("Batch poll 1-16 session IDs in a single call when action=\"poll\".")),
		mcpgolib.WithString("wait_mode", mcpgolib.Enum("any", "all"), mcpgolib.Description("Batch poll wait mode when session_ids and wait_sec are provided: \"any\" (default) or \"all\".")),
		mcpgolib.WithString("turn_id", mcpgolib.Description("Optional explicit active turn ID for steer/interrupt.")),
		mcpgolib.WithString("request_id", mcpgolib.Description("Pending server request ID to answer when action=\"respond\" (optional if exactly 1 request is pending on session_id).")),
		mcpgolib.WithString("decision", mcpgolib.Enum("accept", "acceptForSession", "decline", "cancel"), mcpgolib.Description("Approval decision when action=\"respond\" for command or file-change approvals.")),
		mcpgolib.WithObject("answers", mcpgolib.Description("Question answers map when action=\"respond\" for `user_input` requests (accepts `{qid: \"str\"}`, `{qid: [\"a\"]}`, or `{qid: {answers: [\"a\"]}}`).")),
		mcpgolib.WithString("prompt", mcpgolib.Description("Steering instruction (required when action=\"steer\") or optional initial prompt to start immediately on a forked thread (when action=\"fork\").")),
		mcpgolib.WithString("cwd", mcpgolib.Description("Optional working directory override when action=\"fork\".")),
		mcpgolib.WithString("model", mcpgolib.Description("Optional model override when action=\"fork\".")),
		mcpgolib.WithString("reasoning_effort", mcpgolib.Enum("low", "medium", "high", "xhigh"), mcpgolib.Description("Optional reasoning effort override when action=\"fork\".")),
		mcpgolib.WithString("sandbox", mcpgolib.Enum("read-only", "workspace-write", "danger-full-access"), mcpgolib.Description("Optional sandbox policy override when action=\"fork\".")),
		mcpgolib.WithString("approval_policy", mcpgolib.Enum("never", "on-request", "untrusted"), mcpgolib.Description("Optional approval policy override when action=\"fork\".")),
		mcpgolib.WithObject("output_schema", mcpgolib.Description("Optional JSON Schema object forwarded to `turn/start` when action=\"fork\" with `prompt`.")),
		mcpgolib.WithBoolean("background", mcpgolib.Description("When true with action=\"fork\" and `prompt`, starts the forked turn asynchronously.")),
		mcpgolib.WithNumber("timeout_sec", mcpgolib.Description("Synchronous wait timeout in seconds when action=\"fork\" with `prompt`.")),
		mcpgolib.WithString("on_timeout", mcpgolib.Enum("detach", "interrupt"), mcpgolib.Description("Behavior on sync timeout when action=\"fork\" with `prompt`.")),
		mcpgolib.WithNumber("queue_wait_sec", mcpgolib.Description(queueWaitDesc)),
		mcpgolib.WithString("webhook_url", mcpgolib.Description("Optional completion webhook URL when action=\"fork\" with `prompt`.")),
		mcpgolib.WithBoolean("force", mcpgolib.Description("Only set true when the user explicitly authorizes exceeding the per-cwd exec round limit on action=\"fork\" with `prompt`.")),
		mcpgolib.WithNumber("wait_sec", mcpgolib.Description("Long-poll wait in seconds (1-300; recommend 180) when action=\"poll\" and turn(s) are still inProgress.")),
		mcpgolib.WithNumber("since_cursor", mcpgolib.Description("Optional `events_cursor` from a previous poll; returns only newer events (`seq > since_cursor`).")),
		mcpgolib.WithObject("since_cursors", mcpgolib.AdditionalProperties(map[string]any{"type": "number"}), mcpgolib.Description("Optional per-session `events_cursor` map (`{session_id: cursor}`) for batch poll.")),
		mcpgolib.WithBoolean("verbose", mcpgolib.Description("Include full command history and file_changes arrays during poll/completion (default false).")),
		mcpgolib.WithArray("images", mcpgolib.WithStringItems()),
		mcpgolib.WithString("gateway", mcpgolib.Enum("default", "magpie")),
		mcpgolib.WithBoolean("disable_nested_mcp"),
	)

	statusTool := mcpgolib.NewTool("codex_status",
		mcpgolib.WithDescription("Inspect Codex CLI version, daemon/app-server state, concurrency slot breakdown, config defaults, active_turns recovery list (optionally filtered by `cwd` prefix), recent native threads (`detail=\"threads\"`), and model catalogs (`detail=\"models\"` or `\"full\"`). Defaults to lightweight `detail=\"summary\"` without cold-spawning app-server."),
		mcpgolib.WithReadOnlyHintAnnotation(true),
		mcpgolib.WithDestructiveHintAnnotation(false),
		mcpgolib.WithIdempotentHintAnnotation(true),
		mcpgolib.WithString("detail", mcpgolib.Enum("summary", "models", "threads", "full"), mcpgolib.Description("Detail level: \"summary\" (default, fast, no cold-spawn), \"models\" (gateway & app-server model lists), \"threads\" (recent native threads via thread/list), or \"full\" (models + threads).")),
		mcpgolib.WithString("cwd", mcpgolib.Description("Optional working directory prefix filter for `active_turns` and `thread/list`.")),
		mcpgolib.WithNumber("limit", mcpgolib.Description("Max threads to return when detail=\"threads\" or \"full\" (1-50, default 15).")),
		mcpgolib.WithString("search", mcpgolib.Description("Optional search term forwarded to `thread/list` (`searchTerm`) when detail=\"threads\" or \"full\".")),
		mcpgolib.WithBoolean("force_refresh", mcpgolib.Description("Bypass the TTL catalog cache and force a fresh fetch from gateways (implies full detail).")),
	)

	return []mcpgoserver.ServerTool{
		{Tool: execTool, Handler: s.handleCodexExec},
		{Tool: resumeTool, Handler: s.handleCodexResume},
		{Tool: reviewTool, Handler: s.handleCodexReview},
		{Tool: controlTool, Handler: s.handleCodexControl},
		{Tool: statusTool, Handler: s.handleCodexStatus},
	}
}

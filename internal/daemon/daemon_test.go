package daemon

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/flipped0119/codex-mcp/internal/catalog"
	"github.com/flipped0119/codex-mcp/internal/config"
	"github.com/flipped0119/codex-mcp/internal/mcp"
	"github.com/flipped0119/codex-mcp/internal/testutil"
)

type stdioMCPClient struct {
	t      *testing.T
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *bufio.Reader
	mu     sync.Mutex
	nextID int64
}

func startStdioClient(t *testing.T, bin string, args []string, env []string, cwd string) *stdioMCPClient {
	t.Helper()
	cmd := exec.Command(bin, args...)
	cmd.Env = env
	cmd.Dir = cwd
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", bin, err)
	}
	c := &stdioMCPClient{
		t:      t,
		cmd:    cmd,
		stdin:  stdin,
		stdout: bufio.NewReaderSize(stdout, 256*1024),
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	})
	return c
}

func (c *stdioMCPClient) call(method string, params any) map[string]any {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextID++
	id := c.nextID

	req := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	}
	raw, _ := json.Marshal(req)
	raw = append(raw, '\n')
	if _, err := c.stdin.Write(raw); err != nil {
		c.t.Fatalf("write %s: %v", method, err)
	}

	type readRes struct {
		msg map[string]any
		err error
	}
	ch := make(chan readRes, 1)
	go func() {
		for {
			line, err := c.stdout.ReadBytes('\n')
			if err != nil {
				ch <- readRes{err: err}
				return
			}
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) == 0 {
				continue
			}
			var m map[string]any
			if json.Unmarshal(trimmed, &m) != nil {
				continue
			}
			if rawID, ok := m["id"].(float64); ok && int64(rawID) == id {
				ch <- readRes{msg: m}
				return
			}
		}
	}()

	select {
	case res := <-ch:
		if res.err != nil {
			c.t.Fatalf("read response for %s failed: %v", method, res.err)
		}
		return res.msg
	case <-time.After(15 * time.Second):
		c.t.Fatalf("timed out waiting for stdio response to %s", method)
		return nil
	}
}

func (c *stdioMCPClient) callTool(name string, args map[string]any) (map[string]any, bool) {
	c.t.Helper()
	resp := c.call("tools/call", map[string]any{
		"name":      name,
		"arguments": args,
	})
	if resp["error"] != nil {
		c.t.Fatalf("protocol error on %s: %#v", name, resp["error"])
	}
	result := resp["result"].(map[string]any)
	isErr, _ := result["isError"].(bool)
	content := result["content"].([]any)
	txt := content[0].(map[string]any)["text"].(string)
	var payload map[string]any
	if err := json.Unmarshal([]byte(txt), &payload); err != nil {
		c.t.Fatalf("invalid tool JSON for %s: %v\n%s", name, err, txt)
	}
	return payload, isErr
}

func shortTempDir(t *testing.T, prefix string) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", prefix)
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func waitForFile(t *testing.T, path string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for file %s", path)
}

func baseIsolatedEnv(fakeCodex, stateDir, daemonDir, cfgFile string, extra ...string) []string {
	env := make([]string, 0, len(os.Environ())+16)
	skip := map[string]bool{
		"CODEX_MCP_BIN":                 true,
		"CODEX_MCP_STATE_DIR":           true,
		"CODEX_MCP_DAEMON_DIR":          true,
		"CODEX_MCP_CONFIG_FILE":         true,
		"CODEX_MCP_DAEMON":              true,
		"CODEX_MCP_STANDALONE":          true,
		"CODEX_MCP_DAEMON_IDLE_TTL_SEC": true,
		"CODEX_MCP_IDLE_TTL_SEC":        true,
		"CODEX_MCP_DISABLE_ZSTD_RELAY":  true,
		"CODEX_MCP_HTTP_ADDR":           true,
		"CODEX_MCP_HTTP_TOKEN":          true,
		"CODEX_MCP_API_KEY_FILE":        true,
		"CODEX_MCP_CG_KEY_FILE":         true,
		"OPENAI_API_KEY":                true,
	}
	for _, kv := range os.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		if skip[k] {
			continue
		}
		env = append(env, kv)
	}
	env = append(env,
		"CODEX_MCP_BIN="+fakeCodex,
		"CODEX_MCP_STATE_DIR="+stateDir,
		"CODEX_MCP_DAEMON_DIR="+daemonDir,
		"CODEX_MCP_CONFIG_FILE="+cfgFile,
		"CODEX_MCP_DISABLE_ZSTD_RELAY=1",
		"CODEX_MCP_IDLE_TTL_SEC=0",
		"CODEX_MCP_DAEMON_IDLE_TTL_SEC=30",
	)
	env = append(env, extra...)
	return env
}

func TestSharedUnixSocketDaemonMultiClientAndDisconnect(t *testing.T) {
	fakeCodex := testutil.BuildFakeCodex(t)
	mcpBin := testutil.BuildCodexMCPBinary(t)

	root := shortTempDir(t, "cmcp-sock-")
	daemonDir := filepath.Join(root, "d")
	stateDir := filepath.Join(root, "runs")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cfgFile := filepath.Join(root, "config.toml")
	if err := os.WriteFile(cfgFile, []byte("model = \"gpt-5.4\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	env := baseIsolatedEnv(fakeCodex, stateDir, daemonDir, cfgFile)

	var daemonPID int
	t.Cleanup(func() {
		if daemonPID > 0 {
			_ = syscall.Kill(daemonPID, syscall.SIGTERM)
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				if syscall.Kill(daemonPID, 0) != nil {
					break
				}
				time.Sleep(25 * time.Millisecond)
			}
			_ = syscall.Kill(daemonPID, syscall.SIGKILL)
		}
	})

	client1 := startStdioClient(t, mcpBin, nil, env, workDir)
	client1.call("initialize", map[string]any{"protocolVersion": "2025-03-26"})
	st1, isErr := client1.callTool("codex_status", map[string]any{})
	if isErr {
		t.Fatalf("client1 status failed: %#v", st1)
	}
	d1 := st1["daemon"].(map[string]any)
	if d1["mode"] != "daemon" {
		t.Fatalf("expected daemon mode, got %#v", d1)
	}
	daemonPID = int(d1["pid"].(float64))

	client2 := startStdioClient(t, mcpBin, nil, env, workDir)
	client2.call("initialize", map[string]any{"protocolVersion": "2025-03-26"})
	st2, isErr := client2.callTool("codex_status", map[string]any{})
	if isErr {
		t.Fatalf("client2 status failed: %#v", st2)
	}
	d2 := st2["daemon"].(map[string]any)
	if d2["mode"] != "daemon" || int(d2["pid"].(float64)) != daemonPID {
		t.Fatalf("expected client2 to share daemon PID %d, got %#v", daemonPID, d2)
	}
	if int(d2["connected_clients"].(float64)) < 2 {
		t.Fatalf("expected >=2 connected clients, got %#v", d2)
	}

	// Both clients share ONE warm app-server PID.
	r1, isErr := client1.callTool("codex_exec", map[string]any{"prompt": "warmup c1"})
	if isErr || r1["ok"] != true {
		t.Fatalf("c1 exec failed: %#v", r1)
	}
	r2, isErr := client2.callTool("codex_exec", map[string]any{"prompt": "warmup c2"})
	if isErr || r2["ok"] != true {
		t.Fatalf("c2 exec failed: %#v", r2)
	}
	if int(r1["app_server_pid"].(float64)) != int(r2["app_server_pid"].(float64)) {
		t.Fatalf("clients did not share warm app-server PID: %v vs %v", r1["app_server_pid"], r2["app_server_pid"])
	}

	// Client 1 starts a slow turn and ABRUPTLY disconnects (SIGKILL).
	sigFile := filepath.Join(root, "slow-sig")
	waitFile := filepath.Join(root, "slow-wait")
	slowStart, isErr := client1.callTool("codex_exec", map[string]any{
		"background": true,
		"prompt":     fmt.Sprintf("[SIGNAL_FILE:%s][WAIT_FILE:%s] survive client1 disconnect", sigFile, waitFile),
	})
	if isErr || slowStart["ok"] != true {
		t.Fatalf("client1 slow start failed: %#v", slowStart)
	}
	slowSID := slowStart["session_id"].(string)
	waitForFile(t, sigFile, 5*time.Second)

	// Kill client 1 abruptly.
	_ = client1.cmd.Process.Kill()
	_ = client1.cmd.Wait()

	// Client 2 MUST still see the turn alive in codex_status, steer it to finish, and poll to completion!
	stAfter, _ := client2.callTool("codex_status", map[string]any{})
	if !strings.Contains(fmt.Sprint(stAfter["active_turns"]), slowSID) {
		t.Fatalf("expected slow turn %s to survive client1 disconnect; active_turns=%#v", slowSID, stAfter["active_turns"])
	}

	steerRes, isErr := client2.callTool("codex_control", map[string]any{
		"action":     "steer",
		"session_id": slowSID,
		"prompt":     "takeover by client2 [FINISH]",
	})
	if isErr || steerRes["ok"] != true {
		t.Fatalf("client2 steer failed: %#v", steerRes)
	}

	pollRes, isErr := client2.callTool("codex_control", map[string]any{
		"action":     "poll",
		"session_id": slowSID,
		"wait_sec":   5,
	})
	if isErr || pollRes["ok"] != true || pollRes["status"] != "completed" {
		t.Fatalf("client2 poll to completion failed: isErr=%v res=%#v", isErr, pollRes)
	}
	if !strings.Contains(fmt.Sprint(pollRes["answer"]), "takeover by client2 [FINISH]") {
		t.Fatalf("expected steered content in final answer, got %v", pollRes["answer"])
	}
}

func TestDaemonLockfileStaleSocketAndStandaloneMode(t *testing.T) {
	// 1. Lockfile ownership + stale dead-PID reclaim.
	lockDir := t.TempDir()
	lockPath := filepath.Join(lockDir, "daemon.sock.lock")

	tok := TryAcquireLock(lockPath)
	if tok == "" {
		t.Fatal("expected initial TryAcquireLock to succeed")
	}
	if second := TryAcquireLock(lockPath); second != "" {
		t.Fatalf("expected concurrent TryAcquireLock to fail, got token %q", second)
	}
	// Wrong token must NOT remove lock.
	ReleaseLock(lockPath, "wrong-token")
	if _, err := os.Stat(lockPath); err != nil {
		t.Fatalf("ReleaseLock with wrong token removed lockfile: %v", err)
	}
	ReleaseLock(lockPath, tok)
	if _, err := os.Stat(lockPath); !os.IsNotExist(err) {
		t.Fatalf("ReleaseLock with owner token did not remove lockfile: %v", err)
	}

	// Write stale lockfile referencing a dead PID.
	deadCmd := exec.Command("/bin/sh", "-c", "exit 0")
	_ = deadCmd.Start()
	deadPID := deadCmd.Process.Pid
	_ = deadCmd.Wait()
	stalePayload, _ := json.Marshal(lockPayload{PID: deadPID, TS: time.Now().UnixMilli(), Token: "dead"})
	if err := os.WriteFile(lockPath, stalePayload, 0o600); err != nil {
		t.Fatal(err)
	}
	reclaimed := TryAcquireLock(lockPath)
	if reclaimed == "" {
		t.Fatal("expected stale lockfile with dead PID to be atomically reclaimed")
	}
	ReleaseLock(lockPath, reclaimed)

	// 2. Stale dead Unix socket recovery.
	sockDir := shortTempDir(t, "cmcp-stale-")
	if err := os.Chmod(sockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sockPath := filepath.Join(sockDir, "stale.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("create dummy unix socket: %v", err)
	}
	ln.(*net.UnixListener).SetUnlinkOnClose(false)
	_ = ln.Close()
	if _, err := os.Lstat(sockPath); err != nil {
		t.Fatalf("expected stale socket file to remain on disk: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	readyCh := make(chan struct{})
	errCh := make(chan error, 1)
	go func() {
		errCh <- StartDaemon(ctx, Options{
			SocketPath: sockPath,
			ReadyCh:    readyCh,
		})
	}()
	var stopOnce sync.Once
	stopDaemon := func() error {
		var shutdownErr error
		stopOnce.Do(func() {
			cancel()
			shutdownErr = <-errCh
		})
		return shutdownErr
	}
	t.Cleanup(func() { _ = stopDaemon() })

	select {
	case <-readyCh:
	case err := <-errCh:
		t.Fatalf("StartDaemon failed to recover stale socket: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out starting daemon on stale socket")
	}

	conn, err := net.DialTimeout("unix", sockPath, 2*time.Second)
	if err != nil {
		t.Fatalf("dial recovered daemon socket failed: %v", err)
	}
	_ = conn.Close()
	if err := stopDaemon(); err != nil {
		t.Fatalf("daemon shutdown error: %v", err)
	}

	// 3. CODEX_MCP_DAEMON=0 standalone mode.
	fakeCodex := testutil.BuildFakeCodex(t)
	mcpBin := testutil.BuildCodexMCPBinary(t)
	stRoot := shortTempDir(t, "cmcp-std-")
	daemonDir := filepath.Join(stRoot, "daemon")
	stateDir := filepath.Join(stRoot, "runs")
	cfgFile := filepath.Join(stRoot, "config.toml")
	_ = os.WriteFile(cfgFile, []byte("model = \"gpt-5.4\"\n"), 0o600)

	env := baseIsolatedEnv(fakeCodex, stateDir, daemonDir, cfgFile, "CODEX_MCP_DAEMON=0")
	stdClient := startStdioClient(t, mcpBin, nil, env, stRoot)
	stdClient.call("initialize", map[string]any{"protocolVersion": "2025-03-26"})
	stRes, isErr := stdClient.callTool("codex_status", map[string]any{})
	if isErr {
		t.Fatalf("standalone status failed: %#v", stRes)
	}
	dInfo := stRes["daemon"].(map[string]any)
	if dInfo["mode"] != "standalone" || dInfo["socket"] != nil {
		t.Fatalf("expected standalone mode with nil socket, got %#v", dInfo)
	}
	if _, err := os.Stat(daemonDir); !os.IsNotExist(err) {
		t.Fatalf("standalone mode should not create daemon socket dir")
	}
}

func TestStreamableHTTPMCP(t *testing.T) {
	config.ClearConfigCaches()
	catalog.ClearCatalogCaches()

	// 1. Loopback enforcement guard.
	t.Setenv("CODEX_MCP_HTTP_ALLOW_NON_LOOPBACK", "")
	if _, err := NewHTTPTransport(mcp.NewServer(), HTTPConfig{Addr: "0.0.0.0:0"}); err == nil {
		t.Fatal("expected NewHTTPTransport to refuse non-loopback 0.0.0.0")
	}

	fakeCodex := testutil.BuildFakeCodex(t)
	root := t.TempDir()
	stateDir := filepath.Join(root, "runs")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cfgFile := filepath.Join(root, "config.toml")
	if err := os.WriteFile(cfgFile, []byte("model = \"gpt-5.4\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	tokenFile := filepath.Join(root, "http.token")
	const bearerToken = "test-http-bearer-secret-123456"
	if err := os.WriteFile(tokenFile, []byte(bearerToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("CODEX_MCP_BIN", fakeCodex)
	t.Setenv("CODEX_MCP_STATE_DIR", stateDir)
	t.Setenv("CODEX_MCP_CONFIG_FILE", cfgFile)
	t.Setenv("CODEX_MCP_DISABLE_ZSTD_RELAY", "1")
	t.Setenv("CODEX_MCP_IDLE_TTL_SEC", "0")
	t.Setenv("CODEX_MCP_DAEMON_IDLE_TTL_SEC", "0")
	t.Setenv("CODEX_MCP_API_KEY_FILE", "")
	t.Setenv("OPENAI_API_KEY", "")

	ctx, cancel := context.WithCancel(context.Background())
	readyCh := make(chan struct{})
	addrCh := make(chan string, 1)
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- StartDaemon(ctx, Options{
			HTTPAddr:      "127.0.0.1:0",
			TokenFile:     tokenFile,
			ReadyCh:       readyCh,
			BoundHTTPAddr: addrCh,
		})
	}()
	t.Cleanup(func() {
		cancel()
		<-doneCh
		config.ClearConfigCaches()
		catalog.ClearCatalogCaches()
	})

	select {
	case <-readyCh:
	case err := <-doneCh:
		t.Fatalf("StartDaemon HTTP failed: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for HTTP daemon")
	}
	baseURL := "http://" + <-addrCh
	httpClient := &http.Client{Timeout: 10 * time.Second}

	// 2. /healthz returns 200 JSON without auth.
	hResp, err := httpClient.Get(baseURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz failed: %v", err)
	}
	var health map[string]any
	_ = json.NewDecoder(hResp.Body).Decode(&health)
	hResp.Body.Close()
	if hResp.StatusCode != http.StatusOK || health["ok"] != true || health["version"] != config.ServerVersion {
		t.Fatalf("unexpected /healthz: status=%d body=%#v", hResp.StatusCode, health)
	}

	// 3. Bearer token auth enforcement (401 without / wrong token).
	postRaw := func(ctx context.Context, tok, sid, accept string, body any) (*http.Response, error) {
		raw, _ := json.Marshal(body)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/mcp", bytes.NewReader(raw))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Client-Cwd", workDir)
		if accept != "" {
			req.Header.Set("Accept", accept)
		}
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		if sid != "" {
			req.Header.Set("Mcp-Session-Id", sid)
		}
		return httpClient.Do(req)
	}

	unauthResp, err := postRaw(context.Background(), "", "", "application/json", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "ping",
	})
	if err != nil {
		t.Fatal(err)
	}
	unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", unauthResp.StatusCode)
	}

	wrongResp, err := postRaw(context.Background(), "wrong-token", "", "application/json", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "ping",
	})
	if err != nil {
		t.Fatal(err)
	}
	wrongResp.Body.Close()
	if wrongResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 with wrong token, got %d", wrongResp.StatusCode)
	}

	// 4. initialize returns Mcp-Session-Id.
	initResp, err := postRaw(context.Background(), bearerToken, "", "application/json", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params":  map[string]any{"protocolVersion": "2025-03-26"},
	})
	if err != nil {
		t.Fatal(err)
	}
	sessionID := initResp.Header.Get("Mcp-Session-Id")
	var initBody map[string]any
	_ = json.NewDecoder(initResp.Body).Decode(&initBody)
	initResp.Body.Close()
	if initResp.StatusCode != http.StatusOK || sessionID == "" {
		t.Fatalf("initialize failed: status=%d sid=%q body=%#v", initResp.StatusCode, sessionID, initBody)
	}

	// 5. POST /mcp JSON tools/list & codex_status.
	listResp, err := postRaw(context.Background(), bearerToken, sessionID, "application/json", map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/list",
	})
	if err != nil {
		t.Fatal(err)
	}
	var listBody map[string]any
	_ = json.NewDecoder(listResp.Body).Decode(&listBody)
	listResp.Body.Close()
	if listResp.StatusCode != http.StatusOK || listBody["result"] == nil {
		t.Fatalf("tools/list over HTTP failed: %#v", listBody)
	}

	// 6. POST /mcp SSE with progress events + final JSON-RPC response.
	sseResp, err := postRaw(context.Background(), bearerToken, sessionID, "text/event-stream, application/json", map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "codex_exec",
			"arguments": map[string]any{
				"prompt": "[PROGRESS] sse progress check",
			},
			"_meta": map[string]any{
				"progressToken": "sse-tok-1",
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sseResp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("expected SSE Content-Type, got %q", sseResp.Header.Get("Content-Type"))
	}
	sseBytes, _ := io.ReadAll(sseResp.Body)
	sseResp.Body.Close()
	sseText := string(sseBytes)
	if !strings.Contains(sseText, `"method":"notifications/progress"`) || !strings.Contains(sseText, `"progressToken":"sse-tok-1"`) {
		t.Fatalf("expected notifications/progress frames in SSE stream, got:\n%s", sseText)
	}
	if !strings.Contains(sseText, `"id":3`) || !strings.Contains(sseText, "FAKE_OK") {
		t.Fatalf("expected final JSON-RPC response in SSE stream, got:\n%s", sseText)
	}

	decodeMCPResponse := func(resp *http.Response) map[string]any {
		t.Helper()
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read HTTP MCP response: %v", err)
		}
		if strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
			var last map[string]any
			for _, line := range strings.Split(string(raw), "\n") {
				line = strings.TrimSpace(line)
				if strings.HasPrefix(line, "data:") {
					payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
					var m map[string]any
					if json.Unmarshal([]byte(payload), &m) == nil && m["id"] != nil {
						last = m
					}
				}
			}
			if last == nil {
				t.Fatalf("no JSON-RPC response in SSE body:\n%s", string(raw))
			}
			return last
		}
		var out map[string]any
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("decode JSON MCP response: %v\nbody=%s", err, string(raw))
		}
		return out
	}

	// 7. POST /mcp HTTP client abort cancels ONLY the poll wait, NOT the Codex turn!
	sigFile := filepath.Join(root, "http-sig")
	waitFile := filepath.Join(root, "http-wait")
	bgResp, err := postRaw(context.Background(), bearerToken, sessionID, "application/json", map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "codex_exec",
			"arguments": map[string]any{
				"background": true,
				"prompt":     fmt.Sprintf("[SIGNAL_FILE:%s][WAIT_FILE:%s] survive http abort", sigFile, waitFile),
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	bgRPC := decodeMCPResponse(bgResp)
	bgText := bgRPC["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	var bgPayload map[string]any
	_ = json.Unmarshal([]byte(bgText), &bgPayload)
	slowSID := bgPayload["session_id"].(string)
	waitForFile(t, sigFile, 5*time.Second)

	abortCtx, abortCancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer abortCancel()
	abortResp, abortErr := postRaw(abortCtx, bearerToken, sessionID, "text/event-stream, application/json", map[string]any{
		"jsonrpc": "2.0",
		"id":      5,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "codex_control",
			"arguments": map[string]any{
				"action":     "poll",
				"session_id": slowSID,
				"wait_sec":   30,
			},
		},
	})
	if abortErr == nil {
		_, _ = io.ReadAll(abortResp.Body)
		abortResp.Body.Close()
	}

	// Turn MUST still be running after client HTTP abort.
	checkResp, err := postRaw(context.Background(), bearerToken, sessionID, "application/json", map[string]any{
		"jsonrpc": "2.0",
		"id":      6,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "codex_control",
			"arguments": map[string]any{
				"action":     "poll",
				"session_id": slowSID,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	checkRPC := decodeMCPResponse(checkResp)
	checkText := checkRPC["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	if !strings.Contains(checkText, `"status": "inProgress"`) {
		t.Fatalf("expected turn to stay inProgress after HTTP poll abort, got: %s", checkText)
	}

	// 7b. Long-poll over POST /mcp upgrades to SSE and emits periodic heartbeats
	// (preventing 60s HTTP client timeouts when wait_sec > 60).
	restoreHB := mcp.SetPollHeartbeatInterval(60 * time.Millisecond)
	defer restoreHB()
	go func() {
		time.Sleep(190 * time.Millisecond)
		_ = os.WriteFile(waitFile, []byte("go\n"), 0o600)
	}()
	finResp, err := postRaw(context.Background(), bearerToken, sessionID, "text/event-stream, application/json", map[string]any{
		"jsonrpc": "2.0",
		"id":      7,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "codex_control",
			"arguments": map[string]any{
				"action":     "poll",
				"session_id": slowSID,
				"wait_sec":   5,
			},
			"_meta": map[string]any{
				"progressToken": "poll-hb-tok",
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(finResp.Header.Get("Content-Type"), "text/event-stream") {
		finResp.Body.Close()
		t.Fatalf("expected long poll to upgrade to text/event-stream via heartbeat, got Content-Type=%q", finResp.Header.Get("Content-Type"))
	}
	finRawBytes, err := io.ReadAll(finResp.Body)
	finResp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	finSSE := string(finRawBytes)
	if !strings.Contains(finSSE, "notifications/progress") || !strings.Contains(finSSE, "poll-hb-tok") {
		t.Fatalf("expected notifications/progress heartbeat in long-poll SSE stream, got:\n%s", finSSE)
	}
	if !strings.Contains(finSSE, `\"status\": \"completed\"`) && !strings.Contains(finSSE, `"status": "completed"`) {
		t.Fatalf("expected turn to complete cleanly in SSE stream, got:\n%s", finSSE)
	}
	restoreHB()

	// 8. GET /mcp SSE receives notifications/tools/list_changed when config.toml changes.
	getCtx, getCancel := context.WithCancel(context.Background())
	defer getCancel()
	getReq, _ := http.NewRequestWithContext(getCtx, http.MethodGet, baseURL+"/mcp", nil)
	getReq.Header.Set("Authorization", "Bearer "+bearerToken)
	getReq.Header.Set("Mcp-Session-Id", sessionID)
	getReq.Header.Set("Accept", "text/event-stream")
	streamClient := &http.Client{}
	getResp, err := streamClient.Do(getReq)
	if err != nil {
		t.Fatalf("GET /mcp failed: %v", err)
	}
	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /mcp status=%d", getResp.StatusCode)
	}

	sseLineCh := make(chan string, 16)
	go func() {
		defer getResp.Body.Close()
		reader := bufio.NewReader(getResp.Body)
		for {
			line, rerr := reader.ReadString('\n')
			if line != "" {
				sseLineCh <- strings.TrimSpace(line)
			}
			if rerr != nil {
				close(sseLineCh)
				return
			}
		}
	}()

	// Wait briefly for GET /mcp SSE listener to attach, then touch config.toml to trigger fsnotify broadcast.
	time.Sleep(50 * time.Millisecond)

	if err := os.WriteFile(cfgFile, []byte("model = \"gpt-5.4-http-changed\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(3 * time.Second)
	_ = os.Chtimes(cfgFile, future, future)

	gotListChanged := false
	deadline := time.After(4 * time.Second)
	for !gotListChanged {
		select {
		case line, ok := <-sseLineCh:
			if !ok {
				t.Fatal("GET /mcp SSE closed unexpectedly")
			}
			if strings.Contains(line, "notifications/tools/list_changed") {
				gotListChanged = true
			}
		case <-deadline:
			t.Fatal("timed out waiting for tools/list_changed on GET /mcp SSE")
		}
	}
	getCancel()

	// 9. DELETE /mcp terminates the session cleanly (200/204), subsequent calls return 404.
	delReq, _ := http.NewRequest(http.MethodDelete, baseURL+"/mcp", nil)
	delReq.Header.Set("Authorization", "Bearer "+bearerToken)
	delReq.Header.Set("Mcp-Session-Id", sessionID)
	delResp, err := httpClient.Do(delReq)
	if err != nil {
		t.Fatalf("DELETE /mcp failed: %v", err)
	}
	delResp.Body.Close()
	if delResp.StatusCode != http.StatusOK && delResp.StatusCode != http.StatusNoContent {
		t.Fatalf("expected 200 or 204 from DELETE /mcp, got %d", delResp.StatusCode)
	}

	afterDelResp, err := postRaw(context.Background(), bearerToken, sessionID, "application/json", map[string]any{
		"jsonrpc": "2.0", "id": 8, "method": "ping",
	})
	if err != nil {
		t.Fatal(err)
	}
	afterDelResp.Body.Close()
	if afterDelResp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 after DELETE /mcp, got %d", afterDelResp.StatusCode)
	}
}

func TestHTTPOriginHostValidationNonLoopbackTokenAndRedaction(t *testing.T) {
	config.ClearConfigCaches()
	config.ClearRuntimeSecrets()
	t.Cleanup(func() {
		config.ClearConfigCaches()
		config.ClearRuntimeSecrets()
	})

	// 1. CODEX_MCP_HTTP_ALLOW_NON_LOOPBACK requires a Bearer token.
	t.Setenv("CODEX_MCP_HTTP_ALLOW_NON_LOOPBACK", "1")
	t.Setenv("CODEX_MCP_HTTP_TOKEN", "")
	if _, err := NewHTTPTransport(mcp.NewServer(), HTTPConfig{Addr: "0.0.0.0:0"}); err == nil {
		t.Fatal("expected NewHTTPTransport to reject CODEX_MCP_HTTP_ALLOW_NON_LOOPBACK without Bearer token")
	}
	t.Setenv("CODEX_MCP_HTTP_ALLOW_NON_LOOPBACK", "")

	// 2. Start loopback HTTP transport with --token-file and verify Origin/Host guards + secret redaction.
	root := t.TempDir()
	tokenFile := filepath.Join(root, "tok")
	const fileToken = "http-file-token-secret-99887766"
	if err := os.WriteFile(tokenFile, []byte(fileToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	srv := mcp.NewServer()
	t.Cleanup(func() { srv.Shutdown("test_done") })

	ht, err := NewHTTPTransport(srv, HTTPConfig{
		Addr:      "127.0.0.1:0",
		TokenFile: tokenFile,
	})
	if err != nil {
		t.Fatalf("NewHTTPTransport: %v", err)
	}
	if err := ht.Listen(); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	go func() { _ = ht.Serve() }()
	t.Cleanup(func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = ht.Shutdown(shutCtx)
		cancel()
	})

	// --token-file secret MUST be registered for redaction.
	if got := config.RedactText("leaked " + fileToken + " here"); strings.Contains(got, fileToken) {
		t.Fatalf("expected --token-file secret to be redacted, got %q", got)
	}

	baseURL := "http://" + ht.BoundAddr()
	httpClient := &http.Client{Timeout: 5 * time.Second}

	send := func(hostOverride, origin, tok string) int {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, baseURL+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		if hostOverride != "" {
			req.Host = hostOverride
		}
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}

	// DNS rebinding Host header -> 403 Forbidden.
	if code := send("attacker.example:8765", "", fileToken); code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-loopback Host header, got %d", code)
	}
	// Cross-origin attacker Origin header -> 403 Forbidden.
	if code := send("", "http://attacker.example:8765", fileToken); code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-loopback Origin header, got %d", code)
	}
	// Sandbox/null Origin -> 403 Forbidden.
	if code := send("", "null", fileToken); code != http.StatusForbidden {
		t.Fatalf("expected 403 for null Origin header, got %d", code)
	}
	// Loopback Origin -> passes Origin/Host check (reaches auth -> 401 without token).
	if code := send("", "http://localhost:3000", ""); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 (Origin allowed, auth checked) for localhost Origin, got %d", code)
	}
	// Explicitly allowlisted Origin via CODEX_MCP_HTTP_ALLOW_ORIGINS -> passes Origin check.
	t.Setenv("CODEX_MCP_HTTP_ALLOW_ORIGINS", "https://trusted.example")
	if code := send("", "https://trusted.example", ""); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 (allowlisted Origin accepted, auth checked), got %d", code)
	}
}

func TestDaemonShutdownCancelsQueuedHTTPRequest(t *testing.T) {
	config.ClearConfigCaches()
	catalog.ClearCatalogCaches()

	fakeCodex := testutil.BuildFakeCodex(t)
	root := t.TempDir()
	stateDir := filepath.Join(root, "runs")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cfgFile := filepath.Join(root, "config.toml")
	if err := os.WriteFile(cfgFile, []byte("model = \"gpt-5.4\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("CODEX_MCP_BIN", fakeCodex)
	t.Setenv("CODEX_MCP_STATE_DIR", stateDir)
	t.Setenv("CODEX_MCP_CONFIG_FILE", cfgFile)
	t.Setenv("CODEX_MCP_DISABLE_ZSTD_RELAY", "1")
	t.Setenv("CODEX_MCP_IDLE_TTL_SEC", "0")
	t.Setenv("CODEX_MCP_DAEMON_IDLE_TTL_SEC", "0")
	t.Setenv("CODEX_MCP_MAX_CONCURRENT_TURNS", "1")
	t.Setenv("CODEX_MCP_REVIEW_RESERVED_SLOTS", "0")
	t.Setenv("CODEX_MCP_API_KEY_FILE", "")
	t.Setenv("OPENAI_API_KEY", "")

	ctx, cancel := context.WithCancel(context.Background())
	readyCh := make(chan struct{})
	addrCh := make(chan string, 1)
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- StartDaemon(ctx, Options{
			HTTPAddr:      "127.0.0.1:0",
			ReadyCh:       readyCh,
			BoundHTTPAddr: addrCh,
		})
	}()

	select {
	case <-readyCh:
	case err := <-doneCh:
		t.Fatalf("StartDaemon failed: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out starting HTTP daemon")
	}
	baseURL := "http://" + <-addrCh
	httpClient := &http.Client{Timeout: 10 * time.Second}

	post := func(sid string, body any) (*http.Response, error) {
		raw, _ := json.Marshal(body)
		req, _ := http.NewRequest(http.MethodPost, baseURL+"/mcp", bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json")
		req.Header.Set("X-Client-Cwd", workDir)
		if sid != "" {
			req.Header.Set("Mcp-Session-Id", sid)
		}
		return httpClient.Do(req)
	}

	initResp, err := post("", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "initialize",
		"params": map[string]any{"protocolVersion": "2025-03-26"},
	})
	if err != nil {
		t.Fatal(err)
	}
	sessionID := initResp.Header.Get("Mcp-Session-Id")
	initResp.Body.Close()

	// Fill the sole concurrency slot with a slow background turn.
	sigFile := filepath.Join(root, "sig")
	waitFile := filepath.Join(root, "wait")
	bgResp, err := post(sessionID, map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/call",
		"params": map[string]any{
			"name": "codex_exec",
			"arguments": map[string]any{
				"background": true,
				"prompt":     fmt.Sprintf("[SIGNAL_FILE:%s][WAIT_FILE:%s] fill slot", sigFile, waitFile),
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	bgResp.Body.Close()
	waitForFile(t, sigFile, 5*time.Second)

	// Queue a second HTTP tools/call waiting for a slot.
	queuedDone := make(chan struct{})
	var queuedBody string
	go func() {
		defer close(queuedDone)
		resp, rerr := post(sessionID, map[string]any{
			"jsonrpc": "2.0", "id": 3, "method": "tools/call",
			"params": map[string]any{
				"name": "codex_exec",
				"arguments": map[string]any{
					"queue_wait_sec": 30,
					"prompt":         "must not spawn after shutdown",
				},
			},
		})
		if rerr == nil {
			b, _ := io.ReadAll(resp.Body)
			queuedBody = string(b)
			resp.Body.Close()
		}
	}()

	// Wait until /healthz reports queued_turns >= 1.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		hr, herr := httpClient.Get(baseURL + "/healthz")
		if herr == nil {
			var h map[string]any
			_ = json.NewDecoder(hr.Body).Decode(&h)
			hr.Body.Close()
			if q, _ := h["queued_turns"].(float64); q >= 1 {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Trigger daemon shutdown: queued HTTP request must abort immediately and NOT run after shutdown!
	cancel()

	select {
	case err := <-doneCh:
		if err != nil {
			t.Fatalf("StartDaemon shutdown error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("StartDaemon hung during shutdown with queued HTTP request")
	}

	select {
	case <-queuedDone:
	case <-time.After(3 * time.Second):
		t.Fatal("queued HTTP request did not exit after daemon shutdown")
	}
	if strings.Contains(queuedBody, `"status": "completed"`) {
		t.Fatalf("queued HTTP request executed turn after daemon shutdown: %s", queuedBody)
	}
}

func TestStartDaemonPreservesReplacedSocketInodeAndCleansFailedHTTPListen(t *testing.T) {
	// 1. Replaced socket inode must NOT be unlinked when the old daemon shuts down.
	sockDir := shortTempDir(t, "cmcp-ino-")
	if err := os.Chmod(sockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sockPath := filepath.Join(sockDir, "d.sock")

	ctx, cancel := context.WithCancel(context.Background())
	readyCh := make(chan struct{})
	errCh := make(chan error, 1)
	go func() {
		errCh <- StartDaemon(ctx, Options{
			SocketPath: sockPath,
			ReadyCh:    readyCh,
		})
	}()
	select {
	case <-readyCh:
	case err := <-errCh:
		t.Fatalf("StartDaemon failed: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out starting daemon")
	}

	// Replace sockPath with a different file/socket (different inode).
	if err := os.Remove(sockPath); err != nil {
		t.Fatal(err)
	}
	ln2, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("replacement unix listen: %v", err)
	}
	defer ln2.Close()

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("StartDaemon shutdown error: %v", err)
	}
	if _, err := os.Lstat(sockPath); err != nil {
		t.Fatalf("old daemon unlinked replacement daemon's socket despite different inode: %v", err)
	}

	// 2. Occupied TCP port fails StartDaemon cleanly without leaving socket behind.
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	sockPath2 := filepath.Join(sockDir, "d2.sock")
	if err := StartDaemon(context.Background(), Options{
		SocketPath: sockPath2,
		HTTPAddr:   occupied.Addr().String(),
	}); err == nil {
		t.Fatal("expected StartDaemon to fail when HTTP port is already bound")
	}
	if _, err := os.Lstat(sockPath2); !os.IsNotExist(err) {
		t.Fatalf("expected failed StartDaemon to clean up bound unix socket %s", sockPath2)
	}
}

func TestDaemonProxyEOFFlushDoesNotDropQueuedRequests(t *testing.T) {
	fakeCodex := testutil.BuildFakeCodex(t)
	mcpBin := testutil.BuildCodexMCPBinary(t)

	root := shortTempDir(t, "cmcp-eof-")
	daemonDir := filepath.Join(root, "d")
	stateDir := filepath.Join(root, "runs")
	cfgFile := filepath.Join(root, "config.toml")
	if err := os.WriteFile(cfgFile, []byte("model = \"gpt-5.4\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	env := baseIsolatedEnv(fakeCodex, stateDir, daemonDir, cfgFile, "CODEX_MCP_DAEMON_IDLE_TTL_SEC=2")

	// Pipe initialize + codex_status and immediately close stdin (EOF race regression).
	payload := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"codex_status","arguments":{}}}`,
	}, "\n") + "\n"

	for attempt := 0; attempt < 5; attempt++ {
		cmd := exec.Command(mcpBin)
		cmd.Env = env
		cmd.Dir = root
		cmd.Stdin = strings.NewReader(payload)
		var out bytes.Buffer
		cmd.Stdout = &out
		if err := cmd.Run(); err != nil {
			t.Fatalf("attempt %d: codex-mcp proxy exited with error: %v (stdout=%s)", attempt, err, out.String())
		}
		got := out.String()
		if !strings.Contains(got, `"id":1`) || !strings.Contains(got, `"id":2`) {
			t.Fatalf("attempt %d: proxy dropped queued stdin frame on immediate EOF; stdout=%s", attempt, got)
		}
	}
}


package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/flipped0119/codex-mcp/internal/config"
	"github.com/flipped0119/codex-mcp/internal/testutil"
)

func liveTestEnabled() bool {
	return os.Getenv("CODEX_MCP_LIVE_TEST") == "1" || os.Getenv("CODEX_MCP_TEST_LIVE") == "1"
}

func liveEnv(stateDir, daemonDir string, extra ...string) []string {
	skip := map[string]bool{
		"CODEX_MCP_STATE_DIR":           true,
		"CODEX_MCP_DAEMON_DIR":          true,
		"CODEX_MCP_DAEMON":              true,
		"CODEX_MCP_STANDALONE":          true,
		"CODEX_MCP_DAEMON_IDLE_TTL_SEC": true,
		"CODEX_MCP_HTTP_ADDR":           true,
		"CODEX_MCP_HTTP_TOKEN":          true,
	}
	env := make([]string, 0, len(os.Environ())+8)
	for _, kv := range os.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		if skip[k] {
			continue
		}
		env = append(env, kv)
	}
	env = append(env,
		"CODEX_MCP_STATE_DIR="+stateDir,
		"CODEX_MCP_DAEMON_DIR="+daemonDir,
		"CODEX_MCP_DAEMON_IDLE_TTL_SEC=30",
	)
	env = append(env, extra...)
	return env
}

// TestLiveCodexAppServer probes the real local `codex app-server` across
// standalone stdio, isolated Unix-socket daemon, and Streamable HTTP daemon.
// Opt-in via CODEX_MCP_LIVE_TEST=1 (or CODEX_MCP_TEST_LIVE=1).
func TestLiveCodexAppServer(t *testing.T) {
	if !liveTestEnabled() {
		t.Skip("set CODEX_MCP_LIVE_TEST=1 to run live codex app-server probe")
	}

	mcpBin := testutil.BuildCodexMCPBinary(t)
	workDir := t.TempDir()

	t.Run("Standalone", func(t *testing.T) {
		root := shortTempDir(t, "cmcp-live-std-")
		env := liveEnv(filepath.Join(root, "runs"), filepath.Join(root, "d"), "CODEX_MCP_DAEMON=0")
		client := startStdioClient(t, mcpBin, []string{"--standalone"}, env, workDir)
		client.call("initialize", map[string]any{"protocolVersion": "2025-03-26"})

		status, isErr := client.callTool("codex_status", map[string]any{"detail": "models"})
		if isErr {
			t.Fatalf("live standalone codex_status failed: %#v", status)
		}
		dInfo := status["daemon"].(map[string]any)
		appInfo := status["app_server"].(map[string]any)
		if dInfo["mode"] != "standalone" {
			t.Fatalf("expected standalone mode, got %#v", dInfo)
		}
		if appInfo["running"] != true {
			t.Fatalf("expected real codex app-server running=true, got %#v", appInfo)
		}
		models, _ := appInfo["models"].([]any)
		thStatus, isErr := client.callTool("codex_status", map[string]any{"detail": "threads", "limit": 3})
		if isErr {
			t.Fatalf("live standalone codex_status(detail=threads) failed: %#v", thStatus)
		}
		threads, ok := thStatus["threads"].([]any)
		if !ok {
			t.Fatalf("expected threads slice in live codex_status(detail=threads), got %#v", thStatus)
		}
		t.Logf("standalone live probe OK: codex=%v app_server_pid=%v models=%d threads=%d", status["codex_version"], appInfo["pid"], len(models), len(threads))
	})

	t.Run("UnixSocketDaemon", func(t *testing.T) {
		root := shortTempDir(t, "cmcp-live-sock-")
		env := liveEnv(filepath.Join(root, "runs"), filepath.Join(root, "d"))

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

		client := startStdioClient(t, mcpBin, nil, env, workDir)
		client.call("initialize", map[string]any{"protocolVersion": "2025-03-26"})

		status, isErr := client.callTool("codex_status", map[string]any{"detail": "models"})
		if isErr {
			t.Fatalf("live unix-daemon codex_status failed: %#v", status)
		}
		dInfo := status["daemon"].(map[string]any)
		appInfo := status["app_server"].(map[string]any)
		daemonPID = int(dInfo["pid"].(float64))
		if dInfo["mode"] != "daemon" || daemonPID <= 0 {
			t.Fatalf("expected daemon mode, got %#v", dInfo)
		}
		if appInfo["running"] != true {
			t.Fatalf("expected real codex app-server running=true, got %#v", appInfo)
		}
		models, _ := appInfo["models"].([]any)
		t.Logf("unix-daemon live probe OK: daemon_pid=%d app_server_pid=%v models=%d", daemonPID, appInfo["pid"], len(models))
	})

	t.Run("StreamableHTTPDaemon", func(t *testing.T) {
		root := t.TempDir()
		t.Setenv("CODEX_MCP_STATE_DIR", filepath.Join(root, "runs"))
		t.Setenv("CODEX_MCP_DAEMON_IDLE_TTL_SEC", "0")

		tokenFile := filepath.Join(root, "token")
		const tok = "live-test-token-123456"
		if err := os.WriteFile(tokenFile, []byte(tok+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}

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
		})

		select {
		case <-readyCh:
		case err := <-doneCh:
			t.Fatalf("StartDaemon HTTP failed: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out starting HTTP daemon")
		}

		baseURL := "http://" + <-addrCh
		httpClient := &http.Client{Timeout: 20 * time.Second}

		hResp, err := httpClient.Get(baseURL + "/healthz")
		if err != nil {
			t.Fatalf("GET /healthz: %v", err)
		}
		hResp.Body.Close()
		if hResp.StatusCode != http.StatusOK {
			t.Fatalf("GET /healthz status=%d", hResp.StatusCode)
		}

		doPost := func(sid string, payload any) (string, map[string]any) {
			raw, _ := json.Marshal(payload)
			req, _ := http.NewRequest(http.MethodPost, baseURL+"/mcp", bytes.NewReader(raw))
			req.Header.Set("Authorization", "Bearer "+tok)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Accept", "application/json")
			if sid != "" {
				req.Header.Set("Mcp-Session-Id", sid)
			}
			resp, err := httpClient.Do(req)
			if err != nil {
				t.Fatalf("POST /mcp: %v", err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("POST /mcp status=%d", resp.StatusCode)
			}
			var body map[string]any
			_ = json.NewDecoder(resp.Body).Decode(&body)
			return resp.Header.Get("Mcp-Session-Id"), body
		}

		sid, _ := doPost("", map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "initialize",
			"params":  map[string]any{"protocolVersion": "2025-03-26"},
		})
		if sid == "" {
			t.Fatal("missing Mcp-Session-Id from HTTP initialize")
		}

		_, stRPC := doPost(sid, map[string]any{
			"jsonrpc": "2.0",
			"id":      2,
			"method":  "tools/call",
			"params": map[string]any{
				"name":      "codex_status",
				"arguments": map[string]any{"detail": "models"},
			},
		})
		txt := stRPC["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
		var status map[string]any
		_ = json.Unmarshal([]byte(txt), &status)
		appInfo := status["app_server"].(map[string]any)
		if appInfo["running"] != true {
			t.Fatalf("expected HTTP live codex app-server running=true, got %#v", appInfo)
		}
		models, _ := appInfo["models"].([]any)
		t.Logf("http-daemon live probe OK: version=%s app_server_pid=%v models=%d", config.ServerVersion, appInfo["pid"], len(models))

		delReq, _ := http.NewRequest(http.MethodDelete, baseURL+"/mcp", nil)
		delReq.Header.Set("Authorization", "Bearer "+tok)
		delReq.Header.Set("Mcp-Session-Id", sid)
		delResp, err := httpClient.Do(delReq)
		if err != nil {
			t.Fatalf("DELETE /mcp: %v", err)
		}
		delResp.Body.Close()
		if delResp.StatusCode != http.StatusOK && delResp.StatusCode != http.StatusNoContent {
			t.Fatalf("DELETE /mcp status=%d", delResp.StatusCode)
		}
	})
}

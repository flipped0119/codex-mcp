package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mcpgolib "github.com/mark3labs/mcp-go/mcp"

	"github.com/flipped0119/codex-mcp/internal/catalog"
	"github.com/flipped0119/codex-mcp/internal/config"
	"github.com/flipped0119/codex-mcp/internal/persistence"
	"github.com/flipped0119/codex-mcp/internal/testutil"
)

type testEnv struct {
	t          *testing.T
	fakeCodex  string
	stateDir   string
	configFile string
	workDir    string
	srv        *Server
	sess       *socketSession
	stopNotif  context.CancelFunc
	notifMu    sync.Mutex
	notifs     []map[string]any
	notifCh    chan map[string]any
	nextReqID  atomic.Int64
}

func setupTestEnv(t *testing.T, configTOML string) *testEnv {
	t.Helper()
	config.ClearConfigCaches()
	catalog.ClearCatalogCaches()

	fakeBin := testutil.BuildFakeCodex(t)
	root := t.TempDir()
	stateDir := filepath.Join(root, "runs")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cfgFile := filepath.Join(root, "config.toml")
	if configTOML == "" {
		configTOML = "model = \"gpt-5.4\"\nmodel_reasoning_effort = \"medium\"\n"
	}
	if err := os.WriteFile(cfgFile, []byte(configTOML), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("CODEX_MCP_BIN", fakeBin)
	t.Setenv("CODEX_MCP_STATE_DIR", stateDir)
	t.Setenv("CODEX_MCP_CONFIG_FILE", cfgFile)
	t.Setenv("CODEX_MCP_DISABLE_ZSTD_RELAY", "1")
	t.Setenv("CODEX_MCP_IDLE_TTL_SEC", "0")
	t.Setenv("CODEX_MCP_MAX_CONCURRENT_TURNS", "16")
	t.Setenv("CODEX_MCP_REVIEW_RESERVED_SLOTS", "4")
	t.Setenv("CODEX_MCP_QUEUE_WAIT_SEC", "30")
	t.Setenv("CODEX_MCP_API_KEY_FILE", "")
	t.Setenv("CODEX_MCP_CG_KEY_FILE", "")
	t.Setenv("OPENAI_API_KEY", "")
	t.Setenv("MAGPIE_API_KEY", "")
	t.Setenv("FAKE_CODEX_DELAY_EXIT_MS", "")

	srv := NewServer()
	sess := &socketSession{
		id:            "test-session-1",
		notifications: make(chan mcpgolib.JSONRPCNotification, 64),
	}
	sess.Initialize()
	if err := srv.MCPServer().RegisterSession(context.Background(), sess); err != nil {
		t.Fatalf("RegisterSession: %v", err)
	}
	srv.SetSessionCWD(sess.SessionID(), workDir)

	notifCtx, stopNotif := context.WithCancel(context.Background())
	te := &testEnv{
		t:          t,
		fakeCodex:  fakeBin,
		stateDir:   stateDir,
		configFile: cfgFile,
		workDir:    workDir,
		srv:        srv,
		sess:       sess,
		stopNotif:  stopNotif,
		notifCh:    make(chan map[string]any, 64),
	}
	go func() {
		for {
			select {
			case <-notifCtx.Done():
				return
			case nt := <-sess.notifications:
				raw, err := json.Marshal(nt)
				if err != nil {
					continue
				}
				var m map[string]any
				if json.Unmarshal(raw, &m) == nil {
					te.notifMu.Lock()
					te.notifs = append(te.notifs, m)
					te.notifMu.Unlock()
					select {
					case te.notifCh <- m:
					default:
					}
				}
			}
		}
	}()

	t.Cleanup(func() {
		stopNotif()
		srv.MCPServer().UnregisterSession(context.Background(), sess.SessionID())
		srv.Shutdown("test_cleanup")
		config.ClearConfigCaches()
		catalog.ClearCatalogCaches()
	})
	return te
}

type rpcResp struct {
	Result map[string]any `json:"result"`
	Error  map[string]any `json:"error"`
}

func (te *testEnv) callRPC(ctx context.Context, method string, params any) *rpcResp {
	te.t.Helper()
	id := te.nextReqID.Add(1)
	reqObj := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
	}
	if params != nil {
		reqObj["params"] = params
	}
	rawReq, err := json.Marshal(reqObj)
	if err != nil {
		te.t.Fatalf("marshal request: %v", err)
	}
	reqCtx := WithClientCWD(te.srv.MCPServer().WithContext(ctx, te.sess), te.workDir)
	msg := te.srv.MCPServer().HandleMessage(reqCtx, rawReq)
	if msg == nil {
		te.t.Fatalf("method %s returned nil response", method)
	}
	rawResp, err := json.Marshal(msg)
	if err != nil {
		te.t.Fatalf("marshal response: %v", err)
	}
	var out rpcResp
	if err := json.Unmarshal(rawResp, &out); err != nil {
		te.t.Fatalf("unmarshal response for %s: %v\nraw=%s", method, err, string(rawResp))
	}
	return &out
}

func (te *testEnv) callTool(ctx context.Context, name string, args map[string]any) (map[string]any, bool) {
	te.t.Helper()
	resp := te.callRPC(ctx, "tools/call", map[string]any{
		"name":      name,
		"arguments": args,
	})
	if resp.Error != nil {
		te.t.Fatalf("unexpected protocol RPC error for %s: %#v", name, resp.Error)
	}
	isErr, _ := resp.Result["isError"].(bool)
	content, _ := resp.Result["content"].([]any)
	if len(content) == 0 {
		te.t.Fatalf("empty content in tool result for %s: %#v", name, resp.Result)
	}
	first, _ := content[0].(map[string]any)
	txt, _ := first["text"].(string)
	var payload map[string]any
	if err := json.Unmarshal([]byte(txt), &payload); err != nil {
		te.t.Fatalf("invalid JSON in tool text for %s: %v\ntext=%s", name, err, txt)
	}
	return payload, isErr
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

func touchFile(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("go\n"), 0o600); err != nil {
		t.Fatalf("touchFile %s: %v", path, err)
	}
}

func asInt(v any) int {
	switch x := v.(type) {
	case float64:
		return int(x)
	case int:
		return x
	case int64:
		return int(x)
	default:
		return 0
	}
}

func TestDynamicCWDAndSecretRedaction(t *testing.T) {
	te := setupTestEnv(t, "")
	secret := "sk-super-secret-redact-987654"
	t.Setenv("OPENAI_API_KEY", secret)

	repoA := filepath.Join(t.TempDir(), "repo-a")
	repoB := filepath.Join(t.TempDir(), "repo-b")
	if err := os.MkdirAll(repoA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(repoB, 0o755); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	resA, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt": "work in repoA with " + secret,
		"cwd":    repoA,
	})
	if isErr || resA["ok"] != true {
		t.Fatalf("repoA exec failed: %#v", resA)
	}
	resB, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt": "work in repoB",
		"cwd":    repoB,
	})
	if isErr || resB["ok"] != true {
		t.Fatalf("repoB exec failed: %#v", resB)
	}

	pidA := asInt(resA["app_server_pid"])
	pidB := asInt(resB["app_server_pid"])
	if pidA <= 0 || pidA != pidB {
		t.Fatalf("expected single warm app-server PID across repos: pidA=%d pidB=%d", pidA, pidB)
	}
	if resA["cwd"] != repoA || resB["cwd"] != repoB {
		t.Fatalf("unexpected cwds: A=%v B=%v", resA["cwd"], resB["cwd"])
	}
	ansA, _ := resA["answer"].(string)
	if strings.Contains(ansA, secret) || !strings.Contains(ansA, "[REDACTED]") {
		t.Fatalf("secret not redacted in answer: %q", ansA)
	}

	// Verify disk artifacts are also redacted.
	sidA, _ := resA["session_id"].(string)
	persistence.FlushSessionPersistence(sidA)
	ndjsonPath, latestPath, ok := persistence.StatePathsForSession(sidA)
	if !ok {
		t.Fatal("invalid state paths")
	}
	for _, p := range []string{ndjsonPath, latestPath} {
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read %s: %v", p, err)
		}
		if strings.Contains(string(data), secret) {
			t.Fatalf("secret leaked to disk file %s", p)
		}
	}

	// Resume on same warm PID.
	resResume, isErr := te.callTool(ctx, "codex_resume", map[string]any{
		"session_id": sidA,
		"prompt":     "follow up in repoA",
		"cwd":        repoA,
	})
	if isErr || resResume["ok"] != true {
		t.Fatalf("codex_resume failed: %#v", resResume)
	}
	if asInt(resResume["app_server_pid"]) != pidA {
		t.Fatalf("resume spawned different PID: got %d want %d", asInt(resResume["app_server_pid"]), pidA)
	}

	// Compact on existing thread succeeds via thread/compact/start.
	resCompact, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "compact",
		"session_id": sidA,
	})
	if isErr || resCompact["ok"] != true || resCompact["started"] != true {
		t.Fatalf("codex_control compact failed: isErr=%v res=%#v", isErr, resCompact)
	}

	// Progress notifications via mcp-go SendNotificationToClient when _meta.progressToken is set.
	progResp := te.callRPC(ctx, "tools/call", map[string]any{
		"name": "codex_exec",
		"arguments": map[string]any{
			"prompt": "[PROGRESS] stdio progress check",
			"cwd":    repoA,
		},
		"_meta": map[string]any{
			"progressToken": "stdio-prog-1",
		},
	})
	if progResp.Error != nil {
		t.Fatalf("progress tool call error: %#v", progResp.Error)
	}
	deadline := time.Now().Add(2 * time.Second)
	gotProg := false
	for !gotProg && time.Now().Before(deadline) {
		te.notifMu.Lock()
		for _, n := range te.notifs {
			if n["method"] == "notifications/progress" && strings.Contains(fmt.Sprint(n["params"]), "stdio-prog-1") {
				gotProg = true
				break
			}
		}
		te.notifMu.Unlock()
		if !gotProg {
			time.Sleep(15 * time.Millisecond)
		}
	}
	if !gotProg {
		t.Fatal("expected notifications/progress for stdio-prog-1")
	}
}

func TestConcurrencyLimitReviewFastLaneAndQueueWait(t *testing.T) {
	te := setupTestEnv(t, "")
	t.Setenv("CODEX_MCP_MAX_CONCURRENT_TURNS", "3")
	t.Setenv("CODEX_MCP_REVIEW_RESERVED_SLOTS", "1")
	t.Setenv("CODEX_MCP_QUEUE_WAIT_SEC", "5")

	ctx := context.Background()
	gateDir := t.TempDir()
	w1 := filepath.Join(gateDir, "w1")
	s1 := filepath.Join(gateDir, "s1")
	w2 := filepath.Join(gateDir, "w2")
	s2 := filepath.Join(gateDir, "s2")
	wRev := filepath.Join(gateDir, "wrev")
	sRev := filepath.Join(gateDir, "srev")

	// Fill both exec slots (max=3, review_reserved=1 => 2 exec slots).
	e1, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt":     fmt.Sprintf("[SIGNAL_FILE:%s][WAIT_FILE:%s] exec1", s1, w1),
		"background": true,
	})
	if isErr || e1["ok"] != true {
		t.Fatalf("exec1 failed: %#v", e1)
	}
	e2, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt":     fmt.Sprintf("[SIGNAL_FILE:%s][WAIT_FILE:%s] exec2", s2, w2),
		"background": true,
	})
	if isErr || e2["ok"] != true {
		t.Fatalf("exec2 failed: %#v", e2)
	}
	waitForFile(t, s1, 5*time.Second)
	waitForFile(t, s2, 5*time.Second)

	// Fast fail when queue_wait_sec=0.
	eFail, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt":         "should fail fast",
		"queue_wait_sec": 0,
	})
	if !isErr || !strings.Contains(fmt.Sprint(eFail["error"]), "reserved for review fast-lane") {
		t.Fatalf("expected fast-fail review-reserved concurrency error, got isErr=%v payload=%#v", isErr, eFail)
	}

	// Review MUST immediately acquire the reserved 3rd slot!
	rev, isErr := te.callTool(ctx, "codex_review", map[string]any{
		"prompt":     fmt.Sprintf("[SIGNAL_FILE:%s][WAIT_FILE:%s] review fast lane", sRev, wRev),
		"background": true,
	})
	if isErr || rev["ok"] != true {
		t.Fatalf("review failed to acquire reserved slot: %#v", rev)
	}
	waitForFile(t, sRev, 5*time.Second)

	// Client cancel while queued aborts queue wait cleanly.
	cancelCtx, cancel := context.WithCancel(ctx)
	cancelDone := make(chan struct{})
	var cancelRes map[string]any
	var cancelIsErr bool
	go func() {
		defer close(cancelDone)
		cancelRes, cancelIsErr = te.callTool(cancelCtx, "codex_exec", map[string]any{
			"prompt":         "will be cancelled in queue",
			"queue_wait_sec": 10,
		})
	}()
	deadline := time.Now().Add(3 * time.Second)
	for te.srv.SlotStats().Queued < 1 && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if te.srv.SlotStats().Queued != 1 {
		t.Fatalf("expected 1 queued waiter before cancel, got %+v", te.srv.SlotStats())
	}
	cancel()
	<-cancelDone
	if !cancelIsErr || !strings.Contains(fmt.Sprint(cancelRes["error"]), "cancelled while waiting") {
		t.Fatalf("expected queue cancellation error, got isErr=%v res=%#v", cancelIsErr, cancelRes)
	}

	// Release review so total active=2, exec slots still full (2/2).
	touchFile(t, wRev)
	revSID, _ := rev["session_id"].(string)
	te.callTool(ctx, "codex_control", map[string]any{"action": "poll", "session_id": revSID, "wait_sec": 5})

	// 3rd exec waits in queue and succeeds immediately when exec1 finishes!
	e3Done := make(chan struct{})
	var e3Res map[string]any
	var e3Err bool
	go func() {
		defer close(e3Done)
		e3Res, e3Err = te.callTool(ctx, "codex_exec", map[string]any{
			"prompt":         "queued exec3 succeeds",
			"queue_wait_sec": 5,
		})
	}()
	deadline = time.Now().Add(3 * time.Second)
	for te.srv.SlotStats().Queued < 1 && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if te.srv.SlotStats().Queued != 1 {
		t.Fatalf("expected exec3 to be queued, got %+v", te.srv.SlotStats())
	}
	touchFile(t, w1)
	<-e3Done
	if e3Err || e3Res["ok"] != true || e3Res["status"] != "completed" {
		t.Fatalf("expected queued exec3 to succeed once exec1 freed slot, got isErr=%v res=%#v", e3Err, e3Res)
	}

	// Clean up exec2.
	touchFile(t, w2)
	e2SID, _ := e2["session_id"].(string)
	te.callTool(ctx, "codex_control", map[string]any{"action": "poll", "session_id": e2SID, "wait_sec": 5})
}

func TestCompactInProgressPollAndTerminalSummaries(t *testing.T) {
	te := setupTestEnv(t, "")
	ctx := context.Background()

	// Initialize a real temporary Git repository so CollectGitSummary runs for real.
	gitDir := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = gitDir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Tester",
			"GIT_AUTHOR_EMAIL=tester@example.com",
			"GIT_COMMITTER_NAME=Tester",
			"GIT_COMMITTER_EMAIL=tester@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	runGit("init")
	if err := os.WriteFile(filepath.Join(gitDir, "existing.txt"), []byte("initial\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit("add", "existing.txt")
	runGit("commit", "-m", "init")

	gateDir := t.TempDir()
	sigFile := filepath.Join(gateDir, "sig")
	waitFile := filepath.Join(gateDir, "wait")

	startRes, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"cwd":        gitDir,
		"background": true,
		"prompt": fmt.Sprintf("[EMIT_CMD_AND_FILES][CREATE_FILE:untracked.txt][MODIFY_FILE:existing.txt][SIGNAL_FILE:%s][WAIT_FILE:%s] work",
			sigFile, waitFile),
	})
	if isErr || startRes["ok"] != true {
		t.Fatalf("start failed: %#v", startRes)
	}
	sid, _ := startRes["session_id"].(string)
	waitForFile(t, sigFile, 5*time.Second)

	// Wait briefly for stdout notifications preceding signal to be processed.
	var compact map[string]any
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		compact, _ = te.callTool(ctx, "codex_control", map[string]any{
			"action":     "poll",
			"session_id": sid,
		})
		if compact["phase"] == "running_cmd" && asInt(compact["commands_total"]) == 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Verify ultra-compact inProgress poll fields.
	if compact["status"] != "inProgress" || compact["phase"] != "running_cmd" {
		t.Fatalf("unexpected compact poll state: %#v", compact)
	}
	if compact["active_cmd"] != "running-active-step" {
		t.Fatalf("expected active_cmd='running-active-step', got %#v", compact["active_cmd"])
	}
	if asInt(compact["answer_chars"]) <= 0 {
		t.Fatalf("expected positive answer_chars, got %#v", compact["answer_chars"])
	}
	if _, hasIdle := compact["idle_sec"]; !hasIdle {
		t.Fatalf("expected idle_sec in compact poll: %#v", compact)
	}
	if asInt(compact["commands_total"]) != 2 || asInt(compact["commands_failed"]) != 1 || asInt(compact["file_changes_count"]) != 3 {
		t.Fatalf("unexpected compact counters: %#v", compact)
	}
	if _, hasFullCmds := compact["commands"]; hasFullCmds {
		t.Fatalf("compact poll must omit full commands array")
	}
	if _, hasFullFiles := compact["file_changes"]; hasFullFiles {
		t.Fatalf("compact poll must omit full file_changes array")
	}
	cursor := asInt(compact["events_cursor"])
	if cursor <= 0 {
		t.Fatalf("expected positive events_cursor, got %d", cursor)
	}

	// Incremental since_cursor returns 0 events before steer, then 1 after steer.
	incEmpty, _ := te.callTool(ctx, "codex_control", map[string]any{
		"action":       "poll",
		"session_id":   sid,
		"since_cursor": cursor,
	})
	if evs, _ := incEmpty["recent_events"].([]any); len(evs) != 0 {
		t.Fatalf("expected 0 events with since_cursor=%d, got %#v", cursor, evs)
	}

	steerRes, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "steer",
		"session_id": sid,
		"prompt":     "keep going carefully",
	})
	if isErr || steerRes["ok"] != true {
		t.Fatalf("steer failed: %#v", steerRes)
	}
	incNew, _ := te.callTool(ctx, "codex_control", map[string]any{
		"action":       "poll",
		"session_id":   sid,
		"since_cursor": cursor,
	})
	evs, _ := incNew["recent_events"].([]any)
	if len(evs) != 1 || !strings.Contains(fmt.Sprint(evs[0]), "steered:") {
		t.Fatalf("expected 1 new steered event after cursor %d, got %#v", cursor, evs)
	}

	// Verbose poll returns full commands and normalized object-kind file_changes.
	verbPoll, _ := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "poll",
		"session_id": sid,
		"verbose":    true,
	})
	if cmds, _ := verbPoll["commands"].([]any); len(cmds) != 2 {
		t.Fatalf("expected 2 commands in verbose poll, got %#v", verbPoll["commands"])
	}
	fcs, _ := verbPoll["file_changes"].([]any)
	if len(fcs) != 3 {
		t.Fatalf("expected 3 normalized file_changes, got %#v", verbPoll["file_changes"])
	}
	fcByPath := make(map[string]string)
	for _, raw := range fcs {
		m := raw.(map[string]any)
		fcByPath[m["path"].(string)] = m["kind"].(string)
	}
	if fcByPath["added.go"] != "added" || fcByPath["updated.go"] != "update" || fcByPath["deleted.go"] != "delete" {
		t.Fatalf("file_changes kind normalization mismatch: %#v", fcByPath)
	}

	// Release turn and verify terminal commands_summary + git_summary.
	touchFile(t, waitFile)
	finalRes, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "poll",
		"session_id": sid,
		"wait_sec":   5,
	})
	if isErr || finalRes["status"] != "completed" {
		t.Fatalf("final poll failed: %#v", finalRes)
	}
	cmdSum, _ := finalRes["commands_summary"].(map[string]any)
	if cmdSum == nil || asInt(cmdSum["total"]) != 2 || asInt(cmdSum["failed"]) != 1 {
		t.Fatalf("unexpected commands_summary: %#v", cmdSum)
	}
	if failedList, _ := cmdSum["failed_commands"].([]any); len(failedList) != 1 {
		t.Fatalf("expected 1 failed command in summary, got %#v", failedList)
	}
	gitSum, _ := finalRes["git_summary"].(map[string]any)
	if gitSum == nil || asInt(gitSum["total_changed"]) != 2 {
		t.Fatalf("unexpected git_summary: %#v", gitSum)
	}
	if !strings.Contains(fmt.Sprint(gitSum["changed_files"]), "existing.txt") ||
		!strings.Contains(fmt.Sprint(gitSum["untracked_files"]), "untracked.txt") {
		t.Fatalf("git_summary files mismatch: %#v", gitSum)
	}
	if diffStat, _ := gitSum["diff_stat"].(string); diffStat == "" {
		t.Fatalf("expected non-empty git_summary.diff_stat, got %#v", gitSum)
	}
}

func TestCodexStatusSummaryAndModels(t *testing.T) {
	var defaultHits, magpieHits atomic.Int32
	defaultSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defaultHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":[{"id":"gpt-5.4"},{"id":"gpt-5.4-mini"},{"id":"whisper-1"}]}`))
	}))
	defer defaultSrv.Close()

	magpieSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		magpieHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"models":[{"slug":"claude-sonnet-4-6","display_name":"Claude Sonnet","supported_reasoning_levels":["low","high"]},{"slug":"nano-banana-img"}]}`))
	}))
	defer magpieSrv.Close()

	toml := fmt.Sprintf("model_provider = \"testgw\"\nmodel = \"gpt-5.4\"\n[model_providers.testgw]\nbase_url = %q\n", defaultSrv.URL+"/v1")
	te := setupTestEnv(t, toml)
	t.Setenv("CODEX_MCP_MAGPIE_URL", magpieSrv.URL+"/v1")
	t.Setenv("CODEX_MCP_CATALOG_TTL_SEC", "60")

	ctx := context.Background()

	// 1. Default detail="summary" must NOT cold-spawn app-server or hit gateway endpoints.
	sum0, isErr := te.callTool(ctx, "codex_status", map[string]any{})
	if isErr || sum0["detail"] != "summary" {
		t.Fatalf("unexpected summary status: %#v", sum0)
	}
	app0 := sum0["app_server"].(map[string]any)
	if app0["running"] != false {
		t.Fatalf("summary must not cold-spawn app-server: %#v", app0)
	}
	if defaultHits.Load() != 0 || magpieHits.Load() != 0 {
		t.Fatalf("summary must not query network catalogs: default=%d magpie=%d", defaultHits.Load(), magpieHits.Load())
	}

	// 2. Start 2 active turns in different cwds to test cwd prefix filter + max 2 compact events.
	dirA := filepath.Join(t.TempDir(), "proj-alpha")
	dirB := filepath.Join(t.TempDir(), "proj-beta")
	_ = os.MkdirAll(dirA, 0o755)
	_ = os.MkdirAll(dirB, 0o755)
	wA, sA := filepath.Join(t.TempDir(), "wA"), filepath.Join(t.TempDir(), "sA")
	wB, sB := filepath.Join(t.TempDir(), "wB"), filepath.Join(t.TempDir(), "sB")

	resA, _ := te.callTool(ctx, "codex_exec", map[string]any{
		"cwd":        dirA,
		"background": true,
		"prompt":     fmt.Sprintf("[EMIT_CMD_AND_FILES][SIGNAL_FILE:%s][WAIT_FILE:%s] alpha", sA, wA),
	})
	resB, _ := te.callTool(ctx, "codex_exec", map[string]any{
		"cwd":        dirB,
		"background": true,
		"prompt":     fmt.Sprintf("[SIGNAL_FILE:%s][WAIT_FILE:%s] beta", sB, wB),
	})
	waitForFile(t, sA, 5*time.Second)
	waitForFile(t, sB, 5*time.Second)

	sumFiltered, _ := te.callTool(ctx, "codex_status", map[string]any{
		"detail": "summary",
		"cwd":    dirA,
	})
	activeList, _ := sumFiltered["active_turns"].([]any)
	if len(activeList) != 1 {
		t.Fatalf("expected 1 active turn matching cwd=%s, got %#v", dirA, activeList)
	}
	turnItem := activeList[0].(map[string]any)
	if turnItem["cwd"] != dirA {
		t.Fatalf("wrong filtered turn cwd: %v", turnItem["cwd"])
	}
	if evs, _ := turnItem["recent_events"].([]any); len(evs) > 2 {
		t.Fatalf("expected at most 2 compact recent_events per turn in codex_status, got %d", len(evs))
	}

	touchFile(t, wA)
	touchFile(t, wB)
	te.callTool(ctx, "codex_control", map[string]any{"action": "poll", "session_id": resA["session_id"], "wait_sec": 5})
	te.callTool(ctx, "codex_control", map[string]any{"action": "poll", "session_id": resB["session_id"], "wait_sec": 5})

	// 3. detail="models" queries app-server + gateways and caches them.
	mod1, isErr := te.callTool(ctx, "codex_status", map[string]any{"detail": "models"})
	if isErr || mod1["detail"] != "models" {
		t.Fatalf("models status failed: %#v", mod1)
	}
	gws1 := mod1["gateways"].(map[string]any)
	def1 := gws1["default"].(map[string]any)
	mag1 := gws1["magpie"].(map[string]any)
	if def1["reachable"] != true || mag1["reachable"] != true {
		t.Fatalf("expected reachable catalogs: def=%#v mag=%#v", def1, mag1)
	}
	if defaultHits.Load() != 1 || magpieHits.Load() != 1 {
		t.Fatalf("expected 1 hit per gateway, got default=%d magpie=%d", defaultHits.Load(), magpieHits.Load())
	}

	// Second call hits TTL cache (no new HTTP requests).
	mod2, _ := te.callTool(ctx, "codex_status", map[string]any{"detail": "models"})
	gws2 := mod2["gateways"].(map[string]any)
	if gws2["default"].(map[string]any)["cached"] != true || gws2["magpie"].(map[string]any)["cached"] != true {
		t.Fatalf("expected cached=true on 2nd call: %#v", gws2)
	}
	if defaultHits.Load() != 1 || magpieHits.Load() != 1 {
		t.Fatalf("expected cached call not to hit network: default=%d magpie=%d", defaultHits.Load(), magpieHits.Load())
	}

	// force_refresh bypasses TTL cache.
	_, _ = te.callTool(ctx, "codex_status", map[string]any{"detail": "models", "force_refresh": true})
	if defaultHits.Load() != 2 || magpieHits.Load() != 2 {
		t.Fatalf("expected force_refresh to hit network again: default=%d magpie=%d", defaultHits.Load(), magpieHits.Load())
	}
}

func TestCodexReviewTargetsAndDefaults(t *testing.T) {
	te := setupTestEnv(t, "")
	ctx := context.Background()

	// base + prompt (default disable_nested_mcp=true)
	r1, isErr := te.callTool(ctx, "codex_review", map[string]any{
		"base":   "main",
		"prompt": "check race conditions",
	})
	if isErr || r1["ok"] != true {
		t.Fatalf("base+prompt review failed: %#v", r1)
	}
	ans1, _ := r1["answer"].(string)
	if !strings.Contains(ans1, "nomcp=true") || !strings.Contains(ans1, `git diff main...HEAD`) || !strings.Contains(ans1, "check race conditions") {
		t.Fatalf("unexpected base+prompt review output: %q", ans1)
	}

	// commit + prompt + title
	r2, isErr := te.callTool(ctx, "codex_review", map[string]any{
		"commit": "abc1234",
		"title":  "Fix auth",
		"prompt": "check error paths",
	})
	if isErr || r2["ok"] != true {
		t.Fatalf("commit+prompt review failed: %#v", r2)
	}
	ans2, _ := r2["answer"].(string)
	if !strings.Contains(ans2, "git show abc1234") || !strings.Contains(ans2, "(Fix auth)") || !strings.Contains(ans2, "check error paths") {
		t.Fatalf("unexpected commit+prompt review output: %q", ans2)
	}

	// uncommitted + prompt + explicit disable_nested_mcp=false
	r3, isErr := te.callTool(ctx, "codex_review", map[string]any{
		"uncommitted":        true,
		"prompt":             "audit diffs",
		"disable_nested_mcp": false,
	})
	if isErr || r3["ok"] != true {
		t.Fatalf("uncommitted+prompt review failed: %#v", r3)
	}
	ans3, _ := r3["answer"].(string)
	if !strings.Contains(ans3, "nomcp=false") || !strings.Contains(ans3, "uncommitted changes") || !strings.Contains(ans3, "audit diffs") {
		t.Fatalf("unexpected uncommitted+prompt review output: %q", ans3)
	}

	// Conflicting base + commit MUST fail.
	rErr, isErr := te.callTool(ctx, "codex_review", map[string]any{
		"base":   "main",
		"commit": "abc1234",
	})
	if !isErr || !strings.Contains(fmt.Sprint(rErr["error"]), "Cannot specify both") {
		t.Fatalf("expected conflicting base+commit error, got isErr=%v res=%#v", isErr, rErr)
	}

	// Conflicting uncommitted:true + base MUST fail.
	rErr2, isErr := te.callTool(ctx, "codex_review", map[string]any{
		"uncommitted": true,
		"base":        "main",
	})
	if !isErr || !strings.Contains(fmt.Sprint(rErr2["error"]), "Cannot combine") {
		t.Fatalf("expected conflicting uncommitted+base error, got isErr=%v res=%#v", isErr, rErr2)
	}

	// uncommitted:false with no other target MUST fail.
	rErr3, isErr := te.callTool(ctx, "codex_review", map[string]any{
		"uncommitted": false,
	})
	if !isErr || !strings.Contains(fmt.Sprint(rErr3["error"]), "uncommitted: false") {
		t.Fatalf("expected uncommitted:false error, got isErr=%v res=%#v", isErr, rErr3)
	}
}

func TestReviewActiveTurnIDDrift(t *testing.T) {
	te := setupTestEnv(t, "")
	ctx := context.Background()

	// Case A: review/start returns outer turnId, then emits turn/started with inner turnId.
	gateA := t.TempDir()
	sA, wA := filepath.Join(gateA, "sA"), filepath.Join(gateA, "wA")
	revA, isErr := te.callTool(ctx, "codex_review", map[string]any{
		"background": true,
		"prompt":     fmt.Sprintf("[REVIEW_DRIFT_NOTIFY][SIGNAL_FILE:%s][WAIT_FILE:%s] drift notify", sA, wA),
	})
	if isErr || revA["ok"] != true {
		t.Fatalf("revA start failed: %#v", revA)
	}
	sidA, _ := revA["session_id"].(string)
	waitForFile(t, sA, 5*time.Second)

	steerA, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "steer",
		"session_id": sidA,
		"prompt":     "focus on locks",
	})
	if isErr || steerA["ok"] != true || !strings.HasPrefix(fmt.Sprint(steerA["turn_id"]), "rev-inner-") {
		t.Fatalf("steer on drifted notify review failed: isErr=%v res=%#v", isErr, steerA)
	}
	intA, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "interrupt",
		"session_id": sidA,
	})
	if isErr || intA["interrupted"] != true {
		t.Fatalf("interrupt on drifted notify review failed: isErr=%v res=%#v", isErr, intA)
	}
	finalA, _ := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "poll",
		"session_id": sidA,
		"wait_sec":   5,
	})
	if finalA["status"] != "interrupted" {
		t.Fatalf("expected revA interrupted, got %#v", finalA)
	}

	// Case B: stub rejects turn/steer AND turn/interrupt on outer turnId with "expected active turn id ... but found ...".
	gateB := t.TempDir()
	sB, wB := filepath.Join(gateB, "sB"), filepath.Join(gateB, "wB")
	revB, isErr := te.callTool(ctx, "codex_review", map[string]any{
		"background": true,
		"prompt":     fmt.Sprintf("[REVIEW_DRIFT_REJECT][SIGNAL_FILE:%s][WAIT_FILE:%s] drift reject", sB, wB),
	})
	if isErr || revB["ok"] != true {
		t.Fatalf("revB start failed: %#v", revB)
	}
	sidB, _ := revB["session_id"].(string)
	waitForFile(t, sB, 5*time.Second)

	// Steer hits rejection on outer turnId and MUST retry transparently with inner turnId.
	steerB, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "steer",
		"session_id": sidB,
		"prompt":     "transparent retry steer",
	})
	if isErr || steerB["ok"] != true || !strings.HasPrefix(fmt.Sprint(steerB["turn_id"]), "rev-inner-") {
		t.Fatalf("transparent steer retry failed: isErr=%v res=%#v", isErr, steerB)
	}

	// Now explicitly pass the stale outer turn_id to interrupt to prove interrupt ALSO retries transparently.
	outerID, _ := revB["turn_id"].(string)
	intB, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "interrupt",
		"session_id": sidB,
		"turn_id":    outerID,
	})
	if isErr || intB["interrupted"] != true || !strings.HasPrefix(fmt.Sprint(intB["turn_id"]), "rev-inner-") {
		t.Fatalf("transparent interrupt retry failed: isErr=%v res=%#v", isErr, intB)
	}
	finalB, _ := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "poll",
		"session_id": sidB,
		"wait_sec":   5,
	})
	if finalB["status"] != "interrupted" {
		t.Fatalf("expected revB interrupted, got %#v", finalB)
	}
}

func TestConfigTomlHotReloadRace(t *testing.T) {
	te := setupTestEnv(t, "model = \"gpt-5.3\"\n")
	t.Setenv("FAKE_CODEX_DELAY_EXIT_MS", "150")

	ctx := context.Background()
	te.callRPC(ctx, "initialize", map[string]any{"protocolVersion": "2025-03-26"})

	r1, isErr := te.callTool(ctx, "codex_exec", map[string]any{"prompt": "before reload"})
	if isErr || r1["ok"] != true {
		t.Fatalf("turn 1 failed: %#v", r1)
	}
	pid1 := asInt(r1["app_server_pid"])

	// Helper that waits for notifications/tools/list_changed until tools/list reflects wantModel.
	waitForToolsModel := func(wantModel string) {
		t.Helper()
		deadline := time.After(3 * time.Second)
		for {
			select {
			case n := <-te.notifCh:
				if n["method"] != "notifications/tools/list_changed" {
					continue
				}
				toolsResp := te.callRPC(ctx, "tools/list", map[string]any{})
				if strings.Contains(fmt.Sprint(toolsResp.Result), wantModel) {
					return
				}
			case <-deadline:
				toolsResp := te.callRPC(ctx, "tools/list", map[string]any{})
				t.Fatalf("timed out waiting for notifications/tools/list_changed with %q; latest tools/list=%#v", wantModel, toolsResp.Result)
			}
		}
	}
	drainNotifs := func() {
		for {
			select {
			case <-te.notifCh:
			default:
				return
			}
		}
	}

	// Modify config.toml while app-server is idle (single write, distinct size so fingerprint changes).
	if err := os.WriteFile(te.configFile, []byte("model = \"gpt-5.4-reloaded\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Expect instant fsnotify notifications/tools/list_changed from config watcher
	// and verify refreshed tools/list reflects the new model from config.toml.
	waitForToolsModel("gpt-5.4-reloaded")

	// Next turn triggers idle hot-reload while old process takes 150ms to exit on SIGTERM.
	// Must succeed cleanly with a brand new PID and ZERO "exited with code 0" errors!
	r2, isErr := te.callTool(ctx, "codex_exec", map[string]any{"prompt": "after reload"})
	if isErr || r2["ok"] != true || r2["status"] != "completed" {
		t.Fatalf("turn 2 after hot-reload failed: isErr=%v res=%#v", isErr, r2)
	}
	pid2 := asInt(r2["app_server_pid"])
	if pid2 <= 0 || pid2 == pid1 {
		t.Fatalf("expected hot-reload to spawn new app-server PID: pid1=%d pid2=%d", pid1, pid2)
	}

	// Drain any extra coalesced fsnotify notifications from the first edit before testing atomic rename.
	drainNotifs()

	// Atomic editor save-via-rename (write tmp -> os.Rename over config.toml) also triggers fsnotify!
	tmpCfg := te.configFile + ".tmp"
	if err := os.WriteFile(tmpCfg, []byte("model = \"gpt-5.4-atomic-rename\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmpCfg, te.configFile); err != nil {
		t.Fatal(err)
	}
	waitForToolsModel("gpt-5.4-atomic-rename")
}

func TestOrphanDetectionAndGracefulShutdownFlush(t *testing.T) {
	te := setupTestEnv(t, "")
	ctx := context.Background()

	// 1. Dead owner_pid orphan detection from disk.
	deadCmd := exec.Command("/bin/sh", "-c", "exit 0")
	if err := deadCmd.Start(); err != nil {
		t.Fatal(err)
	}
	deadPID := deadCmd.Process.Pid
	_ = deadCmd.Wait()

	orphanSID := "thr-orphan-dead-owner"
	persistence.WriteDiskLatestSync(orphanSID, map[string]any{
		"ok":         true,
		"status":     "inProgress",
		"session_id": orphanSID,
		"turn_id":    "turn-orphan-1",
		"owner_pid":  deadPID,
		"gateway":    "default",
	})

	pollOrphan, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "poll",
		"session_id": orphanSID,
	})
	if !isErr || pollOrphan["status"] != "orphaned" || pollOrphan["resumable"] != true || pollOrphan["restored_from_disk"] != true {
		t.Fatalf("expected orphaned resumable snapshot, got isErr=%v payload=%#v", isErr, pollOrphan)
	}

	// 2. Graceful shutdown synchronous flush of active turn.
	gateDir := t.TempDir()
	sigFile := filepath.Join(gateDir, "sig")
	waitFile := filepath.Join(gateDir, "wait")
	res, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"background": true,
		"prompt":     fmt.Sprintf("[SIGNAL_FILE:%s][WAIT_FILE:%s] active on shutdown", sigFile, waitFile),
	})
	if isErr || res["ok"] != true {
		t.Fatalf("start active turn failed: %#v", res)
	}
	sid, _ := res["session_id"].(string)
	waitForFile(t, sigFile, 5*time.Second)

	te.srv.Shutdown("test_sigterm_shutdown")

	disk := persistence.ReadDiskLatest(sid)
	if disk == nil || disk["status"] != "interrupted" {
		t.Fatalf("expected synchronously flushed interrupted snapshot, got %#v", disk)
	}
	if !strings.Contains(fmt.Sprint(disk["errors"]), "test_sigterm_shutdown") {
		t.Fatalf("expected shutdown reason in disk errors: %#v", disk["errors"])
	}
}

func TestSyncOnTimeoutDetachVsInterrupt(t *testing.T) {
	origClamp := clampTimeoutFn
	clampTimeoutFn = func(rawSec *float64) time.Duration {
		if rawSec != nil && *rawSec > 0 {
			return time.Duration(*rawSec * float64(time.Second))
		}
		return 250 * time.Millisecond
	}
	t.Cleanup(func() { clampTimeoutFn = origClamp })

	te := setupTestEnv(t, "")
	ctx := context.Background()
	gateDir := t.TempDir()

	// 1. Default on_timeout="detach" keeps turn running in background.
	w1 := filepath.Join(gateDir, "w1")
	s1 := filepath.Join(gateDir, "s1")
	detRes, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt":      fmt.Sprintf("[SIGNAL_FILE:%s][WAIT_FILE:%s] detach test", s1, w1),
		"timeout_sec": 0.25,
	})
	if isErr || detRes["ok"] != true || detRes["status"] != "inProgress" || detRes["detached_on_timeout"] != true {
		t.Fatalf("expected detach-on-timeout response, got isErr=%v res=%#v", isErr, detRes)
	}
	sid1, _ := detRes["session_id"].(string)
	touchFile(t, w1)
	final1, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "poll",
		"session_id": sid1,
		"wait_sec":   5,
	})
	if isErr || final1["status"] != "completed" {
		t.Fatalf("expected detached turn to finish cleanly, got isErr=%v res=%#v", isErr, final1)
	}

	// 2. Explicit on_timeout="interrupt" interrupts the turn.
	w2 := filepath.Join(gateDir, "w2")
	s2 := filepath.Join(gateDir, "s2")
	intRes, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt":      fmt.Sprintf("[SIGNAL_FILE:%s][WAIT_FILE:%s] interrupt test", s2, w2),
		"timeout_sec": 0.25,
		"on_timeout":  "interrupt",
	})
	if !isErr || intRes["ok"] != false || intRes["status"] != "timed_out" || intRes["timed_out"] != true {
		t.Fatalf("expected timed_out interrupt response, got isErr=%v res=%#v", isErr, intRes)
	}
	sid2, _ := intRes["session_id"].(string)
	final2, _ := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "poll",
		"session_id": sid2,
		"wait_sec":   5,
	})
	if final2["status"] != "interrupted" {
		t.Fatalf("expected interrupted turn after on_timeout=interrupt, got %#v", final2)
	}
}

func TestBatchPollWaitModesAndSinceCursors(t *testing.T) {
	te := setupTestEnv(t, "")
	ctx := context.Background()
	gateDir := t.TempDir()

	s1, w1 := filepath.Join(gateDir, "s1"), filepath.Join(gateDir, "w1")
	s2, w2 := filepath.Join(gateDir, "s2"), filepath.Join(gateDir, "w2")

	r1, _ := te.callTool(ctx, "codex_exec", map[string]any{
		"background": true,
		"prompt":     fmt.Sprintf("[EMIT_CMD_AND_FILES][SIGNAL_FILE:%s][WAIT_FILE:%s] batch1", s1, w1),
	})
	r2, _ := te.callTool(ctx, "codex_exec", map[string]any{
		"background": true,
		"prompt":     fmt.Sprintf("[EMIT_CMD_AND_FILES][SIGNAL_FILE:%s][WAIT_FILE:%s] batch2", s2, w2),
	})
	sid1, _ := r1["session_id"].(string)
	sid2, _ := r2["session_id"].(string)
	waitForFile(t, s1, 5*time.Second)
	waitForFile(t, s2, 5*time.Second)

	// wait_mode="any" returns as soon as sid1 completes while sid2 is still inProgress.
	go func() {
		time.Sleep(100 * time.Millisecond)
		touchFile(t, w1)
	}()
	anyRes, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":      "poll",
		"session_ids": []string{sid1, sid2},
		"wait_mode":   "any",
		"wait_sec":    5,
	})
	if isErr || anyRes["ok"] != true {
		t.Fatalf("batch poll any failed: %#v", anyRes)
	}
	if !strings.Contains(fmt.Sprint(anyRes["completed_ids"]), sid1) || !strings.Contains(fmt.Sprint(anyRes["in_progress_ids"]), sid2) {
		t.Fatalf("unexpected batch any split: completed=%v in_progress=%v", anyRes["completed_ids"], anyRes["in_progress_ids"])
	}

	// Test per-session since_cursors filtering on sid2.
	resultsMap := anyRes["results"].(map[string]any)
	sid2Snap := resultsMap[sid2].(map[string]any)
	c2 := asInt(sid2Snap["events_cursor"])
	te.callTool(ctx, "codex_control", map[string]any{
		"action":     "steer",
		"session_id": sid2,
		"prompt":     "batch steer note",
	})
	cursorRes, _ := te.callTool(ctx, "codex_control", map[string]any{
		"action":        "poll",
		"session_ids":   []string{sid1, sid2},
		"since_cursors": map[string]any{sid2: c2},
	})
	sid2Delta := cursorRes["results"].(map[string]any)[sid2].(map[string]any)
	evs2, _ := sid2Delta["recent_events"].([]any)
	if len(evs2) != 1 || !strings.Contains(fmt.Sprint(evs2[0]), "batch steer note") {
		t.Fatalf("expected 1 filtered event for sid2 with since_cursors, got %#v", evs2)
	}

	// wait_mode="all" waits until sid2 also finishes.
	go func() {
		time.Sleep(100 * time.Millisecond)
		touchFile(t, w2)
	}()
	allRes, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":      "poll",
		"session_ids": []string{sid1, sid2},
		"wait_mode":   "all",
		"wait_sec":    5,
	})
	if isErr || allRes["ok"] != true {
		t.Fatalf("batch poll all failed: %#v", allRes)
	}
	if completed, _ := allRes["completed_ids"].([]any); len(completed) != 2 {
		t.Fatalf("expected both sessions completed in wait_mode=all, got %#v", allRes)
	}
}

func TestNativeMCPTasks(t *testing.T) {
	te := setupTestEnv(t, "")
	ctx := context.Background()

	// Verify initialize capabilities and tools/list execution.taskSupport via mcp-go.
	initResp := te.callRPC(ctx, "initialize", map[string]any{
		"protocolVersion": "2025-11-25",
	})
	caps := initResp.Result["capabilities"].(map[string]any)
	if caps["tasks"] == nil {
		t.Fatalf("expected native tasks capabilities: %#v", caps)
	}

	toolsResp := te.callRPC(ctx, "tools/list", map[string]any{})
	toolsList := toolsResp.Result["tools"].([]any)
	taskSupportCount := 0
	for _, rawTool := range toolsList {
		tool := rawTool.(map[string]any)
		if ex, ok := tool["execution"].(map[string]any); ok && ex["taskSupport"] == "optional" {
			taskSupportCount++
		}
	}
	if taskSupportCount != 3 {
		t.Fatalf("expected 3 tools with execution.taskSupport=optional, got %d", taskSupportCount)
	}

	gateDir := t.TempDir()

	// 1. Standard MCP Tasks via params.task augmentation.
	s1, w1 := filepath.Join(gateDir, "s1"), filepath.Join(gateDir, "w1")
	stdResp := te.callRPC(ctx, "tools/call", map[string]any{
		"name": "codex_exec",
		"arguments": map[string]any{
			"prompt": fmt.Sprintf("[SIGNAL_FILE:%s][WAIT_FILE:%s] standard mcp task", s1, w1),
		},
		"task": map[string]any{"ttl": 60000},
	})
	taskObj := stdResp.Result["task"].(map[string]any)
	taskID1 := taskObj["taskId"].(string)
	if taskID1 == "" || taskObj["status"] != "working" {
		t.Fatalf("unexpected standard task creation response: %#v", stdResp.Result)
	}
	waitForFile(t, s1, 5*time.Second)

	listResp := te.callRPC(ctx, "tasks/list", map[string]any{})
	if !strings.Contains(fmt.Sprint(listResp.Result), taskID1) {
		t.Fatalf("tasks/list missing %s: %#v", taskID1, listResp.Result)
	}

	go func() {
		time.Sleep(80 * time.Millisecond)
		touchFile(t, w1)
	}()
	resultResp := te.callRPC(ctx, "tasks/result", map[string]any{"taskId": taskID1})
	if resultResp.Error != nil || !strings.Contains(fmt.Sprint(resultResp.Result), "standard mcp task") {
		t.Fatalf("tasks/result failed: %#v", resultResp)
	}

	getResp := te.callRPC(ctx, "tasks/get", map[string]any{"taskId": taskID1})
	if getResp.Error != nil || getResp.Result["status"] != "completed" {
		t.Fatalf("expected tasks/get completed: %#v", getResp)
	}

	// 2. tasks/cancel interrupts an active task cleanly.
	s2, w2 := filepath.Join(gateDir, "s2"), filepath.Join(gateDir, "w2")
	cancelTaskResp := te.callRPC(ctx, "tools/call", map[string]any{
		"name": "codex_exec",
		"arguments": map[string]any{
			"prompt": fmt.Sprintf("[SIGNAL_FILE:%s][WAIT_FILE:%s] task to cancel", s2, w2),
		},
		"task": map[string]any{},
	})
	taskID2 := cancelTaskResp.Result["task"].(map[string]any)["taskId"].(string)
	waitForFile(t, s2, 5*time.Second)

	cancelled := te.callRPC(ctx, "tasks/cancel", map[string]any{"taskId": taskID2})
	if cancelled.Error != nil || cancelled.Result["status"] != "cancelled" {
		t.Fatalf("tasks/cancel failed: %#v", cancelled)
	}
	// Underlying Codex turn must be interrupted and release its concurrency slot cleanly.
	deadline := time.Now().Add(3 * time.Second)
	for te.srv.SlotStats().ActiveTotal > 0 && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if st := te.srv.SlotStats(); st.ActiveTotal != 0 {
		t.Fatalf("expected active slots to drop to 0 after tasks/cancel, got %+v", st)
	}
}

func TestFailFastAndErrorDeduplication(t *testing.T) {
	// 1. Missing provider API key fails fast without spawning app-server.
	toml := "model_provider = \"strictgw\"\n[model_providers.strictgw]\nbase_url = \"https://strict.example/v1\"\nenv_key = \"STRICT_MISSING_KEY_XYZ\"\n"
	te := setupTestEnv(t, toml)
	t.Setenv("STRICT_MISSING_KEY_XYZ", "")
	ctx := context.Background()

	resMissing, isErr := te.callTool(ctx, "codex_exec", map[string]any{"prompt": "should fail fast"})
	if !isErr || !strings.Contains(fmt.Sprint(resMissing["error"]), "STRICT_MISSING_KEY_XYZ") {
		t.Fatalf("expected missing API key fail-fast, got isErr=%v res=%#v", isErr, resMissing)
	}
	if te.srv.Mgr.GetExistingClient("default", false) != nil {
		t.Fatal("expected fail-fast not to spawn app-server")
	}

	// 2. Unknown Magpie model fails fast listing available slugs.
	magpieSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"models":[{"slug":"model-alpha"},{"slug":"model-beta"}]}`))
	}))
	defer magpieSrv.Close()
	t.Setenv("CODEX_MCP_MAGPIE_URL", magpieSrv.URL+"/v1")
	t.Setenv("MAGPIE_API_KEY", "magpie-test-key-123456")

	resUnknown, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"gateway": "magpie",
		"model":   "nonexistent-model",
		"prompt":  "hello",
	})
	if !isErr || !strings.Contains(fmt.Sprint(resUnknown["error"]), "Unknown Magpie model") || !strings.Contains(fmt.Sprint(resUnknown["error"]), "model-alpha") {
		t.Fatalf("expected unknown Magpie model fail-fast, got isErr=%v res=%#v", isErr, resUnknown)
	}

	// 3. Error deduplication (2 error notifications + turn.error with same message -> 1 unique entry).
	t.Setenv("STRICT_MISSING_KEY_XYZ", "valid-key-12345678")
	resDup, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt": "[DUP_ERROR:upstream_gateway_502] test dedup",
	})
	if !isErr || resDup["status"] != "failed" {
		t.Fatalf("expected failed turn on DUP_ERROR, got isErr=%v res=%#v", isErr, resDup)
	}
	errs, _ := resDup["errors"].([]any)
	if len(errs) != 1 || errs[0] != "upstream_gateway_502" {
		t.Fatalf("expected deduplicated single error, got %#v", errs)
	}
}

func TestSlotLimiterUnitEdgeCases(t *testing.T) {
	t.Setenv("CODEX_MCP_MAX_CONCURRENT_TURNS", "3")
	t.Setenv("CODEX_MCP_REVIEW_RESERVED_SLOTS", "1")

	limiter := NewSlotLimiter()
	ctx := context.Background()

	// Acquire 2 exec slots (fills execSem=2).
	relE1, err := limiter.Acquire(ctx, false, 0)
	if err != nil {
		t.Fatalf("exec1 acquire: %v", err)
	}
	relE2, err := limiter.Acquire(ctx, false, 0)
	if err != nil {
		t.Fatalf("exec2 acquire: %v", err)
	}

	// 3rd exec with queueWaitSec=0 fails fast due to reserved review slot.
	if _, err := limiter.Acquire(ctx, false, 0); err == nil || !strings.Contains(err.Error(), "reserved for review fast-lane") {
		t.Fatalf("expected review-reserved fast-fail, got %v", err)
	}

	// Review immediately acquires the 3rd (reserved) slot.
	relR1, err := limiter.Acquire(ctx, true, 0)
	if err != nil {
		t.Fatalf("review1 acquire: %v", err)
	}
	st := limiter.Stats()
	if st.ActiveTotal != 3 || st.ActiveExec != 2 || st.ActiveReview != 1 || st.Queued != 0 {
		t.Fatalf("unexpected saturated stats: %+v", st)
	}

	// 2nd review with queueWaitSec=0 fails fast (total saturated).
	if _, err := limiter.Acquire(ctx, true, 0); err == nil {
		t.Fatal("expected 2nd review fast-fail when all 3 slots active")
	}

	// Queued review wakes immediately when review1 releases.
	rev2Done := make(chan func(), 1)
	rev2Err := make(chan error, 1)
	go func() {
		rel, aerr := limiter.Acquire(ctx, true, 5)
		if aerr != nil {
			rev2Err <- aerr
			return
		}
		rev2Done <- rel
	}()
	deadline := time.Now().Add(2 * time.Second)
	for limiter.Stats().Queued < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	// Calling relR1 twice must be idempotent and only free 1 slot.
	relR1()
	relR1()

	var relR2 func()
	select {
	case relR2 = <-rev2Done:
	case aerr := <-rev2Err:
		t.Fatalf("queued review2 failed: %v", aerr)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for review2 to acquire freed slot")
	}

	// Cancelled review waiter aborts cleanly without leaking semaphore tokens.
	cCtx, cCancel := context.WithCancel(ctx)
	cErrCh := make(chan error, 1)
	go func() {
		_, aerr := limiter.Acquire(cCtx, true, 10)
		cErrCh <- aerr
	}()
	deadline = time.Now().Add(2 * time.Second)
	for limiter.Stats().Queued < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cCancel()
	if aerr := <-cErrCh; aerr == nil || !strings.Contains(aerr.Error(), "cancelled while waiting") {
		t.Fatalf("expected cancelled review wait error, got %v", aerr)
	}

	relE1()
	relE2()
	relR2()

	finalSt := limiter.Stats()
	if finalSt.ActiveTotal != 0 || finalSt.ActiveExec != 0 || finalSt.ActiveReview != 0 || finalSt.Queued != 0 {
		t.Fatalf("expected all slots released cleanly, got %+v", finalSt)
	}
}

func TestExtractActualTurnIDPunctuationAndBackticks(t *testing.T) {
	cases := []struct {
		name string
		err  string
		sent string
		want string
	}{
		{
			name: "comma after first id",
			err:  "expected active turn id turn_inner, but found turn_outer",
			sent: "turn_outer",
			want: "turn_inner",
		},
		{
			name: "backtick quoted ids",
			err:  "expected active turn id `turn_inner`, but found `turn_outer`",
			sent: "turn_outer",
			want: "turn_inner",
		},
		{
			name: "double quoted with trailing period",
			err:  `expected active turn id "turn_outer" but found "turn_inner".`,
			sent: "turn_outer",
			want: "turn_inner",
		},
		{
			name: "single quoted ids",
			err:  "expected active turn id 'turn_inner', but found 'turn_outer'; retry",
			sent: "turn_outer",
			want: "turn_inner",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := extractActualTurnID(errors.New(tc.err), tc.sent)
			if got != tc.want {
				t.Fatalf("extractActualTurnID(%q, %q) = %q, want %q", tc.err, tc.sent, got, tc.want)
			}
		})
	}
}

func TestConfigWatcherStopIsPermanent(t *testing.T) {
	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "config.toml")
	if err := os.WriteFile(cfgFile, []byte("model = \"gpt-5.4\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CODEX_MCP_CONFIG_FILE", cfgFile)

	var calls atomic.Int32
	w := newConfigWatcher(func() { calls.Add(1) })
	w.Stop()
	// Start after Stop must be permanently rejected.
	w.Start()

	w.mu.Lock()
	started := w.started
	w.mu.Unlock()
	if started {
		t.Fatal("expected configWatcher.Start() to be ignored after Stop()")
	}
}

func TestServeConnPipelinedInitializeAndCancel(t *testing.T) {
	te := setupTestEnv(t, "")
	gateDir := t.TempDir()
	sigFile := filepath.Join(gateDir, "sig")
	waitFile := filepath.Join(gateDir, "wait")

	// Start a background turn so we have a live session to poll.
	bgRes, isErr := te.callTool(context.Background(), "codex_exec", map[string]any{
		"background": true,
		"prompt":     fmt.Sprintf("[SIGNAL_FILE:%s][WAIT_FILE:%s] pipelined cancel test", sigFile, waitFile),
	})
	if isErr || bgRes["ok"] != true {
		t.Fatalf("background start failed: %#v", bgRes)
	}
	sid := bgRes["session_id"].(string)
	waitForFile(t, sigFile, 5*time.Second)
	defer touchFile(t, waitFile)

	// Open an isolated ServeConn over in-memory pipes and pipeline initialize +
	// notifications/initialized + a 60s poll + notifications/cancelled in ONE write.
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()

	connDone := make(chan error, 1)
	go func() {
		connDone <- te.srv.ServeConn(context.Background(), inR, outW, te.workDir)
		_ = outW.Close()
	}()

	pipelined := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized","params":{}}`,
		fmt.Sprintf(`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"codex_control","arguments":{"action":"poll","session_id":%q,"wait_sec":60}}}`, sid),
		`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":7}}`,
	}, "\n") + "\n"

	go func() {
		_, _ = io.WriteString(inW, pipelined)
	}()

	reader := bufio.NewReader(outR)
	respCh := make(chan map[string]any, 4)
	go func() {
		for {
			line, err := reader.ReadBytes('\n')
			if len(line) > 0 {
				var m map[string]any
				if json.Unmarshal(line, &m) == nil && m["id"] != nil {
					respCh <- m
				}
			}
			if err != nil {
				close(respCh)
				return
			}
		}
	}()

	var gotInit, gotCancelledPoll bool
	deadline := time.After(5 * time.Second)
	for !(gotInit && gotCancelledPoll) {
		select {
		case m, ok := <-respCh:
			if !ok {
				t.Fatalf("response stream closed early (gotInit=%v gotCancelledPoll=%v)", gotInit, gotCancelledPoll)
			}
			switch asInt(m["id"]) {
			case 1:
				if m["error"] != nil {
					t.Fatalf("initialize error: %#v", m["error"])
				}
				gotInit = true
			case 7:
				rawRes, _ := json.Marshal(m)
				if !strings.Contains(string(rawRes), "poll_cancelled") && m["error"] == nil {
					t.Fatalf("expected poll_cancelled or cancellation error for id=7, got %s", string(rawRes))
				}
				gotCancelledPoll = true
			}
		case <-deadline:
			t.Fatalf("timed out waiting for pipelined initialize + cancelled poll (gotInit=%v gotCancelledPoll=%v)", gotInit, gotCancelledPoll)
		}
	}

	_ = inW.Close()
	<-connDone
}

func TestCodexStatusRelativeCWDFilterUsesClientCWD(t *testing.T) {
	te := setupTestEnv(t, "")
	// te.workDir is in t.TempDir(), distinct from the test process's os.Getwd().
	subDir := filepath.Join(te.workDir, "subproj")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatal(err)
	}

	gateDir := t.TempDir()
	sigFile := filepath.Join(gateDir, "sig")
	waitFile := filepath.Join(gateDir, "wait")

	ctx := context.Background()
	startRes, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"background": true,
		"cwd":        "subproj",
		"prompt":     fmt.Sprintf("[SIGNAL_FILE:%s][WAIT_FILE:%s] relative cwd status test", sigFile, waitFile),
	})
	if isErr || startRes["ok"] != true {
		t.Fatalf("start failed: %#v", startRes)
	}
	sid := startRes["session_id"].(string)
	waitForFile(t, sigFile, 5*time.Second)
	defer touchFile(t, waitFile)

	for _, relFilter := range []string{".", "subproj"} {
		st, isErr := te.callTool(ctx, "codex_status", map[string]any{"cwd": relFilter})
		if isErr {
			t.Fatalf("codex_status(cwd=%q) failed: %#v", relFilter, st)
		}
		if !strings.Contains(fmt.Sprint(st["active_turns"]), sid) {
			t.Fatalf("expected codex_status(cwd=%q) to include %s, got active_turns=%#v", relFilter, sid, st["active_turns"])
		}
	}
}

func TestReadOnlyToolAnnotations(t *testing.T) {
	te := setupTestEnv(t, "")
	resp := te.callRPC(context.Background(), "tools/list", map[string]any{})
	toolsList := resp.Result["tools"].([]any)

	found := map[string]map[string]any{}
	for _, raw := range toolsList {
		tool := raw.(map[string]any)
		name, _ := tool["name"].(string)
		if ann, ok := tool["annotations"].(map[string]any); ok {
			found[name] = ann
		}
	}

	revAnn := found["codex_review"]
	if revAnn == nil || revAnn["readOnlyHint"] != true || revAnn["destructiveHint"] != false {
		t.Fatalf("expected codex_review readOnlyHint=true & destructiveHint=false, got %#v", revAnn)
	}
	stAnn := found["codex_status"]
	if stAnn == nil || stAnn["readOnlyHint"] != true || stAnn["destructiveHint"] != false || stAnn["idempotentHint"] != true {
		t.Fatalf("expected codex_status readOnlyHint=true, destructiveHint=false, idempotentHint=true, got %#v", stAnn)
	}
}


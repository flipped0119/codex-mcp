package mcp

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	mcpgolib "github.com/mark3labs/mcp-go/mcp"

	"github.com/flipped0119/codex-mcp/internal/persistence"
)

func TestRoundGuardRollingWindowAndRollback(t *testing.T) {
	t.Setenv("CODEX_MCP_MAX_REVIEW_ROUNDS_PER_CWD", "2")
	t.Setenv("CODEX_MCP_MAX_EXEC_ROUNDS_PER_CWD", "2")
	t.Setenv("CODEX_MCP_MAX_TURNS_PER_THREAD", "3")
	t.Setenv("CODEX_MCP_ROUND_WINDOW_SEC", "60")

	g := NewRoundGuard()
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	g.nowFn = func() time.Time { return now }

	dirA := t.TempDir()
	dirB := t.TempDir()

	// Reserve 1/2 and 2/2 on dirA.
	b1, _, err := g.ReserveReview(dirA, false)
	if err != nil || b1.Used != 1 || b1.Remaining != 1 || b1.Limit != 2 {
		t.Fatalf("unexpected b1=%+v err=%v", b1, err)
	}
	b2, rb2, err := g.ReserveReview(dirA, false)
	if err != nil || b2.Used != 2 || b2.Remaining != 0 {
		t.Fatalf("unexpected b2=%+v err=%v", b2, err)
	}
	// 3rd without force must be rejected.
	if _, _, err := g.ReserveReview(dirA, false); err == nil || !strings.Contains(err.Error(), "Review round limit reached") {
		t.Fatalf("expected review round limit error, got %v", err)
	}
	// Rollback of #2 frees a slot immediately.
	rb2()
	b2Again, _, err := g.ReserveReview(dirA, false)
	if err != nil || b2Again.Used != 2 || b2Again.Remaining != 0 {
		t.Fatalf("expected retry after rollback to succeed, got %+v err=%v", b2Again, err)
	}
	// Different cwd dirB is independent.
	bOther, _, err := g.ReserveReview(dirB, false)
	if err != nil || bOther.Used != 1 {
		t.Fatalf("expected dirB independent budget, got %+v err=%v", bOther, err)
	}
	// Force override succeeds and marks Forced=true.
	bForced, _, err := g.ReserveReview(dirA, true)
	if err != nil || !bForced.Forced || bForced.Used != 3 || bForced.Remaining != 0 {
		t.Fatalf("expected forced review to succeed, got %+v err=%v", bForced, err)
	}
	// Advancing past the rolling window resets the budget.
	now = now.Add(61 * time.Second)
	bReset, _, err := g.ReserveReview(dirA, false)
	if err != nil || bReset.Used != 1 || bReset.Remaining != 1 {
		t.Fatalf("expected window expiry reset, got %+v err=%v", bReset, err)
	}
}

func TestRoundGuardThreadTurnHydrationAndConcurrency(t *testing.T) {
	runsDir := t.TempDir()
	t.Setenv("CODEX_MCP_STATE_DIR", runsDir)
	t.Setenv("CODEX_MCP_MAX_TURNS_PER_THREAD", "3")
	t.Setenv("CODEX_MCP_MAX_REVIEW_ROUNDS_PER_CWD", "3")
	t.Setenv("CODEX_MCP_ROUND_WINDOW_SEC", "300")

	// Simulate a thread that already ran 2 turns before a daemon restart.
	sid := "thr-hydrated-001"
	<-persistence.AppendDiskEvent(sid, map[string]any{"type": "turn_started", "turn_id": "t1"})
	<-persistence.AppendDiskEvent(sid, map[string]any{"type": "turn_started", "turn_id": "t2"})
	persistence.FlushSessionPersistence(sid)

	g := NewRoundGuard()
	b3, _, err := g.ReserveResume(sid, false)
	if err != nil || b3.Used != 3 || b3.Remaining != 0 || b3.Scope != "thread_turns" {
		t.Fatalf("expected hydrated 3rd turn to succeed, got %+v err=%v", b3, err)
	}
	// 4th turn hits cap.
	if _, _, err := g.ReserveResume(sid, false); err == nil || !strings.Contains(err.Error(), "Turn limit reached") {
		t.Fatalf("expected thread turn limit error, got %v", err)
	}
	// Concurrent review reservations cannot exceed limit=3.
	cwd := t.TempDir()
	var wg sync.WaitGroup
	var mu sync.Mutex
	allowed := 0
	denied := 0
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, rerr := g.ReserveReview(cwd, false)
			mu.Lock()
			if rerr == nil {
				allowed++
			} else {
				denied++
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	if allowed != 3 || denied != 9 {
		t.Fatalf("expected exactly 3 allowed / 9 denied under concurrency, got %d / %d", allowed, denied)
	}
}

func TestMCPRoundLimitsEndToEnd(t *testing.T) {
	t.Setenv("CODEX_MCP_MAX_REVIEW_ROUNDS_PER_CWD", "2")
	t.Setenv("CODEX_MCP_MAX_EXEC_ROUNDS_PER_CWD", "2")
	t.Setenv("CODEX_MCP_MAX_TURNS_PER_THREAD", "2")
	t.Setenv("CODEX_MCP_ROUND_WINDOW_SEC", "600")

	env := setupTestEnv(t, "")
	repoA := t.TempDir()
	repoB := t.TempDir()
	ctx := context.Background()

	callTool := func(name string, args map[string]any) (map[string]any, bool) {
		t.Helper()
		var req mcpgolib.CallToolRequest
		req.Params.Name = name
		req.Params.Arguments = args
		var (
			res *mcpgolib.CallToolResult
			err error
		)
		switch name {
		case "codex_review":
			res, err = env.srv.handleCodexReview(ctx, req)
		case "codex_exec":
			res, err = env.srv.handleCodexExec(ctx, req)
		case "codex_resume":
			res, err = env.srv.handleCodexResume(ctx, req)
		case "codex_status":
			res, err = env.srv.handleCodexStatus(ctx, req)
		default:
			t.Fatalf("unsupported tool %s", name)
		}
		if err != nil {
			t.Fatalf("%s returned error: %v", name, err)
		}
		if len(res.Content) == 0 {
			t.Fatalf("%s returned empty content", name)
		}
		tc, ok := res.Content[0].(mcpgolib.TextContent)
		if !ok {
			t.Fatalf("%s content[0] not TextContent: %T", name, res.Content[0])
		}
		var out map[string]any
		if uerr := json.Unmarshal([]byte(tc.Text), &out); uerr != nil {
			t.Fatalf("unmarshal %s result: %v", name, uerr)
		}
		return out, res.IsError
	}

	// Verify codex_status reports active round_limits.
	st, isErr := callTool("codex_status", map[string]any{"detail": "summary"})
	if isErr {
		t.Fatalf("codex_status error: %+v", st)
	}
	rl, _ := st["round_limits"].(map[string]any)
	if rl == nil || rl["max_review_per_cwd"] != float64(2) || rl["max_exec_per_cwd"] != float64(2) || rl["max_turns_per_thread"] != float64(2) {
		t.Fatalf("unexpected round_limits in codex_status: %+v", rl)
	}

	// Review rounds 1 & 2 succeed and include round_budget.
	r1, isErr := callTool("codex_review", map[string]any{"cwd": repoA, "base": "main"})
	if isErr || r1["ok"] != true {
		t.Fatalf("review 1 failed: %+v", r1)
	}
	rb1, _ := r1["round_budget"].(map[string]any)
	if rb1 == nil || rb1["used"] != float64(1) || rb1["remaining"] != float64(1) {
		t.Fatalf("unexpected review 1 round_budget: %+v", rb1)
	}
	r2, isErr := callTool("codex_review", map[string]any{"cwd": repoA, "base": "main"})
	if isErr || r2["ok"] != true {
		t.Fatalf("review 2 failed: %+v", r2)
	}
	// Review round 3 is blocked by server-side hard guard.
	r3, isErr := callTool("codex_review", map[string]any{"cwd": repoA, "base": "main"})
	if !isErr || !strings.Contains(r3["error"].(string), "Review round limit reached") {
		t.Fatalf("expected review 3 blocked by round limit, got isErr=%v payload=%+v", isErr, r3)
	}
	// Explicit force=true bypasses limit and marks forced=true.
	r3f, isErr := callTool("codex_review", map[string]any{"cwd": repoA, "base": "main", "force": true})
	if isErr || r3f["ok"] != true {
		t.Fatalf("forced review 3 failed: %+v", r3f)
	}
	rb3f, _ := r3f["round_budget"].(map[string]any)
	if rb3f == nil || rb3f["forced"] != true {
		t.Fatalf("expected forced=true in round_budget, got %+v", rb3f)
	}

	// Exec + Resume thread turn limit (2 turns max): exec (1) -> resume (2) -> resume (blocked!).
	e1, isErr := callTool("codex_exec", map[string]any{"cwd": repoB, "prompt": "turn 1"})
	if isErr || e1["ok"] != true {
		t.Fatalf("exec 1 failed: %+v", e1)
	}
	sid, _ := e1["session_id"].(string)
	res2, isErr := callTool("codex_resume", map[string]any{"cwd": repoB, "session_id": sid, "prompt": "turn 2"})
	if isErr || res2["ok"] != true {
		t.Fatalf("resume 2 failed: %+v", res2)
	}
	res3, isErr := callTool("codex_resume", map[string]any{"cwd": repoB, "session_id": sid, "prompt": "turn 3"})
	if !isErr || !strings.Contains(res3["error"].(string), "Turn limit reached") {
		t.Fatalf("expected resume 3 blocked by thread turn limit, got isErr=%v payload=%+v", isErr, res3)
	}

	// Exec per-cwd limit on repoB: e1 was 1/2, e2 is 2/2, e3 is blocked.
	e2, isErr := callTool("codex_exec", map[string]any{"cwd": filepath.Clean(repoB), "prompt": "exec 2"})
	if isErr || e2["ok"] != true {
		t.Fatalf("exec 2 failed: %+v", e2)
	}
	e3, isErr := callTool("codex_exec", map[string]any{"cwd": repoB, "prompt": "exec 3"})
	if !isErr || !strings.Contains(e3["error"].(string), "Exec round limit reached") {
		t.Fatalf("expected exec 3 blocked by exec round limit, got isErr=%v payload=%+v", isErr, e3)
	}
}

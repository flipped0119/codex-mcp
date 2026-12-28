package appserver

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/flipped0119/codex-mcp/internal/config"
	"github.com/flipped0119/codex-mcp/internal/persistence"
)

func TestClientCloseFinalizesActiveTurnsAndReleasesSlots(t *testing.T) {
	t.Setenv("CODEX_MCP_STATE_DIR", t.TempDir())

	mgr := NewManager(nil)
	client := NewClient(mgr, "default", false)

	var slotReleased atomic.Int32
	rec := CreateTurnRecord(TurnParams{
		ThreadID: "thr-close-leak-1",
		TurnID:   "turn-close-leak-1",
		Gateway:  "default",
		Tool:     "exec",
	}, func() {
		slotReleased.Add(1)
	})
	client.RegisterTurn(rec)

	if len(mgr.ActiveTurns()) != 1 {
		t.Fatalf("expected 1 active turn before Close, got %d", len(mgr.ActiveTurns()))
	}

	client.Close()

	select {
	case <-rec.DoneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("Client.Close() leaked DoneCh on active turn")
	}
	if slotReleased.Load() != 1 {
		t.Fatalf("expected slot release callback once, got %d", slotReleased.Load())
	}
	if got := rec.GetStatus(); got != "failed" {
		t.Fatalf("expected status=failed after Client.Close(), got %q", got)
	}
	if active := mgr.ActiveTurns(); len(active) != 0 {
		t.Fatalf("expected 0 active turns after Client.Close(), got %d", len(active))
	}
	persistence.FlushSessionPersistence(rec.ThreadID)
}

func TestManagerCloseAllPermanentlyRejectsGetClient(t *testing.T) {
	mgr := NewManager(nil)
	mgr.CloseAll()

	if _, err := mgr.GetClient(context.Background(), "default", false); err == nil {
		t.Fatal("expected GetClient to fail after Manager.CloseAll()")
	}
}

func TestRequestCancelVsOnResponseNoRace(t *testing.T) {
	t.Setenv("CODEX_MCP_STATE_DIR", t.TempDir())

	mgr := NewManager(nil)
	client := NewClient(mgr, "default", false)

	// Attach a discard pipe as stdin so sendRaw succeeds without spawning a child.
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer pr.Close()
	defer pw.Close()
	go func() {
		buf := make([]byte, 4096)
		for {
			if _, rerr := pr.Read(buf); rerr != nil {
				return
			}
		}
	}()

	client.mu.Lock()
	client.stdin = pw
	client.mu.Unlock()

	for i := 0; i < 60; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		var slotOwnedByTurn bool
		var rec *TurnRecord
		var slotReleased atomic.Int32
		releaseSlot := func() { slotReleased.Add(1) }

		reqID := int64(i + 1)
		line := []byte(`{"id":` + json.Number(string(rune('0'))).String() + `}`)
		_ = line
		rawResp, _ := json.Marshal(map[string]any{
			"id": reqID,
			"result": map[string]any{
				"turn": map[string]any{"id": "turn-race"},
			},
		})

		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Wait until the request is registered in c.pending, then race handleLine against cancel().
			for {
				client.mu.Lock()
				_, exists := client.pending[reqID]
				client.mu.Unlock()
				if exists {
					break
				}
				time.Sleep(100 * time.Microsecond)
			}
			go cancel()
			client.handleLine(rawResp)
		}()

		func() {
			defer func() {
				if !slotOwnedByTurn {
					releaseSlot()
				}
			}()
			_, _ = client.Request(ctx, "turn/start", map[string]any{}, 5*time.Second, func(raw json.RawMessage) error {
				time.Sleep(200 * time.Microsecond) // Widen race window with ctx cancellation
				rec = CreateTurnRecord(TurnParams{
					ThreadID: "thr-race",
					TurnID:   "turn-race",
					Gateway:  "default",
					Tool:     "exec",
				}, releaseSlot)
				slotOwnedByTurn = true
				return nil
			})
		}()

		wg.Wait()
		cancel()

		if slotOwnedByTurn {
			if rec == nil {
				t.Fatalf("iter %d: slotOwnedByTurn=true but rec=nil", i)
			}
			if slotReleased.Load() != 0 {
				t.Fatalf("iter %d: slot released prematurely while owned by turn", i)
			}
			rec.closeDone()
			if slotReleased.Load() != 1 {
				t.Fatalf("iter %d: expected release once on closeDone, got %d", i, slotReleased.Load())
			}
		} else if slotReleased.Load() != 1 {
			t.Fatalf("iter %d: expected release once by defer when not owned by turn, got %d", i, slotReleased.Load())
		}
	}
	persistence.FlushSessionPersistence("thr-race")
}

func TestForceMarkInterruptedHonorsPendingCompletionAndSingleFinalization(t *testing.T) {
	t.Setenv("CODEX_MCP_STATE_DIR", t.TempDir())

	mgr := NewManager(nil)
	client := NewClient(mgr, "default", false)

	var taskUpdatedCalls atomic.Int32
	var doneCalls atomic.Int32
	completedAt := time.Now()
	rec := CreateTurnRecord(TurnParams{
		ThreadID: "thr-finalizing-race",
		TurnID:   "turn-finalizing-race",
		Gateway:  "default",
		Tool:     "exec",
		OnTaskUpdated: func(*TurnRecord, string) {
			taskUpdatedCalls.Add(1)
		},
	}, func() {
		doneCalls.Add(1)
	})
	client.RegisterTurn(rec)

	// Simulate the CollectGitSummary finalizing window where turn/completed already arrived.
	rec.mu.Lock()
	rec.Finalizing = true
	rec.PendingCompletion = &pendingCompletion{
		status:      "completed",
		completedAt: completedAt,
		durationMs:  42,
	}
	rec.mu.Unlock()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		client.ForceMarkInterrupted(rec)
	}()
	go func() {
		defer wg.Done()
		client.Close()
	}()
	wg.Wait()

	if got := rec.GetStatus(); got != "completed" {
		t.Fatalf("expected PendingCompletion status=completed to be preserved, got %q", got)
	}
	if taskUpdatedCalls.Load() != 1 {
		t.Fatalf("expected FinalizeTurnArtifacts/OnTaskUpdated to run exactly once, got %d", taskUpdatedCalls.Load())
	}
	if doneCalls.Load() != 1 {
		t.Fatalf("expected onDone callback once, got %d", doneCalls.Load())
	}
	persistence.FlushSessionPersistence(rec.ThreadID)
}

func TestFinalizeActiveTurnsSyncDrainsAsyncPersistenceQueue(t *testing.T) {
	t.Setenv("CODEX_MCP_STATE_DIR", t.TempDir())

	mgr := NewManager(nil)
	rec := CreateTurnRecord(TurnParams{
		ThreadID: "thr-drain-sync-1",
		TurnID:   "turn-drain-sync-1",
		Gateway:  "default",
		Tool:     "exec",
	}, nil)
	mgr.RecordLatestTurn(rec, "default")

	// Queue a burst of async events and an inProgress latest write right before shutdown.
	for i := 0; i < 25; i++ {
		persistence.AppendDiskEvent(rec.ThreadID, map[string]any{"type": "step", "seq": i})
	}
	persistence.WriteDiskLatest(rec.ThreadID, map[string]any{
		"status":     "inProgress",
		"session_id": rec.ThreadID,
	})

	mgr.FinalizeActiveTurnsSync("test_shutdown")

	// Give any stray goroutines a chance to run if they were NOT drained.
	time.Sleep(50 * time.Millisecond)

	latest := persistence.ReadDiskLatest(rec.ThreadID)
	if latest == nil || latest["status"] != "interrupted" {
		t.Fatalf("expected final status=interrupted on disk after FinalizeActiveTurnsSync, got %#v", latest)
	}
}

func TestReviewEarlyNotificationsDriftedInnerTurnID(t *testing.T) {
	t.Setenv("CODEX_MCP_STATE_DIR", t.TempDir())

	mgr := NewManager(nil)
	client := NewClient(mgr, "default", false)

	// Simulate notifications arriving with innerTurnID BEFORE review/start response returns outerTurnID.
	client.handleNotification("turn/started", map[string]any{
		"threadId": "thr-rev-early",
		"turnId":   "turn-inner-42",
	})
	client.handleNotification("item/completed", map[string]any{
		"threadId": "thr-rev-early",
		"turnId":   "turn-inner-42",
		"item": map[string]any{
			"type":   "exitedReviewMode",
			"review": "LGTM from drifted inner turn",
		},
	})
	client.handleNotification("turn/completed", map[string]any{
		"threadId": "thr-rev-early",
		"turn": map[string]any{
			"id":     "turn-inner-42",
			"status": "completed",
		},
	})

	rec := CreateTurnRecord(TurnParams{
		ThreadID: "thr-rev-early",
		TurnID:   "turn-outer-1",
		Gateway:  "default",
		Tool:     "review",
	}, nil)
	client.RegisterTurn(rec)

	select {
	case <-rec.DoneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("expected early drifted-turnId notifications to replay and complete review turn")
	}
	if rec.GetStatus() != "completed" {
		t.Fatalf("expected completed status, got %q", rec.GetStatus())
	}
	if rec.GetActiveTurnID() != "turn-inner-42" {
		t.Fatalf("expected ActiveTurnID=turn-inner-42, got %q", rec.GetActiveTurnID())
	}
	payload := BuildTurnPayloadObject(rec, TurnPayloadOptions{})
	if payload["answer"] != "LGTM from drifted inner turn" {
		t.Fatalf("expected replayed review text, got %#v", payload["answer"])
	}
	persistence.FlushSessionPersistence(rec.ThreadID)
}

func TestResolveTurnForNotificationUpdatesActiveTurnIDOnDrift(t *testing.T) {
	t.Setenv("CODEX_MCP_STATE_DIR", t.TempDir())

	mgr := NewManager(nil)
	client := NewClient(mgr, "default", false)

	rec := CreateTurnRecord(TurnParams{
		ThreadID: "thr-drift-2",
		TurnID:   "turn-outer-2",
		Gateway:  "default",
		Tool:     "review",
	}, nil)
	client.RegisterTurn(rec)

	// Non-turn/started notification arrives with drifted inner turn ID.
	resolved := client.resolveTurnForNotification("thr-drift-2", "turn-inner-99")
	if resolved != rec {
		t.Fatalf("expected active turn record, got %#v", resolved)
	}
	if got := rec.GetActiveTurnID(); got != "turn-inner-99" {
		t.Fatalf("expected ActiveTurnID to update to turn-inner-99, got %q", got)
	}
	persistence.FlushSessionPersistence(rec.ThreadID)
}

func TestFinalizeTurnArtifactsDoesNotClobberNewerTurn(t *testing.T) {
	t.Setenv("CODEX_MCP_STATE_DIR", t.TempDir())

	mgr := NewManager(nil)
	rec1 := CreateTurnRecord(TurnParams{
		ThreadID: "thr-clobber-1",
		TurnID:   "turn-1",
		Gateway:  "default",
		Tool:     "exec",
	}, nil)
	mgr.RecordLatestTurn(rec1, "default")

	rec2 := CreateTurnRecord(TurnParams{
		ThreadID: "thr-clobber-1",
		TurnID:   "turn-2",
		Gateway:  "default",
		Tool:     "resume",
	}, nil)
	mgr.RecordLatestTurn(rec2, "default")
	persistence.FlushSessionPersistence("thr-clobber-1")

	// Finalizing stale rec1 must NOT overwrite rec2's latest.json or mgr.GetLatestTurn.
	rec1.mu.Lock()
	rec1.Status = "completed"
	rec1.Finalized = true
	rec1.mu.Unlock()
	FinalizeTurnArtifacts(rec1)
	mgr.MarkTurnCompleted(rec1)
	persistence.FlushSessionPersistence("thr-clobber-1")

	if mgr.GetLatestTurn("thr-clobber-1") != rec2 {
		t.Fatalf("expected latest turn to remain rec2")
	}
	latest := persistence.ReadDiskLatest("thr-clobber-1")
	if latest == nil || latest["turn_id"] != "turn-2" || latest["status"] != "inProgress" {
		t.Fatalf("stale rec1 clobbered rec2 latest.json: %#v", latest)
	}
}

func TestCollectGitSummaryBoundedInRealRepo(t *testing.T) {
	dir := t.TempDir()
	cmd := exec.Command("git", "init", dir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Skipf("git init unavailable: %v (%s)", err, out)
	}
	if err := os.WriteFile(filepath.Join(dir, "hello.txt"), []byte("hi\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	summary := CollectGitSummary(dir)
	if summary == nil || summary.TotalChanged != 1 {
		t.Fatalf("unexpected git summary: %#v", summary)
	}
}

func TestWaitingForInputActiveAccountingRedactionAndShutdownCleanup(t *testing.T) {
	t.Setenv("CODEX_MCP_STATE_DIR", t.TempDir())
	const secret = "test-secret-token-987654321"
	t.Setenv("OPENAI_API_KEY", secret)
	config.ClearRuntimeSecrets()

	mgr := NewManager(nil)
	client := NewClient(mgr, "default", false)

	var slotReleased atomic.Int32
	rec := CreateTurnRecord(TurnParams{
		ThreadID:       "thr-wait-close-1",
		TurnID:         "turn-wait-close-1",
		Gateway:        "default",
		Tool:           "exec",
		ApprovalPolicy: "on-request",
	}, func() {
		slotReleased.Add(1)
	})
	client.RegisterTurn(rec)

	rawReq, _ := json.Marshal(map[string]any{
		"id":     "srv-redact-1",
		"method": "item/commandExecution/requestApproval",
		"params": map[string]any{
			"threadId": "thr-wait-close-1",
			"turnId":   "turn-wait-close-1",
			"itemId":   "item-1",
			"command":  "curl -H 'Authorization: Bearer " + secret + "' https://example.com",
			"reason":   "needs " + secret,
		},
	})
	client.handleLine(rawReq)

	if got := rec.GetStatus(); got != "waitingForInput" {
		t.Fatalf("expected status=waitingForInput, got %q", got)
	}
	if !rec.IsActive() {
		t.Fatal("expected waitingForInput turn to report IsActive()=true")
	}
	total, execCount, reviewCount := mgr.CountActiveTurns()
	if total != 1 || execCount != 1 || reviewCount != 0 {
		t.Fatalf("expected CountActiveTurns=(1,1,0), got (%d,%d,%d)", total, execCount, reviewCount)
	}
	if active := mgr.ActiveTurns(); len(active) != 1 || active[0] != rec {
		t.Fatalf("expected ActiveTurns to include waitingForInput turn, got %#v", active)
	}

	payload := BuildTurnPayloadObject(rec, TurnPayloadOptions{})
	if payload["ok"] != true || payload["status"] != "waitingForInput" {
		t.Fatalf("unexpected payload for waitingForInput: %#v", payload)
	}
	payloadJSON, _ := json.Marshal(payload)
	if strings.Contains(string(payloadJSON), secret) {
		t.Fatalf("expected secret to be redacted from pending_requests payload: %s", string(payloadJSON))
	}
	if !strings.Contains(string(payloadJSON), "[REDACTED]") {
		t.Fatalf("expected [REDACTED] marker in pending_requests payload: %s", string(payloadJSON))
	}

	client.Close()

	select {
	case <-rec.DoneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("Client.Close() leaked DoneCh on waitingForInput turn")
	}
	if slotReleased.Load() != 1 {
		t.Fatalf("expected slot release once, got %d", slotReleased.Load())
	}
	if rec.IsActive() {
		t.Fatalf("expected inactive turn after Close, got status=%q", rec.GetStatus())
	}
	rec.mu.Lock()
	remPending := len(rec.PendingRequests)
	rec.mu.Unlock()
	if remPending != 0 {
		t.Fatalf("expected PendingRequests cleared on Close, got %d", remPending)
	}
	total, execCount, reviewCount = mgr.CountActiveTurns()
	if total != 0 || execCount != 0 || reviewCount != 0 || len(mgr.ActiveTurns()) != 0 {
		t.Fatalf("expected 0 active turns after Close, got (%d,%d,%d) list=%d", total, execCount, reviewCount, len(mgr.ActiveTurns()))
	}
	persistence.FlushSessionPersistence(rec.ThreadID)
}

func TestFinalizeActiveTurnsSyncCleansWaitingForInput(t *testing.T) {
	t.Setenv("CODEX_MCP_STATE_DIR", t.TempDir())

	mgr := NewManager(nil)
	client := NewClient(mgr, "default", false)
	rec := CreateTurnRecord(TurnParams{
		ThreadID:       "thr-wait-sync-1",
		TurnID:         "turn-wait-sync-1",
		Gateway:        "default",
		Tool:           "exec",
		ApprovalPolicy: "on-request",
	}, nil)
	client.RegisterTurn(rec)

	rawReq, _ := json.Marshal(map[string]any{
		"id":     "srv-sync-1",
		"method": "item/commandExecution/requestApproval",
		"params": map[string]any{
			"threadId": "thr-wait-sync-1",
			"turnId":   "turn-wait-sync-1",
			"itemId":   "item-sync-1",
			"command":  "echo sync-shutdown",
		},
	})
	client.handleLine(rawReq)

	if rec.GetStatus() != "waitingForInput" {
		t.Fatalf("expected waitingForInput, got %q", rec.GetStatus())
	}
	if total, _, _ := mgr.CountActiveTurns(); total != 1 {
		t.Fatalf("expected 1 active turn before FinalizeActiveTurnsSync, got %d", total)
	}

	mgr.FinalizeActiveTurnsSync("test_waiting_shutdown")

	if got := rec.GetStatus(); got != "interrupted" {
		t.Fatalf("expected interrupted status after FinalizeActiveTurnsSync, got %q", got)
	}
	rec.mu.Lock()
	remPending := len(rec.PendingRequests)
	rec.mu.Unlock()
	if remPending != 0 {
		t.Fatalf("expected PendingRequests cleared on FinalizeActiveTurnsSync, got %d", remPending)
	}
	if total, _, _ := mgr.CountActiveTurns(); total != 0 {
		t.Fatalf("expected 0 active turns after FinalizeActiveTurnsSync, got %d", total)
	}
	latest := persistence.ReadDiskLatest(rec.ThreadID)
	if latest == nil || latest["status"] != "interrupted" {
		t.Fatalf("expected status=interrupted on disk, got %#v", latest)
	}
	if latest["pending_requests"] != nil {
		t.Fatalf("expected no pending_requests on disk after shutdown, got %#v", latest["pending_requests"])
	}
}

func attachPipeStdin(t *testing.T, client *Client) (readLine func() map[string]any, cleanup func()) {
	t.Helper()
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	client.mu.Lock()
	client.stdin = pw
	client.mu.Unlock()

	linesCh := make(chan map[string]any, 32)
	go func() {
		buf := make([]byte, 0, 4096)
		tmp := make([]byte, 1024)
		for {
			n, rerr := pr.Read(tmp)
			if n > 0 {
				buf = append(buf, tmp[:n]...)
				for {
					idx := strings.IndexByte(string(buf), '\n')
					if idx < 0 {
						break
					}
					line := buf[:idx]
					buf = buf[idx+1:]
					var obj map[string]any
					if json.Unmarshal(line, &obj) == nil {
						linesCh <- obj
					}
				}
			}
			if rerr != nil {
				close(linesCh)
				return
			}
		}
	}()

	readLine = func() map[string]any {
		select {
		case obj, ok := <-linesCh:
			if !ok {
				return nil
			}
			return obj
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for JSON-RPC write on client stdin")
			return nil
		}
	}
	cleanup = func() {
		client.mu.Lock()
		client.stdin = nil
		client.mu.Unlock()
		_ = pw.Close()
		_ = pr.Close()
	}
	return readLine, cleanup
}

func TestTurnRecordBroadcastSignalWakeWakesAllWaiters(t *testing.T) {
	t.Setenv("CODEX_MCP_STATE_DIR", t.TempDir())
	rec := CreateTurnRecord(TurnParams{
		ThreadID: "thr-broadcast-1",
		TurnID:   "turn-broadcast-1",
		Gateway:  "default",
		Tool:     "exec",
	}, nil)
	defer persistence.FlushSessionPersistence(rec.ThreadID)

	const numWaiters = 6
	ready := make(chan struct{}, numWaiters)
	woke := make(chan int, numWaiters)

	for i := 0; i < numWaiters; i++ {
		go func(idx int) {
			st, ch := rec.StatusAndWakeCh()
			if st != "inProgress" {
				return
			}
			ready <- struct{}{}
			<-ch
			woke <- idx
		}(i)
	}
	for i := 0; i < numWaiters; i++ {
		<-ready
	}

	rec.SignalWake()

	for i := 0; i < numWaiters; i++ {
		select {
		case <-woke:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d/%d waiters woke on broadcast SignalWake()", i, numWaiters)
		}
	}
}

func TestTerminalCompletionRunsOnDoneBeforeDoneChAndDoesNotSignalWake(t *testing.T) {
	t.Setenv("CODEX_MCP_STATE_DIR", t.TempDir())

	mgr := NewManager(nil)
	client := NewClient(mgr, "default", false)

	var slotReleased atomic.Bool
	rec := CreateTurnRecord(TurnParams{
		ThreadID: "thr-done-order-1",
		TurnID:   "turn-done-order-1",
		Gateway:  "default",
		Tool:     "review",
	}, func() {
		slotReleased.Store(true)
	})
	client.RegisterTurn(rec)

	_, wakeCh := rec.StatusAndWakeCh()

	client.handleNotification("turn/completed", map[string]any{
		"threadId": "thr-done-order-1",
		"turn": map[string]any{
			"id":     "turn-done-order-1",
			"status": "completed",
		},
	})

	<-rec.DoneCh
	if !slotReleased.Load() {
		t.Fatal("expected onDone (slot release) to run BEFORE DoneCh closed")
	}
	select {
	case <-wakeCh:
		t.Fatal("expected terminal completion NOT to close wakeCh prematurely")
	default:
	}
	persistence.FlushSessionPersistence(rec.ThreadID)
}

func TestRespondAndAttachDoNotOverwriteCompletedDiskLatest(t *testing.T) {
	t.Setenv("CODEX_MCP_STATE_DIR", t.TempDir())

	mgr := NewManager(nil)
	client := NewClient(mgr, "default", false)
	readLine, cleanup := attachPipeStdin(t, client)
	defer cleanup()

	rec := CreateTurnRecord(TurnParams{
		ThreadID: "thr-disk-race-1",
		TurnID:   "turn-disk-race-1",
		Gateway:  "default",
		Tool:     "review",
	}, nil)
	client.RegisterTurn(rec)

	rawReq, _ := json.Marshal(map[string]any{
		"id":     "srv-disk-1",
		"method": "item/commandExecution/requestApproval",
		"params": map[string]any{
			"threadId": "thr-disk-race-1",
			"turnId":   "turn-disk-race-1",
			"command":  "echo hi",
		},
	})
	client.handleLine(rawReq)
	persistence.FlushSessionPersistence(rec.ThreadID)

	// Simulate fast completion arriving immediately after RespondToServerRequest writes to stdin
	// by verifying:
	// 1. FinalizeTurnArtifacts + persistNonTerminalSnapshot racing never clobbers completed status.
	// 2. Post-finalization RespondToServerRequest rejects cleanly without mutating rec or disk.
	rec.mu.Lock()
	origReqID := rec.PendingRequests[0].RequestID
	rec.mu.Unlock()

	if _, _, err := client.RespondToServerRequest(rec.ThreadID, origReqID, "accept", nil); err != nil {
		t.Fatalf("RespondToServerRequest failed: %v", err)
	}
	_ = readLine()

	// Complete the turn right away (potentially racing with persistNonTerminalSnapshot).
	client.handleNotification("turn/completed", map[string]any{
		"threadId": rec.ThreadID,
		"turn": map[string]any{
			"id":     rec.TurnID,
			"status": "completed",
		},
	})
	<-rec.DoneCh
	// Even if a stale non-terminal snapshot is queued AFTER finalization, it must be skipped.
	rec.persistNonTerminalSnapshot()
	rec.pushActiveRecentEvent("late event after completion")
	persistence.FlushSessionPersistence(rec.ThreadID)

	latest := persistence.ReadDiskLatest(rec.ThreadID)
	if latest == nil || latest["status"] != "completed" {
		t.Fatalf("expected completed status preserved on disk, got %#v", latest)
	}
	ndjsonPath, _, _ := persistence.StatePathsForSession(rec.ThreadID)
	rawEvents, err := os.ReadFile(ndjsonPath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(rawEvents), "late event after completion") {
		t.Fatalf("expected no events appended after turn_completed, got:\n%s", string(rawEvents))
	}

	// Verify stale rec1 persistNonTerminalSnapshot cannot clobber a newer rec2 on same thread.
	rec2 := CreateTurnRecord(TurnParams{
		ThreadID: rec.ThreadID,
		TurnID:   "turn-disk-race-2",
		Gateway:  "default",
		Tool:     "resume",
	}, nil)
	client.RegisterTurn(rec2)
	rec.persistNonTerminalSnapshot()
	persistence.FlushSessionPersistence(rec.ThreadID)

	latest2 := persistence.ReadDiskLatest(rec.ThreadID)
	if latest2 == nil || latest2["turn_id"] != "turn-disk-race-2" {
		t.Fatalf("expected rec2 latest.json intact, got %#v", latest2)
	}
}

func TestTurnCompletedClearsWaitingForInputDuringFinalizingAndRejectsLateRequests(t *testing.T) {
	t.Setenv("CODEX_MCP_STATE_DIR", t.TempDir())

	mgr := NewManager(nil)
	client := NewClient(mgr, "default", false)
	readLine, cleanup := attachPipeStdin(t, client)
	defer cleanup()

	rec := CreateTurnRecord(TurnParams{
		ThreadID: "thr-fin-clear-1",
		TurnID:   "turn-fin-clear-1",
		Gateway:  "default",
		Tool:     "exec",
		CWD:      t.TempDir(),
	}, nil)
	client.RegisterTurn(rec)

	// Put turn into waitingForInput.
	rawReq, _ := json.Marshal(map[string]any{
		"id":     "srv-fin-1",
		"method": "item/commandExecution/requestApproval",
		"params": map[string]any{
			"threadId": "thr-fin-clear-1",
			"turnId":   "turn-fin-clear-1",
			"command":  "echo fin",
		},
	})
	client.handleLine(rawReq)
	if rec.GetStatus() != "waitingForInput" {
		t.Fatalf("expected waitingForInput, got %q", rec.GetStatus())
	}

	// Simulate Finalizing window directly: attachServerRequestToTurn must reject with -32601,
	// and RespondToServerRequest must fail cleanly without sending a stale response.
	rec.mu.Lock()
	rec.Finalizing = true
	rec.mu.Unlock()

	lateReq, _ := json.Marshal(map[string]any{
		"id":     "srv-fin-late",
		"method": "item/commandExecution/requestApproval",
		"params": map[string]any{
			"threadId": "thr-fin-clear-1",
			"turnId":   "turn-fin-clear-1",
			"command":  "echo late",
		},
	})
	client.handleLine(lateReq)
	errResp := readLine()
	errObj, _ := errResp["error"].(map[string]any)
	if errResp["id"] != "srv-fin-late" || errObj == nil || errObj["code"] != float64(-32601) {
		t.Fatalf("expected immediate -32601 for request during Finalizing, got %#v", errResp)
	}
	if _, _, err := client.RespondToServerRequest(rec.ThreadID, "", "accept", nil); err == nil {
		t.Fatal("expected RespondToServerRequest to fail while rec.Finalizing=true")
	}

	// Reset Finalizing=false and re-attach a pending request, then deliver turn/completed
	// for a non-review turn (needGitSummary=true) and verify waitingForInput + pendingServerReqs
	// are cleared before CollectGitSummary completes.
	rec.mu.Lock()
	rec.Finalizing = false
	rec.PendingRequests = nil
	rec.Status = "inProgress"
	rec.mu.Unlock()

	rawReq2, _ := json.Marshal(map[string]any{
		"id":     "srv-fin-2",
		"method": "item/commandExecution/requestApproval",
		"params": map[string]any{
			"threadId": "thr-fin-clear-1",
			"turnId":   "turn-fin-clear-1",
			"command":  "echo fin2",
		},
	})
	client.handleLine(rawReq2)
	if rec.GetStatus() != "waitingForInput" {
		t.Fatalf("expected waitingForInput before turn/completed, got %q", rec.GetStatus())
	}

	client.handleNotification("turn/completed", map[string]any{
		"threadId": "thr-fin-clear-1",
		"turn": map[string]any{
			"id":     "turn-fin-clear-1",
			"status": "completed",
		},
	})
	// Immediately after handleNotification returns (even while CollectGitSummary goroutine runs),
	// status must no longer be waitingForInput and pendingServerReqs must be empty.
	if st := rec.GetStatus(); st == "waitingForInput" {
		t.Fatalf("expected turn/completed to clear waitingForInput immediately, got %q", st)
	}
	client.mu.Lock()
	pendingCount := len(client.pendingServerReqs)
	client.mu.Unlock()
	if pendingCount != 0 {
		t.Fatalf("expected pendingServerReqs cleared immediately on turn/completed, got %d", pendingCount)
	}
	<-rec.DoneCh
	persistence.FlushSessionPersistence(rec.ThreadID)

	// Path B: RegisterTurn with early turn/completed + early server request while another RPC is in-flight
	// must reject earlyReq with -32601 and NOT re-buffer it into earlyServerReqsByThread.
	client.mu.Lock()
	client.pending[999] = &rpcWaiter{ch: make(chan rpcResult, 1)}
	client.mu.Unlock()
	defer func() {
		client.mu.Lock()
		delete(client.pending, 999)
		client.mu.Unlock()
	}()

	client.handleNotification("turn/completed", map[string]any{
		"threadId": "thr-early-dead",
		"turn": map[string]any{
			"id":     "turn-early-dead",
			"status": "completed",
		},
	})
	earlyDeadReq, _ := json.Marshal(map[string]any{
		"id":     "srv-early-dead",
		"method": "item/commandExecution/requestApproval",
		"params": map[string]any{
			"threadId": "thr-early-dead",
			"turnId":   "turn-early-dead",
			"command":  "echo early-dead",
		},
	})
	client.handleLine(earlyDeadReq)

	recDead := CreateTurnRecord(TurnParams{
		ThreadID: "thr-early-dead",
		TurnID:   "turn-early-dead",
		Gateway:  "default",
		Tool:     "review",
	}, nil)
	client.RegisterTurn(recDead)
	<-recDead.DoneCh

	deadResp := readLine()
	deadErr, _ := deadResp["error"].(map[string]any)
	if deadResp["id"] != "srv-early-dead" || deadErr == nil || deadErr["code"] != float64(-32601) {
		t.Fatalf("expected -32601 for dead early server req, got %#v", deadResp)
	}
	client.mu.Lock()
	rebuffered := len(client.earlyServerReqsByThread["thr-early-dead"])
	client.mu.Unlock()
	if rebuffered != 0 {
		t.Fatalf("expected 0 re-buffered earlyServerReqs, got %d", rebuffered)
	}
	persistence.FlushSessionPersistence(recDead.ThreadID)
}

func TestServerRequestResolvedClearsWaitingForInput(t *testing.T) {
	t.Setenv("CODEX_MCP_STATE_DIR", t.TempDir())

	mgr := NewManager(nil)
	client := NewClient(mgr, "default", false)

	rec := CreateTurnRecord(TurnParams{
		ThreadID: "thr-resolved-1",
		TurnID:   "turn-resolved-1",
		Gateway:  "default",
		Tool:     "exec",
	}, nil)
	client.RegisterTurn(rec)
	defer persistence.FlushSessionPersistence(rec.ThreadID)

	// Test both string request ID and numeric request ID.
	cases := []struct {
		name      string
		reqID     any
		resolveID any
	}{
		{"string_id", "srv-auto-1", "srv-auto-1"},
		{"numeric_id", 42, float64(42)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rawReq, _ := json.Marshal(map[string]any{
				"id":     tc.reqID,
				"method": "item/tool/requestUserInput",
				"params": map[string]any{
					"threadId": "thr-resolved-1",
					"turnId":   "turn-resolved-1",
					"questions": []map[string]any{
						{"id": "q1", "question": "Proceed?"},
					},
				},
			})
			client.handleLine(rawReq)

			st, wakeCh := rec.StatusAndWakeCh()
			if st != "waitingForInput" {
				t.Fatalf("expected waitingForInput, got %q", st)
			}

			rawNotif, _ := json.Marshal(map[string]any{
				"method": "serverRequest/resolved",
				"params": map[string]any{
					"threadId":  "thr-resolved-1",
					"requestId": tc.resolveID,
				},
			})
			client.handleLine(rawNotif)

			select {
			case <-wakeCh:
			case <-time.After(time.Second):
				t.Fatal("expected SignalWake() on serverRequest/resolved")
			}
			if got := rec.GetStatus(); got != "inProgress" {
				t.Fatalf("expected status back to inProgress after serverRequest/resolved, got %q", got)
			}
			rec.mu.Lock()
			pendingLen := len(rec.PendingRequests)
			rec.mu.Unlock()
			if pendingLen != 0 {
				t.Fatalf("expected 0 PendingRequests, got %d", pendingLen)
			}
			client.mu.Lock()
			clientPendingLen := len(client.pendingServerReqs)
			client.mu.Unlock()
			if clientPendingLen != 0 {
				t.Fatalf("expected 0 client.pendingServerReqs, got %d", clientPendingLen)
			}

			// Duplicate serverRequest/resolved must be a harmless no-op.
			client.handleLine(rawNotif)
			if got := rec.GetStatus(); got != "inProgress" {
				t.Fatalf("expected status to remain inProgress, got %q", got)
			}
		})
	}
}

func TestRespondToServerRequestLegacyReviewDecisionMapping(t *testing.T) {
	t.Setenv("CODEX_MCP_STATE_DIR", t.TempDir())

	mgr := NewManager(nil)
	client := NewClient(mgr, "default", false)
	readLine, cleanup := attachPipeStdin(t, client)
	defer cleanup()

	rec := CreateTurnRecord(TurnParams{
		ThreadID: "thr-legacy-map-1",
		TurnID:   "turn-legacy-map-1",
		Gateway:  "default",
		Tool:     "exec",
	}, nil)
	client.RegisterTurn(rec)
	defer persistence.FlushSessionPersistence(rec.ThreadID)

	tests := []struct {
		method      string
		decision    string
		wantJSON    string
	}{
		{"execCommandApproval", "accept", `"approved"`},
		{"execCommandApproval", "acceptForSession", `"approved_for_session"`},
		{"execCommandApproval", "decline", `{"denied":{"rejection":"declined"}}`},
		{"execCommandApproval", "cancel", `"abort"`},
		{"applyPatchApproval", "accept", `"approved"`},
		{"applyPatchApproval", "acceptForSession", `"approved_for_session"`},
		{"applyPatchApproval", "decline", `{"denied":{"rejection":"declined"}}`},
		{"applyPatchApproval", "cancel", `"abort"`},
		{"item/commandExecution/requestApproval", "accept", `"accept"`},
		{"item/commandExecution/requestApproval", "acceptForSession", `"acceptForSession"`},
		{"item/commandExecution/requestApproval", "decline", `"decline"`},
		{"item/commandExecution/requestApproval", "cancel", `"cancel"`},
		{"item/fileChange/requestApproval", "decline", `"decline"`},
	}

	for i, tc := range tests {
		idStr := "srv-map-" + string(rune('a'+i))
		rawReq, _ := json.Marshal(map[string]any{
			"id":     idStr,
			"method": tc.method,
			"params": map[string]any{
				"threadId": "thr-legacy-map-1",
				"turnId":   "turn-legacy-map-1",
				"command":  "echo test",
			},
		})
		client.handleLine(rawReq)

		if _, _, err := client.RespondToServerRequest("thr-legacy-map-1", "", tc.decision, nil); err != nil {
			t.Fatalf("%s/%s: RespondToServerRequest failed: %v", tc.method, tc.decision, err)
		}
		resp := readLine()
		resObj, _ := resp["result"].(map[string]any)
		if resObj == nil {
			t.Fatalf("%s/%s: missing result in response %#v", tc.method, tc.decision, resp)
		}
		gotDecisionJSON, _ := json.Marshal(resObj["decision"])
		if string(gotDecisionJSON) != tc.wantJSON {
			t.Fatalf("%s/%s: expected decision=%s, got %s", tc.method, tc.decision, tc.wantJSON, string(gotDecisionJSON))
		}
	}
}

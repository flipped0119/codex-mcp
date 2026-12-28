package appserver

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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

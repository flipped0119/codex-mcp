package mcp

import (
	"fmt"
	"path/filepath"
	"sync"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"

	"github.com/flipped0119/codex-mcp/internal/config"
	"github.com/flipped0119/codex-mcp/internal/persistence"
)

const roundGuardCacheSize = 256

// RoundLimits describes the active server-side round-limit guardrails.
type RoundLimits struct {
	MaxReviewPerCWD   int `json:"max_review_per_cwd"`
	MaxExecPerCWD     int `json:"max_exec_per_cwd"`
	MaxTurnsPerThread int `json:"max_turns_per_thread"`
	WindowSec         int `json:"window_sec"`
}

// RoundBudget reports round-budget consumption attached to exec/resume/review responses.
type RoundBudget struct {
	Scope     string `json:"scope"`
	Used      int    `json:"used"`
	Limit     int    `json:"limit"`
	Remaining int    `json:"remaining"`
	WindowSec int    `json:"window_sec,omitempty"`
	Forced    bool   `json:"forced,omitempty"`
}

type roundStamp struct {
	id uint64
	at time.Time
}

// RoundGuard enforces bounded rolling-window per-cwd round budgets and per-thread
// turn budgets so runaway review-fix or resume loops hard-stop even across client
// context compaction or worker restarts.
type RoundGuard struct {
	mu            sync.Mutex
	nextID        uint64
	reviewByCWD   *lru.Cache[string, []roundStamp]
	execByCWD     *lru.Cache[string, []roundStamp]
	turnsByThread *lru.Cache[string, int]
	nowFn         func() time.Time
}

// NewRoundGuard creates an LRU-bounded RoundGuard.
func NewRoundGuard() *RoundGuard {
	revCache, _ := lru.New[string, []roundStamp](roundGuardCacheSize)
	execCache, _ := lru.New[string, []roundStamp](roundGuardCacheSize)
	threadCache, _ := lru.New[string, int](roundGuardCacheSize * 2)
	return &RoundGuard{
		reviewByCWD:   revCache,
		execByCWD:     execCache,
		turnsByThread: threadCache,
		nowFn:         time.Now,
	}
}

// Limits returns the current configured round limits.
func (g *RoundGuard) Limits() RoundLimits {
	return RoundLimits{
		MaxReviewPerCWD:   config.GetMaxReviewRoundsPerCWD(),
		MaxExecPerCWD:     config.GetMaxExecRoundsPerCWD(),
		MaxTurnsPerThread: config.GetMaxTurnsPerThread(),
		WindowSec:         int(config.GetRoundWindow().Seconds()),
	}
}

func canonicalRoundCWD(cwd string) string {
	clean := filepath.Clean(cwd)
	if resolved, err := filepath.EvalSymlinks(clean); err == nil && resolved != "" {
		return resolved
	}
	return clean
}

func pruneStamps(stamps []roundStamp, cutoff time.Time) []roundStamp {
	out := stamps[:0]
	for _, s := range stamps {
		if !s.at.Before(cutoff) {
			out = append(out, s)
		}
	}
	return out
}

func removeStampByID(stamps []roundStamp, id uint64) []roundStamp {
	for i, s := range stamps {
		if s.id == id {
			return append(stamps[:i], stamps[i+1:]...)
		}
	}
	return stamps
}

// ReserveReview atomically checks and reserves one codex_review round for cwd.
// Callers must invoke commit() once the turn starts, or defer rollback() to undo
// the reservation if slot acquisition / pre-check / RPC fails.
func (g *RoundGuard) ReserveReview(cwd string, force bool) (*RoundBudget, func(), error) {
	limit := config.GetMaxReviewRoundsPerCWD()
	if limit <= 0 {
		return nil, func() {}, nil
	}
	window := config.GetRoundWindow()
	windowSec := int(window.Seconds())
	windowMin := max(1, windowSec/60)
	key := canonicalRoundCWD(cwd)

	g.mu.Lock()
	defer g.mu.Unlock()

	now := g.nowFn()
	cutoff := now.Add(-window)
	stamps, _ := g.reviewByCWD.Get(key)
	stamps = pruneStamps(stamps, cutoff)

	if !force && len(stamps) >= limit {
		g.reviewByCWD.Add(key, stamps)
		return nil, func() {}, fmt.Errorf(
			"Review round limit reached for cwd %q (%d/%d in the last %dm). Stop the review-fix loop, summarize any remaining non-blocking items for the user, and only pass force=true if the user explicitly requested another round.",
			cwd, len(stamps), limit, windowMin,
		)
	}

	g.nextID++
	stampID := g.nextID
	stamps = append(stamps, roundStamp{id: stampID, at: now})
	g.reviewByCWD.Add(key, stamps)

	used := len(stamps)
	remaining := limit - used
	if remaining < 0 {
		remaining = 0
	}
	budget := &RoundBudget{
		Scope:     "review_cwd",
		Used:      used,
		Limit:     limit,
		Remaining: remaining,
		WindowSec: windowSec,
		Forced:    force && used > limit,
	}

	var rolledBack bool
	rollback := func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if rolledBack {
			return
		}
		rolledBack = true
		cur, ok := g.reviewByCWD.Get(key)
		if !ok {
			return
		}
		cur = removeStampByID(cur, stampID)
		if len(cur) == 0 {
			g.reviewByCWD.Remove(key)
		} else {
			g.reviewByCWD.Add(key, cur)
		}
	}
	return budget, rollback, nil
}

// ReserveExec atomically checks and reserves one codex_exec round for cwd.
func (g *RoundGuard) ReserveExec(cwd string, force bool) (*RoundBudget, func(), error) {
	limit := config.GetMaxExecRoundsPerCWD()
	if limit <= 0 {
		return nil, func() {}, nil
	}
	window := config.GetRoundWindow()
	windowSec := int(window.Seconds())
	windowMin := max(1, windowSec/60)
	key := canonicalRoundCWD(cwd)

	g.mu.Lock()
	defer g.mu.Unlock()

	now := g.nowFn()
	cutoff := now.Add(-window)
	stamps, _ := g.execByCWD.Get(key)
	stamps = pruneStamps(stamps, cutoff)

	if !force && len(stamps) >= limit {
		g.execByCWD.Add(key, stamps)
		return nil, func() {}, fmt.Errorf(
			"Exec round limit reached for cwd %q (%d/%d in the last %dm). Converge and report current status to the user, or pass force=true only if the user explicitly requested another round.",
			cwd, len(stamps), limit, windowMin,
		)
	}

	g.nextID++
	stampID := g.nextID
	stamps = append(stamps, roundStamp{id: stampID, at: now})
	g.execByCWD.Add(key, stamps)

	used := len(stamps)
	remaining := limit - used
	if remaining < 0 {
		remaining = 0
	}
	budget := &RoundBudget{
		Scope:     "exec_cwd",
		Used:      used,
		Limit:     limit,
		Remaining: remaining,
		WindowSec: windowSec,
		Forced:    force && used > limit,
	}

	var rolledBack bool
	rollback := func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if rolledBack {
			return
		}
		rolledBack = true
		cur, ok := g.execByCWD.Get(key)
		if !ok {
			return
		}
		cur = removeStampByID(cur, stampID)
		if len(cur) == 0 {
			g.execByCWD.Remove(key)
		} else {
			g.execByCWD.Add(key, cur)
		}
	}
	return budget, rollback, nil
}

// RecordThreadInitialTurn seeds a newly created thread with 1 turn.
func (g *RoundGuard) RecordThreadInitialTurn(threadID string) {
	if threadID == "" {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if cur, ok := g.turnsByThread.Get(threadID); !ok || cur < 1 {
		g.turnsByThread.Add(threadID, 1)
	}
}

// ReserveResume atomically checks and reserves one additional turn on threadID.
// If threadID is not yet in memory (e.g. after daemon restart), it hydrates the
// prior turn count from persisted NDJSON/latest files on disk.
func (g *RoundGuard) ReserveResume(threadID string, force bool) (*RoundBudget, func(), error) {
	limit := config.GetMaxTurnsPerThread()
	if limit <= 0 || threadID == "" {
		return nil, func() {}, nil
	}

	g.mu.Lock()
	cur, ok := g.turnsByThread.Get(threadID)
	g.mu.Unlock()

	if !ok {
		diskCount := persistence.CountDiskTurnStarts(threadID)
		if diskCount < 1 {
			diskCount = 1
		}
		g.mu.Lock()
		if existing, exists := g.turnsByThread.Get(threadID); exists {
			cur = existing
		} else {
			cur = diskCount
			g.turnsByThread.Add(threadID, cur)
		}
		g.mu.Unlock()
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	cur, _ = g.turnsByThread.Get(threadID)
	if !force && cur >= limit {
		return nil, func() {}, fmt.Errorf(
			"Turn limit reached for thread %s (%d/%d turns). Summarize progress and hand back to the user, or pass force=true only if the user explicitly authorized continuing this thread.",
			threadID, cur, limit,
		)
	}

	next := cur + 1
	g.turnsByThread.Add(threadID, next)
	remaining := limit - next
	if remaining < 0 {
		remaining = 0
	}
	budget := &RoundBudget{
		Scope:     "thread_turns",
		Used:      next,
		Limit:     limit,
		Remaining: remaining,
		Forced:    force && next > limit,
	}

	var rolledBack bool
	rollback := func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if rolledBack {
			return
		}
		rolledBack = true
		if nowCount, exists := g.turnsByThread.Get(threadID); exists && nowCount > 0 {
			g.turnsByThread.Add(threadID, nowCount-1)
		}
	}
	return budget, rollback, nil
}

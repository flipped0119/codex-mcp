package mcp

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/semaphore"

	"github.com/flipped0119/codex-mcp/internal/config"
)

// ConcurrencyStats describes live concurrency slot usage.
type ConcurrencyStats struct {
	ActiveTotal    int `json:"active_total"`
	ActiveExec     int `json:"active_exec"`
	ActiveReview   int `json:"active_review"`
	MaxConcurrent  int `json:"max_concurrent"`
	ReviewReserved int `json:"review_reserved"`
	Queued         int `json:"queued"`
}

// SlotLimiter enforces bounded concurrent Codex turns with reserved review fast-lane
// slots and FIFO context-cancellable queue waits via golang.org/x/sync/semaphore.
//
// Lock ordering invariant: non-review calls always acquire execSem BEFORE totalSem
// (and release execSem if totalSem acquisition fails), preventing any deadlock.
type SlotLimiter struct {
	mu             sync.Mutex
	maxConcurrent  int
	reviewReserved int
	totalSem       *semaphore.Weighted
	execSem        *semaphore.Weighted

	activeExec   atomic.Int64
	activeReview atomic.Int64
	queued       atomic.Int64
}

// NewSlotLimiter creates a new semaphore-backed concurrency limiter.
func NewSlotLimiter() *SlotLimiter {
	l := &SlotLimiter{}
	l.mu.Lock()
	l.ensureSemaphoresLocked()
	l.mu.Unlock()
	return l
}

func (l *SlotLimiter) ensureSemaphoresLocked() (totalSem, execSem *semaphore.Weighted, maxC, revR int) {
	maxC = config.GetMaxConcurrentTurns()
	revR = config.GetReviewReservedSlots()
	idle := l.activeExec.Load() == 0 && l.activeReview.Load() == 0 && l.queued.Load() == 0
	if l.totalSem == nil || (idle && (maxC != l.maxConcurrent || revR != l.reviewReserved)) {
		l.maxConcurrent = maxC
		l.reviewReserved = revR
		l.totalSem = semaphore.NewWeighted(int64(maxC))
		execLimit := maxC - revR
		if execLimit < 1 {
			execLimit = 1
		}
		l.execSem = semaphore.NewWeighted(int64(execLimit))
	}
	return l.totalSem, l.execSem, l.maxConcurrent, l.reviewReserved
}

// Stats returns a live snapshot of concurrency slot usage and queue depth.
func (l *SlotLimiter) Stats() ConcurrencyStats {
	l.mu.Lock()
	_, _, maxC, revR := l.ensureSemaphoresLocked()
	l.mu.Unlock()

	execActive := int(l.activeExec.Load())
	revActive := int(l.activeReview.Load())
	return ConcurrencyStats{
		ActiveTotal:    execActive + revActive,
		ActiveExec:     execActive,
		ActiveReview:   revActive,
		MaxConcurrent:  maxC,
		ReviewReserved: revR,
		Queued:         int(l.queued.Load()),
	}
}

// Acquire acquires a concurrency slot for a review or exec/resume turn, optionally waiting
// up to queueWaitSec seconds in FIFO order while respecting ctx cancellation.
// The returned release function is idempotent and MUST be called once the turn ends.
func (l *SlotLimiter) Acquire(ctx context.Context, isReview bool, queueWaitSec int) (func(), error) {
	l.mu.Lock()
	totalSem, execSem, maxC, revR := l.ensureSemaphoresLocked()
	l.mu.Unlock()

	makeReleaser := func(hasExec bool) func() {
		var once sync.Once
		return func() {
			once.Do(func() {
				totalSem.Release(1)
				if isReview {
					l.activeReview.Add(-1)
				} else {
					if hasExec {
						execSem.Release(1)
					}
					l.activeExec.Add(-1)
				}
			})
		}
	}

	// Fast non-blocking path first.
	if isReview {
		if totalSem.TryAcquire(1) {
			l.activeReview.Add(1)
			return makeReleaser(false), nil
		}
		if queueWaitSec <= 0 {
			return nil, formatConcurrencyError(true, int(l.activeExec.Load()+l.activeReview.Load()), maxC, revR)
		}
		l.queued.Add(1)
		defer l.queued.Add(-1)

		waitCtx, cancel := context.WithTimeout(ctx, time.Duration(queueWaitSec)*time.Second)
		defer cancel()
		if err := totalSem.Acquire(waitCtx, 1); err != nil {
			if ctx.Err() != nil {
				return nil, fmt.Errorf("request cancelled while waiting for Codex concurrency slot: %w", ctx.Err())
			}
			return nil, formatConcurrencyError(true, int(l.activeExec.Load()+l.activeReview.Load()), maxC, revR)
		}
		l.activeReview.Add(1)
		return makeReleaser(false), nil
	}

	// Non-review path: always acquire execSem -> totalSem.
	hasExec := execSem.TryAcquire(1)
	if hasExec {
		if totalSem.TryAcquire(1) {
			l.activeExec.Add(1)
			return makeReleaser(true), nil
		}
		if queueWaitSec <= 0 {
			execSem.Release(1)
			return nil, formatConcurrencyError(false, int(l.activeExec.Load()+l.activeReview.Load()), maxC, revR)
		}
	} else if queueWaitSec <= 0 {
		return nil, formatConcurrencyError(false, int(l.activeExec.Load()+l.activeReview.Load()), maxC, revR)
	}

	l.queued.Add(1)
	defer l.queued.Add(-1)

	waitCtx, cancel := context.WithTimeout(ctx, time.Duration(queueWaitSec)*time.Second)
	defer cancel()

	if !hasExec {
		if err := execSem.Acquire(waitCtx, 1); err != nil {
			if ctx.Err() != nil {
				return nil, fmt.Errorf("request cancelled while waiting for Codex concurrency slot: %w", ctx.Err())
			}
			return nil, formatConcurrencyError(false, int(l.activeExec.Load()+l.activeReview.Load()), maxC, revR)
		}
		hasExec = true
	}

	if err := totalSem.Acquire(waitCtx, 1); err != nil {
		execSem.Release(1)
		if ctx.Err() != nil {
			return nil, fmt.Errorf("request cancelled while waiting for Codex concurrency slot: %w", ctx.Err())
		}
		return nil, formatConcurrencyError(false, int(l.activeExec.Load()+l.activeReview.Load()), maxC, revR)
	}

	l.activeExec.Add(1)
	return makeReleaser(true), nil
}

func formatConcurrencyError(isReview bool, activeTotal, maxSlots, reserved int) error {
	if !isReview && reserved > 0 && maxSlots > reserved {
		return fmt.Errorf("Too many concurrent Codex turns (%d/%d total, %d reserved for review fast-lane); wait for one to finish or interrupt an active turn via codex_control", activeTotal, maxSlots, reserved)
	}
	return fmt.Errorf("Too many concurrent Codex turns (%d/%d); wait for one to finish or interrupt an active turn via codex_control", activeTotal, maxSlots)
}

// Package appserver manages persistent warm `codex app-server` JSON-RPC 2.0
// child processes, turn lifecycle tracking, liveness observability, git diff
// summaries, and synchronous shutdown flushing.
package appserver

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	lru "github.com/hashicorp/golang-lru/v2"

	"github.com/flipped0119/codex-mcp/internal/catalog"
	"github.com/flipped0119/codex-mcp/internal/config"
	"github.com/flipped0119/codex-mcp/internal/persistence"
	"github.com/flipped0119/codex-mcp/internal/relay"
)

const (
	maxLoadedThreads      = 200
	earlyNotifTTL         = 10 * time.Second
	maxEarlyNotifKeys     = 50
	maxEarlyNotifsPerKey  = 200
	defaultInitTimeout    = 20 * time.Second
	defaultRequestTimeout = 30 * time.Second
)

// CommandEntry records a completed shell command executed by Codex.
type CommandEntry struct {
	Command  string `json:"command"`
	ExitCode *int   `json:"exit_code"`
	Status   string `json:"status,omitempty"`
}

// FileChangeEntry records a file modification reported by Codex.
type FileChangeEntry struct {
	Path string `json:"path"`
	Kind string `json:"kind"`
}

// RecentEvent is a bounded timeline entry for poll/status summaries.
type RecentEvent struct {
	Seq   int    `json:"seq"`
	At    string `json:"at"`
	Event string `json:"event"`
}

// GitSummary summarizes working tree changes collected after non-review turns.
type GitSummary struct {
	ChangedFiles   []string `json:"changed_files"`
	UntrackedFiles []string `json:"untracked_files"`
	TotalChanged   int      `json:"total_changed"`
	DiffStat       *string  `json:"diff_stat"`
}

// PendingServerRequest represents a redacted server-initiated approval or user-input request.
type PendingServerRequest struct {
	RequestID string `json:"request_id"`
	Kind      string `json:"kind"`
	Method    string `json:"method"`
	ItemID    string `json:"item_id,omitempty"`
	Command   string `json:"command,omitempty"`
	CWD       string `json:"cwd,omitempty"`
	Reason    string `json:"reason,omitempty"`
	GrantRoot string `json:"grant_root,omitempty"`
	Questions any    `json:"questions,omitempty"`
	CreatedAt string `json:"created_at,omitempty"`
}

// IsActiveStatus reports whether status represents an active (non-terminal) turn.
func IsActiveStatus(status string) bool {
	return status == "inProgress" || status == "waitingForInput"
}

type pendingCompletion struct {
	status      string
	completedAt time.Time
	durationMs  int64
}

// TurnRecord holds all live and terminal state for a single Codex turn.
type TurnRecord struct {
	mu sync.Mutex

	ThreadID         string
	ParentSessionID  string
	TurnID           string
	ActiveTurnID     string
	Gateway          string
	Tool             string
	Sandbox          string
	ApprovalPolicy   string
	DisableNestedMCP bool
	OwnerPID         int
	AppServerPID     int
	Model            string
	ReasoningEffort  string
	CWD              string

	Status         string
	CreatedAt      string
	LastUpdatedAt  string
	StartedAt      time.Time
	LastActivityAt time.Time
	CompletedAt    *time.Time
	DurationMs     *int64

	Phase            string
	ActiveCmd        string
	LastAgentMessage string
	DeltaBuffer      string
	ReviewText       string
	AnswerChars      int

	Commands           []CommandEntry
	TotalCommandCount  int
	FailedCommandCount int
	FailedCommands     []CommandEntry
	LastCommand        string
	FileChanges        []FileChangeEntry
	GitSummary         *GitSummary
	RecentEvents       []RecentEvent
	TotalEventCount    int
	Usage              any
	CompactedCount     int
	Errors             []string
	PendingRequests    []*PendingServerRequest

	ProgressToken   any
	ProgressSeq     int
	EmitProgress    func(token any, progress int, msg string)
	WebhookURL      string
	WebhookDelivery *persistence.WebhookDelivery
	EventFile       string
	ResultFile      string
	TaskID          string
	OnTaskUpdated   func(rec *TurnRecord, iso string)

	Finalizing        bool
	Finalized         bool
	PendingCompletion *pendingCompletion
	DiskLatestFlushed bool

	wakeCh   chan struct{}
	DoneCh   chan struct{}
	doneOnce sync.Once
	onDone   func()
	mgr      *Manager
}

// TurnParams configures a newly created TurnRecord.
type TurnParams struct {
	ThreadID         string
	ParentSessionID  string
	TurnID           string
	Gateway          string
	Tool             string
	Sandbox          string
	ApprovalPolicy   string
	DisableNestedMCP bool
	AppServerPID     int
	Model            string
	ReasoningEffort  string
	CWD              string
	ProgressToken    any
	EmitProgress     func(token any, progress int, msg string)
	WebhookURL       string
	OnTaskUpdated    func(rec *TurnRecord, iso string)
}

// TurnPayloadOptions controls serialization verbosity and flags.
type TurnPayloadOptions struct {
	IsBackgroundStart bool
	IsPoll            bool
	TimedOut          bool
	DetachedOnTimeout bool
	PollCancelled     bool
	Verbose           bool
	SinceCursor       *int
}

// GetClientKey builds the unique client map key for (gateway, disableNestedMcp).
func GetClientKey(gateway string, disableNestedMCP bool) string {
	if disableNestedMCP {
		return gateway + ":nomcp"
	}
	return gateway + ":default"
}

// NormalizeFileChangeKind extracts a clean change kind string whether the upstream
// JSON payload supplied a string or an object ({type, kind, action}).
func NormalizeFileChangeKind(raw any) string {
	switch v := raw.(type) {
	case string:
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	case map[string]any:
		for _, k := range []string{"type", "kind", "action"} {
			if s, ok := v[k].(string); ok && strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
		}
	}
	return "modified"
}

func killProcessGroup(pid int, sig syscall.Signal) {
	if pid <= 0 {
		return
	}
	if err := syscall.Kill(-pid, sig); err != nil {
		_ = syscall.Kill(pid, sig)
	}
}

// CollectGitSummary runs bounded non-shell `git status --porcelain` and `git diff --shortstat`
// in cwd with GIT_OPTIONAL_LOCKS=0 and a 1.5s timeout.
func CollectGitSummary(cwd string) *GitSummary {
	if strings.TrimSpace(cwd) == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()

	runGit := func(args ...string) (string, error) {
		cmd := exec.CommandContext(ctx, "git", args...)
		cmd.Dir = cwd
		cmd.Env = append(os.Environ(), "GIT_OPTIONAL_LOCKS=0")
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		cmd.Cancel = func() error {
			if cmd.Process != nil {
				killProcessGroup(cmd.Process.Pid, syscall.SIGKILL)
			}
			return nil
		}
		cmd.WaitDelay = 500 * time.Millisecond
		var out bytes.Buffer
		cmd.Stdout = &out
		if err := cmd.Run(); err != nil {
			return "", err
		}
		return out.String(), nil
	}

	statusOut, err := runGit("status", "--porcelain")
	if err != nil {
		return nil
	}
	diffOut, _ := runGit("diff", "--shortstat")

	changed := make([]string, 0)
	untracked := make([]string, 0)
	for _, line := range strings.Split(statusOut, "\n") {
		line = strings.TrimRight(line, "\r")
		if len(line) < 4 {
			continue
		}
		code := line[:2]
		filePath := strings.TrimSpace(line[3:])
		if filePath == "" {
			continue
		}
		if code == "??" {
			untracked = append(untracked, filePath)
		} else {
			changed = append(changed, filePath)
		}
	}
	total := len(changed) + len(untracked)
	if len(changed) > 50 {
		changed = changed[:50]
	}
	if len(untracked) > 50 {
		untracked = untracked[:50]
	}
	var diffStat *string
	if trimmed := strings.TrimSpace(diffOut); trimmed != "" {
		diffStat = &trimmed
	}
	return &GitSummary{
		ChangedFiles:   changed,
		UntrackedFiles: untracked,
		TotalChanged:   total,
		DiffStat:       diffStat,
	}
}

// ─── TurnRecord Methods ─────────────────────────────────────────────────────

// CreateTurnRecord initializes a new TurnRecord and persists its start artifacts.
func CreateTurnRecord(p TurnParams, onDone func()) *TurnRecord {
	now := time.Now()
	nowISO := now.UTC().Format(time.RFC3339Nano)
	ndjsonPath, latestPath, _ := persistence.StatePathsForSession(p.ThreadID)
	tool := p.Tool
	if tool == "" {
		tool = "exec"
	}
	rec := &TurnRecord{
		ThreadID:         p.ThreadID,
		ParentSessionID:  p.ParentSessionID,
		TurnID:           p.TurnID,
		ActiveTurnID:     p.TurnID,
		Gateway:          p.Gateway,
		Tool:             tool,
		Sandbox:          p.Sandbox,
		ApprovalPolicy:   p.ApprovalPolicy,
		DisableNestedMCP: p.DisableNestedMCP,
		OwnerPID:         os.Getpid(),
		AppServerPID:     p.AppServerPID,
		Model:            p.Model,
		ReasoningEffort:  p.ReasoningEffort,
		CWD:              p.CWD,
		Status:           "inProgress",
		CreatedAt:        nowISO,
		LastUpdatedAt:    nowISO,
		StartedAt:        now,
		LastActivityAt:   now,
		Phase:            "starting",
		ProgressToken:    p.ProgressToken,
		EmitProgress:     p.EmitProgress,
		WebhookURL:       p.WebhookURL,
		EventFile:        ndjsonPath,
		ResultFile:       latestPath,
		OnTaskUpdated:    p.OnTaskUpdated,
		wakeCh:           make(chan struct{}),
		DoneCh:           make(chan struct{}),
		onDone:           onDone,
	}

	startEvent := map[string]any{
		"type":             "turn_started",
		"turn_id":          p.TurnID,
		"tool":             tool,
		"gateway":          p.Gateway,
		"sandbox":          p.Sandbox,
		"owner_pid":        rec.OwnerPID,
		"app_server_pid":   rec.AppServerPID,
		"model":            p.Model,
		"reasoning_effort": p.ReasoningEffort,
		"cwd":              p.CWD,
	}
	if p.ParentSessionID != "" {
		startEvent["parent_session_id"] = p.ParentSessionID
	}
	if p.ApprovalPolicy != "" {
		startEvent["approval_policy"] = p.ApprovalPolicy
	}
	persistence.AppendDiskEvent(p.ThreadID, startEvent)
	persistence.WriteDiskLatest(p.ThreadID, BuildTurnPayloadObject(rec, TurnPayloadOptions{
		IsBackgroundStart: true,
		Verbose:           true,
	}))
	return rec
}

func (r *TurnRecord) closeDone() {
	r.doneOnce.Do(func() {
		if r.onDone != nil {
			r.onDone()
		}
		close(r.DoneCh)
	})
}

// GetStatus returns the current status safely.
func (r *TurnRecord) GetStatus() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.Status
}

// IsActive reports whether the turn is currently active (inProgress or waitingForInput).
func (r *TurnRecord) IsActive() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return IsActiveStatus(r.Status)
}

// StatusAndWakeCh atomically reads the current status and the broadcast wake channel
// that will be closed on the next SignalWake().
func (r *TurnRecord) StatusAndWakeCh() (string, <-chan struct{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.wakeCh == nil {
		r.wakeCh = make(chan struct{})
	}
	return r.Status, r.wakeCh
}

// SignalWake broadcasts a non-terminal state transition (e.g. entering or leaving
// waitingForInput) to all concurrent pollers and sync waiters.
func (r *TurnRecord) SignalWake() {
	if r == nil {
		return
	}
	r.mu.Lock()
	if r.wakeCh != nil {
		close(r.wakeCh)
	}
	r.wakeCh = make(chan struct{})
	r.mu.Unlock()
}

// IsFinalizing reports whether the turn is currently running post-completion finalization (e.g. git summary).
func (r *TurnRecord) IsFinalizing() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.Finalizing
}

// GetActiveTurnID returns the most recent active turn ID for steer/interrupt.
func (r *TurnRecord) GetActiveTurnID() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ActiveTurnID != "" {
		return r.ActiveTurnID
	}
	return r.TurnID
}

// SetActiveTurnID updates the active turn ID safely.
func (r *TurnRecord) SetActiveTurnID(turnID string) {
	if strings.TrimSpace(turnID) == "" {
		return
	}
	r.mu.Lock()
	r.ActiveTurnID = strings.TrimSpace(turnID)
	r.mu.Unlock()
}

// SetTaskID associates an MCP Task ID with this turn.
func (r *TurnRecord) SetTaskID(taskID string) {
	r.mu.Lock()
	r.TaskID = taskID
	r.mu.Unlock()
}

// NextProgressSeq atomically increments and returns the monotonic progress sequence.
func (r *TurnRecord) NextProgressSeq() int {
	r.mu.Lock()
	r.ProgressSeq++
	seq := r.ProgressSeq
	r.mu.Unlock()
	return seq
}

// ClearProgress detaches progress emission callbacks when synchronous wait ends.
func (r *TurnRecord) ClearProgress() {
	r.mu.Lock()
	r.ProgressToken = nil
	r.EmitProgress = nil
	r.mu.Unlock()
}

// SnapshotMeta returns basic immutable/current metadata safely for MCP Tasks & status.
func (r *TurnRecord) SnapshotMeta() (status, createdAt, lastUpdatedAt, model, threadID, turnID string, durationMs int64, lastEvent string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	status = r.Status
	createdAt = r.CreatedAt
	lastUpdatedAt = r.LastUpdatedAt
	model = r.Model
	threadID = r.ThreadID
	turnID = r.ActiveTurnID
	if turnID == "" {
		turnID = r.TurnID
	}
	if r.DurationMs != nil {
		durationMs = *r.DurationMs
	} else {
		durationMs = time.Since(r.StartedAt).Milliseconds()
	}
	if len(r.RecentEvents) > 0 {
		lastEvent = r.RecentEvents[len(r.RecentEvents)-1].Event
	}
	return
}

// PushUniqueError appends an error message if not already recorded.
func (r *TurnRecord) PushUniqueError(msg string) {
	text := strings.TrimSpace(msg)
	if text == "" {
		return
	}
	r.mu.Lock()
	r.pushUniqueErrorLocked(text)
	r.mu.Unlock()
}

func (r *TurnRecord) pushUniqueErrorLocked(text string) {
	if text == "" {
		return
	}
	for _, existing := range r.Errors {
		if existing == text {
			return
		}
	}
	r.Errors = append(r.Errors, text)
}

func (r *TurnRecord) upsertFileChangeLocked(rawPath string, rawKind any) *FileChangeEntry {
	filePath := strings.TrimSpace(rawPath)
	if filePath == "" {
		return nil
	}
	kind := NormalizeFileChangeKind(rawKind)
	for i := range r.FileChanges {
		if r.FileChanges[i].Path == filePath {
			r.FileChanges[i].Kind = kind
			cp := r.FileChanges[i]
			return &cp
		}
	}
	if len(r.FileChanges) < config.MaxEventsSummary {
		fc := FileChangeEntry{Path: filePath, Kind: kind}
		r.FileChanges = append(r.FileChanges, fc)
		return &fc
	}
	return &FileChangeEntry{Path: filePath, Kind: kind}
}

// PushRecentEvent records a progress event, appends it to disk, and notifies progress listeners.
func (r *TurnRecord) PushRecentEvent(text string) {
	if strings.TrimSpace(text) == "" {
		return
	}
	now := time.Now()
	nowISO := now.UTC().Format(time.RFC3339Nano)

	r.mu.Lock()
	r.LastUpdatedAt = nowISO
	r.LastActivityAt = now
	r.TotalEventCount++
	seq := r.TotalEventCount
	r.RecentEvents = append(r.RecentEvents, RecentEvent{
		Seq:   seq,
		At:    nowISO,
		Event: text,
	})
	if len(r.RecentEvents) > config.MaxRecentEvents {
		r.RecentEvents = r.RecentEvents[len(r.RecentEvents)-config.MaxRecentEvents:]
	}
	onTaskUpdated := r.OnTaskUpdated
	emitter := r.EmitProgress
	token := r.ProgressToken
	var progressSeq int
	if emitter != nil && token != nil {
		r.ProgressSeq++
		progressSeq = r.ProgressSeq
	}
	threadID := r.ThreadID
	turnID := r.TurnID
	r.mu.Unlock()

	if onTaskUpdated != nil {
		onTaskUpdated(r, nowISO)
	}
	persistence.AppendDiskEvent(threadID, map[string]any{
		"type":    "event",
		"seq":     seq,
		"turn_id": turnID,
		"event":   text,
	})
	if emitter != nil && token != nil {
		emitter(token, progressSeq, config.TruncateInline(config.RedactText(text), 300))
	}
}

// pushActiveRecentEvent records a progress event only if the turn is still active and not
// finalizing/finalized, enqueuing the .ndjson append under r.mu so it never lands after turn_completed.
func (r *TurnRecord) pushActiveRecentEvent(text string) {
	if r == nil || strings.TrimSpace(text) == "" {
		return
	}
	now := time.Now()
	nowISO := now.UTC().Format(time.RFC3339Nano)

	r.mu.Lock()
	if r.Finalized || r.Finalizing || !IsActiveStatus(r.Status) {
		r.mu.Unlock()
		return
	}
	r.LastUpdatedAt = nowISO
	r.LastActivityAt = now
	r.TotalEventCount++
	seq := r.TotalEventCount
	r.RecentEvents = append(r.RecentEvents, RecentEvent{
		Seq:   seq,
		At:    nowISO,
		Event: text,
	})
	if len(r.RecentEvents) > config.MaxRecentEvents {
		r.RecentEvents = r.RecentEvents[len(r.RecentEvents)-config.MaxRecentEvents:]
	}
	onTaskUpdated := r.OnTaskUpdated
	emitter := r.EmitProgress
	token := r.ProgressToken
	var progressSeq int
	if emitter != nil && token != nil {
		r.ProgressSeq++
		progressSeq = r.ProgressSeq
	}
	threadID := r.ThreadID
	turnID := r.TurnID
	persistence.AppendDiskEvent(threadID, map[string]any{
		"type":    "event",
		"seq":     seq,
		"turn_id": turnID,
		"event":   text,
	})
	r.mu.Unlock()

	if onTaskUpdated != nil {
		onTaskUpdated(r, nowISO)
	}
	if emitter != nil && token != nil {
		emitter(token, progressSeq, config.TruncateInline(config.RedactText(text), 300))
	}
}

// persistNonTerminalSnapshot queues a serialized .latest.json update that evaluates
// the snapshot inside the per-session persistence worker and skips writing if the
// turn has finalized or been superseded by a newer turn on the same thread.
func (r *TurnRecord) persistNonTerminalSnapshot() {
	if r == nil {
		return
	}
	threadID := r.ThreadID
	persistence.WriteDiskLatestLazy(threadID, func() any {
		r.mu.Lock()
		skip := r.Finalized || r.Finalizing || !IsActiveStatus(r.Status)
		mgr := r.mgr
		r.mu.Unlock()
		if skip {
			return nil
		}
		if mgr != nil && mgr.GetLatestTurn(threadID) != r {
			return nil
		}
		return BuildTurnPayloadObject(r, TurnPayloadOptions{Verbose: true})
	})
}

func (r *TurnRecord) updateAnswerCharsLocked() {
	n := utf8.RuneCountInString(r.ReviewText)
	if m := utf8.RuneCountInString(r.LastAgentMessage); m > n {
		n = m
	}
	if d := utf8.RuneCountInString(r.DeltaBuffer); d > n {
		n = d
	}
	r.AnswerChars = n
}

func (r *TurnRecord) releaseCompletedBuffersLocked() {
	if r.ReviewText == "" && r.LastAgentMessage == "" && strings.TrimSpace(r.DeltaBuffer) != "" {
		r.LastAgentMessage = strings.TrimSpace(r.DeltaBuffer)
	}
	r.updateAnswerCharsLocked()
	r.DeltaBuffer = ""
	r.ActiveCmd = ""
	r.EmitProgress = nil
	r.ProgressToken = nil
}

// RecentEventSummary returns up to limit redacted recent events (optionally filtered by seq > sinceCursor).
func RecentEventSummary(rec *TurnRecord, limit int, sinceCursor *int, maxEventChars int) []RecentEvent {
	secrets := config.CollectSecretsToRedact()
	rec.mu.Lock()
	var filtered []RecentEvent
	if sinceCursor != nil && *sinceCursor >= 0 {
		for _, ev := range rec.RecentEvents {
			if ev.Seq > *sinceCursor {
				filtered = append(filtered, ev)
			}
		}
	} else {
		filtered = append(filtered, rec.RecentEvents...)
	}
	rec.mu.Unlock()

	if limit > 0 && len(filtered) > limit {
		filtered = filtered[len(filtered)-limit:]
	}
	out := make([]RecentEvent, 0, len(filtered))
	for _, ev := range filtered {
		txt := config.RedactText(ev.Event, secrets)
		if maxEventChars > 0 {
			txt = config.TruncateInline(txt, maxEventChars)
		}
		out = append(out, RecentEvent{
			Seq:   ev.Seq,
			At:    ev.At,
			Event: txt,
		})
	}
	return out
}

func redactAny(v any, secrets []string) any {
	switch x := v.(type) {
	case string:
		return config.RedactText(x, secrets)
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = redactAny(item, secrets)
		}
		return out
	case []string:
		out := make([]string, len(x))
		for i, item := range x {
			out[i] = config.RedactText(item, secrets)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, item := range x {
			out[k] = redactAny(item, secrets)
		}
		return out
	default:
		return v
	}
}

func redactPendingRequests(reqs []*PendingServerRequest, secrets []string) []*PendingServerRequest {
	out := make([]*PendingServerRequest, 0, len(reqs))
	for _, pr := range reqs {
		if pr == nil {
			continue
		}
		cp := *pr
		cp.Command = config.RedactText(cp.Command, secrets)
		cp.CWD = config.RedactText(cp.CWD, secrets)
		cp.Reason = config.RedactText(cp.Reason, secrets)
		cp.GrantRoot = config.RedactText(cp.GrantRoot, secrets)
		if cp.Questions != nil {
			cp.Questions = redactAny(cp.Questions, secrets)
		}
		out = append(out, &cp)
	}
	return out
}

// BuildTurnPayloadObject constructs the redacted JSON payload map for a turn.
func BuildTurnPayloadObject(rec *TurnRecord, opts TurnPayloadOptions) map[string]any {
	secrets := config.CollectSecretsToRedact()

	rec.mu.Lock()
	status := rec.Status
	isInProgress := status == "inProgress"
	isWaitingForInput := status == "waitingForInput"
	isActive := IsActiveStatus(status)
	threadID := rec.ThreadID
	parentSessionID := rec.ParentSessionID
	turnID := rec.ActiveTurnID
	if turnID == "" {
		turnID = rec.TurnID
	}
	gateway := rec.Gateway
	tool := rec.Tool
	sandbox := rec.Sandbox
	approvalPolicy := rec.ApprovalPolicy
	ownerPID := rec.OwnerPID
	appServerPID := rec.AppServerPID
	createdAt := rec.CreatedAt
	taskID := rec.TaskID
	model := rec.Model
	reasoningEffort := rec.ReasoningEffort
	cwd := rec.CWD
	phase := rec.Phase
	activeCmd := rec.ActiveCmd
	answerChars := rec.AnswerChars
	compactedCount := rec.CompactedCount
	usage := rec.Usage
	eventFile := rec.EventFile
	resultFile := rec.ResultFile
	totalCmdCount := rec.TotalCommandCount
	failedCmdCount := rec.FailedCommandCount
	lastCmd := rec.LastCommand
	totalEventCount := rec.TotalEventCount
	fileChangesCount := len(rec.FileChanges)
	commandsCount := len(rec.Commands)

	var elapsedMs int64
	if rec.DurationMs != nil {
		elapsedMs = *rec.DurationMs
	} else {
		elapsedMs = time.Since(rec.StartedAt).Milliseconds()
		if elapsedMs < 0 {
			elapsedMs = 0
		}
	}
	idleSec := math.Round(time.Since(rec.LastActivityAt).Seconds()*10) / 10
	if idleSec < 0 {
		idleSec = 0
	}

	answer := rec.ReviewText
	if answer == "" {
		answer = rec.LastAgentMessage
	}
	if answer == "" {
		answer = strings.TrimSpace(rec.DeltaBuffer)
	}

	commandsCopy := append([]CommandEntry(nil), rec.Commands...)
	failedCmdsCopy := append([]CommandEntry(nil), rec.FailedCommands...)
	fileChangesCopy := append([]FileChangeEntry(nil), rec.FileChanges...)
	errorsCopy := append([]string(nil), rec.Errors...)
	pendingReqsCopy := make([]*PendingServerRequest, 0, len(rec.PendingRequests))
	for _, pr := range rec.PendingRequests {
		if pr != nil {
			cp := *pr
			pendingReqsCopy = append(pendingReqsCopy, &cp)
		}
	}
	var gitSummaryCopy *GitSummary
	if rec.GitSummary != nil {
		gs := *rec.GitSummary
		gs.ChangedFiles = append([]string(nil), rec.GitSummary.ChangedFiles...)
		gs.UntrackedFiles = append([]string(nil), rec.GitSummary.UntrackedFiles...)
		gitSummaryCopy = &gs
	}
	var webhookDeliveryCopy *persistence.WebhookDelivery
	if rec.WebhookDelivery != nil {
		wd := *rec.WebhookDelivery
		webhookDeliveryCopy = &wd
	}
	hasRecentEvents := len(rec.RecentEvents) > 0
	rec.mu.Unlock()

	hasSinceCursor := opts.SinceCursor != nil && *opts.SinceCursor >= 0

	// Ultra-compact inProgress poll payload (when !verbose, not waitingForInput, and not initial background start).
	if opts.IsPoll && isInProgress && len(pendingReqsCopy) == 0 && !opts.Verbose && !opts.IsBackgroundStart {
		payload := map[string]any{
			"ok":                 true,
			"status":             "inProgress",
			"session_id":         threadID,
			"turn_id":            turnID,
			"cwd":                cwd,
			"duration_ms":        elapsedMs,
			"phase":              phase,
			"idle_sec":           idleSec,
			"answer_chars":       answerChars,
			"commands_total":     totalCmdCount,
			"commands_failed":    failedCmdCount,
			"file_changes_count": fileChangesCount,
			"events_cursor":      totalEventCount,
		}
		if parentSessionID != "" {
			payload["parent_session_id"] = parentSessionID
		}
		if activeCmd != "" {
			payload["active_cmd"] = config.TruncateInline(config.RedactText(activeCmd, secrets), 100)
		}
		if lastCmd != "" {
			payload["last_command"] = config.TruncateInline(config.RedactText(lastCmd, secrets), 100)
		}
		if hasSinceCursor {
			payload["recent_events"] = RecentEventSummary(rec, 5, opts.SinceCursor, 90)
		} else if hasRecentEvents {
			payload["recent_events"] = RecentEventSummary(rec, 5, nil, 90)
		}
		if opts.PollCancelled {
			payload["poll_cancelled"] = true
		}
		if len(errorsCopy) > 0 {
			redacted := make([]string, len(errorsCopy))
			for i, e := range errorsCopy {
				redacted[i] = config.RedactText(e, secrets)
			}
			payload["errors"] = redacted
		}
		return payload
	}

	ok := false
	if opts.IsBackgroundStart || opts.DetachedOnTimeout {
		ok = true
	} else if isWaitingForInput && !opts.TimedOut {
		ok = true
	} else {
		ok = !opts.TimedOut && status == "completed" && len(errorsCopy) == 0
	}

	outStatus := status
	if opts.TimedOut {
		outStatus = "timed_out"
	}

	payload := map[string]any{
		"ok":          ok,
		"backend":     "codex-app-server",
		"gateway":     gateway,
		"tool":        tool,
		"status":      outStatus,
		"session_id":  threadID,
		"turn_id":     turnID,
		"owner_pid":   ownerPID,
		"started_at":  createdAt,
		"cwd":         cwd,
		"duration_ms": elapsedMs,
	}
	if parentSessionID != "" {
		payload["parent_session_id"] = parentSessionID
	}
	if appServerPID > 0 {
		payload["app_server_pid"] = appServerPID
	}
	if sandbox != "" {
		payload["sandbox"] = sandbox
	}
	if approvalPolicy != "" {
		payload["approval_policy"] = approvalPolicy
	}
	if taskID != "" {
		payload["task_id"] = taskID
	}
	if model != "" {
		payload["model"] = model
	}
	if reasoningEffort != "" {
		payload["reasoning_effort"] = reasoningEffort
	}
	if isActive {
		payload["phase"] = phase
		payload["idle_sec"] = idleSec
		payload["answer_chars"] = answerChars
		if activeCmd != "" {
			payload["active_cmd"] = config.TruncateInline(config.RedactText(activeCmd, secrets), 100)
		}
	}
	if opts.TimedOut {
		payload["timed_out"] = true
	}
	if opts.DetachedOnTimeout {
		payload["detached_on_timeout"] = true
		payload["hint"] = `Turn exceeded synchronous wait and continues running in background; call codex_control(action="poll", session_id=...) to continue waiting.`
	}
	if len(pendingReqsCopy) > 0 {
		payload["pending_requests"] = redactPendingRequests(pendingReqsCopy, secrets)
		if !opts.DetachedOnTimeout {
			payload["hint"] = `Codex is paused waiting for approval/input. Answer each request via codex_control(action="respond", session_id, request_id, decision/answers), then poll again.`
		}
	}
	if opts.PollCancelled {
		payload["poll_cancelled"] = true
	}
	if compactedCount > 0 {
		payload["compacted_count"] = compactedCount
	}
	if usage != nil {
		payload["usage"] = usage
	}

	redactCommands := func(list []CommandEntry) []CommandEntry {
		out := make([]CommandEntry, len(list))
		for i, c := range list {
			c.Command = config.RedactText(c.Command, secrets)
			out[i] = c
		}
		return out
	}
	redactFileChanges := func() []FileChangeEntry {
		out := make([]FileChangeEntry, len(fileChangesCopy))
		for i, fc := range fileChangesCopy {
			fc.Path = config.RedactText(fc.Path, secrets)
			out[i] = fc
		}
		return out
	}
	redactGitSummary := func() map[string]any {
		changed := make([]string, len(gitSummaryCopy.ChangedFiles))
		for i, f := range gitSummaryCopy.ChangedFiles {
			changed[i] = config.RedactText(f, secrets)
		}
		untracked := make([]string, len(gitSummaryCopy.UntrackedFiles))
		for i, f := range gitSummaryCopy.UntrackedFiles {
			untracked[i] = config.RedactText(f, secrets)
		}
		var diffStat any
		if gitSummaryCopy.DiffStat != nil {
			diffStat = config.RedactText(*gitSummaryCopy.DiffStat, secrets)
		}
		return map[string]any{
			"changed_files":   changed,
			"untracked_files": untracked,
			"total_changed":   gitSummaryCopy.TotalChanged,
			"diff_stat":       diffStat,
		}
	}
	buildCommandsSummary := func() map[string]any {
		tail := failedCmdsCopy
		if len(tail) > 5 {
			tail = tail[len(tail)-5:]
		}
		return map[string]any{
			"total":           totalCmdCount,
			"failed":          failedCmdCount,
			"failed_commands": redactCommands(tail),
		}
	}

	if isActive && !opts.Verbose {
		payload["commands_count"] = commandsCount
		payload["commands_total"] = totalCmdCount
		payload["commands_failed"] = failedCmdCount
		if lastCmd != "" {
			payload["last_command"] = config.RedactText(lastCmd, secrets)
		}
		payload["file_changes_count"] = fileChangesCount
		payload["events_cursor"] = totalEventCount
		if hasSinceCursor {
			payload["recent_events"] = RecentEventSummary(rec, 10, opts.SinceCursor, 0)
		} else if hasRecentEvents {
			payload["recent_events"] = RecentEventSummary(rec, 5, nil, 0)
		}
	} else if !isActive && !opts.Verbose {
		if len(fileChangesCopy) > 0 {
			payload["file_changes"] = redactFileChanges()
		}
		if totalCmdCount > 0 {
			payload["commands_summary"] = buildCommandsSummary()
		}
		if gitSummaryCopy != nil {
			payload["git_summary"] = redactGitSummary()
		}
	} else {
		// verbose == true (or disk persistence)
		if len(fileChangesCopy) > 0 {
			payload["file_changes"] = redactFileChanges()
		}
		if len(commandsCopy) > 0 {
			payload["commands"] = redactCommands(commandsCopy)
		}
		if totalCmdCount > 0 {
			payload["commands_summary"] = buildCommandsSummary()
		}
		if gitSummaryCopy != nil {
			payload["git_summary"] = redactGitSummary()
		}
		if isActive {
			payload["events_cursor"] = totalEventCount
			if hasSinceCursor {
				payload["recent_events"] = RecentEventSummary(rec, 10, opts.SinceCursor, 0)
			} else if hasRecentEvents {
				payload["recent_events"] = RecentEventSummary(rec, 10, nil, 0)
			}
		}
	}

	if eventFile != "" {
		payload["event_file"] = eventFile
	}
	if resultFile != "" {
		payload["result_file"] = resultFile
	}
	if webhookDeliveryCopy != nil {
		if webhookDeliveryCopy.Error != "" {
			webhookDeliveryCopy.Error = config.RedactText(webhookDeliveryCopy.Error, secrets)
		}
		payload["webhook_delivery"] = webhookDeliveryCopy
	}
	if len(errorsCopy) > 0 {
		redacted := make([]string, len(errorsCopy))
		for i, e := range errorsCopy {
			redacted[i] = config.RedactText(e, secrets)
		}
		payload["errors"] = redacted
	}
	if answer != "" {
		payload["answer"] = config.TruncateText(config.RedactText(answer, secrets), config.MaxOutputChars)
	}
	return payload
}

// FinalizeTurnArtifacts writes terminal turn artifacts and triggers optional webhooks.
func FinalizeTurnArtifacts(rec *TurnRecord) {
	nowISO := time.Now().UTC().Format(time.RFC3339Nano)

	rec.mu.Lock()
	rec.Finalizing = false
	rec.Finalized = true
	rec.PendingCompletion = nil
	rec.releaseCompletedBuffersLocked()
	rec.LastUpdatedAt = nowISO
	rec.DiskLatestFlushed = false
	onTaskUpdated := rec.OnTaskUpdated
	threadID := rec.ThreadID
	turnID := rec.TurnID
	status := rec.Status
	var durationMs int64
	if rec.DurationMs != nil {
		durationMs = *rec.DurationMs
	}
	webhookURL := rec.WebhookURL
	mgr := rec.mgr
	rec.mu.Unlock()

	if onTaskUpdated != nil {
		onTaskUpdated(rec, nowISO)
	}
	diskPayload := BuildTurnPayloadObject(rec, TurnPayloadOptions{Verbose: true})
	persistence.AppendDiskEvent(threadID, map[string]any{
		"type":        "turn_completed",
		"turn_id":     turnID,
		"status":      status,
		"duration_ms": durationMs,
		"ok":          diskPayload["ok"],
	})
	shouldWriteLatest := func() bool {
		return mgr == nil || mgr.GetLatestTurn(threadID) == rec
	}
	if shouldWriteLatest() {
		doneCh := persistence.WriteDiskLatestLazy(threadID, func() any {
			if !shouldWriteLatest() {
				return nil
			}
			return diskPayload
		})
		go func() {
			<-doneCh
			rec.mu.Lock()
			rec.DiskLatestFlushed = true
			rec.mu.Unlock()
		}()
	} else {
		rec.mu.Lock()
		rec.DiskLatestFlushed = true
		rec.mu.Unlock()
	}

	if webhookURL != "" {
		webhookPayload := BuildTurnPayloadObject(rec, TurnPayloadOptions{})
		go func() {
			delivery := persistence.DeliverWebhookCallback(webhookURL, status, threadID, turnID, webhookPayload)
			rec.mu.Lock()
			rec.WebhookDelivery = delivery
			rec.DiskLatestFlushed = false
			rec.mu.Unlock()
			if shouldWriteLatest() {
				ch := persistence.WriteDiskLatestLazy(threadID, func() any {
					if !shouldWriteLatest() {
						return nil
					}
					return BuildTurnPayloadObject(rec, TurnPayloadOptions{Verbose: true})
				})
				<-ch
			}
			rec.mu.Lock()
			rec.DiskLatestFlushed = true
			rec.mu.Unlock()
		}()
	}
}

// ─── Manager (holds clients, loaded threads, and tracked turns) ─────────────

func mustNewLRU[K comparable, V any](size int) *lru.Cache[K, V] {
	c, err := lru.New[K, V](size)
	if err != nil {
		panic(err)
	}
	return c
}

// Manager coordinates warm app-server clients and bounded LRU turn registries.
type Manager struct {
	mu                     sync.Mutex
	closed                 bool
	clients                map[string]*Client
	loadedThreads          map[string]*lru.Cache[string, struct{}]
	activeTurns            map[string]*TurnRecord
	completedTurns         *lru.Cache[string, *TurnRecord]
	gatewayByThread        *lru.Cache[string, string]
	approvalPolicyByThread *lru.Cache[string, string]
	onTurnDone             func()
}

// NewManager creates an isolated app-server manager.
func NewManager(onTurnDone func()) *Manager {
	return &Manager{
		clients:                make(map[string]*Client),
		loadedThreads:          make(map[string]*lru.Cache[string, struct{}]),
		activeTurns:            make(map[string]*TurnRecord),
		completedTurns:         mustNewLRU[string, *TurnRecord](config.MaxTrackedTurns),
		gatewayByThread:        mustNewLRU[string, string](config.MaxTrackedTurns * 2),
		approvalPolicyByThread: mustNewLRU[string, string](config.MaxTrackedTurns * 2),
		onTurnDone:             onTurnDone,
	}
}

// SetOnTurnDone sets a callback invoked whenever any tracked turn finishes.
func (m *Manager) SetOnTurnDone(fn func()) {
	m.mu.Lock()
	m.onTurnDone = fn
	m.mu.Unlock()
}

func (m *Manager) notifyTurnDone() {
	m.mu.Lock()
	fn := m.onTurnDone
	m.mu.Unlock()
	if fn != nil {
		fn()
	}
}

// MarkClosing permanently prevents new GetClient spawns during server shutdown.
func (m *Manager) MarkClosing() {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
}

func (m *Manager) isClosed() bool {
	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	return closed
}

// MarkTurnCompleted moves a finished turn from the active map into the bounded LRU cache.
func (m *Manager) MarkTurnCompleted(rec *TurnRecord) {
	if rec == nil {
		return
	}
	m.mu.Lock()
	if m.activeTurns[rec.ThreadID] == rec {
		delete(m.activeTurns, rec.ThreadID)
		m.completedTurns.Add(rec.ThreadID, rec)
	} else if _, hasActive := m.activeTurns[rec.ThreadID]; !hasActive {
		m.completedTurns.Add(rec.ThreadID, rec)
	}
	m.mu.Unlock()
	m.notifyTurnDone()
}

// MarkThreadLoaded marks threadId as loaded on clientKey (LRU-bounded).
func (m *Manager) MarkThreadLoaded(clientKey, threadID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cache := m.loadedThreads[clientKey]
	if cache == nil {
		cache = mustNewLRU[string, struct{}](maxLoadedThreads)
		m.loadedThreads[clientKey] = cache
	}
	cache.Add(threadID, struct{}{})
}

// IsThreadLoaded reports whether threadId is currently loaded on clientKey.
func (m *Manager) IsThreadLoaded(clientKey, threadID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	cache := m.loadedThreads[clientKey]
	return cache != nil && cache.Contains(threadID)
}

func (m *Manager) clearLoadedThreads(clientKey string) {
	m.mu.Lock()
	if cache := m.loadedThreads[clientKey]; cache != nil {
		cache.Purge()
	}
	m.mu.Unlock()
}

// GetLatestTurn returns the latest TurnRecord tracked for threadID.
func (m *Manager) GetLatestTurn(threadID string) *TurnRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	if rec, ok := m.activeTurns[threadID]; ok {
		return rec
	}
	if rec, ok := m.completedTurns.Get(threadID); ok {
		return rec
	}
	return nil
}

// GetGatewayForThread returns the remembered gateway for threadID.
func (m *Manager) GetGatewayForThread(threadID string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	gw, _ := m.gatewayByThread.Get(threadID)
	return gw
}

// GetApprovalPolicyForThread returns the remembered approval policy for threadID.
func (m *Manager) GetApprovalPolicyForThread(threadID string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	ap, _ := m.approvalPolicyByThread.Get(threadID)
	return ap
}

// RecordThreadMeta remembers gateway and approvalPolicy metadata for threadID.
func (m *Manager) RecordThreadMeta(threadID, gateway, approvalPolicy string) {
	if threadID == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if gateway != "" {
		m.gatewayByThread.Add(threadID, gateway)
	}
	if approvalPolicy != "" {
		m.approvalPolicyByThread.Add(threadID, approvalPolicy)
	}
}

// RecordLatestTurn stores rec as the latest turn for its thread (never evicting active turns).
func (m *Manager) RecordLatestTurn(rec *TurnRecord, gateway string) {
	rec.mu.Lock()
	rec.mgr = m
	status := rec.Status
	approvalPolicy := rec.ApprovalPolicy
	rec.mu.Unlock()

	m.mu.Lock()
	defer m.mu.Unlock()
	if IsActiveStatus(status) {
		m.activeTurns[rec.ThreadID] = rec
		m.completedTurns.Remove(rec.ThreadID)
	} else {
		if m.activeTurns[rec.ThreadID] == rec {
			delete(m.activeTurns, rec.ThreadID)
		}
		m.completedTurns.Add(rec.ThreadID, rec)
	}
	if gateway != "" {
		m.gatewayByThread.Add(rec.ThreadID, gateway)
	}
	if approvalPolicy != "" {
		m.approvalPolicyByThread.Add(rec.ThreadID, approvalPolicy)
	}
}

// CountActiveTurns returns (total, execAndResume, review) counts of active turns.
func (m *Manager) CountActiveTurns() (total, execCount, reviewCount int) {
	m.mu.Lock()
	recs := make([]*TurnRecord, 0, len(m.activeTurns))
	for _, rec := range m.activeTurns {
		recs = append(recs, rec)
	}
	m.mu.Unlock()

	for _, rec := range recs {
		rec.mu.Lock()
		active := IsActiveStatus(rec.Status)
		tool := rec.Tool
		rec.mu.Unlock()
		if active {
			total++
			if tool == "review" {
				reviewCount++
			} else {
				execCount++
			}
		}
	}
	return total, execCount, reviewCount
}

// ActiveTurns returns all currently active (inProgress or waitingForInput) TurnRecords.
func (m *Manager) ActiveTurns() []*TurnRecord {
	m.mu.Lock()
	recs := make([]*TurnRecord, 0, len(m.activeTurns))
	for _, rec := range m.activeTurns {
		recs = append(recs, rec)
	}
	m.mu.Unlock()

	var active []*TurnRecord
	for _, rec := range recs {
		if rec.IsActive() {
			active = append(active, rec)
		}
	}
	return active
}

// GetExistingClient returns the client for (gateway, disableNestedMCP) without spawning it.
func (m *Manager) GetExistingClient(gateway string, disableNestedMCP bool) *Client {
	key := GetClientKey(gateway, disableNestedMCP)
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.clients[key]
}

// GetClient returns a started warm Client for (gateway, disableNestedMCP).
func (m *Manager) GetClient(ctx context.Context, gateway string, disableNestedMCP bool) (*Client, error) {
	key := GetClientKey(gateway, disableNestedMCP)
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, errors.New("codex-mcp server is shutting down")
	}
	c := m.clients[key]
	if c == nil {
		c = NewClient(m, gateway, disableNestedMCP)
		m.clients[key] = c
	}
	m.mu.Unlock()

	if err := c.EnsureStarted(ctx); err != nil {
		return nil, err
	}
	return c, nil
}

// FinalizeActiveTurnsSync synchronously finalizes all active/unflushed turns to disk before exit.
func (m *Manager) FinalizeActiveTurnsSync(reason string) {
	if reason == "" {
		reason = "mcp_server_shutdown"
	}
	now := time.Now()
	nowISO := now.UTC().Format(time.RFC3339Nano)

	m.mu.Lock()
	seen := make(map[*TurnRecord]bool, len(m.activeTurns)+m.completedTurns.Len())
	recs := make([]*TurnRecord, 0, len(m.activeTurns)+m.completedTurns.Len())
	for _, rec := range m.activeTurns {
		if !seen[rec] {
			seen[rec] = true
			recs = append(recs, rec)
		}
	}
	for _, rec := range m.completedTurns.Values() {
		if !seen[rec] {
			seen[rec] = true
			recs = append(recs, rec)
		}
	}
	clients := make([]*Client, 0, len(m.clients))
	for _, cl := range m.clients {
		clients = append(clients, cl)
	}
	m.mu.Unlock()

	for _, cl := range clients {
		cl.clearAllPendingServerReqs()
	}

	for _, rec := range recs {
		rec.mu.Lock()
		if IsActiveStatus(rec.Status) && !rec.Finalized {
			if rec.PendingCompletion != nil {
				rec.Status = rec.PendingCompletion.status
				t := rec.PendingCompletion.completedAt
				d := rec.PendingCompletion.durationMs
				rec.CompletedAt = &t
				rec.DurationMs = &d
			} else {
				rec.Status = "interrupted"
				t := now
				d := max(int64(0), now.Sub(rec.StartedAt).Milliseconds())
				rec.CompletedAt = &t
				rec.DurationMs = &d
				rec.pushUniqueErrorLocked(reason)
			}
			rec.Finalizing = false
			rec.Finalized = true
			rec.PendingCompletion = nil
			rec.PendingRequests = nil
			rec.LastUpdatedAt = nowISO
			rec.releaseCompletedBuffersLocked()
			onTaskUpdated := rec.OnTaskUpdated
			threadID := rec.ThreadID
			rec.mu.Unlock()

			if onTaskUpdated != nil {
				onTaskUpdated(rec, nowISO)
			}
			// Drain per-session async persistence queue first so previously queued
			// inProgress snapshots cannot overwrite this final terminal snapshot.
			persistence.FlushSessionPersistenceTimeout(threadID, 2*time.Second)
			persistence.WriteDiskLatestSync(threadID, BuildTurnPayloadObject(rec, TurnPayloadOptions{Verbose: true}))
			rec.mu.Lock()
			rec.DiskLatestFlushed = true
			rec.mu.Unlock()
			m.MarkTurnCompleted(rec)
			rec.closeDone()
		} else if !rec.DiskLatestFlushed || persistence.HasPendingWrite(rec.ThreadID) {
			rec.releaseCompletedBuffersLocked()
			threadID := rec.ThreadID
			rec.mu.Unlock()

			persistence.FlushSessionPersistenceTimeout(threadID, 2*time.Second)
			if m.GetLatestTurn(threadID) == rec {
				persistence.WriteDiskLatestSync(threadID, BuildTurnPayloadObject(rec, TurnPayloadOptions{Verbose: true}))
			}
			rec.mu.Lock()
			rec.DiskLatestFlushed = true
			rec.mu.Unlock()
		} else {
			rec.mu.Unlock()
		}
	}
}

// CloseAll closes every managed app-server client and permanently marks the Manager closed.
func (m *Manager) CloseAll() {
	m.mu.Lock()
	m.closed = true
	clients := make([]*Client, 0, len(m.clients))
	for _, c := range m.clients {
		clients = append(clients, c)
	}
	clear(m.clients)
	m.mu.Unlock()

	for _, c := range clients {
		c.Close()
	}
}

// ─── Codex App-Server JSON-RPC Client ───────────────────────────────────────

type rpcWaiter struct {
	ch         chan rpcResult
	onResponse func(json.RawMessage) error
}

type rpcResult struct {
	raw json.RawMessage
	err error
}

type earlyNotifEvent struct {
	seq    uint64
	method string
	params map[string]any
}

type earlyNotifBucket struct {
	createdAt time.Time
	events    []earlyNotifEvent
}

type pendingServerReqEntry struct {
	RequestID string
	RawID     json.RawMessage
	Method    string
	Kind      string
	ThreadID  string
	TurnID    string
	Rec       *TurnRecord
}

type earlyServerReq struct {
	rawID  json.RawMessage
	method string
	params map[string]any
	timer  *time.Timer
}

type closeCleanup struct {
	oldCmd      *exec.Cmd
	oldStdin    io.WriteCloser
	oldPID      int
	oldTmpDir   string
	pending     map[int64]*rpcWaiter
	activeTurns []*TurnRecord
}

// Client is a persistent warm JSON-RPC 2.0 client over stdio to `codex app-server`.
type Client struct {
	mgr              *Manager
	Gateway          string
	DisableNestedMCP bool
	ClientKey        string
	InitTimeout      time.Duration

	mu                      sync.Mutex
	writeMu                 sync.Mutex
	cmd                     *exec.Cmd
	stdin                   io.WriteCloser
	pid                     int
	tmpDir                  string
	userAgent               string
	configFingerprint       string
	catalogHash             string
	closed                  bool
	startEpoch              uint64
	startingCh              chan struct{}
	nextID                  int64
	pending                 map[int64]*rpcWaiter
	nextServerReqID         int64
	pendingServerReqs       map[string]*pendingServerReqEntry
	earlyServerReqsByThread map[string][]*earlyServerReq
	turnsByKey              *lru.Cache[string, *TurnRecord]
	activeTurnByThread      map[string]*TurnRecord
	earlyNotificationsByKey *lru.Cache[string, *earlyNotifBucket]
	earlyNotifSeq           uint64
	stderrTail              string
	lastActivityAt          time.Time
	idleTimer               *time.Timer
}

// NewClient constructs a new Client bound to mgr.
func NewClient(mgr *Manager, gateway string, disableNestedMCP bool) *Client {
	return &Client{
		mgr:                     mgr,
		Gateway:                 gateway,
		DisableNestedMCP:        disableNestedMCP,
		ClientKey:               GetClientKey(gateway, disableNestedMCP),
		InitTimeout:             defaultInitTimeout,
		nextID:                  1,
		pending:                 make(map[int64]*rpcWaiter),
		pendingServerReqs:       make(map[string]*pendingServerReqEntry),
		earlyServerReqsByThread: make(map[string][]*earlyServerReq),
		turnsByKey:              mustNewLRU[string, *TurnRecord](config.MaxTrackedTurns * 2),
		activeTurnByThread:      make(map[string]*TurnRecord),
		earlyNotificationsByKey: mustNewLRU[string, *earlyNotifBucket](maxEarlyNotifKeys),
		lastActivityAt:          time.Now(),
	}
}

// StatusInfo returns basic running state of the client safely.
func (c *Client) StatusInfo() (running bool, pid int, userAgent string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	running = !c.closed && c.cmd != nil && c.pid > 0
	return running, c.pid, c.userAgent
}

// PID returns the live child process PID (or 0 if not running).
func (c *Client) PID() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.cmd == nil {
		return 0
	}
	return c.pid
}

func (c *Client) isAliveLocked() bool {
	return !c.closed && c.cmd != nil && c.pid > 0
}

func (c *Client) touchActivityLocked() {
	c.lastActivityAt = time.Now()
	c.scheduleIdleReclaimLocked()
}

func (c *Client) scheduleIdleReclaimLocked() {
	if c.idleTimer != nil {
		c.idleTimer.Stop()
		c.idleTimer = nil
	}
	ttl := config.GetIdleTTL()
	if ttl <= 0 || !c.isAliveLocked() {
		return
	}
	epoch := c.startEpoch
	c.idleTimer = time.AfterFunc(ttl, func() {
		c.mu.Lock()
		if c.startEpoch != epoch || !c.isAliveLocked() {
			c.mu.Unlock()
			return
		}
		if len(c.activeTurnByThread) > 0 || len(c.pending) > 0 {
			c.scheduleIdleReclaimLocked()
			c.mu.Unlock()
			return
		}
		if time.Since(c.lastActivityAt) >= ttl {
			// Atomically detach under c.mu so a concurrent EnsureStarted/turn cannot be killed.
			c.closed = true
			cleanup := c.detachStateLocked()
			c.mu.Unlock()
			c.finishClose(cleanup, "codex app-server closed (idle reclaim)")
			return
		}
		c.scheduleIdleReclaimLocked()
		c.mu.Unlock()
	})
}

func (c *Client) needsConfigReloadLocked() bool {
	if !c.isAliveLocked() {
		return false
	}
	if len(c.activeTurnByThread) > 0 || len(c.pending) > 0 {
		return false
	}
	return c.configFingerprint != config.GetConfigFingerprint()
}

// EnsureStarted starts the warm codex app-server child if needed or hot-reloads on config change.
func (c *Client) EnsureStarted(ctx context.Context) error {
	if c.mgr != nil && c.mgr.isClosed() {
		return errors.New("codex-mcp server is shutting down")
	}

	c.mu.Lock()
	if c.needsConfigReloadLocked() && c.startingCh == nil {
		// Atomically detach the idle child under c.mu so concurrent callers cannot
		// attach a live turn before the close takes effect.
		c.closed = true
		cleanup := c.detachStateLocked()
		c.mu.Unlock()
		c.finishClose(cleanup, "codex app-server closed for config reload")
	} else {
		c.mu.Unlock()
	}

	for {
		if c.mgr != nil && c.mgr.isClosed() {
			return errors.New("codex-mcp server is shutting down")
		}
		c.mu.Lock()
		if c.isAliveLocked() && c.startingCh == nil {
			c.touchActivityLocked()
			c.mu.Unlock()
			return nil
		}
		if c.startingCh != nil {
			waitCh := c.startingCh
			c.mu.Unlock()
			select {
			case <-waitCh:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		startCh := make(chan struct{})
		c.startingCh = startCh
		c.closed = false
		c.startEpoch++
		epoch := c.startEpoch
		c.mu.Unlock()

		err := c.start(ctx, epoch)

		c.mu.Lock()
		if c.startingCh == startCh {
			c.startingCh = nil
		}
		close(startCh)
		alive := c.isAliveLocked()
		if err == nil && alive {
			c.touchActivityLocked()
			c.mu.Unlock()
			return nil
		}
		c.mu.Unlock()

		if err != nil {
			return err
		}
		return errors.New("codex app-server exited during startup")
	}
}

func (c *Client) start(ctx context.Context, epoch uint64) error {
	c.mu.Lock()
	c.stderrTail = ""
	c.configFingerprint = config.GetConfigFingerprint()
	c.mu.Unlock()

	args := []string{"app-server"}
	if c.DisableNestedMCP {
		args = append(args, "-c", "mcp_servers={}")
	}

	var tmpDir string
	var cmd *exec.Cmd
	var stdin io.WriteCloser
	var stdout io.ReadCloser
	var stderr io.ReadCloser
	var cmdStarted bool
	var reaperStarted bool

	assertNotSuperseded := func() error {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.closed || c.startEpoch != epoch {
			return errors.New("codex app-server closed during startup")
		}
		return nil
	}

	cleanupLocal := func() {
		if stdin != nil {
			_ = stdin.Close()
		}
		if !reaperStarted {
			if stdout != nil {
				_ = stdout.Close()
			}
			if stderr != nil {
				_ = stderr.Close()
			}
		}
		if cmd != nil && cmd.Process != nil {
			pid := cmd.Process.Pid
			killProcessGroup(pid, syscall.SIGTERM)
			if cmdStarted && !reaperStarted {
				// Reap the started child asynchronously so it never lingers as a zombie,
				// escalating to SIGKILL if it ignores SIGTERM.
				p := cmd
				reaperStarted = true
				go func() {
					done := make(chan struct{})
					go func() {
						_ = p.Wait()
						close(done)
					}()
					timer := time.NewTimer(1 * time.Second)
					defer timer.Stop()
					select {
					case <-done:
					case <-timer.C:
						killProcessGroup(pid, syscall.SIGKILL)
						<-done
					}
				}()
			}
		}
		c.mu.Lock()
		if c.cmd == cmd {
			c.cmd = nil
			c.stdin = nil
			c.pid = 0
		}
		if tmpDir != "" && c.tmpDir == tmpDir {
			c.tmpDir = ""
		}
		c.mu.Unlock()
		if tmpDir != "" {
			_ = os.RemoveAll(tmpDir)
		}
	}

	if c.Gateway == "magpie" {
		var err error
		tmpDir, err = os.MkdirTemp("", "codex-mcp-appserver-")
		if err != nil {
			return err
		}
		c.mu.Lock()
		c.tmpDir = tmpDir
		c.mu.Unlock()

		catPath, catHash, err := catalog.EnsureMagpieCatalogFile(ctx, tmpDir, false)
		if err != nil {
			cleanupLocal()
			return err
		}
		if err := assertNotSuperseded(); err != nil {
			cleanupLocal()
			return err
		}
		c.mu.Lock()
		c.catalogHash = catHash
		c.mu.Unlock()

		args = append(args,
			"-c", `model_provider="magpie"`,
			"-c", `model_providers.magpie.name="magpie"`,
			"-c", fmt.Sprintf("model_providers.magpie.base_url=%s", config.TOMLString(config.MagpieBaseURL())),
			"-c", `model_providers.magpie.env_key="MAGPIE_API_KEY"`,
			"-c", `model_providers.magpie.wire_api="responses"`,
		)
		if catPath != "" {
			args = append(args, "-c", fmt.Sprintf("model_catalog_json=%s", config.TOMLString(catPath)))
		}
	} else {
		cfg := config.ParseDefaultCodexConfig()
		upstreamURL := strings.TrimSpace(os.Getenv("CODEX_MCP_UPSTREAM_URL"))
		if upstreamURL == "" && cfg != nil && cfg.BaseURL != nil {
			upstreamURL = strings.TrimSpace(*cfg.BaseURL)
		}
		disableRelayEnv := strings.TrimSpace(os.Getenv("CODEX_MCP_DISABLE_ZSTD_RELAY"))
		disableRelay := disableRelayEnv == "1" || strings.EqualFold(disableRelayEnv, "true")
		if !disableRelay && cfg != nil && cfg.ModelProvider != nil && *cfg.ModelProvider != "" && upstreamURL != "" {
			relayURL, err := relay.EnsureZstdRelayForBaseURL(upstreamURL)
			if err == nil && relayURL != "" {
				if serr := assertNotSuperseded(); serr != nil {
					cleanupLocal()
					return serr
				}
				args = append(args, "-c", fmt.Sprintf("model_providers.%s.base_url=%s", *cfg.ModelProvider, config.TOMLString(relayURL)))
			}
		}
	}

	env, err := config.BuildChildEnv(c.Gateway)
	if err != nil {
		cleanupLocal()
		return err
	}
	if err := assertNotSuperseded(); err != nil {
		cleanupLocal()
		return err
	}

	codexBin := config.ResolveCodexBin()
	cmd = exec.Command(codexBin, args...)
	cmd.Env = env
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdin, err = cmd.StdinPipe()
	if err != nil {
		cleanupLocal()
		return err
	}
	stdout, err = cmd.StdoutPipe()
	if err != nil {
		cleanupLocal()
		return err
	}
	stderr, err = cmd.StderrPipe()
	if err != nil {
		cleanupLocal()
		return err
	}

	if err := cmd.Start(); err != nil {
		cleanupLocal()
		return fmt.Errorf("codex app-server error: %w", err)
	}
	cmdStarted = true

	c.mu.Lock()
	if c.closed || c.startEpoch != epoch {
		c.mu.Unlock()
		cleanupLocal()
		return errors.New("codex app-server closed during startup")
	}
	c.cmd = cmd
	c.stdin = stdin
	c.pid = cmd.Process.Pid
	c.mu.Unlock()

	exitingTmpDir := tmpDir
	exitingCmd := cmd
	reaperStarted = true

	// Stderr reader
	go func() {
		buf := make([]byte, 4096)
		for {
			n, rerr := stderr.Read(buf)
			if n > 0 {
				c.mu.Lock()
				if c.cmd == exitingCmd {
					c.stderrTail += string(buf[:n])
					if len(c.stderrTail) > 8192 {
						c.stderrTail = c.stderrTail[len(c.stderrTail)-8192:]
					}
				}
				c.mu.Unlock()
			}
			if rerr != nil {
				return
			}
		}
	}()

	// Stdout line reader (no 64KB scanner cap) + process wait
	go func() {
		reader := bufio.NewReaderSize(stdout, 256*1024)
		for {
			line, rerr := reader.ReadBytes('\n')
			if len(line) > 0 {
				c.mu.Lock()
				isCurrent := c.cmd == exitingCmd
				c.mu.Unlock()
				if isCurrent {
					c.handleLine(line)
				}
			}
			if rerr != nil {
				break
			}
		}
		waitErr := exitingCmd.Wait()
		c.handleExit(exitingCmd, waitErr, exitingTmpDir)
	}()

	initParams := map[string]any{
		"clientInfo": map[string]any{
			"name":    config.ServerName,
			"title":   "Codex MCP Server",
			"version": config.ServerVersion,
		},
		"capabilities": map[string]any{
			"experimentalApi":    false,
			"requestAttestation": false,
			// Keep item/reasoning/summaryPartAdded so reasoning activity refreshes LastActivityAt without storing text.
			"optOutNotificationMethods": []string{
				"item/reasoning/summaryTextDelta",
				"item/reasoning/textDelta",
				"item/commandExecution/outputDelta",
				"rawResponseItem/completed",
			},
		},
	}

	rawInit, err := c.Request(ctx, "initialize", initParams, c.InitTimeout, nil)
	if err != nil {
		cleanupLocal()
		return err
	}
	if err := assertNotSuperseded(); err != nil {
		cleanupLocal()
		return err
	}
	var initRes struct {
		UserAgent string `json:"userAgent"`
	}
	_ = json.Unmarshal(rawInit, &initRes)

	c.mu.Lock()
	c.userAgent = initRes.UserAgent
	c.mu.Unlock()

	if err := c.Notify("initialized", map[string]any{}); err != nil {
		cleanupLocal()
		return err
	}
	return nil
}

func (c *Client) handleExit(exitingCmd *exec.Cmd, waitErr error, exitingTmpDir string) {
	c.mu.Lock()
	// Race-free guard: ignore stale exit events from a previously closed/replaced child process.
	if c.cmd != exitingCmd {
		dirDiff := exitingTmpDir != "" && exitingTmpDir != c.tmpDir
		c.mu.Unlock()
		if dirDiff {
			_ = os.RemoveAll(exitingTmpDir)
		}
		return
	}

	if c.idleTimer != nil {
		c.idleTimer.Stop()
		c.idleTimer = nil
	}

	reason := "codex app-server exited with code 0"
	if waitErr != nil {
		var exitErr *exec.ExitError
		if errors.As(waitErr, &exitErr) {
			reason = fmt.Sprintf("codex app-server exited with code %d", exitErr.ExitCode())
		} else {
			reason = fmt.Sprintf("codex app-server error: %v", waitErr)
		}
	}

	pending := c.pending
	c.pending = make(map[int64]*rpcWaiter)
	clear(c.pendingServerReqs)
	c.stopAndClearEarlyServerReqsLocked()

	activeTurns := make([]*TurnRecord, 0, len(c.activeTurnByThread))
	for _, rec := range c.activeTurnByThread {
		activeTurns = append(activeTurns, rec)
	}
	clear(c.activeTurnByThread)
	c.turnsByKey.Purge()
	c.earlyNotificationsByKey.Purge()

	c.cmd = nil
	c.stdin = nil
	c.pid = 0
	dirToRemove := exitingTmpDir
	if dirToRemove == "" {
		dirToRemove = c.tmpDir
	}
	if c.tmpDir == dirToRemove {
		c.tmpDir = ""
	}
	c.mu.Unlock()

	c.mgr.clearLoadedThreads(c.ClientKey)

	errObj := errors.New(reason)
	for _, waiter := range pending {
		select {
		case waiter.ch <- rpcResult{err: errObj}:
		default:
		}
	}

	now := time.Now()
	for _, rec := range activeTurns {
		rec.mu.Lock()
		if IsActiveStatus(rec.Status) && !rec.Finalized {
			if rec.PendingCompletion != nil {
				rec.Status = rec.PendingCompletion.status
				t := rec.PendingCompletion.completedAt
				d := rec.PendingCompletion.durationMs
				rec.CompletedAt = &t
				rec.DurationMs = &d
			} else {
				rec.Status = "failed"
				t := now
				d := max(int64(0), now.Sub(rec.StartedAt).Milliseconds())
				rec.CompletedAt = &t
				rec.DurationMs = &d
				rec.pushUniqueErrorLocked(reason)
			}
			rec.Finalizing = false
			rec.Finalized = true
			rec.PendingCompletion = nil
			rec.PendingRequests = nil
			rec.mu.Unlock()
			FinalizeTurnArtifacts(rec)
			c.mgr.MarkTurnCompleted(rec)
			rec.closeDone()
		} else {
			rec.mu.Unlock()
		}
	}

	if dirToRemove != "" {
		_ = os.RemoveAll(dirToRemove)
	}
}

func (c *Client) sendRaw(obj any) error {
	data, err := json.Marshal(obj)
	if err != nil {
		return err
	}
	data = append(data, '\n')

	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	c.mu.Lock()
	stdin := c.stdin
	c.mu.Unlock()
	if stdin == nil {
		return errors.New("codex app-server stdin is not writable")
	}
	_, err = stdin.Write(data)
	return err
}

// Notify sends a JSON-RPC 2.0 notification to codex app-server.
func (c *Client) Notify(method string, params any) error {
	return c.sendRaw(map[string]any{
		"method": method,
		"params": params,
	})
}

// Request sends a JSON-RPC 2.0 request to codex app-server and waits for its response.
// If onResponse is non-nil, it executes synchronously in the stdout reader goroutine
// BEFORE the next line is processed (eliminating fast-turn race conditions).
func (c *Client) Request(ctx context.Context, method string, params any, timeout time.Duration, onResponse func(json.RawMessage) error) (json.RawMessage, error) {
	if timeout <= 0 {
		timeout = defaultRequestTimeout
	}

	c.mu.Lock()
	c.touchActivityLocked()
	id := c.nextID
	c.nextID++
	waiter := &rpcWaiter{
		ch:         make(chan rpcResult, 1),
		onResponse: onResponse,
	}
	c.pending[id] = waiter
	c.mu.Unlock()

	if err := c.sendRaw(map[string]any{
		"id":     id,
		"method": method,
		"params": params,
	}); err != nil {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
		return nil, err
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case res := <-waiter.ch:
		return res.raw, res.err
	case <-timer.C:
		c.mu.Lock()
		_, existed := c.pending[id]
		if existed {
			delete(c.pending, id)
		}
		c.mu.Unlock()
		if !existed {
			// handleLine/handleExit/Close already claimed waiter and is running onResponse;
			// wait for it to finish so onResponse cannot race with the caller's defers.
			res := <-waiter.ch
			return res.raw, res.err
		}
		return nil, fmt.Errorf("codex app-server RPC timeout for %s", method)
	case <-ctx.Done():
		c.mu.Lock()
		_, existed := c.pending[id]
		if existed {
			delete(c.pending, id)
		}
		c.mu.Unlock()
		if !existed {
			res := <-waiter.ch
			return res.raw, res.err
		}
		return nil, ctx.Err()
	}
}

type incomingRPC struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func (c *Client) sendMethodNotFound(rawID json.RawMessage, method string) {
	_ = c.sendRaw(map[string]any{
		"id": rawID,
		"error": map[string]any{
			"code":    -32601,
			"message": fmt.Sprintf("MCP bridge does not handle server request: %s", method),
		},
	})
}

func classifyServerRequest(method string) (kind string, supported bool) {
	switch method {
	case "item/commandExecution/requestApproval", "execCommandApproval":
		return "approve_command", true
	case "item/fileChange/requestApproval", "applyPatchApproval":
		return "approve_file_change", true
	case "item/tool/requestUserInput":
		return "user_input", true
	default:
		return "", false
	}
}

func extractCommandString(params map[string]any) string {
	if params == nil {
		return ""
	}
	switch v := params["command"].(type) {
	case string:
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	case []any:
		parts := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok && s != "" {
				parts = append(parts, s)
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, " ")
		}
	}
	if s := strings.TrimSpace(getString(params, "cmd")); s != "" {
		return s
	}
	return ""
}

func (c *Client) clearPendingServerReqsForTurnLocked(rec *TurnRecord) {
	if rec == nil {
		return
	}
	for id, entry := range c.pendingServerReqs {
		if entry.Rec == rec || entry.ThreadID == rec.ThreadID {
			delete(c.pendingServerReqs, id)
		}
	}
}

// MarkInterruptRequested drops pending approval/user-input requests for rec
// and transitions waitingForInput back to inProgress so subsequent polls wait
// for turn/completed instead of waking immediately on stale pending requests.
func (c *Client) MarkInterruptRequested(rec *TurnRecord) {
	if rec == nil {
		return
	}
	c.mu.Lock()
	c.clearPendingServerReqsForTurnLocked(rec)
	c.mu.Unlock()

	rec.mu.Lock()
	if rec.Status == "waitingForInput" && !rec.Finalized {
		rec.Status = "inProgress"
		rec.Phase = "interrupting"
		rec.PendingRequests = nil
	}
	rec.mu.Unlock()
}

func (c *Client) stopAndClearEarlyServerReqsLocked() {
	for tid, list := range c.earlyServerReqsByThread {
		for _, er := range list {
			if er.timer != nil {
				er.timer.Stop()
			}
		}
		delete(c.earlyServerReqsByThread, tid)
	}
}

func (c *Client) clearAllPendingServerReqs() {
	c.mu.Lock()
	clear(c.pendingServerReqs)
	c.stopAndClearEarlyServerReqsLocked()
	c.mu.Unlock()
}

func (c *Client) handleServerRequest(rawID json.RawMessage, method string, params map[string]any) {
	kind, supported := classifyServerRequest(method)
	if !supported {
		c.sendMethodNotFound(rawID, method)
		return
	}

	threadID := getString(params, "threadId")
	if threadID == "" {
		threadID = getString(params, "conversationId")
	}
	turnID := getString(params, "turnId")
	if turnID == "" {
		if turnObj := getMap(params, "turn"); turnObj != nil {
			turnID = getString(turnObj, "id")
		}
	}

	rec := c.resolveTurnForNotification(threadID, turnID)
	if rec != nil && !rec.IsActive() {
		rec = nil
	}
	if rec == nil {
		// If turn/start is in-flight for this client and we know threadID, briefly buffer
		// the request so RegisterTurn can claim it; otherwise immediately reject with -32601.
		if threadID != "" {
			c.mu.Lock()
			hasInflightRPC := len(c.pending) > 0
			if hasInflightRPC {
				epoch := c.startEpoch
				er := &earlyServerReq{
					rawID:  rawID,
					method: method,
					params: params,
				}
				er.timer = time.AfterFunc(2*time.Second, func() {
					c.mu.Lock()
					if c.startEpoch != epoch {
						c.mu.Unlock()
						return
					}
					list := c.earlyServerReqsByThread[threadID]
					found := false
					kept := list[:0]
					for _, item := range list {
						if item == er {
							found = true
							continue
						}
						kept = append(kept, item)
					}
					if len(kept) == 0 {
						delete(c.earlyServerReqsByThread, threadID)
					} else {
						c.earlyServerReqsByThread[threadID] = kept
					}
					c.mu.Unlock()
					if found {
						c.sendMethodNotFound(rawID, method)
					}
				})
				c.earlyServerReqsByThread[threadID] = append(c.earlyServerReqsByThread[threadID], er)
				c.mu.Unlock()
				return
			}
			c.mu.Unlock()
		}
		c.sendMethodNotFound(rawID, method)
		return
	}

	c.attachServerRequestToTurn(rec, rawID, method, kind, threadID, turnID, params)
}

func normalizeRPCID(raw any) string {
	switch v := raw.(type) {
	case nil:
		return ""
	case json.RawMessage:
		trimmed := bytes.TrimSpace(v)
		if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
			return ""
		}
		var s string
		if json.Unmarshal(trimmed, &s) == nil {
			return "s:" + s
		}
		var n int64
		if json.Unmarshal(trimmed, &n) == nil {
			return fmt.Sprintf("n:%d", n)
		}
		var f float64
		if json.Unmarshal(trimmed, &f) == nil {
			if f == math.Trunc(f) {
				return fmt.Sprintf("n:%d", int64(f))
			}
			return fmt.Sprintf("f:%g", f)
		}
		return "r:" + string(trimmed)
	case string:
		if v == "" {
			return ""
		}
		return "s:" + v
	case float64:
		if v == math.Trunc(v) {
			return fmt.Sprintf("n:%d", int64(v))
		}
		return fmt.Sprintf("f:%g", v)
	case int:
		return fmt.Sprintf("n:%d", v)
	case int64:
		return fmt.Sprintf("n:%d", v)
	case json.Number:
		if n, err := v.Int64(); err == nil {
			return fmt.Sprintf("n:%d", n)
		}
		return "r:" + string(v)
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return ""
		}
		return normalizeRPCID(json.RawMessage(b))
	}
}

func (c *Client) attachServerRequestToTurn(rec *TurnRecord, rawID json.RawMessage, method, kind, threadID, turnID string, params map[string]any) {
	secrets := config.CollectSecretsToRedact()
	now := time.Now()
	nowISO := now.UTC().Format(time.RFC3339Nano)

	itemID := getString(params, "itemId")
	if itemID == "" {
		itemID = getString(params, "item_id")
	}
	if itemID == "" {
		itemID = getString(params, "callId")
	}
	grantRoot := getString(params, "grantRoot")
	if grantRoot == "" {
		grantRoot = getString(params, "grant_root")
	}
	var questions any
	if q, ok := params["questions"]; ok && q != nil {
		questions = redactAny(q, secrets)
	}

	// Lock order: c.mu -> rec.mu (never reverse).
	c.mu.Lock()
	rec.mu.Lock()
	if rec.Finalizing || rec.Finalized || !IsActiveStatus(rec.Status) {
		rec.mu.Unlock()
		c.mu.Unlock()
		c.sendMethodNotFound(rawID, method)
		return
	}
	c.nextServerReqID++
	reqID := fmt.Sprintf("req-%d", c.nextServerReqID)
	effTurnID := turnID
	if effTurnID == "" {
		if rec.ActiveTurnID != "" {
			effTurnID = rec.ActiveTurnID
		} else {
			effTurnID = rec.TurnID
		}
	}
	pendingReq := &PendingServerRequest{
		RequestID: reqID,
		Kind:      kind,
		Method:    method,
		ItemID:    itemID,
		Command:   config.RedactText(extractCommandString(params), secrets),
		CWD:       config.RedactText(getString(params, "cwd"), secrets),
		Reason:    config.RedactText(getString(params, "reason"), secrets),
		GrantRoot: config.RedactText(grantRoot, secrets),
		Questions: questions,
		CreatedAt: nowISO,
	}
	c.pendingServerReqs[reqID] = &pendingServerReqEntry{
		RequestID: reqID,
		RawID:     rawID,
		Method:    method,
		Kind:      kind,
		ThreadID:  rec.ThreadID,
		TurnID:    effTurnID,
		Rec:       rec,
	}
	c.touchActivityLocked()

	rec.Status = "waitingForInput"
	rec.Phase = "waiting_for_input"
	rec.LastActivityAt = now
	rec.LastUpdatedAt = nowISO
	rec.PendingRequests = append(rec.PendingRequests, pendingReq)
	rec.mu.Unlock()
	c.mu.Unlock()

	rec.pushActiveRecentEvent("waiting for input: " + kind)
	rec.SignalWake()
	rec.persistNonTerminalSnapshot()
}

// NormalizeUserInputAnswers normalizes user-input answer maps from any of:
//   - { qid: "str" }
//   - { qid: ["a", "b"] }
//   - { qid: { answers: ["a"] } }
//
// into the native codex app-server format { qid: { answers: [...] } }.
func NormalizeUserInputAnswers(raw any) (map[string]map[string][]string, error) {
	rawMap, ok := raw.(map[string]any)
	if !ok || rawMap == nil {
		return nil, errors.New("`answers` must be a JSON object mapping question IDs to answers")
	}
	out := make(map[string]map[string][]string, len(rawMap))
	for qid, val := range rawMap {
		if strings.TrimSpace(qid) == "" {
			return nil, errors.New("`answers` contains an empty question ID")
		}
		var list []string
		switch v := val.(type) {
		case string:
			list = []string{v}
		case []string:
			list = append([]string(nil), v...)
		case []any:
			list = make([]string, 0, len(v))
			for _, item := range v {
				s, ok := item.(string)
				if !ok {
					return nil, fmt.Errorf("`answers[%q]` array elements must be strings", qid)
				}
				list = append(list, s)
			}
		case map[string]any:
			inner, exists := v["answers"]
			if !exists {
				return nil, fmt.Errorf("`answers[%q]` object must contain an `answers` field", qid)
			}
			switch iv := inner.(type) {
			case string:
				list = []string{iv}
			case []string:
				list = append([]string(nil), iv...)
			case []any:
				list = make([]string, 0, len(iv))
				for _, item := range iv {
					s, ok := item.(string)
					if !ok {
						return nil, fmt.Errorf("`answers[%q].answers` elements must be strings", qid)
					}
					list = append(list, s)
				}
			default:
				return nil, fmt.Errorf("`answers[%q].answers` must be a string or string array", qid)
			}
		default:
			return nil, fmt.Errorf("`answers[%q]` must be a string, string array, or {answers: [...]} object", qid)
		}
		out[qid] = map[string][]string{"answers": list}
	}
	return out, nil
}

// RespondToServerRequest answers a pending server-initiated approval or user-input request
// on sessionID, sending the raw JSON-RPC response back to codex app-server and resuming the turn.
func (c *Client) RespondToServerRequest(sessionID, requestID, decision string, rawAnswers any) (resolvedReqID string, remaining int, err error) {
	sessionID = strings.TrimSpace(sessionID)
	requestID = strings.TrimSpace(requestID)
	decision = strings.TrimSpace(decision)

	c.mu.Lock()
	var entry *pendingServerReqEntry
	if requestID == "" {
		var matches []*pendingServerReqEntry
		for _, e := range c.pendingServerReqs {
			if e.ThreadID == sessionID {
				matches = append(matches, e)
			}
		}
		if len(matches) == 0 {
			c.mu.Unlock()
			return "", 0, fmt.Errorf("no pending approval or input request for session %s", sessionID)
		}
		if len(matches) > 1 {
			ids := make([]string, 0, len(matches))
			for _, m := range matches {
				ids = append(ids, m.RequestID)
			}
			sort.Strings(ids)
			c.mu.Unlock()
			return "", 0, fmt.Errorf("multiple pending requests for session %s (%s); specify `request_id`", sessionID, strings.Join(ids, ", "))
		}
		entry = matches[0]
		requestID = entry.RequestID
	} else {
		entry = c.pendingServerReqs[requestID]
		if entry == nil {
			c.mu.Unlock()
			return "", 0, fmt.Errorf("no pending request found for request_id %q", requestID)
		}
		if entry.ThreadID != sessionID {
			c.mu.Unlock()
			return "", 0, fmt.Errorf("request_id %q does not belong to session %s", requestID, sessionID)
		}
	}

	if entry.Rec != nil {
		entry.Rec.mu.Lock()
		closing := entry.Rec.Finalized || entry.Rec.Finalizing || !IsActiveStatus(entry.Rec.Status)
		entry.Rec.mu.Unlock()
		if closing {
			delete(c.pendingServerReqs, requestID)
			c.mu.Unlock()
			return "", 0, fmt.Errorf("turn for session %s is already finalizing or completed", sessionID)
		}
	}

	var resultPayload map[string]any
	switch entry.Kind {
	case "approve_command", "approve_file_change":
		isLegacyReviewDecision := entry.Method == "execCommandApproval" || entry.Method == "applyPatchApproval"
		switch decision {
		case "accept":
			if isLegacyReviewDecision {
				resultPayload = map[string]any{"decision": "approved"}
			} else {
				resultPayload = map[string]any{"decision": "accept"}
			}
		case "acceptForSession":
			if isLegacyReviewDecision {
				resultPayload = map[string]any{"decision": "approved_for_session"}
			} else {
				resultPayload = map[string]any{"decision": "acceptForSession"}
			}
		case "decline":
			if isLegacyReviewDecision {
				resultPayload = map[string]any{"decision": map[string]any{"denied": map[string]any{"rejection": "declined"}}}
			} else {
				resultPayload = map[string]any{"decision": "decline"}
			}
		case "cancel":
			if isLegacyReviewDecision {
				resultPayload = map[string]any{"decision": "abort"}
			} else {
				resultPayload = map[string]any{"decision": "cancel"}
			}
		default:
			c.mu.Unlock()
			return "", 0, fmt.Errorf("`decision` is required for %s (expected one of: accept, acceptForSession, decline, cancel)", entry.Kind)
		}
	case "user_input":
		normalized, nerr := NormalizeUserInputAnswers(rawAnswers)
		if nerr != nil {
			c.mu.Unlock()
			return "", 0, nerr
		}
		resultPayload = map[string]any{"answers": normalized}
	default:
		c.mu.Unlock()
		return "", 0, fmt.Errorf("unsupported pending request kind %q", entry.Kind)
	}

	epoch := c.startEpoch
	delete(c.pendingServerReqs, requestID)
	c.touchActivityLocked()
	c.mu.Unlock()

	if err := c.sendRaw(map[string]any{
		"id":     entry.RawID,
		"result": resultPayload,
	}); err != nil {
		// Re-insert if child is still alive so caller can retry.
		c.mu.Lock()
		if c.startEpoch == epoch && c.isAliveLocked() {
			c.pendingServerReqs[requestID] = entry
		}
		c.mu.Unlock()
		return "", 0, err
	}

	rec := entry.Rec
	if rec != nil {
		now := time.Now()
		rec.mu.Lock()
		if rec.Finalized || rec.Finalizing {
			rec.mu.Unlock()
			return requestID, 0, nil
		}
		kept := rec.PendingRequests[:0]
		for _, pr := range rec.PendingRequests {
			if pr != nil && pr.RequestID == requestID {
				continue
			}
			kept = append(kept, pr)
		}
		rec.PendingRequests = kept
		remaining = len(rec.PendingRequests)
		if remaining == 0 && rec.Status == "waitingForInput" {
			rec.Status = "inProgress"
			rec.Phase = "thinking"
		}
		rec.LastActivityAt = now
		rec.LastUpdatedAt = now.UTC().Format(time.RFC3339Nano)
		rec.mu.Unlock()

		rec.pushActiveRecentEvent(fmt.Sprintf("responded to %s (%s)", entry.Kind, requestID))
		rec.persistNonTerminalSnapshot()
	}

	return requestID, remaining, nil
}

func (c *Client) handleLine(rawLine []byte) {
	trimmed := bytes.TrimSpace(rawLine)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return
	}
	var msg incomingRPC
	if err := json.Unmarshal(trimmed, &msg); err != nil {
		return
	}

	idTrim := bytes.TrimSpace(msg.ID)
	hasID := len(idTrim) > 0 && !bytes.Equal(idTrim, []byte("null"))

	// Response to our RPC request
	if hasID && msg.Method == "" {
		var reqID int64
		if err := json.Unmarshal(idTrim, &reqID); err != nil {
			return
		}
		c.mu.Lock()
		waiter, ok := c.pending[reqID]
		if ok {
			delete(c.pending, reqID)
		}
		c.mu.Unlock()
		if !ok {
			return
		}
		if msg.Error != nil {
			errText := msg.Error.Message
			if errText == "" {
				errText = "RPC error"
			}
			waiter.ch <- rpcResult{err: errors.New(errText)}
			return
		}
		if waiter.onResponse != nil {
			if err := waiter.onResponse(msg.Result); err != nil {
				waiter.ch <- rpcResult{err: err}
				return
			}
		}
		waiter.ch <- rpcResult{raw: msg.Result}
		return
	}

	// Server-initiated request (interactive bridge for approvals/user-input; -32601 for unsupported)
	if hasID && msg.Method != "" {
		rawID := append(json.RawMessage(nil), idTrim...)
		var params map[string]any
		if len(msg.Params) > 0 {
			_ = json.Unmarshal(msg.Params, &params)
		}
		if params == nil {
			params = map[string]any{}
		}
		c.handleServerRequest(rawID, msg.Method, params)
		return
	}

	// Notification
	if msg.Method != "" {
		var params map[string]any
		if len(msg.Params) > 0 {
			_ = json.Unmarshal(msg.Params, &params)
		}
		if params == nil {
			params = map[string]any{}
		}
		c.handleNotification(msg.Method, params)
	}
}

// RegisterTurn registers rec for notification routing and replays any early buffered notifications.
func (c *Client) RegisterTurn(rec *TurnRecord) {
	key := rec.ThreadID + ":" + rec.TurnID
	prefix := rec.ThreadID + ":"

	c.mu.Lock()
	c.turnsByKey.Add(key, rec)
	if activeID := rec.GetActiveTurnID(); activeID != "" && activeID != rec.TurnID {
		c.turnsByKey.Add(rec.ThreadID+":"+activeID, rec)
	}
	c.activeTurnByThread[rec.ThreadID] = rec
	c.touchActivityLocked()

	// Drain all early notification buckets matching rec.ThreadID + ":" (including drifted
	// inner turnIds from review/start) and replay them in exact arrival order.
	var buffered []earlyNotifEvent
	for _, k := range c.earlyNotificationsByKey.Keys() {
		if strings.HasPrefix(k, prefix) {
			if bucket, ok := c.earlyNotificationsByKey.Get(k); ok && bucket != nil {
				buffered = append(buffered, bucket.events...)
			}
			c.earlyNotificationsByKey.Remove(k)
		}
	}

	// Drain any early server-initiated requests buffered for rec.ThreadID before turn/start returned.
	earlyReqs := c.earlyServerReqsByThread[rec.ThreadID]
	delete(c.earlyServerReqsByThread, rec.ThreadID)
	for _, er := range earlyReqs {
		if er.timer != nil {
			er.timer.Stop()
		}
	}
	c.mu.Unlock()

	if len(buffered) > 1 {
		sort.Slice(buffered, func(i, j int) bool {
			return buffered[i].seq < buffered[j].seq
		})
	}

	c.mgr.RecordLatestTurn(rec, c.Gateway)

	for _, ev := range buffered {
		c.handleNotification(ev.method, ev.params)
	}
	for _, er := range earlyReqs {
		kind, supported := classifyServerRequest(er.method)
		if !supported {
			c.sendMethodNotFound(er.rawID, er.method)
			continue
		}
		threadID := getString(er.params, "threadId")
		if threadID == "" {
			threadID = getString(er.params, "conversationId")
		}
		turnID := getString(er.params, "turnId")
		if turnID == "" {
			if turnObj := getMap(er.params, "turn"); turnObj != nil {
				turnID = getString(turnObj, "id")
			}
		}
		c.attachServerRequestToTurn(rec, er.rawID, er.method, kind, threadID, turnID, er.params)
	}
}

// AliasTurnID maps an additional/updated turnId (e.g. inner review turn ID) to rec.
func (c *Client) AliasTurnID(rec *TurnRecord, newTurnID string) {
	if rec == nil || strings.TrimSpace(newTurnID) == "" {
		return
	}
	newTurnID = strings.TrimSpace(newTurnID)
	rec.SetActiveTurnID(newTurnID)
	key := rec.ThreadID + ":" + newTurnID

	c.mu.Lock()
	c.turnsByKey.Add(key, rec)
	c.mu.Unlock()
}

// ForceMarkInterrupted marks an active turn interrupted if app-server did not emit turn/completed.
func (c *Client) ForceMarkInterrupted(rec *TurnRecord) {
	now := time.Now()
	rec.mu.Lock()
	if !IsActiveStatus(rec.Status) || rec.Finalized {
		rec.mu.Unlock()
		return
	}
	if rec.PendingCompletion != nil {
		rec.Status = rec.PendingCompletion.status
		t := rec.PendingCompletion.completedAt
		d := rec.PendingCompletion.durationMs
		rec.CompletedAt = &t
		rec.DurationMs = &d
	} else {
		rec.Status = "interrupted"
		t := now
		d := max(int64(0), now.Sub(rec.StartedAt).Milliseconds())
		rec.CompletedAt = &t
		rec.DurationMs = &d
	}
	rec.Finalizing = false
	rec.Finalized = true
	rec.PendingCompletion = nil
	rec.PendingRequests = nil
	rec.mu.Unlock()

	c.mu.Lock()
	if c.activeTurnByThread[rec.ThreadID] == rec {
		delete(c.activeTurnByThread, rec.ThreadID)
	}
	c.clearPendingServerReqsForTurnLocked(rec)
	c.mu.Unlock()

	FinalizeTurnArtifacts(rec)
	c.mgr.MarkTurnCompleted(rec)
	rec.closeDone()
}

func (c *Client) bufferEarlyNotificationLocked(threadID, turnID, method string, params map[string]any) {
	now := time.Now()
	for _, k := range c.earlyNotificationsByKey.Keys() {
		if bucket, ok := c.earlyNotificationsByKey.Peek(k); ok && now.Sub(bucket.createdAt) > earlyNotifTTL {
			c.earlyNotificationsByKey.Remove(k)
		}
	}
	key := threadID + ":" + turnID
	bucket, ok := c.earlyNotificationsByKey.Get(key)
	if !ok || bucket == nil {
		bucket = &earlyNotifBucket{createdAt: now}
		c.earlyNotificationsByKey.Add(key, bucket)
	}
	if len(bucket.events) < maxEarlyNotifsPerKey {
		c.earlyNotifSeq++
		bucket.events = append(bucket.events, earlyNotifEvent{seq: c.earlyNotifSeq, method: method, params: params})
	}
}

func (c *Client) resolveTurnForNotification(threadID, turnID string) *TurnRecord {
	c.mu.Lock()
	defer c.mu.Unlock()

	if threadID != "" && turnID != "" {
		// Check active turn first so an in-progress turn is never missed due to LRU eviction.
		if active := c.activeTurnByThread[threadID]; active != nil {
			if active.TurnID == turnID || active.GetActiveTurnID() == turnID {
				return active
			}
		}
		if rec, ok := c.turnsByKey.Get(threadID + ":" + turnID); ok && rec != nil {
			return rec
		}
		// Handle review/start inner turnId drift: if an active turn is running on threadID,
		// associate the new turnId with it and update ActiveTurnID so steer/interrupt use it.
		if active := c.activeTurnByThread[threadID]; active != nil && active.IsActive() {
			c.turnsByKey.Add(threadID+":"+turnID, active)
			active.SetActiveTurnID(turnID)
			return active
		}
		return nil
	}
	if threadID != "" {
		if active := c.activeTurnByThread[threadID]; active != nil {
			return active
		}
		return c.mgr.GetLatestTurn(threadID)
	}
	return nil
}

func getString(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	if s, ok := m[key].(string); ok {
		return s
	}
	return ""
}

func getMap(m map[string]any, key string) map[string]any {
	if m == nil {
		return nil
	}
	if sub, ok := m[key].(map[string]any); ok {
		return sub
	}
	return nil
}

func getIntPtr(m map[string]any, keys ...string) *int {
	if m == nil {
		return nil
	}
	for _, k := range keys {
		if raw, ok := m[k]; ok && raw != nil {
			switch v := raw.(type) {
			case float64:
				n := int(v)
				return &n
			case int:
				n := v
				return &n
			case int64:
				n := int(v)
				return &n
			}
		}
	}
	return nil
}

func (c *Client) handleServerRequestResolved(threadID string, params map[string]any) {
	rawReqID, ok := params["requestId"]
	if !ok || rawReqID == nil {
		rawReqID = params["request_id"]
	}
	targetKey := normalizeRPCID(rawReqID)
	if targetKey == "" {
		return
	}

	now := time.Now()
	nowISO := now.UTC().Format(time.RFC3339Nano)

	var targetRec *TurnRecord
	var matchedReqID, matchedKind string
	var updated bool

	// Lock order: c.mu -> rec.mu (never reverse).
	c.mu.Lock()
	c.touchActivityLocked()

	if threadID != "" {
		if early := c.earlyServerReqsByThread[threadID]; len(early) > 0 {
			kept := early[:0]
			for _, er := range early {
				if normalizeRPCID(er.rawID) == targetKey {
					if er.timer != nil {
						er.timer.Stop()
					}
					continue
				}
				kept = append(kept, er)
			}
			if len(kept) == 0 {
				delete(c.earlyServerReqsByThread, threadID)
			} else {
				c.earlyServerReqsByThread[threadID] = kept
			}
		}
	}

	var matchedEntry *pendingServerReqEntry
	for id, entry := range c.pendingServerReqs {
		if threadID != "" && entry.ThreadID != threadID {
			continue
		}
		if normalizeRPCID(entry.RawID) == targetKey {
			matchedEntry = entry
			delete(c.pendingServerReqs, id)
			break
		}
	}

	if matchedEntry != nil {
		matchedReqID = matchedEntry.RequestID
		matchedKind = matchedEntry.Kind
		targetRec = matchedEntry.Rec
		if targetRec == nil && matchedEntry.ThreadID != "" {
			targetRec = c.activeTurnByThread[matchedEntry.ThreadID]
		}
		if targetRec != nil {
			targetRec.mu.Lock()
			if !targetRec.Finalized && !targetRec.Finalizing {
				kept := targetRec.PendingRequests[:0]
				for _, pr := range targetRec.PendingRequests {
					if pr != nil && pr.RequestID == matchedReqID {
						continue
					}
					kept = append(kept, pr)
				}
				targetRec.PendingRequests = kept
				if len(targetRec.PendingRequests) == 0 && targetRec.Status == "waitingForInput" {
					targetRec.Status = "inProgress"
					targetRec.Phase = "thinking"
				}
				targetRec.LastActivityAt = now
				targetRec.LastUpdatedAt = nowISO
				updated = true
			}
			targetRec.mu.Unlock()
		}
	}
	c.mu.Unlock()

	if updated && targetRec != nil {
		targetRec.pushActiveRecentEvent(fmt.Sprintf("server request resolved (%s: %s)", matchedKind, matchedReqID))
		targetRec.SignalWake()
		targetRec.persistNonTerminalSnapshot()
	}
}

func (c *Client) handleNotification(method string, params map[string]any) {
	threadID := getString(params, "threadId")
	if threadID == "" {
		threadID = getString(params, "conversationId")
	}
	turnID := getString(params, "turnId")
	if turnID == "" {
		if turnObj := getMap(params, "turn"); turnObj != nil {
			turnID = getString(turnObj, "id")
		}
	}

	if method == "serverRequest/resolved" {
		c.handleServerRequestResolved(threadID, params)
		return
	}

	rec := c.resolveTurnForNotification(threadID, turnID)
	if rec == nil {
		if threadID != "" && turnID != "" {
			c.mu.Lock()
			c.bufferEarlyNotificationLocked(threadID, turnID, method, params)
			c.mu.Unlock()
		}
		return
	}

	c.mu.Lock()
	c.touchActivityLocked()
	c.mu.Unlock()

	now := time.Now()
	rec.mu.Lock()
	rec.LastActivityAt = now
	rec.mu.Unlock()

	switch method {
	case "turn/started":
		if turnID != "" {
			c.AliasTurnID(rec, turnID)
		}
		rec.mu.Lock()
		if rec.Phase == "starting" {
			rec.Phase = "thinking"
		}
		rec.mu.Unlock()

	case "item/agentMessage/delta":
		delta := getString(params, "delta")
		if delta != "" {
			rec.mu.Lock()
			if len(rec.DeltaBuffer) < config.MaxOutputChars*2 {
				rec.DeltaBuffer += delta
			}
			rec.Phase = "streaming_answer"
			rec.updateAnswerCharsLocked()
			rec.mu.Unlock()
		}

	case "item/reasoning/summaryPartAdded":
		rec.mu.Lock()
		if rec.Phase != "running_cmd" {
			rec.Phase = "thinking"
		}
		rec.mu.Unlock()

	case "item/started":
		item := getMap(params, "item")
		if item == nil {
			return
		}
		itemType := getString(item, "type")
		if itemType == "commandExecution" {
			cmdStr := getString(item, "command")
			if cmdStr != "" {
				cmdPreview := config.TruncateInline(cmdStr, 120)
				rec.mu.Lock()
				rec.Phase = "running_cmd"
				rec.ActiveCmd = config.TruncateInline(cmdStr, 100)
				rec.LastCommand = cmdPreview
				rec.mu.Unlock()
				rec.PushRecentEvent("cmd start: " + cmdPreview)
			}
		} else if itemType == "reasoning" {
			rec.mu.Lock()
			if rec.Phase != "running_cmd" {
				rec.Phase = "thinking"
			}
			rec.mu.Unlock()
		}

	case "item/completed":
		item := getMap(params, "item")
		if item == nil {
			return
		}
		switch getString(item, "type") {
		case "agentMessage":
			if txt := strings.TrimSpace(getString(item, "text")); txt != "" {
				rec.mu.Lock()
				rec.LastAgentMessage = txt
				rec.Phase = "streaming_answer"
				rec.updateAnswerCharsLocked()
				rec.mu.Unlock()
			}
		case "exitedReviewMode":
			if rev := strings.TrimSpace(getString(item, "review")); rev != "" {
				rec.mu.Lock()
				rec.ReviewText = rev
				rec.Phase = "streaming_answer"
				rec.updateAnswerCharsLocked()
				rec.mu.Unlock()
				rec.PushRecentEvent("review completed")
			}
		case "commandExecution":
			exitCode := getIntPtr(item, "exitCode", "exit_code")
			cmdFull := config.TruncateInline(getString(item, "command"), 200)
			status := getString(item, "status")
			entry := CommandEntry{
				Command:  cmdFull,
				ExitCode: exitCode,
				Status:   status,
			}
			failed := (exitCode != nil && *exitCode != 0) || status == "failed"

			rec.mu.Lock()
			rec.TotalCommandCount++
			rec.LastCommand = config.TruncateInline(cmdFull, 120)
			rec.ActiveCmd = ""
			rec.Phase = "thinking"
			if failed {
				rec.FailedCommandCount++
				if len(rec.FailedCommands) >= 20 {
					rec.FailedCommands = rec.FailedCommands[1:]
				}
				rec.FailedCommands = append(rec.FailedCommands, entry)
			}
			if len(rec.Commands) < config.MaxEventsSummary {
				rec.Commands = append(rec.Commands, entry)
			}
			rec.mu.Unlock()

			codeLabel := status
			if exitCode != nil {
				codeLabel = fmt.Sprintf("%d", *exitCode)
			}
			rec.PushRecentEvent(fmt.Sprintf("cmd done (%s): %s", codeLabel, config.TruncateInline(cmdFull, 100)))

		case "fileChange":
			if changes, ok := item["changes"].([]any); ok {
				for _, rawCh := range changes {
					chMap, ok := rawCh.(map[string]any)
					if !ok {
						continue
					}
					rec.mu.Lock()
					fc := rec.upsertFileChangeLocked(getString(chMap, "path"), chMap["kind"])
					rec.mu.Unlock()
					if fc != nil {
						rec.PushRecentEvent(fmt.Sprintf("file %s: %s", fc.Kind, fc.Path))
					}
				}
			}

		case "contextCompaction":
			rec.mu.Lock()
			rec.CompactedCount++
			rec.mu.Unlock()
			rec.PushRecentEvent("remote context compaction completed")
		}

	case "thread/compacted":
		rec.mu.Lock()
		rec.CompactedCount++
		rec.mu.Unlock()
		rec.PushRecentEvent("thread compacted")

	case "thread/tokenUsage/updated":
		if tu, ok := params["tokenUsage"]; ok && tu != nil {
			rec.mu.Lock()
			rec.Usage = tu
			rec.mu.Unlock()
		}

	case "error":
		var msg string
		if errObj := getMap(params, "error"); errObj != nil {
			msg = getString(errObj, "message")
		}
		if msg == "" {
			msg = getString(params, "message")
		}
		if msg != "" {
			willRetry, _ := params["willRetry"].(bool)
			if willRetry {
				rec.PushRecentEvent("retrying: " + config.TruncateInline(msg, 140))
			} else {
				rec.PushUniqueError(msg)
			}
		}

	case "turn/completed":
		turnObj := getMap(params, "turn")
		completedStatus := getString(turnObj, "status")
		if completedStatus == "" {
			completedStatus = "completed"
		}
		completedAt := time.Now()
		var durationMs int64
		if rawDur, ok := turnObj["durationMs"].(float64); ok && rawDur >= 0 {
			durationMs = int64(rawDur)
		} else {
			rec.mu.Lock()
			durationMs = max(int64(0), completedAt.Sub(rec.StartedAt).Milliseconds())
			rec.mu.Unlock()
		}

		rec.mu.Lock()
		if rec.Finalizing || rec.Finalized || !IsActiveStatus(rec.Status) {
			rec.mu.Unlock()
			return
		}
		if errObj := getMap(turnObj, "error"); errObj != nil {
			if emsg := getString(errObj, "message"); emsg != "" {
				rec.pushUniqueErrorLocked(emsg)
			}
		}
		if items, ok := turnObj["items"].([]any); ok {
			for _, rawItem := range items {
				it, ok := rawItem.(map[string]any)
				if !ok {
					continue
				}
				switch getString(it, "type") {
				case "agentMessage":
					if txt := strings.TrimSpace(getString(it, "text")); txt != "" {
						rec.LastAgentMessage = txt
					}
				case "exitedReviewMode":
					if rev := strings.TrimSpace(getString(it, "review")); rev != "" {
						rec.ReviewText = rev
					}
				}
			}
		}
		rec.updateAnswerCharsLocked()

		needGitSummary := rec.Tool != "review" && rec.CWD != ""
		cwd := rec.CWD
		if needGitSummary {
			rec.Finalizing = true
			rec.PendingRequests = nil
			if rec.Status == "waitingForInput" {
				rec.Status = "inProgress"
			}
			rec.Phase = "finalizing"
			rec.PendingCompletion = &pendingCompletion{
				status:      completedStatus,
				completedAt: completedAt,
				durationMs:  durationMs,
			}
		}
		rec.mu.Unlock()

		if needGitSummary {
			c.mu.Lock()
			c.clearPendingServerReqsForTurnLocked(rec)
			c.mu.Unlock()
		}

		completeTurn := func() {
			rec.mu.Lock()
			if rec.Finalized || !IsActiveStatus(rec.Status) {
				rec.mu.Unlock()
				return
			}
			rec.Status = completedStatus
			t := completedAt
			d := durationMs
			rec.CompletedAt = &t
			rec.DurationMs = &d
			rec.Finalizing = false
			rec.Finalized = true
			rec.PendingCompletion = nil
			rec.PendingRequests = nil
			rec.mu.Unlock()

			c.mu.Lock()
			if c.activeTurnByThread[rec.ThreadID] == rec {
				delete(c.activeTurnByThread, rec.ThreadID)
			}
			c.clearPendingServerReqsForTurnLocked(rec)
			c.mu.Unlock()

			FinalizeTurnArtifacts(rec)
			c.mgr.MarkTurnCompleted(rec)
			rec.closeDone()
		}

		if needGitSummary {
			go func() {
				summary := CollectGitSummary(cwd)
				if summary != nil {
					rec.mu.Lock()
					if !rec.Finalized {
						rec.GitSummary = summary
					}
					rec.mu.Unlock()
				}
				completeTurn()
			}()
		} else {
			completeTurn()
		}
	}
}

func (c *Client) detachStateLocked() closeCleanup {
	c.startEpoch++
	if c.idleTimer != nil {
		c.idleTimer.Stop()
		c.idleTimer = nil
	}
	activeTurns := make([]*TurnRecord, 0, len(c.activeTurnByThread))
	for _, rec := range c.activeTurnByThread {
		activeTurns = append(activeTurns, rec)
	}
	cleanup := closeCleanup{
		oldCmd:      c.cmd,
		oldStdin:    c.stdin,
		oldPID:      c.pid,
		oldTmpDir:   c.tmpDir,
		pending:     c.pending,
		activeTurns: activeTurns,
	}
	c.cmd = nil
	c.stdin = nil
	c.pid = 0
	c.tmpDir = ""
	c.pending = make(map[int64]*rpcWaiter)
	clear(c.pendingServerReqs)
	c.stopAndClearEarlyServerReqsLocked()
	clear(c.activeTurnByThread)
	c.turnsByKey.Purge()
	c.earlyNotificationsByKey.Purge()
	return cleanup
}

func (c *Client) finishClose(cleanup closeCleanup, reason string) {
	c.mgr.clearLoadedThreads(c.ClientKey)

	closeErr := errors.New(reason)
	for _, waiter := range cleanup.pending {
		select {
		case waiter.ch <- rpcResult{err: closeErr}:
		default:
		}
	}

	now := time.Now()
	for _, rec := range cleanup.activeTurns {
		rec.mu.Lock()
		if IsActiveStatus(rec.Status) && !rec.Finalized {
			if rec.PendingCompletion != nil {
				rec.Status = rec.PendingCompletion.status
				t := rec.PendingCompletion.completedAt
				d := rec.PendingCompletion.durationMs
				rec.CompletedAt = &t
				rec.DurationMs = &d
			} else {
				rec.Status = "failed"
				t := now
				d := max(int64(0), now.Sub(rec.StartedAt).Milliseconds())
				rec.CompletedAt = &t
				rec.DurationMs = &d
				rec.pushUniqueErrorLocked(reason)
			}
			rec.Finalizing = false
			rec.Finalized = true
			rec.PendingCompletion = nil
			rec.PendingRequests = nil
			rec.mu.Unlock()
			FinalizeTurnArtifacts(rec)
			c.mgr.MarkTurnCompleted(rec)
			rec.closeDone()
		} else {
			rec.mu.Unlock()
		}
	}

	if cleanup.oldStdin != nil {
		_ = cleanup.oldStdin.Close()
	}
	if cleanup.oldCmd != nil && cleanup.oldPID > 0 {
		killProcessGroup(cleanup.oldPID, syscall.SIGTERM)
	}
	if cleanup.oldTmpDir != "" {
		_ = os.RemoveAll(cleanup.oldTmpDir)
	}
}

// Close terminates the child process group and cleans up pending requests, active turns, and temp files.
func (c *Client) Close() {
	c.mu.Lock()
	c.closed = true
	cleanup := c.detachStateLocked()
	c.mu.Unlock()

	c.finishClose(cleanup, "codex app-server closed")
}

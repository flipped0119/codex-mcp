// Package persistence provides per-session serialized async disk persistence
// (.ndjson event streams + atomic .latest.json snapshots), process liveness
// checks, and SSRF-guarded HMAC-SHA256 webhook delivery.
package persistence

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/flipped0119/codex-mcp/internal/config"
)

const eventRetention = 7 * 24 * time.Hour

var safeSessionIDRe = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

var (
	stateDirMu     sync.Mutex
	sweptStateDirs = make(map[string]bool)
	tmpSeq         atomic.Uint64
)

type writeJob struct {
	fn   func()
	done chan struct{}
}

type sessionQueue struct {
	mu      sync.Mutex
	jobs    []writeJob
	running bool
}

var (
	queuesMu    sync.Mutex
	writeQueues = make(map[string]*sessionQueue)
)

func ensureStateRunsDir() string {
	dir := config.StateRunsDir()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return dir
	}

	stateDirMu.Lock()
	alreadySwept := sweptStateDirs[dir]
	if !alreadySwept {
		sweptStateDirs[dir] = true
	}
	stateDirMu.Unlock()

	if !alreadySwept {
		go sweepExpiredFiles(dir)
	}
	return dir
}

func sweepExpiredFiles(dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	cutoff := time.Now().Add(-eventRetention)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		full := filepath.Join(dir, entry.Name())
		info, err := entry.Info()
		if err != nil {
			continue
		}
		if info.Mode().IsRegular() && info.ModTime().Before(cutoff) {
			_ = os.Remove(full)
		}
	}
}

// StatePathsForSession validates sessionID and returns its .ndjson and .latest.json paths.
func StatePathsForSession(sessionID string) (ndjsonPath, latestPath string, ok bool) {
	if !safeSessionIDRe.MatchString(sessionID) {
		return "", "", false
	}
	dir := config.StateRunsDir()
	return filepath.Join(dir, sessionID+".ndjson"), filepath.Join(dir, sessionID+".latest.json"), true
}

func enqueueSessionWrite(sessionID string, fn func()) <-chan struct{} {
	done := make(chan struct{})
	queuesMu.Lock()
	q, ok := writeQueues[sessionID]
	if !ok {
		q = &sessionQueue{}
		writeQueues[sessionID] = q
	}
	q.mu.Lock()
	q.jobs = append(q.jobs, writeJob{fn: fn, done: done})
	shouldStart := !q.running
	if shouldStart {
		q.running = true
	}
	q.mu.Unlock()
	queuesMu.Unlock()

	if shouldStart {
		go runSessionQueue(sessionID, q)
	}
	return done
}

func runSessionQueue(sessionID string, q *sessionQueue) {
	for {
		q.mu.Lock()
		if len(q.jobs) == 0 {
			q.running = false
			q.mu.Unlock()

			queuesMu.Lock()
			q.mu.Lock()
			if len(q.jobs) == 0 && !q.running {
				if writeQueues[sessionID] == q {
					delete(writeQueues, sessionID)
				}
				q.mu.Unlock()
				queuesMu.Unlock()
				return
			}
			// A job arrived between unlocking q and acquiring queuesMu.
			if !q.running && len(q.jobs) > 0 {
				q.running = true
				q.mu.Unlock()
				queuesMu.Unlock()
				continue
			}
			q.mu.Unlock()
			queuesMu.Unlock()
			return
		}
		job := q.jobs[0]
		q.jobs = q.jobs[1:]
		q.mu.Unlock()

		job.fn()
		close(job.done)
	}
}

// HasPendingWrite reports whether sessionID currently has queued or running disk writes.
func HasPendingWrite(sessionID string) bool {
	queuesMu.Lock()
	_, ok := writeQueues[sessionID]
	queuesMu.Unlock()
	return ok
}

// FlushSessionPersistence waits until all previously queued writes for sessionID complete.
func FlushSessionPersistence(sessionID string) {
	FlushSessionPersistenceTimeout(sessionID, 0)
}

// FlushSessionPersistenceTimeout waits up to timeout (0 = unbounded) for all previously
// queued async writes for sessionID to complete. Reports true if flushed before timeout.
func FlushSessionPersistenceTimeout(sessionID string, timeout time.Duration) bool {
	queuesMu.Lock()
	q, ok := writeQueues[sessionID]
	if !ok {
		queuesMu.Unlock()
		return true
	}
	done := make(chan struct{})
	q.mu.Lock()
	q.jobs = append(q.jobs, writeJob{fn: func() {}, done: done})
	shouldStart := !q.running
	if shouldStart {
		q.running = true
	}
	q.mu.Unlock()
	queuesMu.Unlock()

	if shouldStart {
		go runSessionQueue(sessionID, q)
	}
	if timeout <= 0 {
		<-done
		return true
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

// AppendDiskEvent appends a timestamped, secret-redacted JSON event line to sessionID.ndjson asynchronously.
func AppendDiskEvent(sessionID string, eventObj map[string]any) <-chan struct{} {
	ndjsonPath, _, ok := StatePathsForSession(sessionID)
	if !ok {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	record := make(map[string]any, len(eventObj)+1)
	record["ts"] = time.Now().UTC().Format(time.RFC3339Nano)
	for k, v := range eventObj {
		record[k] = v
	}
	raw, err := json.Marshal(record)
	if err != nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	line := config.RedactText(string(raw)) + "\n"
	return enqueueSessionWrite(sessionID, func() {
		ensureStateRunsDir()
		f, err := os.OpenFile(ndjsonPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return
		}
		_, _ = f.WriteString(line)
		_ = f.Close()
	})
}

func atomicWriteLatest(latestPath string, body string) {
	ensureStateRunsDir()
	seq := tmpSeq.Add(1)
	tmpPath := fmt.Sprintf("%s.%d.%d.%d.tmp", latestPath, os.Getpid(), time.Now().UnixMilli(), seq)
	if err := os.WriteFile(tmpPath, []byte(body+"\n"), 0o600); err != nil {
		_ = os.Remove(tmpPath)
		return
	}
	if err := os.Rename(tmpPath, latestPath); err != nil {
		_ = os.Remove(tmpPath)
	}
}

// WriteDiskLatest queues an atomic redacted write to sessionID.latest.json.
func WriteDiskLatest(sessionID string, payloadObj any) <-chan struct{} {
	_, latestPath, ok := StatePathsForSession(sessionID)
	if !ok {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	raw, err := json.MarshalIndent(payloadObj, "", "  ")
	if err != nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	body := config.RedactText(string(raw))
	return enqueueSessionWrite(sessionID, func() {
		atomicWriteLatest(latestPath, body)
	})
}

// WriteDiskLatestLazy queues a callback on sessionID's serialized persistence queue
// that constructs the payload inside the worker. If build returns nil, the write is skipped.
func WriteDiskLatestLazy(sessionID string, build func() any) <-chan struct{} {
	_, latestPath, ok := StatePathsForSession(sessionID)
	if !ok || build == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	return enqueueSessionWrite(sessionID, func() {
		payloadObj := build()
		if payloadObj == nil {
			return
		}
		raw, err := json.MarshalIndent(payloadObj, "", "  ")
		if err != nil {
			return
		}
		body := config.RedactText(string(raw))
		atomicWriteLatest(latestPath, body)
	})
}

// WriteDiskLatestSync synchronously writes an atomic redacted snapshot to sessionID.latest.json.
func WriteDiskLatestSync(sessionID string, payloadObj any) {
	_, latestPath, ok := StatePathsForSession(sessionID)
	if !ok {
		return
	}
	raw, err := json.MarshalIndent(payloadObj, "", "  ")
	if err != nil {
		return
	}
	body := config.RedactText(string(raw))
	atomicWriteLatest(latestPath, body)
}

// ReadDiskLatest reads and decodes sessionID.latest.json from disk.
func ReadDiskLatest(sessionID string) map[string]any {
	_, latestPath, ok := StatePathsForSession(sessionID)
	if !ok {
		return nil
	}
	data, err := os.ReadFile(latestPath)
	if err != nil {
		return nil
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		return nil
	}
	return out
}

// CountDiskTurnStarts counts recorded `turn_started` events in sessionID.ndjson.
// If the NDJSON file does not exist but sessionID.latest.json does, it returns 1.
func CountDiskTurnStarts(sessionID string) int {
	ndjsonPath, latestPath, ok := StatePathsForSession(sessionID)
	if !ok {
		return 0
	}
	data, err := os.ReadFile(ndjsonPath)
	if err == nil {
		count := 0
		for _, line := range strings.Split(string(data), "\n") {
			trimmed := strings.TrimSpace(line)
			if trimmed == "" || !strings.Contains(trimmed, `"turn_started"`) {
				continue
			}
			var ev struct {
				Type string `json:"type"`
			}
			if json.Unmarshal([]byte(trimmed), &ev) == nil && ev.Type == "turn_started" {
				count++
			}
		}
		if count > 0 {
			return count
		}
	}
	if _, err := os.Stat(latestPath); err == nil {
		return 1
	}
	return 0
}

// IsProcessAlive reports whether a POSIX process with pid exists.
func IsProcessAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	if err == nil || errors.Is(err, syscall.EPERM) {
		return true
	}
	return false
}

// ─── SSRF-guarded HMAC-SHA256 Webhook Delivery ──────────────────────────────

// WebhookDelivery records the outcome of a webhook callback attempt.
type WebhookDelivery struct {
	OK       bool   `json:"ok"`
	Status   int    `json:"status,omitempty"`
	Error    string `json:"error,omitempty"`
	Attempts int    `json:"attempts"`
}

func allowedWebhookHosts() map[string]bool {
	hosts := make(map[string]bool)
	for _, item := range strings.Split(os.Getenv("CODEX_MCP_WEBHOOK_ALLOW_HOSTS"), ",") {
		trimmed := strings.ToLower(strings.TrimSpace(item))
		if trimmed != "" {
			hosts[trimmed] = true
		}
	}
	if defURL := strings.TrimSpace(os.Getenv("CODEX_MCP_DEFAULT_WEBHOOK_URL")); defURL != "" {
		if u, err := url.Parse(defURL); err == nil && u.Hostname() != "" {
			hosts[strings.ToLower(u.Hostname())] = true
		}
	}
	return hosts
}

// ResolveAndValidateWebhookURL validates a webhook URL against the SSRF allowlist.
func ResolveAndValidateWebhookURL(rawURL string) (string, error) {
	candidate := strings.TrimSpace(rawURL)
	if candidate == "" {
		candidate = strings.TrimSpace(os.Getenv("CODEX_MCP_DEFAULT_WEBHOOK_URL"))
	}
	if candidate == "" {
		return "", nil
	}
	parsed, err := url.Parse(candidate)
	if err != nil || parsed.Host == "" {
		return "", fmt.Errorf("Invalid webhook_url: %s", candidate)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", fmt.Errorf("webhook_url must use http:// or https://")
	}
	host := strings.ToLower(parsed.Hostname())
	allowed := allowedWebhookHosts()
	if !config.IsLoopbackHostname(host) && !allowed[host] {
		return "", fmt.Errorf("webhook_url host %q is not allowed (allow loopback or set CODEX_MCP_WEBHOOK_ALLOW_HOSTS)", host)
	}
	return parsed.String(), nil
}

// DeliverWebhookCallback posts a turn completion callback with optional HMAC-SHA256 signature.
func DeliverWebhookCallback(webhookURL, status, threadID, turnID string, payloadObj map[string]any) *WebhookDelivery {
	if webhookURL == "" {
		return nil
	}
	envelope := make(map[string]any, len(payloadObj)+2)
	for k, v := range payloadObj {
		envelope[k] = v
	}
	envelope["event"] = "turn." + status
	envelope["sent_at"] = time.Now().UTC().Format(time.RFC3339Nano)

	raw, err := json.Marshal(envelope)
	if err != nil {
		return &WebhookDelivery{OK: false, Error: err.Error(), Attempts: 0}
	}
	body := config.RedactText(string(raw))

	var signature string
	if secret := config.ReadWebhookSecret(); secret != "" {
		mac := hmac.New(sha256.New, []byte(secret))
		_, _ = mac.Write([]byte(body))
		signature = "sha256=" + hex.EncodeToString(mac.Sum(nil))
	}

	// Refuse all HTTP redirects so a loopback/allowlisted endpoint cannot redirect
	// the POST body and X-Codex-Signature-256 header to a disallowed SSRF target.
	client := &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	var lastResult *WebhookDelivery

	for attempt := 1; attempt <= 2; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, webhookURL, bytes.NewBufferString(body))
		if err != nil {
			cancel()
			lastResult = &WebhookDelivery{OK: false, Error: err.Error(), Attempts: attempt}
			break
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Codex-Event", "turn."+status)
		req.Header.Set("X-Codex-Session-Id", threadID)
		req.Header.Set("X-Codex-Turn-Id", turnID)
		if signature != "" {
			req.Header.Set("X-Codex-Signature-256", signature)
		}

		resp, err := client.Do(req)
		cancel()
		if err != nil {
			lastResult = &WebhookDelivery{OK: false, Error: err.Error(), Attempts: attempt}
		} else {
			_ = resp.Body.Close()
			ok := resp.StatusCode >= 200 && resp.StatusCode < 300
			errMsg := ""
			if resp.StatusCode >= 300 && resp.StatusCode < 400 {
				errMsg = fmt.Sprintf("webhook redirect (%d) refused", resp.StatusCode)
			}
			lastResult = &WebhookDelivery{OK: ok, Status: resp.StatusCode, Error: errMsg, Attempts: attempt}
			if ok || resp.StatusCode < 500 {
				break
			}
		}
		if attempt < 2 {
			time.Sleep(800 * time.Millisecond)
		}
	}

	AppendDiskEvent(threadID, map[string]any{
		"type":     "webhook_delivery",
		"turn_id":  turnID,
		"delivery": lastResult,
	})
	return lastResult
}

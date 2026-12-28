package persistence

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestAsyncSerializedNDJSONAtomicLatestAndSyncFlush(t *testing.T) {
	runsDir := t.TempDir()
	t.Setenv("CODEX_MCP_STATE_DIR", runsDir)
	t.Setenv("CODEX_MCP_WEBHOOK_SECRET", "top-secret-token-999999")

	// Reject path traversal session IDs.
	if _, _, ok := StatePathsForSession("../escape"); ok {
		t.Fatal("expected traversal session ID to be rejected")
	}

	sid := "thr-persist-test-1"
	for i := 1; i <= 20; i++ {
		AppendDiskEvent(sid, map[string]any{
			"seq":   i,
			"event": "step with top-secret-token-999999",
		})
	}
	WriteDiskLatest(sid, map[string]any{
		"status": "inProgress",
		"secret": "top-secret-token-999999",
	})
	FlushSessionPersistence(sid)

	ndjsonPath, latestPath, ok := StatePathsForSession(sid)
	if !ok {
		t.Fatal("expected valid state paths")
	}
	rawLines, err := os.ReadFile(ndjsonPath)
	if err != nil {
		t.Fatalf("read ndjson: %v", err)
	}
	if strings.Contains(string(rawLines), "top-secret-token-999999") {
		t.Fatal("secret leaked into ndjson file")
	}
	lines := strings.Split(strings.TrimSpace(string(rawLines)), "\n")
	if len(lines) != 20 {
		t.Fatalf("expected 20 serialized ndjson lines, got %d", len(lines))
	}
	for i, line := range lines {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("line %d invalid json: %v", i, err)
		}
		if int(rec["seq"].(float64)) != i+1 {
			t.Fatalf("out-of-order ndjson write: line %d has seq %v", i, rec["seq"])
		}
	}

	latest := ReadDiskLatest(sid)
	if latest == nil || latest["status"] != "inProgress" || latest["secret"] != "[REDACTED]" {
		t.Fatalf("unexpected latest.json: %#v", latest)
	}

	// Sync overwrite
	WriteDiskLatestSync(sid, map[string]any{"status": "interrupted"})
	if _, err := os.Stat(latestPath); err != nil {
		t.Fatalf("latestPath missing: %v", err)
	}
	latest2 := ReadDiskLatest(sid)
	if latest2 == nil || latest2["status"] != "interrupted" {
		t.Fatalf("expected interrupted from sync write, got %#v", latest2)
	}
}

func TestIsProcessAlive(t *testing.T) {
	if !IsProcessAlive(os.Getpid()) {
		t.Fatal("expected current process PID to be alive")
	}
	if IsProcessAlive(0) || IsProcessAlive(-1) {
		t.Fatal("expected non-positive PIDs to report not alive")
	}

	// Spawn a short-lived process, wait for it to exit, verify IsProcessAlive returns false.
	cmd := exec.Command("/bin/sh", "-c", "exit 0")
	if err := cmd.Start(); err != nil {
		t.Fatalf("spawn child: %v", err)
	}
	pid := cmd.Process.Pid
	_ = cmd.Wait()
	if IsProcessAlive(pid) {
		t.Fatalf("expected exited child PID %d to be dead", pid)
	}
}

func TestWebhookSSRFAndHMACSignature(t *testing.T) {
	runsDir := t.TempDir()
	t.Setenv("CODEX_MCP_STATE_DIR", runsDir)
	t.Setenv("CODEX_MCP_WEBHOOK_ALLOW_HOSTS", "")
	t.Setenv("CODEX_MCP_DEFAULT_WEBHOOK_URL", "")

	// SSRF rejection (remote hosts, private non-loopback IPs, non-http schemes)
	privA := netip.AddrFrom4([4]byte{10, 0, 0, 5}).String()
	privB := netip.AddrFrom4([4]byte{192, 168, 1, 10}).String()
	for _, bad := range []string{
		"https://evil.example.com/hook",
		"http://" + privA + ":8080/hook",
		"http://" + privB + "/hook",
		"file:///etc/passwd",
	} {
		if _, err := ResolveAndValidateWebhookURL(bad); err == nil {
			t.Fatalf("expected SSRF rejection for %q", bad)
		}
	}
	for _, good := range []string{
		"http://127.0.0.1:9999/cb",
		"http://localhost:9999/cb",
		"http://[::1]:9999/cb",
	} {
		if got, err := ResolveAndValidateWebhookURL(good); err != nil || got != good {
			t.Fatalf("expected loopback %q allowed, got %q err=%v", good, got, err)
		}
	}

	t.Setenv("CODEX_MCP_WEBHOOK_ALLOW_HOSTS", "hooks.allowed.test")
	if got, err := ResolveAndValidateWebhookURL("https://hooks.allowed.test/cb"); err != nil || got == "" {
		t.Fatalf("expected allowlisted host allowed, got %q err=%v", got, err)
	}

	// HMAC-SHA256 via secret file (takes precedence over inline env) + retry on 500 -> 200
	fileSecret := "whsec-file-signing-key-987654"
	secretFile := filepath.Join(runsDir, "webhook.secret")
	if err := os.WriteFile(secretFile, []byte(fileSecret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CODEX_MCP_WEBHOOK_SECRET", "whsec-inline-overridden-111111")
	t.Setenv("CODEX_MCP_WEBHOOK_SECRET_FILE", secretFile)

	var attempts atomic.Int32
	var gotSig, gotEvent, gotSession, gotTurn, gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		raw, _ := io.ReadAll(r.Body)
		r.Body.Close()
		if n == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		gotSig = r.Header.Get("X-Codex-Signature-256")
		gotEvent = r.Header.Get("X-Codex-Event")
		gotSession = r.Header.Get("X-Codex-Session-Id")
		gotTurn = r.Header.Get("X-Codex-Turn-Id")
		gotBody = string(raw)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	delivery := DeliverWebhookCallback(srv.URL, "completed", "thr-wh-1", "turn-wh-1", map[string]any{
		"ok":     true,
		"answer": "done with " + fileSecret,
	})
	FlushSessionPersistence("thr-wh-1")

	if delivery == nil || !delivery.OK || delivery.Status != 200 || delivery.Attempts != 2 {
		t.Fatalf("unexpected delivery result: %#v", delivery)
	}
	if gotEvent != "turn.completed" || gotSession != "thr-wh-1" || gotTurn != "turn-wh-1" {
		t.Fatalf("unexpected headers: event=%q session=%q turn=%q", gotEvent, gotSession, gotTurn)
	}
	if strings.Contains(gotBody, fileSecret) {
		t.Fatalf("webhook secret leaked in body: %q", gotBody)
	}
	mac := hmac.New(sha256.New, []byte(fileSecret))
	_, _ = mac.Write([]byte(gotBody))
	wantSig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if gotSig != wantSig {
		t.Fatalf("HMAC mismatch: got %q, want %q", gotSig, wantSig)
	}
}

func TestSweepExpiredFiles(t *testing.T) {
	dir := t.TempDir()
	oldFile := filepath.Join(dir, "old.ndjson")
	freshFile := filepath.Join(dir, "fresh.ndjson")
	if err := os.WriteFile(oldFile, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(freshFile, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	oldTime := time.Now().Add(-8 * 24 * time.Hour)
	if err := os.Chtimes(oldFile, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	sweepExpiredFiles(dir)

	if _, err := os.Stat(oldFile); !os.IsNotExist(err) {
		t.Fatalf("expected old file to be removed, stat err=%v", err)
	}
	if _, err := os.Stat(freshFile); err != nil {
		t.Fatalf("expected fresh file to remain, stat err=%v", err)
	}
}

func TestWebhookRefusesRedirects(t *testing.T) {
	runsDir := t.TempDir()
	t.Setenv("CODEX_MCP_STATE_DIR", runsDir)
	t.Setenv("CODEX_MCP_WEBHOOK_SECRET", "whsec-redirect-test-secret-1234")
	t.Setenv("CODEX_MCP_WEBHOOK_SECRET_FILE", "")

	var targetHits atomic.Int32
	targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer targetSrv.Close()

	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, targetSrv.URL+"/stolen", http.StatusTemporaryRedirect)
	}))
	defer redirSrv.Close()

	delivery := DeliverWebhookCallback(redirSrv.URL+"/redir", "completed", "thr-redir-1", "turn-redir-1", map[string]any{
		"ok": true,
	})
	FlushSessionPersistence("thr-redir-1")

	if targetHits.Load() != 0 {
		t.Fatalf("SSRF redirect bypass: redirect target received %d hits", targetHits.Load())
	}
	if delivery == nil || delivery.OK || delivery.Status != http.StatusTemporaryRedirect || delivery.Attempts != 1 {
		t.Fatalf("expected refused 307 webhook delivery with 1 attempt, got %#v", delivery)
	}
}


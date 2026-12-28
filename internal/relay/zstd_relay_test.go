package relay

import (
	"bufio"
	"bytes"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
)

func TestZstdRelayLargeBodyCompressionAndSmallBodyBypass(t *testing.T) {
	t.Cleanup(CloseAll)

	var (
		mu          sync.Mutex
		seenEncs    []string
		seenBodies  []string
		seenMethods []string
		seenPaths   []string
	)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		enc := r.Header.Get("Content-Encoding")
		bodyStr := string(raw)
		if enc == "zstd" {
			dec, derr := zstd.NewReader(nil)
			if derr != nil {
				http.Error(w, derr.Error(), http.StatusInternalServerError)
				return
			}
			out, uerr := dec.DecodeAll(raw, nil)
			dec.Close()
			if uerr != nil {
				http.Error(w, uerr.Error(), http.StatusBadRequest)
				return
			}
			bodyStr = string(out)
		}

		mu.Lock()
		seenEncs = append(seenEncs, enc)
		seenBodies = append(seenBodies, bodyStr)
		seenMethods = append(seenMethods, r.Method)
		seenPaths = append(seenPaths, r.URL.RequestURI())
		mu.Unlock()

		w.Header().Set("X-Upstream-Seen-Encoding", enc)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok:" + enc))
	}))
	defer upstream.Close()

	relayBase, err := EnsureZstdRelayForBaseURL(upstream.URL + "/v1")
	if err != nil {
		t.Fatalf("EnsureZstdRelayForBaseURL failed: %v", err)
	}
	if !strings.HasPrefix(relayBase, "http://127.0.0.1:") || !strings.HasSuffix(relayBase, "/v1") {
		t.Fatalf("unexpected relayBase: %q", relayBase)
	}

	// Reusing same origin returns same relay URL.
	relayBase2, err := EnsureZstdRelayForBaseURL(upstream.URL + "/v2")
	if err != nil {
		t.Fatalf("second EnsureZstdRelayForBaseURL failed: %v", err)
	}
	if strings.TrimSuffix(relayBase, "/v1") != strings.TrimSuffix(relayBase2, "/v2") {
		t.Fatalf("expected same relay host/port for same origin: %q vs %q", relayBase, relayBase2)
	}

	client := &http.Client{Timeout: 5 * time.Second}

	// 1. Large POST (>= 4096 bytes) must be zstd-compressed.
	largePayload := strings.Repeat("hello-codex-mcp-zstd-payload-", 250) // > 7000 bytes
	resp, err := client.Post(relayBase+"/responses?foo=bar", "application/json", strings.NewReader(largePayload))
	if err != nil {
		t.Fatalf("large POST failed: %v", err)
	}
	respBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(respBody) != "ok:zstd" {
		t.Fatalf("expected ok:zstd, got status=%d body=%q", resp.StatusCode, string(respBody))
	}

	// 2. Large PUT (>= 4096 bytes) must also be zstd-compressed.
	putReq, _ := http.NewRequest(http.MethodPut, relayBase+"/upload", strings.NewReader(largePayload))
	resp, err = client.Do(putReq)
	if err != nil {
		t.Fatalf("large PUT failed: %v", err)
	}
	respBody, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(respBody) != "ok:zstd" {
		t.Fatalf("expected ok:zstd for PUT, got status=%d body=%q", resp.StatusCode, string(respBody))
	}

	// 3. Small POST (< 4096 bytes) must bypass compression.
	smallPayload := `{"ping":"pong"}`
	resp, err = client.Post(relayBase+"/responses", "application/json", strings.NewReader(smallPayload))
	if err != nil {
		t.Fatalf("small POST failed: %v", err)
	}
	respBody, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(respBody) != "ok:" {
		t.Fatalf("expected uncompressed bypass for small body, got status=%d body=%q", resp.StatusCode, string(respBody))
	}

	// 4. Already-encoded POST must not be double-compressed.
	preReq, _ := http.NewRequest(http.MethodPost, relayBase+"/raw", strings.NewReader(largePayload))
	preReq.Header.Set("Content-Encoding", "gzip")
	resp, err = client.Do(preReq)
	if err != nil {
		t.Fatalf("pre-encoded POST failed: %v", err)
	}
	respBody, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(respBody) != "ok:gzip" {
		t.Fatalf("expected gzip passthrough, got status=%d body=%q", resp.StatusCode, string(respBody))
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seenBodies) != 4 {
		t.Fatalf("expected 4 requests at upstream, got %d", len(seenBodies))
	}
	if seenBodies[0] != largePayload || seenPaths[0] != "/v1/responses?foo=bar" {
		t.Fatalf("large POST mismatch: path=%q len=%d", seenPaths[0], len(seenBodies[0]))
	}
	if seenBodies[1] != largePayload || seenMethods[1] != http.MethodPut {
		t.Fatalf("large PUT mismatch")
	}
	if seenBodies[2] != smallPayload || seenEncs[2] != "" {
		t.Fatalf("small POST mismatch: enc=%q body=%q", seenEncs[2], seenBodies[2])
	}
	if seenEncs[3] != "gzip" {
		t.Fatalf("pre-encoded mismatch: enc=%q", seenEncs[3])
	}
}

func TestZstdRelaySSEZeroBufferStreaming(t *testing.T) {
	t.Cleanup(CloseAll)

	releaseChunk2 := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "no flusher", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: chunk-1\n\n")
		flusher.Flush()

		select {
		case <-releaseChunk2:
		case <-r.Context().Done():
			return
		case <-time.After(5 * time.Second):
			return
		}
		_, _ = io.WriteString(w, "data: chunk-2\n\n")
		flusher.Flush()
	}))
	defer upstream.Close()

	relayBase, err := EnsureZstdRelayForBaseURL(upstream.URL)
	if err != nil {
		t.Fatalf("EnsureZstdRelayForBaseURL failed: %v", err)
	}

	resp, err := http.Get(relayBase + "/stream")
	if err != nil {
		t.Fatalf("GET /stream failed: %v", err)
	}
	defer resp.Body.Close()

	reader := bufio.NewReader(resp.Body)
	lineCh := make(chan string, 4)
	go func() {
		for {
			line, rerr := reader.ReadString('\n')
			if strings.HasPrefix(line, "data:") {
				lineCh <- strings.TrimSpace(line)
			}
			if rerr != nil {
				close(lineCh)
				return
			}
		}
	}()

	// Chunk 1 MUST arrive BEFORE releaseChunk2 is closed (proving zero-buffer flush).
	select {
	case got := <-lineCh:
		if got != "data: chunk-1" {
			t.Fatalf("expected 'data: chunk-1', got %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for chunk-1 (relay appears to buffer SSE)")
	}

	close(releaseChunk2)

	select {
	case got := <-lineCh:
		if got != "data: chunk-2" {
			t.Fatalf("expected 'data: chunk-2', got %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for chunk-2")
	}
}

func TestZstdRelayKeepAliveAndConcurrentPool(t *testing.T) {
	t.Cleanup(CloseAll)

	var newConns atomic.Int64
	upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		r.Body.Close()
		if r.Header.Get("Content-Encoding") == "zstd" {
			dec, err := zstd.NewReader(nil)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			plain, err := dec.DecodeAll(raw, nil)
			dec.Close()
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			raw = plain
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(raw[:16])
	}))
	upstream.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	upstream.Start()
	defer upstream.Close()

	relayBase, err := EnsureZstdRelayForBaseURL(upstream.URL)
	if err != nil {
		t.Fatalf("EnsureZstdRelayForBaseURL failed: %v", err)
	}

	// Sequential requests should reuse 1 upstream TCP keep-alive connection.
	client := &http.Client{Timeout: 5 * time.Second}
	payload := bytes.Repeat([]byte("0123456789abcdef"), 400) // 6400 bytes
	for i := 0; i < 6; i++ {
		resp, err := client.Post(relayBase+"/ka", "application/octet-stream", bytes.NewReader(payload))
		if err != nil {
			t.Fatalf("request %d failed: %v", i, err)
		}
		got, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || string(got) != "0123456789abcdef" {
			t.Fatalf("request %d unexpected response: status=%d got=%q", i, resp.StatusCode, string(got))
		}
	}
	if got := newConns.Load(); got > 2 {
		t.Fatalf("expected keep-alive reuse (<=2 upstream conns for 6 sequential calls), got %d", got)
	}

	// Concurrent burst exercises encoder sync.Pool under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := client.Post(relayBase+"/burst", "application/octet-stream", bytes.NewReader(payload))
			if err != nil {
				errCh <- err
				return
			}
			got, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK || string(got) != "0123456789abcdef" {
				errCh <- io.ErrUnexpectedEOF
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent relay request failed: %v", err)
	}
}

func TestZstdRelayReverseProxyRewriteErrorAndInvalidURL(t *testing.T) {
	t.Cleanup(CloseAll)

	// Invalid or non-HTTP(S) URLs return empty without starting a relay.
	if got, err := EnsureZstdRelayForBaseURL(""); err != nil || got != "" {
		t.Fatalf("expected empty relay for empty URL, got %q err=%v", got, err)
	}
	if got, err := EnsureZstdRelayForBaseURL("ftp://example.com/v1"); err != nil || got != "" {
		t.Fatalf("expected empty relay for ftp URL, got %q err=%v", got, err)
	}

	var gotHost, gotCustom, gotHopSecret string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost = r.Host
		gotCustom = r.Header.Get("X-Custom-Forward")
		gotHopSecret = r.Header.Get("X-Hop-Secret")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("rewritten"))
	}))
	upstreamHost := strings.TrimPrefix(upstream.URL, "http://")

	relayBase, err := EnsureZstdRelayForBaseURL(upstream.URL)
	if err != nil {
		upstream.Close()
		t.Fatalf("EnsureZstdRelayForBaseURL failed: %v", err)
	}

	req, _ := http.NewRequest(http.MethodGet, relayBase+"/check", nil)
	req.Header.Set("X-Custom-Forward", "preserved")
	req.Header.Set("Connection", "X-Hop-Secret")
	req.Header.Set("X-Hop-Secret", "must-be-stripped")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		upstream.Close()
		t.Fatalf("GET /check failed: %v", err)
	}
	_, _ = io.ReadAll(resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		upstream.Close()
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	if gotHost != upstreamHost {
		upstream.Close()
		t.Fatalf("expected upstream Host %q, got %q", upstreamHost, gotHost)
	}
	if gotCustom != "preserved" {
		upstream.Close()
		t.Fatalf("expected X-Custom-Forward preserved, got %q", gotCustom)
	}
	if gotHopSecret != "" {
		upstream.Close()
		t.Fatalf("expected hop-by-hop header stripped, got %q", gotHopSecret)
	}

	// Shut down upstream and verify ReverseProxy ErrorHandler returns 502 JSON.
	upstream.Close()
	errResp, err := http.Get(relayBase + "/after-close")
	if err != nil {
		t.Fatalf("GET after upstream close failed: %v", err)
	}
	errBody, _ := io.ReadAll(errResp.Body)
	errResp.Body.Close()
	if errResp.StatusCode != http.StatusBadGateway || !strings.Contains(string(errBody), "codex-mcp relay error") {
		t.Fatalf("expected 502 JSON relay error, got status=%d body=%q", errResp.StatusCode, string(errBody))
	}
}

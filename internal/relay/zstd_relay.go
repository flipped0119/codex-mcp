// Package relay provides a pooled keep-alive loopback HTTP-to-upstream zstd
// request-body compression relay built on net/http/httputil.ReverseProxy.
package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
)

const (
	zstdMinBytes    = 4096
	zstdWindowBytes = 1 << 20 // 1 MiB window: ~1/8 encoder memory vs 8 MiB default with near-identical JSON ratio
)

func newZstdEncoder() (*zstd.Encoder, error) {
	return zstd.NewWriter(
		nil,
		zstd.WithEncoderLevel(zstd.SpeedDefault),
		zstd.WithEncoderConcurrency(1),
		zstd.WithWindowSize(zstdWindowBytes),
		zstd.WithLowerEncoderMem(true),
	)
}

var encoderPool = sync.Pool{
	New: func() any {
		enc, err := newZstdEncoder()
		if err != nil {
			return nil
		}
		return enc
	},
}

type relayInstance struct {
	server    *http.Server
	listener  net.Listener
	transport *http.Transport
	port      int
}

var (
	relaysMu       sync.Mutex
	relaysByOrigin = make(map[string]*relayInstance)
)

func compressZstd(raw []byte) ([]byte, error) {
	v := encoderPool.Get()
	enc, ok := v.(*zstd.Encoder)
	if !ok || enc == nil {
		var err error
		enc, err = newZstdEncoder()
		if err != nil {
			return nil, err
		}
	}
	defer encoderPool.Put(enc)
	initCap := len(raw) / 4
	if initCap < 512 {
		initCap = 512
	}
	return enc.EncodeAll(raw, make([]byte, 0, initCap)), nil
}

// EnsureZstdRelayForBaseURL returns a loopback relay base URL forwarding to upstreamBaseURL
// with automatic zstd compression for POST/PUT bodies >= 4096 bytes.
func EnsureZstdRelayForBaseURL(upstreamBaseURL string) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(upstreamBaseURL))
	if err != nil {
		return "", err
	}
	if (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return "", nil
	}

	originKey := parsed.Scheme + "://" + parsed.Host
	basePath := strings.TrimRight(parsed.Path, "/")
	targetOrigin := &url.URL{Scheme: parsed.Scheme, Host: parsed.Host}

	relaysMu.Lock()
	defer relaysMu.Unlock()

	if existing, ok := relaysByOrigin[originKey]; ok {
		return fmt.Sprintf("http://127.0.0.1:%d%s", existing.port, basePath), nil
	}

	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		MaxIdleConns:          32,
		MaxIdleConnsPerHost:   16,
		IdleConnTimeout:       60 * time.Second,
		ForceAttemptHTTP2:     false,
		DisableCompression:    true,
		ResponseHeaderTimeout: 0,
	}

	proxy := &httputil.ReverseProxy{
		Transport:     transport,
		FlushInterval: -1, // Instant zero-buffering SSE streaming
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(targetOrigin)
			pr.Out.Host = targetOrigin.Host
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, perr error) {
			writeRelayJSONError(w, http.StatusBadGateway, fmt.Sprintf("codex-mcp relay error: %v", perr))
		},
	}

	handler := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		method := strings.ToUpper(req.Method)
		if (method == http.MethodPost || method == http.MethodPut) &&
			strings.TrimSpace(req.Header.Get("Content-Encoding")) == "" &&
			req.Body != nil {
			rawBody, rerr := io.ReadAll(req.Body)
			_ = req.Body.Close()
			if rerr != nil {
				writeRelayJSONError(w, http.StatusBadRequest, fmt.Sprintf("codex-mcp relay read error: %v", rerr))
				return
			}
			sendBody := rawBody
			if len(rawBody) >= zstdMinBytes {
				zbody, zerr := compressZstd(rawBody)
				if zerr != nil {
					writeRelayJSONError(w, http.StatusInternalServerError, fmt.Sprintf("codex-mcp relay compression error: %v", zerr))
					return
				}
				sendBody = zbody
				req.Header.Set("Content-Encoding", "zstd")
			}
			req.Body = io.NopCloser(bytes.NewReader(sendBody))
			req.ContentLength = int64(len(sendBody))
			req.Header.Del("Content-Length")
			req.GetBody = func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(sendBody)), nil
			}
		}
		proxy.ServeHTTP(w, req)
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		transport.CloseIdleConnections()
		return "", err
	}

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       65 * time.Second,
		WriteTimeout:      0,
	}

	port := ln.Addr().(*net.TCPAddr).Port
	inst := &relayInstance{
		server:    srv,
		listener:  ln,
		transport: transport,
		port:      port,
	}
	relaysByOrigin[originKey] = inst

	go func() {
		_ = srv.Serve(ln)
	}()

	return fmt.Sprintf("http://127.0.0.1:%d%s", port, basePath), nil
}

func writeRelayJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

// CloseAll shuts down all active loopback relays and closes idle upstream connections.
func CloseAll() {
	relaysMu.Lock()
	instances := make([]*relayInstance, 0, len(relaysByOrigin))
	for _, inst := range relaysByOrigin {
		instances = append(instances, inst)
	}
	clear(relaysByOrigin)
	relaysMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, inst := range instances {
		inst.transport.CloseIdleConnections()
		_ = inst.server.Shutdown(ctx)
		_ = inst.listener.Close()
	}
}

// Package daemon implements the shared local Unix-socket daemon, atomic lock
// spawn coordination, transparent stdio NDJSON proxy, and Streamable HTTP MCP
// transport for codex-mcp v3.0.0.
package daemon

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/flipped0119/codex-mcp/internal/config"
	"github.com/flipped0119/codex-mcp/internal/mcp"
)

const (
	MaxSunPathBytes       = 96
	defaultConnectTimeout = 5 * time.Second
)

// Options configures a daemon server instance.
type Options struct {
	SocketPath string
	HTTPAddr   string
	TokenFile  string
	// ReadyCh, if non-nil, is closed once listeners are bound and ready to accept connections.
	ReadyCh chan struct{}
	// BoundHTTPAddr, if non-nil, receives the resolved HTTP listen address (useful when port is :0).
	BoundHTTPAddr chan string
}

func shortSecretHash(val string) string {
	trimmed := strings.TrimSpace(val)
	if trimmed == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(trimmed))
	return hex.EncodeToString(sum[:])[:12]
}

// ShouldUseDaemonMode determines whether default CLI invocation should proxy via shared daemon.
func ShouldUseDaemonMode(args []string, getenv func(string) string) bool {
	if runtime.GOOS == "windows" {
		return false
	}
	if v := strings.TrimSpace(getenv("CODEX_MCP_DAEMON")); v == "0" || strings.EqualFold(v, "false") {
		return false
	}
	if v := strings.TrimSpace(getenv("CODEX_MCP_STANDALONE")); v == "1" || strings.EqualFold(v, "true") {
		return false
	}
	for _, a := range args {
		if a == "--standalone" || a == "standalone" {
			return false
		}
	}
	return true
}

// ComputeDaemonProfileHash computes a 12-hex profile hash isolating distinct daemon configs.
func ComputeDaemonProfileHash(getenv func(string) string) string {
	codexBin := config.ResolveCodexBinFromEnv(getenv)
	configFile := strings.TrimSpace(getenv("CODEX_MCP_CONFIG_FILE"))
	if configFile == "" {
		configFile = config.CodexConfigFile()
	}
	stateRunsDir := strings.TrimSpace(getenv("CODEX_MCP_STATE_DIR"))
	if stateRunsDir == "" {
		stateRunsDir = config.StateRunsDir()
	}
	cfg := config.ParseDefaultCodexConfig(configFile)
	providerEnvKeyName := ""
	if cfg != nil && cfg.EnvKey != nil {
		providerEnvKeyName = strings.TrimSpace(*cfg.EnvKey)
	}
	providerInlineKey := ""
	if providerEnvKeyName != "" {
		providerInlineKey = getenv(providerEnvKeyName)
	}
	apiKeyFile := strings.TrimSpace(getenv("CODEX_MCP_API_KEY_FILE"))
	if apiKeyFile == "" {
		apiKeyFile = strings.TrimSpace(getenv("CODEX_MCP_CG_KEY_FILE"))
	}

	fingerprint := struct {
		V                   string `json:"v"`
		CodexBin            string `json:"codexBin"`
		ConfigFile          string `json:"configFile"`
		StateRunsDir        string `json:"stateRunsDir"`
		UpstreamURL         string `json:"upstreamUrl"`
		APIKeyFile          string `json:"apiKeyFile"`
		DisableZstdRelay    string `json:"disableZstdRelay"`
		MagpieURL           string `json:"magpieUrl"`
		MagpieSettings      string `json:"magpieSettings"`
		MaxConcurrentTurns      string `json:"maxConcurrentTurns"`
		ReviewReservedSlots     string `json:"reviewReservedSlots"`
		QueueWaitSec            string `json:"queueWaitSec"`
		MaxReviewRoundsPerCWD   string `json:"maxReviewRoundsPerCwd"`
		MaxExecRoundsPerCWD     string `json:"maxExecRoundsPerCwd"`
		MaxTurnsPerThread       string `json:"maxTurnsPerThread"`
		RoundWindowSec          string `json:"roundWindowSec"`
		WebhookAllowHosts       string `json:"webhookAllowHosts"`
		WebhookSecretFile   string `json:"webhookSecretFile"`
		WebhookSecretHash   string `json:"webhookSecretHash"`
		DefaultWebhookURL   string `json:"defaultWebhookUrl"`
		IdleTTLSec          string `json:"idleTtlSec"`
		DaemonIdleTTLSec    string `json:"daemonIdleTtlSec"`
		OpenAIKeyHash       string `json:"openaiKeyHash"`
		ProviderEnvKeyName  string `json:"providerEnvKeyName"`
		ProviderKeyHash     string `json:"providerKeyHash"`
		MagpieKeyHash       string `json:"magpieKeyHash"`
	}{
		V:                   config.ServerVersion,
		CodexBin:            codexBin,
		ConfigFile:          configFile,
		StateRunsDir:        stateRunsDir,
		UpstreamURL:         strings.TrimSpace(getenv("CODEX_MCP_UPSTREAM_URL")),
		APIKeyFile:          apiKeyFile,
		DisableZstdRelay:    strings.TrimSpace(getenv("CODEX_MCP_DISABLE_ZSTD_RELAY")),
		MagpieURL:           strings.TrimSpace(getenv("CODEX_MCP_MAGPIE_URL")),
		MagpieSettings:      strings.TrimSpace(getenv("CODEX_MCP_MAGPIE_SETTINGS")),
		MaxConcurrentTurns:      strings.TrimSpace(getenv("CODEX_MCP_MAX_CONCURRENT_TURNS")),
		ReviewReservedSlots:     strings.TrimSpace(getenv("CODEX_MCP_REVIEW_RESERVED_SLOTS")),
		QueueWaitSec:            strings.TrimSpace(getenv("CODEX_MCP_QUEUE_WAIT_SEC")),
		MaxReviewRoundsPerCWD:   strings.TrimSpace(getenv("CODEX_MCP_MAX_REVIEW_ROUNDS_PER_CWD")),
		MaxExecRoundsPerCWD:     strings.TrimSpace(getenv("CODEX_MCP_MAX_EXEC_ROUNDS_PER_CWD")),
		MaxTurnsPerThread:       strings.TrimSpace(getenv("CODEX_MCP_MAX_TURNS_PER_THREAD")),
		RoundWindowSec:          strings.TrimSpace(getenv("CODEX_MCP_ROUND_WINDOW_SEC")),
		WebhookAllowHosts:       strings.TrimSpace(getenv("CODEX_MCP_WEBHOOK_ALLOW_HOSTS")),
		WebhookSecretFile:   strings.TrimSpace(getenv("CODEX_MCP_WEBHOOK_SECRET_FILE")),
		WebhookSecretHash:   shortSecretHash(getenv("CODEX_MCP_WEBHOOK_SECRET")),
		DefaultWebhookURL:   strings.TrimSpace(getenv("CODEX_MCP_DEFAULT_WEBHOOK_URL")),
		IdleTTLSec:          strings.TrimSpace(getenv("CODEX_MCP_IDLE_TTL_SEC")),
		DaemonIdleTTLSec:    strings.TrimSpace(getenv("CODEX_MCP_DAEMON_IDLE_TTL_SEC")),
		OpenAIKeyHash:       shortSecretHash(getenv("OPENAI_API_KEY")),
		ProviderEnvKeyName:  providerEnvKeyName,
		ProviderKeyHash:     shortSecretHash(providerInlineKey),
		MagpieKeyHash:       shortSecretHash(getenv("MAGPIE_API_KEY")),
	}
	raw, _ := json.Marshal(fingerprint)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])[:12]
}

func isSharedTmpDir(dirPath string) bool {
	resolved, err := filepath.Abs(dirPath)
	if err != nil {
		resolved = filepath.Clean(dirPath)
	}
	candidates := map[string]bool{
		"/tmp":     true,
		"/var/tmp": true,
	}
	if tmpAbs, err := filepath.Abs(os.TempDir()); err == nil {
		candidates[tmpAbs] = true
	}
	for _, p := range []string{"/tmp", "/var/tmp", os.TempDir()} {
		if real, err := filepath.EvalSymlinks(p); err == nil {
			candidates[real] = true
		}
	}
	return candidates[resolved]
}

// ResolveDaemonSocketPath computes the Unix domain socket path guarding macOS sun_path <= 96 bytes.
func ResolveDaemonSocketPath(getenv func(string) string) string {
	hash := ComputeDaemonProfileHash(getenv)
	stateRunsDir := strings.TrimSpace(getenv("CODEX_MCP_STATE_DIR"))
	if stateRunsDir == "" {
		stateRunsDir = config.StateRunsDir()
	}
	uid := strconv.Itoa(os.Getuid())
	baseDir := strings.TrimSpace(getenv("CODEX_MCP_DAEMON_DIR"))
	if baseDir == "" {
		baseDir = filepath.Dir(stateRunsDir)
	}
	if isSharedTmpDir(baseDir) {
		baseDir = filepath.Join(baseDir, "cmcp-"+uid)
	}
	candidate := filepath.Join(baseDir, "daemon-"+hash+".sock")
	if len(candidate) <= MaxSunPathBytes {
		return candidate
	}
	tmpFallback := filepath.Join(os.TempDir(), "cmcp-"+uid, "d-"+hash+".sock")
	if len(tmpFallback) <= MaxSunPathBytes {
		return tmpFallback
	}
	return filepath.Join("/tmp", "cmcp-"+uid, "d-"+hash+".sock")
}

// EnsurePrivateDir verifies (or creates) dirPath as a non-symlink 0700 directory owned by current UID.
func EnsurePrivateDir(dirPath string) error {
	resolved, err := filepath.Abs(dirPath)
	if err != nil {
		return err
	}
	if isSharedTmpDir(resolved) {
		return fmt.Errorf("Refusing to use shared temporary directory directly for daemon sockets: %s", resolved)
	}
	pre, err := os.Lstat(resolved)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err := os.MkdirAll(resolved, 0o700); err != nil {
			return err
		}
	} else {
		if pre.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("Refusing symlink daemon directory: %s", resolved)
		}
		if !pre.IsDir() {
			return fmt.Errorf("Daemon socket path is not a directory: %s", resolved)
		}
	}

	st, err := os.Lstat(resolved)
	if err != nil {
		return err
	}
	if st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
		return fmt.Errorf("Unsafe daemon directory: %s", resolved)
	}
	myUID := uint32(os.Getuid())
	if sys, ok := st.Sys().(*syscall.Stat_t); ok && sys.Uid != myUID {
		return fmt.Errorf("Daemon directory %s is owned by uid %d, expected %d", resolved, sys.Uid, myUID)
	}
	if st.Mode().Perm()&0o077 != 0 {
		if err := os.Chmod(resolved, 0o700); err != nil {
			return err
		}
		st, err = os.Lstat(resolved)
		if err != nil {
			return err
		}
	}
	if st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
		return fmt.Errorf("Unsafe daemon directory after chmod: %s", resolved)
	}
	if sys, ok := st.Sys().(*syscall.Stat_t); ok && sys.Uid != myUID {
		return fmt.Errorf("Daemon directory %s ownership changed unexpectedly", resolved)
	}
	if st.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("Daemon directory %s permissions are too permissive (%o)", resolved, st.Mode().Perm())
	}
	return nil
}

// ─── Kernel-Enforced Advisory Flock Lockfile ────────────────────────────────

type lockPayload struct {
	PID   int    `json:"pid"`
	TS    int64  `json:"ts"`
	Token string `json:"token"`
}

type heldLock struct {
	path string
	file *os.File
	dev  uint64
	ino  uint64
}

var (
	heldLocksMu sync.Mutex
	heldLocks   = make(map[string]*heldLock)
)

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func sameInode(a, b os.FileInfo) (uint64, uint64, bool) {
	sa, okA := a.Sys().(*syscall.Stat_t)
	sb, okB := b.Sys().(*syscall.Stat_t)
	if !okA || !okB {
		return 0, 0, false
	}
	return uint64(sa.Dev), sa.Ino, sa.Dev == sb.Dev && sa.Ino == sb.Ino
}

// TryAcquireLock atomically acquires an exclusive kernel flock(2) on lockPath
// and returns its ownership token (or "" if currently held by another owner).
// Locks are automatically released by the OS kernel on process crash/exit.
func TryAcquireLock(lockPath string) string {
	for attempt := 0; attempt < 4; attempt++ {
		f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			return ""
		}
		if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			_ = f.Close()
			return ""
		}
		// Verify that lockPath still points to the exact inode we locked (in case a
		// previous owner unlinked it between OpenFile and Flock).
		fdStat, ferr := f.Stat()
		pathStat, perr := os.Lstat(lockPath)
		if ferr != nil || perr != nil {
			_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
			_ = f.Close()
			continue
		}
		dev, ino, match := sameInode(fdStat, pathStat)
		if !match {
			_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
			_ = f.Close()
			continue
		}

		token := randomHex(16)
		data, _ := json.Marshal(lockPayload{
			PID:   os.Getpid(),
			TS:    time.Now().UnixMilli(),
			Token: token,
		})
		if err := f.Truncate(0); err == nil {
			_, _ = f.Seek(0, io.SeekStart)
			_, _ = f.Write(data)
		}

		heldLocksMu.Lock()
		heldLocks[token] = &heldLock{
			path: lockPath,
			file: f,
			dev:  dev,
			ino:  ino,
		}
		heldLocksMu.Unlock()
		return token
	}
	return ""
}

// ReleaseLock unlinks lockPath and releases its kernel flock(2) only if owned by token.
func ReleaseLock(lockPath, token string) {
	if token == "" {
		return
	}
	heldLocksMu.Lock()
	hl, ok := heldLocks[token]
	if ok && hl.path == lockPath {
		delete(heldLocks, token)
	} else {
		hl = nil
	}
	heldLocksMu.Unlock()
	if hl == nil {
		return
	}

	// Unlink while still holding LOCK_EX so no concurrent TryAcquireLock can race on this inode.
	if st, err := os.Lstat(lockPath); err == nil {
		if sys, ok := st.Sys().(*syscall.Stat_t); ok && uint64(sys.Dev) == hl.dev && sys.Ino == hl.ino {
			_ = os.Remove(lockPath)
		}
	}
	_ = syscall.Flock(int(hl.file.Fd()), syscall.LOCK_UN)
	_ = hl.file.Close()
}

func isRetryableDialErr(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, os.ErrNotExist)
}

// ConnectOrSpawnDaemon connects to an existing daemon socket or atomically auto-spawns one.
func ConnectOrSpawnDaemon(socketPath string, connectTimeout time.Duration) (net.Conn, error) {
	if connectTimeout <= 0 {
		connectTimeout = defaultConnectTimeout
	}
	if err := EnsurePrivateDir(filepath.Dir(socketPath)); err != nil {
		return nil, err
	}

	// Fast path: daemon already running
	if conn, err := net.DialTimeout("unix", socketPath, 1500*time.Millisecond); err == nil {
		return conn, nil
	} else if !isRetryableDialErr(err) {
		return nil, err
	}

	exePath, err := os.Executable()
	if err != nil {
		return nil, err
	}

	lockPath := socketPath + ".lock"
	deadline := time.Now().Add(connectTimeout)
	backoff := 35 * time.Millisecond

	for time.Now().Before(deadline) {
		if token := TryAcquireLock(lockPath); token != "" {
			conn, err := func() (net.Conn, error) {
				defer ReleaseLock(lockPath, token)

				// Re-check in case another process spawned just before we acquired the lock.
				if c, derr := net.DialTimeout("unix", socketPath, 1*time.Second); derr == nil {
					return c, nil
				} else if !isRetryableDialErr(derr) {
					return nil, derr
				}

				// Remove dead socket file before spawning.
				if st, lerr := os.Lstat(socketPath); lerr == nil && st.Mode()&os.ModeSocket != 0 {
					_ = os.Remove(socketPath)
				}

				cmd := exec.Command(exePath, "daemon", "--socket", socketPath)
				cmd.Env = os.Environ()
				cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
				cmd.Stdin = nil
				cmd.Stdout = nil
				cmd.Stderr = nil
				if serr := cmd.Start(); serr != nil {
					return nil, serr
				}
				exitedCh := make(chan struct{})
				go func() {
					_ = cmd.Wait()
					close(exitedCh)
				}()

				waitStep := 30 * time.Millisecond
				for time.Now().Before(deadline) {
					time.Sleep(waitStep)
					if c, derr := net.DialTimeout("unix", socketPath, 1*time.Second); derr == nil {
						return c, nil
					} else if !isRetryableDialErr(derr) {
						return nil, derr
					}
					select {
					case <-exitedCh:
						return nil, fmt.Errorf("codex-mcp daemon exited before listening on %s", socketPath)
					default:
					}
					waitStep = min(150*time.Millisecond, time.Duration(float64(waitStep)*1.4))
				}
				return nil, fmt.Errorf("timed out waiting for codex-mcp daemon at %s", socketPath)
			}()
			if err != nil {
				return nil, err
			}
			return conn, nil
		}

		// Another process holds the lock; wait and retry dialing.
		time.Sleep(backoff)
		backoff = min(150*time.Millisecond, time.Duration(float64(backoff)*1.4))
		if conn, derr := net.DialTimeout("unix", socketPath, 1*time.Second); derr == nil {
			return conn, nil
		} else if !isRetryableDialErr(derr) {
			return nil, derr
		}
	}

	return nil, fmt.Errorf("timed out connecting to codex-mcp daemon at %s", socketPath)
}

// ─── Thin Stdio NDJSON Proxy ────────────────────────────────────────────────

// RunDaemonProxy proxies stdin/stdout NDJSON to the shared Unix-socket daemon,
// falling back seamlessly to standalone in-process mode if daemon connect/spawn fails.
func RunDaemonProxy(ctx context.Context, socketPath string) error {
	if socketPath == "" {
		socketPath = ResolveDaemonSocketPath(os.Getenv)
	}
	conn, err := ConnectOrSpawnDaemon(socketPath, defaultConnectTimeout)
	if err != nil {
		return mcp.NewServer().ServeStdio(ctx, nil)
	}

	cwd, _ := os.Getwd()
	sendHello := func(c net.Conn) error {
		frame, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"method":  "codex_mcp/hello",
			"params":  map[string]any{"cwd": cwd},
		})
		frame = append(frame, '\n')
		_, werr := c.Write(frame)
		return werr
	}

	var (
		writeMu             sync.Mutex // Always acquired before mu when serializing socket writes.
		mu                  sync.Mutex
		activeConn          = conn
		receivedAnyResponse bool
		retried             bool
		bufferedLines       [][]byte
		bufferedBytes       int
	)
	const (
		maxBufferedLines = 16
		maxBufferedBytes = 256 * 1024
	)

	if err := sendHello(conn); err != nil {
		_ = conn.Close()
		return mcp.NewServer().ServeStdio(ctx, nil)
	}

	fallbackCh := make(chan struct{}, 1)
	doneCh := make(chan struct{})
	var doneOnce sync.Once
	signalDone := func() {
		doneOnce.Do(func() { close(doneCh) })
	}

	stdinLines := make(chan []byte, 32)
	go func() {
		defer close(stdinLines)
		reader := bufio.NewReaderSize(os.Stdin, 256*1024)
		for {
			line, rerr := reader.ReadBytes('\n')
			if len(line) > 0 {
				trimmed := bytes.TrimSpace(line)
				if len(trimmed) > 0 {
					cp := append([]byte(nil), trimmed...)
					select {
					case stdinLines <- cp:
					case <-doneCh:
						return
					case <-ctx.Done():
						return
					}
				}
			}
			if rerr != nil {
				return
			}
		}
	}()

	var startSockReader func(c net.Conn)
	startSockReader = func(c net.Conn) {
		go func() {
			reader := bufio.NewReaderSize(c, 256*1024)
			for {
				line, rerr := reader.ReadBytes('\n')
				if len(line) > 0 {
					trimmed := bytes.TrimSpace(line)
					if len(trimmed) > 0 {
						mu.Lock()
						receivedAnyResponse = true
						bufferedLines = nil
						bufferedBytes = 0
						mu.Unlock()
						out := append(trimmed, '\n')
						if _, werr := os.Stdout.Write(out); werr != nil {
							_ = c.Close()
							signalDone()
							return
						}
					}
				}
				if rerr != nil {
					_ = c.Close()
					mu.Lock()
					if activeConn != c {
						mu.Unlock()
						return
					}
					gotResp := receivedAnyResponse
					alreadyRetried := retried
					if !gotResp && !alreadyRetried {
						retried = true
					}
					mu.Unlock()

					if !gotResp {
						if !alreadyRetried {
							time.Sleep(30 * time.Millisecond)
							nextConn, derr := ConnectOrSpawnDaemon(socketPath, defaultConnectTimeout)
							if derr == nil && sendHello(nextConn) == nil {
								writeMu.Lock()
								mu.Lock()
								activeConn = nextConn
								replay := append([][]byte(nil), bufferedLines...)
								mu.Unlock()
								for _, bl := range replay {
									_, _ = nextConn.Write(append(append([]byte(nil), bl...), '\n'))
								}
								writeMu.Unlock()
								startSockReader(nextConn)
								return
							}
							if nextConn != nil {
								_ = nextConn.Close()
							}
						}
						select {
						case fallbackCh <- struct{}{}:
						default:
						}
						return
					}
					signalDone()
					return
				}
			}
		}()
	}

	startSockReader(conn)

	for {
		select {
		case <-ctx.Done():
			mu.Lock()
			c := activeConn
			mu.Unlock()
			if c != nil {
				_ = c.Close()
			}
			return nil
		case <-doneCh:
			return nil
		case <-fallbackCh:
			// Snapshot bufferedLines right here on the sole stdinLines consumer goroutine
			// so lines received during reconnect retry are never lost.
			mu.Lock()
			saved := append([][]byte(nil), bufferedLines...)
			activeConn = nil
			mu.Unlock()

			// Seamless standalone fallback if daemon vanished before initial response.
			pr, pw := io.Pipe()
			go func() {
				defer pw.Close()
				for _, bl := range saved {
					_, _ = pw.Write(append(append([]byte(nil), bl...), '\n'))
				}
				for {
					select {
					case <-ctx.Done():
						return
					case line, ok := <-stdinLines:
						if !ok {
							return
						}
						_, _ = pw.Write(append(append([]byte(nil), line...), '\n'))
					}
				}
			}()
			srv := mcp.NewServer()
			srv.SetDaemonRuntimeInfo(mcp.DaemonRuntimeInfo{Mode: "standalone", PID: os.Getpid()})
			defer srv.Shutdown("mcp_server_shutdown")
			return srv.ServeConn(ctx, pr, os.Stdout, cwd)
		case line, ok := <-stdinLines:
			if !ok {
				// stdinLines closed: all buffered lines have been drained in order.
				writeMu.Lock()
				mu.Lock()
				c := activeConn
				mu.Unlock()
				if uc, ok := c.(*net.UnixConn); ok {
					_ = uc.CloseWrite()
				} else if c != nil {
					_ = c.Close()
				}
				writeMu.Unlock()
				select {
				case <-doneCh:
				case <-time.After(500 * time.Millisecond):
				}
				mu.Lock()
				c = activeConn
				mu.Unlock()
				if c != nil {
					_ = c.Close()
				}
				return nil
			}
			writeMu.Lock()
			mu.Lock()
			if !receivedAnyResponse && len(bufferedLines) < maxBufferedLines && bufferedBytes+len(line) <= maxBufferedBytes {
				bufferedLines = append(bufferedLines, line)
				bufferedBytes += len(line)
			}
			c := activeConn
			mu.Unlock()
			if c != nil {
				_, _ = c.Write(append(append([]byte(nil), line...), '\n'))
			}
			writeMu.Unlock()
		}
	}
}

// ─── Shared Local Daemon Server (Unix Socket + Optional Streamable HTTP) ────

// StartDaemon runs the long-lived shared daemon serving Unix socket and/or Streamable HTTP MCP.
func StartDaemon(ctx context.Context, opts Options) error {
	socketPath := strings.TrimSpace(opts.SocketPath)
	httpAddr := strings.TrimSpace(opts.HTTPAddr)
	if socketPath == "" && httpAddr == "" {
		socketPath = ResolveDaemonSocketPath(os.Getenv)
	}

	daemonCtx, cancelDaemon := context.WithCancel(ctx)
	defer cancelDaemon()

	mcpServer := mcp.NewServer()

	var (
		unixLn      net.Listener
		boundIno    uint64
		hasBoundIno bool
		socksMu     sync.Mutex
		openSocks   = make(map[net.Conn]bool)
	)

	removeOwnedSocket := func() {
		if socketPath != "" && hasBoundIno {
			if st, err := os.Lstat(socketPath); err == nil {
				if sys, ok := st.Sys().(*syscall.Stat_t); ok && sys.Ino == boundIno {
					_ = os.Remove(socketPath)
				}
			}
		}
	}

	if socketPath != "" {
		if err := EnsurePrivateDir(filepath.Dir(socketPath)); err != nil {
			return err
		}
		// Probe before unlinking: if a live daemon already owns socketPath, exit cleanly.
		if probe, err := net.DialTimeout("unix", socketPath, 500*time.Millisecond); err == nil {
			_ = probe.Close()
			return nil
		} else if errors.Is(err, syscall.ECONNREFUSED) {
			if st, lerr := os.Lstat(socketPath); lerr == nil && st.Mode()&os.ModeSocket != 0 {
				_ = os.Remove(socketPath)
			}
		} else if !errors.Is(err, syscall.ENOENT) && !errors.Is(err, os.ErrNotExist) {
			return err
		}

		prevUmask := syscall.Umask(0o077)
		ln, lerr := net.Listen("unix", socketPath)
		syscall.Umask(prevUmask)
		if lerr != nil {
			return lerr
		}
		// Disable Go's automatic unlink-on-close so socket removal is exclusively gated
		// by our boundIno inode ownership check on shutdown.
		if uln, ok := ln.(*net.UnixListener); ok {
			uln.SetUnlinkOnClose(false)
		}
		if st, serr := os.Lstat(socketPath); serr == nil {
			if sys, ok := st.Sys().(*syscall.Stat_t); ok {
				boundIno = sys.Ino
				hasBoundIno = true
			}
		}
		if cerr := os.Chmod(socketPath, 0o600); cerr != nil {
			_ = ln.Close()
			removeOwnedSocket()
			return cerr
		}
		unixLn = ln
	}

	var httpTransport *HTTPTransport
	var boundHTTPAddr string
	if httpAddr != "" {
		ht, err := NewHTTPTransport(mcpServer, HTTPConfig{
			Addr:        httpAddr,
			TokenFile:   opts.TokenFile,
			BaseContext: daemonCtx,
		})
		if err != nil {
			if unixLn != nil {
				_ = unixLn.Close()
				removeOwnedSocket()
			}
			return err
		}
		if err := ht.Listen(); err != nil {
			shutCtx, cancel := context.WithTimeout(context.Background(), time.Second)
			_ = ht.Shutdown(shutCtx)
			cancel()
			if unixLn != nil {
				_ = unixLn.Close()
				removeOwnedSocket()
			}
			return err
		}
		httpTransport = ht
		boundHTTPAddr = ht.BoundAddr()
	}

	mcpServer.SetDaemonRuntimeInfo(mcp.DaemonRuntimeInfo{
		Mode:     "daemon",
		PID:      os.Getpid(),
		Socket:   socketPath,
		HTTPAddr: boundHTTPAddr,
	})

	if opts.BoundHTTPAddr != nil && boundHTTPAddr != "" {
		select {
		case opts.BoundHTTPAddr <- boundHTTPAddr:
		default:
		}
	}
	if opts.ReadyCh != nil {
		close(opts.ReadyCh)
	}

	var shutdownReason string
	var reasonMu sync.Mutex
	triggerShutdown := func(reason string) {
		reasonMu.Lock()
		if shutdownReason == "" {
			shutdownReason = reason
		}
		reasonMu.Unlock()
		cancelDaemon()
	}

	// Unix socket accept loop
	if unixLn != nil {
		go func() {
			for {
				sock, err := unixLn.Accept()
				if err != nil {
					return
				}
				socksMu.Lock()
				openSocks[sock] = true
				socksMu.Unlock()

				go func(c net.Conn) {
					defer func() {
						socksMu.Lock()
						delete(openSocks, c)
						socksMu.Unlock()
						_ = c.Close()
					}()
					_ = mcpServer.ServeConn(daemonCtx, c, c, "")
				}(sock)
			}
		}()
	}

	// Streamable HTTP serve loop
	if httpTransport != nil {
		go func() {
			if err := httpTransport.Serve(); err != nil && !errors.Is(err, io.EOF) {
				triggerShutdown("daemon_http_error")
			}
		}()
	}

	// Daemon idle auto-exit loop
	if ttl := config.GetDaemonIdleTTL(); ttl > 0 {
		go func() {
			checkInterval := min(ttl/4, 2*time.Second)
			if checkInterval < 50*time.Millisecond {
				checkInterval = 50 * time.Millisecond
			}
			ticker := time.NewTicker(checkInterval)
			defer ticker.Stop()

			var idleSince time.Time
			for {
				select {
				case <-daemonCtx.Done():
					return
				case <-ticker.C:
					socksMu.Lock()
					sockCount := len(openSocks)
					socksMu.Unlock()

					httpInflight := int64(0)
					if httpTransport != nil {
						httpInflight = httpTransport.InflightCount()
					}
					busy := sockCount > 0 ||
						mcpServer.ConnectedClientCount() > 0 ||
						mcpServer.ActiveTurnCount() > 0 ||
						httpInflight > 0
					if busy {
						idleSince = time.Time{}
						continue
					}
					if idleSince.IsZero() {
						idleSince = time.Now()
						continue
					}
					if time.Since(idleSince) >= ttl {
						triggerShutdown("daemon_idle_timeout")
						return
					}
				}
			}
		}()
	}

	<-daemonCtx.Done()

	reasonMu.Lock()
	reason := shutdownReason
	reasonMu.Unlock()
	if reason == "" {
		reason = "mcp_server_shutdown"
	}

	// Stop accepting new connections and cancel in-flight transport requests FIRST
	// so queued handlers observe cancellation before active turn slots are released.
	if unixLn != nil {
		_ = unixLn.Close()
	}
	socksMu.Lock()
	for s := range openSocks {
		_ = s.Close()
	}
	clear(openSocks)
	socksMu.Unlock()

	if httpTransport != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = httpTransport.Shutdown(shutCtx)
		cancel()
	}

	// Synchronously flush all active turns, permanently close Manager/watcher, and tear down children.
	mcpServer.Shutdown(reason)

	removeOwnedSocket()
	return nil
}

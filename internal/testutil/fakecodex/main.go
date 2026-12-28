// Command fakecodex is a deterministic, pure-Go JSON-RPC 2.0 stub for
// `codex app-server` used by codex-mcp's automated test suite.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type rpcReq struct {
	ID     *int64          `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

type threadState struct {
	ID      string
	CWD     string
	Model   string
	Effort  string
	Sandbox string
}

type activeTurn struct {
	mu           sync.Mutex
	threadID     string
	outerTurnID  string
	activeTurnID string
	steered      []string
	cancelCh     chan struct{}
	cancelOnce   sync.Once
	finishCh     chan struct{}
	finishOnce   sync.Once
}

func (a *activeTurn) interrupt() {
	a.cancelOnce.Do(func() { close(a.cancelCh) })
}

func (a *activeTurn) finish() {
	a.finishOnce.Do(func() { close(a.finishCh) })
}

var (
	writeMu     sync.Mutex
	stateMu     sync.Mutex
	threads     = make(map[string]*threadState)
	activeTurns = make(map[string]*activeTurn)
	seqCounter  atomic.Int64
	noMCPFlag   bool
)

var (
	reSlow       = regexp.MustCompile(`\[SLOW:(\d+)\]`)
	reWaitFile   = regexp.MustCompile(`\[WAIT_FILE:([^\]]+)\]`)
	reSignalFile = regexp.MustCompile(`\[SIGNAL_FILE:([^\]]+)\]`)
	reCreateFile = regexp.MustCompile(`\[CREATE_FILE:([^\]]+)\]`)
	reModifyFile = regexp.MustCompile(`\[MODIFY_FILE:([^\]]+)\]`)
	reDupError   = regexp.MustCompile(`\[DUP_ERROR:([^\]]+)\]`)
)

func sendJSON(v any) {
	data, err := json.Marshal(v)
	if err != nil {
		return
	}
	data = append(data, '\n')
	writeMu.Lock()
	_, _ = os.Stdout.Write(data)
	writeMu.Unlock()
}

func sendResp(id int64, result any) {
	sendJSON(map[string]any{
		"id":     id,
		"result": result,
	})
}

func sendErr(id int64, code int, msg string) {
	sendJSON(map[string]any{
		"id": id,
		"error": map[string]any{
			"code":    code,
			"message": msg,
		},
	})
}

func sendNotif(method string, params any) {
	sendJSON(map[string]any{
		"method": method,
		"params": params,
	})
}

func extractPrompt(rawInput []any) string {
	var parts []string
	for _, item := range rawInput {
		if m, ok := item.(map[string]any); ok {
			if txt, ok := m["text"].(string); ok && txt != "" {
				parts = append(parts, txt)
			}
		}
	}
	return strings.Join(parts, "\n")
}

func signalFileIfRequested(text string) {
	if m := reSignalFile.FindStringSubmatch(text); len(m) == 2 {
		_ = os.WriteFile(m[1], []byte("ready\n"), 0o600)
	}
}

func waitForDirectives(text string, at *activeTurn) (interrupted bool) {
	if m := reWaitFile.FindStringSubmatch(text); len(m) == 2 {
		waitPath := m[1]
		ticker := time.NewTicker(15 * time.Millisecond)
		defer ticker.Stop()
		for {
			if _, err := os.Stat(waitPath); err == nil {
				return false
			}
			select {
			case <-at.cancelCh:
				return true
			case <-at.finishCh:
				return false
			case <-ticker.C:
			}
		}
	}
	if m := reSlow.FindStringSubmatch(text); len(m) == 2 {
		ms, _ := strconv.Atoi(m[1])
		if ms > 0 {
			timer := time.NewTimer(time.Duration(ms) * time.Millisecond)
			defer timer.Stop()
			select {
			case <-at.cancelCh:
				return true
			case <-at.finishCh:
				return false
			case <-timer.C:
				return false
			}
		}
	}
	return false
}

func main() {
	args := os.Args[1:]
	for i, a := range args {
		if a == "--version" || a == "-v" {
			fmt.Println("codex-cli 0.117.0-fake")
			return
		}
		if a == "-c" && i+1 < len(args) && args[i+1] == "mcp_servers={}" {
			noMCPFlag = true
		}
	}

	// Optional delayed exit on SIGTERM to test hot-reload race safety.
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sigCh
		if raw := strings.TrimSpace(os.Getenv("FAKE_CODEX_DELAY_EXIT_MS")); raw != "" {
			if ms, err := strconv.Atoi(raw); err == nil && ms > 0 {
				time.Sleep(time.Duration(ms) * time.Millisecond)
			}
		}
		os.Exit(0)
	}()

	reader := bufio.NewReaderSize(os.Stdin, 256*1024)
	for {
		line, err := reader.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			var req rpcReq
			if json.Unmarshal(trimmed, &req) == nil {
				handleRPC(&req)
			}
		}
		if err != nil {
			return
		}
	}
}

func handleRPC(req *rpcReq) {
	if req.ID == nil {
		return
	}
	id := *req.ID
	var params map[string]any
	if len(req.Params) > 0 {
		_ = json.Unmarshal(req.Params, &params)
	}
	if params == nil {
		params = map[string]any{}
	}

	switch req.Method {
	case "initialize":
		sendResp(id, map[string]any{
			"userAgent": fmt.Sprintf("codex-fake/3.0.0 nomcp=%v pid=%d", noMCPFlag, os.Getpid()),
		})

	case "model/list":
		sendResp(id, map[string]any{
			"data": []map[string]any{
				{
					"id":                     "gpt-5.4",
					"displayName":            "GPT-5.4",
					"isDefault":              true,
					"defaultReasoningEffort": "medium",
				},
				{
					"id":                     "gpt-5.4-mini",
					"displayName":            "GPT-5.4 Mini",
					"isDefault":              false,
					"defaultReasoningEffort": "low",
				},
			},
		})

	case "thread/start":
		tid := fmt.Sprintf("thr-%d-%d", os.Getpid(), seqCounter.Add(1))
		cwd, _ := params["cwd"].(string)
		model, _ := params["model"].(string)
		if model == "" {
			model = "gpt-5.4"
		}
		sandbox, _ := params["sandbox"].(string)
		effort := "medium"
		if cfg, ok := params["config"].(map[string]any); ok {
			if e, ok := cfg["model_reasoning_effort"].(string); ok && e != "" {
				effort = e
			}
		}
		stateMu.Lock()
		threads[tid] = &threadState{
			ID:      tid,
			CWD:     cwd,
			Model:   model,
			Effort:  effort,
			Sandbox: sandbox,
		}
		stateMu.Unlock()
		sendResp(id, map[string]any{
			"thread":          map[string]any{"id": tid},
			"model":           model,
			"reasoningEffort": effort,
		})

	case "thread/resume":
		tid, _ := params["threadId"].(string)
		cwd, _ := params["cwd"].(string)
		model, _ := params["model"].(string)
		stateMu.Lock()
		ts := threads[tid]
		if ts == nil {
			ts = &threadState{ID: tid, CWD: cwd, Model: "gpt-5.4", Effort: "medium"}
			threads[tid] = ts
		}
		if cwd != "" {
			ts.CWD = cwd
		}
		if model != "" {
			ts.Model = model
		}
		resModel := ts.Model
		resEffort := ts.Effort
		stateMu.Unlock()
		sendResp(id, map[string]any{
			"model":           resModel,
			"reasoningEffort": resEffort,
		})

	case "thread/compact/start":
		tid, _ := params["threadId"].(string)
		sendResp(id, map[string]any{})
		sendNotif("thread/compacted", map[string]any{
			"threadId": tid,
		})

	case "turn/start":
		tid, _ := params["threadId"].(string)
		cwd, _ := params["cwd"].(string)
		model, _ := params["model"].(string)
		rawInput, _ := params["input"].([]any)
		prompt := extractPrompt(rawInput)

		stateMu.Lock()
		ts := threads[tid]
		if ts != nil {
			if cwd == "" {
				cwd = ts.CWD
			}
			if model == "" {
				model = ts.Model
			}
		}
		turnID := fmt.Sprintf("turn-%d", seqCounter.Add(1))
		at := &activeTurn{
			threadID:     tid,
			outerTurnID:  turnID,
			activeTurnID: turnID,
			cancelCh:     make(chan struct{}),
			finishCh:     make(chan struct{}),
		}
		activeTurns[tid] = at
		stateMu.Unlock()

		sendResp(id, map[string]any{
			"turn": map[string]any{"id": turnID},
		})
		go runTurn(at, cwd, model, prompt)

	case "review/start":
		tid, _ := params["threadId"].(string)
		targetJSONBytes, _ := json.Marshal(params["target"])
		targetJSON := string(targetJSONBytes)

		seq := seqCounter.Add(1)
		outerID := fmt.Sprintf("rev-outer-%d", seq)
		activeID := outerID
		emitDriftStart := false

		if strings.Contains(targetJSON, "[REVIEW_DRIFT_NOTIFY]") {
			activeID = fmt.Sprintf("rev-inner-%d", seq)
			emitDriftStart = true
		} else if strings.Contains(targetJSON, "[REVIEW_DRIFT_REJECT]") {
			activeID = fmt.Sprintf("rev-inner-%d", seq)
		}

		at := &activeTurn{
			threadID:     tid,
			outerTurnID:  outerID,
			activeTurnID: activeID,
			cancelCh:     make(chan struct{}),
			finishCh:     make(chan struct{}),
		}
		stateMu.Lock()
		activeTurns[tid] = at
		stateMu.Unlock()

		sendResp(id, map[string]any{
			"reviewThreadId": tid,
			"turn":           map[string]any{"id": outerID},
		})
		go runReview(at, targetJSON, emitDriftStart)

	case "turn/steer":
		tid, _ := params["threadId"].(string)
		expectedID, _ := params["expectedTurnId"].(string)
		rawInput, _ := params["input"].([]any)
		steerPrompt := extractPrompt(rawInput)

		stateMu.Lock()
		at := activeTurns[tid]
		stateMu.Unlock()
		if at == nil {
			sendErr(id, -32602, "no active turn on thread")
			return
		}
		if expectedID != at.activeTurnID {
			sendErr(id, -32602, fmt.Sprintf("expected active turn id %s but found %s", at.activeTurnID, expectedID))
			return
		}
		at.mu.Lock()
		at.steered = append(at.steered, steerPrompt)
		at.mu.Unlock()
		sendResp(id, map[string]any{"turnId": at.activeTurnID})
		if strings.Contains(steerPrompt, "[FINISH]") {
			at.finish()
		}

	case "turn/interrupt":
		tid, _ := params["threadId"].(string)
		turnID, _ := params["turnId"].(string)

		stateMu.Lock()
		at := activeTurns[tid]
		stateMu.Unlock()
		if at == nil {
			sendErr(id, -32602, "no active turn on thread")
			return
		}
		if turnID != at.activeTurnID {
			sendErr(id, -32602, fmt.Sprintf("expected active turn id %s but found %s", at.activeTurnID, turnID))
			return
		}
		sendResp(id, map[string]any{})
		at.interrupt()

	default:
		sendErr(id, -32601, "unsupported method: "+req.Method)
	}
}

func clearActiveTurn(at *activeTurn) {
	stateMu.Lock()
	if activeTurns[at.threadID] == at {
		delete(activeTurns, at.threadID)
	}
	stateMu.Unlock()
}

func runTurn(at *activeTurn, cwd, model, prompt string) {
	defer clearActiveTurn(at)

	tid := at.threadID
	turnID := at.activeTurnID

	sendNotif("turn/started", map[string]any{
		"threadId": tid,
		"turnId":   turnID,
	})

	if strings.Contains(prompt, "[EMIT_CMD_AND_FILES]") {
		sendNotif("item/started", map[string]any{
			"threadId": tid,
			"turnId":   turnID,
			"item":     map[string]any{"type": "commandExecution", "command": "go test ./..."},
		})
		sendNotif("item/completed", map[string]any{
			"threadId": tid,
			"turnId":   turnID,
			"item":     map[string]any{"type": "commandExecution", "command": "go test ./...", "exitCode": 0, "status": "completed"},
		})
		sendNotif("item/started", map[string]any{
			"threadId": tid,
			"turnId":   turnID,
			"item":     map[string]any{"type": "commandExecution", "command": "lint --strict"},
		})
		sendNotif("item/completed", map[string]any{
			"threadId": tid,
			"turnId":   turnID,
			"item":     map[string]any{"type": "commandExecution", "command": "lint --strict", "exitCode": 2, "status": "failed"},
		})
		sendNotif("item/completed", map[string]any{
			"threadId": tid,
			"turnId":   turnID,
			"item": map[string]any{
				"type": "fileChange",
				"changes": []map[string]any{
					{"path": "added.go", "kind": "added"},
					{"path": "updated.go", "kind": map[string]any{"type": "update"}},
					{"path": "deleted.go", "kind": map[string]any{"kind": "delete"}},
				},
			},
		})
		sendNotif("item/agentMessage/delta", map[string]any{
			"threadId": tid,
			"turnId":   turnID,
			"delta":    "partial-progress-text",
		})
		if reWaitFile.MatchString(prompt) || reSlow.MatchString(prompt) {
			sendNotif("item/started", map[string]any{
				"threadId": tid,
				"turnId":   turnID,
				"item":     map[string]any{"type": "commandExecution", "command": "running-active-step"},
			})
		}
	}

	if strings.Contains(prompt, "[PROGRESS]") {
		for i := 1; i <= 2; i++ {
			cmd := fmt.Sprintf("progress-step-%d", i)
			sendNotif("item/started", map[string]any{
				"threadId": tid,
				"turnId":   turnID,
				"item":     map[string]any{"type": "commandExecution", "command": cmd},
			})
			time.Sleep(20 * time.Millisecond)
			sendNotif("item/completed", map[string]any{
				"threadId": tid,
				"turnId":   turnID,
				"item":     map[string]any{"type": "commandExecution", "command": cmd, "exitCode": 0, "status": "completed"},
			})
		}
	}

	if m := reCreateFile.FindStringSubmatch(prompt); len(m) == 2 && cwd != "" {
		_ = os.WriteFile(filepath.Join(cwd, m[1]), []byte("created by fakecodex\n"), 0o600)
	}
	if m := reModifyFile.FindStringSubmatch(prompt); len(m) == 2 && cwd != "" {
		_ = os.WriteFile(filepath.Join(cwd, m[1]), []byte("modified by fakecodex\nline2\n"), 0o600)
	}

	if m := reDupError.FindStringSubmatch(prompt); len(m) == 2 {
		errMsg := m[1]
		sendNotif("error", map[string]any{
			"threadId":  tid,
			"turnId":    turnID,
			"willRetry": false,
			"error":     map[string]any{"message": errMsg},
		})
		sendNotif("error", map[string]any{
			"threadId":  tid,
			"turnId":    turnID,
			"willRetry": false,
			"error":     map[string]any{"message": errMsg},
		})
		sendNotif("turn/completed", map[string]any{
			"threadId": tid,
			"turn": map[string]any{
				"id":     turnID,
				"status": "failed",
				"error":  map[string]any{"message": errMsg},
			},
		})
		return
	}

	signalFileIfRequested(prompt)
	if waitForDirectives(prompt, at) {
		sendNotif("turn/completed", map[string]any{
			"threadId": tid,
			"turn": map[string]any{
				"id":     turnID,
				"status": "interrupted",
			},
		})
		return
	}

	at.mu.Lock()
	steered := strings.Join(at.steered, "; ")
	at.mu.Unlock()

	answer := fmt.Sprintf("FAKE_OK pid=%d cwd=%s model=%s nomcp=%v steered=[%s] prompt=%s",
		os.Getpid(), cwd, model, noMCPFlag, steered, prompt)

	sendNotif("item/agentMessage/delta", map[string]any{
		"threadId": tid,
		"turnId":   turnID,
		"delta":    answer,
	})
	sendNotif("item/completed", map[string]any{
		"threadId": tid,
		"turnId":   turnID,
		"item":     map[string]any{"type": "agentMessage", "text": answer},
	})
	sendNotif("turn/completed", map[string]any{
		"threadId": tid,
		"turn": map[string]any{
			"id":     turnID,
			"status": "completed",
		},
	})
}

func runReview(at *activeTurn, targetJSON string, emitDriftStart bool) {
	defer clearActiveTurn(at)

	tid := at.threadID
	if emitDriftStart || at.activeTurnID == at.outerTurnID {
		sendNotif("turn/started", map[string]any{
			"threadId": tid,
			"turnId":   at.activeTurnID,
		})
	} else {
		// In REVIEW_DRIFT_REJECT mode, emit turn/started with outer ID so activeTurnID stays drifted until steer/interrupt.
		sendNotif("turn/started", map[string]any{
			"threadId": tid,
			"turnId":   at.outerTurnID,
		})
	}

	signalFileIfRequested(targetJSON)
	if waitForDirectives(targetJSON, at) {
		sendNotif("turn/completed", map[string]any{
			"threadId": tid,
			"turn": map[string]any{
				"id":     at.activeTurnID,
				"status": "interrupted",
			},
		})
		return
	}

	at.mu.Lock()
	steered := strings.Join(at.steered, "; ")
	at.mu.Unlock()

	reviewText := fmt.Sprintf("REVIEW_OK pid=%d nomcp=%v steered=[%s] target=%s",
		os.Getpid(), noMCPFlag, steered, targetJSON)
	sendNotif("item/completed", map[string]any{
		"threadId": tid,
		"turnId":   at.activeTurnID,
		"item":     map[string]any{"type": "exitedReviewMode", "review": reviewText},
	})
	sendNotif("turn/completed", map[string]any{
		"threadId": tid,
		"turn": map[string]any{
			"id":     at.activeTurnID,
			"status": "completed",
		},
	})
}

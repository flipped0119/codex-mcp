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
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type rpcMsg struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

type clientRPCResp struct {
	Result json.RawMessage
	ErrCode int
	ErrMsg  string
}

type threadState struct {
	ID             string
	ParentID       string
	CWD            string
	Model          string
	Effort         string
	Sandbox        string
	ApprovalPolicy string
	Title          string
	Source         string
	Originator     string
	UpdatedAt      time.Time
	UpdatedSeq     int64
	TokensUsed     int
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
	writeMu            sync.Mutex
	stateMu            sync.Mutex
	threads            = make(map[string]*threadState)
	activeTurns        = make(map[string]*activeTurn)
	pendingClientResps = make(map[string]chan clientRPCResp)
	seqCounter         atomic.Int64
	serverReqSeq       atomic.Int64
	noMCPFlag          bool
)

var (
	reSlow             = regexp.MustCompile(`\[SLOW:(\d+)\]`)
	reWaitFile         = regexp.MustCompile(`\[WAIT_FILE:([^\]]+)\]`)
	reSignalFile       = regexp.MustCompile(`\[SIGNAL_FILE:([^\]]+)\]`)
	reCreateFile       = regexp.MustCompile(`\[CREATE_FILE:([^\]]+)\]`)
	reModifyFile       = regexp.MustCompile(`\[MODIFY_FILE:([^\]]+)\]`)
	reDupError         = regexp.MustCompile(`\[DUP_ERROR:([^\]]+)\]`)
	reApproveCmdCustom = regexp.MustCompile(`\[APPROVE_CMD:([^\]]+)\]`)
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

func normalizeIDKey(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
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
	return "r:" + string(trimmed)
}

func sendServerRequest(method string, params any, cancelCh <-chan struct{}) (clientRPCResp, bool) {
	idStr := fmt.Sprintf("srv-%d", serverReqSeq.Add(1))
	idKey := "s:" + idStr
	ch := make(chan clientRPCResp, 1)

	stateMu.Lock()
	pendingClientResps[idKey] = ch
	stateMu.Unlock()

	defer func() {
		stateMu.Lock()
		delete(pendingClientResps, idKey)
		stateMu.Unlock()
	}()

	sendJSON(map[string]any{
		"id":     idStr,
		"method": method,
		"params": params,
	})

	select {
	case resp := <-ch:
		return resp, false
	case <-cancelCh:
		return clientRPCResp{}, true
	}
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
			var msg rpcMsg
			if json.Unmarshal(trimmed, &msg) == nil {
				if msg.Method == "" {
					if key := normalizeIDKey(msg.ID); key != "" {
						stateMu.Lock()
						ch := pendingClientResps[key]
						stateMu.Unlock()
						if ch != nil {
							resp := clientRPCResp{Result: msg.Result}
							if msg.Error != nil {
								resp.ErrCode = msg.Error.Code
								resp.ErrMsg = msg.Error.Message
							}
							select {
							case ch <- resp:
							default:
							}
						}
					}
				} else {
					handleRPC(&msg)
				}
			}
		}
		if err != nil {
			return
		}
	}
}

func handleRPC(req *rpcMsg) {
	idTrim := bytes.TrimSpace(req.ID)
	if len(idTrim) == 0 || bytes.Equal(idTrim, []byte("null")) {
		return
	}
	var id int64
	if err := json.Unmarshal(idTrim, &id); err != nil {
		return
	}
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
			"userAgent": fmt.Sprintf("codex-fake/3.2.0 nomcp=%v pid=%d", noMCPFlag, os.Getpid()),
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
		seq := seqCounter.Add(1)
		tid := fmt.Sprintf("thr-%d-%d", os.Getpid(), seq)
		cwd, _ := params["cwd"].(string)
		model, _ := params["model"].(string)
		if model == "" {
			model = "gpt-5.4"
		}
		sandbox, _ := params["sandbox"].(string)
		approvalPolicy, _ := params["approvalPolicy"].(string)
		if approvalPolicy == "" {
			approvalPolicy = "never"
		}
		effort := "medium"
		if cfg, ok := params["config"].(map[string]any); ok {
			if e, ok := cfg["model_reasoning_effort"].(string); ok && e != "" {
				effort = e
			}
		}
		stateMu.Lock()
		threads[tid] = &threadState{
			ID:             tid,
			CWD:            cwd,
			Model:          model,
			Effort:         effort,
			Sandbox:        sandbox,
			ApprovalPolicy: approvalPolicy,
			Source:         "app-server",
			Originator:     "codex-mcp",
			UpdatedAt:      time.Now().UTC(),
			UpdatedSeq:     seq,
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
		approvalPolicy, _ := params["approvalPolicy"].(string)
		seq := seqCounter.Add(1)
		stateMu.Lock()
		ts := threads[tid]
		if ts == nil {
			ap := approvalPolicy
			if ap == "" {
				ap = "never"
			}
			ts = &threadState{
				ID:             tid,
				CWD:            cwd,
				Model:          "gpt-5.4",
				Effort:         "medium",
				ApprovalPolicy: ap,
				Source:         "app-server",
				Originator:     "codex-mcp",
			}
			threads[tid] = ts
		}
		if cwd != "" {
			ts.CWD = cwd
		}
		if model != "" {
			ts.Model = model
		}
		if approvalPolicy != "" {
			ts.ApprovalPolicy = approvalPolicy
		}
		ts.UpdatedAt = time.Now().UTC()
		ts.UpdatedSeq = seq
		resModel := ts.Model
		resEffort := ts.Effort
		stateMu.Unlock()
		sendResp(id, map[string]any{
			"model":           resModel,
			"reasoningEffort": resEffort,
		})

	case "thread/fork":
		parentID, _ := params["threadId"].(string)
		cwd, _ := params["cwd"].(string)
		model, _ := params["model"].(string)
		sandbox, _ := params["sandbox"].(string)
		approvalPolicy, _ := params["approvalPolicy"].(string)
		seq := seqCounter.Add(1)
		newID := fmt.Sprintf("thr-fork-%d-%d", os.Getpid(), seq)

		stateMu.Lock()
		parent := threads[parentID]
		resCWD := cwd
		resModel := model
		resEffort := "medium"
		resSandbox := sandbox
		resApproval := approvalPolicy
		resTitle := ""
		if parent != nil {
			if resCWD == "" {
				resCWD = parent.CWD
			}
			if resModel == "" {
				resModel = parent.Model
			}
			if parent.Effort != "" {
				resEffort = parent.Effort
			}
			if resSandbox == "" {
				resSandbox = parent.Sandbox
			}
			if resApproval == "" {
				resApproval = parent.ApprovalPolicy
			}
			resTitle = parent.Title
		}
		if resModel == "" {
			resModel = "gpt-5.4"
		}
		if resApproval == "" {
			resApproval = "never"
		}
		threads[newID] = &threadState{
			ID:             newID,
			ParentID:       parentID,
			CWD:            resCWD,
			Model:          resModel,
			Effort:         resEffort,
			Sandbox:        resSandbox,
			ApprovalPolicy: resApproval,
			Title:          resTitle,
			Source:         "fork",
			Originator:     "codex-mcp",
			UpdatedAt:      time.Now().UTC(),
			UpdatedSeq:     seq,
		}
		stateMu.Unlock()

		sendResp(id, map[string]any{
			"thread": map[string]any{
				"id":  newID,
				"cwd": resCWD,
			},
			"cwd":             resCWD,
			"model":           resModel,
			"reasoningEffort": resEffort,
		})

	case "thread/list":
		limit := 15
		if rawLim, ok := params["limit"].(float64); ok && rawLim >= 1 {
			limit = int(rawLim)
		}
		cwdFilter, _ := params["cwd"].(string)
		searchTerm, _ := params["searchTerm"].(string)
		searchLower := strings.ToLower(strings.TrimSpace(searchTerm))

		stateMu.Lock()
		all := make([]*threadState, 0, len(threads))
		for _, ts := range threads {
			if cwdFilter != "" && ts.CWD != cwdFilter && !strings.HasPrefix(ts.CWD, cwdFilter+string(filepath.Separator)) {
				continue
			}
			if searchLower != "" {
				hay := strings.ToLower(ts.ID + " " + ts.Title + " " + ts.CWD + " " + ts.Model)
				if !strings.Contains(hay, searchLower) {
					continue
				}
			}
			cp := *ts
			all = append(all, &cp)
		}
		stateMu.Unlock()

		sort.Slice(all, func(i, j int) bool {
			if !all[i].UpdatedAt.Equal(all[j].UpdatedAt) {
				return all[i].UpdatedAt.After(all[j].UpdatedAt)
			}
			return all[i].UpdatedSeq > all[j].UpdatedSeq
		})

		var nextCursor any
		if len(all) > limit {
			nextCursor = all[limit].ID
			all = all[:limit]
		}
		data := make([]map[string]any, 0, len(all))
		for _, ts := range all {
			data = append(data, map[string]any{
				"id":              ts.ID,
				"cwd":             ts.CWD,
				"model":           ts.Model,
				"reasoningEffort": ts.Effort,
				"source":          ts.Source,
				"originator":      ts.Originator,
				"title":           ts.Title,
				"updatedAt":       ts.UpdatedAt.Format(time.RFC3339Nano),
				"tokensUsed":      ts.TokensUsed,
			})
		}
		sendResp(id, map[string]any{
			"data":       data,
			"nextCursor": nextCursor,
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
		approvalPolicy, _ := params["approvalPolicy"].(string)
		outputSchema, _ := params["outputSchema"].(map[string]any)
		rawInput, _ := params["input"].([]any)
		prompt := extractPrompt(rawInput)

		seq := seqCounter.Add(1)
		stateMu.Lock()
		ts := threads[tid]
		if ts != nil {
			if cwd == "" {
				cwd = ts.CWD
			}
			if model == "" {
				model = ts.Model
			}
			if approvalPolicy != "" {
				ts.ApprovalPolicy = approvalPolicy
			} else {
				approvalPolicy = ts.ApprovalPolicy
			}
			if ts.Title == "" && prompt != "" {
				ts.Title = prompt
			}
			ts.UpdatedAt = time.Now().UTC()
			ts.UpdatedSeq = seq
			ts.TokensUsed += len(prompt) + 10
		}
		if approvalPolicy == "" {
			approvalPolicy = "never"
		}
		turnID := fmt.Sprintf("turn-%d", seq)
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
		go runTurn(at, cwd, model, approvalPolicy, outputSchema, prompt)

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

func runTurn(at *activeTurn, cwd, model, approvalPolicy string, outputSchema map[string]any, prompt string) {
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

	var interactionNotes []string
	extractDecision := func(resp clientRPCResp) string {
		if resp.ErrCode != 0 {
			return fmt.Sprintf("err:%d", resp.ErrCode)
		}
		var body struct {
			Decision string `json:"decision"`
		}
		_ = json.Unmarshal(resp.Result, &body)
		return body.Decision
	}
	extractLegacyReviewDecision := func(resp clientRPCResp) string {
		if resp.ErrCode != 0 {
			return fmt.Sprintf("err:%d", resp.ErrCode)
		}
		var body struct {
			Decision any `json:"decision"`
		}
		if err := json.Unmarshal(resp.Result, &body); err != nil {
			return "invalid_json"
		}
		switch d := body.Decision.(type) {
		case string:
			switch d {
			case "approved", "approved_for_session", "abort", "timed_out":
				return d
			default:
				return "invalid_review_decision:" + d
			}
		case map[string]any:
			if denied, ok := d["denied"].(map[string]any); ok {
				if rej, ok := denied["rejection"].(string); ok {
					return "denied:" + rej
				}
			}
			return "invalid_review_decision_obj"
		default:
			return "invalid_review_decision_type"
		}
	}

	if strings.Contains(prompt, "[APPROVE_CMD]") || reApproveCmdCustom.MatchString(prompt) {
		cmdStr := "echo approved-cmd"
		reasonStr := "Confirm shell command"
		if m := reApproveCmdCustom.FindStringSubmatch(prompt); len(m) == 2 {
			cmdStr = m[1]
			reasonStr = "Confirm command: " + m[1]
		}
		resp, cancelled := sendServerRequest("item/commandExecution/requestApproval", map[string]any{
			"threadId": tid,
			"turnId":   turnID,
			"itemId":   "item-cmd-1",
			"command":  cmdStr,
			"cwd":      cwd,
			"reason":   reasonStr,
		}, at.cancelCh)
		if cancelled {
			sendNotif("turn/completed", map[string]any{
				"threadId": tid,
				"turn":     map[string]any{"id": turnID, "status": "interrupted"},
			})
			return
		}
		interactionNotes = append(interactionNotes, "approved_cmd="+extractDecision(resp))
	}

	if strings.Contains(prompt, "[APPROVE_FILE]") {
		resp, cancelled := sendServerRequest("item/fileChange/requestApproval", map[string]any{
			"threadId":  tid,
			"turnId":    turnID,
			"itemId":    "item-file-1",
			"reason":    "Confirm file patch",
			"grantRoot": cwd,
		}, at.cancelCh)
		if cancelled {
			sendNotif("turn/completed", map[string]any{
				"threadId": tid,
				"turn":     map[string]any{"id": turnID, "status": "interrupted"},
			})
			return
		}
		interactionNotes = append(interactionNotes, "approved_file="+extractDecision(resp))
	}

	if strings.Contains(prompt, "[APPROVE_LEGACY_CMD]") {
		resp, cancelled := sendServerRequest("execCommandApproval", map[string]any{
			"conversationId": tid,
			"turnId":         turnID,
			"callId":         "call-legacy-1",
			"command":        []string{"echo", "legacy-cmd"},
			"cwd":            cwd,
			"reason":         "Legacy command approval",
		}, at.cancelCh)
		if cancelled {
			sendNotif("turn/completed", map[string]any{
				"threadId": tid,
				"turn":     map[string]any{"id": turnID, "status": "interrupted"},
			})
			return
		}
		interactionNotes = append(interactionNotes, "approved_legacy="+extractLegacyReviewDecision(resp))
	}

	if strings.Contains(prompt, "[APPROVE_LEGACY_PATCH]") {
		resp, cancelled := sendServerRequest("applyPatchApproval", map[string]any{
			"conversationId": tid,
			"turnId":         turnID,
			"callId":         "call-legacy-patch-1",
			"grantRoot":      cwd,
			"reason":         "Legacy patch approval",
		}, at.cancelCh)
		if cancelled {
			sendNotif("turn/completed", map[string]any{
				"threadId": tid,
				"turn":     map[string]any{"id": turnID, "status": "interrupted"},
			})
			return
		}
		interactionNotes = append(interactionNotes, "approved_legacy_patch="+extractLegacyReviewDecision(resp))
	}

	if strings.Contains(prompt, "[AUTO_RESOLVE_REQ]") {
		idStr := fmt.Sprintf("srv-%d", serverReqSeq.Add(1))
		sendJSON(map[string]any{
			"id":     idStr,
			"method": "item/commandExecution/requestApproval",
			"params": map[string]any{
				"threadId": tid,
				"turnId":   turnID,
				"itemId":   "item-autoresolve-1",
				"command":  "echo auto-resolved",
				"cwd":      cwd,
				"reason":   "Auto-resolved by guardian",
			},
		})
		time.Sleep(150 * time.Millisecond)
		sendNotif("serverRequest/resolved", map[string]any{
			"threadId":  tid,
			"requestId": idStr,
		})
		time.Sleep(150 * time.Millisecond)
		interactionNotes = append(interactionNotes, "auto_resolved="+idStr)
	}

	if strings.Contains(prompt, "[ASK_INPUT]") {
		resp, cancelled := sendServerRequest("item/tool/requestUserInput", map[string]any{
			"threadId": tid,
			"turnId":   turnID,
			"itemId":   "item-input-1",
			"questions": []map[string]any{
				{
					"id":       "env",
					"header":   "Environment",
					"question": "Select deployment target",
					"options": []map[string]any{
						{"label": "staging", "description": "Staging cluster"},
						{"label": "prod", "description": "Production cluster"},
					},
				},
			},
		}, at.cancelCh)
		if cancelled {
			sendNotif("turn/completed", map[string]any{
				"threadId": tid,
				"turn":     map[string]any{"id": turnID, "status": "interrupted"},
			})
			return
		}
		if resp.ErrCode != 0 {
			interactionNotes = append(interactionNotes, fmt.Sprintf("user_input_err=%d", resp.ErrCode))
		} else {
			interactionNotes = append(interactionNotes, "user_input="+string(bytes.TrimSpace(resp.Result)))
		}
	}

	if strings.Contains(prompt, "[TWO_APPROVALS]") {
		var wg sync.WaitGroup
		decisions := make([]string, 2)
		var anyCancelled atomic.Bool
		for idx := 0; idx < 2; idx++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				resp, cancelled := sendServerRequest("item/commandExecution/requestApproval", map[string]any{
					"threadId": tid,
					"turnId":   turnID,
					"itemId":   fmt.Sprintf("item-multi-%d", i+1),
					"command":  fmt.Sprintf("echo multi-%d", i+1),
					"cwd":      cwd,
					"reason":   fmt.Sprintf("Confirm command %d", i+1),
				}, at.cancelCh)
				if cancelled {
					anyCancelled.Store(true)
					return
				}
				decisions[i] = extractDecision(resp)
			}(idx)
		}
		wg.Wait()
		if anyCancelled.Load() {
			sendNotif("turn/completed", map[string]any{
				"threadId": tid,
				"turn":     map[string]any{"id": turnID, "status": "interrupted"},
			})
			return
		}
		interactionNotes = append(interactionNotes, "two_approvals="+strings.Join(decisions, ","))
	}

	if strings.Contains(prompt, "[UNSUPPORTED_SERVER_REQ]") {
		resp, cancelled := sendServerRequest("account/chatgptAuthTokens/refresh", map[string]any{
			"threadId": tid,
		}, at.cancelCh)
		if cancelled {
			sendNotif("turn/completed", map[string]any{
				"threadId": tid,
				"turn":     map[string]any{"id": turnID, "status": "interrupted"},
			})
			return
		}
		interactionNotes = append(interactionNotes, fmt.Sprintf("unsupported_err_code=%d", resp.ErrCode))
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

	var answer string
	if outputSchema != nil {
		structured := map[string]any{
			"ok":              true,
			"schema_received": true,
			"schema_type":     outputSchema["type"],
			"approval_policy": approvalPolicy,
			"cwd":             cwd,
			"model":           model,
			"prompt":          prompt,
		}
		if len(interactionNotes) > 0 {
			structured["interactions"] = interactionNotes
		}
		rawAns, _ := json.Marshal(structured)
		answer = string(rawAns)
	} else {
		extra := ""
		if len(interactionNotes) > 0 {
			extra = " " + strings.Join(interactionNotes, " ")
		}
		answer = fmt.Sprintf("FAKE_OK pid=%d cwd=%s model=%s nomcp=%v approvalPolicy=%s steered=[%s]%s prompt=%s",
			os.Getpid(), cwd, model, noMCPFlag, approvalPolicy, steered, extra, prompt)
	}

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

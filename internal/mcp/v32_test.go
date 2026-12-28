package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	mcpgolib "github.com/mark3labs/mcp-go/mcp"

	"github.com/flipped0119/codex-mcp/internal/appserver"
	"github.com/flipped0119/codex-mcp/internal/config"
	"github.com/flipped0119/codex-mcp/internal/persistence"
)

func TestV32OutputSchemaAndApprovalPolicy(t *testing.T) {
	te := setupTestEnv(t, "")
	ctx := context.Background()

	// Invalid output_schema shapes rejected cleanly on codex_exec.
	for _, bad := range []any{"not-an-object", []any{"bad"}, 42} {
		errRes, isErr := te.callTool(ctx, "codex_exec", map[string]any{
			"prompt":        "bad schema",
			"output_schema": bad,
		})
		if !isErr || !strings.Contains(fmt.Sprint(errRes["error"]), "output_schema") {
			t.Fatalf("expected output_schema validation error for %T, got isErr=%v res=%#v", bad, isErr, errRes)
		}
	}

	// Invalid approval_policy rejected.
	errRes, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt":          "bad policy",
		"approval_policy": "always-ask",
	})
	if !isErr || !strings.Contains(fmt.Sprint(errRes["error"]), "approval_policy") {
		t.Fatalf("expected approval_policy validation error, got isErr=%v res=%#v", isErr, errRes)
	}

	// Valid output_schema + approval_policy="on-request".
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"ok": map[string]any{"type": "boolean"},
		},
		"required": []string{"ok"},
	}
	res, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt":          "structured output test",
		"approval_policy": "on-request",
		"output_schema":   schema,
	})
	if isErr || res["ok"] != true {
		t.Fatalf("codex_exec failed: isErr=%v res=%#v", isErr, res)
	}
	if res["approval_policy"] != "on-request" {
		t.Fatalf("expected approval_policy=on-request, got %#v", res["approval_policy"])
	}
	ansStr, _ := res["answer"].(string)
	var parsed map[string]any
	if err := json.Unmarshal([]byte(ansStr), &parsed); err != nil {
		t.Fatalf("expected JSON structured answer, got %q: %v", ansStr, err)
	}
	if parsed["schema_received"] != true || parsed["approval_policy"] != "on-request" {
		t.Fatalf("unexpected structured answer: %#v", parsed)
	}

	// Resume rejects non-object output_schema cleanly.
	sid, _ := res["session_id"].(string)
	badResume, isErr := te.callTool(ctx, "codex_resume", map[string]any{
		"session_id":    sid,
		"prompt":        "bad resume schema",
		"output_schema": []any{"invalid"},
	})
	if !isErr || !strings.Contains(fmt.Sprint(badResume["error"]), "output_schema") {
		t.Fatalf("expected output_schema validation error on resume, got isErr=%v res=%#v", isErr, badResume)
	}

	// Fork with prompt also rejects non-object output_schema cleanly.
	badFork, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":        "fork",
		"session_id":    sid,
		"prompt":        "bad fork schema",
		"output_schema": "not-an-object",
	})
	if !isErr || !strings.Contains(fmt.Sprint(badFork["error"]), "output_schema") {
		t.Fatalf("expected output_schema validation error on fork, got isErr=%v res=%#v", isErr, badFork)
	}

	// Resume inherits approval_policy="on-request" and supports output_schema.
	resResume, isErr := te.callTool(ctx, "codex_resume", map[string]any{
		"session_id":    sid,
		"prompt":        "resume structured test",
		"output_schema": schema,
	})
	if isErr || resResume["ok"] != true {
		t.Fatalf("codex_resume failed: isErr=%v res=%#v", isErr, resResume)
	}
	if resResume["approval_policy"] != "on-request" {
		t.Fatalf("expected inherited approval_policy=on-request on resume, got %#v", resResume["approval_policy"])
	}
	var parsedResume map[string]any
	if err := json.Unmarshal([]byte(fmt.Sprint(resResume["answer"])), &parsedResume); err != nil {
		t.Fatalf("expected JSON answer on resume: %v", err)
	}
	if parsedResume["schema_received"] != true || parsedResume["approval_policy"] != "on-request" {
		t.Fatalf("unexpected resume structured answer: %#v", parsedResume)
	}
}

func TestV32InteractiveApprovalsAndUserInputBridge(t *testing.T) {
	te := setupTestEnv(t, "")
	t.Setenv("CODEX_MCP_MAX_EXEC_ROUNDS_PER_CWD", "0")
	ctx := context.Background()

	// 1. Sync codex_exec pauses on [APPROVE_CMD], returns ok=true status=waitingForInput.
	res, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt":          "[APPROVE_CMD] run command",
		"approval_policy": "on-request",
	})
	if isErr || res["ok"] != true || res["status"] != "waitingForInput" {
		t.Fatalf("expected waitingForInput ok=true, got isErr=%v res=%#v", isErr, res)
	}
	sid, _ := res["session_id"].(string)
	pending, _ := res["pending_requests"].([]any)
	if len(pending) != 1 {
		t.Fatalf("expected 1 pending request, got %#v", res["pending_requests"])
	}
	firstReq, _ := pending[0].(map[string]any)
	if firstReq["kind"] != "approve_command" || firstReq["command"] != "echo approved-cmd" {
		t.Fatalf("unexpected pending request: %#v", firstReq)
	}
	if !strings.Contains(fmt.Sprint(res["hint"]), `action="respond"`) {
		t.Fatalf("expected respond hint, got %#v", res["hint"])
	}

	// codex_status reports waitingForInput as active and slot remains occupied.
	stRes, isErr := te.callTool(ctx, "codex_status", map[string]any{"detail": "summary"})
	if isErr {
		t.Fatalf("codex_status failed: %#v", stRes)
	}
	activeTurns, _ := stRes["active_turns"].([]any)
	if len(activeTurns) != 1 {
		t.Fatalf("expected 1 active turn while waitingForInput, got %#v", activeTurns)
	}
	at0, _ := activeTurns[0].(map[string]any)
	if at0["status"] != "waitingForInput" {
		t.Fatalf("expected active turn status=waitingForInput, got %#v", at0)
	}

	// Respond omitting request_id (ergonomic single-pending shortcut).
	respRes, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "respond",
		"session_id": sid,
		"decision":   "accept",
	})
	if isErr || respRes["ok"] != true || asInt(respRes["remaining_pending_requests"]) != 0 {
		t.Fatalf("respond failed: isErr=%v res=%#v", isErr, respRes)
	}

	// Poll completes with approved_cmd=accept.
	pollRes, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "poll",
		"session_id": sid,
		"wait_sec":   10,
	})
	if isErr || pollRes["ok"] != true || pollRes["status"] != "completed" {
		t.Fatalf("poll after respond failed: isErr=%v res=%#v", isErr, pollRes)
	}
	if !strings.Contains(fmt.Sprint(pollRes["answer"]), "approved_cmd=accept") {
		t.Fatalf("expected approved_cmd=accept in answer, got %q", pollRes["answer"])
	}

	// 1b. Native command approval redacts secrets in pending_requests, supports single poll wakeup, and handles decline.
	const cmdSecret = "test-secret-approval-999999"
	t.Setenv("OPENAI_API_KEY", cmdSecret)
	config.ClearRuntimeSecrets()

	declStart, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt":          "[SLOW:80][APPROVE_CMD:echo " + cmdSecret + "] decline and redact",
		"approval_policy": "on-request",
		"background":      true,
	})
	if isErr || declStart["ok"] != true {
		t.Fatalf("bg command approval start failed: %#v", declStart)
	}
	declSID, _ := declStart["session_id"].(string)
	pollStart := time.Now()
	declWait, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "poll",
		"session_id": declSID,
		"wait_sec":   10,
	})
	if isErr || declWait["ok"] != true || declWait["status"] != "waitingForInput" {
		t.Fatalf("expected single poll to wake on waitingForInput, got isErr=%v res=%#v", isErr, declWait)
	}
	if elapsed := time.Since(pollStart); elapsed > 3*time.Second {
		t.Fatalf("single poll did not wake immediately on waitingForInput (elapsed=%v)", elapsed)
	}
	declRaw, _ := json.Marshal(declWait["pending_requests"])
	if strings.Contains(string(declRaw), cmdSecret) || !strings.Contains(string(declRaw), "[REDACTED]") {
		t.Fatalf("expected secret redacted in pending_requests, got %s", string(declRaw))
	}
	declResp, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "respond",
		"session_id": declSID,
		"decision":   "decline",
	})
	if isErr || declResp["ok"] != true {
		t.Fatalf("decline respond failed: isErr=%v res=%#v", isErr, declResp)
	}
	declDone, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "poll",
		"session_id": declSID,
		"wait_sec":   10,
	})
	if isErr || declDone["status"] != "completed" || !strings.Contains(fmt.Sprint(declDone["answer"]), "approved_cmd=decline") {
		t.Fatalf("expected approved_cmd=decline after decline, got %#v", declDone)
	}

	// 2. File change approval with explicit request_id and acceptForSession.
	fileRes, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt":          "[APPROVE_FILE] patch file",
		"approval_policy": "untrusted",
	})
	if isErr || fileRes["status"] != "waitingForInput" {
		t.Fatalf("expected waitingForInput for file approval, got %#v", fileRes)
	}
	fileSID, _ := fileRes["session_id"].(string)
	filePending := fileRes["pending_requests"].([]any)[0].(map[string]any)
	if filePending["kind"] != "approve_file_change" {
		t.Fatalf("expected approve_file_change, got %#v", filePending)
	}
	_, isErr = te.callTool(ctx, "codex_control", map[string]any{
		"action":     "respond",
		"session_id": fileSID,
		"request_id": filePending["request_id"],
		"decision":   "acceptForSession",
	})
	if isErr {
		t.Fatal("respond for file approval failed")
	}
	fileDone, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "poll",
		"session_id": fileSID,
		"wait_sec":   10,
	})
	if isErr || fileDone["status"] != "completed" || !strings.Contains(fmt.Sprint(fileDone["answer"]), "approved_file=acceptForSession") {
		t.Fatalf("unexpected file approval completion: %#v", fileDone)
	}

	// 3. Legacy execCommandApproval alias (conversationId + argv array).
	legRes, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt":          "[APPROVE_LEGACY_CMD] legacy cmd",
		"approval_policy": "on-request",
	})
	if isErr || legRes["status"] != "waitingForInput" {
		t.Fatalf("expected waitingForInput for legacy approval, got %#v", legRes)
	}
	legSID, _ := legRes["session_id"].(string)
	legPending := legRes["pending_requests"].([]any)[0].(map[string]any)
	if legPending["kind"] != "approve_command" || legPending["command"] != "echo legacy-cmd" {
		t.Fatalf("unexpected legacy pending request: %#v", legPending)
	}
	_, isErr = te.callTool(ctx, "codex_control", map[string]any{
		"action":     "respond",
		"session_id": legSID,
		"decision":   "decline",
	})
	if isErr {
		t.Fatal("respond for legacy approval failed")
	}
	legDone, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "poll",
		"session_id": legSID,
		"wait_sec":   10,
	})
	if isErr || legDone["status"] != "completed" || !strings.Contains(fmt.Sprint(legDone["answer"]), "approved_legacy=denied:declined") {
		t.Fatalf("unexpected legacy approval completion: %#v", legDone)
	}

	// 3b. Legacy applyPatchApproval maps acceptForSession -> approved_for_session.
	legPatchRes, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt":          "[APPROVE_LEGACY_PATCH] legacy patch",
		"approval_policy": "on-request",
	})
	if isErr || legPatchRes["status"] != "waitingForInput" {
		t.Fatalf("expected waitingForInput for legacy patch approval, got %#v", legPatchRes)
	}
	legPatchSID, _ := legPatchRes["session_id"].(string)
	_, isErr = te.callTool(ctx, "codex_control", map[string]any{
		"action":     "respond",
		"session_id": legPatchSID,
		"decision":   "acceptForSession",
	})
	if isErr {
		t.Fatal("respond for legacy patch approval failed")
	}
	legPatchDone, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "poll",
		"session_id": legPatchSID,
		"wait_sec":   10,
	})
	if isErr || legPatchDone["status"] != "completed" || !strings.Contains(fmt.Sprint(legPatchDone["answer"]), "approved_legacy_patch=approved_for_session") {
		t.Fatalf("unexpected legacy patch approval completion: %#v", legPatchDone)
	}

	// 4. User input request with all 3 normalized answer shapes.
	answerShapes := []struct {
		name    string
		answers map[string]any
		expect  string
	}{
		{
			name:    "string",
			answers: map[string]any{"env": "staging"},
			expect:  `{"answers":{"env":{"answers":["staging"]}}}`,
		},
		{
			name:    "array",
			answers: map[string]any{"env": []any{"staging", "prod"}},
			expect:  `{"answers":{"env":{"answers":["staging","prod"]}}}`,
		},
		{
			name:    "native_object",
			answers: map[string]any{"env": map[string]any{"answers": []any{"prod"}}},
			expect:  `{"answers":{"env":{"answers":["prod"]}}}`,
		},
	}
	for _, tc := range answerShapes {
		t.Run("user_input_"+tc.name, func(t *testing.T) {
			inRes, isErr := te.callTool(ctx, "codex_exec", map[string]any{
				"prompt":          "[ASK_INPUT] pick env",
				"approval_policy": "on-request",
			})
			if isErr || inRes["status"] != "waitingForInput" {
				t.Fatalf("expected waitingForInput, got %#v", inRes)
			}
			inSID, _ := inRes["session_id"].(string)
			inPending := inRes["pending_requests"].([]any)[0].(map[string]any)
			if inPending["kind"] != "user_input" || inPending["questions"] == nil {
				t.Fatalf("unexpected user_input pending request: %#v", inPending)
			}
			if tc.name == "string" {
				// Invalid answers must fail validation without dropping the pending request.
				badAns, badErr := te.callTool(ctx, "codex_control", map[string]any{
					"action":     "respond",
					"session_id": inSID,
					"answers":    "not-an-object",
				})
				if !badErr || !strings.Contains(fmt.Sprint(badAns["error"]), "answers") {
					t.Fatalf("expected answers validation error, got isErr=%v res=%#v", badErr, badAns)
				}
			}
			rRes, isErr := te.callTool(ctx, "codex_control", map[string]any{
				"action":     "respond",
				"session_id": inSID,
				"answers":    tc.answers,
			})
			if isErr || rRes["ok"] != true {
				t.Fatalf("respond failed: %#v", rRes)
			}
			doneRes, isErr := te.callTool(ctx, "codex_control", map[string]any{
				"action":     "poll",
				"session_id": inSID,
				"wait_sec":   10,
			})
			if isErr || doneRes["status"] != "completed" {
				t.Fatalf("poll failed: %#v", doneRes)
			}
			if !strings.Contains(fmt.Sprint(doneRes["answer"]), tc.expect) {
				t.Fatalf("expected normalized answers %s in %q", tc.expect, doneRes["answer"])
			}
		})
	}

	// 5. Multiple simultaneous pending requests require explicit request_id.
	twoRes, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt":          "[TWO_APPROVALS] two cmds",
		"approval_policy": "on-request",
		"background":      true,
	})
	if isErr || twoRes["ok"] != true {
		t.Fatalf("two approvals start failed: %#v", twoRes)
	}
	twoSID, _ := twoRes["session_id"].(string)
	var twoPending []any
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		pRes, _ := te.callTool(ctx, "codex_control", map[string]any{
			"action":     "poll",
			"session_id": twoSID,
		})
		if list, ok := pRes["pending_requests"].([]any); ok && len(list) == 2 {
			twoPending = list
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(twoPending) != 2 {
		t.Fatalf("expected 2 simultaneous pending requests, got %d", len(twoPending))
	}
	// Omitting request_id must fail when >1 pending.
	ambigRes, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "respond",
		"session_id": twoSID,
		"decision":   "accept",
	})
	if !isErr || !strings.Contains(fmt.Sprint(ambigRes["error"]), "request_id") {
		t.Fatalf("expected ambiguity error requiring request_id, got isErr=%v res=%#v", isErr, ambigRes)
	}
	req1 := twoPending[0].(map[string]any)["request_id"]
	req2 := twoPending[1].(map[string]any)["request_id"]
	r1, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "respond",
		"session_id": twoSID,
		"request_id": req1,
		"decision":   "accept",
	})
	if isErr || asInt(r1["remaining_pending_requests"]) != 1 {
		t.Fatalf("expected 1 remaining pending request after first respond, got %#v", r1)
	}
	r2, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "respond",
		"session_id": twoSID,
		"request_id": req2,
		"decision":   "decline",
	})
	if isErr || asInt(r2["remaining_pending_requests"]) != 0 {
		t.Fatalf("expected 0 remaining pending requests after second respond, got %#v", r2)
	}
	twoDone, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "poll",
		"session_id": twoSID,
		"wait_sec":   10,
	})
	if isErr || twoDone["status"] != "completed" {
		t.Fatalf("two approvals turn did not complete: %#v", twoDone)
	}

	// 6. Unsupported server request gets immediate -32601 and never hangs.
	unsupRes, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt": "[UNSUPPORTED_SERVER_REQ] check -32601",
	})
	if isErr || unsupRes["status"] != "completed" {
		t.Fatalf("unsupported server req test failed: %#v", unsupRes)
	}
	if !strings.Contains(fmt.Sprint(unsupRes["answer"]), "unsupported_err_code=-32601") {
		t.Fatalf("expected -32601 error code in answer, got %q", unsupRes["answer"])
	}

	// 7. Batch poll wakes immediately when a session enters waitingForInput.
	bgStart, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt":          "[SLOW:120][APPROVE_CMD] batch wake",
		"approval_policy": "on-request",
		"background":      true,
	})
	if isErr || bgStart["ok"] != true {
		t.Fatalf("bg start failed: %#v", bgStart)
	}
	bgSID, _ := bgStart["session_id"].(string)
	batchRes, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":      "poll",
		"session_ids": []any{bgSID},
		"wait_mode":   "any",
		"wait_sec":    10,
	})
	if isErr || batchRes["ok"] != true {
		t.Fatalf("batch poll failed: %#v", batchRes)
	}
	if !strings.Contains(fmt.Sprint(batchRes["waiting_input_ids"]), bgSID) {
		t.Fatalf("expected %s in waiting_input_ids, got %#v", bgSID, batchRes)
	}
	if len(batchRes["failed_ids"].([]any)) != 0 {
		t.Fatalf("waitingForInput should not be classified as failed_ids: %#v", batchRes)
	}
	// Finish the batch session cleanly.
	_, _ = te.callTool(ctx, "codex_control", map[string]any{
		"action":     "respond",
		"session_id": bgSID,
		"decision":   "accept",
	})
	_, _ = te.callTool(ctx, "codex_control", map[string]any{
		"action":     "poll",
		"session_id": bgSID,
		"wait_sec":   10,
	})
}

func TestV32WaitingForInputInterruptAndShutdownCleanup(t *testing.T) {
	te := setupTestEnv(t, "")
	t.Setenv("CODEX_MCP_MAX_EXEC_ROUNDS_PER_CWD", "0")
	ctx := context.Background()

	// 1. Interrupt while waitingForInput clears pending_requests and releases slot & active turn tracking.
	res, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt":          "[APPROVE_CMD] interrupt while waiting",
		"approval_policy": "on-request",
	})
	if isErr || res["status"] != "waitingForInput" {
		t.Fatalf("expected waitingForInput, got isErr=%v res=%#v", isErr, res)
	}
	sid, _ := res["session_id"].(string)

	total, execCount, reviewCount := te.srv.Mgr.CountActiveTurns()
	if total != 1 || execCount != 1 || reviewCount != 0 || len(te.srv.Mgr.ActiveTurns()) != 1 {
		t.Fatalf("expected waitingForInput to count as 1 active exec turn, got (%d,%d,%d) active=%d",
			total, execCount, reviewCount, len(te.srv.Mgr.ActiveTurns()))
	}
	if stats := te.srv.SlotStats(); stats.ActiveTotal != 1 {
		t.Fatalf("expected 1 occupied slot while waitingForInput, got %#v", stats)
	}

	intRes, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "interrupt",
		"session_id": sid,
	})
	if isErr || intRes["ok"] != true {
		t.Fatalf("interrupt while waitingForInput failed: isErr=%v res=%#v", isErr, intRes)
	}
	doneRes, _ := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "poll",
		"session_id": sid,
		"wait_sec":   10,
	})
	if doneRes["status"] != "interrupted" || doneRes["ok"] != false {
		t.Fatalf("expected interrupted terminal state after interrupt, got res=%#v", doneRes)
	}
	if doneRes["pending_requests"] != nil {
		t.Fatalf("expected pending_requests cleared after interrupt, got %#v", doneRes["pending_requests"])
	}
	if total, _, _ := te.srv.Mgr.CountActiveTurns(); total != 0 || len(te.srv.Mgr.ActiveTurns()) != 0 {
		t.Fatalf("expected 0 active turns after interrupt, got total=%d list=%d", total, len(te.srv.Mgr.ActiveTurns()))
	}
	if stats := te.srv.SlotStats(); stats.ActiveTotal != 0 {
		t.Fatalf("expected 0 occupied slots after interrupt, got %#v", stats)
	}

	// 2. Shutdown while waitingForInput cleanly finalizes turn, clears active accounting, and releases slot.
	res2, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt":          "[APPROVE_CMD] shutdown while waiting",
		"approval_policy": "on-request",
	})
	if isErr || res2["status"] != "waitingForInput" {
		t.Fatalf("expected waitingForInput before shutdown, got isErr=%v res=%#v", isErr, res2)
	}
	if total, _, _ := te.srv.Mgr.CountActiveTurns(); total != 1 {
		t.Fatalf("expected 1 active turn before shutdown, got %d", total)
	}

	te.srv.Shutdown("test_waiting_shutdown")

	if total, _, _ := te.srv.Mgr.CountActiveTurns(); total != 0 || len(te.srv.Mgr.ActiveTurns()) != 0 {
		t.Fatalf("expected 0 active turns after Shutdown, got total=%d list=%d", total, len(te.srv.Mgr.ActiveTurns()))
	}
	if stats := te.srv.SlotStats(); stats.ActiveTotal != 0 {
		t.Fatalf("expected 0 occupied slots after Shutdown, got %#v", stats)
	}
}

func TestV32ThreadForkAndThreadDiscovery(t *testing.T) {
	te := setupTestEnv(t, "")
	ctx := context.Background()

	// Verify summary detail stays lightweight and does NOT cold-spawn app-server.
	sumRes, isErr := te.callTool(ctx, "codex_status", map[string]any{"detail": "summary"})
	if isErr || sumRes["server_version"] != config.ServerVersion {
		t.Fatalf("unexpected summary status: isErr=%v res=%#v", isErr, sumRes)
	}
	appInfo, _ := sumRes["app_server"].(map[string]any)
	if appInfo["running"] != false {
		t.Fatalf("detail=summary should not cold-spawn app-server: %#v", appInfo)
	}

	// Start a parent thread with approval_policy="on-request".
	parentRes, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt":          "alpha-needle parent thread work",
		"approval_policy": "on-request",
	})
	if isErr || parentRes["ok"] != true {
		t.Fatalf("parent exec failed: %#v", parentRes)
	}
	parentSID, _ := parentRes["session_id"].(string)

	// Fork WITHOUT prompt: returns new session_id and preserves approval_policy.
	forkOnly, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "fork",
		"session_id": parentSID,
	})
	if isErr || forkOnly["ok"] != true || forkOnly["action"] != "fork" {
		t.Fatalf("fork without prompt failed: isErr=%v res=%#v", isErr, forkOnly)
	}
	forkSID, _ := forkOnly["session_id"].(string)
	if forkSID == "" || forkSID == parentSID || forkOnly["parent_session_id"] != parentSID {
		t.Fatalf("unexpected fork IDs: parent=%s fork=%#v", parentSID, forkOnly)
	}
	if forkOnly["approval_policy"] != "on-request" {
		t.Fatalf("expected forked thread to inherit approval_policy=on-request, got %#v", forkOnly)
	}

	// Resuming the promptless forked thread remembers approval_policy="on-request".
	resForkResume, isErr := te.callTool(ctx, "codex_resume", map[string]any{
		"session_id": forkSID,
		"prompt":     "beta-needle resumed fork",
	})
	if isErr || resForkResume["ok"] != true || resForkResume["approval_policy"] != "on-request" {
		t.Fatalf("resume on forked thread failed: %#v", resForkResume)
	}

	// Fork WITH prompt + output_schema starts a turn and attaches parent_session_id + round_budget.
	forkWithPrompt, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "fork",
		"session_id": parentSID,
		"prompt":     "gamma-needle forked turn",
		"output_schema": map[string]any{
			"type": "object",
		},
	})
	if isErr || forkWithPrompt["ok"] != true {
		t.Fatalf("fork with prompt failed: isErr=%v res=%#v", isErr, forkWithPrompt)
	}
	if forkWithPrompt["parent_session_id"] != parentSID {
		t.Fatalf("expected parent_session_id=%s, got %#v", parentSID, forkWithPrompt["parent_session_id"])
	}
	if forkWithPrompt["round_budget"] == nil {
		t.Fatalf("expected round_budget attached on fork-with-prompt: %#v", forkWithPrompt)
	}
	if !strings.Contains(fmt.Sprint(forkWithPrompt["answer"]), `"schema_received":true`) {
		t.Fatalf("expected output_schema forwarded on fork turn, got %q", forkWithPrompt["answer"])
	}

	// Thread discovery via codex_status(detail="threads").
	thRes, isErr := te.callTool(ctx, "codex_status", map[string]any{
		"detail": "threads",
		"limit":  2,
	})
	if isErr {
		t.Fatalf("codex_status(detail=threads) failed: %#v", thRes)
	}
	threads, _ := thRes["threads"].([]any)
	if len(threads) != 2 {
		t.Fatalf("expected limit=2 threads, got %d (%#v)", len(threads), threads)
	}
	if thRes["next_cursor"] == nil {
		t.Fatalf("expected next_cursor when >2 threads exist, got %#v", thRes)
	}

	// Search filtering via codex_status(detail="threads", search="alpha-needle").
	searchRes, isErr := te.callTool(ctx, "codex_status", map[string]any{
		"detail": "threads",
		"search": "alpha-needle",
	})
	if isErr {
		t.Fatalf("codex_status search failed: %#v", searchRes)
	}
	searchThreads, _ := searchRes["threads"].([]any)
	if len(searchThreads) == 0 {
		t.Fatalf("expected search hits for alpha-needle, got %#v", searchRes)
	}

	// Full detail returns both models and threads.
	fullRes, isErr := te.callTool(ctx, "codex_status", map[string]any{
		"detail": "full",
		"limit":  5,
	})
	if isErr {
		t.Fatalf("codex_status(detail=full) failed: %#v", fullRes)
	}
	fullApp, _ := fullRes["app_server"].(map[string]any)
	if fullApp["models"] == nil || fullRes["threads"] == nil {
		t.Fatalf("expected both models and threads in detail=full: app=%#v threads=%#v", fullApp, fullRes["threads"])
	}

	// CWD filtering & secret redaction in codex_status(detail="threads").
	const threadSecret = "test-thread-secret-888888"
	t.Setenv("OPENAI_API_KEY", threadSecret)
	config.ClearRuntimeSecrets()

	dirA := filepath.Join(te.workDir, "proj-a")
	dirB := filepath.Join(te.workDir, "proj-b")
	if err := os.MkdirAll(dirA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dirB, 0o755); err != nil {
		t.Fatal(err)
	}
	aRes, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"cwd":    dirA,
		"prompt": "cwd-filter-a token=" + threadSecret,
	})
	if isErr || aRes["ok"] != true {
		t.Fatalf("exec in dirA failed: %#v", aRes)
	}
	bRes, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"cwd":    dirB,
		"prompt": "cwd-filter-b work",
	})
	if isErr || bRes["ok"] != true {
		t.Fatalf("exec in dirB failed: %#v", bRes)
	}

	cwdThreadsRes, isErr := te.callTool(ctx, "codex_status", map[string]any{
		"detail": "threads",
		"cwd":    dirA,
	})
	if isErr {
		t.Fatalf("codex_status(detail=threads, cwd=dirA) failed: %#v", cwdThreadsRes)
	}
	cwdThreads, _ := cwdThreadsRes["threads"].([]any)
	if len(cwdThreads) != 1 {
		t.Fatalf("expected exactly 1 thread for dirA, got %d (%#v)", len(cwdThreads), cwdThreads)
	}
	firstThread, _ := cwdThreads[0].(map[string]any)
	if firstThread["session_id"] != aRes["session_id"] {
		t.Fatalf("expected dirA thread %v, got %#v", aRes["session_id"], firstThread)
	}
	titleStr := fmt.Sprint(firstThread["title"])
	if strings.Contains(titleStr, threadSecret) || !strings.Contains(titleStr, "[REDACTED]") {
		t.Fatalf("expected thread title to redact secret, got %q", titleStr)
	}
}

func TestV32ForkRespectsRoundBudget(t *testing.T) {
	t.Setenv("CODEX_MCP_MAX_EXEC_ROUNDS_PER_CWD", "2")
	te := setupTestEnv(t, "")
	ctx := context.Background()

	// Exec 1/2
	parentRes, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt": "round 1 parent",
	})
	if isErr || parentRes["ok"] != true {
		t.Fatalf("parent exec failed: %#v", parentRes)
	}
	parentSID, _ := parentRes["session_id"].(string)

	// Fork + prompt consumes round 2/2.
	fork1, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "fork",
		"session_id": parentSID,
		"prompt":     "round 2 forked turn",
	})
	if isErr || fork1["ok"] != true {
		t.Fatalf("first fork+prompt should succeed (2/2): isErr=%v res=%#v", isErr, fork1)
	}

	// Second fork + prompt exceeds 2/2 limit unless force=true.
	forkBlocked, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "fork",
		"session_id": parentSID,
		"prompt":     "round 3 should be blocked",
	})
	if !isErr || !strings.Contains(fmt.Sprint(forkBlocked["error"]), "round limit") {
		t.Fatalf("expected round limit error on 3rd exec/fork turn, got isErr=%v res=%#v", isErr, forkBlocked)
	}

	// Pure fork without prompt does not consume an exec round and still succeeds.
	pureFork, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "fork",
		"session_id": parentSID,
	})
	if isErr || pureFork["ok"] != true {
		t.Fatalf("pure fork without prompt should succeed even at exec round limit: isErr=%v res=%#v", isErr, pureFork)
	}

	// Fork + prompt with force=true bypasses the round limit.
	forkForced, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "fork",
		"session_id": parentSID,
		"prompt":     "forced fork turn",
		"force":      true,
	})
	if isErr || forkForced["ok"] != true {
		t.Fatalf("forced fork+prompt should succeed: isErr=%v res=%#v", isErr, forkForced)
	}
}

func TestV32AdversarialReviewMode(t *testing.T) {
	t.Setenv("CODEX_MCP_MAX_REVIEW_ROUNDS_PER_CWD", "0")
	te := setupTestEnv(t, "")
	ctx := context.Background()

	// Default uncommitted adversarial review.
	res1, isErr := te.callTool(ctx, "codex_review", map[string]any{
		"adversarial": true,
	})
	if isErr || res1["ok"] != true {
		t.Fatalf("adversarial uncommitted review failed: isErr=%v res=%#v", isErr, res1)
	}
	ans1 := fmt.Sprint(res1["answer"])
	if !strings.Contains(ans1, `"type":"custom"`) || !strings.Contains(ans1, "adversarial") || !strings.Contains(ans1, "uncommitted changes") {
		t.Fatalf("unexpected adversarial uncommitted target: %s", ans1)
	}

	// Explicit uncommitted=true + adversarial.
	resUncommitted, isErr := te.callTool(ctx, "codex_review", map[string]any{
		"uncommitted": true,
		"adversarial": true,
	})
	if isErr || resUncommitted["ok"] != true {
		t.Fatalf("explicit uncommitted adversarial review failed: isErr=%v res=%#v", isErr, resUncommitted)
	}
	ansUncommitted := fmt.Sprint(resUncommitted["answer"])
	if !strings.Contains(ansUncommitted, "uncommitted changes") || !strings.Contains(ansUncommitted, "P0/P1") {
		t.Fatalf("unexpected explicit uncommitted adversarial target: %s", ansUncommitted)
	}

	// Base branch alone + adversarial.
	resBaseOnly, isErr := te.callTool(ctx, "codex_review", map[string]any{
		"base":        "develop",
		"adversarial": true,
	})
	if isErr || resBaseOnly["ok"] != true {
		t.Fatalf("adversarial base-only review failed: isErr=%v res=%#v", isErr, resBaseOnly)
	}
	ansBaseOnly := fmt.Sprint(resBaseOnly["answer"])
	if !strings.Contains(ansBaseOnly, "git diff develop...HEAD") || !strings.Contains(ansBaseOnly, "P0/P1") {
		t.Fatalf("unexpected adversarial base-only target: %s", ansBaseOnly)
	}

	// Base branch + custom prompt + adversarial.
	res2, isErr := te.callTool(ctx, "codex_review", map[string]any{
		"base":        "main",
		"prompt":      "focus on lock ordering",
		"adversarial": true,
	})
	if isErr || res2["ok"] != true {
		t.Fatalf("adversarial base review failed: isErr=%v res=%#v", isErr, res2)
	}
	ans2 := fmt.Sprint(res2["answer"])
	if !strings.Contains(ans2, "git diff main...HEAD") || !strings.Contains(ans2, "focus on lock ordering") || !strings.Contains(ans2, "P0/P1") {
		t.Fatalf("unexpected adversarial base target: %s", ans2)
	}

	// Commit + title + adversarial.
	res3, isErr := te.callTool(ctx, "codex_review", map[string]any{
		"commit":      "deadbeef",
		"title":       "refactor auth",
		"adversarial": true,
	})
	if isErr || res3["ok"] != true {
		t.Fatalf("adversarial commit review failed: isErr=%v res=%#v", isErr, res3)
	}
	ans3 := fmt.Sprint(res3["answer"])
	if !strings.Contains(ans3, "git show deadbeef") || !strings.Contains(ans3, "refactor auth") {
		t.Fatalf("unexpected adversarial commit target: %s", ans3)
	}

	// Conflicting base + commit still rejected even with adversarial=true.
	conflictRes, isErr := te.callTool(ctx, "codex_review", map[string]any{
		"base":        "main",
		"commit":      "deadbeef",
		"adversarial": true,
	})
	if !isErr || !strings.Contains(fmt.Sprint(conflictRes["error"]), "Cannot specify both") {
		t.Fatalf("expected conflict error, got isErr=%v res=%#v", isErr, conflictRes)
	}

	// Conflicting uncommitted + base still rejected even with adversarial=true.
	conflictRes2, isErr := te.callTool(ctx, "codex_review", map[string]any{
		"uncommitted": true,
		"base":        "main",
		"adversarial": true,
	})
	if !isErr || !strings.Contains(fmt.Sprint(conflictRes2["error"]), "Cannot combine") {
		t.Fatalf("expected conflict error for uncommitted+base, got isErr=%v res=%#v", isErr, conflictRes2)
	}

	// uncommitted=false + prompt + adversarial must NOT inject uncommitted git diff scope.
	resNoUncommitted, isErr := te.callTool(ctx, "codex_review", map[string]any{
		"uncommitted": false,
		"prompt":      "Audit internal/auth/jwt.go for token validation flaws",
		"adversarial": true,
	})
	if isErr || resNoUncommitted["ok"] != true {
		t.Fatalf("adversarial uncommitted=false prompt review failed: isErr=%v res=%#v", isErr, resNoUncommitted)
	}
	ansNoUncommitted := fmt.Sprint(resNoUncommitted["answer"])
	if !strings.Contains(ansNoUncommitted, "Audit internal/auth/jwt.go") || !strings.Contains(ansNoUncommitted, "P0/P1") {
		t.Fatalf("expected prompt and adversarial rubric in target: %s", ansNoUncommitted)
	}
	if strings.Contains(ansNoUncommitted, "uncommitted changes") || strings.Contains(ansNoUncommitted, "git status") {
		t.Fatalf("uncommitted=false must not inject uncommitted git diff scope: %s", ansNoUncommitted)
	}

	// Prompt-only + adversarial (uncommitted omitted) must NOT inject uncommitted git diff scope.
	resPromptOnly, isErr := te.callTool(ctx, "codex_review", map[string]any{
		"prompt":      "Audit internal/auth/jwt.go",
		"adversarial": true,
	})
	if isErr || resPromptOnly["ok"] != true {
		t.Fatalf("adversarial prompt-only review failed: isErr=%v res=%#v", isErr, resPromptOnly)
	}
	ansPromptOnly := fmt.Sprint(resPromptOnly["answer"])
	if !strings.Contains(ansPromptOnly, "Audit internal/auth/jwt.go") || !strings.Contains(ansPromptOnly, "P0/P1") {
		t.Fatalf("expected prompt and adversarial rubric in target: %s", ansPromptOnly)
	}
	if strings.Contains(ansPromptOnly, "uncommitted changes") || strings.Contains(ansPromptOnly, "git status") {
		t.Fatalf("prompt-only adversarial review must not inject uncommitted git diff scope: %s", ansPromptOnly)
	}

	// Explicit uncommitted=true + prompt + adversarial DOES include uncommitted scope and prompt.
	resUncommittedPrompt, isErr := te.callTool(ctx, "codex_review", map[string]any{
		"uncommitted": true,
		"prompt":      "focus on race conditions",
		"adversarial": true,
	})
	if isErr || resUncommittedPrompt["ok"] != true {
		t.Fatalf("adversarial uncommitted=true + prompt review failed: isErr=%v res=%#v", isErr, resUncommittedPrompt)
	}
	ansUncommittedPrompt := fmt.Sprint(resUncommittedPrompt["answer"])
	if !strings.Contains(ansUncommittedPrompt, "uncommitted changes") || !strings.Contains(ansUncommittedPrompt, "focus on race conditions") || !strings.Contains(ansUncommittedPrompt, "P0/P1") {
		t.Fatalf("expected uncommitted scope, rubric, and prompt: %s", ansUncommittedPrompt)
	}
}

func TestV32ConcurrentWaitersAllWakeOnWaitingForInput(t *testing.T) {
	te := setupTestEnv(t, "")
	t.Setenv("CODEX_MCP_MAX_EXEC_ROUNDS_PER_CWD", "0")
	ctx := context.Background()

	// Start a background turn that delays briefly before triggering waitingForInput.
	startRes, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt":          "[SLOW:200][APPROVE_CMD] concurrent broadcast wake",
		"approval_policy": "on-request",
		"background":      true,
	})
	if isErr || startRes["ok"] != true {
		t.Fatalf("background start failed: %#v", startRes)
	}
	sid, _ := startRes["session_id"].(string)

	// Launch 3 concurrent waiters (2 single polls + 1 batch poll) that all must wake quickly.
	type waitOutcome struct {
		elapsed time.Duration
		status  string
		err     error
	}
	outcomes := make([]waitOutcome, 3)
	var wg sync.WaitGroup
	wg.Add(3)
	for i := 0; i < 2; i++ {
		go func(idx int) {
			defer wg.Done()
			t0 := time.Now()
			res, isErr := te.callTool(ctx, "codex_control", map[string]any{
				"action":     "poll",
				"session_id": sid,
				"wait_sec":   10,
			})
			if isErr {
				outcomes[idx] = waitOutcome{elapsed: time.Since(t0), err: fmt.Errorf("poll error: %#v", res)}
				return
			}
			outcomes[idx] = waitOutcome{elapsed: time.Since(t0), status: fmt.Sprint(res["status"])}
		}(i)
	}
	go func() {
		defer wg.Done()
		t0 := time.Now()
		res, isErr := te.callTool(ctx, "codex_control", map[string]any{
			"action":      "poll",
			"session_ids": []any{sid},
			"wait_mode":   "any",
			"wait_sec":    10,
		})
		if isErr {
			outcomes[2] = waitOutcome{elapsed: time.Since(t0), err: fmt.Errorf("batch poll error: %#v", res)}
			return
		}
		if strings.Contains(fmt.Sprint(res["waiting_input_ids"]), sid) {
			outcomes[2] = waitOutcome{elapsed: time.Since(t0), status: "waitingForInput"}
		} else {
			outcomes[2] = waitOutcome{elapsed: time.Since(t0), status: fmt.Sprintf("missing:%#v", res)}
		}
	}()
	wg.Wait()

	for i, oc := range outcomes {
		if oc.err != nil {
			t.Fatalf("waiter %d failed: %v", i, oc.err)
		}
		if oc.status != "waitingForInput" {
			t.Fatalf("waiter %d expected status=waitingForInput, got %q", i, oc.status)
		}
		if oc.elapsed > 4*time.Second {
			t.Fatalf("waiter %d missed broadcast wakeup (elapsed=%v)", i, oc.elapsed)
		}
	}

	// Clean up turn.
	_, _ = te.callTool(ctx, "codex_control", map[string]any{
		"action":     "respond",
		"session_id": sid,
		"decision":   "accept",
	})
	_, _ = te.callTool(ctx, "codex_control", map[string]any{
		"action":     "poll",
		"session_id": sid,
		"wait_sec":   10,
	})
}

func TestV32WaitForTurnOrTimeoutDoesNotInterruptWaitingForInput(t *testing.T) {
	te := setupTestEnv(t, "")
	ctx := context.Background()

	rec := appserver.CreateTurnRecord(appserver.TurnParams{
		ThreadID:       "thr-wait-timeout-guard",
		TurnID:         "turn-wait-timeout-guard",
		Gateway:        "default",
		Tool:           "exec",
		ApprovalPolicy: "on-request",
	}, nil)
	defer persistence.FlushSessionPersistence(rec.ThreadID)

	client := appserver.NewClient(te.srv.Mgr, "default", false)
	client.RegisterTurn(rec)
	// Put turn into waitingForInput before calling waitForTurnOrTimeout with a tiny timeout + onTimeout=interrupt.
	rec.Status = "waitingForInput"

	timedOut, detached := te.srv.waitForTurnOrTimeout(ctx, mcpgolib.CallToolRequest{}, client, rec, time.Millisecond, "interrupt")
	if timedOut || detached {
		t.Fatalf("expected timedOut=false detached=false for waitingForInput, got timedOut=%v detached=%v", timedOut, detached)
	}
	if got := rec.GetStatus(); got != "waitingForInput" {
		t.Fatalf("expected waitingForInput preserved, got %q", got)
	}

	// Cancelled ctx also must NOT mark waitingForInput as detached.
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	timedOut, detached = te.srv.waitForTurnOrTimeout(cancelCtx, mcpgolib.CallToolRequest{}, client, rec, 5*time.Second, "detach")
	if timedOut || detached {
		t.Fatalf("expected timedOut=false detached=false on cancelled ctx while waitingForInput, got timedOut=%v detached=%v", timedOut, detached)
	}
}

func TestV32ServerRequestAutoResolvedCompletesCleanly(t *testing.T) {
	te := setupTestEnv(t, "")
	ctx := context.Background()

	startRes, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"prompt":          "[AUTO_RESOLVE_REQ] guardian auto-resolves",
		"approval_policy": "on-request",
		"background":      true,
	})
	if isErr || startRes["ok"] != true {
		t.Fatalf("background start failed: %#v", startRes)
	}
	sid, _ := startRes["session_id"].(string)

	// Wait until serverRequest/resolved clears waitingForInput and turn completes.
	var finalRes map[string]any
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		res, isErr := te.callTool(ctx, "codex_control", map[string]any{
			"action":     "poll",
			"session_id": sid,
			"wait_sec":   5,
		})
		if isErr {
			t.Fatalf("poll failed: %#v", res)
		}
		if res["status"] == "completed" {
			finalRes = res
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if finalRes == nil || finalRes["status"] != "completed" {
		t.Fatalf("expected turn to complete after serverRequest/resolved, got %#v", finalRes)
	}
	if finalRes["pending_requests"] != nil {
		t.Fatalf("expected no stale pending_requests after auto-resolution, got %#v", finalRes["pending_requests"])
	}
	if !strings.Contains(fmt.Sprint(finalRes["answer"]), "auto_resolved=") {
		t.Fatalf("expected auto_resolved marker in answer, got %q", finalRes["answer"])
	}
}

func TestV32ForkPersistsParentSessionIDAndPreservesParentCWD(t *testing.T) {
	te := setupTestEnv(t, "")
	t.Setenv("CODEX_MCP_MAX_EXEC_ROUNDS_PER_CWD", "0")
	ctx := context.Background()

	dirA := filepath.Join(te.workDir, "fork-repo-a")
	dirB := filepath.Join(te.workDir, "fork-repo-b")
	if err := os.MkdirAll(dirA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dirB, 0o755); err != nil {
		t.Fatal(err)
	}

	// Start parent thread in dirA.
	parentRes, isErr := te.callTool(ctx, "codex_exec", map[string]any{
		"cwd":    dirA,
		"prompt": "parent work in repo A",
	})
	if isErr || parentRes["ok"] != true {
		t.Fatalf("parent exec failed: %#v", parentRes)
	}
	parentSID, _ := parentRes["session_id"].(string)

	// 1. Background fork with prompt persists parent_session_id across polls, .latest.json, and .ndjson.
	bgFork, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "fork",
		"session_id": parentSID,
		"prompt":     "[SLOW:100] explore branch",
		"background": true,
	})
	if isErr || bgFork["ok"] != true {
		t.Fatalf("background fork failed: %#v", bgFork)
	}
	forkSID, _ := bgFork["session_id"].(string)
	if bgFork["parent_session_id"] != parentSID {
		t.Fatalf("expected parent_session_id=%s on initial fork response, got %#v", parentSID, bgFork["parent_session_id"])
	}
	pollRes, isErr := te.callTool(ctx, "codex_control", map[string]any{
		"action":     "poll",
		"session_id": forkSID,
		"wait_sec":   10,
	})
	if isErr || pollRes["status"] != "completed" {
		t.Fatalf("poll on forked turn failed: %#v", pollRes)
	}
	if pollRes["parent_session_id"] != parentSID {
		t.Fatalf("expected parent_session_id=%s preserved on subsequent poll, got %#v", parentSID, pollRes["parent_session_id"])
	}
	persistence.FlushSessionPersistence(forkSID)
	diskLatest := persistence.ReadDiskLatest(forkSID)
	if diskLatest == nil || diskLatest["parent_session_id"] != parentSID {
		t.Fatalf("expected parent_session_id=%s in .latest.json, got %#v", parentSID, diskLatest)
	}
	ndjsonPath, _, _ := persistence.StatePathsForSession(forkSID)
	ndjsonBytes, err := os.ReadFile(ndjsonPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(ndjsonBytes), fmt.Sprintf(`"parent_session_id":%q`, parentSID)) {
		t.Fatalf("expected parent_session_id in turn_started .ndjson, got:\n%s", string(ndjsonBytes))
	}

	// 2. Forking a parent thread when prevRec == nil (simulated eviction / different default CWD)
	// must NOT overwrite parent's real dirA with caller's default dirB.
	te.srv.SetSessionCWD(te.sess.SessionID(), dirB)
	sessCtx := te.srv.MCPServer().WithContext(ctx, te.sess)

	// 2a. With disk .latest.json present (prevRec == nil).
	forkArgs := map[string]any{
		"action":     "fork",
		"session_id": parentSID,
		"prompt":     "check preserved cwd from disk and server",
	}
	forkReq := mcpgolib.CallToolRequest{}
	forkReq.Params.Name = "codex_control"
	forkReq.Params.Arguments = forkArgs
	rawRes, err := te.srv.handleCodexFork(sessCtx, forkReq, forkArgs, parentSID, nil, "default", false)
	if err != nil || rawRes.IsError {
		t.Fatalf("fork with prevRec=nil (disk present) failed: err=%v res=%#v", err, rawRes)
	}
	var forkAfterEvict map[string]any
	if err := json.Unmarshal([]byte(rawRes.Content[0].(mcpgolib.TextContent).Text), &forkAfterEvict); err != nil {
		t.Fatal(err)
	}
	if forkAfterEvict["cwd"] != dirA {
		t.Fatalf("expected forked thread to preserve parent cwd %q, got %#v", dirA, forkAfterEvict["cwd"])
	}
	if !strings.Contains(fmt.Sprint(forkAfterEvict["answer"]), "cwd="+dirA) {
		t.Fatalf("expected turn/start to run in parent cwd %q, got answer %q", dirA, forkAfterEvict["answer"])
	}

	// 2b. With disk .latest.json removed (e.g. thread discovered via thread/list) and prevRec == nil:
	// omitting cwd from thread/fork must preserve parent's real dirA via forkRes.CWD / forkRes.Thread.CWD.
	_, parentLatestPath, _ := persistence.StatePathsForSession(parentSID)
	_ = os.Remove(parentLatestPath)
	forkArgs2 := map[string]any{
		"action":     "fork",
		"session_id": parentSID,
		"prompt":     "check preserved cwd from server without disk",
	}
	forkReq2 := mcpgolib.CallToolRequest{}
	forkReq2.Params.Name = "codex_control"
	forkReq2.Params.Arguments = forkArgs2
	rawRes2, err := te.srv.handleCodexFork(sessCtx, forkReq2, forkArgs2, parentSID, nil, "default", false)
	if err != nil || rawRes2.IsError {
		t.Fatalf("fork with prevRec=nil (no disk) failed: err=%v res=%#v", err, rawRes2)
	}
	var forkNoDisk map[string]any
	if err := json.Unmarshal([]byte(rawRes2.Content[0].(mcpgolib.TextContent).Text), &forkNoDisk); err != nil {
		t.Fatal(err)
	}
	if forkNoDisk["cwd"] != dirA {
		t.Fatalf("expected forked thread without disk record to preserve parent cwd %q, got %#v", dirA, forkNoDisk["cwd"])
	}
	if !strings.Contains(fmt.Sprint(forkNoDisk["answer"]), "cwd="+dirA) {
		t.Fatalf("expected turn/start without disk record to run in parent cwd %q, got answer %q", dirA, forkNoDisk["answer"])
	}
}

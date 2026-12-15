package main

import (
	"context"
	"encoding/json"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

type codexFake struct {
	finishSteered <-chan struct{}
	*fakeAgent
	mu        sync.Mutex
	turnN     int
	open      map[string]chan string
	decisions []string
	refreshed []string
}

func newCodexFake(t *testing.T) *codexFake {
	c := &codexFake{fakeAgent: newFakeAgent(t, "codex-app-server-v2-schema.json", false), open: map[string]chan string{}}
	c.handle = c.serveRequest
	return c
}

func codexFakeThread(id string) map[string]any {
	return map[string]any{
		"cliVersion": "0.174.0", "createdAt": 1800000000, "updatedAt": 1800000000, "cwd": "/work", "ephemeral": false,
		"id": id, "sessionId": id, "modelProvider": "openai", "preview": "", "projectId": nil, "source": "appServer",
		"status": map[string]any{"type": "idle"}, "turns": []any{}, "name": "Fake thread",
	}
}

func codexFakeThreadResponse(id string) map[string]any {
	return map[string]any{
		"thread": codexFakeThread(id), "model": "gpt-test", "modelProvider": "openai", "approvalPolicy": "never",
		"approvalsReviewer": "user", "cwd": "/work", "sandbox": map[string]any{"type": "workspaceWrite"},
	}
}

func codexTurnObj(id, status string) map[string]any {
	return map[string]any{"id": id, "items": []any{}, "status": status}
}

func (c *codexFake) serveRequest(conn *fakeConn, method string, params json.RawMessage) (any, *rpcWireError) {
	var p struct {
		ThreadID       string `json:"threadId"`
		TurnID         string `json:"turnId"`
		ExpectedTurnID string `json:"expectedTurnId"`
		Input          []struct {
			Text string `json:"text"`
		} `json:"input"`
	}
	_ = json.Unmarshal(params, &p)
	switch method {
	case "initialize":
		return map[string]any{"codexHome": "/home/u/.codex", "platformFamily": "unix", "platformOs": "linux", "userAgent": "codex_cli_rs/0.174.0"}, nil
	case "thread/start":
		return codexFakeThreadResponse("thr-1"), nil
	case "thread/resume":
		return codexFakeThreadResponse(p.ThreadID), nil
	case "account/login/start":
		return map[string]any{"type": "chatgptAuthTokens"}, nil
	case "thread/unsubscribe":
		return map[string]any{"status": "unsubscribed"}, nil
	case "thread/list":
		return map[string]any{"data": []any{codexFakeThread("thr-1")}}, nil
	case "model/list":
		return map[string]any{"data": []any{map[string]any{"id": "gpt-test", "model": "gpt-test", "displayName": "GPT Test", "description": "", "hidden": false, "isDefault": true, "defaultReasoningEffort": "medium", "supportedReasoningEfforts": []any{}}}}, nil
	case "turn/steer":
		c.mu.Lock()
		ch := c.open[p.ExpectedTurnID]
		c.mu.Unlock()
		if ch == nil {
			return nil, &rpcWireError{Code: -32600, Message: "no active turn"}
		}
		ch <- p.Input[0].Text
		return map[string]any{"turnId": p.ExpectedTurnID}, nil
	case "turn/interrupt":
		c.mu.Lock()
		ch := c.open[p.TurnID]
		c.mu.Unlock()
		if ch != nil {
			close(ch)
		}
		return map[string]any{}, nil
	case "turn/start":
		c.mu.Lock()
		c.turnN++
		id := "turn-" + string(rune('0'+c.turnN))
		var steer chan string
		text := p.Input[0].Text
		if strings.Contains(text, "GATE") {
			steer = make(chan string, 1)
			c.open[id] = steer
		}
		c.mu.Unlock()
		go c.playTurn(conn, p.ThreadID, id, text, steer)
		return map[string]any{"turn": codexTurnObj(id, "inProgress")}, nil
	}
	return nil, &rpcWireError{Code: rpcMethodNotFound, Message: "no " + method}
}

func (c *codexFake) playTurn(conn *fakeConn, thread, turn, text string, steer chan string) {
	time.Sleep(5 * time.Millisecond)
	now := time.Now().UnixMilli()
	conn.sendNotification("turn/started", map[string]any{"threadId": thread, "turn": codexTurnObj(turn, "inProgress")})
	conn.sendNotification("item/started", map[string]any{"threadId": thread, "turnId": turn, "startedAtMs": now,
		"item": map[string]any{"type": "commandExecution", "id": "cmd-1", "command": "go test ./...", "commandActions": []any{}, "cwd": "/work", "status": "inProgress"}})
	ans := conn.ask("item/commandExecution/requestApproval", map[string]any{"threadId": thread, "turnId": turn, "itemId": "cmd-1", "startedAtMs": now})
	var d struct {
		Decision string `json:"decision"`
	}
	_ = json.Unmarshal(ans, &d)
	c.mu.Lock()
	c.decisions = append(c.decisions, d.Decision)
	c.mu.Unlock()
	conn.sendNotification("item/completed", map[string]any{"threadId": thread, "turnId": turn, "completedAtMs": now,
		"item": map[string]any{"type": "commandExecution", "id": "cmd-1", "command": "go test ./...", "commandActions": []any{}, "cwd": "/work", "status": "declined"}})
	if strings.Contains(text, "REFRESH") {
		ans := conn.ask("account/chatgptAuthTokens/refresh", map[string]any{"reason": "unauthorized"})
		var r struct {
			AccessToken string `json:"accessToken"`
		}
		_ = json.Unmarshal(ans, &r)
		c.mu.Lock()
		c.refreshed = append(c.refreshed, r.AccessToken)
		c.mu.Unlock()
	}
	status := "completed"
	if steer != nil {
		s, ok := <-steer
		if ok && c.finishSteered != nil {
			<-c.finishSteered
		}
		if ok {
			text = s
		} else {
			status = "interrupted"
		}
		c.mu.Lock()
		delete(c.open, turn)
		c.mu.Unlock()
	}
	if status == "completed" {
		conn.sendNotification("item/agentMessage/delta", map[string]any{"threadId": thread, "turnId": turn, "itemId": "msg-" + turn, "delta": "Hel"})
		conn.sendNotification("item/completed", map[string]any{"threadId": thread, "turnId": turn, "completedAtMs": now,
			"item": map[string]any{"type": "agentMessage", "id": "msg-" + turn, "text": "Hello " + text}})
	}
	usage := map[string]any{"cachedInputTokens": 0, "inputTokens": 900, "outputTokens": 100, "reasoningOutputTokens": 0, "totalTokens": 1000}
	conn.sendNotification("thread/tokenUsage/updated", map[string]any{"threadId": thread, "turnId": turn, "tokenUsage": map[string]any{"last": usage, "total": usage, "modelContextWindow": 272000}})
	conn.sendNotification("turn/completed", map[string]any{"threadId": thread, "turn": codexTurnObj(turn, status)})
}

func testCodexBackend(t *testing.T, c *codexFake, opts map[string]any) *selfHostedBackend {
	t.Helper()
	t.Setenv("SUPERVISOR_REMOTE_MACHINES_FILE", filepath.Join(t.TempDir(), "none.json"))
	if opts == nil {
		opts = map[string]any{}
	}
	opts["cwd"] = "/work"
	b, err := newCodexAppServerBackend("farm-codex", opts)
	if err != nil {
		t.Fatal(err)
	}
	sb := b.(*selfHostedBackend)
	sb.launch = c.launcher()
	t.Cleanup(func() {
		liveAgentSessions.mu.Lock()
		var ss []*agentSession
		for _, s := range liveAgentSessions.m {
			if s.b == sb {
				ss = append(ss, s)
			}
		}
		liveAgentSessions.mu.Unlock()
		for _, s := range ss {
			s.shutdown(context.Background())
		}
	})
	return sb
}

func TestCodexAppServerTurnLifecycle(t *testing.T) {
	c := newCodexFake(t)
	b := testCodexBackend(t, c, map[string]any{"effort": "high"})
	if !reflect.DeepEqual(b.cmd.Argv, []string{"codex", "app-server"}) {
		t.Fatalf("argv = %v", b.cmd.Argv)
	}
	state, snap, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_cx1", Prompt: "hi", Model: "gpt-test"})
	if err != nil {
		t.Fatal(err)
	}
	if snap.SessionID != "thr-1" || snap.Model != "gpt-test" {
		t.Fatalf("spawn = %+v", snap)
	}
	state, snap, events := refreshUntilDone(t, b, state)
	if snap.Status != "done" || snap.Report != "Hello hi" || snap.Usage == nil || snap.Usage.Used != 1000 || snap.Usage.Limit != 272000 {
		t.Fatalf("done = %+v usage=%+v", snap, snap.Usage)
	}
	want := []string{"user: hi", "assistant: Tool: command: go test ./... (declined)", "assistant: Hello hi"}
	if got := eventTexts(events); !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %q", got)
	}
	start := c.lastParams("thread/start")
	if start["approvalPolicy"] != "never" || start["sandbox"] != "workspace-write" || start["cwd"] != "/work" || start["model"] != "gpt-test" {
		t.Fatalf("thread/start = %v", start)
	}
	if c.lastParams("turn/start")["effort"] != "high" || c.called("initialized") != 1 {
		t.Fatalf("turn/start = %v initialized=%d", c.lastParams("turn/start"), c.called("initialized"))
	}
	if !reflect.DeepEqual(c.decisions, []string{"decline"}) {
		t.Fatalf("approval answers = %v", c.decisions)
	}
	_, snap, err = b.Cancel(context.Background(), state)
	if err != nil || snap.Status != "done" || c.called("thread/unsubscribe") != 1 {
		t.Fatalf("release = %+v, %v", snap, err)
	}
	c.assertClean()
}

func TestCodexAppServerSteerAndInterrupt(t *testing.T) {
	c := newCodexFake(t)
	// Hold completion until the test has observed the in-flight steer acknowledgement.
	finish := make(chan struct{})
	c.finishSteered = finish
	b := testCodexBackend(t, c, map[string]any{"approvals": "accept"})
	state, _, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_cx2", Prompt: "GATE"})
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "turn open", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return len(c.open) == 1
	})
	waitUntil(t, "turn started", func() bool {
		s := lookupAgentSession("sub_cx2")
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.proto.(*codexProtocol).turnID != ""
	})
	state, snap, err := b.Steer(context.Background(), state, "steered")
	close(finish)
	if err != nil || snap.Status != "running" {
		t.Fatalf("steer = %+v, %v", snap, err)
	}
	if p := c.lastParams("turn/steer"); p["expectedTurnId"] != "turn-1" {
		t.Fatalf("turn/steer = %v", p)
	}
	state, snap, _ = refreshUntilDone(t, b, state)
	if snap.Report != "Hello steered" || c.called("turn/start") != 1 || !reflect.DeepEqual(c.decisions, []string{"accept"}) {
		t.Fatalf("steered turn = %+v turns=%d decisions=%v", snap, c.called("turn/start"), c.decisions)
	}

	state, _, err = b.Steer(context.Background(), state, "GATE again")
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "second turn started", func() bool {
		s := lookupAgentSession("sub_cx2")
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.proto.(*codexProtocol).turnID == "turn-2"
	})
	_, snap, err = b.Cancel(context.Background(), state)
	if err != nil || snap.Status != "canceled" || c.lastParams("turn/interrupt")["turnId"] != "turn-2" {
		t.Fatalf("interrupt = %+v, %v (%v)", snap, err, c.lastParams("turn/interrupt"))
	}
	c.assertClean()
}

func TestCodexAppServerResumeAndInventories(t *testing.T) {
	c := newCodexFake(t)
	b := testCodexBackend(t, c, nil)
	state, _, err := b.Resume(context.Background(), "thr-old", backendSpawnSpec{JobID: "sub_cx3", Prompt: "go on"})
	if err != nil {
		t.Fatal(err)
	}
	if p := c.lastParams("thread/resume"); p["threadId"] != "thr-old" || c.called("thread/start") != 0 {
		t.Fatalf("thread/resume = %v", p)
	}
	_, snap, _ := refreshUntilDone(t, b, state)
	if snap.SessionID != "thr-old" || snap.Report != "Hello go on" {
		t.Fatalf("resumed = %+v", snap)
	}
	sessions, err := b.List(context.Background(), "sessions", nil)
	if err != nil || len(sessions.([]map[string]any)) != 1 || sessions.([]map[string]any)[0]["id"] != "thr-1" {
		t.Fatalf("sessions = %v, %v", sessions, err)
	}
	models, err := b.List(context.Background(), "models", nil)
	if err != nil || models.([]map[string]any)[0]["id"] != "gpt-test" {
		t.Fatalf("models = %v, %v", models, err)
	}
	for _, bad := range []map[string]any{{"sandbox": "open"}, {"approval_policy": "always"}, {"approvals": "maybe"}} {
		if _, err := newCodexAppServerBackend("x", bad); err == nil {
			t.Errorf("options %v accepted", bad)
		}
	}
	if b, err := newCodexAppServerBackend("x", nil); b != nil || err != nil {
		t.Fatalf("implicit codex backend = %v, %v", b, err)
	}
	c.assertClean()
}

func TestGrokAgentKindIsACPWithGrokCommand(t *testing.T) {
	t.Setenv("SUPERVISOR_REMOTE_MACHINES_FILE", filepath.Join(t.TempDir(), "none.json"))
	b, err := newGrokAgentBackend("farm-grok", map[string]any{"path": []any{"~/bin"}})
	if err != nil {
		t.Fatal(err)
	}
	sb := b.(*selfHostedBackend)
	if sb.Kind() != "grok-agent" || !reflect.DeepEqual(sb.cmd.Argv, []string{"grok", "agent", "stdio"}) {
		t.Fatalf("grok backend = %s %v", sb.Kind(), sb.cmd.Argv)
	}
	if !backendKind("grok-agent") || !backendKind("acp") || !backendKind("codex-app-server") {
		t.Fatal("self-hosted kinds not registered")
	}
}

func TestCodexApprovalAnswersMatchSchema(t *testing.T) {
	schema := loadProtoSchema(t, "codex-app-server-v2-schema.json")
	methods := []string{"item/commandExecution/requestApproval", "item/fileChange/requestApproval", "item/permissions/requestApproval", "applyPatchApproval", "execCommandApproval", "item/tool/requestUserInput", "mcpServer/elicitation/request"}
	for _, policy := range []string{"decline", "accept"} {
		b, err := newCodexAppServerBackend("x", map[string]any{"approvals": policy, "cwd": "/w"})
		if err != nil {
			t.Fatal(err)
		}
		s := &agentSession{b: b.(*selfHostedBackend)}
		p := &codexProtocol{}
		for _, m := range methods {
			params := json.RawMessage(`{"permissions":{"network":{"enabled":true}}}`)
			res, rerr := p.onRequest(s, m, params)
			if rerr != nil {
				t.Fatalf("%s: %v", m, rerr)
			}
			raw, _ := json.Marshal(res)
			if err := schema.check(m, "Response", raw); err != nil {
				t.Errorf("%s policy %s: %v", m, policy, err)
			}
		}
	}
}

func TestCodexAppServerLoginWithMintedTokens(t *testing.T) {
	c := newCodexFake(t)
	b := testCodexBackend(t, c, map[string]any{"login": "chatgpt_tokens", "token_command": `printf '{"access_token":"tok-1","account_id":"acct-1","plan_type":"pro"}'`})
	state, _, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_cx4", Prompt: "REFRESH please"})
	if err != nil {
		t.Fatal(err)
	}
	if p := c.lastParams("account/login/start"); p["type"] != "chatgptAuthTokens" || p["accessToken"] != "tok-1" || p["chatgptAccountId"] != "acct-1" || p["chatgptPlanType"] != "pro" {
		t.Fatalf("login = %v", p)
	}
	_, snap, _ := refreshUntilDone(t, b, state)
	if snap.Status != "done" || !reflect.DeepEqual(c.refreshed, []string{"tok-1"}) {
		t.Fatalf("refresh = %+v %v", snap, c.refreshed)
	}
	if _, err := newCodexAppServerBackend("x", map[string]any{"login": "chatgpt_tokens"}); err == nil {
		t.Fatal("login without token_command accepted")
	}
	c.assertClean()
}

func TestCodexSpawnThinkingOverridesMachineEffort(t *testing.T) {
	c := newCodexFake(t)
	b := testCodexBackend(t, c, map[string]any{"effort": "high"})
	state, snap, err := b.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_cx_eff", Prompt: "x", Model: "gpt-test:xhigh"})
	if err != nil {
		t.Fatal(err)
	}
	if c.lastParams("thread/start")["model"] != "gpt-test" || snap.Fields["effort"] != "xhigh" {
		t.Fatalf("model split = %v fields=%v", c.lastParams("thread/start"), snap.Fields)
	}
	state, _ = waitCodexTurn(t, b, state)
	if c.lastParams("turn/start")["effort"] != "xhigh" {
		t.Fatalf("turn/start effort = %v", c.lastParams("turn/start")["effort"])
	}
	state, _, err = b.Steer(context.Background(), state, "again")
	if err != nil {
		t.Fatal(err)
	}
	waitCodexTurn(t, b, state)
	if c.lastParams("turn/start")["effort"] != "xhigh" {
		t.Fatal("steered turn lost the spawn effort")
	}
	b2 := testCodexBackend(t, newCodexFake(t), map[string]any{"effort": "high"})
	st2, _, err := b2.Spawn(context.Background(), backendSpawnSpec{JobID: "sub_cx_eff2", Prompt: "x"})
	if err != nil {
		t.Fatal(err)
	}
	waitCodexTurn(t, b2, st2)
	c.assertClean()
}

func waitCodexTurn(t *testing.T, b agentBackend, state json.RawMessage) (json.RawMessage, backendSnapshot) {
	t.Helper()
	st, snap, _ := refreshUntilDone(t, b, state)
	return st, snap
}

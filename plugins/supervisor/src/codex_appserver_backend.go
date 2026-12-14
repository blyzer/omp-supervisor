package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

func init() {
	backendFactories["codex-app-server"] = newCodexAppServerBackend
	backendFactories["grok-agent"] = newGrokAgentBackend
	backendKindDescriptions["codex-app-server"] = "self-hosted codex app-server"
	backendKindDescriptions["grok-agent"] = "self-hosted grok agent (ACP)"
}

func newGrokAgentBackend(alias string, options map[string]any) (agentBackend, error) {
	if options == nil {
		return nil, nil
	}
	opts := map[string]any{"agent": "grok"}
	for k, v := range options {
		opts[k] = v
	}
	return newACPBackend("grok-agent", alias, opts)
}

func newCodexAppServerBackend(alias string, options map[string]any) (agentBackend, error) {
	if options == nil {
		return nil, nil
	}
	switch p, _ := options["approval_policy"].(string); p {
	case "", "never", "on-request", "untrusted":
	default:
		return nil, fmt.Errorf("approval_policy must be never, on-request or untrusted, got %q", p)
	}
	switch p, _ := options["sandbox"].(string); p {
	case "", "read-only", "workspace-write", "danger-full-access":
	default:
		return nil, fmt.Errorf("sandbox must be read-only, workspace-write or danger-full-access, got %q", p)
	}
	switch p, _ := options["approvals"].(string); p {
	case "", "accept", "decline":
	default:
		return nil, fmt.Errorf("approvals must be accept or decline, got %q", p)
	}
	switch p, _ := options["login"].(string); p {
	case "":
	case "api_key", "chatgpt_tokens":
		if c, _ := options["token_command"].(string); strings.TrimSpace(c) == "" {
			return nil, fmt.Errorf("login %q needs token_command", p)
		}
	default:
		return nil, fmt.Errorf("login must be api_key or chatgpt_tokens, got %q", p)
	}
	b, err := newSelfHostedBackend("codex-app-server", alias, options, []string{"codex", "app-server"}, func(*selfHostedBackend) agentProtocol { return &codexProtocol{} })
	if err != nil {
		return nil, err
	}

	b.steerMode = steerModeTurn
	return b, nil
}

type codexThread struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	Model string `json:"model"`
}

type codexThreadResponse struct {
	Thread codexThread `json:"thread"`
	Model  string      `json:"model"`
}

type codexTurn struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Error  *struct {
		Message string `json:"message"`
	} `json:"error"`
}

type codexItem struct {
	Type    string `json:"type"`
	ID      string `json:"id"`
	Text    string `json:"text"`
	Command string `json:"command"`
	Status  string `json:"status"`
	Server  string `json:"server"`
	Tool    string `json:"tool"`
	Query   string `json:"query"`
}

type codexProtocol struct {
	turnID string
}

func (p *codexProtocol) tagged() bool { return false }

func (p *codexProtocol) initialize(ctx context.Context, s *agentSession) error {
	var resp struct {
		UserAgent string `json:"userAgent"`
	}
	params := map[string]any{"clientInfo": map[string]any{"name": "supervisor", "title": "omp Supervisor", "version": "1"}}
	if err := s.rpc.call(ctx, "initialize", params, &resp); err != nil {
		return err
	}
	s.mu.Lock()
	s.agent = resp.UserAgent
	s.mu.Unlock()
	if err := s.rpc.notify("initialized", nil); err != nil {
		return err
	}
	return p.login(ctx, s)
}

func (p *codexProtocol) login(ctx context.Context, s *agentSession) error {
	mode := s.b.option("login")
	if mode == "" {
		return nil
	}
	tok, err := runTokenCommand(ctx, s.b.tokenCommand)
	if err != nil {
		return err
	}
	params := map[string]any{"type": "apiKey", "apiKey": tok.Token}
	if mode == "chatgpt_tokens" {
		if tok.AccountID == "" {
			return errors.New("token_command must print JSON with account_id for chatgpt_tokens login")
		}
		params = map[string]any{"type": "chatgptAuthTokens", "accessToken": tok.Token, "chatgptAccountId": tok.AccountID}
		if tok.PlanType != "" {
			params["chatgptPlanType"] = tok.PlanType
		}
	}
	if err := s.rpc.call(ctx, "account/login/start", params, nil); err != nil {
		return fmt.Errorf("codex login: %w", err)
	}
	return nil
}

func (p *codexProtocol) threadParams(s *agentSession) map[string]any {
	params := map[string]any{"cwd": s.cwd}
	policy := s.b.option("approval_policy")
	if policy == "" {
		policy = "never"
	}
	sandbox := s.b.option("sandbox")
	if sandbox == "" {
		sandbox = "workspace-write"
	}
	params["approvalPolicy"] = policy
	params["sandbox"] = sandbox
	if s.model != "" {
		params["model"] = s.model
	}
	return params
}

func (p *codexProtocol) openSession(ctx context.Context, s *agentSession, resumeID string) error {
	s.mu.Lock()
	params := p.threadParams(s)
	s.mu.Unlock()
	var resp codexThreadResponse
	method := "thread/start"
	if resumeID != "" {
		method = "thread/resume"
		params["threadId"] = resumeID
		params["excludeTurns"] = true
	}
	if err := s.rpc.call(ctx, method, params, &resp); err != nil {
		return err
	}
	if resp.Thread.ID == "" {
		return errors.New("codex returned no thread id")
	}
	s.mu.Lock()
	s.sessionID = resp.Thread.ID
	if resp.Model != "" {
		s.model = resp.Model
	}
	if resp.Thread.Name != "" {
		s.title = resp.Thread.Name
	}
	s.mu.Unlock()
	return nil
}

func codexTextInput(text string) []map[string]any {
	return []map[string]any{{"type": "text", "text": text, "text_elements": []any{}}}
}

func (p *codexProtocol) runTurn(s *agentSession, text string) {
	s.mu.Lock()
	params := map[string]any{"threadId": s.sessionID, "input": codexTextInput(text)}
	s.mu.Unlock()
	if s.effort != "" {
		params["effort"] = s.effort
	}
	var resp struct {
		Turn codexTurn `json:"turn"`
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := s.rpc.call(ctx, "turn/start", params, &resp); err != nil {
		if errors.Is(err, errRPCClosed) {
			s.endTurn("error", "agent exited: "+s.exitReason(), "")
			return
		}
		s.endTurn("error", err.Error(), "")
		return
	}
	s.mu.Lock()
	if p.turnID == "" && s.turnActive {
		p.turnID = resp.Turn.ID
	}
	s.mu.Unlock()

	p.finish(s, resp.Turn)
}

func (p *codexProtocol) finish(s *agentSession, t codexTurn) {
	switch t.Status {
	case "completed":
		s.endTurn("done", "completed", t.Status)
	case "interrupted":
		s.endTurn("canceled", "interrupted", t.Status)
	case "failed":
		msg := "turn failed"
		if t.Error != nil && t.Error.Message != "" {
			msg = t.Error.Message
		}
		s.endTurn("error", msg, t.Status)
	default:
		return
	}
	s.mu.Lock()
	if p.turnID == t.ID {
		p.turnID = ""
	}
	s.mu.Unlock()
}

func (p *codexProtocol) steerTurn(ctx context.Context, s *agentSession, text string) (bool, error) {
	s.mu.Lock()
	tid, thread := p.turnID, s.sessionID
	s.mu.Unlock()
	if tid == "" {
		return false, nil
	}
	err := s.rpc.call(ctx, "turn/steer", map[string]any{"threadId": thread, "expectedTurnId": tid, "input": codexTextInput(text)}, nil)
	if err != nil {

		var w *rpcWireError
		if errors.As(err, &w) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (p *codexProtocol) interrupt(ctx context.Context, s *agentSession) error {
	s.mu.Lock()
	tid, thread := p.turnID, s.sessionID
	s.mu.Unlock()
	if tid == "" {
		return nil
	}
	return s.rpc.call(ctx, "turn/interrupt", map[string]any{"threadId": thread, "turnId": tid}, nil)
}

func (p *codexProtocol) closeSession(ctx context.Context, s *agentSession) {
	s.mu.Lock()
	thread := s.sessionID
	s.mu.Unlock()
	if thread == "" {
		return
	}
	cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_ = s.rpc.call(cctx, "thread/unsubscribe", map[string]any{"threadId": thread}, nil)
}

func (p *codexProtocol) onRequest(s *agentSession, method string, params json.RawMessage) (any, *rpcWireError) {
	accept := s.b.option("approvals") == "accept"
	switch method {
	case "item/commandExecution/requestApproval", "item/fileChange/requestApproval":
		if accept {
			return map[string]any{"decision": "accept"}, nil
		}
		return map[string]any{"decision": "decline"}, nil
	case "item/permissions/requestApproval":
		if accept {
			var req struct {
				Permissions json.RawMessage `json:"permissions"`
			}
			_ = json.Unmarshal(params, &req)
			if len(req.Permissions) > 0 {
				return map[string]any{"permissions": req.Permissions, "scope": "turn"}, nil
			}
		}
		return map[string]any{"permissions": map[string]any{}, "scope": "turn"}, nil
	case "applyPatchApproval", "execCommandApproval":
		if accept {
			return map[string]any{"decision": "approved"}, nil
		}
		return map[string]any{"decision": map[string]any{"denied": map[string]any{"rejection": "declined by the Supervisor approval policy"}}}, nil
	case "item/tool/requestUserInput":
		return map[string]any{"answers": map[string]any{}}, nil
	case "mcpServer/elicitation/request":
		return map[string]any{"action": "decline", "content": nil}, nil
	case "account/chatgptAuthTokens/refresh":
		if s.b.option("login") != "chatgpt_tokens" {
			break
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		tok, err := runTokenCommand(ctx, s.b.tokenCommand)
		if err != nil || tok.AccountID == "" {
			return nil, &rpcWireError{Code: -32000, Message: "the Supervisor could not mint a fresh token"}
		}
		out := map[string]any{"accessToken": tok.Token, "chatgptAccountId": tok.AccountID}
		if tok.PlanType != "" {
			out["chatgptPlanType"] = tok.PlanType
		}
		return out, nil
	}
	return nil, &rpcWireError{Code: rpcMethodNotFound, Message: "the Supervisor client does not implement " + method}
}

func (p *codexProtocol) onNotify(s *agentSession, method string, params json.RawMessage) {
	var n struct {
		ThreadID string     `json:"threadId"`
		TurnID   string     `json:"turnId"`
		Turn     codexTurn  `json:"turn"`
		Item     *codexItem `json:"item"`
		ItemID   string     `json:"itemId"`
		Delta    string     `json:"delta"`
		Name     string     `json:"threadName"`
		Error    *struct {
			Message string `json:"message"`
		} `json:"error"`
		WillRetry  bool `json:"willRetry"`
		TokenUsage *struct {
			Total struct {
				TotalTokens float64 `json:"totalTokens"`
			} `json:"total"`
			ModelContextWindow *float64 `json:"modelContextWindow"`
		} `json:"tokenUsage"`
	}
	if json.Unmarshal(params, &n) != nil {
		return
	}
	s.mu.Lock()
	mine := n.ThreadID == "" || n.ThreadID == s.sessionID
	s.mu.Unlock()
	if !mine {
		return
	}
	switch method {
	case "turn/started":
		s.mu.Lock()
		p.turnID = n.Turn.ID
		s.mu.Unlock()
	case "turn/completed":
		p.finish(s, n.Turn)
	case "item/agentMessage/delta":
		s.agentText(n.ItemID, n.Delta)
	case "item/started":
		if n.Item != nil {
			if d := codexItemLabel(n.Item); d != "" {
				s.setDetail(d)
			}
		}
	case "item/completed":
		if n.Item == nil {
			return
		}
		switch n.Item.Type {
		case "agentMessage":
			s.agentMessageFinal(n.Item.ID, n.Item.Text)
		case "commandExecution", "fileChange", "mcpToolCall", "dynamicToolCall", "webSearch":
			s.toolEvent(codexItemLabel(n.Item), n.Item.Status)
		}
	case "thread/tokenUsage/updated":
		if n.TokenUsage != nil {
			u := &backendUsage{Unit: "tokens", Used: n.TokenUsage.Total.TotalTokens}
			if n.TokenUsage.ModelContextWindow != nil {
				u.Limit = *n.TokenUsage.ModelContextWindow
			}
			s.setUsage(u)
		}
	case "thread/name/updated":
		s.setTitle(n.Name)
	case "error":
		if n.Error != nil && n.WillRetry {
			s.setDetail("retrying: " + boundedMetadata(n.Error.Message, 200))
		}
	}
}

func codexItemLabel(it *codexItem) string {
	switch it.Type {
	case "commandExecution":
		return "command: " + boundedMetadata(it.Command, 160)
	case "fileChange":
		return "file change"
	case "mcpToolCall":
		return "tool: " + it.Server + "." + it.Tool
	case "dynamicToolCall":
		return "tool: " + it.Tool
	case "webSearch":
		return "web search: " + boundedMetadata(it.Query, 120)
	case "reasoning":
		return "thinking"
	}
	return ""
}

func (p *codexProtocol) list(ctx context.Context, s *agentSession, what string, args map[string]any) (any, error) {
	limit := getIntArg(args, "limit", 50)
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	switch what {
	case "sessions":
		params := map[string]any{"limit": limit}
		if getStringArg(args, "cwd", "") != "" {
			params["cwd"] = s.cwd
		}
		var resp struct {
			Data []map[string]any `json:"data"`
		}
		if err := s.rpc.call(ctx, "thread/list", params, &resp); err != nil {
			return nil, err
		}
		out := make([]map[string]any, 0, len(resp.Data))
		for _, t := range resp.Data {
			item := map[string]any{}
			for _, k := range []string{"id", "name", "preview", "cwd", "model", "createdAt", "updatedAt", "status"} {
				if v, ok := t[k]; ok && v != nil {
					item[k] = v
				}
			}
			if p, ok := item["preview"].(string); ok {
				item["preview"] = boundedMetadata(p, 200)
			}
			out = append(out, item)
		}
		return out, nil
	case "models":
		var resp struct {
			Data []map[string]any `json:"data"`
		}
		if err := s.rpc.call(ctx, "model/list", map[string]any{"limit": limit}, &resp); err != nil {
			return nil, err
		}
		out := make([]map[string]any, 0, len(resp.Data))
		for _, m := range resp.Data {
			item := map[string]any{}
			for _, k := range []string{"id", "model", "displayName", "isDefault", "defaultReasoningEffort"} {
				if v, ok := m[k]; ok && v != nil {
					item[k] = v
				}
			}
			out = append(out, item)
		}
		return out, nil
	}
	return nil, fmt.Errorf("unknown inventory %q", what)
}

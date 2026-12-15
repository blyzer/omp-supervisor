package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

const acpProtocolVersion = 1

var acpAgentCommands = map[string][]string{
	"grok":   {"grok", "agent", "stdio"},
	"devin":  {"devin", "acp"},
	"droid":  {"droid", "exec", "--output-format", "acp"},
	"claude": {"claude-agent-acp"},
	"codex":  {"codex-acp"},
	"gemini": {"gemini", "--acp"},
}

func init() {
	backendFactories["acp"] = newACPAgentBackend
	backendKindDescriptions["acp"] = "self-hosted ACP agent"
}

func newACPAgentBackend(alias string, options map[string]any) (agentBackend, error) {
	if options == nil {
		return nil, nil
	}
	return newACPBackend("acp", alias, options)
}

func newACPBackend(kind, alias string, options map[string]any) (*selfHostedBackend, error) {
	agent, _ := options["agent"].(string)
	agent = strings.TrimSpace(agent)
	var argv []string
	if agent != "" {
		var ok bool
		if argv, ok = acpAgentCommands[agent]; !ok {
			names := make([]string, 0, len(acpAgentCommands))
			for k := range acpAgentCommands {
				names = append(names, k)
			}
			return nil, fmt.Errorf("unknown agent %q (known: %s; or set options.command)", agent, strings.Join(sortedStrings(names), ", "))
		}
	}
	switch p, _ := options["permissions"].(string); p {
	case "", "allow", "reject":
	default:
		return nil, fmt.Errorf("permissions must be allow or reject, got %q", p)
	}
	b, err := newSelfHostedBackend(kind, alias, options, argv, func(*selfHostedBackend) agentProtocol { return &acpProtocol{} })
	if err != nil {
		return nil, err
	}

	b.steerMode = steerModeFollowUp
	return b, nil
}

func sortedStrings(in []string) []string {
	out := append([]string(nil), in...)
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

type acpImplementation struct {
	Name    string `json:"name"`
	Title   string `json:"title,omitempty"`
	Version string `json:"version,omitempty"`
}

type acpAuthMethod struct {
	ID   string `json:"id"`
	Name string `json:"name,omitempty"`
}

type acpInitializeResponse struct {
	ProtocolVersion   int                `json:"protocolVersion"`
	AgentCapabilities acpAgentCaps       `json:"agentCapabilities"`
	AuthMethods       []acpAuthMethod    `json:"authMethods"`
	AgentInfo         *acpImplementation `json:"agentInfo"`
	Meta              map[string]any     `json:"_meta"`
}

type acpAgentCaps struct {
	LoadSession         bool `json:"loadSession"`
	SessionCapabilities struct {
		List   *json.RawMessage `json:"list"`
		Resume *json.RawMessage `json:"resume"`
		Close  *json.RawMessage `json:"close"`
	} `json:"sessionCapabilities"`
}

type acpSelectOption struct {
	Value string `json:"value"`
	Name  string `json:"name"`
}

type acpConfigOption struct {
	ID           string          `json:"id"`
	Name         string          `json:"name"`
	Category     string          `json:"category"`
	Type         string          `json:"type"`
	CurrentValue json.RawMessage `json:"currentValue"`
	Options      json.RawMessage `json:"options"`
}

func (o acpConfigOption) values() []acpSelectOption {
	var flat []acpSelectOption
	if json.Unmarshal(o.Options, &flat) == nil && len(flat) > 0 && flat[0].Value != "" {
		return flat
	}
	var groups []struct {
		Options []acpSelectOption `json:"options"`
	}
	if json.Unmarshal(o.Options, &groups) == nil {
		for _, g := range groups {
			flat = append(flat, g.Options...)
		}
	}
	return flat
}

type acpModelState struct {
	CurrentModelID  string `json:"currentModelId"`
	AvailableModels []struct {
		ModelID string `json:"modelId"`
		Name    string `json:"name"`
	} `json:"availableModels"`
}

type acpModeState struct {
	CurrentModeID  string `json:"currentModeId"`
	AvailableModes []struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"availableModes"`
}

type acpSessionResponse struct {
	SessionID     string            `json:"sessionId"`
	Modes         *acpModeState     `json:"modes"`
	Models        *acpModelState    `json:"models"`
	ConfigOptions []acpConfigOption `json:"configOptions"`
}

type acpPromptResponse struct {
	StopReason string `json:"stopReason"`
}

type acpContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type acpUpdate struct {
	SessionUpdate string          `json:"sessionUpdate"`
	Content       json.RawMessage `json:"content"`
	MessageID     string          `json:"messageId"`
	ToolCallID    string          `json:"toolCallId"`
	Title         string          `json:"title"`
	Status        string          `json:"status"`
	Used          *float64        `json:"used"`
	Size          *float64        `json:"size"`
	Cost          *struct {
		Amount   float64 `json:"amount"`
		Currency string  `json:"currency"`
	} `json:"cost"`
	CurrentModeID string `json:"currentModeId"`
}

type acpSessionNotification struct {
	SessionID string    `json:"sessionId"`
	Update    acpUpdate `json:"update"`
}

type acpPermissionRequest struct {
	SessionID string `json:"sessionId"`
	ToolCall  struct {
		Title string `json:"title"`
	} `json:"toolCall"`
	Options []struct {
		OptionID string `json:"optionId"`
		Kind     string `json:"kind"`
	} `json:"options"`
}

type acpProtocol struct {
	init   acpInitializeResponse
	tools  map[string]string
	authed bool
}

func (p *acpProtocol) tagged() bool { return true }

func (p *acpProtocol) initialize(ctx context.Context, s *agentSession) error {
	params := map[string]any{
		"protocolVersion":    acpProtocolVersion,
		"clientCapabilities": map[string]any{"fs": map[string]any{"readTextFile": false, "writeTextFile": false}, "terminal": false},
		"clientInfo":         acpImplementation{Name: "supervisor", Title: "omp Supervisor", Version: "1"},
	}
	if err := s.rpc.call(ctx, "initialize", params, &p.init); err != nil {
		return err
	}
	if p.init.ProtocolVersion != acpProtocolVersion {
		return fmt.Errorf("agent speaks ACP version %d; the Supervisor speaks %d", p.init.ProtocolVersion, acpProtocolVersion)
	}
	agent := ""
	if p.init.AgentInfo != nil {
		agent = strings.TrimSpace(p.init.AgentInfo.Name + " " + p.init.AgentInfo.Version)
	} else if v, ok := p.init.Meta["agentVersion"].(string); ok {
		agent = v
	}
	s.mu.Lock()
	s.agent = agent
	s.mu.Unlock()
	if method := s.b.option("auth_method"); method != "" {
		if err := s.rpc.call(ctx, "authenticate", map[string]any{"methodId": method}, nil); err != nil {
			return fmt.Errorf("authenticate %s: %w", method, err)
		}
		p.authed = true
	}
	return nil
}

func (p *acpProtocol) openSession(ctx context.Context, s *agentSession, resumeID string) error {
	servers := any([]any{})
	if v, ok := s.b.opts["mcp_servers"].([]any); ok {
		servers = v
	}
	var resp acpSessionResponse
	switch {
	case resumeID == "":
		if err := s.rpc.call(ctx, "session/new", map[string]any{"cwd": s.cwd, "mcpServers": servers}, &resp); err != nil {
			return p.authHint(err)
		}
	case p.init.AgentCapabilities.SessionCapabilities.Resume != nil:
		if err := s.rpc.call(ctx, "session/resume", map[string]any{"sessionId": resumeID, "cwd": s.cwd, "mcpServers": servers}, &resp); err != nil {
			return p.authHint(err)
		}
		resp.SessionID = resumeID
	case p.init.AgentCapabilities.LoadSession:

		s.mu.Lock()
		s.replaying = true
		s.mu.Unlock()
		err := s.rpc.call(ctx, "session/load", map[string]any{"sessionId": resumeID, "cwd": s.cwd, "mcpServers": servers}, &resp)
		s.mu.Lock()
		s.replaying = false
		s.mu.Unlock()
		if err != nil {
			return p.authHint(err)
		}
		resp.SessionID = resumeID
	default:
		return errors.New("the agent cannot resume sessions (no session/resume or session/load); spawn a new job")
	}
	if resp.SessionID == "" {
		return errors.New("agent returned no session id")
	}
	s.mu.Lock()
	s.sessionID = resp.SessionID
	s.mu.Unlock()
	if mode := s.b.option("mode"); mode != "" {
		if err := p.selectMode(ctx, s, &resp, mode); err != nil {
			return err
		}
	}
	if s.effort != "" {
		if err := p.setEffort(ctx, s, resp.ConfigOptions); err != nil {
			return err
		}
	}
	s.mu.Lock()
	model := s.model
	s.mu.Unlock()

	offered := resp.Models != nil || configCurrent(resp.ConfigOptions, "model") != ""
	if model != "" && (resumeID == "" || offered) {
		return p.selectModel(ctx, s, &resp, model)
	}
	if resp.Models != nil && resp.Models.CurrentModelID != "" {
		s.mu.Lock()
		s.model = resp.Models.CurrentModelID
		s.mu.Unlock()
	} else if cur := configCurrent(resp.ConfigOptions, "model"); cur != "" {
		s.mu.Lock()
		s.model = cur
		s.mu.Unlock()
	}
	return nil
}

func (p *acpProtocol) authHint(err error) error {
	var w *rpcWireError
	if errors.As(err, &w) && w.Code == -32000 && len(p.init.AuthMethods) > 0 && !p.authed {
		ids := make([]string, len(p.init.AuthMethods))
		for i, m := range p.init.AuthMethods {
			ids[i] = m.ID
		}
		return fmt.Errorf("%w; log the agent in on its host, or set options.auth_method to one of: %s", err, strings.Join(ids, ", "))
	}
	return err
}

func configCurrent(opts []acpConfigOption, category string) string {
	for _, o := range opts {
		if o.Category == category || o.ID == category {
			var v string
			if json.Unmarshal(o.CurrentValue, &v) == nil {
				return v
			}
		}
	}
	return ""
}

func (p *acpProtocol) setEffort(ctx context.Context, s *agentSession, opts []acpConfigOption) error {
	offered := false
	for _, o := range opts {
		if o.Category == "thought_level" || o.ID == "thought_level" {
			offered = true
		}
	}
	if !offered {
		if s.requested {
			s.mu.Lock()
			s.effortNote = "the agent offers no effort setting; thinking " + s.effort + " was not applied"
			s.mu.Unlock()
			return nil
		}
		return fmt.Errorf("effort %q: the agent has no thought_level option", s.effort)
	}
	if err := p.setConfig(ctx, s, opts, "thought_level", s.effort); err != nil {
		if s.requested && !rpcIsWire(err) {
			s.mu.Lock()
			s.effortNote = "thinking " + s.effort + " was not applied: " + err.Error()
			s.mu.Unlock()
			return nil
		}
		return fmt.Errorf("effort %q: %w", s.effort, err)
	}
	return nil
}

func rpcIsWire(err error) bool {
	var w *rpcWireError
	return errors.As(err, &w)
}

func (p *acpProtocol) setConfig(ctx context.Context, s *agentSession, opts []acpConfigOption, category, value string) error {
	for _, o := range opts {
		if o.Category != category && o.ID != category {
			continue
		}
		var known []string
		for _, v := range o.values() {
			if v.Value == value || strings.EqualFold(v.Name, value) {
				return s.rpc.call(ctx, "session/set_config_option", map[string]any{"sessionId": s.sessionID, "configId": o.ID, "value": v.Value}, nil)
			}
			known = append(known, v.Value)
		}
		return fmt.Errorf("not offered (have %s)", strings.Join(known, ", "))
	}
	return fmt.Errorf("the agent has no %s option", category)
}

func (p *acpProtocol) selectMode(ctx context.Context, s *agentSession, resp *acpSessionResponse, mode string) error {
	if configCurrent(resp.ConfigOptions, "mode") != "" {
		if err := p.setConfig(ctx, s, resp.ConfigOptions, "mode", mode); err != nil {
			return fmt.Errorf("mode %q: %w", mode, err)
		}
		return nil
	}
	if resp.Modes == nil {
		return fmt.Errorf("mode %q: the agent offers no session modes", mode)
	}
	for _, m := range resp.Modes.AvailableModes {
		if m.ID == mode || strings.EqualFold(m.Name, mode) {
			return s.rpc.call(ctx, "session/set_mode", map[string]any{"sessionId": s.sessionID, "modeId": m.ID}, nil)
		}
	}
	return fmt.Errorf("mode %q is not offered", mode)
}

func (p *acpProtocol) selectModel(ctx context.Context, s *agentSession, resp *acpSessionResponse, model string) error {
	if configCurrent(resp.ConfigOptions, "model") != "" {
		if err := p.setConfig(ctx, s, resp.ConfigOptions, "model", model); err != nil {
			return fmt.Errorf("model %q: %w", model, err)
		}
		return nil
	}
	models := resp.Models
	if models == nil {
		if raw, ok := p.init.Meta["modelState"]; ok {
			data, _ := json.Marshal(raw)
			models = &acpModelState{}
			if json.Unmarshal(data, models) != nil {
				models = nil
			}
		}
	}
	if models == nil {
		return fmt.Errorf("model %q: the agent offers no model selection", model)
	}
	id := ""
	var known []string
	for _, m := range models.AvailableModels {
		if m.ModelID == model || strings.EqualFold(m.Name, model) {
			id = m.ModelID
		}
		known = append(known, m.ModelID)
	}
	if id == "" {
		return fmt.Errorf("model %q is not offered (have %s)", model, strings.Join(known, ", "))
	}
	if id != models.CurrentModelID {
		if err := s.rpc.call(ctx, "session/set_model", map[string]any{"sessionId": s.sessionID, "modelId": id}, nil); err != nil {
			return fmt.Errorf("model %q: %w", model, err)
		}
	}
	s.mu.Lock()
	s.model = id
	s.mu.Unlock()
	return nil
}

func (p *acpProtocol) runTurn(s *agentSession, text string) {
	s.mu.Lock()
	sid := s.sessionID
	s.mu.Unlock()
	var resp acpPromptResponse
	err := s.rpc.call(context.Background(), "session/prompt", map[string]any{"sessionId": sid, "prompt": []acpContent{{Type: "text", Text: text}}}, &resp)
	if err != nil {
		if errors.Is(err, errRPCClosed) {
			s.endTurn("error", "agent exited: "+s.exitReason(), "")
			return
		}
		s.endTurn("error", err.Error(), "")
		return
	}
	switch resp.StopReason {
	case "end_turn":
		s.endTurn("done", "end_turn", resp.StopReason)
	case "cancelled":
		s.endTurn("canceled", "cancelled", resp.StopReason)
	case "refusal":
		s.endTurn("error", "the agent refused the prompt", resp.StopReason)
	case "max_tokens", "max_turn_requests":
		s.endTurn("done", resp.StopReason, resp.StopReason)
	default:
		s.endTurn("done", resp.StopReason, resp.StopReason)
	}
}

func (p *acpProtocol) steerTurn(ctx context.Context, s *agentSession, text string) (bool, error) {
	return false, nil
}

func (p *acpProtocol) interrupt(ctx context.Context, s *agentSession) error {
	s.mu.Lock()
	sid := s.sessionID
	s.mu.Unlock()
	return s.rpc.notify("session/cancel", map[string]any{"sessionId": sid})
}

func (p *acpProtocol) closeSession(ctx context.Context, s *agentSession) {
	if p.init.AgentCapabilities.SessionCapabilities.Close == nil {
		return
	}
	s.mu.Lock()
	sid := s.sessionID
	s.mu.Unlock()
	if sid == "" {
		return
	}
	cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_ = s.rpc.call(cctx, "session/close", map[string]any{"sessionId": sid}, nil)
}

func (p *acpProtocol) onRequest(s *agentSession, method string, params json.RawMessage) (any, *rpcWireError) {
	switch method {
	case "session/request_permission":
		var req acpPermissionRequest
		if err := json.Unmarshal(params, &req); err != nil {
			return nil, &rpcWireError{Code: rpcInvalidParams, Message: err.Error()}
		}
		policy := s.b.option("permissions")
		prefer := []string{"allow_once", "allow_always"}
		if policy == "reject" {
			prefer = []string{"reject_once", "reject_always"}
		}
		for _, kind := range prefer {
			for _, o := range req.Options {
				if o.Kind == kind {
					return map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": o.OptionID}}, nil
				}
			}
		}
		return map[string]any{"outcome": map[string]any{"outcome": "cancelled"}}, nil
	case "elicitation/create":
		return map[string]any{"action": "decline"}, nil
	}
	return nil, &rpcWireError{Code: rpcMethodNotFound, Message: "the Supervisor client does not implement " + method}
}

func (p *acpProtocol) onNotify(s *agentSession, method string, params json.RawMessage) {
	if method != "session/update" {
		return
	}
	var n acpSessionNotification
	if json.Unmarshal(params, &n) != nil {
		return
	}
	u := n.Update
	switch u.SessionUpdate {
	case "agent_message_chunk":
		var c acpContent
		if json.Unmarshal(u.Content, &c) == nil && c.Type == "text" {
			s.agentText(u.MessageID, c.Text)
		}
	case "tool_call", "tool_call_update":
		if p.tools == nil {
			p.tools = map[string]string{}
		}
		if u.Title != "" {
			p.tools[u.ToolCallID] = u.Title
		}
		switch u.Status {
		case "completed", "failed":
			s.toolEvent(p.tools[u.ToolCallID], u.Status)
			delete(p.tools, u.ToolCallID)
		case "in_progress", "pending":
			s.setDetail("tool: " + boundedMetadata(p.tools[u.ToolCallID], 120))
		}
	case "usage_update":
		if u.Used != nil {
			usage := &backendUsage{Unit: "tokens", Used: *u.Used}
			if u.Size != nil {
				usage.Limit = *u.Size
			}
			if u.Cost != nil && strings.EqualFold(u.Cost.Currency, "USD") {
				cost := u.Cost.Amount
				usage.CostUSD = &cost
			}
			s.setUsage(usage)
		}
	case "session_info_update":
		s.setTitle(u.Title)
	}
}

func (p *acpProtocol) list(ctx context.Context, s *agentSession, what string, args map[string]any) (any, error) {
	switch what {
	case "sessions":
		if p.init.AgentCapabilities.SessionCapabilities.List == nil {
			return nil, errors.New("the agent does not list sessions")
		}
		params := map[string]any{}
		if cwd := getStringArg(args, "cwd", ""); cwd != "" {
			params["cwd"] = s.cwd
		}
		limit := getIntArg(args, "limit", 50)
		var all []map[string]any
		for {
			var page struct {
				Sessions   []map[string]any `json:"sessions"`
				NextCursor string           `json:"nextCursor"`
			}
			if err := s.rpc.call(ctx, "session/list", params, &page); err != nil {
				return nil, err
			}
			all = append(all, page.Sessions...)
			if page.NextCursor == "" || len(all) >= limit {
				break
			}
			params["cursor"] = page.NextCursor
		}
		if len(all) > limit {
			all = all[:limit]
		}
		return all, nil
	case "models":
		if raw, ok := p.init.Meta["modelState"]; ok {
			return raw, nil
		}
		if len(s.b.models) > 0 {
			return s.b.models, nil
		}
		return nil, errors.New("the agent reports its models per session; set options.models, or pass a model the agent accepts")
	}
	return nil, fmt.Errorf("unknown inventory %q", what)
}

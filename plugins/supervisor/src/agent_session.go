package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type selfHostedState struct {
	Key        string        `json:"key"`
	SessionID  string        `json:"session_id,omitempty"`
	CWD        string        `json:"cwd,omitempty"`
	Model      string        `json:"model,omitempty"`
	Effort     string        `json:"effort,omitempty"`
	EffortNote string        `json:"effort_note,omitempty"`
	Status     string        `json:"status"`
	Detail     string        `json:"detail,omitempty"`
	StopReason string        `json:"stop_reason,omitempty"`
	Report     string        `json:"report,omitempty"`
	Usage      *backendUsage `json:"usage,omitempty"`
	Agent      string        `json:"agent,omitempty"`
	Title      string        `json:"title,omitempty"`
	Turns      int           `json:"turns,omitempty"`
}

type agentProtocol interface {
	tagged() bool

	initialize(ctx context.Context, s *agentSession) error

	openSession(ctx context.Context, s *agentSession, resumeID string) error

	runTurn(s *agentSession, text string)

	steerTurn(ctx context.Context, s *agentSession, text string) (bool, error)
	interrupt(ctx context.Context, s *agentSession) error
	closeSession(ctx context.Context, s *agentSession)
	onRequest(s *agentSession, method string, params json.RawMessage) (any, *rpcWireError)
	onNotify(s *agentSession, method string, params json.RawMessage)

	list(ctx context.Context, s *agentSession, what string, args map[string]any) (any, error)
}

type selfHostedBackend struct {
	kind         string
	alias        string
	cmd          agentCommand
	home         string
	defaultCWD   string
	defaultModel string
	models       []string
	pollInterval time.Duration
	idleTimeout  time.Duration

	tokenCommand string
	tokenEnv     string
	opts         map[string]any
	newProtocol  func(b *selfHostedBackend) agentProtocol
	launch       agentLauncher

	steerMode string
}

func (b *selfHostedBackend) Kind() string                { return b.kind }
func (b *selfHostedBackend) PollInterval() time.Duration { return b.pollInterval }
func (b *selfHostedBackend) Models() []string            { return append([]string(nil), b.models...) }

func (b *selfHostedBackend) Capabilities() backendCaps {
	return backendCaps{Steer: true, Resume: true, Cancel: true, Events: true, SteerMode: b.steerMode}
}

func (b *selfHostedBackend) Inventories() []string {
	return []string{"sessions", "models", "live"}
}

func (b *selfHostedBackend) option(key string) string {
	if v, ok := b.opts[key].(string); ok {
		return strings.TrimSpace(v)
	}
	return ""
}

type agentSession struct {
	b     *selfHostedBackend
	key   string
	proto agentProtocol
	link  *agentLink
	rpc   *lineRPC
	cwd   string

	effort    string
	requested bool

	mu         sync.Mutex
	sessionID  string
	model      string
	agent      string
	title      string
	turnActive bool
	turnDone   chan struct{}
	turns      int
	status     string
	detail     string
	stopReason string
	parts      []string
	msg        strings.Builder
	msgID      string
	events     []backendEvent
	evSeq      int
	usage      *backendUsage
	queue      []string
	closed     bool
	idle       *time.Timer

	replaying bool

	effortNote string
}

var liveAgentSessions = struct {
	mu sync.Mutex
	m  map[string]*agentSession
}{m: map[string]*agentSession{}}

func lookupAgentSession(key string) *agentSession {
	liveAgentSessions.mu.Lock()
	defer liveAgentSessions.mu.Unlock()
	return liveAgentSessions.m[key]
}

func registerAgentSession(s *agentSession) *agentSession {
	liveAgentSessions.mu.Lock()
	defer liveAgentSessions.mu.Unlock()
	old := liveAgentSessions.m[s.key]
	liveAgentSessions.m[s.key] = s
	return old
}

func dropAgentSession(s *agentSession) {
	liveAgentSessions.mu.Lock()
	defer liveAgentSessions.mu.Unlock()
	if liveAgentSessions.m[s.key] == s {
		delete(liveAgentSessions.m, s.key)
	}
}

func (s *agentSession) addEventLocked(role, text string) {
	if s.replaying || strings.TrimSpace(text) == "" {
		return
	}
	s.evSeq++
	s.events = append(s.events, backendEvent{ID: s.key + "-" + strconv.Itoa(s.evSeq), Role: role, Text: text, Time: time.Now().UTC()})
}

func (s *agentSession) agentText(id, text string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.replaying {
		return
	}
	if id != "" && id != s.msgID && s.msg.Len() > 0 {
		s.flushMessageLocked()
	}
	if id != "" {
		s.msgID = id
	}
	s.msg.WriteString(text)
}

func (s *agentSession) agentMessage(text string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.replaying {
		return
	}
	s.flushMessageLocked()
	if strings.TrimSpace(text) != "" {
		s.parts = append(s.parts, text)
		s.addEventLocked("assistant", text)
	}
}

func (s *agentSession) flushMessageLocked() {
	text := s.msg.String()
	s.msg.Reset()
	s.msgID = ""
	if strings.TrimSpace(text) == "" {
		return
	}
	s.parts = append(s.parts, text)
	s.addEventLocked("assistant", text)
}

func (s *agentSession) agentMessageFinal(id, text string) {
	s.mu.Lock()
	if !s.replaying && id != "" && id == s.msgID {
		s.msg.Reset()
		s.msgID = ""
	}
	s.mu.Unlock()
	s.agentMessage(text)
}

func (s *agentSession) toolEvent(title, status string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flushMessageLocked()
	s.addEventLocked("assistant", strings.TrimSpace("Tool: "+title+" ("+status+")"))
}

func (s *agentSession) setUsage(u *backendUsage) {
	s.mu.Lock()
	s.usage = u
	s.mu.Unlock()
}

func (s *agentSession) setTitle(t string) {
	s.mu.Lock()
	if strings.TrimSpace(t) != "" {
		s.title = boundedMetadata(strings.TrimSpace(t), 200)
	}
	s.mu.Unlock()
}

func (s *agentSession) setDetail(d string) {
	s.mu.Lock()
	if s.turnActive {
		s.detail = d
	}
	s.mu.Unlock()
}

func (s *agentSession) reportLocked() string {
	parts := append([]string(nil), s.parts...)
	if t := s.msg.String(); strings.TrimSpace(t) != "" {
		parts = append(parts, t)
	}
	return strings.Join(parts, "\n\n")
}

func (s *agentSession) beginTurnLocked(text string, record bool) {
	if s.idle != nil {
		s.idle.Stop()
		s.idle = nil
	}
	s.turnActive = true
	s.turnDone = make(chan struct{})
	s.turns++
	s.status, s.detail, s.stopReason = "running", "working", ""
	s.parts = nil
	s.msg.Reset()
	s.msgID = ""
	if record {
		s.addEventLocked("user", text)
	}
}

func (s *agentSession) startTurn(text string) {
	s.mu.Lock()
	s.beginTurnLocked(text, true)
	s.mu.Unlock()
	go s.proto.runTurn(s, text)
}

func (s *agentSession) endTurn(status, detail, stopReason string) {
	s.mu.Lock()
	if !s.turnActive {
		s.mu.Unlock()
		return
	}
	s.flushMessageLocked()
	s.status, s.detail, s.stopReason = status, detail, stopReason
	close(s.turnDone)
	if status != "canceled" && !s.closed && len(s.queue) > 0 {
		next := strings.Join(s.queue, "\n\n")
		s.queue = nil
		s.beginTurnLocked(next, false)
		s.mu.Unlock()
		go s.proto.runTurn(s, next)
		return
	}
	s.queue = nil
	s.turnActive = false
	if !s.closed && s.b.idleTimeout > 0 {
		s.idle = time.AfterFunc(s.b.idleTimeout, s.stopIfIdle)
	}
	s.mu.Unlock()
}

func (s *agentSession) onExit() {
	s.mu.Lock()
	s.closed = true
	active := s.turnActive
	s.mu.Unlock()
	if s.link != nil {
		go s.link.stop(2 * time.Second)
	}
	if active {
		s.endTurn("error", "agent exited: "+s.exitReason(), "")
	}
}

func (s *agentSession) exitReason() string {
	reason := "connection closed"
	if s.link != nil {
		if err := s.link.exitError(); err != nil {
			reason = err.Error()
		}
		if tail := s.link.stderrTail(); tail != "" {
			reason += ": " + boundedMetadata(lastLines(tail, 5), 600)
		}
	}
	return reason
}

func lastLines(s string, n int) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, " | ")
}

func (s *agentSession) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

func (s *agentSession) stopIfIdle() {
	s.mu.Lock()
	idle := !s.turnActive && !s.closed
	s.mu.Unlock()
	if idle {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		s.shutdown(ctx)
	}
}

func (s *agentSession) shutdown(ctx context.Context) {
	s.mu.Lock()
	if s.idle != nil {
		s.idle.Stop()
		s.idle = nil
	}
	alreadyClosed := s.closed
	s.closed = true
	s.mu.Unlock()
	if !alreadyClosed {
		s.proto.closeSession(ctx, s)
	}
	if s.link != nil {
		s.link.stop(5 * time.Second)
	}
	dropAgentSession(s)
}

func (s *agentSession) fillStateLocked(st *selfHostedState) {
	st.SessionID = s.sessionID
	st.CWD = s.cwd
	if s.requested {
		st.Effort = s.effort
	}
	if s.effortNote != "" {
		st.EffortNote = s.effortNote
	}
	if s.model != "" {
		st.Model = s.model
	}
	if s.agent != "" {
		st.Agent = s.agent
	}
	if s.title != "" {
		st.Title = s.title
	}
	st.Status, st.Detail, st.StopReason = s.status, s.detail, s.stopReason
	if s.turnActive && len(s.queue) > 0 {
		st.Detail = fmt.Sprintf("working, %d queued message(s)", len(s.queue))
	}
	st.Report = s.reportLocked()
	st.Usage = s.usage
	st.Turns = s.turns
}

func (b *selfHostedBackend) snapshot(st *selfHostedState) backendSnapshot {
	fields := map[string]any{}
	if st.Agent != "" {
		fields["agent"] = st.Agent
	}
	if st.StopReason != "" {
		fields["stop_reason"] = st.StopReason
	}
	if st.CWD != "" {
		fields["cwd"] = st.CWD
	}
	if st.Turns > 0 {
		fields["turns"] = st.Turns
	}
	if st.Title != "" {
		fields["agent_title"] = st.Title
	}
	if b.cmd.SSHHost != "" {
		fields["agent_host"] = b.cmd.SSHHost
	}
	if st.Effort != "" {
		fields["effort"] = st.Effort
	}
	if st.EffortNote != "" {
		fields["effort_note"] = st.EffortNote
	}
	return backendSnapshot{Status: st.Status, Detail: st.Detail, SessionID: st.SessionID, Model: st.Model, Report: st.Report, Fields: fields, Usage: st.Usage}
}

func (b *selfHostedBackend) encode(st *selfHostedState) (json.RawMessage, backendSnapshot, error) {
	raw, err := json.Marshal(st)
	return raw, b.snapshot(st), err
}

func decodeSelfHostedState(state json.RawMessage) (*selfHostedState, error) {
	var st selfHostedState
	if err := json.Unmarshal(state, &st); err != nil || st.Key == "" {
		return nil, errors.New("self-hosted agent: job state is unreadable")
	}
	return &st, nil
}

func (b *selfHostedBackend) resolveCWD(cwd string) (string, error) {
	cwd = strings.TrimSpace(cwd)
	if cwd == "" {
		cwd = b.defaultCWD
	}
	if cwd == "" {
		cwd = b.home
	}
	if cwd == "~" || strings.HasPrefix(cwd, "~/") {
		if b.home == "" {
			return "", fmt.Errorf("machine %q: cwd %q needs the machine's home in machines.json", b.alias, cwd)
		}
		cwd = strings.TrimRight(b.home, "/") + strings.TrimPrefix(cwd, "~")
	}
	if cwd == "" {
		return "", fmt.Errorf("machine %q: set cwd on the job or the machine (options.cwd or home)", b.alias)
	}
	if !strings.HasPrefix(cwd, "/") {
		return "", fmt.Errorf("machine %q: cwd %q must be absolute", b.alias, cwd)
	}
	return cwd, nil
}

func (b *selfHostedBackend) connect(ctx context.Context, key, cwd, model, effort, resumeID string, openSession bool) (*agentSession, error) {
	cmd := b.cmd
	cmd.Dir = cwd
	if b.tokenCommand != "" && b.tokenEnv != "" {
		tok, err := runTokenCommand(ctx, b.tokenCommand)
		if err != nil {
			return nil, fmt.Errorf("machine %q: %w", b.alias, err)
		}
		cmd.SecretEnv, cmd.SecretValue = b.tokenEnv, tok.Token
	}
	link, err := b.launch(cmd)
	if err != nil {
		return nil, fmt.Errorf("machine %q: %w", b.alias, err)
	}
	s := &agentSession{b: b, key: key, link: link, cwd: cwd, model: model, effort: effort, requested: effort != "", status: "running"}
	if s.effort == "" {
		s.effort = b.option("effort")
	}
	s.proto = b.newProtocol(b)
	s.rpc = newLineRPC(link.stdout, link.stdin, s.proto.tagged(),
		func(method string, params json.RawMessage) (any, *rpcWireError) {
			return s.proto.onRequest(s, method, params)
		},
		func(method string, params json.RawMessage) { s.proto.onNotify(s, method, params) })
	go func() {
		<-s.rpc.Done()
		s.onExit()
	}()
	fail := func(err error) (*agentSession, error) {
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		link.stop(2 * time.Second)
		if tail := link.stderrTail(); tail != "" {
			return nil, fmt.Errorf("machine %q: %w (agent stderr: %s)", b.alias, err, boundedMetadata(lastLines(tail, 5), 600))
		}
		return nil, fmt.Errorf("machine %q: %w", b.alias, err)
	}
	if err := s.proto.initialize(ctx, s); err != nil {
		return fail(err)
	}
	if !openSession {
		return s, nil
	}
	if err := s.proto.openSession(ctx, s, resumeID); err != nil {
		return fail(err)
	}
	if old := registerAgentSession(s); old != nil && old != s {
		go old.shutdown(context.Background())
	}
	return s, nil
}

func (b *selfHostedBackend) Spawn(ctx context.Context, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	return b.begin(ctx, "", spec)
}

func (b *selfHostedBackend) Resume(ctx context.Context, sessionID string, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	return b.begin(ctx, strings.TrimSpace(sessionID), spec)
}

func (b *selfHostedBackend) begin(ctx context.Context, resumeID string, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	if strings.TrimSpace(spec.Prompt) == "" {
		return nil, backendSnapshot{}, errors.New("prompt is required")
	}
	cwd := spec.CWD
	if v := devinStringOption(spec.Options, "cwd"); v != "" && cwd == "" {
		cwd = v
	}
	cwd, err := b.resolveCWD(cwd)
	if err != nil {
		return nil, backendSnapshot{}, err
	}

	model, effort, _ := parseModelAndThinking(strings.TrimSpace(spec.Model), strings.TrimSpace(spec.Thinking))
	if model == "" {
		model = b.defaultModel
	}
	s, err := b.connect(ctx, spec.JobID, cwd, model, effort, resumeID, true)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	s.startTurn(spec.Prompt)
	st := &selfHostedState{Key: spec.JobID}
	s.mu.Lock()
	s.fillStateLocked(st)
	s.mu.Unlock()
	return b.encode(st)
}

func (b *selfHostedBackend) Refresh(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, []backendEvent, error) {
	st, err := decodeSelfHostedState(state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	s := lookupAgentSession(st.Key)
	if s == nil {
		if st.Status == "running" {
			st.Status = "error"
			st.Detail = "agent connection lost (Supervisor restart or agent exit); steer the job to resume its session"
		}
		raw, snap, err := b.encode(st)
		return raw, snap, nil, err
	}
	s.mu.Lock()
	events := s.events
	s.events = nil
	s.fillStateLocked(st)
	drop := s.closed && !s.turnActive
	s.mu.Unlock()
	if drop {
		dropAgentSession(s)
	}
	raw, snap, err := b.encode(st)
	return raw, snap, events, err
}

func (b *selfHostedBackend) Steer(ctx context.Context, state json.RawMessage, message string) (json.RawMessage, backendSnapshot, error) {
	st, err := decodeSelfHostedState(state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if strings.TrimSpace(message) == "" {
		return nil, backendSnapshot{}, errors.New("message is required")
	}
	s := lookupAgentSession(st.Key)
	if s == nil || s.isClosed() {
		if st.SessionID == "" {
			return nil, backendSnapshot{}, errors.New("the agent never opened a session; spawn a new job")
		}
		if s, err = b.connect(ctx, st.Key, st.CWD, st.Model, st.Effort, st.SessionID, true); err != nil {
			return nil, backendSnapshot{}, err
		}
	}
	s.mu.Lock()
	active := s.turnActive
	s.mu.Unlock()
	if !active {
		s.startTurn(message)
	} else {
		handled, err := s.proto.steerTurn(ctx, s, message)
		if err != nil {
			return nil, backendSnapshot{}, err
		}
		s.mu.Lock()
		if !handled {
			s.queue = append(s.queue, message)
		}
		s.addEventLocked("user", message)
		s.mu.Unlock()
	}
	s.mu.Lock()
	s.fillStateLocked(st)
	s.mu.Unlock()
	return b.encode(st)
}

func (b *selfHostedBackend) Result(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, map[string]any, error) {
	st, err := decodeSelfHostedState(state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	live := false
	if s := lookupAgentSession(st.Key); s != nil {
		s.mu.Lock()
		s.fillStateLocked(st)
		live = !s.closed
		s.mu.Unlock()
	}
	extra := map[string]any{"agent_session_live": live}
	if st.StopReason != "" {
		extra["stop_reason"] = st.StopReason
	}
	raw, snap, err := b.encode(st)
	return raw, snap, extra, err
}

func (b *selfHostedBackend) Cancel(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, error) {
	st, err := decodeSelfHostedState(state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if s := lookupAgentSession(st.Key); s != nil {
		s.mu.Lock()
		active, done := s.turnActive, s.turnDone
		s.mu.Unlock()
		if active {
			if err := s.proto.interrupt(ctx, s); err != nil && !s.isClosed() {
				return nil, backendSnapshot{}, err
			}
			select {
			case <-done:
			case <-time.After(15 * time.Second):
			case <-ctx.Done():
			}
			s.endTurn("canceled", "interrupted", "")
		}
		s.shutdown(ctx)
		s.mu.Lock()
		s.fillStateLocked(st)
		s.mu.Unlock()
	}
	if st.Status == "running" {
		st.Status = "canceled"
		st.Detail = "interrupted"
	}
	raw, snap, err := b.encode(st)
	return raw, snap, err
}

func (b *selfHostedBackend) List(ctx context.Context, what string, args map[string]any) (any, error) {
	switch what {
	case "live":
		liveAgentSessions.mu.Lock()
		var out []map[string]any
		for key, s := range liveAgentSessions.m {
			if s.b != b {
				continue
			}
			s.mu.Lock()
			out = append(out, map[string]any{"job_id": key, "session_id": s.sessionID, "status": s.status, "turn_active": s.turnActive, "cwd": s.cwd, "model": s.model, "closed": s.closed})
			s.mu.Unlock()
		}
		liveAgentSessions.mu.Unlock()
		sort.Slice(out, func(i, j int) bool { return out[i]["job_id"].(string) < out[j]["job_id"].(string) })
		return out, nil
	case "sessions", "models":
		cwd, err := b.resolveCWD(getStringArg(args, "cwd", ""))
		if err != nil {
			return nil, err
		}
		s, err := b.connect(ctx, "probe", cwd, "", "", "", false)
		if err != nil {
			return nil, err
		}
		defer s.link.stop(3 * time.Second)
		return s.proto.list(ctx, s, what, args)
	}
	return nil, fmt.Errorf("unknown inventory %q (have %s)", what, strings.Join(b.Inventories(), ", "))
}

func optStringList(v any) ([]string, error) {
	switch t := v.(type) {
	case nil:
		return nil, nil
	case string:
		if strings.TrimSpace(t) == "" {
			return nil, nil
		}
		return strings.Fields(t), nil
	case []string:
		return t, nil
	case []any:
		out := make([]string, 0, len(t))
		for _, x := range t {
			s, ok := x.(string)
			if !ok {
				return nil, fmt.Errorf("expected strings, got %T", x)
			}
			out = append(out, s)
		}
		return out, nil
	}
	return nil, fmt.Errorf("expected a string list, got %T", v)
}

func optDuration(v any, def time.Duration) (time.Duration, error) {
	switch t := v.(type) {
	case nil:
		return def, nil
	case float64:
		return time.Duration(t * float64(time.Second)), nil
	case string:
		if strings.TrimSpace(t) == "" {
			return def, nil
		}
		return time.ParseDuration(strings.TrimSpace(t))
	}
	return 0, fmt.Errorf("expected seconds or a duration, got %T", v)
}

func newSelfHostedBackend(kind, alias string, options map[string]any, defaultArgv []string, proto func(b *selfHostedBackend) agentProtocol) (*selfHostedBackend, error) {
	b := &selfHostedBackend{kind: kind, alias: alias, opts: options, newProtocol: proto, launch: launchAgentProcess}
	argv, err := optStringList(options["command"])
	if err != nil {
		return nil, fmt.Errorf("command: %w", err)
	}
	if len(argv) == 0 {
		argv = defaultArgv
	}
	extra, err := optStringList(options["args"])
	if err != nil {
		return nil, fmt.Errorf("args: %w", err)
	}
	if len(argv) == 0 {
		return nil, errors.New("options.command is required")
	}
	b.cmd.Argv = append(append([]string(nil), argv...), extra...)
	if b.cmd.Path, err = optStringList(options["path"]); err != nil {
		return nil, fmt.Errorf("path: %w", err)
	}
	if raw, ok := options["env"]; ok && raw != nil {
		m, ok := raw.(map[string]any)
		if !ok {
			return nil, errors.New("env must be an object of strings")
		}
		b.cmd.Env = map[string]string{}
		for k, v := range m {
			s, ok := v.(string)
			if !ok || !validEnvName(k) {
				return nil, fmt.Errorf("env %q must be a valid name with a string value", k)
			}
			b.cmd.Env[k] = s
		}
	}
	b.cmd.SSHHost = b.option("ssh_host")
	b.home = b.option("home")
	if targets, err := loadRemoteMachines(); err == nil {
		if t, ok := targets[alias]; ok {
			if b.cmd.SSHHost == "" {
				b.cmd.SSHHost = t.SSHHost
			}
			if b.home == "" {
				b.home = t.Home
			}
		}
	}
	if b.cmd.SSHHost == "" && b.home == "" {
		b.home = homeDir()
	}
	b.tokenCommand = b.option("token_command")
	b.tokenEnv = b.option("token_env")
	if b.tokenEnv != "" && (!validEnvName(b.tokenEnv) || b.tokenCommand == "") {
		return nil, errors.New("token_env must be a variable name and needs token_command")
	}
	b.defaultCWD = b.option("cwd")
	b.defaultModel = b.option("model")
	if b.models, err = optStringList(options["models"]); err != nil {
		return nil, fmt.Errorf("models: %w", err)
	}
	if b.pollInterval, err = optDuration(options["poll_interval"], 2*time.Second); err != nil {
		return nil, fmt.Errorf("poll_interval: %w", err)
	}
	if b.idleTimeout, err = optDuration(options["idle_timeout"], 30*time.Minute); err != nil {
		return nil, fmt.Errorf("idle_timeout: %w", err)
	}
	if b.pollInterval < 200*time.Millisecond {
		b.pollInterval = 200 * time.Millisecond
	}
	return b, nil
}

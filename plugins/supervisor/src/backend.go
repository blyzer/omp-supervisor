package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
)

type backendUsage struct {
	Unit    string   `json:"unit"`
	Used    float64  `json:"used"`
	Limit   float64  `json:"limit,omitempty"`
	CostUSD *float64 `json:"cost_usd,omitempty"`
}

type backendSnapshot struct {
	Status string

	Detail string

	SessionID string

	Model string

	Report string

	Fields map[string]any
	Usage  *backendUsage
}

type backendEvent struct {
	ID   string
	Role string
	Text string
	Time time.Time
}

type backendSpawnSpec struct {
	JobID  string
	Prompt string
	Model  string
	Title  string
	CWD    string

	Thinking string

	Options map[string]any
}

type agentBackend interface {
	Kind() string

	PollInterval() time.Duration

	Models() []string
	Spawn(ctx context.Context, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error)

	Resume(ctx context.Context, sessionID string, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error)

	Refresh(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, []backendEvent, error)
	Steer(ctx context.Context, state json.RawMessage, message string) (json.RawMessage, backendSnapshot, error)

	Result(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, map[string]any, error)

	Cancel(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, error)

	List(ctx context.Context, what string, args map[string]any) (any, error)

	Inventories() []string
}

type backendFactory func(alias string, options map[string]any) (agentBackend, error)

var backendFactories = map[string]backendFactory{
	"devin":   newDevinAgentBackend,
	"factory": newFactoryAgentBackend,
}

var backendKindDescriptions = map[string]string{
	"devin":   "Devin cloud agent",
	"factory": "Factory Droid cloud agent",
}

var backendSpawnOptions = map[string][]string{
	"devin": {"repos", "playbook_id", "child_playbook_id", "knowledge_ids", "secret_ids", "secret_env", "attachment_urls",
		"session_links", "tags", "max_acu_limit", "platform", "resumable", "memory_enabled", "structured_output_schema", "credential_id", "account"},
	"factory":          {"session", "computer", "environment", "reasoning_effort", "autonomy", "keep", "approval_policy", "credential_id", "account"},
	"cursor":           {"repos", "repo", "ref", "branch", "auto_create_pr", "work_on_current_branch", "skip_reviewer_request", "mode", "env_type", "env_name", "secret_env", "mcp_servers", "model_params"},
	"grok-cloud":       {"repos", "repo", "ref", "branch", "auto_create_pr", "work_on_current_branch", "skip_reviewer_request", "mode", "env_type", "env_name", "secret_env", "mcp_servers", "model_params"},
	"jules":            {"source", "repo", "repos", "branch", "auto_create_pr", "require_plan_approval"},
	"copilot":          {"repo", "repos", "base_ref", "head_ref", "create_pull_request", "custom_agent"},
	"openhands":        {"repo", "repos", "branch"},
	"ona":              {"project_id", "environment_id", "context_url", "repo", "repos", "mode"},
	"warp":             {"environment_id", "mode", "skill"},
	"amp":              {"project", "agent_mode", "orb_size", "orb_provider", "orb_sandbox", "space_id", "labels"},
	"codegen":          {"repo_id", "agent_type"},
	"kimi-agents":      {"repo", "repos", "branch", "mount_path", "github_token_env", "credential_id", "account"},
	"acp":              {},
	"codex-app-server": {},
	"grok-agent":       {},
}

func spawnOptions(args map[string]any, b agentBackend, machine string) (map[string]any, error) {
	raw, present := args["options"]
	if !present || raw == nil {
		return nil, nil
	}
	opts, ok := raw.(map[string]any)
	if !ok {
		return nil, errors.New("options must be an object of backend spawn options")
	}
	if len(opts) == 0 {
		return nil, nil
	}
	if b == nil {
		return nil, fmt.Errorf("machine %q is an omp host: options apply to agent backend machines only", machine)
	}
	allowed, known := backendSpawnOptions[b.Kind()]
	if !known {
		return opts, nil
	}
	keys := make([]string, 0, len(opts))
	for key := range opts {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		if !containsString(allowed, key) {
			if len(allowed) == 0 {
				return nil, fmt.Errorf("machine %q is a %s backend, which takes no spawn options (got %s)", machine, b.Kind(), key)
			}
			return nil, fmt.Errorf("machine %q is a %s backend: unknown spawn option %s (options: %s)", machine, b.Kind(), key, strings.Join(allowed, ", "))
		}
	}
	return opts, nil
}

func backendDescription(kind string) string {
	if d := backendKindDescriptions[kind]; d != "" {
		return d
	}
	return kind + " agent backend"
}

var (
	backendCacheMu sync.Mutex
	backendCache   = map[string]agentBackend{}
)

func backendKind(kind string) bool {
	_, ok := backendFactories[kind]
	return ok
}

func resolveBackend(machine string) (agentBackend, string, error) {
	if strings.TrimSpace(machine) == "" {
		var err error
		if machine, err = defaultLaunchMachine(); err != nil {
			return nil, "", err
		}
	}
	if machine == "" || machine == localMachineName() {
		return nil, "", nil
	}
	targets, err := loadRemoteMachines()
	if err != nil && !(os.Getenv("SUPERVISOR_REMOTE_MACHINES_FILE") == "" && errors.Is(err, os.ErrNotExist)) {
		return nil, "", err
	}
	if target, ok := targets[machine]; ok {
		if target.Kind == "" || target.Kind == "omp" {
			return nil, "", nil
		}
		b, err := cachedBackend(machine, target.Kind, target.Options, true)
		return b, machine, err
	}
	if _, ok := backendFactories[machine]; !ok {
		return nil, "", nil
	}
	b, err := cachedBackend(machine, machine, nil, false)
	return b, machine, err
}

func cachedBackend(alias, kind string, options map[string]any, configured bool) (agentBackend, error) {
	factory, ok := backendFactories[kind]
	if !ok {
		return nil, fmt.Errorf("machine %q has unknown kind %q", alias, kind)
	}
	key := alias + "\x00" + kind
	if options != nil {
		raw, _ := json.Marshal(options)
		key += "\x00" + string(raw)
	}
	backendCacheMu.Lock()
	defer backendCacheMu.Unlock()
	if b := backendCache[key]; b != nil {
		return b, nil
	}
	if options == nil && configured {
		options = map[string]any{}
	}
	b, err := factory(alias, options)
	if err != nil {
		return nil, fmt.Errorf("machine %q (%s): %w", alias, kind, err)
	}
	if b == nil {
		return nil, nil
	}
	if options == nil && !configured {
		if o, ok := b.(ompLoginBacked); ok && o.usesOmpLogin() {
			return b, nil
		}
	}
	backendCache[key] = b
	return b, nil
}

func implicitBackendViews(targets map[string]remoteMachine) []machineView {
	kinds := make([]string, 0, len(backendFactories))
	for kind := range backendFactories {
		if _, taken := targets[kind]; !taken {
			kinds = append(kinds, kind)
		}
	}
	sort.Strings(kinds)
	var out []machineView
	for _, kind := range kinds {
		if b, err := cachedBackend(kind, kind, nil, false); err == nil && b != nil {
			out = append(out, machineView{ID: kind, Description: backendDescription(kind), Capabilities: backendCapabilities(kind, capabilitiesOf(b))})
		}
	}
	return out
}

type backendCaps struct {
	Steer     bool   `json:"steer"`
	Resume    bool   `json:"resume"`
	Cancel    bool   `json:"cancel"`
	Events    bool   `json:"events"`
	SteerMode string `json:"steerMode,omitempty"`
}

const (
	steerModeTurn     = "steer"
	steerModeFollowUp = "follow_up"
)

type backendCapabilityReporter interface {
	Capabilities() backendCaps
}

func capabilitiesOf(b agentBackend) backendCaps {
	if r, ok := b.(backendCapabilityReporter); ok {
		return r.Capabilities()
	}
	return backendCaps{Steer: true, Resume: true, Cancel: true, Events: true}
}

func backendCapabilities(kind string, caps backendCaps) machineCapabilities {
	var c machineCapabilities
	c.Launch.Transport = kind
	c.Launch.Modes[0] = "new"
	if caps.Resume {
		c.Launch.Modes[1] = "resume"
	}
	if caps.Steer {
		c.Launch.Modes[2] = "steer"
	}
	c.Launch.SteerableJobs = caps.Steer
	c.Sessions.Discovery = "backend"
	c.Backend = &caps
	return c
}

func configuredBackendCaps(alias string, target remoteMachine) backendCaps {
	if b, err := cachedBackend(alias, target.Kind, target.Options, true); err == nil && b != nil {
		return capabilitiesOf(b)
	}
	return capabilitiesOf(nil)
}

func startBackendJob(spec jobSpec, alias string, b agentBackend) (*Job, error) {
	store, schedules := globalStore, globalSchedules
	if spec.SessionID != "" && !capabilitiesOf(b).Resume {
		return nil, fmt.Errorf("machine %q is a %s backend that cannot resume a vendor session; spawn without session_id", alias, b.Kind())
	}
	if spec.MaxCost != "" || spec.Continue || spec.Yolo {
		return nil, fmt.Errorf("machine %q is a %s backend: max_cost, continue and yolo apply to omp jobs only", alias, b.Kind())
	}
	if f := strings.TrimSpace(spec.Fallback); f != "" && f != "none" {
		return nil, fmt.Errorf("machine %q is a %s backend: model fallback is not available", alias, b.Kind())
	}
	if err := validateCompletionNotification(spec.NotifyOnCompletion, spec.ParentAgentID, spec.Caller); err != nil {
		return nil, err
	}
	opts, err := spawnOptions(spec.Options, b, alias)
	if err != nil {
		return nil, err
	}

	options := backendRunArgs(spec.Options, opts)
	if allowed, known := backendSpawnOptions[b.Kind()]; known {
		for _, key := range sortedKeys(spec.Options) {
			if containsString(allowed, key) && !containsString(runArgumentNames, key) {
				return nil, fmt.Errorf("machine %q: pass the %s spawn option inside options", alias, key)
			}
		}
	}
	thinking := strings.TrimSpace(spec.Thinking)
	if thinking == "" {

		thinking = cloudString(map[string]any{"options": opts}, "reasoning_effort")
	}
	mpol, err := machinePolicyFor(alias)
	if err != nil {
		return nil, err
	}
	grant, err := authorizeLaunch(launchCheck{
		Caller: spec.Caller, Machine: alias, Policy: mpol, Backend: b,
		Selector: spec.RawModel, Thinking: thinking, Fallback: spec.Fallback,
		Tools: spec.Tools, CallerModels: spec.CallerModels, OptionKeys: sortedKeys(opts),
	})
	if err != nil {
		return nil, err
	}
	if len(grant.Tools) > 0 {
		restrictor, ok := b.(backendToolRestrictor)
		if !ok {
			return nil, fmt.Errorf("machine %q is a %s backend, which cannot restrict the tools a job uses (tools: %s); run on an omp host or lift the restriction", alias, b.Kind(), strings.Join(grant.Tools, ", "))
		}
		if spec.SessionID != "" {
			return nil, fmt.Errorf("machine %q: a tools restriction applies when a %s session is created, not to a resumed one (tools: %s)", alias, b.Kind(), strings.Join(grant.Tools, ", "))
		}
		if options, err = restrictor.restrictTools(grant.Tools, options); err != nil {
			return nil, err
		}
	}
	maxTime := spec.MaxTime
	if maxTime == "" {
		maxTime = remoteMaxTime
	}
	limit, err := parseMaxTime(maxTime)
	if err != nil {
		return nil, err
	}
	jobID := generateJobID()
	logPath := filepath.Join(store.logsDir, jobID+".log")
	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		return nil, fmt.Errorf("failed to open log file: %w", err)
	}
	f.Close()
	title := strings.TrimSpace(spec.Title)
	if title == "" {
		title = jobTitleFromPrompt(spec.Prompt)
	}
	bspec := backendSpawnSpec{JobID: jobID, Prompt: spec.Prompt, Model: strings.TrimSpace(spec.RawModel), Title: title, CWD: spec.CWD, Thinking: strings.TrimSpace(spec.Thinking), Options: options}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	var state json.RawMessage
	var snap backendSnapshot
	if spec.SessionID != "" {
		state, snap, err = b.Resume(ctx, spec.SessionID, bspec)
	} else {
		state, snap, err = b.Spawn(ctx, bspec)
	}
	if err != nil {
		_ = os.Remove(logPath)
		return nil, err
	}
	now := time.Now()
	job := &Job{
		Machine:            alias,
		ID:                 jobID,
		SessionID:          snap.SessionID,
		ParentSessionID:    spec.ParentSessionID,
		RootSessionID:      spec.RootSessionID,
		ParentAgentID:      spec.ParentAgentID,
		NotifyOnCompletion: spec.NotifyOnCompletion,
		ParentToolCallID:   spec.ParentToolCallID,
		CompletionNotify:   newCompletionNotification(spec.NotifyOnCompletion, spec.ParentAgentID),
		IdempotencyKey:     spec.IdempotencyKey,
		IdempotencyScope:   spec.IdempotencyScope,
		SecondaryParents:   mergeSecondaryParents(nil, spec.SecondaryParents, spec.RootSessionID),
		MetadataVersion:    metadataVersion,
		Model:              bspec.Model,
		ModelRequested:     bspec.Model,
		ModelResolved:      snap.Model,
		Prompt:             spec.Prompt,
		Source:             spec.Source,
		Title:              title,
		CWD:                spec.CWD,
		MaxTime:            maxTime,
		LogPath:            logPath,
		Status:             "running",
		Steerable:          true,
		StartTime:          now,
		Deadline:           now.Add(limit),
		Backend:            b.Kind(),
		BackendState:       state,
		Caller:             grant.Caller.Name,
		Tools:              grant.Tools,
		PolicyViolations:   grant.Reports,
	}
	job.applyBackendSnapshotLocked(snap)
	store.add(job)
	job.mu.Lock()
	store.armDeadlineLocked(job)
	job.mu.Unlock()
	store.save(job)
	store.startBackendPoller(job, b, schedules)
	return job, nil
}

func jobTitleFromPrompt(prompt string) string {
	line := strings.TrimSpace(strings.SplitN(strings.TrimSpace(prompt), "\n", 2)[0])
	return boundedMetadata(line, 80)
}

func (j *Job) applyBackendSnapshotLocked(snap backendSnapshot) {
	if snap.SessionID != "" {
		j.SessionID = snap.SessionID
	}
	if snap.Model != "" {
		j.ModelResolved = snap.Model
	}
	if snap.Report != "" {
		j.Report = snap.Report
	}
	j.BackendDetail = snap.Detail
	j.BackendFields = snap.Fields
	j.BackendUsage = snap.Usage
	if j.Status != "running" || snap.Status == "" || snap.Status == "running" {
		return
	}
	j.Status = snap.Status
	if j.EndTime.IsZero() {
		j.EndTime = time.Now()
	}
	switch snap.Status {
	case "done":
		j.ExitCode = 0
	case "canceled":
		j.ExitCode = -1
	default:
		j.ExitCode = 1
	}
}

func appendBackendEvents(logPath string, events []backendEvent, statusChange string) {
	if logPath == "" || (len(events) == 0 && statusChange == "") {
		return
	}
	f, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0600)
	if err != nil {
		log.Printf("backend events %s: %v", logPath, err)
		return
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	if statusChange == "running" {
		_ = enc.Encode(map[string]any{"type": "agent_start"})
	}
	for _, ev := range events {
		frame := map[string]any{
			"type": "message_end",
			"message": map[string]any{
				"role":      ev.Role,
				"content":   []map[string]any{{"type": "text", "text": ev.Text}},
				"timestamp": ev.Time.UnixMilli(),
			},
			"event_id": ev.ID,
		}
		_ = enc.Encode(frame)
	}
	if statusChange != "" && statusChange != "running" {
		_ = enc.Encode(map[string]any{"type": "agent_end", "status": statusChange})
	}
}

func (s *JobStore) refreshBackendJob(ctx context.Context, j *Job, b agentBackend) bool {
	j.backendMu.Lock()
	defer j.backendMu.Unlock()
	j.mu.RLock()
	state, before, logPath := j.BackendState, j.Status, j.LogPath
	j.mu.RUnlock()
	if before != "running" {
		return false
	}
	next, snap, events, err := b.Refresh(ctx, state)
	j.mu.Lock()
	if err != nil {
		j.BackendError = err.Error()
		j.mu.Unlock()
		log.Printf("job %s: %s refresh: %v", j.ID, b.Kind(), err)
		return true
	}
	j.mu.Unlock()

	change := ""
	if snap.Status != "" && snap.Status != "running" {
		change = snap.Status
	}
	appendBackendEvents(logPath, events, change)
	j.mu.Lock()
	j.BackendError = ""
	j.BackendState = next
	j.applyBackendSnapshotLocked(snap)
	after := j.Status
	j.mu.Unlock()
	if len(events) > 0 || change != "" {
		s.save(j)
	}
	return after == "running"
}

func (s *JobStore) startBackendPoller(j *Job, b agentBackend, schedules *ScheduleStore) {
	ctx, cancel := context.WithCancel(context.Background())
	j.mu.Lock()
	if j.cancelFn != nil {
		j.cancelFn()
	}
	j.cancelFn = cancel
	j.mu.Unlock()
	go func() {
		defer cancel()
		interval := b.PollInterval()
		timer := time.NewTimer(0)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
			}
			if s.refreshBackendJob(ctx, j, b) {
				timer.Reset(interval)
				continue
			}
			if ctx.Err() != nil {
				return
			}
			s.finishBackendJob(j, schedules)
			return
		}
	}()
}

func (s *JobStore) finishBackendJob(j *Job, schedules *ScheduleStore) {
	j.mu.Lock()
	if j.Status == "running" || j.backendDelivered {
		j.mu.Unlock()
		return
	}
	j.backendDelivered = true
	if j.deadlineTimer != nil {
		j.deadlineTimer.Stop()
		j.deadlineTimer = nil
	}
	j.mu.Unlock()
	s.save(j)
	notifyCompletionWebhooks(j)
	if schedules != nil || globalCrons != nil {
		schedules.onJobTerminal(j.ID)
	}
}

func backendForJob(j *Job) (agentBackend, error) {
	j.mu.RLock()
	machine, kind := j.Machine, j.Backend
	j.mu.RUnlock()
	b, _, err := resolveBackend(machine)
	if err != nil {
		return nil, err
	}
	if b == nil || b.Kind() != kind {
		return nil, fmt.Errorf("job runs on %s machine %q, which is no longer configured", kind, machine)
	}
	return b, nil
}

func (s *JobStore) resumeBackendJobs() {
	s.mu.RLock()
	var jobs []*Job
	for _, j := range s.jobs {
		j.mu.RLock()
		if j.Backend != "" && j.Status == "running" {
			jobs = append(jobs, j)
		}
		j.mu.RUnlock()
	}
	s.mu.RUnlock()
	for _, j := range jobs {
		b, err := backendForJob(j)
		if err != nil {
			j.mu.Lock()
			j.BackendError = err.Error()
			j.mu.Unlock()
			log.Printf("job %s: %v", j.ID, err)
			continue
		}
		s.startBackendPoller(j, b, globalSchedules)
	}
}

func (j *Job) backendStatusFieldsLocked(out map[string]any) {
	out["backend"] = j.Backend
	if j.BackendDetail != "" {
		out["status_detail"] = j.BackendDetail
	}
	for k, v := range j.BackendFields {
		if _, taken := out[k]; !taken {
			out[k] = v
		}
	}
	if j.BackendUsage != nil {
		out["usage"] = j.BackendUsage
	}
	if j.BackendError != "" {
		out["backend_error"] = j.BackendError
	}
}

func backendStatus(j *Job) (*mcp.CallToolResult, error) {
	j.mu.RLock()
	out := map[string]any{
		"job_id": j.ID, "id": j.ID, "status": j.Status, "machine": j.Machine,
		"session_id": j.SessionID, "title": j.Title, "start_time": j.StartTime,
	}
	if !j.EndTime.IsZero() {
		out["end_time"] = j.EndTime
		out["elapsed_s"] = int(j.EndTime.Sub(j.StartTime).Seconds())
	} else {
		out["elapsed_s"] = int(time.Since(j.StartTime).Seconds())
	}
	if !j.Deadline.IsZero() {
		out["deadline"] = j.Deadline.UTC().Format(time.RFC3339)
	}
	j.addExecutionMetadataLocked(out)
	j.backendStatusFieldsLocked(out)
	j.mu.RUnlock()
	return jsonToolResult(out)
}

func backendResult(ctx context.Context, j *Job, maxChars int) (*mcp.CallToolResult, error) {
	extra := map[string]any{}
	if b, err := backendForJob(j); err != nil {
		extra["backend_error"] = err.Error()
	} else {
		j.backendMu.Lock()
		j.mu.RLock()
		state := j.BackendState
		j.mu.RUnlock()
		next, snap, more, err := b.Result(ctx, state)
		if err != nil {
			extra["backend_error"] = err.Error()
		} else {
			j.mu.Lock()
			j.BackendState = next
			j.applyBackendSnapshotLocked(snap)
			j.mu.Unlock()
			extra = more
		}
		j.backendMu.Unlock()
	}
	report, truncated := j.getReport(maxChars)
	j.mu.RLock()
	out := map[string]any{
		"job_id": j.ID, "id": j.ID, "status": j.Status, "exit_code": j.ExitCode,
		"title": j.Title, "report": report, "machine": j.Machine, "session_id": j.SessionID,
	}
	if truncated {
		out["truncated"] = true
	}
	j.addExecutionMetadataLocked(out)
	j.backendStatusFieldsLocked(out)
	j.mu.RUnlock()
	for k, v := range extra {
		out[k] = v
	}
	return jsonToolResult(out)
}

func steerBackendJob(j *Job, mode, text string) (map[string]any, error) {
	b, err := backendForJob(j)
	if err != nil {
		return nil, err
	}
	if !capabilitiesOf(b).Steer {
		return nil, fmt.Errorf("job %s runs on a %s backend that takes no follow-up messages; spawn a new job", j.ID, j.Backend)
	}
	j.mu.RLock()
	status := j.Status
	j.mu.RUnlock()
	if status == "canceled" {
		return nil, fmt.Errorf("job %s was canceled; spawn a new job", j.ID)
	}
	j.backendMu.Lock()
	j.mu.RLock()
	state, logPath := j.BackendState, j.LogPath
	j.mu.RUnlock()
	next, snap, err := b.Steer(context.Background(), state, text)
	if err != nil {
		j.backendMu.Unlock()
		return nil, err
	}
	j.mu.Lock()
	j.BackendState = next
	reopened := j.Status != "running"
	if reopened {
		j.Status = "running"
		j.EndTime = time.Time{}
		j.ExitCode = 0
		j.backendDelivered = false
		j.resetCompletionNotificationLocked()
		if !j.Deadline.IsZero() && !j.Deadline.After(time.Now()) {
			j.Deadline = time.Time{}
		}
		globalStore.armDeadlineLocked(j)
	}
	snap.Status = "running"
	j.applyBackendSnapshotLocked(snap)
	sessionID := j.SessionID
	j.mu.Unlock()
	j.backendMu.Unlock()
	if reopened {
		appendBackendEvents(logPath, nil, "running")
	}
	globalStore.save(j)
	if reopened {
		globalStore.startBackendPoller(j, b, globalSchedules)
	}
	return map[string]any{
		"job_id": j.ID, "id": j.ID, "delivered": true, "mode": mode,
		"session_id": sessionID, "backend": j.Backend, "reopened": reopened,
	}, nil
}

func cancelBackendJob(ctx context.Context, j *Job) (map[string]any, error) {
	b, err := backendForJob(j)
	if err != nil {
		return nil, err
	}
	caps := capabilitiesOf(b)
	j.backendMu.Lock()
	j.mu.RLock()
	state := j.BackendState
	untracked := untrackedSnapshotLocked(j)
	j.mu.RUnlock()
	next, snap := state, untracked
	if caps.Cancel {
		next, snap, err = b.Cancel(ctx, state)
		if err != nil {
			j.backendMu.Unlock()
			return nil, err
		}
	}
	j.mu.Lock()
	wasRunning := j.Status == "running"
	if wasRunning {
		j.Status = "canceled"
		j.ExitCode = -1
		j.EndTime = time.Now()
	}
	j.BackendState = next
	snap.Status = ""
	j.applyBackendSnapshotLocked(snap)
	cancelFn, logPath, status := j.cancelFn, j.LogPath, j.Status
	j.backendDelivered = true
	if j.deadlineTimer != nil {
		j.deadlineTimer.Stop()
		j.deadlineTimer = nil
	}
	j.mu.Unlock()
	j.backendMu.Unlock()
	if cancelFn != nil {
		cancelFn()
	}
	globalStore.save(j)
	if wasRunning {
		appendBackendEvents(logPath, nil, "canceled")
		notifyCompletionWebhooks(j)
		if globalSchedules != nil || globalCrons != nil {
			globalSchedules.onJobTerminal(j.ID)
		}
	}
	return map[string]any{"job_id": j.ID, "id": j.ID, "status": status, "canceled": wasRunning, "released": caps.Cancel, "backend": j.Backend}, nil
}

func untrackedSnapshotLocked(j *Job) backendSnapshot {
	fields := make(map[string]any, len(j.BackendFields)+1)
	for k, v := range j.BackendFields {
		fields[k] = v
	}
	fields["vendor_cancel"] = "unsupported: the vendor job keeps running; only Supervisor tracking stopped"
	return backendSnapshot{Detail: "untracked", Fields: fields, Usage: j.BackendUsage}
}

func (s *JobStore) releaseBackendAfterStop(j *Job) {
	b, err := backendForJob(j)
	if err != nil {
		log.Printf("job %s: release: %v", j.ID, err)
		return
	}
	if !capabilitiesOf(b).Cancel {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	j.backendMu.Lock()
	defer j.backendMu.Unlock()
	j.mu.RLock()
	state := j.BackendState
	j.mu.RUnlock()
	next, snap, err := b.Cancel(ctx, state)
	if err != nil {
		log.Printf("job %s: release %s: %v", j.ID, j.Backend, err)
		return
	}
	j.mu.Lock()
	j.BackendState = next
	snap.Status = ""
	j.applyBackendSnapshotLocked(snap)
	j.mu.Unlock()
	s.save(j)
}

func handleBackendInventory(ctx context.Context, machine, what string, args map[string]any) (*mcp.CallToolResult, error) {
	b, alias, err := resolveBackend(machine)
	if err != nil {
		return mcp.NewToolResultError(err.Error()), nil
	}
	if b == nil {
		return mcp.NewToolResultError(fmt.Sprintf("machine %q is not an agent backend; inventory applies to backend machines", machine)), nil
	}
	if err := checkMachineVisible(ctx, alias); err != nil {
		return mcp.NewToolResultError(err.Error()), nil
	}
	if what == "" {
		return jsonToolResult(map[string]any{"machine": alias, "kind": b.Kind(), "models": b.Models(), "inventories": b.Inventories(), "capabilities": capabilitiesOf(b)})
	}
	items, err := b.List(ctx, what, args)
	if err != nil {
		return mcp.NewToolResultError(err.Error()), nil
	}
	return jsonToolResult(map[string]any{"machine": alias, "kind": b.Kind(), "inventory": what, "items": items})
}

var runArgumentNames = []string{
	"prompt", "source", "machine", "model", "thinking", "cwd", "yolo", "max_time", "title", "options", "session_id", "resume",
	"continue", "steerable", "fallback", "parent_session_id", "root_session_id", "parent_agent_id", "notify_on_completion",
	"parent_tool_call_id", "secondary_parents", "parents", "tools", "max_cost", "caller_model_policy",
}

func backendRunArgs(args, opts map[string]any) map[string]any {
	out := make(map[string]any, len(runArgumentNames)+1)
	for _, key := range runArgumentNames {
		if value, ok := args[key]; ok && key != "options" {
			out[key] = value
		}
	}
	if opts != nil {
		out["options"] = opts
	}
	return out
}

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const copilotKind = "copilot"

var copilotVendor = keyedVendor{
	kind:        copilotKind,
	label:       "GitHub Copilot agent tasks",
	keyEnv:      "COPILOT_AGENT_TOKEN",
	urlEnv:      "COPILOT_AGENT_API_URL",
	intervalEnv: "COPILOT_AGENT_POLL_INTERVAL",
	defaultURL:  "https://api.github.com",
	interval:    20 * time.Second,
	extra: http.Header{
		"Accept":               {"application/vnd.github+json"},
		"X-Github-Api-Version": {"2022-11-28"},
	},
}

var copilotInventories = []string{"sessions"}

func init() {
	backendFactories[copilotKind] = newCopilotBackend
}

type copilotBackend struct {
	client       *cloudHTTP
	pollInterval time.Duration
	defaultModel string
}

func newCopilotBackend(_ string, options map[string]any) (agentBackend, error) {
	client, interval, err := copilotVendor.build(options)
	if client == nil || err != nil {
		return nil, err
	}
	return &copilotBackend{client: client, pollInterval: interval, defaultModel: cloudSetting(options, "default_model", "")}, nil
}

func (b *copilotBackend) Kind() string                { return copilotKind }
func (b *copilotBackend) PollInterval() time.Duration { return b.pollInterval }
func (b *copilotBackend) Inventories() []string       { return append([]string(nil), copilotInventories...) }

func (b *copilotBackend) Capabilities() backendCaps {
	return backendCaps{Steer: true, Resume: true, Cancel: false, Events: true, SteerMode: steerModeFollowUp}
}

func (b *copilotBackend) Models() []string {
	out := []string{"default"}
	if b.defaultModel != "" {
		out = append(out, b.defaultModel)
	}
	return out
}

type copilotTask struct {
	ID         string `json:"id"`
	HTMLURL    string `json:"html_url"`
	Name       string `json:"name"`
	State      string `json:"state"`
	Repository struct {
		ID int64 `json:"id"`
	} `json:"repository"`
	Artifacts []struct {
		Provider string         `json:"provider"`
		Type     string         `json:"type"`
		Data     map[string]any `json:"data"`
	} `json:"artifacts"`
	Sessions []struct {
		ID          string `json:"id"`
		State       string `json:"state"`
		HeadRef     string `json:"head_ref"`
		BaseRef     string `json:"base_ref"`
		Model       string `json:"model"`
		UpdatedAt   string `json:"updated_at"`
		CompletedAt string `json:"completed_at"`
	} `json:"sessions"`
}

func copilotJobState(state string) (string, string) {
	switch state {
	case "completed", "idle", "waiting_for_user":
		return "done", state
	case "failed", "timed_out":
		return "error", state
	case "cancelled":
		return "canceled", state
	case "":
		return "running", "queued"
	}
	return "running", state
}

func (b *copilotBackend) taskPath(r *agentRun) string {
	return "/agents/repos/" + r.ref("repo") + "/tasks/" + url.PathEscape(r.ID)
}

func (b *copilotBackend) Spawn(ctx context.Context, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	args := spec.Options
	repo, err := repoOption(args)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if strings.Count(repo, "/") != 1 {
		return nil, backendSnapshot{}, errors.New("copilot: repo is required as owner/repo")
	}
	if strings.TrimSpace(spec.Prompt) == "" {
		return nil, backendSnapshot{}, errors.New("copilot: prompt is required")
	}
	req := map[string]any{"prompt": spec.Prompt}
	model := strings.TrimPrefix(strings.TrimSpace(spec.Model), copilotKind+"/")
	if model == "" || model == "default" {
		model = b.defaultModel
	}
	if model != "" {
		req["model"] = model
	}
	for _, k := range []string{"base_ref", "head_ref", "custom_agent"} {
		if v := cloudString(args, k); v != "" {
			req[k] = v
		}
	}
	createPR, err := optionalBool(args, "create_pull_request")
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	req["create_pull_request"] = createPR == nil || *createPR
	r := &agentRun{Model: model}
	r.setRef("repo", repo)
	var task copilotTask
	if err := b.client.do(ctx, http.MethodPost, "/agents/repos/"+repo+"/tasks", nil, req, &task); err != nil {
		return nil, backendSnapshot{}, err
	}
	if task.ID == "" {
		return nil, backendSnapshot{}, errors.New("copilot: start task returned no id")
	}
	r.ID = task.ID
	r.sent()
	b.observe(r, &task)
	return r.encode(copilotKind)
}

func (b *copilotBackend) Resume(ctx context.Context, sessionID string, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	r := &agentRun{ID: strings.TrimSpace(sessionID)}
	repo, err := repoOption(spec.Options)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if repo == "" {
		var task copilotTask
		if err := b.client.do(ctx, http.MethodGet, "/agents/tasks/"+url.PathEscape(r.ID), nil, nil, &task); err != nil {
			return nil, backendSnapshot{}, err
		}
		var full struct {
			FullName string `json:"full_name"`
		}
		if err := b.client.do(ctx, http.MethodGet, fmt.Sprintf("/repositories/%d", task.Repository.ID), nil, nil, &full); err != nil {
			return nil, backendSnapshot{}, err
		}
		repo = full.FullName
	}
	r.setRef("repo", repo)
	if _, err := b.refresh(ctx, r); err != nil {
		return nil, backendSnapshot{}, err
	}
	if err := b.comment(ctx, r, spec.Prompt); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(copilotKind)
}

func (b *copilotBackend) observe(r *agentRun, task *copilotTask) {
	if task.HTMLURL != "" {
		r.URL = task.HTMLURL
	}
	r.State = task.State
	if n := len(task.Sessions); n > 0 {
		last := task.Sessions[n-1]
		r.setRef("head_ref", last.HeadRef)
		if last.Model != "" {
			r.Model = last.Model
		}
	}
	for _, a := range task.Artifacts {
		if a.Type == "pull" {
			if n, ok := numberField(a.Data, "id"); ok {
				r.setRef("pull_artifact_id", fmt.Sprint(int64(n)))
			}
		}
	}
	status, detail := copilotJobState(task.State)
	if status != "running" {
		r.AwaitTurn = false
	}
	r.observe(status, detail)
}

func (b *copilotBackend) pullRequest(ctx context.Context, r *agentRun) error {
	if r.ref("pr_number") != "" {
		return nil
	}
	head := r.ref("head_ref")
	repo := r.ref("repo")
	if head == "" || repo == "" {
		return nil
	}
	owner, _, _ := strings.Cut(repo, "/")
	var pulls []struct {
		Number  int64  `json:"number"`
		HTMLURL string `json:"html_url"`
	}
	q := url.Values{"head": {owner + ":" + head}, "state": {"all"}}
	if err := b.client.do(ctx, http.MethodGet, "/repos/"+repo+"/pulls", q, nil, &pulls); err != nil {
		return err
	}
	if len(pulls) > 0 {
		r.setRef("pr_number", fmt.Sprint(pulls[0].Number))
		r.addPR(pulls[0].HTMLURL)
	}
	return nil
}

func (b *copilotBackend) refresh(ctx context.Context, r *agentRun) ([]backendEvent, error) {
	var task copilotTask
	if err := b.client.do(ctx, http.MethodGet, b.taskPath(r), nil, nil, &task); err != nil {
		return nil, err
	}
	b.observe(r, &task)
	if err := b.pullRequest(ctx, r); err != nil {
		return nil, err
	}
	var events []backendEvent
	for _, s := range task.Sessions {
		id := s.ID + "/" + s.State
		if s.State == "" || !r.fresh(id) {
			continue
		}
		text := "Copilot session " + s.State
		if s.HeadRef != "" {
			text += " on " + s.HeadRef
		}
		events = append(events, backendEvent{ID: id, Role: "assistant", Text: text, Time: eventTimeOrNow(firstNonEmpty(s.CompletedAt, s.UpdatedAt))})
	}
	if r.Status == "done" && r.Report == "" {
		r.Report = "Copilot task " + r.State
		if len(r.PRs) > 0 {
			r.Report += ". Pull request: " + strings.Join(r.PRs, " ")
		}
	}
	return events, nil
}

func (b *copilotBackend) Refresh(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, []backendEvent, error) {
	r, err := decodeAgentRun(copilotKind, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	events, err := b.refresh(ctx, r)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	raw, snap, err := r.encode(copilotKind)
	return raw, snap, events, err
}

func (b *copilotBackend) comment(ctx context.Context, r *agentRun, text string) error {
	if strings.TrimSpace(text) == "" {
		return errors.New("copilot: message is empty")
	}
	if err := b.pullRequest(ctx, r); err != nil {
		return err
	}
	number := r.ref("pr_number")
	if number == "" {
		return errors.New("copilot: the task has no pull request yet; Copilot takes follow-ups as @copilot comments on it")
	}
	body := map[string]any{"body": "@copilot " + strings.TrimSpace(text)}
	if err := b.client.do(ctx, http.MethodPost, "/repos/"+r.ref("repo")+"/issues/"+number+"/comments", nil, body, nil); err != nil {
		return err
	}
	r.sent()
	return nil
}

func (b *copilotBackend) Steer(ctx context.Context, state json.RawMessage, message string) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeAgentRun(copilotKind, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if r.Canceled {
		return nil, backendSnapshot{}, errors.New("copilot task is no longer tracked; spawn a new job")
	}
	if err := b.comment(ctx, r, message); err != nil {
		return nil, backendSnapshot{}, err
	}
	return r.encode(copilotKind)
}

func (b *copilotBackend) Result(ctx context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, map[string]any, error) {
	r, err := decodeAgentRun(copilotKind, state)
	if err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	if _, err := b.refresh(ctx, r); err != nil {
		return nil, backendSnapshot{}, nil, err
	}
	extra := map[string]any{"repo": r.ref("repo")}
	if h := r.ref("head_ref"); h != "" {
		extra["branch"] = h
	}
	raw, snap, err := r.encode(copilotKind)
	return raw, snap, extra, err
}

func (b *copilotBackend) Cancel(_ context.Context, state json.RawMessage) (json.RawMessage, backendSnapshot, error) {
	r, err := decodeAgentRun(copilotKind, state)
	if err != nil {
		return nil, backendSnapshot{}, err
	}
	if r.Status == "" || r.Status == "running" {
		r.Canceled = true
		r.observe("canceled", "untracked")
	}
	return r.encode(copilotKind)
}

func (b *copilotBackend) List(ctx context.Context, what string, args map[string]any) (any, error) {
	if what != "sessions" {
		return nil, fmt.Errorf("unknown copilot inventory %q; use one of %s", what, strings.Join(copilotInventories, ", "))
	}
	limit := cloudLimit(args, 20, 100)
	q := url.Values{"per_page": {fmt.Sprint(limit)}}
	if s := getStringArg(args, "state", ""); s != "" {
		q.Set("state", s)
	}
	path := "/agents/tasks"
	if repo := normalizeGitHubRepo(getStringArg(args, "repo", "")); repo != "" {
		path = "/agents/repos/" + repo + "/tasks"
	}
	var out struct {
		Tasks []map[string]any `json:"tasks"`
	}
	if err := b.client.do(ctx, http.MethodGet, path, q, nil, &out); err != nil {
		return nil, err
	}
	return map[string]any{"sessions": cloudFilter(out.Tasks, getStringArg(args, "query", ""), limit)}, nil
}

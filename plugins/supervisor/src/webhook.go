package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
)

const maxAskRunes = 100000

type GrokTarget struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	URL  string `json:"url"`
	Key  string `json:"key"`
}

// isCompletionPeerID reports whether id is a canonical webhook id: lowercase
// letters and digits in segments joined by single hyphens.
func isCompletionPeerID(id string) bool {
	if id == "" {
		return false
	}
	separator := true
	for _, char := range id {
		if char == '-' {
			if separator {
				return false
			}
			separator = true
		} else if char >= 'a' && char <= 'z' || char >= '0' && char <= '9' {
			separator = false
		} else {
			return false
		}
	}
	return !separator
}

// isGrokPeerID reports whether id names a Grok chat peer: a grok-* id. Only
// Grok peers take prompts and appear in agents.
func isGrokPeerID(id string) bool {
	return strings.HasPrefix(id, "grok-") && len(id) > len("grok-") && isCompletionPeerID(id)
}

func loadCompletionWebhookTargets() ([]GrokTarget, error) {
	return parseWebhookTargets("SUPERVISOR_COMPLETION_WEBHOOKS", isGrokPeerID, "an exact canonical grok-* id")
}

// loadCallbackWebhookTargets reads the completion callbacks that are not Grok
// chat peers. They live in their own variable so a bare id in
// SUPERVISOR_COMPLETION_WEBHOOKS stays a configuration error.
func loadCallbackWebhookTargets() ([]GrokTarget, error) {
	return parseWebhookTargets("SUPERVISOR_CALLBACK_WEBHOOKS", isCallbackWebhookID, "an exact canonical id that does not start with grok-")
}

func isCallbackWebhookID(id string) bool {
	return isCompletionPeerID(id) && !strings.HasPrefix(id, "grok-")
}

func parseWebhookTargets(envName string, validID func(string) bool, idRule string) ([]GrokTarget, error) {
	raw := strings.TrimSpace(os.Getenv(envName))
	if raw == "" {
		return nil, nil
	}
	var targets []GrokTarget
	if err := json.Unmarshal([]byte(raw), &targets); err != nil || targets == nil {
		return nil, fmt.Errorf("%s must be a JSON array of id/name/url/key objects", envName)
	}
	type endpoint struct{ url, key string }
	byID := make(map[string]GrokTarget, len(targets))
	byEndpoint := make(map[endpoint]string, len(targets))
	out := make([]GrokTarget, 0, len(targets))
	for i, target := range targets {
		if !validID(target.ID) {
			return nil, fmt.Errorf("%s entry %d requires %s", envName, i+1, idRule)
		}
		target.Name = strings.TrimSpace(target.Name)
		target.URL = strings.TrimSpace(target.URL)
		target.Key = strings.TrimSpace(target.Key)
		if target.URL == "" || target.Key == "" {
			return nil, fmt.Errorf("%s entry %d requires url and key", envName, i+1)
		}
		if previous, exists := byID[target.ID]; exists {
			if previous != target {
				return nil, fmt.Errorf("%s has conflicting registrations for %s", envName, target.ID)
			}
			continue
		}
		address := endpoint{target.URL, target.Key}
		if owner, exists := byEndpoint[address]; exists {
			return nil, fmt.Errorf("%s assigns one endpoint/key to both %s and %s", envName, owner, target.ID)
		}
		byID[target.ID] = target
		byEndpoint[address] = target.ID
		out = append(out, target)
	}
	return out, nil
}

func truncateRunes(s string, max int) string {
	if max <= 0 {
		return ""
	}
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[:max]) + "…"
}

func completionSummary(id, status, title, report string) string {
	body := strings.TrimSpace(report)
	if body == "" {
		body = strings.TrimSpace(title)
	}
	if body == "" {
		body = "(no report)"
	}
	body = truncateRunes(body, maxAskRunes)
	var b strings.Builder
	b.WriteString("Supervisor job ")
	b.WriteString(id)
	b.WriteString(" finished with status ")
	b.WriteString(status)
	b.WriteString(".\n\n")
	if t := strings.TrimSpace(title); t != "" {
		b.WriteString("Title: ")
		b.WriteString(t)
		b.WriteString("\n\n")
	}
	b.WriteString("Report / result:\n")
	b.WriteString(body)
	return b.String()
}

func completionAsk(id, status, title, report string) string {
	return completionSummary(id, status, title, report) + "\n\nSummarize for the user in chat. Do not re-run the job unless the report explicitly asks for follow-up work."
}

func buildCompletionPayload(job *Job) map[string]any {
	job.mu.RLock()
	id := job.ID
	status := job.Status
	exitCode := job.ExitCode
	title := job.Title
	sessionTitle := job.SessionTitle
	model := job.Model
	jobPrompt := job.Prompt
	report := job.Report
	sessionID := job.SessionID
	cwd := job.CWD
	start := job.StartTime
	end := job.EndTime
	job.mu.RUnlock()

	ask := completionAsk(id, status, title, report)
	payload := map[string]any{
		"source":     "supervisor",
		"event":      "job.terminal",
		"id":         id,
		"status":     status,
		"exit_code":  exitCode,
		"title":      title,
		"model":      model,
		"job_prompt": truncateRunes(jobPrompt, maxAskRunes),
		"report":     truncateRunes(report, maxAskRunes),
		"session_id": sessionID,
		"cwd":        cwd,

		"prompt":  ask,
		"message": ask,
		"text":    ask,
	}
	if sessionTitle != "" {
		payload["session_title"] = sessionTitle
	}
	if !start.IsZero() {
		payload["start_time"] = start
	}
	if !end.IsZero() {
		payload["end_time"] = end
	}
	return payload
}

// Completion notification states. The state lives in the job record, so the
// job file is the outbox: a callback that was due when the Supervisor stopped
// is retried after restart.
const (
	completionWaiting   = "waiting"   // the job is still running
	completionPending   = "pending"   // the job is terminal; delivery is due or retrying
	completionDelivered = "delivered" // a delivery attempt succeeded
	completionFailed    = "failed"    // every attempt failed
	completionSkipped   = "skipped"   // the job ended before durable notifications existed
)

const (
	completionRouteWebhook = "webhook"
	completionRouteAgent   = "agent"
)

var (
	completionOutboxInterval = 15 * time.Second
	completionSendTimeout    = 30 * time.Second
	completionMaxAttempts    = cronMaxDeliveryTries
	completionBackoff        = cronDeliveryBackoff
)

// completionNotification is one job's opt-in completion callback.
//
// Delivery is at least once: a Supervisor crash between a successful send and
// saving the job repeats the send after restart. Receivers deduplicate on the
// payload's event_id (webhooks) or the job id in the message (agents).
type completionNotification struct {
	Target        string    `json:"target"`
	Status        string    `json:"status"`
	Route         string    `json:"route,omitempty"`
	Attempts      int       `json:"attempts,omitempty"`
	NextAttemptAt time.Time `json:"next_attempt_at,omitempty"`
	DeliveredAt   time.Time `json:"delivered_at,omitempty"`
	Detail        string    `json:"detail,omitempty"`
	Error         string    `json:"error,omitempty"`
}

func newCompletionNotification(enabled bool, target string) *completionNotification {
	if !enabled {
		return nil
	}
	return &completionNotification{Target: target, Status: completionWaiting}
}

func isTerminalJobStatus(status string) bool {
	switch status {
	case "done", "error", "canceled":
		return true
	}
	return false
}

// resolveCompletionWebhook returns the configured webhook with exactly this
// id: a Grok peer from SUPERVISOR_COMPLETION_WEBHOOKS or a callback from
// SUPERVISOR_CALLBACK_WEBHOOKS.
func resolveCompletionWebhook(ref string) (*GrokTarget, error) {
	if isGrokPeerID(ref) {
		return resolveGrokPeer(ref)
	}
	if !isCallbackWebhookID(ref) {
		return nil, nil
	}
	targets, err := loadCallbackWebhookTargets()
	if err != nil {
		return nil, err
	}
	for _, target := range targets {
		if target.ID == ref {
			return &target, nil
		}
	}
	return nil, nil
}

// resolveCompletionRoute maps a parent_agent_id to its completion route: a
// configured completion webhook id, else the exact id or session id of a live
// registered agent. Names and id prefixes never match, so a callback cannot
// drift to whichever session later takes a name.
func resolveCompletionRoute(ref string) (string, *GrokTarget, error) {
	if ref == "" {
		return "", nil, nil
	}
	target, err := resolveCompletionWebhook(ref)
	if err != nil {
		return "", nil, err
	}
	if target != nil {
		return completionRouteWebhook, target, nil
	}
	if globalAgents != nil && globalAgents.resolve(ref, false) != nil {
		return completionRouteAgent, nil, nil
	}
	return "", nil, nil
}

// validateCompletionNotification checks a launch's opt-in. An agent route
// delivers a prompt into another session, so it needs the caller's prompt op.
func validateCompletionNotification(enabled bool, parentAgentID string, caller callerIdentity) error {
	if !enabled {
		return nil
	}
	if disabledServices["callbacks"] {
		return fmt.Errorf("completion callbacks disabled")
	}
	route, _, err := resolveCompletionRoute(parentAgentID)
	if err != nil {
		return err
	}
	switch route {
	case completionRouteWebhook:
		return nil
	case completionRouteAgent:
		policy, err := loadAccessPolicy()
		if err != nil {
			return err
		}
		if policy != nil {
			resolved := policy.resolve(caller)
			if !policy.ruleFor(resolved).allowsOp("prompt", nil) {
				return fmt.Errorf("caller %s may not notify agent %s on completion: that needs the prompt op (policy.json ops)", resolved.label(), parentAgentID)
			}
		}
		return nil
	}
	return fmt.Errorf("notify_on_completion requires parent_agent_id to be a configured webhook id (grok-* from SUPERVISOR_COMPLETION_WEBHOOKS, others from SUPERVISOR_CALLBACK_WEBHOOKS) or the exact id of a live registered agent")
}

// migrateCompletionNotification gives a job loaded from a pre-outbox record a
// notification state. A job that already finished may or may not have been
// notified, so it is skipped rather than notified twice.
func (j *Job) migrateCompletionNotification() {
	if !j.NotifyOnCompletion || j.CompletionNotify != nil {
		return
	}
	if isTerminalJobStatus(j.Status) {
		j.CompletionNotify = &completionNotification{Target: j.ParentAgentID, Status: completionSkipped, Error: "the job ended before durable completion notifications; delivery state unknown"}
		return
	}
	j.CompletionNotify = newCompletionNotification(true, j.ParentAgentID)
}

// resetCompletionNotificationLocked rearms the callback when a terminal job
// runs again (an agent backend session that reopens). Caller holds j.mu.
func (j *Job) resetCompletionNotificationLocked() {
	if j.CompletionNotify != nil {
		j.CompletionNotify = newCompletionNotification(true, j.CompletionNotify.Target)
	}
}

// claimCompletionLocked moves a due notification to pending and returns its
// target. Caller holds j.mu.
func (j *Job) claimCompletionLocked(now time.Time) (string, bool) {
	n := j.CompletionNotify
	if n == nil || !isTerminalJobStatus(j.Status) || now.Before(n.NextAttemptAt) {
		return "", false
	}
	if n.Status != completionWaiting && n.Status != completionPending {
		return "", false
	}
	n.Status = completionPending
	return n.Target, true
}

// recordCompletionAttemptLocked stores one attempt's outcome. It ignores an
// outcome whose notification was rearmed while the attempt ran. Caller holds
// j.mu.
func (j *Job) recordCompletionAttemptLocked(route, detail string, sendErr error, now time.Time) bool {
	n := j.CompletionNotify
	if n == nil || n.Status != completionPending {
		return false
	}
	n.Attempts++
	n.Route = route
	if sendErr == nil {
		n.Status, n.DeliveredAt, n.Detail, n.Error = completionDelivered, now, detail, ""
		n.NextAttemptAt = time.Time{}
		return true
	}
	n.Error = sendErr.Error()
	if n.Target == "" || n.Attempts >= completionMaxAttempts {
		n.Status = completionFailed
		n.NextAttemptAt = time.Time{}
		return true
	}
	n.NextAttemptAt = now.Add(completionBackoff[min(n.Attempts-1, len(completionBackoff)-1)])
	return true
}

func buildCompletionWebhookPayload(job *Job, attempt int) map[string]any {
	payload := buildCompletionPayload(job)
	payload["event_id"] = fmt.Sprint(payload["id"]) + ":completion"
	payload["delivery_attempt"] = attempt
	return payload
}

func postCompletionWebhook(ctx context.Context, target GrokTarget, payload map[string]any) (string, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("marshal: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.URL, bytes.NewReader(body))
	if err != nil {
		return "", fmt.Errorf("request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+target.Key)
	resp, err := (&http.Client{Timeout: 15 * time.Second}).Do(req)
	if err != nil {
		return "", fmt.Errorf("post: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("webhook %s answered HTTP %d", target.ID, resp.StatusCode)
	}
	return fmt.Sprintf("HTTP %d", resp.StatusCode), nil
}

func completionAgentText(job *Job) string {
	job.mu.RLock()
	id, status, title, report := job.ID, job.Status, job.Title, job.Report
	job.mu.RUnlock()
	return completionSummary(id, status, title, report) + "\n\nThis is the completion notice for a job you launched. Do not re-run it unless the report explicitly asks for follow-up work."
}

// deliverCompletionToAgent sends the notice into a live registered session
// without aborting its turn: an aside when its bridge supports one, else a
// follow-up after the current turn.
func deliverCompletionToAgent(ctx context.Context, ref string, job *Job) (string, error) {
	mode := "follow_up"
	if globalAgents != nil {
		if ag := globalAgents.resolve(ref, false); ag != nil && slices.Contains(ag.Capabilities, "aside") {
			mode = "aside"
		}
	}
	from := "supervisor/" + job.ID
	req := mcp.CallToolRequest{}
	req.Params.Arguments = map[string]any{
		"agent_id": ref, "text": completionAgentText(job), "mode": mode, "from": from,
		"wait_for": "none", "wait_seconds": 0,
		"source": map[string]any{"kind": "agent", "from": from, "route": "supervisor"},
	}
	res, err := handleAgentPrompt(ctx, req, false)
	if err != nil {
		return "", err
	}
	text := ""
	if len(res.Content) > 0 {
		if content, ok := res.Content[0].(mcp.TextContent); ok {
			text = content.Text
		}
	}
	if res.IsError {
		return "", fmt.Errorf("%s", text)
	}
	return truncateRunes(text, 200), nil
}

// sendCompletion resolves the route again at send time: configuration and the
// agent roster can change while a job runs.
var sendCompletion = func(ctx context.Context, job *Job, target string, attempt int) (string, string, error) {
	route, webhook, err := resolveCompletionRoute(target)
	if err != nil {
		return "", "", err
	}
	switch route {
	case completionRouteWebhook:
		detail, err := postCompletionWebhook(ctx, *webhook, buildCompletionWebhookPayload(job, attempt))
		return route, detail, err
	case completionRouteAgent:
		detail, err := deliverCompletionToAgent(ctx, target, job)
		return route, detail, err
	}
	return "", "", fmt.Errorf("completion target %q is neither a configured completion webhook nor a live registered agent", target)
}

type completionOutbox struct {
	kick    chan struct{}
	running atomic.Bool
	now     func() time.Time
}

var globalCompletionOutbox = &completionOutbox{kick: make(chan struct{}, 1), now: time.Now}

func startCompletionOutbox() {
	o := globalCompletionOutbox
	go func() {
		ticker := time.NewTicker(completionOutboxInterval)
		defer ticker.Stop()
		for {
			o.drain()
			select {
			case <-ticker.C:
			case <-o.kick:
			}
		}
	}()
}

func (o *completionOutbox) wake() {
	select {
	case o.kick <- struct{}{}:
	default:
	}
}

// drain makes one pass over due notifications. Only one pass runs at a time,
// so concurrent finalizers of one job never send twice.
func (o *completionOutbox) drain() {
	store := globalStore
	if store == nil || !o.running.CompareAndSwap(false, true) {
		return
	}
	defer o.running.Store(false)
	for _, job := range store.dueCompletions(o.now()) {
		o.deliver(store, job)
	}
}

func (o *completionOutbox) deliver(store *JobStore, job *Job) {
	job.mu.Lock()
	target, claimed := job.claimCompletionLocked(o.now())
	attempt := 0
	if claimed {
		attempt = job.CompletionNotify.Attempts + 1
	}
	job.mu.Unlock()
	if !claimed {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), completionSendTimeout)
	route, detail, err := sendCompletion(ctx, job, target, attempt)
	cancel()
	job.mu.Lock()
	recorded := job.recordCompletionAttemptLocked(route, detail, err, o.now())
	status := ""
	if job.CompletionNotify != nil {
		status = job.CompletionNotify.Status
	}
	job.mu.Unlock()
	if recorded {
		store.save(job)
	}
	if err != nil {
		log.Printf("supervisor completion %s -> %s: attempt %d failed (%s): %v", job.ID, target, attempt, status, err)
	} else {
		log.Printf("supervisor completion %s -> %s: delivered via %s (%s)", job.ID, target, route, detail)
	}
}

// dueCompletions lists jobs whose completion callback is due, oldest id first.
func (s *JobStore) dueCompletions(now time.Time) []*Job {
	s.mu.RLock()
	var due []*Job
	for _, job := range s.jobs {
		job.mu.RLock()
		n := job.CompletionNotify
		ready := n != nil && (n.Status == completionWaiting || n.Status == completionPending) &&
			isTerminalJobStatus(job.Status) && !now.Before(n.NextAttemptAt)
		job.mu.RUnlock()
		if ready {
			due = append(due, job)
		}
	}
	s.mu.RUnlock()
	sort.Slice(due, func(i, j int) bool { return due[i].ID < due[j].ID })
	return due
}

// notifyCompletionWebhooks is called on every terminal transition. It wakes
// the outbox; the outbox's periodic pass also covers transitions that happen
// without this call, such as jobs reconciled at startup.
func notifyCompletionWebhooks(job *Job) {
	if job == nil {
		return
	}
	globalCompletionOutbox.wake()
}

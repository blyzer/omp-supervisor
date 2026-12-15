package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"
)

const maxAskRunes = 100000

const completionAgentReportRunes = 6000

type GrokTarget struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	URL  string `json:"url"`
	Key  string `json:"key"`
}

func isCanonicalWebhookID(id string) bool {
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

func isGrokPeerID(id string) bool {
	return strings.HasPrefix(id, "grok-") && len(id) > len("grok-") && isCanonicalWebhookID(id)
}

func isCallbackWebhookID(id string) bool {
	return isCanonicalWebhookID(id) && !strings.HasPrefix(id, "grok-")
}

func loadCompletionWebhookTargets() ([]GrokTarget, error) {
	return parseWebhookTargets("SUPERVISOR_COMPLETION_WEBHOOKS", isGrokPeerID, "an exact canonical grok-* id")
}

func loadCallbackWebhookTargets() ([]GrokTarget, error) {
	return parseWebhookTargets("SUPERVISOR_CALLBACK_WEBHOOKS", isCallbackWebhookID, "an exact canonical id that does not start with grok-")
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

func completionSummary(id, status, reason, title, report string, maxReport int) string {
	body := strings.TrimSpace(report)
	if body == "" {
		body = strings.TrimSpace(title)
	}
	if body == "" {
		body = "(no report)"
	}
	body = truncateRunes(sanitizeSecretString(body), maxReport)
	var b strings.Builder
	b.WriteString("Supervisor job ")
	b.WriteString(id)
	b.WriteString(" finished with status ")
	b.WriteString(status)
	if reason != "" {
		b.WriteString(" (termination_reason ")
		b.WriteString(reason)
		b.WriteString(")")
	}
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

func completionGuidance(reason string) string {
	if reason == providerPolicyReason {
		return "The provider refused this job on policy grounds; do not re-run it or resend its prompt."
	}
	return "Do not re-run the job unless the report explicitly asks for follow-up work."
}

func completionAsk(id, status, reason, title, report string) string {
	return completionSummary(id, status, reason, title, report, maxAskRunes) + "\n\nSummarize for the user in chat. " + completionGuidance(reason)
}

func buildCompletionPayload(job *Job) map[string]any {
	job.mu.RLock()
	id := job.ID
	status := job.Status
	reason := job.terminationReasonLocked()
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

	ask := completionAsk(id, status, reason, title, report)
	payload := map[string]any{
		"source":     "supervisor",
		"event":      "job.terminal",
		"id":         id,
		"status":     status,
		"exit_code":  exitCode,
		"title":      title,
		"model":      model,
		"job_prompt": truncateRunes(sanitizeSecretString(jobPrompt), maxAskRunes),
		"report":     truncateRunes(sanitizeSecretString(report), maxAskRunes),
		"session_id": sessionID,
		"cwd":        cwd,

		"prompt":  ask,
		"message": ask,
		"text":    ask,
	}
	if reason != "" {
		payload["termination_reason"] = reason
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

const (
	completionWaiting   = "waiting"
	completionPending   = "pending"
	completionDelivered = "delivered"
	completionFailed    = "failed"
	completionSkipped   = "skipped"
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
	completionHTTPClient     = &http.Client{Timeout: 15 * time.Second}
)

type completionNotification struct {
	Target        string    `json:"target"`
	Status        string    `json:"status"`
	Generation    int       `json:"generation,omitempty"`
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
	return &completionNotification{Target: target, Status: completionWaiting, Generation: 1}
}

func isTerminalJobStatus(status string) bool {
	switch status {
	case "done", "error", "canceled":
		return true
	}
	return false
}

func completionEventID(jobID string, generation int) string {
	return fmt.Sprintf("%s:completion:%d", jobID, max(generation, 1))
}

func completionArgs(args map[string]any) (notify bool, target string, err error) {
	notify = getBoolArg(args, "notify_on_completion", false)
	target = strings.TrimSpace(getStringArg(args, "completion_target", ""))
	if target != "" && !notify {
		return false, "", errors.New("completion_target requires notify_on_completion: true")
	}
	return notify, target, nil
}

func effectiveCompletionTarget(notify bool, target, parentAgentID string) string {
	if !notify {
		return ""
	}
	if target != "" {
		return target
	}
	return strings.TrimSpace(parentAgentID)
}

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

func completionAgent(ref string) *Agent {
	if globalAgents == nil || ref == "" || isGrokPeerID(ref) {
		return nil
	}
	return globalAgents.resolve(ref, false)
}

type completionRefusedError struct{ error }

func checkCompletionAgentPermission(target string, caller callerIdentity) error {
	policy, err := loadAccessPolicy()
	if err != nil {
		return err
	}
	if policy == nil {
		return nil
	}
	resolved := policy.resolve(caller)
	if resolved.Removed || !policy.ruleFor(resolved).allowsOp("prompt", nil) {
		return fmt.Errorf("caller %s may not notify agent %s on completion: that needs the prompt op (policy.json ops)", resolved.label(), target)
	}
	return nil
}

func checkCompletionPermission(target string, caller callerIdentity) error {
	webhook, err := resolveCompletionWebhook(target)
	if err != nil {
		return err
	}
	if webhook != nil {
		return nil
	}
	return checkCompletionAgentPermission(target, caller)
}

func validateCompletionNotification(enabled bool, target string, caller callerIdentity) error {
	if !enabled {
		return nil
	}
	if disabledServices["callbacks"] {
		return fmt.Errorf("completion callbacks disabled")
	}
	if target == "" {
		return errors.New("notify_on_completion requires completion_target or parent_agent_id")
	}
	webhook, err := resolveCompletionWebhook(target)
	if err != nil {
		return err
	}
	if webhook != nil {
		return nil
	}
	ag := completionAgent(target)
	if ag == nil {
		return fmt.Errorf("notify_on_completion target %q is neither a configured webhook id (grok-* from SUPERVISOR_COMPLETION_WEBHOOKS, others from SUPERVISOR_CALLBACK_WEBHOOKS) nor the exact id or session id of a registered agent", target)
	}
	if status := ag.status(time.Now()); status != "live" {
		return fmt.Errorf("notify_on_completion target agent %s is %s; it must be live when the job is launched", ag.ID, status)
	}
	return checkCompletionAgentPermission(target, caller)
}

func (spec jobSpec) checkCompletion() error {
	if !spec.NotifyOnCompletion || spec.resume != nil {
		return nil
	}
	target := spec.completionTarget()
	if target == "" {
		return errors.New("notify_on_completion requires completion_target or parent_agent_id")
	}
	return checkCompletionPermission(target, spec.Caller)
}

func (spec jobSpec) completionTarget() string {
	return effectiveCompletionTarget(spec.NotifyOnCompletion, spec.CompletionTarget, spec.ParentAgentID)
}

func (j *Job) completionTargetLocked() string {
	if j.CompletionNotify != nil {
		return j.CompletionNotify.Target
	}
	return ""
}

func (j *Job) migrateCompletionNotification() {
	if !j.NotifyOnCompletion || j.CompletionNotify != nil {
		return
	}
	if isTerminalJobStatus(j.Status) {
		j.CompletionNotify = &completionNotification{Target: j.ParentAgentID, Status: completionSkipped, Generation: 1, Error: "the job ended before durable completion notifications; delivery state unknown"}
		return
	}
	j.CompletionNotify = newCompletionNotification(true, j.ParentAgentID)
}

func (j *Job) armCompletionLocked() bool {
	n := j.CompletionNotify
	if n == nil || n.Status != completionWaiting || !isTerminalJobStatus(j.Status) {
		return false
	}
	n.Status, n.NextAttemptAt = completionPending, time.Time{}
	return true
}

func (j *Job) resetCompletionNotificationLocked() {
	if n := j.CompletionNotify; n != nil {
		j.CompletionNotify = &completionNotification{Target: n.Target, Status: completionWaiting, Generation: max(n.Generation, 1) + 1}
	}
}

type completionAttempt struct {
	Target     string
	Caller     string
	Generation int
	Attempt    int
}

func (j *Job) claimCompletionLocked(now time.Time) (completionAttempt, bool) {
	n := j.CompletionNotify
	if n == nil || n.Status != completionPending || !isTerminalJobStatus(j.Status) || now.Before(n.NextAttemptAt) {
		return completionAttempt{}, false
	}
	return completionAttempt{Target: n.Target, Caller: j.Caller, Generation: max(n.Generation, 1), Attempt: n.Attempts + 1}, true
}

func (j *Job) recordCompletionAttemptLocked(generation int, route, detail string, sendErr error, now time.Time) bool {
	n := j.CompletionNotify
	if n == nil || n.Status != completionPending || max(n.Generation, 1) != generation {
		return false
	}
	n.Attempts++
	n.Route = route
	if sendErr == nil {
		n.Status, n.DeliveredAt, n.Detail, n.Error = completionDelivered, now, detail, ""
		n.NextAttemptAt = time.Time{}
		return true
	}
	n.Error = truncateRunes(sendErr.Error(), 500)
	var refused completionRefusedError
	if n.Target == "" || errors.As(sendErr, &refused) || n.Attempts >= completionMaxAttempts {
		n.Status, n.NextAttemptAt = completionFailed, time.Time{}
		return true
	}
	n.NextAttemptAt = now.Add(completionBackoff[min(n.Attempts-1, len(completionBackoff)-1)])
	return true
}

func buildCompletionWebhookPayload(job *Job, eventID string, attempt int) map[string]any {
	payload := buildCompletionPayload(job)
	payload["event_id"] = eventID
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
		return "", fmt.Errorf("webhook %s has an invalid url", target.ID)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+target.Key)
	resp, err := completionHTTPClient.Do(req)
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		return "", fmt.Errorf("webhook %s: %v", target.ID, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("webhook %s answered HTTP %d", target.ID, resp.StatusCode)
	}
	return fmt.Sprintf("HTTP %d", resp.StatusCode), nil
}

func completionAgentText(job *Job, eventID string) string {
	job.mu.RLock()
	id, status, reason, title, report := job.ID, job.Status, job.terminationReasonLocked(), job.Title, job.Report
	job.mu.RUnlock()
	return completionSummary(id, status, reason, title, report, completionAgentReportRunes) +
		"\n\nThis is completion notice " + eventID + " for a job you launched; result{job_id: \"" + id + "\"} has the full report. " + completionGuidance(reason)
}

func deliverCompletionToAgent(target string, job *Job, eventID string) (string, error) {
	ag := completionAgent(target)
	if ag == nil {
		return "", fmt.Errorf("no registered agent has id or session id %q", target)
	}
	if status := ag.status(time.Now()); status != "live" {
		return "", fmt.Errorf("agent %s is %s", ag.ID, status)
	}
	mode := "follow_up"
	if slices.Contains(ag.Capabilities, "aside") {
		mode = "aside"
	}
	from := "supervisor/" + job.ID
	source := &PromptSource{Kind: "agent", From: from, Route: "supervisor"}
	d, duplicate, err := globalAgents.enqueueEvent(ag.ID, completionAgentText(job, eventID), mode, from, source, eventID)
	if err != nil {
		return "", err
	}
	if duplicate {
		return fmt.Sprintf("agent %s already holds delivery %s", ag.ID, d.ID), nil
	}
	return fmt.Sprintf("queued %s for agent %s (%s)", d.ID, ag.ID, mode), nil
}

var sendCompletion = func(ctx context.Context, job *Job, a completionAttempt) (string, string, error) {
	eventID := completionEventID(job.ID, a.Generation)
	webhook, err := resolveCompletionWebhook(a.Target)
	if err != nil {
		return "", "", err
	}
	if webhook != nil {
		detail, err := postCompletionWebhook(ctx, *webhook, buildCompletionWebhookPayload(job, eventID, a.Attempt))
		return completionRouteWebhook, detail, err
	}
	if err := checkCompletionAgentPermission(a.Target, callerIdentity{Name: a.Caller}); err != nil {
		return completionRouteAgent, "", completionRefusedError{err}
	}
	detail, err := deliverCompletionToAgent(a.Target, job, eventID)
	return completionRouteAgent, detail, err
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
	attempt, claimed := job.claimCompletionLocked(o.now())
	job.mu.Unlock()
	if !claimed {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), completionSendTimeout)
	route, detail, err := sendCompletion(ctx, job, attempt)
	cancel()
	job.mu.Lock()
	recorded := job.recordCompletionAttemptLocked(attempt.Generation, route, detail, err, o.now())
	status := ""
	if job.CompletionNotify != nil {
		status = job.CompletionNotify.Status
	}
	job.mu.Unlock()
	if recorded {
		store.save(job)
	}
	if err != nil {
		log.Printf("supervisor completion %s -> %s: attempt %d failed (%s): %v", job.ID, attempt.Target, attempt.Attempt, status, err)
	} else {
		log.Printf("supervisor completion %s -> %s: delivered via %s (%s)", job.ID, attempt.Target, route, detail)
	}
}

func (s *JobStore) dueCompletions(now time.Time) []*Job {
	s.mu.RLock()
	var due, orphans []*Job
	for _, job := range s.jobs {
		job.mu.RLock()
		if n := job.CompletionNotify; n != nil {
			switch {
			case n.Status == completionPending && !now.Before(n.NextAttemptAt):
				due = append(due, job)
			case n.Status == completionWaiting && job.recovered && job.Status == "running":
				orphans = append(orphans, job)
			}
		}
		job.mu.RUnlock()
	}
	s.mu.RUnlock()
	for _, job := range orphans {
		s.reconcileRecovered(job)
		job.mu.RLock()
		if n := job.CompletionNotify; n != nil && n.Status == completionPending {
			due = append(due, job)
		}
		job.mu.RUnlock()
	}
	sort.Slice(due, func(i, j int) bool { return due[i].ID < due[j].ID })
	return due
}

func armCompletionNotification(job *Job) {
	if job == nil {
		return
	}
	job.mu.Lock()
	armed := job.armCompletionLocked()
	job.mu.Unlock()
	if armed {
		globalCompletionOutbox.wake()
	}
}

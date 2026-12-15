package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
)

const (
	cronHistoryLimit     = 50
	cronReportPreview    = 2000
	cronDefaultMaxTime   = "30m"
	cronDefaultRetries   = 1
	cronMaxRetries       = 5
	cronMaxDeliveryTries = 6
	cronSilentMarker     = "[SILENT]"
)

var cronRetryBase = time.Minute

var cronStartJob = startJob

var cronDeliveryBackoff = []time.Duration{30 * time.Second, 2 * time.Minute, 10 * time.Minute, 30 * time.Minute, time.Hour}

type DeliveryTarget struct {
	Type      string            `json:"type"`
	To        string            `json:"to,omitempty"`
	Path      string            `json:"path,omitempty"`
	Mode      string            `json:"mode,omitempty"`
	URL       string            `json:"url,omitempty"`
	Headers   map[string]string `json:"headers,omitempty"`
	Tool      string            `json:"tool,omitempty"`
	Arguments map[string]any    `json:"arguments,omitempty"`
	Subject   string            `json:"subject,omitempty"`
	Mailbox   string            `json:"mailbox,omitempty"`
}

type DeliveryState struct {
	Target        DeliveryTarget `json:"target"`
	Status        string         `json:"status"`
	Attempts      int            `json:"attempts"`
	NextAttemptAt time.Time      `json:"next_attempt_at,omitempty"`
	DeliveredAt   time.Time      `json:"delivered_at,omitempty"`
	Error         string         `json:"error,omitempty"`
	Detail        string         `json:"detail,omitempty"`
}

type CronRun struct {
	JobID        string          `json:"job_id,omitempty"`
	SessionID    string          `json:"session_id,omitempty"`
	Machine      string          `json:"machine,omitempty"`
	Trigger      string          `json:"trigger"`
	ScheduledFor time.Time       `json:"scheduled_for"`
	StartedAt    time.Time       `json:"started_at,omitempty"`
	EndedAt      time.Time       `json:"ended_at,omitempty"`
	Status       string          `json:"status"`
	Attempt      int             `json:"attempt,omitempty"`
	Error        string          `json:"error,omitempty"`
	Report       string          `json:"report,omitempty"`
	ReportFile   string          `json:"report_file,omitempty"`
	Deliveries   []DeliveryState `json:"deliveries,omitempty"`

	TerminationReason string `json:"termination_reason,omitempty"`
}

type Cron struct {
	ID           string           `json:"id"`
	Name         string           `json:"name"`
	Prompt       string           `json:"prompt"`
	Schedule     CronSchedule     `json:"schedule"`
	Machine      string           `json:"machine,omitempty"`
	Model        string           `json:"model,omitempty"`
	Thinking     string           `json:"thinking,omitempty"`
	Fallback     string           `json:"fallback,omitempty"`
	CWD          string           `json:"cwd,omitempty"`
	MaxTime      string           `json:"max_time"`
	Tools        []string         `json:"tools,omitempty"`
	MaxCost      string           `json:"max_cost,omitempty"`
	Yolo         bool             `json:"yolo,omitempty"`
	Missed       string           `json:"missed"`
	Retries      int              `json:"retries"`
	Deliver      []DeliveryTarget `json:"deliver,omitempty"`
	Enabled      bool             `json:"enabled"`
	Done         bool             `json:"done,omitempty"`
	CreatedAt    time.Time        `json:"created_at"`
	UpdatedAt    time.Time        `json:"updated_at"`
	NextRunAt    time.Time        `json:"next_run_at,omitempty"`
	RetryAt      time.Time        `json:"retry_at,omitempty"`
	RetryAttempt int              `json:"retry_attempt,omitempty"`
	RunRequested bool             `json:"run_requested,omitempty"`
	ActiveJobID  string           `json:"active_job_id,omitempty"`
	LastRunAt    time.Time        `json:"last_run_at,omitempty"`
	LastStatus   string           `json:"last_status,omitempty"`
	RunCount     int              `json:"run_count"`
	FailureCount int              `json:"failure_streak"`
	History      []CronRun        `json:"history,omitempty"`

	Caller       string             `json:"caller,omitempty"`
	CallerModels *callerModelPolicy `json:"caller_model_policy,omitempty"`

	quotaQueued   bool
	quotaAdmitted bool
}

type CronStore struct {
	mu            sync.Mutex
	dir           string
	reportsDir    string
	items         map[string]*Cron
	now           func() time.Time
	maxConcurrent int
	delivering    bool
	kick          chan struct{}
}

var globalCrons *CronStore

func newCronStore(baseDir string) (*CronStore, error) {
	dir := filepath.Join(baseDir, "crons")
	reports := filepath.Join(dir, "reports")
	if err := os.MkdirAll(reports, 0755); err != nil {
		return nil, fmt.Errorf("failed to create crons dir: %w", err)
	}
	s := &CronStore{dir: dir, reportsDir: reports, items: make(map[string]*Cron), now: time.Now, kick: make(chan struct{}, 1), maxConcurrent: envInt("SUPERVISOR_CRON_MAX_CONCURRENT", 4, 1, 64)}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			continue
		}
		var c Cron
		if err := json.Unmarshal(data, &c); err != nil || c.ID == "" {
			log.Printf("Warning: skipping unreadable cron %s: %v", entry.Name(), err)
			continue
		}
		s.items[c.ID] = &c
	}
	return s, nil
}

func envInt(name string, def, min, max int) int {
	n, err := strconv.Atoi(strings.TrimSpace(os.Getenv(name)))
	if err != nil || n < min || n > max {
		return def
	}
	return n
}

func generateCronID() string {
	b := make([]byte, 4)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("crn_%d", time.Now().UnixNano())
	}
	return fmt.Sprintf("crn_%s_%s", time.Now().Format("20060102_150405"), hex.EncodeToString(b))
}

func (s *CronStore) saveLocked(c *Cron) {
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		log.Printf("Warning: failed to marshal cron %s: %v", c.ID, err)
		return
	}
	path := filepath.Join(s.dir, c.ID+".json")
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0600); err != nil {
		log.Printf("Warning: failed to save cron %s: %v", path, err)
		return
	}
	if err := os.Rename(tmp, path); err != nil {
		log.Printf("Warning: failed to save cron %s: %v", path, err)
	}
}

func (s *CronStore) startTicker() {
	interval := time.Duration(envInt("SUPERVISOR_CRON_TICK_SECONDS", 15, 1, 3600)) * time.Second
	go func() {
		s.tick()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
			case <-s.kick:
			}
			s.tick()
		}
	}()
}

func (s *CronStore) tick() {
	s.mu.Lock()
	now := s.now()
	ids := make([]string, 0, len(s.items))
	for id := range s.items {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if c := s.items[id]; c.ActiveJobID != "" && cronJobFinished(c.ActiveJobID) {
			s.finalizeLocked(c, now)
		}
	}

	var ready []*Job
	for _, id := range ids {
		c := s.items[id]
		if c.quotaQueued && s.activeCountLocked() < s.maxConcurrent {
			c.quotaQueued, c.quotaAdmitted = false, true
			ready = append(ready, globalStore.get(c.ActiveJobID))
		}
	}
	for _, id := range ids {
		s.maybeStartLocked(s.items[id], now)
	}
	s.mu.Unlock()
	for _, job := range ready {
		go globalStore.resumeAfterQuota(job)
	}
	s.drainDeliveries()
}

func cronJobFinished(jobID string) bool {
	job := globalStore.get(jobID)
	if job == nil {
		return true
	}
	job.mu.RLock()
	defer job.mu.RUnlock()
	return job.Status != "running" || (job.Backend == "" && !job.quotaPausedLocked() && job.PID > 0 && !isProcessAlive(job.PID))
}

func (s *CronStore) activeCountLocked() int {
	n := 0
	for _, c := range s.items {
		if c.ActiveJobID == "" {
			continue
		}
		if job := globalStore.get(c.ActiveJobID); job != nil && !c.quotaAdmitted {
			job.mu.RLock()
			paused := job.quotaPausedLocked()
			job.mu.RUnlock()
			if paused {
				continue
			}
		}
		n++
	}
	return n
}

func (s *CronStore) reserveQuotaSlot(id string) (release func(), ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.items {
		if c.ActiveJobID != id {
			continue
		}
		if !c.quotaAdmitted && s.activeCountLocked() >= s.maxConcurrent {
			c.quotaQueued = true
			return nil, false
		}
		c.quotaQueued, c.quotaAdmitted = false, true
		return func() {
			s.mu.Lock()
			if c.ActiveJobID == id {
				c.quotaAdmitted = false
			}
			s.mu.Unlock()
		}, true
	}
	return nil, true
}

func (s *CronStore) dueLocked(c *Cron, now time.Time) (string, time.Time) {
	if c.RunRequested {
		return "manual", now
	}
	if !c.RetryAt.IsZero() && !now.Before(c.RetryAt) {
		return "retry", c.RetryAt
	}
	if c.NextRunAt.IsZero() || now.Before(c.NextRunAt) {
		return "", time.Time{}
	}
	late := now.Sub(c.NextRunAt)
	if late <= c.Schedule.grace(c.NextRunAt) {
		return "schedule", c.NextRunAt
	}
	if c.Missed == "skip" {
		c.appendRunLocked(CronRun{Trigger: "schedule", ScheduledFor: c.NextRunAt, Status: "skipped", Error: fmt.Sprintf("missed by %s; policy skip", late.Round(time.Second))})
		c.NextRunAt = c.Schedule.nextAfter(now, c.CreatedAt)
		if c.NextRunAt.IsZero() && c.RetryAt.IsZero() {
			c.Done = true
		}
		c.UpdatedAt = now
		s.saveLocked(c)
		return "", time.Time{}
	}
	return "catch_up", c.NextRunAt
}

func (s *CronStore) maybeStartLocked(c *Cron, now time.Time) {
	if !c.Enabled || c.Done {
		return
	}
	trigger, scheduledFor := s.dueLocked(c, now)
	if trigger == "" {
		return
	}
	if c.ActiveJobID != "" {

		if trigger == "schedule" || trigger == "catch_up" {
			c.appendRunLocked(CronRun{Trigger: trigger, ScheduledFor: scheduledFor, Status: "skipped", Error: "previous run " + c.ActiveJobID + " still running"})
			c.NextRunAt = c.Schedule.nextAfter(now, c.CreatedAt)
			c.UpdatedAt = now
			s.saveLocked(c)
		}
		return
	}
	if s.activeCountLocked() >= s.maxConcurrent {
		return
	}
	attempt := 1
	switch trigger {
	case "retry":
		attempt = c.RetryAttempt + 1
		c.RetryAt = time.Time{}
	case "manual":
		c.RunRequested = false
		c.RetryAt, c.RetryAttempt = time.Time{}, 0
	default:
		c.NextRunAt = c.Schedule.nextAfter(now, c.CreatedAt)
		c.RetryAt, c.RetryAttempt = time.Time{}, 0
	}
	run := CronRun{Trigger: trigger, ScheduledFor: scheduledFor, StartedAt: now, Status: "running", Attempt: attempt}
	job, err := cronStartJob(c.spec(run))
	c.RunCount++
	c.LastRunAt = now
	c.UpdatedAt = now
	if err != nil {
		run.Status, run.Error, run.EndedAt = "start_failed", err.Error(), now
		log.Printf("cron %s (%s) failed to start: %v", c.ID, c.Name, err)
		c.appendRunLocked(run)
		s.afterRunLocked(c, c.lastRun(), now)
		return
	}
	job.mu.RLock()
	run.JobID, run.Machine = job.ID, job.Machine
	job.mu.RUnlock()
	c.ActiveJobID = run.JobID
	c.appendRunLocked(run)
	s.saveLocked(c)
	log.Printf("cron %s (%s) started job %s (%s)", c.ID, c.Name, run.JobID, trigger)
}

func (c *Cron) appendRunLocked(run CronRun) {
	c.History = append(c.History, run)
	if len(c.History) > cronHistoryLimit {
		c.History = append([]CronRun(nil), c.History[len(c.History)-cronHistoryLimit:]...)
	}
}

func (c *Cron) lastRun() *CronRun {
	if len(c.History) == 0 {
		return nil
	}
	return &c.History[len(c.History)-1]
}

func (c *Cron) runForJob(jobID string) *CronRun {
	for i := len(c.History) - 1; i >= 0; i-- {
		if c.History[i].JobID == jobID {
			return &c.History[i]
		}
	}
	return nil
}

func (c *Cron) spec(run CronRun) jobSpec {
	targets := make([]string, 0, len(c.Deliver))
	for _, t := range c.Deliver {
		targets = append(targets, t.Type)
	}
	where := "the Supervisor run history only"
	if len(targets) > 0 {
		where = strings.Join(targets, ", ")
	}
	preamble := fmt.Sprintf("[Scheduled run of cron %q (%s), trigger %s, scheduled for %s. Nobody is watching this session: work autonomously, never ask questions. Your final message is the report, delivered to: %s. If there is nothing worth reporting, reply with exactly %s.]",
		c.Name, c.ID, run.Trigger, run.ScheduledFor.Format(time.RFC3339), where, cronSilentMarker)
	return jobSpec{
		Machine:  c.Machine,
		Prompt:   preamble + "\n\n" + c.Prompt,
		RawModel: c.Model,
		Thinking: c.Thinking,
		Fallback: c.Fallback,
		CWD:      c.CWD,
		MaxTime:  c.MaxTime,
		Title:    "cron " + c.Name,
		Yolo:     c.Yolo,

		Steerable:    true,
		Tools:        c.Tools,
		MaxCost:      c.MaxCost,
		Caller:       callerIdentity{Name: c.Caller},
		CallerModels: c.CallerModels,
	}
}

func (s *CronStore) onJobTerminal(jobID string) {
	s.mu.Lock()
	for _, c := range s.items {
		if c.ActiveJobID == jobID {
			s.finalizeLocked(c, s.now())
		}
	}
	s.mu.Unlock()
	s.wake()
}

func (s *CronStore) wake() {
	select {
	case s.kick <- struct{}{}:
	default:
	}
}

func isSilentReport(report string) bool {
	text := strings.TrimSpace(report)
	if text == "" {
		return false
	}
	lines := strings.Split(text, "\n")
	first, last := strings.TrimSpace(lines[0]), strings.TrimSpace(lines[len(lines)-1])
	return text == cronSilentMarker || first == cronSilentMarker || last == cronSilentMarker
}

func (s *CronStore) finalizeLocked(c *Cron, now time.Time) {
	jobID := c.ActiveJobID
	c.ActiveJobID = ""
	c.quotaQueued, c.quotaAdmitted = false, false
	run := c.runForJob(jobID)
	if run == nil {
		c.appendRunLocked(CronRun{JobID: jobID, Trigger: "schedule", Status: "running"})
		run = c.lastRun()
	}
	run.EndedAt = now
	report := ""
	if job := globalStore.get(jobID); job == nil {
		run.Status, run.Error = "error", "job record no longer exists"
	} else {
		job.mu.RLock()
		status, exitCode, termination := job.Status, job.ExitCode, job.TerminationReason
		report, run.SessionID = job.Report, job.SessionID
		if !job.EndTime.IsZero() {
			run.EndedAt = job.EndTime
		}
		job.mu.RUnlock()
		switch status {
		case "done":
			run.Status = "done"
			if isSilentReport(report) {
				run.Status = "silent"
			}
		case "canceled":
			run.Status = "canceled"
		case "running":
			run.Status, run.Error = "error", "job process vanished"
		default:
			run.Status = "error"
			if status == "error" && termination == providerPolicyReason {
				run.TerminationReason = termination
				run.Error = "provider policy refusal: the provider refused the prompt under its usage policy; the run is not retried"
			} else if exitCode == 3 {
				run.Error = "stopped at its max_cost budget (exit 3)"
			} else {
				run.Error = fmt.Sprintf("job ended with status %s (exit %d)", status, exitCode)
			}
		}
	}
	if report != "" {
		dir := filepath.Join(s.reportsDir, c.ID)
		path := filepath.Join(dir, jobID+".md")
		if err := os.MkdirAll(dir, 0755); err == nil && os.WriteFile(path, []byte(report), 0600) == nil {
			run.ReportFile = path
		}
		run.Report = truncateRunes(report, cronReportPreview)
	}
	s.afterRunLocked(c, run, now)
}

func (s *CronStore) afterRunLocked(c *Cron, run *CronRun, now time.Time) {
	c.LastStatus = run.Status
	deliver := false
	switch run.Status {
	case "error", "start_failed":

		if run.Attempt <= c.Retries && run.TerminationReason != providerPolicyReason {
			c.RetryAttempt = run.Attempt
			backoff := cronRetryBase
			for i := 1; i < run.Attempt; i++ {
				backoff *= 4
			}
			if backoff > time.Hour {
				backoff = time.Hour
			}
			c.RetryAt = now.Add(backoff)
		} else {
			c.FailureCount++
			c.RetryAttempt = 0
			deliver = true
		}
	case "done":
		c.FailureCount, c.RetryAttempt = 0, 0
		deliver = true
	default:
		c.RetryAttempt = 0
	}
	if c.Schedule.Kind == "at" && c.NextRunAt.IsZero() && c.RetryAt.IsZero() && !c.RunRequested {
		c.Done = true
	}
	if deliver {
		for _, target := range c.Deliver {
			run.Deliveries = append(run.Deliveries, DeliveryState{Target: target, Status: "pending", NextAttemptAt: now})
		}
	}
	c.UpdatedAt = now
	s.saveLocked(c)
}

type deliveryWork struct {
	cronID  string
	jobID   string
	started time.Time
	index   int
	target  DeliveryTarget
	message cronMessage
}

func (s *CronStore) drainDeliveries() {
	s.mu.Lock()
	if s.delivering {
		s.mu.Unlock()
		return
	}
	now := s.now()
	var work []deliveryWork
	for _, c := range s.items {
		for _, run := range c.History {
			for i, d := range run.Deliveries {
				if d.Status == "pending" && !now.Before(d.NextAttemptAt) {
					work = append(work, deliveryWork{cronID: c.ID, jobID: run.JobID, started: run.StartedAt, index: i, target: d.Target, message: newCronMessage(c, run)})
				}
			}
		}
	}
	if len(work) == 0 {
		s.mu.Unlock()
		return
	}
	s.delivering = true
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.delivering = false
		s.mu.Unlock()
	}()
	for _, w := range work {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		detail, err := deliverCronMessage(ctx, w.target, w.message)
		cancel()
		s.mu.Lock()
		c := s.items[w.cronID]
		var run *CronRun
		if c != nil {
			for i := range c.History {
				if c.History[i].JobID == w.jobID && c.History[i].StartedAt.Equal(w.started) {
					run = &c.History[i]
				}
			}
		}
		if run != nil && w.index < len(run.Deliveries) {
			d := &run.Deliveries[w.index]
			d.Attempts++
			done := s.now()
			if err == nil {
				d.Status, d.DeliveredAt, d.Detail, d.Error = "done", done, detail, ""
			} else {
				d.Error = err.Error()
				if d.Attempts >= cronMaxDeliveryTries {
					d.Status = "failed"
				} else {
					d.NextAttemptAt = done.Add(cronDeliveryBackoff[min(d.Attempts-1, len(cronDeliveryBackoff)-1)])
				}
				log.Printf("cron %s: %s delivery attempt %d failed: %v", w.cronID, w.target.Type, d.Attempts, err)
			}
			s.saveLocked(c)
		}
		s.mu.Unlock()
	}
}

var cronToolName = regexp.MustCompile(`^[A-Za-z0-9_.:-]+$`)

func validateLaunchLimits(tools []string, maxCost string) error {
	for _, tool := range tools {
		if !cronToolName.MatchString(tool) {
			return fmt.Errorf("invalid tool name %q", tool)
		}
	}
	if maxCost != "" {
		v, err := strconv.ParseFloat(maxCost, 64)
		if err != nil || v <= 0 {
			return fmt.Errorf("max_cost must be a positive number of USD, got %q", maxCost)
		}
	}
	return nil
}

func launchLimitArgs(tools []string, maxCost string) []string {
	var args []string
	if len(tools) > 0 {
		args = append(args, "--tools="+strings.Join(tools, ","))
	}
	if maxCost != "" {
		args = append(args, "--max-cost="+maxCost)
	}
	return args
}

func parseDeliveryTargets(raw any) ([]DeliveryTarget, error) {
	if raw == nil {
		return nil, nil
	}
	items, ok := raw.([]any)
	if !ok {
		if text, isText := raw.(string); isText {
			items = []any{text}
		} else {
			return nil, fmt.Errorf("deliver must be an array of targets")
		}
	}
	var out []DeliveryTarget
	for _, item := range items {
		var t DeliveryTarget
		switch v := item.(type) {
		case string:
			kind, value, _ := strings.Cut(strings.TrimSpace(v), ":")
			t.Type = strings.ToLower(kind)
			switch t.Type {
			case "file":
				t.Path = value
			case "webhook":
				t.URL = value
			default:
				t.To = value
			}
		case map[string]any:
			data, _ := json.Marshal(v)
			if err := json.Unmarshal(data, &t); err != nil {
				return nil, fmt.Errorf("invalid delivery target: %v", err)
			}
			t.Type = strings.ToLower(t.Type)
		default:
			return nil, fmt.Errorf("delivery targets are strings or objects")
		}
		deliverer, ok := cronDeliverers[t.Type]
		if !ok {
			return nil, fmt.Errorf("unknown delivery type %q (known: %s)", t.Type, strings.Join(knownDeliveryTypes(), ", "))
		}
		if err := deliverer.validate(&t); err != nil {
			return nil, fmt.Errorf("%s delivery: %w", t.Type, err)
		}
		out = append(out, t)
	}
	return out, nil
}

func stringListArg(args map[string]any, key string) ([]string, bool, error) {
	raw, present := args[key]
	if !present || raw == nil {
		return nil, false, nil
	}
	var out []string
	switch v := raw.(type) {
	case string:
		for _, part := range strings.Split(v, ",") {
			if part = strings.TrimSpace(part); part != "" {
				out = append(out, part)
			}
		}
	case []any:
		for _, item := range v {
			text, ok := item.(string)
			if !ok {
				return nil, true, fmt.Errorf("%s must be strings", key)
			}
			if text = strings.TrimSpace(text); text != "" {
				out = append(out, text)
			}
		}
	default:
		return nil, true, fmt.Errorf("%s must be an array of strings", key)
	}
	return out, true, nil
}

func maxCostArg(args map[string]any) (string, bool) {
	raw, present := args["max_cost"]
	if !present || raw == nil {
		return "", false
	}
	switch v := raw.(type) {
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64), true
	case string:
		return strings.TrimSpace(v), true
	}
	return fmt.Sprint(raw), true
}

func applyCronArgs(c *Cron, args map[string]any, now time.Time, creating bool) error {
	str := func(key string) (string, bool) {
		v, ok := args[key]
		if !ok || v == nil {
			return "", false
		}
		text, _ := v.(string)
		return strings.TrimSpace(text), true
	}
	if v, ok := str("name"); ok && v != "" {
		c.Name = v
	}
	if v, ok := args["prompt"].(string); ok && strings.TrimSpace(v) != "" {
		c.Prompt = v
	}
	if strings.TrimSpace(c.Prompt) == "" {
		return fmt.Errorf("prompt is required")
	}
	tz, tzSet := str("tz")
	if !tzSet {
		tz = c.Schedule.TZ
	}
	if v, ok := str("schedule"); ok && v != "" {
		sched, err := parseCronSchedule(v, tz, now)
		if err != nil {
			return err
		}
		if sched.Kind == "at" && !sched.At.After(now) {
			return fmt.Errorf("schedule time %s is in the past", sched.At.Format(time.RFC3339))
		}
		c.Schedule = sched
		c.Done = false
		c.NextRunAt = sched.nextAfter(now, c.CreatedAt)
	} else if creating {
		return fmt.Errorf("schedule is required (e.g. every 2m, cron 0 9 * * 1-5, at 2026-12-08T09:00:00Z, in 2h)")
	}
	for key, dest := range map[string]*string{"machine": &c.Machine, "model": &c.Model, "thinking": &c.Thinking, "fallback": &c.Fallback, "cwd": &c.CWD, "max_time": &c.MaxTime, "missed": &c.Missed} {
		if v, ok := str(key); ok {
			*dest = v
		}
	}
	if c.MaxTime == "" {
		c.MaxTime = cronDefaultMaxTime
	}
	if _, err := parseMaxTime(c.MaxTime); err != nil {
		return err
	}
	c.Missed = strings.ReplaceAll(strings.ToLower(c.Missed), "-", "_")
	if c.Missed == "" {
		c.Missed = "catch_up"
	}
	if c.Missed != "catch_up" && c.Missed != "skip" {
		return fmt.Errorf("missed must be catch_up or skip")
	}
	if c.Machine != "" {
		if _, err := resolveRemoteMachine(c.Machine); err != nil {
			return err
		}
	}
	if _, ok := args["retries"]; ok {
		c.Retries = getIntArg(args, "retries", cronDefaultRetries)
	} else if creating {
		c.Retries = cronDefaultRetries
	}
	if c.Retries < 0 || c.Retries > cronMaxRetries {
		return fmt.Errorf("retries must be 0..%d", cronMaxRetries)
	}
	if _, ok := args["yolo"]; ok {
		c.Yolo = getBoolArg(args, "yolo", false)
	}
	tools, present, err := stringListArg(args, "tools")
	if err != nil {
		return err
	}
	if present {
		c.Tools = tools
	}
	if v, ok := maxCostArg(args); ok {
		c.MaxCost = v
	}
	if err := validateLaunchLimits(c.Tools, c.MaxCost); err != nil {
		return err
	}
	if raw, ok := args["deliver"]; ok {
		targets, err := parseDeliveryTargets(raw)
		if err != nil {
			return err
		}
		c.Deliver = targets
	}
	return nil
}

func (s *CronStore) findLocked(ref string) *Cron {
	ref = strings.TrimSpace(ref)
	if c := s.items[ref]; c != nil {
		return c
	}
	for _, c := range s.items {
		if strings.EqualFold(c.Name, ref) {
			return c
		}
	}
	return nil
}

func cronSummary(c *Cron) map[string]any {
	out := map[string]any{
		"cron_id": c.ID, "name": c.Name, "schedule": c.Schedule.String(), "enabled": c.Enabled, "done": c.Done,
		"run_count": c.RunCount, "failure_streak": c.FailureCount, "last_status": c.LastStatus,
	}
	if !c.NextRunAt.IsZero() && c.Enabled && !c.Done {
		out["next_run_at"] = c.NextRunAt
	}
	if !c.RetryAt.IsZero() {
		out["retry_at"] = c.RetryAt
	}
	if c.ActiveJobID != "" {
		out["active_job_id"] = c.ActiveJobID
	}
	if !c.LastRunAt.IsZero() {
		out["last_run_at"] = c.LastRunAt
	}
	types := make([]string, 0, len(c.Deliver))
	for _, t := range c.Deliver {
		types = append(types, t.Type)
	}
	out["deliver"] = types
	return out
}

func jsonResult(v any) (*mcp.CallToolResult, error) {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return mcp.NewToolResultError(err.Error()), nil
	}
	return mcp.NewToolResultText(string(data)), nil
}

func handleCron(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	s := globalCrons
	if s == nil {
		return mcp.NewToolResultError("cron store is not initialized"), nil
	}
	args := request.GetArguments()
	action := strings.ToLower(getStringArg(args, "action", "list"))
	callerModels, err := callerModelPolicyArg(args)
	if err != nil {
		return mcp.NewToolResultError(err.Error()), nil
	}
	caller := callerFrom(ctx)
	ref := getStringArg(args, "cron_id", getStringArg(args, "id", ""))
	s.mu.Lock()
	now := s.now()
	switch action {
	case "create":
		c := &Cron{ID: generateCronID(), Enabled: true, CreatedAt: now, UpdatedAt: now}
		if err := applyCronArgs(c, args, now, true); err != nil {
			s.mu.Unlock()
			return mcp.NewToolResultError(err.Error()), nil
		}
		c.Caller, c.CallerModels = caller.Name, callerModels
		if err := preflightLaunch(c.spec(CronRun{})); err != nil {
			s.mu.Unlock()
			return mcp.NewToolResultError(err.Error()), nil
		}
		if c.Name == "" {
			c.Name = extractTitle(c.Prompt)
		}
		if other := s.findLocked(c.Name); other != nil {
			s.mu.Unlock()
			return mcp.NewToolResultError(fmt.Sprintf("a cron named %q already exists (%s)", c.Name, other.ID)), nil
		}
		s.items[c.ID] = c
		s.saveLocked(c)
		s.mu.Unlock()
		return jsonResult(cronSummary(c))
	case "list":
		rows := make([]map[string]any, 0, len(s.items))
		for _, c := range s.items {
			rows = append(rows, cronSummary(c))
		}
		s.mu.Unlock()
		sort.Slice(rows, func(i, j int) bool { return rows[i]["cron_id"].(string) < rows[j]["cron_id"].(string) })
		return jsonResult(map[string]any{"crons": rows, "count": len(rows)})
	}
	c := s.findLocked(ref)
	if c == nil {
		s.mu.Unlock()
		if ref == "" {
			return mcp.NewToolResultError(fmt.Sprintf("%s needs cron_id (id or name from list)", action)), nil
		}
		return mcp.NewToolResultError(fmt.Sprintf("no cron %q", ref)), nil
	}
	switch action {
	case "get", "history":
		limit := getIntArg(args, "limit", 10)
		if limit < 1 || limit > cronHistoryLimit {
			limit = 10
		}
		runs := make([]CronRun, 0, limit)
		for i := len(c.History) - 1; i >= 0 && len(runs) < limit; i-- {
			runs = append(runs, c.History[i])
		}
		out := map[string]any{"cron_id": c.ID, "runs": runs}
		if action == "get" {
			full := *c
			full.History = nil
			out["cron"] = full
		}
		s.mu.Unlock()
		return jsonResult(out)
	case "update":
		updated := *c
		updated.Tools = append([]string(nil), c.Tools...)
		updated.Deliver = append([]DeliveryTarget(nil), c.Deliver...)
		if err := applyCronArgs(&updated, args, now, false); err != nil {
			s.mu.Unlock()
			return mcp.NewToolResultError(err.Error()), nil
		}
		updated.Caller, updated.CallerModels = caller.Name, callerModels
		if err := preflightLaunch(updated.spec(CronRun{})); err != nil {
			s.mu.Unlock()
			return mcp.NewToolResultError(err.Error()), nil
		}
		if other := s.findLocked(updated.Name); other != nil && other.ID != c.ID {
			s.mu.Unlock()
			return mcp.NewToolResultError(fmt.Sprintf("a cron named %q already exists (%s)", updated.Name, other.ID)), nil
		}
		updated.UpdatedAt = now
		*c = updated
	case "pause":
		c.Enabled = false
	case "resume":
		c.Enabled = true

		if !c.NextRunAt.IsZero() && c.NextRunAt.Before(now) {
			c.NextRunAt = c.Schedule.nextAfter(now, c.CreatedAt)
		}
	case "run":
		spec := c.spec(CronRun{})
		spec.Caller, spec.CallerModels = caller, callerModels
		if err := preflightLaunch(spec); err != nil {
			s.mu.Unlock()
			return mcp.NewToolResultError(err.Error()), nil
		}
		c.RunRequested = true
		c.Done = false
	case "delete":
		delete(s.items, c.ID)
		_ = os.Remove(filepath.Join(s.dir, c.ID+".json"))
		_ = os.RemoveAll(filepath.Join(s.reportsDir, c.ID))
		out := map[string]any{"cron_id": c.ID, "deleted": true}
		if c.ActiveJobID != "" {
			out["note"] = fmt.Sprintf("job %s keeps running; cancel it with cancel job_id=%s", c.ActiveJobID, c.ActiveJobID)
		}
		s.mu.Unlock()
		return jsonResult(out)
	default:
		s.mu.Unlock()
		return mcp.NewToolResultError(fmt.Sprintf("unknown action %q: use create, list, get, update, pause, resume, run, delete or history", action)), nil
	}
	c.UpdatedAt = now
	s.saveLocked(c)
	out := cronSummary(c)
	s.mu.Unlock()
	if action == "run" {
		s.wake()
		out["note"] = "run requested; it starts now unless the previous run is still going"
	}
	return jsonResult(out)
}

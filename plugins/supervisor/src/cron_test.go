package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestParseCronScheduleForms(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 7, 30, 0, time.UTC)
	cases := map[string]string{
		"every 2m":                "every 2m",
		"every 1h30m":             "every 1h30m",
		"cron */15 * * * *":       "cron */15 * * * *",
		"@daily":                  "cron @daily",
		"0 9 * * mon-fri":         "cron 0 9 * * mon-fri",
		"in 2h":                   "at 2026-12-07T12:07:30Z",
		"at 2026-12-08T09:00:00Z": "at 2026-12-08T09:00:00Z",
		"at 09:00":                "at 2026-12-08T09:00:00Z",
	}
	for input, want := range cases {
		got, err := parseCronSchedule(input, "UTC", now)
		if err != nil {
			t.Fatalf("%q: %v", input, err)
		}
		if got.String() != want {
			t.Errorf("%q parsed as %q, want %q", input, got.String(), want)
		}
	}
	for _, bad := range []string{"every 30s", "every soon", "cron 61 * * * *", "0 0 * *", "tomorrow", "at 25:00"} {
		if _, err := parseCronSchedule(bad, "UTC", now); err == nil {
			t.Errorf("%q should be rejected", bad)
		}
	}
}

func TestCronExprNext(t *testing.T) {
	at := func(s string) time.Time {
		v, err := time.Parse(time.RFC3339, s)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	cases := []struct{ expr, after, want string }{
		{"*/15 * * * *", "2026-12-07T10:07:00Z", "2026-12-07T10:15:00Z"},
		{"*/15 * * * *", "2026-12-07T10:15:00Z", "2026-12-07T10:30:00Z"},
		{"0 9 * * 1-5", "2026-12-11T10:00:00Z", "2026-12-14T09:00:00Z"},
		{"0 0 13 * 5", "2026-12-07T00:00:00Z", "2026-12-11T00:00:00Z"},
		{"30 4 1 jan *", "2026-12-07T00:00:00Z", "2027-01-01T04:30:00Z"},
		{"0 12 * * 7", "2026-12-07T00:00:00Z", "2026-12-13T12:00:00Z"},
	}
	for _, tc := range cases {
		expr, err := parseCronExpr(tc.expr)
		if err != nil {
			t.Fatalf("%q: %v", tc.expr, err)
		}
		if got := expr.next(at(tc.after)); !got.Equal(at(tc.want)) {
			t.Errorf("%q after %s = %s, want %s", tc.expr, tc.after, got.Format(time.RFC3339), tc.want)
		}
	}
	impossible, _ := parseCronExpr("0 0 30 2 *")
	if got := impossible.next(at("2026-12-07T00:00:00Z")); !got.IsZero() {
		t.Errorf("Feb 30 should never run, got %s", got)
	}
}

func TestIntervalStaysAnchoredAcrossRestarts(t *testing.T) {
	anchor := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	s := CronSchedule{Kind: "every", Every: "2m"}
	if got := s.nextAfter(anchor.Add(5*time.Minute+30*time.Second), anchor); !got.Equal(anchor.Add(6 * time.Minute)) {
		t.Fatalf("next after 10:05:30 = %s, want 10:06", got)
	}
	if g := s.grace(anchor); g != 2*time.Minute {
		t.Fatalf("2m interval grace = %s, want the 2m floor", g)
	}
	daily := CronSchedule{Kind: "cron", Expr: "@daily"}
	if g := daily.grace(anchor); g != 2*time.Hour {
		t.Fatalf("daily grace = %s, want the 2h cap", g)
	}
}

type cronHarness struct {
	t       *testing.T
	dir     string
	now     time.Time
	mu      sync.Mutex
	started []jobSpec
	fail    error
}

func newCronHarness(t *testing.T) *cronHarness {
	t.Helper()
	dir := newTestStores(t)
	h := &cronHarness{t: t, dir: dir, now: time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)}
	h.reload()
	prevStart, prevBase := cronStartJob, cronRetryBase
	cronStartJob = h.start
	cronRetryBase = time.Minute
	t.Cleanup(func() {
		cronStartJob, cronRetryBase = prevStart, prevBase
		globalCrons = nil
	})
	return h
}

func (h *cronHarness) reload() {
	h.t.Helper()
	store, err := newCronStore(h.dir)
	if err != nil {
		h.t.Fatalf("newCronStore: %v", err)
	}
	store.now = func() time.Time { return h.now }
	globalCrons = store
}

func (h *cronHarness) start(spec jobSpec) (*Job, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.fail != nil {
		return nil, h.fail
	}
	h.started = append(h.started, spec)
	job := &Job{ID: fmt.Sprintf("sub_test_%d", len(h.started)), Status: "running", Machine: "local", SessionID: fmt.Sprintf("sess-%d", len(h.started)), StartTime: h.now}
	globalStore.mu.Lock()
	globalStore.jobs[job.ID] = job
	globalStore.mu.Unlock()
	return job, nil
}

func (h *cronHarness) finish(jobID, status, report string) {
	job := globalStore.get(jobID)
	job.mu.Lock()
	job.Status, job.Report, job.EndTime = status, report, h.now
	job.mu.Unlock()
	globalCrons.onJobTerminal(jobID)
	globalCrons.drainDeliveries()
}

func (h *cronHarness) create(args map[string]any) string {
	h.t.Helper()
	args["action"] = "create"
	res, payload := callTool(h.t, handleCron, args)
	if res.IsError {
		h.t.Fatalf("create failed: %v", payload["__error_text"])
	}
	return payload["cron_id"].(string)
}

func (h *cronHarness) cron(id string) Cron {
	globalCrons.mu.Lock()
	defer globalCrons.mu.Unlock()
	return *globalCrons.items[id]
}

func (h *cronHarness) startedCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.started)
}

func TestCronRunsOnScheduleAndDeliversToFile(t *testing.T) {
	h := newCronHarness(t)
	out := filepath.Join(h.dir, "out", "report.md")
	id := h.create(map[string]any{
		"name": "news", "prompt": "Search the news", "schedule": "every 2m",
		"tools": []any{"web_search"}, "max_cost": 0.05, "deliver": []any{"file:" + out},
	})
	h.now = h.now.Add(time.Minute)
	globalCrons.tick()
	if h.startedCount() != 0 {
		t.Fatalf("ran before its first slot")
	}
	h.now = h.now.Add(time.Minute)
	globalCrons.tick()
	if h.startedCount() != 1 {
		t.Fatalf("expected one run at the first slot, got %d", h.startedCount())
	}
	spec := h.started[0]
	if !spec.Steerable || strings.Join(spec.Tools, ",") != "web_search" || spec.MaxCost != "0.05" || !strings.Contains(spec.Prompt, "Search the news") {
		t.Fatalf("run spec lost the cron's limits: %+v", spec)
	}
	c := h.cron(id)
	h.finish(c.ActiveJobID, "done", "Top story: cron works.")
	data, err := os.ReadFile(out)
	if err != nil || !strings.Contains(string(data), "Top story: cron works.") || !strings.Contains(string(data), "sub_test_1") {
		t.Fatalf("file delivery missing report: %q %v", data, err)
	}
	c = h.cron(id)
	run := c.History[len(c.History)-1]
	if run.Status != "done" || run.Deliveries[0].Status != "done" || run.SessionID != "sess-1" {
		t.Fatalf("unexpected run record: %+v", run)
	}
	if report, _ := os.ReadFile(run.ReportFile); string(report) != "Top story: cron works." {
		t.Fatalf("run history lost the report file: %q", report)
	}
	if !c.NextRunAt.Equal(time.Date(2026, 12, 7, 10, 4, 0, 0, time.UTC)) {
		t.Fatalf("next run = %s, want 10:04", c.NextRunAt)
	}
}

func TestCronSurvivesRestartAndCatchesUpOnce(t *testing.T) {
	h := newCronHarness(t)
	id := h.create(map[string]any{"name": "digest", "prompt": "p", "schedule": "every 2m"})
	h.now = h.now.Add(2 * time.Minute)
	globalCrons.tick()
	jobID := h.cron(id).ActiveJobID

	job := globalStore.get(jobID)
	job.mu.Lock()
	job.Status, job.Report = "done", "first"
	job.mu.Unlock()
	h.now = h.now.Add(30 * time.Minute)
	h.reload()
	globalCrons.tick()
	c := h.cron(id)
	if c.History[0].Status != "done" || c.History[0].Report != "first" {
		t.Fatalf("restart lost the finished run: %+v", c.History[0])
	}
	if h.startedCount() != 2 || c.History[1].Trigger != "catch_up" {
		t.Fatalf("expected exactly one catch-up run after downtime, got %d runs %+v", h.startedCount(), c.History)
	}
	if !c.NextRunAt.After(h.now) {
		t.Fatalf("missed occurrences were not fast-forwarded: next %s now %s", c.NextRunAt, h.now)
	}
}

func TestCronSkipPolicyRecordsMissedRun(t *testing.T) {
	h := newCronHarness(t)
	id := h.create(map[string]any{"name": "skipper", "prompt": "p", "schedule": "every 2m", "missed": "skip"})
	h.now = h.now.Add(20 * time.Minute)
	globalCrons.tick()
	c := h.cron(id)
	if h.startedCount() != 0 || len(c.History) != 1 || c.History[0].Status != "skipped" {
		t.Fatalf("skip policy should record and not run: %d runs %+v", h.startedCount(), c.History)
	}
	h.now = c.NextRunAt
	globalCrons.tick()
	if h.startedCount() != 1 {
		t.Fatalf("the next on-time slot should run")
	}
}

func TestCronQuotaPauseYieldsSlotWithoutOverlapping(t *testing.T) {
	h := newCronHarness(t)
	globalCrons.maxConcurrent = 1
	first := h.create(map[string]any{"name": "first", "prompt": "one", "schedule": "every 2m"})
	h.now = h.now.Add(2 * time.Minute)
	globalCrons.tick()
	job := globalStore.get(h.cron(first).ActiveJobID)
	job.mu.Lock()
	job.Steerable = true
	paused := job.pauseForQuotaLocked(h.now.Add(time.Minute), "rate limit", h.now)
	job.mu.Unlock()
	if !paused {
		t.Fatal("expected a pending quota recovery")
	}
	second := h.create(map[string]any{"name": "second", "prompt": "two", "schedule": "every 2m"})
	h.now = h.now.Add(2 * time.Minute)
	globalCrons.tick()
	if h.startedCount() != 2 || h.cron(first).ActiveJobID != job.ID || h.cron(second).ActiveJobID == "" {
		t.Fatal("paused run should yield its slot to the other cron without starting a second copy")
	}
	if _, ok := globalCrons.reserveQuotaSlot(job.ID); ok {
		t.Fatal("recovery exceeded the concurrent run limit")
	}
	h.finish(h.cron(second).ActiveJobID, "done", "")
	release, ok := globalCrons.reserveQuotaSlot(job.ID)
	if !ok || release == nil {
		t.Fatal("recovery could not reclaim the available slot")
	}
	defer release()
	if n := globalCrons.activeCountLocked(); n != 1 {
		t.Fatalf("admitted quota continuation occupied %d slots", n)
	}
}

func TestCronNeverOverlapsAndRetriesWithBackoff(t *testing.T) {
	h := newCronHarness(t)
	out := filepath.Join(h.dir, "fail.md")
	id := h.create(map[string]any{"name": "flaky", "prompt": "p", "schedule": "every 2m", "retries": 1, "deliver": []any{"file:" + out}})
	h.now = h.now.Add(2 * time.Minute)
	globalCrons.tick()
	first := h.cron(id).ActiveJobID
	h.now = h.now.Add(2 * time.Minute)
	globalCrons.tick()
	if h.startedCount() != 1 || h.cron(id).History[1].Status != "skipped" {
		t.Fatalf("a slot due while the run is going must be skipped, not overlapped")
	}
	h.finish(first, "error", "")
	c := h.cron(id)
	if c.RetryAt.IsZero() || !c.RetryAt.Equal(h.now.Add(time.Minute)) {
		t.Fatalf("first failure should retry after 1m, got %s", c.RetryAt)
	}
	if _, err := os.Stat(out); err == nil {
		t.Fatalf("a failure with retries left must not be delivered")
	}
	h.now = h.now.Add(time.Minute)
	globalCrons.tick()
	c = h.cron(id)
	if last := c.History[len(c.History)-1]; last.Trigger != "retry" || last.Attempt != 2 {
		t.Fatalf("expected retry attempt 2, got %+v", last)
	}
	h.finish(c.ActiveJobID, "error", "still broken")
	c = h.cron(id)
	if c.FailureCount != 1 || !c.RetryAt.IsZero() {
		t.Fatalf("retries exhausted: want failure streak 1 and no retry, got %d %s", c.FailureCount, c.RetryAt)
	}
	if data, _ := os.ReadFile(out); !strings.Contains(string(data), "still broken") {
		t.Fatalf("final failure should be delivered, got %q", data)
	}
}

func TestCronSilentReportIsNotDelivered(t *testing.T) {
	h := newCronHarness(t)
	out := filepath.Join(h.dir, "silent.md")
	id := h.create(map[string]any{"name": "quiet", "prompt": "p", "schedule": "every 2m", "deliver": []any{"file:" + out}})
	if res, _ := callTool(t, handleCron, map[string]any{"action": "run", "cron_id": "quiet"}); res.IsError {
		t.Fatalf("run now failed")
	}
	globalCrons.tick()
	h.finish(h.cron(id).ActiveJobID, "done", "Nothing new.\n[SILENT]")
	if _, err := os.Stat(out); err == nil {
		t.Fatalf("silent run was delivered")
	}
	if h.cron(id).LastStatus != "silent" {
		t.Fatalf("want last status silent, got %s", h.cron(id).LastStatus)
	}
}

func TestCronDeliveryRetriesUntilWebhookRecovers(t *testing.T) {
	h := newCronHarness(t)
	var mu sync.Mutex
	calls, healthy := 0, false
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		calls++
		if r.Header.Get("Authorization") != "Bearer s3cret" || !healthy {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		_ = json.NewDecoder(r.Body).Decode(&got)
	}))
	defer srv.Close()
	t.Setenv("CRON_TEST_TOKEN", "s3cret")
	id := h.create(map[string]any{"name": "hook", "prompt": "p", "schedule": "every 2m", "deliver": []any{map[string]any{"type": "webhook", "url": srv.URL, "headers": map[string]any{"Authorization": "Bearer ${CRON_TEST_TOKEN}"}}}})
	h.now = h.now.Add(2 * time.Minute)
	globalCrons.tick()
	h.finish(h.cron(id).ActiveJobID, "done", "hello")
	d := h.cron(id).History[0].Deliveries[0]
	if d.Status != "pending" || d.Attempts != 1 {
		t.Fatalf("failed delivery should stay pending for a retry: %+v", d)
	}
	mu.Lock()
	healthy = true
	mu.Unlock()
	h.now = h.now.Add(10 * time.Second)
	globalCrons.drainDeliveries()
	if calls != 1 {
		t.Fatalf("retried before its backoff: %d calls", calls)
	}
	h.now = h.now.Add(30 * time.Second)
	h.reload()
	globalCrons.drainDeliveries()
	d = h.cron(id).History[0].Deliveries[0]
	if d.Status != "done" || got["report"] != "hello" || got["event"] != "cron.run" {
		t.Fatalf("delivery should succeed after restart and backoff: %+v %v", d, got)
	}
}

func TestCronPauseResumeAndDelete(t *testing.T) {
	h := newCronHarness(t)
	id := h.create(map[string]any{"name": "pausable", "prompt": "p", "schedule": "every 2m"})
	callTool(t, handleCron, map[string]any{"action": "pause", "cron_id": id})
	h.now = h.now.Add(10 * time.Minute)
	globalCrons.tick()
	if h.startedCount() != 0 {
		t.Fatalf("paused cron ran")
	}
	callTool(t, handleCron, map[string]any{"action": "resume", "cron_id": "pausable"})
	globalCrons.tick()
	if h.startedCount() != 0 || !h.cron(id).NextRunAt.After(h.now) {
		t.Fatalf("resume must not replay occurrences missed while paused")
	}
	callTool(t, handleCron, map[string]any{"action": "delete", "cron_id": id})
	if _, err := os.Stat(filepath.Join(h.dir, "crons", id+".json")); !os.IsNotExist(err) {
		t.Fatalf("delete left the cron file: %v", err)
	}
	h.reload()
	if len(globalCrons.items) != 0 {
		t.Fatalf("deleted cron came back after restart")
	}
}

func TestCronRejectsInvalidInput(t *testing.T) {
	newCronHarness(t)
	for _, args := range []map[string]any{
		{"prompt": "p"},
		{"prompt": "p", "schedule": "every 2m", "deliver": []any{"pager:me"}},
		{"prompt": "p", "schedule": "every 2m", "deliver": []any{"file:relative/path"}},
		{"prompt": "p", "schedule": "every 2m", "max_cost": "free"},
		{"prompt": "p", "schedule": "every 2m", "tools": []any{"bash; rm"}},
		{"prompt": "p", "schedule": "at 2020-01-01T00:00:00Z"},
		{"prompt": "p", "schedule": "every 2m", "missed": "sometimes"},
	} {
		args["action"] = "create"
		if res, _ := callTool(t, handleCron, args); !res.IsError {
			t.Errorf("create accepted %v", args)
		}
	}
}

func TestLaunchLimitArgsReachOmp(t *testing.T) {
	got := strings.Join(launchLimitArgs([]string{"read", "web_search"}, "0.25"), " ")
	if got != "--tools=read,web_search --max-cost=0.25" {
		t.Fatalf("launch limit args = %q", got)
	}
}

func fakeMCPServer(t *testing.T, tools []string, calls *[]map[string]any) *httptest.Server {
	t.Helper()
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var msg map[string]any
		_ = json.NewDecoder(r.Body).Decode(&msg)
		id, hasID := msg["id"]
		if !hasID {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		var result any
		switch msg["method"] {
		case "initialize":
			w.Header().Set("Mcp-Session-Id", "sess-1")
			result = map[string]any{"protocolVersion": "2025-03-26", "capabilities": map[string]any{"tools": map[string]any{}}}
		case "tools/list":
			if r.Header.Get("Mcp-Session-Id") != "sess-1" {
				http.Error(w, "missing session", http.StatusBadRequest)
				return
			}
			list := []any{}
			for _, name := range tools {
				list = append(list, map[string]any{"name": name})
			}
			result = map[string]any{"tools": list}
		case "tools/call":
			mu.Lock()
			*calls = append(*calls, msg["params"].(map[string]any))
			mu.Unlock()
			result = map[string]any{"content": []any{map[string]any{"type": "text", "text": `{"sent": true}`}}}
		}
		data, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "event: message\ndata: %s\n\n", data)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestEmailDeliveryUsesSendEmailOrCodeMode(t *testing.T) {
	msg := cronMessage{CronID: "crn_1", CronName: "digest", Status: "done", JobID: "sub_1", Report: "Top story"}

	var direct []map[string]any
	srv := fakeMCPServer(t, []string{"list_mailboxes", "send_email"}, &direct)
	target := DeliveryTarget{Type: "email", To: "a@example.com, b@example.com", URL: srv.URL}
	if err := (emailDeliverer{}).validate(&target); err != nil {
		t.Fatal(err)
	}
	if _, err := deliverCronMessage(context.Background(), target, msg); err != nil {
		t.Fatalf("direct send_email: %v", err)
	}
	args := direct[0]["arguments"].(map[string]any)
	if direct[0]["name"] != "send_email" || fmt.Sprint(args["to"]) != "[a@example.com b@example.com]" || args["subject"] != "Cron digest: report" || !strings.Contains(args["body"].(string), "Top story") {
		t.Fatalf("unexpected send_email call: %v", direct[0])
	}

	var gateway []map[string]any
	srv = fakeMCPServer(t, []string{"listToolFiles", "executeToolCode"}, &gateway)
	t.Setenv("SUPERVISOR_EMAIL_MCP_URL", srv.URL)
	t.Setenv("SUPERVISOR_EMAIL_MCP_HEADERS", `{"Authorization": "Bearer x"}`)
	target = DeliveryTarget{Type: "email", To: "a@example.com"}
	if err := (emailDeliverer{}).validate(&target); err != nil {
		t.Fatal(err)
	}
	if _, err := deliverCronMessage(context.Background(), target, msg); err != nil {
		t.Fatalf("code-mode send_email: %v", err)
	}
	code := gateway[0]["arguments"].(map[string]any)["code"].(string)
	if gateway[0]["name"] != "executeToolCode" || !strings.Contains(code, "email.send_email(**args)") || !strings.Contains(code, `a@example.com`) {
		t.Fatalf("unexpected code-mode call: %v", gateway[0])
	}

	var none []map[string]any
	srv = fakeMCPServer(t, []string{"read_inbox"}, &none)
	if _, err := deliverCronMessage(context.Background(), DeliveryTarget{Type: "email", To: "a@example.com", URL: srv.URL}, msg); err == nil {
		t.Fatalf("a server without send_email or executeToolCode must fail the delivery")
	}
}

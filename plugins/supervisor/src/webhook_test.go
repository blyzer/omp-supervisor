package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func configureCompletionPeers(t *testing.T) {
	t.Helper()
	t.Setenv("SUPERVISOR_COMPLETION_WEBHOOKS", `[{"id":"grok-chief-of-staff","name":"Chief of Staff","url":"http://127.0.0.1/chief","key":"test-chief"},{"id":"grok-coding","name":"Coding","url":"http://127.0.0.1/coding","key":"test-coding"}]`)
	t.Setenv("SUPERVISOR_CALLBACK_WEBHOOKS", `[{"id":"fabric-steps","name":"Fabric steps","url":"http://127.0.0.1/fabric","key":"test-fabric"}]`)
}

// stubCompletionSends replaces the network send and the outbox clock.
func stubCompletionSends(t *testing.T, send func(ctx context.Context, job *Job, target string, attempt int) (string, string, error)) *time.Time {
	t.Helper()
	prevSend, prevNow := sendCompletion, globalCompletionOutbox.now
	clock := time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)
	sendCompletion = send
	globalCompletionOutbox.now = func() time.Time { return clock }
	t.Cleanup(func() { sendCompletion, globalCompletionOutbox.now = prevSend, prevNow })
	return &clock
}

func notifyingJob(id, status, target string) *Job {
	return &Job{ID: id, Status: status, NotifyOnCompletion: true, ParentAgentID: target, CompletionNotify: newCompletionNotification(true, target)}
}

func TestCompletionOptInRequiresRoutableOrigin(t *testing.T) {
	configureCompletionPeers(t)
	prevAgents := globalAgents
	globalAgents = nil
	t.Cleanup(func() { globalAgents = prevAgents })
	for _, owner := range []string{"", "unregistered", "coding", "cos", "Chief of Staff", "Fabric steps"} {
		if err := validateCompletionNotification(true, owner, callerIdentity{}); err == nil {
			t.Errorf("opt-in accepted unroutable owner %q", owner)
		}
	}
	if err := validateCompletionNotification(false, "native-parent", callerIdentity{}); err != nil {
		t.Fatalf("ordinary native job rejected: %v", err)
	}
	for _, owner := range []string{"grok-coding", "fabric-steps"} {
		if err := validateCompletionNotification(true, owner, callerIdentity{}); err != nil {
			t.Fatalf("configured owner %s rejected: %v", owner, err)
		}
	}
}

func TestCallbackWebhooksStaySeparateFromGrokPeers(t *testing.T) {
	for _, raw := range []string{
		`[{"id":"Fabric_Steps","url":"http://127.0.0.1/x","key":"k"}]`,
		`[{"id":"grok-steps","url":"http://127.0.0.1/x","key":"k"}]`,
		`[{"id":"fabric-steps","url":"http://127.0.0.1/x","key":""}]`,
	} {
		t.Setenv("SUPERVISOR_CALLBACK_WEBHOOKS", raw)
		if targets, err := loadCallbackWebhookTargets(); err == nil || targets != nil {
			t.Errorf("invalid callback config accepted: %s", raw)
		}
	}
	configureCompletionPeers(t)
	views, err := listGrokPeerViews()
	if err != nil {
		t.Fatal(err)
	}
	if len(views) != 2 {
		t.Fatalf("grok peers = %v, want only the two grok-* entries", views)
	}
	if peer, _ := resolveGrokPeer("fabric-steps"); peer != nil {
		t.Fatal("a callback webhook resolved as a Grok chat peer")
	}
	if target, err := resolveCompletionWebhook("fabric-steps"); err != nil || target == nil || target.URL != "http://127.0.0.1/fabric" {
		t.Fatalf("callback webhook = %#v, %v", target, err)
	}
}

func TestCompletionRouteToLiveAgentNeedsExactIDAndPromptOp(t *testing.T) {
	srv := newTestStack(t)
	id, _ := registerTestAgent(t, srv, map[string]any{"machine": "mac", "name": "mac:fabric", "session_id": "sess-fabric"})
	if route, _, err := resolveCompletionRoute(id); err != nil || route != completionRouteAgent {
		t.Fatalf("route for exact agent id = %q, %v", route, err)
	}
	for _, alias := range []string{"mac:fabric", id[:len(id)-2]} {
		if route, _, _ := resolveCompletionRoute(alias); route != "" {
			t.Fatalf("alias %q routed to %s; only exact ids may", alias, route)
		}
	}
	if err := validateCompletionNotification(true, id, callerIdentity{}); err != nil {
		t.Fatalf("agent route rejected without a policy: %v", err)
	}
}

func TestCompletionOutboxWaitsForTerminalStatusAndDeliversOnce(t *testing.T) {
	newTestStores(t)
	var sends atomic.Int32
	stubCompletionSends(t, func(_ context.Context, _ *Job, target string, _ int) (string, string, error) {
		sends.Add(1)
		return completionRouteWebhook, "HTTP 204", nil
	})
	job := notifyingJob("sub_notify_once", "running", "grok-coding")
	globalStore.add(job)

	globalCompletionOutbox.drain()
	if got := sends.Load(); got != 0 {
		t.Fatalf("running job sent %d completions", got)
	}

	job.mu.Lock()
	job.Status = "canceled"
	job.mu.Unlock()
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			notifyCompletionWebhooks(job)
			globalCompletionOutbox.drain()
		}()
	}
	wg.Wait()
	globalCompletionOutbox.drain()
	if got := sends.Load(); got != 1 {
		t.Fatalf("concurrent finalizers sent %d completions, want exactly one", got)
	}
	job.mu.RLock()
	n := *job.CompletionNotify
	job.mu.RUnlock()
	if n.Status != completionDelivered || n.Attempts != 1 || n.Route != completionRouteWebhook {
		t.Fatalf("notification after delivery = %+v", n)
	}
}

func TestCompletionOutboxRetriesWithBackoffThenFails(t *testing.T) {
	newTestStores(t)
	clock := stubCompletionSends(t, func(context.Context, *Job, string, int) (string, string, error) {
		return "", "", errors.New("connection refused")
	})
	job := notifyingJob("sub_notify_retry", "error", "fabric-steps")
	globalStore.add(job)

	for attempt := 1; attempt <= completionMaxAttempts; attempt++ {
		globalCompletionOutbox.drain()
		globalCompletionOutbox.drain() // not due again before its backoff
		job.mu.RLock()
		n := *job.CompletionNotify
		job.mu.RUnlock()
		if n.Attempts != attempt {
			t.Fatalf("after pass %d attempts = %d", attempt, n.Attempts)
		}
		if attempt < completionMaxAttempts {
			want := completionBackoff[min(attempt-1, len(completionBackoff)-1)]
			if n.Status != completionPending || !n.NextAttemptAt.Equal(clock.Add(want)) {
				t.Fatalf("attempt %d: %+v, want pending until +%s", attempt, n, want)
			}
			*clock = n.NextAttemptAt
		} else if n.Status != completionFailed || n.Error != "connection refused" {
			t.Fatalf("final notification = %+v, want failed", n)
		}
	}
}

func TestCompletionOutboxResumesAfterRestart(t *testing.T) {
	dir := newTestStores(t)
	var sends atomic.Int32
	clock := stubCompletionSends(t, func(context.Context, *Job, string, int) (string, string, error) {
		if sends.Add(1) == 1 {
			return "", "", errors.New("receiver down")
		}
		return completionRouteWebhook, "HTTP 200", nil
	})
	globalStore.add(notifyingJob("sub_notify_restart", "done", "fabric-steps"))
	globalCompletionOutbox.drain()

	reloaded, err := newJobStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	globalStore = reloaded
	if due := reloaded.dueCompletions(*clock); len(due) != 0 {
		t.Fatalf("a completion ran again before its backoff: %v", due)
	}
	*clock = clock.Add(time.Hour)
	due := reloaded.dueCompletions(*clock)
	if len(due) != 1 || due[0].ID != "sub_notify_restart" {
		t.Fatalf("restart lost the pending completion: %v", due)
	}
	globalCompletionOutbox.drain()
	if got := sends.Load(); got != 2 {
		t.Fatalf("sends = %d, want the retry after restart", got)
	}
}

func TestCompletionMigrationSkipsLegacyFinishedJobsAndArmsRecoveredOnes(t *testing.T) {
	finished := &Job{ID: "sub_legacy_done", Status: "done", NotifyOnCompletion: true, ParentAgentID: "grok-coding"}
	finished.migrateCompletionNotification()
	if finished.CompletionNotify == nil || finished.CompletionNotify.Status != completionSkipped {
		t.Fatalf("legacy finished job = %+v, want skipped (it may already have been notified)", finished.CompletionNotify)
	}
	running := &Job{ID: "sub_legacy_running", Status: "running", NotifyOnCompletion: true, ParentAgentID: "grok-coding"}
	running.migrateCompletionNotification()
	if running.CompletionNotify == nil || running.CompletionNotify.Status != completionWaiting {
		t.Fatalf("legacy running job = %+v, want waiting", running.CompletionNotify)
	}
	plain := &Job{ID: "sub_plain", Status: "done"}
	plain.migrateCompletionNotification()
	if plain.CompletionNotify != nil {
		t.Fatal("a job without opt-in gained a notification")
	}
}

func TestCompletionReopenRearmsNotification(t *testing.T) {
	job := notifyingJob("sub_reopen", "done", "grok-coding")
	job.CompletionNotify.Status, job.CompletionNotify.Attempts = completionDelivered, 1
	job.mu.Lock()
	job.resetCompletionNotificationLocked()
	job.mu.Unlock()
	if n := job.CompletionNotify; n.Status != completionWaiting || n.Attempts != 0 || n.Target != "grok-coding" {
		t.Fatalf("reopened notification = %+v", n)
	}
}

func TestCompletionWebhookPostCarriesEventIDAndKey(t *testing.T) {
	var got map[string]any
	var auth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth = r.Header.Get("Authorization")
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	t.Setenv("SUPERVISOR_CALLBACK_WEBHOOKS", `[{"id":"fabric-steps","url":"`+srv.URL+`","key":"secret-key"}]`)
	job := &Job{ID: "sub_post", Status: "done", Title: "step", Report: "ok"}
	route, detail, err := sendCompletion(context.Background(), job, "fabric-steps", 3)
	if err != nil || route != completionRouteWebhook || detail != "HTTP 204" {
		t.Fatalf("send = %q %q %v", route, detail, err)
	}
	if auth != "Bearer secret-key" || got["event_id"] != "sub_post:completion" || got["delivery_attempt"] != float64(3) || got["event"] != "job.terminal" {
		t.Fatalf("webhook request auth=%q body=%v", auth, got)
	}
}

func TestCompletionToAgentQueuesWithoutAborting(t *testing.T) {
	srv := newTestStack(t)
	for _, tc := range []struct {
		name         string
		capabilities []string
		wantMode     string
	}{
		{name: "aside bridge", capabilities: []string{"aside"}, wantMode: "aside"},
		{name: "older bridge", wantMode: "follow_up"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := map[string]any{"machine": "mac", "name": "mac:" + tc.wantMode, "session_id": "sess-" + tc.wantMode}
			if tc.capabilities != nil {
				body["capabilities"] = tc.capabilities
			}
			id, token := registerTestAgent(t, srv, body)
			job := &Job{ID: "sub_agent_notice", Status: "done", Title: "step", Report: "all green"}
			route, _, err := sendCompletion(context.Background(), job, id, 1)
			if err != nil || route != completionRouteAgent {
				t.Fatalf("send = %q %v", route, err)
			}
			code, inbox := doJSON(t, http.MethodGet, srv.URL+"/api/agents/"+id+"/inbox?wait=0", token, nil)
			if code != http.StatusOK {
				t.Fatalf("inbox returned %d: %v", code, inbox)
			}
			items, _ := inbox["deliveries"].([]any)
			if len(items) != 1 {
				t.Fatalf("agent received %d deliveries: %v", len(items), inbox)
			}
			first, _ := items[0].(map[string]any)
			text, _ := first["text"].(string)
			if first["mode"] != tc.wantMode || !strings.Contains(text, "sub_agent_notice finished with status done") || !strings.Contains(text, "all green") {
				t.Fatalf("unexpected delivery: %v", first)
			}
		})
	}
}

func TestCompletionPayloadPreservesObservedTitleAndTimingOnly(t *testing.T) {
	job := &Job{ID: "sub_notice", Status: "done", Title: "Launch name", Report: "Result"}
	payload := buildCompletionPayload(job)
	for _, absent := range []string{"session_title", "start_time", "end_time"} {
		if _, exists := payload[absent]; exists {
			t.Fatalf("completion invented %s: %v", absent, payload)
		}
	}
	start := time.Date(2026, 10, 17, 8, 0, 0, 0, time.UTC)
	end := start.Add(3 * time.Minute)
	job.SessionTitle, job.StartTime, job.EndTime = "Observed title", start, end
	payload = buildCompletionPayload(job)
	if payload["title"] != "Launch name" || payload["session_title"] != "Observed title" || payload["start_time"] != start || payload["end_time"] != end {
		t.Fatalf("completion lost independent title or execution observations: %v", payload)
	}
}

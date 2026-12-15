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

func stubCompletionSends(t *testing.T, send func(ctx context.Context, job *Job, a completionAttempt) (string, string, error)) *time.Time {
	t.Helper()
	prevSend, prevNow := sendCompletion, globalCompletionOutbox.now
	clock := time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)
	sendCompletion = send
	globalCompletionOutbox.now = func() time.Time { return clock }
	t.Cleanup(func() { sendCompletion, globalCompletionOutbox.now = prevSend, prevNow })
	return &clock
}

func withoutAgents(t *testing.T) {
	t.Helper()
	prev := globalAgents
	globalAgents = nil
	t.Cleanup(func() { globalAgents = prev })
}

func notifyingJob(id, status, target string) *Job {
	return &Job{ID: id, Status: status, NotifyOnCompletion: true, ParentAgentID: "native-parent", CompletionNotify: newCompletionNotification(true, target)}
}

func notification(job *Job) completionNotification {
	job.mu.RLock()
	defer job.mu.RUnlock()
	return *job.CompletionNotify
}

func TestCompletionOptInRequiresRoutableTarget(t *testing.T) {
	configureCompletionPeers(t)
	withoutAgents(t)
	for _, target := range []string{"", "unregistered", "coding", "cos", "Chief of Staff", "Fabric steps", "grok-unknown"} {
		if err := validateCompletionNotification(true, target, callerIdentity{}); err == nil {
			t.Errorf("opt-in accepted unroutable target %q", target)
		}
	}
	if err := validateCompletionNotification(false, "native-parent", callerIdentity{}); err != nil {
		t.Fatalf("ordinary native job rejected: %v", err)
	}
	for _, target := range []string{"grok-coding", "fabric-steps"} {
		if err := validateCompletionNotification(true, target, callerIdentity{}); err != nil {
			t.Fatalf("configured target %s rejected: %v", target, err)
		}
	}
	if _, _, err := completionArgs(map[string]any{"completion_target": "grok-coding"}); err == nil {
		t.Fatal("completion_target without notify_on_completion was accepted")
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

func TestCompletionAgentTargetNeedsExactIDAndPromptOp(t *testing.T) {
	srv := newTestStack(t)
	id, _ := registerTestAgent(t, srv, map[string]any{"machine": "mac", "name": "mac:fabric", "session_id": "sess-fabric"})
	for _, ref := range []string{id, "sess-fabric"} {
		if err := validateCompletionNotification(true, ref, callerIdentity{}); err != nil {
			t.Fatalf("exact agent ref %q rejected without a policy: %v", ref, err)
		}
	}
	for _, alias := range []string{"mac:fabric", id[:len(id)-2]} {
		if err := validateCompletionNotification(true, alias, callerIdentity{}); err == nil {
			t.Fatalf("alias %q accepted; only exact ids may", alias)
		}
	}
	writePolicy(t, `{"callers":{"ro":{"token_sha256":["{{ro}}"],"ops":["spawn"]},"ops":{"token_sha256":["{{ops}}"],"ops":["spawn","prompt"]}}}`)
	if err := validateCompletionNotification(true, id, callerIdentity{Name: "ro"}); err == nil || !strings.Contains(err.Error(), "prompt op") {
		t.Fatalf("caller without the prompt op may notify an agent: %v", err)
	}
	if err := validateCompletionNotification(true, id, callerIdentity{Name: "ops"}); err != nil {
		t.Fatalf("caller with the prompt op rejected: %v", err)
	}
	if err := validateCompletionNotification(true, id, callerIdentity{Name: "gone", Removed: true}); err == nil {
		t.Fatal("a caller the policy no longer configures may notify an agent")
	}
}

func TestCompletionTargetLeavesParentLinkageAlone(t *testing.T) {
	dir := newTestStores(t)
	fakeOmp(t, dir, "0")
	configureCompletionPeers(t)
	withoutAgents(t)
	cases := []struct {
		name string
		args map[string]any
		want string
	}{
		{name: "explicit target", args: map[string]any{"completion_target": "grok-coding", "parent_agent_id": "native-parent"}, want: "grok-coding"},
		{name: "fork-compatible target", args: map[string]any{"parent_agent_id": "fabric-steps"}, want: "fabric-steps"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args := map[string]any{"prompt": "step", "cwd": dir, "notify_on_completion": true}
			for k, v := range tc.args {
				args[k] = v
			}
			res, receipt := callTool(t, handleRun, args)
			if res.IsError {
				t.Fatalf("run failed: %v", receipt)
			}
			jobID := receipt["job_id"].(string)
			waitForJobSettled(t, jobID)
			job := globalStore.get(jobID)
			job.mu.RLock()
			parent, target := job.ParentAgentID, job.CompletionNotify.Target
			job.mu.RUnlock()
			if parent != tc.args["parent_agent_id"] || target != tc.want {
				t.Fatalf("parent_agent_id = %q, target = %q; want linkage %v and target %s", parent, target, tc.args["parent_agent_id"], tc.want)
			}
		})
	}
}

func TestCompletionOutboxWaitsForFinalizerAndDeliversOnce(t *testing.T) {
	newTestStores(t)
	var sends atomic.Int32
	stubCompletionSends(t, func(context.Context, *Job, completionAttempt) (string, string, error) {
		sends.Add(1)
		return completionRouteWebhook, "HTTP 204", nil
	})
	job := notifyingJob("sub_notify_once", "running", "grok-coding")
	globalStore.add(job)
	globalCompletionOutbox.drain()

	job.mu.Lock()
	job.Status = "canceled"
	job.mu.Unlock()
	globalCompletionOutbox.drain()
	if got := sends.Load(); got != 0 {
		t.Fatalf("an unfinalized job sent %d completions", got)
	}

	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			armCompletionNotification(job)
			globalCompletionOutbox.drain()
		}()
	}
	wg.Wait()
	globalCompletionOutbox.drain()
	if got := sends.Load(); got != 1 {
		t.Fatalf("concurrent finalizers sent %d completions, want exactly one", got)
	}
	if n := notification(job); n.Status != completionDelivered || n.Attempts != 1 || n.Route != completionRouteWebhook {
		t.Fatalf("notification after delivery = %+v", n)
	}
}

func TestCompletionOutboxRetriesWithBackoffThenFails(t *testing.T) {
	newTestStores(t)
	clock := stubCompletionSends(t, func(context.Context, *Job, completionAttempt) (string, string, error) {
		return "", "", errors.New("connection refused")
	})
	job := notifyingJob("sub_notify_retry", "error", "fabric-steps")
	globalStore.add(job)
	armCompletionNotification(job)

	for attempt := 1; attempt <= completionMaxAttempts; attempt++ {
		globalCompletionOutbox.drain()
		globalCompletionOutbox.drain()
		n := notification(job)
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

func TestCompletionToAgentStopsWhenPolicyNoLongerAllowsIt(t *testing.T) {
	srv := newTestStack(t)
	id, _ := registerTestAgent(t, srv, map[string]any{"machine": "mac", "name": "mac:parent", "session_id": "sess-parent"})
	writePolicy(t, `{"callers":{"ro":{"token_sha256":["{{ro}}"],"ops":["spawn"]}}}`)
	stubCompletionSends(t, sendCompletion)
	job := notifyingJob("sub_notify_revoked", "done", id)
	job.Caller = "ro"
	globalStore.add(job)
	armCompletionNotification(job)
	globalCompletionOutbox.drain()
	if n := notification(job); n.Status != completionFailed || n.Attempts != 1 || !strings.Contains(n.Error, "prompt op") {
		t.Fatalf("revoked notification = %+v, want failed without retries", n)
	}
	if ag := globalAgents.get(id); len(ag.Queue) != 0 {
		t.Fatalf("revoked caller still prompted the agent: %v", ag.Queue)
	}
}

func TestCompletionOutboxSurvivesRestart(t *testing.T) {
	dir := newTestStores(t)
	var sends atomic.Int32
	clock := stubCompletionSends(t, func(context.Context, *Job, completionAttempt) (string, string, error) {
		if sends.Add(1) == 1 {
			return "", "", errors.New("receiver down")
		}
		return completionRouteWebhook, "HTTP 200", nil
	})
	retrying := notifyingJob("sub_notify_restart", "done", "fabric-steps")
	globalStore.add(retrying)
	armCompletionNotification(retrying)
	globalCompletionOutbox.drain()

	globalStore.add(notifyingJob("sub_notify_unfinalized", "done", "fabric-steps"))

	globalStore.add(&Job{ID: "sub_notify_legacy", Status: "done", NotifyOnCompletion: true, ParentAgentID: "grok-coding"})

	reloaded, err := newJobStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	globalStore = reloaded
	due := reloaded.dueCompletions(*clock)
	if len(due) != 1 || due[0].ID != "sub_notify_unfinalized" {
		t.Fatalf("due right after restart = %v, want only the unfinalized job", due)
	}
	if n := notification(reloaded.get("sub_notify_legacy")); n.Status != completionSkipped {
		t.Fatalf("legacy finished job = %+v, want skipped", n)
	}
	*clock = clock.Add(time.Hour)
	globalCompletionOutbox.drain()
	if got := sends.Load(); got != 3 {
		t.Fatalf("sends = %d, want the retry and the unfinalized job after restart", got)
	}
	for _, id := range []string{"sub_notify_restart", "sub_notify_unfinalized"} {
		if n := notification(reloaded.get(id)); n.Status != completionDelivered {
			t.Fatalf("%s after restart = %+v", id, n)
		}
	}
}

func TestCompletionOutboxReconcilesAnOrphanedChild(t *testing.T) {
	newTestStores(t)
	var sends atomic.Int32
	stubCompletionSends(t, func(context.Context, *Job, completionAttempt) (string, string, error) {
		sends.Add(1)
		return completionRouteWebhook, "HTTP 204", nil
	})

	job := notifyingJob("sub_notify_orphan", "running", "fabric-steps")
	job.recovered = true
	globalStore.add(job)
	globalCompletionOutbox.drain()
	job.mu.RLock()
	status := job.Status
	job.mu.RUnlock()
	if status != "error" || sends.Load() != 1 || notification(job).Status != completionDelivered {
		t.Fatalf("orphan status %s, sends %d, notification %+v", status, sends.Load(), notification(job))
	}
}

func TestCompletionReopenSendsANewEvent(t *testing.T) {
	job := notifyingJob("sub_reopen", "done", "grok-coding")
	job.mu.Lock()
	job.armCompletionLocked()
	first, _ := job.claimCompletionLocked(time.Now())

	job.resetCompletionNotificationLocked()
	job.armCompletionLocked()
	stale := job.recordCompletionAttemptLocked(first.Generation, completionRouteWebhook, "HTTP 204", nil, time.Now())
	second, _ := job.claimCompletionLocked(time.Now())
	n := *job.CompletionNotify
	job.mu.Unlock()
	if stale || n.Status != completionPending || n.Attempts != 0 || n.Target != "grok-coding" {
		t.Fatalf("a stale attempt settled the reopened notification: %+v", n)
	}
	if completionEventID(job.ID, first.Generation) == completionEventID(job.ID, second.Generation) {
		t.Fatal("the second completion reused the first event id, so receivers would drop it")
	}
}

func TestCompletionWebhookCarriesEventIDAndPolicyReasonWithoutLeakingURL(t *testing.T) {
	var got map[string]any
	var auth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth = r.Header.Get("Authorization")
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	t.Setenv("SUPERVISOR_CALLBACK_WEBHOOKS", `[{"id":"fabric-steps","url":"`+srv.URL+`","key":"secret-key"},{"id":"fabric-down","url":"http://127.0.0.1:1/hook?token=url-secret","key":"k"}]`)
	job := &Job{ID: "sub_post", Status: "error", ExitCode: 1, TerminationReason: providerPolicyReason, Title: "step", Report: "refused"}
	route, detail, err := sendCompletion(context.Background(), job, completionAttempt{Target: "fabric-steps", Generation: 1, Attempt: 3})
	if err != nil || route != completionRouteWebhook || detail != "HTTP 204" {
		t.Fatalf("send = %q %q %v", route, detail, err)
	}
	text, _ := got["text"].(string)
	if auth != "Bearer secret-key" || got["event_id"] != "sub_post:completion:1" || got["delivery_attempt"] != float64(3) ||
		got["termination_reason"] != providerPolicyReason || !strings.Contains(text, "do not re-run it or resend its prompt") {
		t.Fatalf("webhook request auth=%q body=%v", auth, got)
	}
	_, _, err = sendCompletion(context.Background(), job, completionAttempt{Target: "fabric-down", Generation: 1, Attempt: 1})
	if err == nil || strings.Contains(err.Error(), "url-secret") || !strings.Contains(err.Error(), "fabric-down") {
		t.Fatalf("unreachable webhook error = %v; want the id, never the URL", err)
	}
}

func TestCompletionToAgentQueuesOnceWithoutAborting(t *testing.T) {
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
			job := &Job{ID: "sub_agent_notice", Status: "done", Title: "step", Report: "all green " + strings.Repeat("x", 3*maxDeliveryTextBytes)}
			attempt := completionAttempt{Target: "sess-" + tc.wantMode, Generation: 1, Attempt: 1}
			for range 2 {

				if route, _, err := sendCompletion(context.Background(), job, attempt); err != nil || route != completionRouteAgent {
					t.Fatalf("send = %q %v", route, err)
				}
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
			if first["mode"] != tc.wantMode || first["event_id"] != "sub_agent_notice:completion:1" ||
				!strings.Contains(text, "sub_agent_notice finished with status done") || !strings.Contains(text, "all green") {
				t.Fatalf("unexpected delivery: %v", first)
			}
		})
	}
}

func TestCompletionPayloadPreservesObservedTitleAndTimingOnly(t *testing.T) {
	job := &Job{ID: "sub_notice", Status: "done", Title: "Launch name", Report: "Result"}
	payload := buildCompletionPayload(job)
	for _, absent := range []string{"session_title", "start_time", "end_time", "termination_reason"} {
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

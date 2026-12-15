package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
)

func newTestIdempotency(t *testing.T, dir string) {
	t.Helper()
	store, err := newIdempotencyStore(dir, supervisorIdempotencyLookup)
	if err != nil {
		t.Fatalf("newIdempotencyStore: %v", err)
	}
	prev := globalIdempotency
	globalIdempotency = store
	t.Cleanup(func() { globalIdempotency = prev })
}

func callWith(t *testing.T, ctx context.Context, handler func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error), args map[string]any) (*mcp.CallToolResult, map[string]any) {
	t.Helper()
	return callTool(t, func(_ context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return handler(ctx, req)
	}, args)
}

func runWith(t *testing.T, ctx context.Context, args map[string]any) (*mcp.CallToolResult, map[string]any) {
	t.Helper()
	return callWith(t, ctx, handleRun, args)
}

func countArgv(t *testing.T, dir string) int {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "argv.log"))
	if err != nil {
		return 0
	}
	return strings.Count(string(data), "argv:")
}

func TestRunIdempotencyKeyReplaysTheFirstLaunch(t *testing.T) {
	dir := newTestStores(t)
	fakeOmp(t, dir, "0")
	newTestIdempotency(t, dir)
	args := map[string]any{"prompt": "step one", "cwd": dir, "idempotency_key": "fabric/root-1/step-1", "parent_tool_call_id": "call-a"}

	res, first := runWith(t, context.Background(), args)
	if res.IsError {
		t.Fatalf("first run failed: %v", first)
	}
	jobID, _ := first["job_id"].(string)
	if jobID == "" || first["idempotent_replay"] != false || first["idempotency_key"] != "fabric/root-1/step-1" {
		t.Fatalf("first receipt = %v", first)
	}
	waitForJobSettled(t, jobID)

	retry := map[string]any{"prompt": "step one", "cwd": dir, "idempotency_key": "fabric/root-1/step-1", "parent_tool_call_id": "call-b"}
	res, second := runWith(t, context.Background(), retry)
	if res.IsError {
		t.Fatalf("replay failed: %v", second)
	}
	if second["job_id"] != jobID || second["idempotent_replay"] != true || second["status"] != "done" {
		t.Fatalf("replay receipt = %v, want finished job %s", second, jobID)
	}
	if got := countArgv(t, dir); got != 1 {
		t.Fatalf("omp launched %d times, want once", got)
	}
}

func TestRunIdempotencyKeyRefusesDifferentArgumentsAndTargets(t *testing.T) {
	dir := newTestStores(t)
	fakeOmp(t, dir, "0")
	newTestIdempotency(t, dir)
	configureCompletionPeers(t)
	withoutAgents(t)
	res, first := runWith(t, context.Background(), map[string]any{"prompt": "step one", "cwd": dir, "idempotency_key": "k1"})
	if res.IsError {
		t.Fatalf("first run failed: %v", first)
	}
	waitForJobSettled(t, first["job_id"].(string))
	res, second := runWith(t, context.Background(), map[string]any{"prompt": "step two", "cwd": dir, "idempotency_key": "k1"})
	if !res.IsError || !strings.Contains(second["__error_text"].(string), "different arguments") {
		t.Fatalf("reused key with a new prompt = %v", second)
	}

	notified := map[string]any{"prompt": "step", "cwd": dir, "idempotency_key": "k2", "notify_on_completion": true, "completion_target": "grok-coding"}
	res, launched := runWith(t, context.Background(), notified)
	if res.IsError {
		t.Fatalf("notified run failed: %v", launched)
	}
	waitForJobSettled(t, launched["job_id"].(string))
	notified["completion_target"] = "grok-chief-of-staff"
	res, redirected := runWith(t, context.Background(), notified)
	if !res.IsError || !strings.Contains(redirected["__error_text"].(string), "different arguments") {
		t.Fatalf("a retry redirected the completion notice: %v", redirected)
	}
	if got := countArgv(t, dir); got != 2 {
		t.Fatalf("omp launched %d times, want the two first launches only", got)
	}
}

func TestRunIdempotencyKeysAreScopedToTheCaller(t *testing.T) {
	dir := newTestStores(t)
	fakeOmp(t, dir, "0")
	newTestIdempotency(t, dir)
	args := map[string]any{"prompt": "same", "cwd": dir, "idempotency_key": "shared"}
	alice := withCaller(context.Background(), callerIdentity{Name: "alice"})
	bob := withCaller(context.Background(), callerIdentity{Name: "bob"})
	_, a := runWith(t, alice, args)
	_, b := runWith(t, bob, args)
	if a["job_id"] == nil || a["job_id"] == b["job_id"] || b["idempotent_replay"] != false {
		t.Fatalf("callers shared a key: alice %v, bob %v", a, b)
	}
	waitForJobSettled(t, a["job_id"].(string))
	waitForJobSettled(t, b["job_id"].(string))

	for _, tc := range []struct {
		ctx  context.Context
		mine any
	}{{alice, a["job_id"]}, {bob, b["job_id"]}} {
		_, page := callWith(t, tc.ctx, handleJobs, map[string]any{})
		rows, _ := page["jobs"].([]any)
		for _, raw := range rows {
			row := raw.(map[string]any)
			if key, shown := row["idempotency_key"]; shown != (row["job_id"] == tc.mine) || shown && key != "shared" {
				t.Fatalf("jobs row %v shown to the wrong caller", row)
			}
		}
	}
}

func TestRunIdempotencyKeyFailedLaunchCanBeRetried(t *testing.T) {
	dir := newTestStores(t)
	fakeOmp(t, dir, "0")
	newTestIdempotency(t, dir)
	args := map[string]any{"prompt": "x", "cwd": dir, "idempotency_key": "k-retry", "max_time": "forever"}
	res, bad := runWith(t, context.Background(), args)
	if !res.IsError {
		t.Fatalf("invalid max_time launched: %v", bad)
	}
	res, again := runWith(t, context.Background(), args)
	if !res.IsError || strings.Contains(again["__error_text"].(string), "idempotency_key") {
		t.Fatalf("a failed launch kept its key reserved: %v", again)
	}
}

func TestRunIdempotencyConcurrentRetriesShareOneLaunch(t *testing.T) {
	dir := newTestStores(t)
	fakeOmp(t, dir, "0")
	newTestIdempotency(t, dir)
	args := map[string]any{"prompt": "race", "cwd": dir, "idempotency_key": "k-race"}
	var wg sync.WaitGroup
	results := make([]map[string]any, 8)
	for i := range results {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, results[i] = runWith(t, context.Background(), args)
		}(i)
	}
	wg.Wait()
	launched, fresh := map[any]bool{}, 0
	for _, r := range results {
		id := r["job_id"]
		if id == nil {
			t.Fatalf("a concurrent retry failed instead of waiting for the launch: %v", r)
		}
		launched[id] = true
		if r["idempotent_replay"] == false {
			fresh++
		}
	}
	if len(launched) != 1 || fresh != 1 {
		t.Fatalf("concurrent calls returned %d jobs with %d fresh launches, want one of each", len(launched), fresh)
	}
	for id := range launched {
		waitForJobSettled(t, id.(string))
	}
	if got := countArgv(t, dir); got != 1 {
		t.Fatalf("omp launched %d times, want once", got)
	}
}

func TestRunReplayRechecksTheCallersCurrentPermissions(t *testing.T) {
	srv := newTestStack(t)
	dir := t.TempDir()
	fakeOmp(t, dir, "0")
	newTestIdempotency(t, dir)
	agentID, _ := registerTestAgent(t, srv, map[string]any{"machine": "mac", "name": "mac:parent", "session_id": "sess-parent"})
	writePolicy(t, `{"callers":{"ro":{"token_sha256":["{{ro}}"],"ops":["spawn","prompt"]}}}`)
	ro := withCaller(context.Background(), callerIdentity{Name: "ro"})
	args := map[string]any{"prompt": "step", "cwd": dir, "idempotency_key": "k-agent", "parent_agent_id": "native-parent", "notify_on_completion": true, "completion_target": agentID}

	res, first := runWith(t, ro, args)
	if res.IsError {
		t.Fatalf("agent-notified run failed: %v", first)
	}
	waitForJobSettled(t, first["job_id"].(string))
	if res, again := runWith(t, ro, args); res.IsError || again["job_id"] != first["job_id"] {
		t.Fatalf("replay while still permitted = %v", again)
	}

	writePolicy(t, `{"callers":{"ro":{"token_sha256":["{{ro}}"],"ops":["spawn"]}}}`)
	res, revoked := runWith(t, ro, args)
	if !res.IsError || !strings.Contains(revoked["__error_text"].(string), "prompt op") {
		t.Fatalf("replay after the prompt op was revoked = %v", revoked)
	}
}

func TestIdempotencyRecoveryAfterInterruptedLaunch(t *testing.T) {
	dir := newTestStores(t)
	newTestIdempotency(t, dir)
	ctx := context.Background()
	scope := idempotencyScope(callerIdentity{})
	fp := runFingerprint(map[string]any{"prompt": "p"})

	if _, fresh, err := globalIdempotency.begin(ctx, idempotencyRun, scope, "linked", fp); err != nil || !fresh {
		t.Fatalf("begin: %v", err)
	}
	globalStore.add(&Job{ID: "sub_linked", Status: "done", IdempotencyKey: "linked", IdempotencyScope: scope})

	if _, fresh, err := globalIdempotency.begin(ctx, idempotencyRun, scope, "lost", fp); err != nil || !fresh {
		t.Fatalf("begin: %v", err)
	}

	if _, fresh, err := globalIdempotency.begin(ctx, idempotencySchedule, scope, "queued", fp); err != nil || !fresh {
		t.Fatalf("begin: %v", err)
	}
	globalSchedules.add(&Schedule{ID: "sch_linked", Status: "pending", IdempotencyKey: "queued", IdempotencyScope: scope})

	newTestIdempotency(t, dir)
	if jobID, fresh, err := globalIdempotency.begin(ctx, idempotencyRun, scope, "linked", fp); err != nil || fresh || jobID != "sub_linked" {
		t.Fatalf("recovered linked key = %q fresh=%v err=%v", jobID, fresh, err)
	}
	if _, _, err := globalIdempotency.begin(ctx, idempotencyRun, scope, "lost", fp); err == nil || !strings.Contains(err.Error(), "interrupted") {
		t.Fatalf("an interrupted launch did not fail closed: %v", err)
	}
	if scheduleID, fresh, err := globalIdempotency.begin(ctx, idempotencySchedule, scope, "queued", fp); err != nil || fresh || scheduleID != "sch_linked" {
		t.Fatalf("recovered schedule key = %q fresh=%v err=%v", scheduleID, fresh, err)
	}
}

func TestIdempotencyAbortKeepsAKeyWhoseJobWasPersisted(t *testing.T) {
	dir := newTestStores(t)
	newTestIdempotency(t, dir)
	ctx := context.Background()
	scope := idempotencyScope(callerIdentity{})
	fp := runFingerprint(map[string]any{"prompt": "p"})
	if _, fresh, err := globalIdempotency.begin(ctx, idempotencyRun, scope, "half", fp); err != nil || !fresh {
		t.Fatalf("begin: %v", err)
	}

	globalStore.add(&Job{ID: "sub_half", Status: "error", IdempotencyKey: "half", IdempotencyScope: scope})
	globalIdempotency.abort(idempotencyRun, scope, "half")
	if jobID, fresh, err := globalIdempotency.begin(ctx, idempotencyRun, scope, "half", fp); err != nil || fresh || jobID != "sub_half" {
		t.Fatalf("after abort the key = %q fresh=%v err=%v; a repeat must not launch a second job", jobID, fresh, err)
	}
}

func TestIdempotencyKeysAreSeparatePerTool(t *testing.T) {
	dir := newTestStores(t)
	newTestIdempotency(t, dir)
	scope := idempotencyScope(callerIdentity{})
	for _, kind := range []idempotencyKind{idempotencyRun, idempotencySchedule} {
		if _, fresh, err := globalIdempotency.begin(context.Background(), kind, scope, "step-1", "sha256:"+string(kind)); err != nil || !fresh {
			t.Fatalf("%s key was not fresh: %v", kind, err)
		}
	}
}

func TestScheduleIdempotencyKeyReplaysTheFirstSchedule(t *testing.T) {
	dir := newTestStores(t)
	fakeOmp(t, dir, "1")
	newTestIdempotency(t, dir)
	target, err := startJob(jobSpec{Prompt: "long running work", CWD: dir})
	if err != nil {
		t.Fatalf("startJob: %v", err)
	}
	args := map[string]any{"job_id": target.ID, "prompt": "summarize", "resume": false, "idempotency_key": "fabric/root-1/step-2"}

	res, first := callTool(t, handleSchedule, args)
	if res.IsError || first["status"] != "pending" || first["idempotent_replay"] != false {
		t.Fatalf("first schedule = %v", first)
	}
	scheduleID := first["schedule_id"].(string)

	res, again := callTool(t, handleSchedule, map[string]any{"job_id": target.ID, "prompt": "summarize", "resume": false, "idempotency_key": "fabric/root-1/step-2", "parent_session_id": "after-restart"})
	if res.IsError || again["schedule_id"] != scheduleID || again["idempotent_replay"] != true {
		t.Fatalf("replay while pending = %v, want schedule %s", again, scheduleID)
	}
	if queued := globalSchedules.pendingFor(target.ID); len(queued) != 1 {
		t.Fatalf("queued %d follow-ups, want one", len(queued))
	}

	waitForJobStatus(t, target.ID, "done", 15*time.Second)
	var childID string
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && childID == "" {
		_, replay := callTool(t, handleSchedule, args)
		if replay["status"] == "started" {
			childID, _ = replay["child_job_id"].(string)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if childID == "" {
		t.Fatal("a replay never reported the started follow-up")
	}
	waitForJobSettled(t, childID)
	if got := countArgv(t, dir); got != 2 {
		t.Fatalf("omp launched %d times, want the target and one follow-up", got)
	}

	res, changed := callTool(t, handleSchedule, map[string]any{"job_id": target.ID, "prompt": "something else", "idempotency_key": "fabric/root-1/step-2"})
	if !res.IsError || !strings.Contains(changed["__error_text"].(string), "different arguments") {
		t.Fatalf("reused schedule key with a new prompt = %v", changed)
	}
}

func TestScheduleIdempotencyKeyReleasedWhenSchedulingFails(t *testing.T) {
	dir := newTestStores(t)
	newTestIdempotency(t, dir)
	args := map[string]any{"job_id": "sub_missing", "prompt": "p", "idempotency_key": "k-missing"}
	for range 2 {
		res, payload := callTool(t, handleSchedule, args)
		if !res.IsError || !strings.Contains(payload["__error_text"].(string), "not found") {
			t.Fatalf("schedule for a missing job = %v, want the not-found error both times", payload)
		}
	}
}

func TestIdempotencyKeyValidation(t *testing.T) {
	for _, bad := range []any{3, " lead", "trail ", "a\nb", strings.Repeat("k", idempotencyKeyMaxBytes+1)} {
		if _, err := idempotencyKeyArg(map[string]any{"idempotency_key": bad}); err == nil {
			t.Errorf("accepted idempotency_key %q", bad)
		}
	}
	if key, err := idempotencyKeyArg(map[string]any{"idempotency_key": "fabric/root/step-1"}); err != nil || key != "fabric/root/step-1" {
		t.Fatalf("valid key = %q, %v", key, err)
	}
}

func TestRunFingerprintIgnoresLinkageButNotTheCompletionTarget(t *testing.T) {
	base := runFingerprint(map[string]any{"prompt": "p", "model": "m"})
	same := runFingerprint(map[string]any{"prompt": "p", "model": " m ", "yolo": false, "parent_tool_call_id": "x", "root_session_id": "r", "parent_agent_id": "linkage-only",
		"source": map[string]any{"kind": "agent", "from": "f"}, "caller_model_policy": map[string]any{"mode": "enforce"}})
	if base != same {
		t.Fatal("linkage, provenance or explicit defaults changed the fingerprint")
	}
	if base == runFingerprint(map[string]any{"prompt": "p", "model": "m", "machine": "mac"}) {
		t.Fatal("machine did not change the fingerprint")
	}
	if runFingerprint(map[string]any{"prompt": "p", "session_id": "s"}) != runFingerprint(map[string]any{"prompt": "p", "resume": "s"}) {
		t.Fatal("resume and session_id fingerprint differently")
	}
	viaParent := runFingerprint(map[string]any{"prompt": "p", "notify_on_completion": true, "parent_agent_id": "agt_1"})
	viaTarget := runFingerprint(map[string]any{"prompt": "p", "notify_on_completion": true, "completion_target": "agt_1", "parent_agent_id": "agt_restarted"})
	if viaParent != viaTarget {
		t.Fatal("the same completion target fingerprinted differently by field")
	}
	if viaParent == runFingerprint(map[string]any{"prompt": "p", "notify_on_completion": true, "parent_agent_id": "agt_2"}) {
		t.Fatal("a different completion target kept the fingerprint")
	}
}

func TestForkKeyReplayAfterUpgrade(t *testing.T) {
	for _, kind := range []idempotencyKind{idempotencyRun, idempotencySchedule} {
		dir := t.TempDir()
		args := map[string]any{"prompt": "work", "parent_agent_id": "original"}
		fields, fingerprint := runFields, runFingerprint
		if kind == idempotencySchedule {
			fields, fingerprint = scheduleFields, scheduleFingerprint
		}
		newTestIdempotency(t, dir)
		id := idempotencyRecordID(kind, "caller", "key")
		rec := &idempotencyRecord{Format: 2, Kind: kind, Scope: "caller", Key: "key", Fingerprint: fingerprintFields(legacyFields(fields(args), args)), State: idempotencyLaunched, ResultID: "existing"}
		if err := globalIdempotency.persistLocked(id, rec); err != nil {
			t.Fatal(err)
		}
		newTestIdempotency(t, dir)
		replay := func() (string, bool, error) {
			return globalIdempotency.beginRequest(context.Background(), kind, "caller", "key", fingerprint(args), args)
		}
		if got, fresh, err := replay(); err != nil || fresh || got != "existing" {
			t.Fatalf("%s: %s %v %v", kind, got, fresh, err)
		}
		args["parent_agent_id"] = "different"
		if _, _, err := replay(); err == nil {
			t.Fatal("changed legacy parent accepted")
		}
	}
}

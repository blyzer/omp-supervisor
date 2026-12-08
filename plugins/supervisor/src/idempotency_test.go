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

func runWith(t *testing.T, ctx context.Context, args map[string]any) (*mcp.CallToolResult, map[string]any) {
	t.Helper()
	return callTool(t, func(_ context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return handleRun(ctx, req)
	}, args)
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

	// A retry after the client restarted carries new linkage but the same launch.
	retry := map[string]any{"prompt": "step one", "cwd": dir, "idempotency_key": "fabric/root-1/step-1", "parent_tool_call_id": "call-b"}
	res, second := runWith(t, context.Background(), retry)
	if res.IsError {
		t.Fatalf("replay failed: %v", second)
	}
	if second["job_id"] != jobID || second["idempotent_replay"] != true {
		t.Fatalf("replay receipt = %v, want job %s", second, jobID)
	}
	if got := countArgv(t, dir); got != 1 {
		t.Fatalf("omp launched %d times, want once", got)
	}
}

func TestRunIdempotencyKeyRefusesDifferentArguments(t *testing.T) {
	dir := newTestStores(t)
	fakeOmp(t, dir, "0")
	newTestIdempotency(t, dir)
	res, first := runWith(t, context.Background(), map[string]any{"prompt": "step one", "cwd": dir, "idempotency_key": "k1"})
	if res.IsError {
		t.Fatalf("first run failed: %v", first)
	}
	waitForJobSettled(t, first["job_id"].(string))
	res, second := runWith(t, context.Background(), map[string]any{"prompt": "step two", "cwd": dir, "idempotency_key": "k1"})
	if !res.IsError || !strings.Contains(second["__error_text"].(string), "different arguments") {
		t.Fatalf("reused key with a new prompt = %v", second)
	}
}

func TestRunIdempotencyKeysAreScopedToTheCaller(t *testing.T) {
	dir := newTestStores(t)
	fakeOmp(t, dir, "0")
	newTestIdempotency(t, dir)
	args := map[string]any{"prompt": "same", "cwd": dir, "idempotency_key": "shared"}
	_, a := runWith(t, withCaller(context.Background(), callerIdentity{Name: "alice"}), args)
	_, b := runWith(t, withCaller(context.Background(), callerIdentity{Name: "bob"}), args)
	if a["job_id"] == nil || a["job_id"] == b["job_id"] || b["idempotent_replay"] != false {
		t.Fatalf("callers shared a key: alice %v, bob %v", a, b)
	}
	waitForJobSettled(t, a["job_id"].(string))
	waitForJobSettled(t, b["job_id"].(string))
}

func TestRunIdempotencyKeyFailedLaunchCanBeRetried(t *testing.T) {
	dir := newTestStores(t)
	fakeOmp(t, dir, "0")
	newTestIdempotency(t, dir)
	res, bad := runWith(t, context.Background(), map[string]any{"prompt": "x", "cwd": dir, "idempotency_key": "k-retry", "max_time": "forever"})
	if !res.IsError {
		t.Fatalf("invalid max_time launched: %v", bad)
	}
	res, good := runWith(t, context.Background(), map[string]any{"prompt": "x", "cwd": dir, "idempotency_key": "k-retry", "max_time": "forever"})
	if !res.IsError || strings.Contains(good["__error_text"].(string), "idempotency_key") {
		t.Fatalf("a failed launch kept its key reserved: %v", good)
	}
}

func TestRunIdempotencyConcurrentCallsLaunchOnce(t *testing.T) {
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
	launched := map[any]bool{}
	for _, r := range results {
		if id := r["job_id"]; id != nil {
			launched[id] = true
		} else if !strings.Contains(r["__error_text"].(string), "still in progress") {
			t.Fatalf("unexpected concurrent result: %v", r)
		}
	}
	if len(launched) != 1 {
		t.Fatalf("concurrent calls launched %d jobs, want 1", len(launched))
	}
	for id := range launched {
		waitForJobSettled(t, id.(string))
	}
	if got := countArgv(t, dir); got != 1 {
		t.Fatalf("omp launched %d times, want once", got)
	}
}

func TestIdempotencyRecoveryAfterInterruptedLaunch(t *testing.T) {
	dir := newTestStores(t)
	newTestIdempotency(t, dir)
	scope := idempotencyScope(callerIdentity{})
	fp := runFingerprint(map[string]any{"prompt": "p"})

	// Crash after the job was persisted but before finish.
	if _, fresh, err := globalIdempotency.begin(idempotencyRun, scope, "linked", fp); err != nil || !fresh {
		t.Fatalf("begin: %v", err)
	}
	globalStore.add(&Job{ID: "sub_linked", Status: "done", IdempotencyKey: "linked", IdempotencyScope: scope})
	// Crash before any job was persisted.
	if _, fresh, err := globalIdempotency.begin(idempotencyRun, scope, "lost", fp); err != nil || !fresh {
		t.Fatalf("begin: %v", err)
	}
	// The same crash for a schedule that was stored.
	if _, fresh, err := globalIdempotency.begin(idempotencySchedule, scope, "queued", fp); err != nil || !fresh {
		t.Fatalf("begin: %v", err)
	}
	globalSchedules.add(&Schedule{ID: "sch_linked", Status: "pending", IdempotencyKey: "queued", IdempotencyScope: scope})

	newTestIdempotency(t, dir)
	if jobID, fresh, err := globalIdempotency.begin(idempotencyRun, scope, "linked", fp); err != nil || fresh || jobID != "sub_linked" {
		t.Fatalf("recovered linked key = %q fresh=%v err=%v", jobID, fresh, err)
	}
	if _, _, err := globalIdempotency.begin(idempotencyRun, scope, "lost", fp); err == nil || !strings.Contains(err.Error(), "interrupted") {
		t.Fatalf("an interrupted launch did not fail closed: %v", err)
	}
	if scheduleID, fresh, err := globalIdempotency.begin(idempotencySchedule, scope, "queued", fp); err != nil || fresh || scheduleID != "sch_linked" {
		t.Fatalf("recovered schedule key = %q fresh=%v err=%v", scheduleID, fresh, err)
	}
}

func TestIdempotencyKeysAreSeparatePerTool(t *testing.T) {
	dir := newTestStores(t)
	newTestIdempotency(t, dir)
	scope := idempotencyScope(callerIdentity{})
	for _, kind := range []idempotencyKind{idempotencyRun, idempotencySchedule} {
		if _, fresh, err := globalIdempotency.begin(kind, scope, "step-1", "sha256:"+string(kind)); err != nil || !fresh {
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

func TestRunFingerprintIgnoresLinkageAndNormalizesDefaults(t *testing.T) {
	base := runFingerprint(map[string]any{"prompt": "p", "model": "m"})
	same := runFingerprint(map[string]any{"prompt": "p", "model": " m ", "yolo": false, "parent_tool_call_id": "x", "root_session_id": "r", "source": map[string]any{"kind": "agent", "from": "f"}})
	if base != same {
		t.Fatal("linkage or explicit defaults changed the fingerprint")
	}
	if base == runFingerprint(map[string]any{"prompt": "p", "model": "m", "machine": "mac"}) {
		t.Fatal("machine did not change the fingerprint")
	}
	if runFingerprint(map[string]any{"prompt": "p", "session_id": "s"}) != runFingerprint(map[string]any{"prompt": "p", "resume": "s"}) {
		t.Fatal("resume and session_id fingerprint differently")
	}
}

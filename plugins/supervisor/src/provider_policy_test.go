package main

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	policyFlagged = "Codex error event: Invalid prompt: your prompt was flagged as potentially violating our usage policy. Please try again with a different prompt."
	policyCyber   = "Codex error event: This content was flagged for possible cybersecurity risk. If this seems wrong, contact support."
	generic502    = "Codex error event: upstream connect error or disconnect/reset before headers (code=server_error)"
)

func TestProviderPolicyEnvelopeMatchesOnlyListedCodexRefusals(t *testing.T) {
	cases := []struct {
		text string
		want bool
	}{
		{policyFlagged, true},
		{policyCyber, true},
		{"502 " + policyFlagged + " (type=response.failed)", true},
		{"400 " + policyFlagged + " (type=invalid_request_error)", true},
		{"400 Codex error event: This account requires Trusted Access for Cyber. (code=cyber_policy)", false},
		{"unknown: " + policyCyber, true},
		{"invalid_response: Codex error event: Request blocked. (code=invalid_response)", true},
		{"502 " + generic502, false},
		{"unknown: the user said " + policyCyber, false},
		{"Codex error event: Request blocked. (code=invalid_request_error)", true},
		{"Codex error event: Request blocked. (code=invalid_response)", true},
		{"Codex error event: Request blocked. (code=invalid_request_error, status=failed)", true},
		{"Codex response failed: Invalid prompt: your prompt was flagged as potentially violating our usage policy. Please ...", true},
		{"  " + policyFlagged + "\n", true},

		{generic502, false},
		{"Codex error event: Request blocked. (code=server_error)", false},
		{"Codex error event: Request blocked.", false},
		{"Codex error event: An error occurred while processing your request. (code=server_error)", false},
		{"502 Bad Gateway", false},
		{"429 usage limit reached", false},

		{"Invalid prompt: your prompt was flagged as potentially violating our usage policy.", false},
		{"The user said: Codex error event: Invalid prompt: your prompt was flagged as potentially violating our usage policy.", false},
		{"Anthropic error: Request blocked. (code=invalid_request_error)", false},
		{"", false},
	}
	for _, tc := range cases {
		if got := providerPolicyEnvelope(tc.text); got != tc.want {
			t.Errorf("providerPolicyEnvelope(%q) = %v, want %v", tc.text, got, tc.want)
		}
	}
}

func TestProviderPolicyRefusalNeedsProviderErrorAndExactMarker(t *testing.T) {
	marker := json.RawMessage(`{"type":"refusal","category":"provider_policy"}`)
	cases := []struct {
		name string
		msg  rpcMessage
		want bool
	}{
		{"structured marker", rpcMessage{Role: "assistant", StopReason: "error", ErrorMessage: "anything", StopDetails: marker}, true},
		{"stock envelope", rpcMessage{Role: "assistant", StopReason: "error", ErrorMessage: policyCyber}, true},
		{"marker on a finished turn", rpcMessage{Role: "assistant", StopReason: "stop", StopDetails: marker}, false},
		{"marker on an aborted turn", rpcMessage{Role: "assistant", StopReason: "aborted", StopDetails: marker}, false},
		{"other refusal category", rpcMessage{Role: "assistant", StopReason: "error", StopDetails: json.RawMessage(`{"type":"refusal","category":"cyber"}`)}, false},
		{"other stop detail", rpcMessage{Role: "assistant", StopReason: "error", StopDetails: json.RawMessage(`{"type":"max_tokens"}`)}, false},
		{"malformed stop details", rpcMessage{Role: "assistant", StopReason: "error", StopDetails: json.RawMessage(`"refusal"`)}, false},
		{"generic 502", rpcMessage{Role: "assistant", StopReason: "error", ErrorMessage: generic502}, false},
		{"user text", rpcMessage{Role: "user", StopReason: "error", ErrorMessage: policyFlagged}, false},
	}
	for _, tc := range cases {
		if got := providerPolicyRefusal(tc.msg); got != tc.want {
			t.Errorf("%s: providerPolicyRefusal = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func policyRPCJob(t *testing.T, id string) (*Job, *fakeRPCChild, string) {
	t.Helper()
	tempDir := newTestStores(t)
	childStdin, supervisorWrites := io.Pipe()
	supervisorReads, childStdout := io.Pipe()
	fake := newFakeRPCChild(childStdin, childStdout)
	t.Cleanup(func() {
		childStdout.Close()
		childStdin.Close()
	})
	logFile, err := os.Create(filepath.Join(tempDir, id+".log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { logFile.Close() })
	job := &Job{
		ID: id, PID: os.Getpid(), Status: "running", Steerable: true,
		SessionID: id + "-session", StartTime: time.Now(), CWD: tempDir, LogPath: logFile.Name(),
	}
	job.rpc = startRPCChild(globalStore, job, supervisorWrites, supervisorReads, logFile, "do work")
	globalStore.add(job)
	fake.emit(map[string]any{"type": "ready"})
	fake.waitForCommand(t, "prompt")
	fake.emit(map[string]any{"type": "agent_start"})
	return job, fake, tempDir
}

func assertProviderPolicyEnded(t *testing.T, job *Job, providerMessage string) {
	t.Helper()
	waitForJobStatus(t, job.ID, "error", 10*time.Second)
	job.mu.RLock()
	retry, recoveries, report := job.Retry, job.QuotaRecoveries, job.Report
	job.mu.RUnlock()
	if retry != nil || recoveries != 0 {
		t.Fatalf("policy refusal fed retry logic: retry=%+v recoveries=%d", retry, recoveries)
	}
	if !strings.HasPrefix(report, "Provider policy refusal:") || !strings.Contains(report, providerMessage) {
		t.Fatalf("report = %q", report)
	}
	for name, handler := range map[string]func(*testing.T) map[string]any{
		"status": func(t *testing.T) map[string]any {
			_, out := callTool(t, handleStatus, map[string]any{"job_id": job.ID})
			return out
		},
		"result": func(t *testing.T) map[string]any {
			_, out := callTool(t, handleResult, map[string]any{"job_id": job.ID})
			return out
		},
		"events": func(t *testing.T) map[string]any {
			_, out := callTool(t, handleEvents, map[string]any{"job_id": job.ID})
			return out
		},
	} {
		out := handler(t)
		if out["termination_reason"] != providerPolicyReason || out["status"] != "error" || out["retry_state"] != nil {
			t.Fatalf("%s = %v", name, out)
		}
	}
}

func TestStructuredPolicyRefusalDefeatsQuotaWaitAndPersists(t *testing.T) {
	job, fake, tempDir := policyRPCJob(t, "sub_policy_structured")
	failed := map[string]any{
		"role": "assistant", "stopReason": "error", "errorMessage": policyFlagged,
		"stopDetails": map[string]any{"type": "refusal", "category": "provider_policy"}, "content": []any{},
	}
	fake.emit(map[string]any{"type": "message_end", "message": failed})
	fake.emit(map[string]any{"type": "auto_retry_end", "success": false, "attempt": 1, "quotaResetAtMs": time.Now().Add(time.Hour).UnixMilli()})
	fake.emit(map[string]any{"type": "agent_end", "messages": []any{failed}})
	assertProviderPolicyEnded(t, job, "flagged as potentially violating our usage policy")

	waitForJobSettled(t, job.ID)
	restarted, err := newJobStore(tempDir)
	if err != nil {
		t.Fatal(err)
	}
	restored := restarted.get(job.ID)
	if restored == nil {
		t.Fatal("job lost on restart")
	}
	out := map[string]any{}
	restored.mu.RLock()
	restored.addExecutionMetadataLocked(out)
	restored.mu.RUnlock()
	if out["termination_reason"] != providerPolicyReason {
		t.Fatalf("restart lost termination_reason: %v", out)
	}
}

func TestStockPolicyEnvelopeAbortsChildRetry(t *testing.T) {
	job, fake, _ := policyRPCJob(t, "sub_policy_stock")
	fake.emit(map[string]any{"type": "auto_retry_start", "attempt": 1, "maxAttempts": 3, "delayMs": 60000, "errorMessage": "502 " + policyCyber})
	fake.waitForCommand(t, "abort_retry")
	job.mu.RLock()
	retry := job.Retry
	job.mu.RUnlock()
	if retry != nil {
		t.Fatalf("policy refusal became a retry_state: %+v", retry)
	}
	failed := map[string]any{"role": "assistant", "stopReason": "aborted", "errorMessage": "Retry cancelled", "content": []any{}}
	fake.emit(map[string]any{"type": "auto_retry_end", "success": false, "attempt": 1, "finalError": "Retry cancelled"})
	fake.emit(map[string]any{"type": "agent_end", "messages": []any{failed}})
	assertProviderPolicyEnded(t, job, "flagged for possible cybersecurity risk")
	aborts := 0
	for _, cmd := range fake.received() {
		if cmd["type"] == "abort_retry" {
			aborts++
		}
	}
	if aborts != 1 {
		t.Fatalf("abort_retry sent %d times", aborts)
	}
}

func TestGeneric502AndProseAreNotPolicyRefusals(t *testing.T) {
	t.Run("generic 502", func(t *testing.T) {
		job, fake, _ := policyRPCJob(t, "sub_policy_502")
		fake.emit(map[string]any{"type": "auto_retry_start", "attempt": 1, "maxAttempts": 3, "delayMs": 60000, "errorMessage": generic502})
		deadline := time.Now().Add(5 * time.Second)
		for {
			job.mu.RLock()
			retry := job.Retry
			job.mu.RUnlock()
			if retry != nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("generic 502 retry never became a retry_state")
			}
			time.Sleep(10 * time.Millisecond)
		}
		failed := map[string]any{"role": "assistant", "stopReason": "error", "errorMessage": generic502, "content": []any{}}
		fake.emit(map[string]any{"type": "auto_retry_end", "success": false, "attempt": 3, "finalError": generic502})
		fake.emit(map[string]any{"type": "agent_end", "messages": []any{failed}})
		waitForJobStatus(t, job.ID, "error", 10*time.Second)
		for _, cmd := range fake.received() {
			if cmd["type"] == "abort_retry" {
				t.Fatal("generic 502 retry was aborted")
			}
		}
		_, status := callTool(t, handleStatus, map[string]any{"job_id": job.ID})
		if status["termination_reason"] != nil {
			t.Fatalf("status = %v", status)
		}
		job.mu.RLock()
		report := job.Report
		job.mu.RUnlock()
		if report != generic502 {
			t.Fatalf("report = %q", report)
		}
	})
	t.Run("assistant prose", func(t *testing.T) {
		job, fake, _ := policyRPCJob(t, "sub_policy_prose")
		done := map[string]any{"role": "assistant", "stopReason": "stop", "content": []any{map[string]any{"type": "text", "text": policyFlagged}}}
		fake.emit(map[string]any{"type": "message_end", "message": done})
		fake.emit(map[string]any{"type": "agent_end", "messages": []any{done}})
		waitForJobStatus(t, job.ID, "done", 10*time.Second)
		_, status := callTool(t, handleStatus, map[string]any{"job_id": job.ID})
		if status["termination_reason"] != nil {
			t.Fatalf("status = %v", status)
		}
	})
}

func TestCronDoesNotRetryProviderPolicyRefusal(t *testing.T) {
	h := newCronHarness(t)
	out := filepath.Join(h.dir, "policy.md")
	id := h.create(map[string]any{"name": "refused", "prompt": "p", "schedule": "every 1h", "retries": 3, "deliver": []any{"file:" + out}})
	if res, _ := callTool(t, handleCron, map[string]any{"action": "run", "cron_id": "refused"}); res.IsError {
		t.Fatal("run now failed")
	}
	globalCrons.tick()
	c := h.cron(id)
	job := globalStore.get(c.ActiveJobID)
	job.mu.Lock()
	job.ExitCode, job.TerminationReason = 1, providerPolicyReason
	job.mu.Unlock()
	h.finish(c.ActiveJobID, "error", providerPolicyReport(policyFlagged))
	c = h.cron(id)
	if !c.RetryAt.IsZero() || c.RetryAttempt != 0 || c.FailureCount != 1 {
		t.Fatalf("policy refusal scheduled a retry: retry_at=%s attempt=%d failures=%d", c.RetryAt, c.RetryAttempt, c.FailureCount)
	}
	last := c.History[len(c.History)-1]
	if last.TerminationReason != providerPolicyReason || !strings.Contains(last.Error, "provider policy refusal") {
		t.Fatalf("run = %+v", last)
	}
	h.now = h.now.Add(10 * time.Minute)
	globalCrons.tick()
	if h.startedCount() != 1 {
		t.Fatalf("policy refusal relaunched the run: %d starts", h.startedCount())
	}
	if data, _ := os.ReadFile(out); !strings.Contains(string(data), "Provider policy refusal") {
		t.Fatalf("failure not delivered: %q", data)
	}
}

func TestScheduleSkipsResumeAfterProviderPolicyRefusal(t *testing.T) {
	dir := newTestStores(t)
	fakeOmp(t, dir, "0")
	target := &Job{ID: "sub_policy_target", Status: "error", ExitCode: 1, TerminationReason: providerPolicyReason, SessionID: "refused-session", CWD: dir, StartTime: time.Now(), EndTime: time.Now()}
	globalStore.add(target)
	globalSchedules.add(&Schedule{ID: "sch_policy_resume", TargetJobID: target.ID, Prompt: "continue", CWD: dir, Resume: true, Status: "pending", CreatedAt: time.Now()})
	globalSchedules.add(&Schedule{ID: "sch_policy_fresh", TargetJobID: target.ID, Prompt: "unrelated", CWD: dir, Status: "pending", CreatedAt: time.Now().Add(time.Millisecond)})
	globalSchedules.onJobTerminal(target.ID)
	resumed := globalSchedules.get("sch_policy_resume")
	if resumed.Status != "failed" || resumed.ChildJobID != "" || !strings.Contains(resumed.Error, "provider policy refusal") {
		t.Fatalf("resuming follow-up = %+v", resumed)
	}
	fresh := globalSchedules.get("sch_policy_fresh")
	if fresh.Status != "started" || fresh.ChildJobID == "" {
		t.Fatalf("fresh follow-up = %+v", fresh)
	}
	waitForJobSettled(t, fresh.ChildJobID)
}

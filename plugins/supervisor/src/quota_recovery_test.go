package main

import (
	"bufio"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestQuotaRPCChildProcess(t *testing.T) {
	dir := os.Getenv("SUPERVISOR_TEST_QUOTA_DIR")
	if dir == "" {
		return
	}
	args := os.Args
	for i, arg := range args {
		if arg == "--" {
			args = args[i+1:]
			break
		}
	}
	session := "quota-session"
	for i, arg := range args {
		if arg == "-r" && i+1 < len(args) {
			session = args[i+1]
		}
	}
	launches := filepath.Join(dir, "launches.log")
	prior, _ := os.ReadFile(launches)
	launch := strings.Count(string(prior), "\n")
	appendQuotaTestLine(launches, session+" "+strings.Join(args, " "))
	failures, _ := strconv.Atoi(os.Getenv("SUPERVISOR_TEST_QUOTA_FAILURES"))
	resetMs, _ := strconv.Atoi(os.Getenv("SUPERVISOR_TEST_QUOTA_RESET_MS"))

	out := json.NewEncoder(os.Stdout)
	out.Encode(map[string]any{"type": "ready"})
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	for scanner.Scan() {
		var command map[string]any
		if json.Unmarshal(scanner.Bytes(), &command) != nil {
			os.Exit(4)
		}
		response := map[string]any{"type": "response", "id": command["id"], "command": command["type"], "success": true}
		if command["type"] == "get_state" {
			response["data"] = map[string]any{"sessionId": session}
		}
		out.Encode(response)
		if command["type"] != "prompt" {
			continue
		}
		message, _ := command["message"].(string)
		appendQuotaTestLine(filepath.Join(dir, "prompts.log"), session+" "+message)
		out.Encode(map[string]any{"type": "agent_start"})
		if launch < failures {
			failed := map[string]any{"role": "assistant", "stopReason": "error", "errorMessage": "429 usage limit reached", "content": []any{}}
			out.Encode(map[string]any{"type": "message_end", "message": failed})
			out.Encode(map[string]any{
				"type": "auto_retry_end", "success": false, "attempt": 3, "finalError": "429 usage limit reached",
				"quotaResetAtMs": time.Now().Add(time.Duration(resetMs) * time.Millisecond).UnixMilli(),
			})
			out.Encode(map[string]any{"type": "agent_end", "messages": []any{failed}})
		} else {
			done := map[string]any{"role": "assistant", "stopReason": "stop", "content": []any{map[string]any{"type": "text", "text": "resumed and finished"}}}
			out.Encode(map[string]any{"type": "message_end", "message": done})
			out.Encode(map[string]any{"type": "agent_end", "messages": []any{done}})
		}
	}
	os.Exit(0)
}

func appendQuotaTestLine(path, line string) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		os.Exit(9)
	}
	defer f.Close()
	f.WriteString(line + "\n")
}

func useQuotaTestChild(t *testing.T, base string, failures int, resetDelay time.Duration) string {
	t.Helper()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(base, "quota-child")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	wrapper := filepath.Join(base, "omp")
	if err := os.WriteFile(wrapper, []byte("#!/bin/sh\nexec \"$SUPERVISOR_TEST_BINARY\" -test.run=^TestQuotaRPCChildProcess$ -- \"$@\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SUPERVISOR_TEST_BINARY", binary)
	t.Setenv("SUPERVISOR_TEST_QUOTA_DIR", dir)
	t.Setenv("SUPERVISOR_TEST_QUOTA_FAILURES", strconv.Itoa(failures))
	t.Setenv("SUPERVISOR_TEST_QUOTA_RESET_MS", strconv.FormatInt(resetDelay.Milliseconds(), 10))
	t.Setenv("SUPERVISOR_CAPTURE_COMPRESS", "0")
	t.Setenv("OMP_BIN", wrapper)
	t.Setenv("HOME", base)
	return dir
}

func useLaunchMarker(t *testing.T, base string) string {
	t.Helper()
	marker := filepath.Join(base, "launched")
	bin := filepath.Join(base, "omp")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\ntouch "+marker+"\nexit 1\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("OMP_BIN", bin)
	t.Setenv("HOME", base)
	return marker
}

func quotaTestLines(t *testing.T, path, prefix string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	var lines []string
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if line != "" && strings.HasPrefix(line, prefix) {
			lines = append(lines, line)
		}
	}
	return lines
}

func pausedQuotaJob(id, cwd string, reset, deadline time.Time) *Job {
	return &Job{
		ID:        id,
		Machine:   localMachineName(),
		Status:    "running",
		Steerable: true,
		SessionID: id + "-session",
		CWD:       cwd,
		LogPath:   filepath.Join(cwd, id+".log"),
		MaxTime:   "1h",
		StartTime: time.Now(),
		Deadline:  deadline,
		Retry: &retryState{
			Attempt: 1, MaxAttempts: quotaRecoveryLimit, StartedAtMs: time.Now().UnixMilli(),
			ErrorMessage: "429 usage limit reached", QuotaResetAtMs: reset.UnixMilli(), RecoveryAttempt: 1,
		},
		captureDone: make(chan struct{}),
	}
}

func stopQuotaTestTimers(store *JobStore) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	for _, j := range store.jobs {
		j.mu.Lock()
		if j.quotaTimer != nil {
			j.quotaTimer.Stop()
		}
		if j.deadlineTimer != nil {
			j.deadlineTimer.Stop()
		}
		j.mu.Unlock()
	}
}

func TestFrameQuotaResetAtNeedsConfirmedFutureReset(t *testing.T) {
	now := time.Now()
	ms := func(d time.Duration) *float64 {
		v := float64(now.Add(d).UnixMilli())
		return &v
	}
	zero := 0.0
	yes, no := true, false
	cases := []struct {
		name  string
		frame rpcFrame
		want  bool
	}{
		{"failed end with future reset", rpcFrame{Type: "auto_retry_end", Success: &no, QuotaResetAtMs: ms(time.Hour)}, true},
		{"retry start with future reset", rpcFrame{Type: "auto_retry_start", QuotaResetAtMs: ms(time.Minute)}, true},
		{"recovered end", rpcFrame{Type: "auto_retry_end", Success: &yes, QuotaResetAtMs: ms(time.Hour)}, false},
		{"end without outcome", rpcFrame{Type: "auto_retry_end", QuotaResetAtMs: ms(time.Hour)}, false},
		{"explicit no reset", rpcFrame{Type: "auto_retry_end", Success: &no, QuotaResetAtMs: &zero}, false},
		{"reset already passed", rpcFrame{Type: "auto_retry_end", Success: &no, QuotaResetAtMs: ms(-time.Second)}, false},
		{"reset beyond the wait limit", rpcFrame{Type: "auto_retry_end", Success: &no, QuotaResetAtMs: ms(quotaWaitLimit + time.Minute)}, false},
		{"not a retry frame", rpcFrame{Type: "agent_end", Success: &no, QuotaResetAtMs: ms(time.Hour)}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := frameQuotaResetAt(tc.frame, now)
			if tc.want && got.UnixMilli() != int64(*tc.frame.QuotaResetAtMs) {
				t.Fatalf("reset = %v, want %v", got, int64(*tc.frame.QuotaResetAtMs))
			}
			if !tc.want && !got.IsZero() {
				t.Fatalf("reset = %v, want none", got)
			}
		})
	}
}

func TestPauseForQuotaRefusesJobsThatCannotContinue(t *testing.T) {
	now := time.Now()
	reset := now.Add(10 * time.Minute)
	eligible := func() *Job {
		return &Job{Status: "running", Steerable: true, SessionID: "s", Deadline: now.Add(time.Hour)}
	}
	j := eligible()
	if !j.pauseForQuotaLocked(reset, "429 usage limit reached", now) {
		t.Fatal("eligible job was not paused")
	}
	if r := j.Retry; r.RecoveryAttempt != 1 || r.Attempt != 1 || r.MaxAttempts != quotaRecoveryLimit || r.QuotaResetAtMs != reset.UnixMilli() || r.ErrorMessage != "429 usage limit reached" {
		t.Fatalf("recovery wait = %+v", r)
	}
	cases := []struct {
		name  string
		edit  func(*Job)
		reset time.Time
	}{
		{"no reset", func(*Job) {}, time.Time{}},
		{"not running", func(j *Job) { j.Status = "canceled" }, reset},
		{"no resumable session", func(j *Job) { j.SessionID = "" }, reset},
		{"agent backend", func(j *Job) { j.Backend = "devin" }, reset},
		{"print mode", func(j *Job) { j.Steerable = false }, reset},
		{"capture lost", func(j *Job) { j.CaptureError = "read failed" }, reset},
		{"budget spent", func(j *Job) { j.QuotaRecoveries = quotaRecoveryLimit }, reset},
		{"reset at the deadline", func(*Job) {}, now.Add(time.Hour)},
		{"reset beyond the wait limit", func(j *Job) { j.Deadline = time.Time{} }, now.Add(quotaWaitLimit + time.Minute)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			j := eligible()
			tc.edit(j)
			if j.pauseForQuotaLocked(tc.reset, "429", now) || j.Retry != nil {
				t.Fatalf("paused: %+v", j.Retry)
			}
		})
	}
}

func TestQuotaPauseNeedsProviderErrorAndConfirmedReset(t *testing.T) {
	future := time.Now().Add(time.Hour).UnixMilli()
	cases := []struct {
		name    string
		message map[string]any
		reset   any
	}{
		{"aborted turn", map[string]any{"role": "assistant", "stopReason": "aborted", "errorMessage": "Request was aborted", "content": []any{}}, future},
		{"explicit no reset", map[string]any{"role": "assistant", "stopReason": "error", "errorMessage": "429 usage limit reached", "content": []any{}}, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tempDir := newTestStores(t)
			childStdin, supervisorWrites := io.Pipe()
			supervisorReads, childStdout := io.Pipe()
			fake := newFakeRPCChild(childStdin, childStdout)
			defer childStdout.Close()
			defer childStdin.Close()
			logFile, err := os.Create(filepath.Join(tempDir, "sub_quota_negative.log"))
			if err != nil {
				t.Fatal(err)
			}
			defer logFile.Close()
			job := &Job{
				ID: "sub_quota_negative", PID: os.Getpid(), Status: "running", Steerable: true,
				SessionID: "quota-negative-session", StartTime: time.Now(), CWD: tempDir, LogPath: logFile.Name(),
			}
			job.rpc = startRPCChild(globalStore, job, supervisorWrites, supervisorReads, logFile, "do work")
			globalStore.add(job)
			fake.emit(map[string]any{"type": "ready"})
			fake.waitForCommand(t, "prompt")
			fake.emit(map[string]any{"type": "agent_start"})
			fake.emit(map[string]any{"type": "message_end", "message": tc.message})
			fake.emit(map[string]any{"type": "auto_retry_end", "success": false, "attempt": 3, "quotaResetAtMs": tc.reset})
			fake.emit(map[string]any{"type": "agent_end", "messages": []any{tc.message}})
			waitForJobStatus(t, job.ID, "error", 10*time.Second)
			job.mu.RLock()
			defer job.mu.RUnlock()
			if job.Retry != nil || job.QuotaRecoveries != 0 {
				t.Fatalf("job paused: retry=%+v recoveries=%d", job.Retry, job.QuotaRecoveries)
			}
		})
	}
}

func TestQuotaExhaustionPausesAndResumesTheSameJob(t *testing.T) {
	base := newTestStores(t)
	t.Cleanup(func() { stopQuotaTestTimers(globalStore) })
	dir := useQuotaTestChild(t, base, 1, 2500*time.Millisecond)
	res, receipt := callTool(t, handleRun, map[string]any{"prompt": "do the assignment", "model": "provider/model", "cwd": base, "steerable": true, "max_time": "10m"})
	if res.IsError {
		t.Fatalf("launch failed: %v", receipt)
	}
	job := globalStore.get(receipt["job_id"].(string))

	deadline := time.Now().Add(10 * time.Second)
	for {
		job.mu.RLock()
		released := job.quotaPausedLocked() && job.PID == 0
		job.mu.RUnlock()
		if released {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("job never released its worker for the quota reset")
		}
		time.Sleep(10 * time.Millisecond)
	}
	_, status := callTool(t, handleStatus, map[string]any{"job_id": job.ID})
	state, _ := status["retry_state"].(map[string]any)
	if status["status"] != "running" || state["recoveryAttempt"] != float64(1) || state["maxAttempts"] != float64(quotaRecoveryLimit) || status["quota_recoveries"] != nil {
		t.Fatalf("paused status = %v", status)
	}
	_, events := callTool(t, handleEvents, map[string]any{"job_id": job.ID})
	if events["stream_closed"] != false {
		t.Fatalf("paused capture reported closed: %v", events)
	}
	var persisted map[string]any
	for time.Now().Before(deadline) {
		data, _ := os.ReadFile(filepath.Join(base, "jobs", job.ID+".json"))
		persisted = nil
		json.Unmarshal(data, &persisted)
		if r, _ := persisted["retry_state"].(map[string]any); r["recoveryAttempt"] == float64(1) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if r, _ := persisted["retry_state"].(map[string]any); r["recoveryAttempt"] != float64(1) || persisted["status"] != "running" {
		t.Fatalf("recovery wait not persisted: %v", persisted)
	}

	waitForJobStatus(t, job.ID, "done", 20*time.Second)
	_, status = callTool(t, handleStatus, map[string]any{"job_id": job.ID})
	if status["quota_recoveries"] != float64(1) || status["retry_state"] != nil {
		t.Fatalf("finished status = %v", status)
	}
	job.mu.RLock()
	report, logPath := job.Report, job.LogPath
	job.mu.RUnlock()
	if report != "resumed and finished" {
		t.Fatalf("report = %q", report)
	}
	launches := quotaTestLines(t, filepath.Join(dir, "launches.log"), "quota-session ")
	if len(launches) != 2 || !strings.Contains(launches[1], "-r quota-session") {
		t.Fatalf("launches = %q", launches)
	}
	prompts := quotaTestLines(t, filepath.Join(dir, "prompts.log"), "quota-session ")
	if len(prompts) != 2 || prompts[1] != "quota-session "+quotaResumePrompt {
		t.Fatalf("prompts = %q", prompts)
	}
	capture, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(capture), "auto_retry_end") || !strings.Contains(string(capture), "resumed and finished") {
		t.Fatalf("capture lost a worker's frames:\n%s", capture)
	}
}

func TestQuotaRecoveryStopsAfterTwoContinuations(t *testing.T) {
	base := newTestStores(t)
	t.Cleanup(func() { stopQuotaTestTimers(globalStore) })
	dir := useQuotaTestChild(t, base, 3, time.Second)
	res, receipt := callTool(t, handleRun, map[string]any{"prompt": "do the assignment", "model": "provider/model", "cwd": base, "steerable": true, "max_time": "10m"})
	if res.IsError {
		t.Fatalf("launch failed: %v", receipt)
	}
	id := receipt["job_id"].(string)
	waitForJobStatus(t, id, "error", 30*time.Second)
	job := globalStore.get(id)
	job.mu.RLock()
	recoveries, report, retry := job.QuotaRecoveries, job.Report, job.Retry
	job.mu.RUnlock()
	if recoveries != quotaRecoveryLimit || retry != nil || !strings.Contains(report, "429 usage limit reached") {
		t.Fatalf("recoveries=%d retry=%+v report=%q", recoveries, retry, report)
	}
	if launches := quotaTestLines(t, filepath.Join(dir, "launches.log"), ""); len(launches) != 1+quotaRecoveryLimit {
		t.Fatalf("launches = %q", launches)
	}
}

func TestRestartRestoresQuotaWaits(t *testing.T) {
	base := t.TempDir()
	dir := useQuotaTestChild(t, base, 0, 0)
	dataDir, logsDir := filepath.Join(base, "jobs"), filepath.Join(base, "logs")
	for _, d := range []string{dataDir, logsDir} {
		if err := os.MkdirAll(d, 0755); err != nil {
			t.Fatal(err)
		}
	}
	dead := exec.Command("sh", "-c", "exit 0")
	if err := dead.Run(); err != nil {
		t.Fatal(err)
	}
	live := exec.Command("sleep", "60")
	if err := live.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		live.Process.Kill()
		live.Wait()
	})
	now := time.Now()
	past := now.Add(-time.Second).UnixMilli()
	write := func(id string, pid int, deadline time.Time, recoveryAttempt, recoveries int) {
		j := &Job{
			ID: id, SessionID: id + "-session", PID: pid, Status: "running", Steerable: true, CWD: base,
			LogPath: filepath.Join(logsDir, id+".log"), Model: "provider/model", ModelRequested: "provider/model",
			MaxTime: "1h", StartTime: now.Add(-time.Minute), Deadline: deadline, MetadataVersion: metadataVersion,
			QuotaRecoveries: recoveries,
			Retry: &retryState{
				Attempt: 3, MaxAttempts: 3, DelayMs: 1000, StartedAtMs: past - 1000,
				ErrorMessage: "429 usage limit reached", QuotaResetAtMs: past, RecoveryAttempt: recoveryAttempt,
			},
		}
		data, err := json.Marshal(j)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dataDir, id+".json"), data, 0644); err != nil {
			t.Fatal(err)
		}
	}
	later := now.Add(time.Hour)
	write("sub_paused", 0, later, 1, 0)
	write("sub_waiting", dead.Process.Pid, later, 0, 1)
	write("sub_live_waiting", live.Process.Pid, later, 0, 0)
	write("sub_live_paused", live.Process.Pid, later, 1, 0)
	write("sub_expired", 0, now.Add(-time.Second), 1, 0)
	write("sub_spent", dead.Process.Pid, later, 0, quotaRecoveryLimit)

	store, err := newJobStore(base)
	if err != nil {
		t.Fatal(err)
	}
	oldStore, oldSchedules := globalStore, globalSchedules
	globalStore, globalSchedules = store, nil
	t.Cleanup(func() { globalStore, globalSchedules = oldStore, oldSchedules })
	t.Cleanup(func() { drainTestJobs(t, store) })
	t.Cleanup(func() { stopQuotaTestTimers(store) })

	check := func(id string, want func(j *Job) bool) {
		t.Helper()
		j := store.get(id)
		j.mu.RLock()
		defer j.mu.RUnlock()
		if !want(j) {
			t.Fatalf("%s restored as status=%s exit=%d pid=%d retry=%+v recoveries=%d report=%q", id, j.Status, j.ExitCode, j.PID, j.Retry, j.QuotaRecoveries, j.Report)
		}
	}
	check("sub_paused", func(j *Job) bool { return j.quotaPausedLocked() && j.PID == 0 && !captureDrained(j) })
	check("sub_waiting", func(j *Job) bool { return j.quotaPausedLocked() && j.Retry.RecoveryAttempt == 2 && j.PID == 0 })
	check("sub_live_waiting", func(j *Job) bool {
		return j.Status == "running" && !j.quotaPausedLocked() && j.Retry != nil && j.PID == live.Process.Pid
	})
	check("sub_live_paused", func(j *Job) bool { return j.Status == "running" && j.Retry == nil && j.PID == live.Process.Pid })
	check("sub_expired", func(j *Job) bool {
		return j.Status == "error" && j.ExitCode == deadlineExpired && j.Report == "Agent deadline exceeded" && j.Retry == nil
	})
	check("sub_spent", func(j *Job) bool { return j.Status == "error" && j.ExitCode == -1 })

	store.resumeQuotaWaits()
	paused := store.get("sub_paused")
	go store.resumeAfterQuota(paused)
	go store.resumeAfterQuota(paused)
	waitForJobStatus(t, "sub_paused", "done", 20*time.Second)
	waitForJobStatus(t, "sub_waiting", "done", 20*time.Second)
	check("sub_paused", func(j *Job) bool { return j.QuotaRecoveries == 1 && j.Report == "resumed and finished" })
	check("sub_waiting", func(j *Job) bool { return j.QuotaRecoveries == 2 })
	for id, want := range map[string]int{"sub_paused": 1, "sub_waiting": 1, "sub_live_waiting": 0, "sub_live_paused": 0, "sub_expired": 0, "sub_spent": 0} {
		if got := len(quotaTestLines(t, filepath.Join(dir, "launches.log"), id+"-session ")); got != want {
			t.Fatalf("%s launched %d times, want %d", id, got, want)
		}
	}
	for _, prompt := range quotaTestLines(t, filepath.Join(dir, "prompts.log"), "") {
		if !strings.HasSuffix(prompt, " "+quotaResumePrompt) {
			t.Fatalf("restored job resumed with %q", prompt)
		}
	}
}

func TestCancelDropsQuotaWait(t *testing.T) {
	base := newTestStores(t)
	t.Cleanup(func() { stopQuotaTestTimers(globalStore) })
	marker := useLaunchMarker(t, base)
	job := pausedQuotaJob("sub_quota_cancel", base, time.Now().Add(time.Hour), time.Now().Add(2*time.Hour))
	globalStore.add(job)
	job.mu.Lock()
	globalStore.armQuotaResumeLocked(job)
	job.mu.Unlock()

	if _, err := steerJob(job.ID, "steer", "more work", nil, callerIdentity{}); err == nil || !strings.Contains(err.Error(), "paused until") {
		t.Fatalf("steer to a paused job: %v", err)
	}
	_, out := callTool(t, handleCancel, map[string]any{"job_id": job.ID})
	if out["canceled"] != true || out["status"] != "canceled" {
		t.Fatalf("cancel = %v", out)
	}

	globalStore.resumeAfterQuota(job)
	job.mu.RLock()
	defer job.mu.RUnlock()
	if job.Status != "canceled" || job.Retry != nil || job.quotaTimer != nil || !captureDrained(job) {
		t.Fatalf("status=%s retry=%+v timer=%v drained=%v", job.Status, job.Retry, job.quotaTimer != nil, captureDrained(job))
	}
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("a canceled job's continuation launched")
	}
}

func TestDeadlineEndsQuotaWait(t *testing.T) {
	base := newTestStores(t)
	t.Cleanup(func() { stopQuotaTestTimers(globalStore) })
	marker := useLaunchMarker(t, base)
	job := pausedQuotaJob("sub_quota_deadline", base, time.Now().Add(time.Hour), time.Now().Add(-time.Second))
	globalStore.add(job)
	job.mu.Lock()
	globalStore.armQuotaResumeLocked(job)
	job.mu.Unlock()

	globalStore.expireDeadline(job)
	globalStore.resumeAfterQuota(job)
	job.mu.RLock()
	defer job.mu.RUnlock()
	if job.ExitCode != deadlineExpired || job.Retry != nil || job.quotaTimer != nil || !captureDrained(job) {
		t.Fatalf("exit=%d retry=%+v timer=%v drained=%v", job.ExitCode, job.Retry, job.quotaTimer != nil, captureDrained(job))
	}
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("an expired job's continuation launched")
	}
}

func TestFailedQuotaResumeEndsTheJob(t *testing.T) {
	base := newTestStores(t)
	t.Cleanup(func() { stopQuotaTestTimers(globalStore) })
	marker := useLaunchMarker(t, base)
	job := pausedQuotaJob("sub_quota_unlaunchable", filepath.Join(base, "removed"), time.Now(), time.Now().Add(time.Hour))
	job.LogPath = filepath.Join(base, job.ID+".log")
	globalStore.add(job)

	globalStore.resumeAfterQuota(job)
	job.mu.RLock()
	defer job.mu.RUnlock()
	if job.Status != "error" || job.Retry != nil || job.QuotaRecoveries != 0 || !captureDrained(job) ||
		!strings.Contains(job.Report, "failed to launch") || !strings.Contains(job.Report, "does not exist") {
		t.Fatalf("status=%s retry=%+v recoveries=%d report=%q", job.Status, job.Retry, job.QuotaRecoveries, job.Report)
	}
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("omp launched without a working directory")
	}
}

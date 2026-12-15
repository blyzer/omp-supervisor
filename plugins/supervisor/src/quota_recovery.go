package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"slices"
	"time"
)

const (
	quotaRecoveryLimit = 2

	quotaWaitLimit = maxTimeLimit

	quotaResumePrompt = "The provider usage limit that interrupted this assignment has reset. Continue the assignment from where it stopped; do not redo work that is already complete."
)

type quotaResume struct {
	job     *Job
	attempt int
	logPath string
}

func frameQuotaResetAt(frame rpcFrame, now time.Time) time.Time {
	switch frame.Type {
	case "auto_retry_start":
	case "auto_retry_end":
		if frame.Success == nil || *frame.Success {
			return time.Time{}
		}
	default:
		return time.Time{}
	}
	latest := now.Add(quotaWaitLimit)
	var at time.Time
	if frame.QuotaResetAtMs == nil {
		at = stockQuotaResetAt(frame, now)
	} else if ms := *frame.QuotaResetAtMs; ms > float64(now.UnixMilli()) && ms <= float64(latest.UnixMilli()) {
		at = time.UnixMilli(int64(ms))
	}
	if !at.After(now) || at.After(latest) {
		return time.Time{}
	}
	return at
}

func (j *Job) quotaPausedLocked() bool {
	return j.Status == "running" && j.Retry.recovery()
}

func (j *Job) pauseForQuotaLocked(reset time.Time, cause string, now time.Time) bool {
	if reset.IsZero() || j.Status != "running" || j.Backend != "" || !j.Steerable || j.SessionID == "" ||
		j.CaptureError != "" || j.QuotaRecoveries >= quotaRecoveryLimit || reset.After(now.Add(quotaWaitLimit)) ||
		(!j.Deadline.IsZero() && !reset.Before(j.Deadline)) {
		return false
	}
	attempt := j.QuotaRecoveries + 1
	j.Retry = &retryState{
		Attempt:         attempt,
		MaxAttempts:     quotaRecoveryLimit,
		DelayMs:         max(0, reset.Sub(now).Milliseconds()),
		StartedAtMs:     now.UnixMilli(),
		ErrorMessage:    retryErrorMessage(cause),
		QuotaResetAtMs:  reset.UnixMilli(),
		RecoveryAttempt: attempt,
	}
	return true
}

func (j *Job) finishCaptureLocked() {
	if j.captureDone == nil {
		return
	}
	select {
	case <-j.captureDone:
	default:
		close(j.captureDone)
	}
}

func (j *Job) endQuotaWaitLocked() {
	if j.quotaTimer != nil {
		j.quotaTimer.Stop()
		j.quotaTimer = nil
	}
	j.Retry = nil
	if j.monitorDone == nil {
		j.finishCaptureLocked()
	}
}

func (s *JobStore) releasePausedWorkerLocked(j *Job) {
	if j.cancelFn != nil {
		j.cancelFn()
	}
	j.rpc, j.cmd, j.cancelFn, j.monitorDone = nil, nil, nil, nil
	j.PID = 0
	s.armQuotaResumeLocked(j)
}

func (s *JobStore) armQuotaResumeLocked(j *Job) {
	if j.quotaTimer != nil {
		j.quotaTimer.Stop()
	}
	j.quotaTimer = time.AfterFunc(time.Until(time.UnixMilli(j.Retry.QuotaResetAtMs)), func() { s.resumeAfterQuota(j) })
}

func (s *JobStore) resumeAfterQuota(j *Job) {
	attempt, err := s.launchQuotaResume(j)
	if err != nil {
		s.failQuotaResume(j, attempt, err)
	}
}

func (s *JobStore) launchQuotaResume(j *Job) (int, error) {

	continuationMu.Lock()
	defer continuationMu.Unlock()
	j.mu.Lock()
	if !j.quotaPausedLocked() || j.deadlinePassedLocked(time.Now()) {
		j.mu.Unlock()
		return 0, nil
	}
	resume := &quotaResume{job: j, attempt: j.Retry.RecoveryAttempt, logPath: j.LogPath}
	spec := j.continuationSpecLocked()
	caller := j.Caller
	j.mu.Unlock()

	if globalCrons != nil {
		release, ok := globalCrons.reserveQuotaSlot(j.ID)
		if !ok {
			return 0, nil
		}
		if release != nil {
			defer release()
		}
	}
	spec.Prompt = quotaResumePrompt
	spec.Caller = callerIdentity{Name: caller}
	spec.resume = resume
	_, err := startJob(spec)
	return resume.attempt, err
}

func (s *JobStore) attachQuotaResume(spec jobSpec, rules []modelRule, cmd *exec.Cmd, cancelFn context.CancelFunc, stdin io.WriteCloser, stdout io.ReadCloser, logFile, stderrFile *os.File) (*rpcChild, error) {
	j := spec.resume.job
	claimed, err := s.claimQuotaResume(j, spec.resume.attempt, cmd.Process.Pid, spec.Tools, rules)
	var child *rpcChild
	if err == nil {
		j.mu.Lock()
		if j.Status == "running" {
			j.cmd, j.cancelFn, j.monitorDone = cmd, cancelFn, make(chan struct{})
			child = startRPCChild(s, j, stdin, stdout, logFile, spec.Prompt)
			j.rpc = child
		} else {
			err = fmt.Errorf("job %s ended while its continuation launched", j.ID)
		}
		j.mu.Unlock()
	}
	if err == nil {
		return child, nil
	}
	stdin.Close()
	cancelFn()
	cmd.Wait()
	logFile.Close()
	stderrFile.Close()
	if claimed {
		j.mu.Lock()
		if j.Status == "running" && j.rpc == nil {
			s.endAfterQuotaLocked(j, fmt.Sprintf("The automatic continuation after the provider quota reset could not start: %v", err))
		} else {
			j.mu.Unlock()
		}
	}
	return nil, err
}

func (s *JobStore) claimQuotaResume(j *Job, attempt, pid int, tools []string, rules []modelRule) (claimed bool, err error) {
	j.mu.Lock()
	if !j.quotaPausedLocked() || j.Retry.RecoveryAttempt != attempt || j.deadlinePassedLocked(time.Now()) {
		j.mu.Unlock()
		return false, fmt.Errorf("job %s left its quota wait while its continuation launched", j.ID)
	}
	j.QuotaRecoveries, j.Retry, j.PID = attempt, nil, pid
	if j.quotaTimer != nil {
		j.quotaTimer.Stop()
		j.quotaTimer = nil
	}

	j.Tools = tools
	j.ModelRules = mergeModelRules(j.ModelRules, rules)
	j.mu.Unlock()
	if err := s.save(j); err != nil {
		return true, fmt.Errorf("persisting the continuation failed: %w", err)
	}
	return true, nil
}

func mergeModelRules(rules, added []modelRule) []modelRule {
	for _, rule := range added {
		if !slices.ContainsFunc(rules, func(r modelRule) bool {
			return r.Source == rule.Source && slices.Equal(r.Patterns, rule.Patterns) && slices.Equal(r.Routes, rule.Routes)
		}) {
			rules = append(rules, rule)
		}
	}
	return rules
}

func (s *JobStore) failQuotaResume(j *Job, attempt int, err error) {
	j.mu.Lock()
	if !j.quotaPausedLocked() || j.Retry.RecoveryAttempt != attempt {
		j.mu.Unlock()
		return
	}
	if j.deadlinePassedLocked(time.Now()) {
		j.mu.Unlock()
		s.expireDeadline(j)
		return
	}
	s.endAfterQuotaLocked(j, fmt.Sprintf("Provider quota exhausted (%s); the automatic continuation at its reset failed to launch: %s", j.Retry.ErrorMessage, sanitizeSecretString(err.Error())))
}

func (s *JobStore) endAfterQuotaLocked(j *Job, report string) {
	j.Status, j.ExitCode = "error", 1
	j.Report, j.reportPinned = report, true
	if j.EndTime.IsZero() {
		j.EndTime = time.Now()
	}
	j.endQuotaWaitLocked()
	j.mu.Unlock()
	log.Printf("job %s: %s", j.ID, report)
	s.save(j)
	armCompletionNotification(j)
	if globalSchedules != nil || globalCrons != nil {
		globalSchedules.onJobTerminal(j.ID)
	}
}

func (s *JobStore) restoreQuotaWait(j *Job) {
	now := time.Now()
	j.mu.Lock()
	r := j.Retry
	if j.Status != "running" || j.Backend != "" || r == nil || r.QuotaResetAtMs == 0 {
		j.mu.Unlock()
		return
	}
	switch {
	case isProcessAlive(j.PID):

		if !r.recovery() {
			j.mu.Unlock()
			return
		}
		j.Retry = nil
	case j.deadlinePassedLocked(now):
		message := j.deadlineMessageLocked()
		j.Status, j.ExitCode = "error", deadlineExpired
		if j.Report == "" {
			j.Report = message
		}
		j.deadlineMessage = message
		j.EndTime = now
		j.Retry = nil
	case r.recovery() || j.pauseForQuotaLocked(time.UnixMilli(r.QuotaResetAtMs), r.ErrorMessage, now):

		j.PID = 0
		j.captureDone = make(chan struct{})
	default:
		j.mu.Unlock()
		return
	}
	j.mu.Unlock()
	s.save(j)
}

func (s *JobStore) resumeQuotaWaits() {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, j := range s.jobs {
		j.mu.Lock()
		if j.quotaPausedLocked() {
			s.armQuotaResumeLocked(j)
		}
		j.mu.Unlock()
	}
}

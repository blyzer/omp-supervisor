package main

import (
	"fmt"
	"sync"
)

var continuationMu sync.Mutex

const continuationChainLimit = 200

func continueFinishedJob(jobID, mode, text string, source *PromptSource, caller callerIdentity) (map[string]any, error) {
	continuationMu.Lock()
	defer continuationMu.Unlock()

	tailID := jobID
	for hops := 0; ; hops++ {
		if hops > continuationChainLimit {
			return nil, fmt.Errorf("job %s continuation chain does not terminate after %d hops; refusing to follow corrupted linkage", jobID, continuationChainLimit)
		}
		tail := globalStore.get(tailID)
		if tail == nil {
			return nil, fmt.Errorf("job %q not found", tailID)
		}
		tail.mu.RLock()
		status := tail.Status
		alive := tail.aliveLocked()
		next := tail.ContinuedByJobID
		tail.mu.RUnlock()
		if status == "running" && !alive {
			status = "error"
		}
		if status == "running" {

			return steerJob(tailID, mode, text, source, caller)
		}
		if next == "" {
			break
		}
		tailID = next
	}

	tail := globalStore.get(tailID)
	tail.mu.RLock()
	if tail.SessionID == "" {
		status := tail.Status
		tail.mu.RUnlock()
		return nil, fmt.Errorf("job %s is %s and has no resumable OMP session (it ended before its session was created); start a fresh run instead", tailID, status)
	}
	spec := tail.continuationSpecLocked()
	tail.mu.RUnlock()
	spec.Prompt, spec.Source, spec.Caller = text, source, caller
	child, err := launchContinuation(tail, spec)
	if err != nil {
		return nil, err
	}

	child.mu.RLock()
	resp := map[string]any{
		"job_id":           child.ID,
		"id":               child.ID,
		"pid":              child.PID,
		"continued":        true,
		"continued_job_id": tailID,
		"mode":             mode,
		"status":           child.Status,
		"session_id":       child.SessionID,
		"log_path":         child.LogPath,
	}
	child.mu.RUnlock()
	if tailID != jobID {
		resp["requested_job_id"] = jobID
	}
	return resp, nil
}

func resumeOwnedJob(id string, request jobSpec) (*Job, error) {
	continuationMu.Lock()
	defer continuationMu.Unlock()
	tail := globalStore.get(id)
	if tail == nil {
		return nil, fmt.Errorf("job %q not found", id)
	}
	tail.mu.RLock()
	if tail.Backend != "" || tail.SessionID == "" || tail.SessionID != request.SessionID ||
		tail.Machine != request.Machine || !jobLinkedTo(tail, request.RootSessionID) {
		tail.mu.RUnlock()
		return nil, fmt.Errorf("job %s does not match the requested OMP session, machine and parent", id)
	}
	if tail.Status == "running" || tail.ContinuedByJobID != "" {
		tail.mu.RUnlock()
		return nil, fmt.Errorf("job %s is running or already continued", id)
	}
	spec := tail.continuationSpecLocked()
	tail.mu.RUnlock()
	spec.Prompt, spec.Source = request.Prompt, request.Source
	spec.ParentSessionID, spec.RootSessionID = request.ParentSessionID, request.RootSessionID
	spec.ParentAgentID, spec.ParentToolCallID = request.ParentAgentID, request.ParentToolCallID
	spec.NotifyOnCompletion, spec.CompletionTarget = request.NotifyOnCompletion, request.CompletionTarget
	spec.IdempotencyKey, spec.IdempotencyScope = request.IdempotencyKey, request.IdempotencyScope
	spec.Caller, spec.CallerModels = request.Caller, request.CallerModels
	return launchContinuation(tail, spec)
}

func (tail *Job) continuationSpecLocked() jobSpec {
	return jobSpec{
		Machine:            tail.Machine,
		RawModel:           tail.ModelRequested,
		Thinking:           tail.ThinkingRequested,
		CWD:                tail.CWD,
		MaxTime:            tail.MaxTime,
		Title:              tail.Title,
		SessionID:          tail.SessionID,
		Yolo:               tail.Yolo,
		Steerable:          tail.Steerable,
		Fallback:           tail.FallbackPolicy,
		ParentAgentID:      tail.ParentAgentID,
		NotifyOnCompletion: tail.NotifyOnCompletion,
		CompletionTarget:   tail.completionTargetLocked(),

		Tools:               append([]string(nil), tail.Tools...),
		MaxCost:             tail.MaxCost,
		InheritedModelRules: append([]modelRule(nil), tail.ModelRules...),
	}
}

func launchContinuation(tail *Job, spec jobSpec) (*Job, error) {
	tailID := tail.ID
	child, err := startJob(spec)
	if err != nil {
		return nil, fmt.Errorf("continuing job %s failed to launch: %v", tailID, err)
	}

	child.mu.Lock()
	child.ContinuedFromJobID = tailID
	child.mu.Unlock()
	globalStore.save(child)

	tail.mu.Lock()
	tail.ContinuedByJobID = child.ID
	tail.mu.Unlock()
	globalStore.save(tail)
	return child, nil
}

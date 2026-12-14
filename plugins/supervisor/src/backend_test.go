package main

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeBackend struct {
	mu        sync.Mutex
	status    string
	report    string
	events    []backendEvent
	spawned   []backendSpawnSpec
	steered   []string
	canceled  int
	refreshes int
}

func (f *fakeBackend) Kind() string                { return "fake" }
func (f *fakeBackend) PollInterval() time.Duration { return 5 * time.Millisecond }
func (f *fakeBackend) Models() []string            { return []string{"small"} }
func (f *fakeBackend) Inventories() []string       { return []string{"things"} }

func (f *fakeBackend) snap() backendSnapshot {
	return backendSnapshot{Status: f.status, Detail: "d-" + f.status, SessionID: "vendor-1", Model: "fake/small", Report: f.report,
		Fields: map[string]any{"url": "https://vendor.example.test/1"}, Usage: &backendUsage{Unit: "credit", Used: float64(f.refreshes)}}
}

func (f *fakeBackend) Spawn(_ context.Context, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.spawned = append(f.spawned, spec)
	return json.RawMessage(`{"n":0}`), f.snap(), nil
}

func (f *fakeBackend) Resume(ctx context.Context, _ string, spec backendSpawnSpec) (json.RawMessage, backendSnapshot, error) {
	return f.Spawn(ctx, spec)
}

func (f *fakeBackend) Refresh(context.Context, json.RawMessage) (json.RawMessage, backendSnapshot, []backendEvent, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refreshes++
	ev := f.events
	f.events = nil
	return json.RawMessage(`{"n":1}`), f.snap(), ev, nil
}

func (f *fakeBackend) Steer(_ context.Context, st json.RawMessage, msg string) (json.RawMessage, backendSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.steered = append(f.steered, msg)
	f.status = "running"
	return st, f.snap(), nil
}

func (f *fakeBackend) Result(_ context.Context, st json.RawMessage) (json.RawMessage, backendSnapshot, map[string]any, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return st, f.snap(), map[string]any{"links": []string{"https://pr.example.test/1"}}, nil
}

func (f *fakeBackend) Cancel(_ context.Context, st json.RawMessage) (json.RawMessage, backendSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.canceled++
	snap := f.snap()
	snap.Fields = map[string]any{"released": true}
	return st, snap, nil
}

func (f *fakeBackend) List(_ context.Context, what string, _ map[string]any) (any, error) {
	return []string{what + "-1"}, nil
}

func (f *fakeBackend) set(status, report string, events ...backendEvent) {
	f.mu.Lock()
	f.status, f.report = status, report
	f.events = append(f.events, events...)
	f.mu.Unlock()
}

func (f *fakeBackend) cancels() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.canceled
}

func setupFakeBackend(t *testing.T) (*fakeBackend, string) {
	t.Helper()
	fake := &fakeBackend{status: "running"}
	old := backendFactories["fake"]
	backendFactories["fake"] = func(string, map[string]any) (agentBackend, error) { return fake, nil }
	t.Cleanup(func() {
		if old == nil {
			delete(backendFactories, "fake")
		} else {
			backendFactories["fake"] = old
		}
		backendCacheMu.Lock()
		backendCache = map[string]agentBackend{}
		backendCacheMu.Unlock()
	})
	writeMachines(t, `{"cloud":{"kind":"fake","description":"Fake cloud"},"nyc2":{"sshHost":"farm","command":"runner","home":"/h"}}`)
	oldStore, oldSchedules := globalStore, globalSchedules
	base := t.TempDir()
	store, err := newJobStore(base)
	if err != nil {
		t.Fatal(err)
	}
	globalStore, globalSchedules = store, nil
	t.Cleanup(func() { globalStore, globalSchedules = oldStore, oldSchedules })
	return fake, base
}

func waitStatus(t *testing.T, id, want string) map[string]any {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, st := callTool(t, handleStatus, map[string]any{"job_id": id})
		if st["status"] == want {
			return st
		}
		if time.Now().After(deadline) {
			t.Fatalf("status = %v, want %s", st, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestBackendMachinesAreListedAndRouted(t *testing.T) {
	setupFakeBackend(t)
	_, out := callTool(t, handleMachines, map[string]any{})
	raw, _ := json.Marshal(out["machines"])
	if !strings.Contains(string(raw), `"id":"cloud"`) || !strings.Contains(string(raw), `"transport":"fake"`) {
		t.Fatalf("machines = %s", raw)
	}
	_, inv := callTool(t, handleMachines, map[string]any{"machine": "cloud"})
	if inv["kind"] != "fake" || inv["models"] == nil {
		t.Fatalf("inventory index = %v", inv)
	}
	_, inv = callTool(t, handleMachines, map[string]any{"machine": "cloud", "inventory": "things"})
	if items, _ := inv["items"].([]any); len(items) != 1 || items[0] != "things-1" {
		t.Fatalf("inventory = %v", inv)
	}
	_, models := callTool(t, handleModels, map[string]any{"machine": "cloud"})
	if models["kind"] != "fake" {
		t.Fatalf("models = %v", models)
	}
	if _, err := resolveRemoteMachine("cloud"); err == nil {
		t.Fatal("a backend machine must never resolve to an SSH target")
	}
	_, refused := callTool(t, handleRun, map[string]any{"machine": "cloud", "prompt": "p", "yolo": true})
	if !strings.Contains(refused["__error_text"].(string), "omp jobs only") {
		t.Fatalf("yolo on backend = %v", refused)
	}
}

func TestBackendJobLifecycle(t *testing.T) {
	fake, base := setupFakeBackend(t)
	_, run := callTool(t, handleRun, map[string]any{"machine": "cloud", "prompt": "do the thing\nmore", "model": "small", "options": map[string]any{"repos": []any{"o/r"}}})
	id, _ := run["job_id"].(string)
	if id == "" || run["status"] != "running" {
		t.Fatalf("run = %v", run)
	}
	if len(fake.spawned) != 1 || fake.spawned[0].Model != "small" || fake.spawned[0].Title != "do the thing" || fake.spawned[0].Options["options"] == nil {
		t.Fatalf("spawned = %+v", fake.spawned)
	}

	fake.set("done", "answer", backendEvent{ID: "e1", Role: "assistant", Text: "answer", Time: time.Unix(1, 0)})
	st := waitStatus(t, id, "done")
	if st["backend"] != "fake" || st["url"] != "https://vendor.example.test/1" || st["status_detail"] != "d-done" || st["session_id"] != "vendor-1" || st["usage"] == nil {
		t.Fatalf("status = %v", st)
	}
	_, ev := callTool(t, handleEvents, map[string]any{"job_id": id})
	raw, _ := json.Marshal(ev["events"])
	if !strings.Contains(string(raw), `message_end`) || !strings.Contains(string(raw), `answer`) || !strings.Contains(string(raw), `agent_end`) {
		t.Fatalf("events = %s", raw)
	}
	_, res := callTool(t, handleResult, map[string]any{"job_id": id})
	if res["report"] != "answer" || res["links"] == nil || res["status"] != "done" {
		t.Fatalf("result = %v", res)
	}

	_, steer := callTool(t, handleSteer, map[string]any{"job_id": id, "text": "again"})
	if steer["reopened"] != true || len(fake.steered) != 1 {
		t.Fatalf("steer = %v", steer)
	}
	waitStatus(t, id, "running")

	reloaded, err := newJobStore(base)
	if err != nil {
		t.Fatal(err)
	}
	if j := reloaded.get(id); j == nil || j.Status != "running" || j.Backend != "fake" || string(j.BackendState) == "" {
		t.Fatalf("reloaded = %+v", j)
	}

	_, c := callTool(t, handleCancel, map[string]any{"job_id": id})
	if c["status"] != "canceled" || c["canceled"] != true || fake.cancels() != 1 {
		t.Fatalf("cancel = %v cancels=%d", c, fake.cancels())
	}

	fake.set("done", "late")
	time.Sleep(30 * time.Millisecond)
	if _, st := callTool(t, handleStatus, map[string]any{"job_id": id}); st["status"] != "canceled" {
		t.Fatalf("after cancel status = %v", st)
	}
	if _, s2 := callTool(t, handleSteer, map[string]any{"job_id": id, "text": "x"}); s2["__error_text"] == nil {
		t.Fatalf("steer of a canceled job = %v", s2)
	}
}

type limitedBackend struct {
	*fakeBackend
	caps backendCaps
}

func (l limitedBackend) Capabilities() backendCaps { return l.caps }

func TestBackendCapabilitiesGateOperations(t *testing.T) {
	fake, _ := setupFakeBackend(t)
	limited := limitedBackend{fakeBackend: fake, caps: backendCaps{Events: true}}
	backendFactories["fake"] = func(string, map[string]any) (agentBackend, error) { return limited, nil }
	backendCacheMu.Lock()
	backendCache = map[string]agentBackend{}
	backendCacheMu.Unlock()

	_, out := callTool(t, handleMachines, map[string]any{})
	raw, _ := json.Marshal(out["machines"])
	if !strings.Contains(string(raw), `"modes":["new","",""],"steerableJobs":false`) || !strings.Contains(string(raw), `"backend":{"cancel":false,"events":true,"resume":false,"steer":false}`) {
		t.Fatalf("machines = %s", raw)
	}
	if _, inv := callTool(t, handleMachines, map[string]any{"machine": "cloud"}); inv["capabilities"] == nil {
		t.Fatalf("inventory index without capabilities: %v", inv)
	}
	_, refused := callTool(t, handleRun, map[string]any{"machine": "cloud", "prompt": "p", "session_id": "vendor-9"})
	if msg, _ := refused["__error_text"].(string); !strings.Contains(msg, "cannot resume") || len(fake.spawned) != 0 {
		t.Fatalf("resume on a no-resume backend = %v", refused)
	}

	_, run := callTool(t, handleRun, map[string]any{"machine": "cloud", "prompt": "p"})
	id := run["job_id"].(string)
	if _, s := callTool(t, handleSteer, map[string]any{"job_id": id, "text": "more"}); s["__error_text"] == nil || len(fake.steered) != 0 {
		t.Fatalf("steer on a no-steer backend = %v", s)
	}
	_, c := callTool(t, handleCancel, map[string]any{"job_id": id})
	if c["status"] != "canceled" || c["released"] != false || fake.cancels() != 0 {
		t.Fatalf("untrack cancel = %v cancels=%d", c, fake.cancels())
	}
	if _, st := callTool(t, handleStatus, map[string]any{"job_id": id}); st["status"] != "canceled" || st["status_detail"] != "untracked" || st["vendor_cancel"] == nil || st["url"] == nil {
		t.Fatalf("status after untrack = %v", st)
	}
}

func TestSelfHostedSteerModeReportsQueuedACPInput(t *testing.T) {
	for kind, want := range map[string]string{"acp": steerModeFollowUp, "grok-agent": steerModeFollowUp, "codex-app-server": steerModeTurn} {
		b, err := backendFactories[kind]("m", map[string]any{"command": []any{"agent-bin"}})
		if err != nil {
			t.Fatalf("%s: %v", kind, err)
		}
		caps := capabilitiesOf(b)
		if !caps.Steer || caps.SteerMode != want {
			t.Fatalf("%s caps = %+v, want steer with mode %q", kind, caps, want)
		}
		raw, _ := json.Marshal(caps)
		if !strings.Contains(string(raw), `"steerMode":"`+want+`"`) {
			t.Fatalf("%s caps json = %s", kind, raw)
		}
	}
}

func TestEveryBackendKindHasSpawnOptionAllowlist(t *testing.T) {
	for kind := range backendFactories {
		if kind == "fake" {
			continue
		}
		if _, ok := backendSpawnOptions[kind]; !ok {
			t.Errorf("backend kind %q has no backendSpawnOptions entry", kind)
		}
	}
}

func TestBackendDeadlineReleasesVendorJob(t *testing.T) {
	fake, _ := setupFakeBackend(t)
	_, run := callTool(t, handleRun, map[string]any{"machine": "cloud", "prompt": "p", "max_time": "1h"})
	id := run["job_id"].(string)

	job := globalStore.get(id)
	job.mu.Lock()
	job.deadlineTimer.Stop()
	job.Deadline = time.Now().Add(-time.Second)
	job.mu.Unlock()
	globalStore.expireDeadline(job)
	waitStatus(t, id, "error")

	deadline := time.Now().Add(5 * time.Second)
	for {
		_, st := callTool(t, handleStatus, map[string]any{"job_id": id})
		if st["released"] == true && fake.cancels() == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("deadline did not release the vendor job: %v", st)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

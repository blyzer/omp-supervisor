package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

const fallbackChildScript = `#!/bin/sh
printf '%s\n' "$@" > "$0.args"
for a in "$@"; do case "$a" in --config=*) cp "${a#--config=}" "$0.overlay";; esac; done
printf '{"type":"ready"}\n'
while IFS= read -r line; do
  id=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
  cmd=$(printf '%s' "$line" | sed -n 's/.*"type":"\([^"]*\)".*/\1/p')
  printf '{"type":"response","id":"%s","command":"%s","success":true}\n' "$id" "$cmd"
  case "$line" in
  *'"type":"prompt"'*)
    printf '{"type":"agent_start"}\n'
    printf '{"type":"message_end","message":{"role":"assistant","provider":"bifrost","model":"omp-gw/anthropic/claude-fable-5-2","stopReason":"error","content":[]}}\n'
    printf '{"type":"retry_fallback_applied","from":"bifrost/omp-gw/anthropic/claude-fable-5-2:high","reason":"402 quota"}\n'
    printf '{"type":"message_end","message":{"role":"assistant","provider":"bifrost","model":"omp-gw/factory-droid/gpt-6-luna-fast","stopReason":"stop","content":[{"type":"text","text":"working"}]}}\n'
    ;;
  esac
done
`

func launchFallbackChild(t *testing.T, args map[string]any) (*JobStore, *Job, string, map[string]any) {
	t.Helper()
	oldStore, oldSchedules := globalStore, globalSchedules
	base := t.TempDir()
	store, err := newJobStore(base)
	if err != nil {
		t.Fatal(err)
	}
	globalStore, globalSchedules = store, nil
	t.Cleanup(func() { globalStore, globalSchedules = oldStore, oldSchedules })
	bin := filepath.Join(base, "omp")
	if err := os.WriteFile(bin, []byte(fallbackChildScript), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("OMP_BIN", bin)
	t.Setenv("HOME", base)
	args["prompt"], args["cwd"], args["steerable"], args["max_time"] = "work", base, true, "20s"
	res, receipt := callTool(t, handleRun, args)
	if res.IsError {
		t.Fatalf("launch failed: %v", receipt)
	}
	job := store.get(receipt["job_id"].(string))
	t.Cleanup(func() {
		job.mu.RLock()
		pid := job.PID
		job.mu.RUnlock()
		killProcessGroup(pid)
		<-job.monitorDone
	})
	return store, job, bin, receipt
}

func TestConcreteModelJobStopsOnFallbackModel(t *testing.T) {
	_, job, bin, receipt := launchFallbackChild(t, map[string]any{"model": "bifrost/omp-gw/anthropic/claude-fable-5-2", "thinking": "high"})
	if receipt["fallback_policy"] != "none" {
		t.Fatalf("receipt fallback_policy = %v", receipt["fallback_policy"])
	}
	select {
	case <-job.monitorDone:
	case <-time.After(15 * time.Second):
		t.Fatal("job that switched to an unrequested model kept running")
	}
	var overlay map[string]any
	data, _ := os.ReadFile(bin + ".overlay")
	if json.Unmarshal(data, &overlay) != nil {
		t.Fatalf("child got no --config overlay: %q", data)
	}
	retry, _ := overlay["retry"].(map[string]any)
	if retry["modelFallback"] != false || retry["usageAwareFallback"] != false || retry["rateLimitWalksChain"] != false {
		t.Fatalf("overlay = %v", overlay)
	}
	if _, waitSet := retry["waitForUsageReset"]; waitSet {
		t.Fatalf("none must not pin waitForUsageReset: %v", overlay)
	}
	_, status := callTool(t, handleStatus, map[string]any{"job_id": job.ID})
	if status["status"] != "error" || status["termination_reason"] != "model_guard" {
		t.Fatalf("status = %v", status)
	}
	_, result := callTool(t, handleResult, map[string]any{"job_id": job.ID})
	report, _ := result["report"].(string)
	if result["exit_code"] != float64(modelGuardExit) || !strings.Contains(report, "gpt-6-luna-fast") || !strings.Contains(report, "bifrost/omp-gw/anthropic/claude-fable-5-2") {
		t.Fatalf("result = %v", result)
	}
}

func TestFallbackChainLetsTheJobRun(t *testing.T) {
	_, job, bin, _ := launchFallbackChild(t, map[string]any{"model": "bifrost/omp-gw/anthropic/claude-fable-5-2", "fallback": "chain"})
	deadline := time.Now().Add(10 * time.Second)
	for {
		job.mu.RLock()
		used := len(job.ModelsUsed)
		status := job.Status
		job.mu.RUnlock()
		if used > 0 {
			if status != "running" {
				t.Fatalf("chain job stopped: %s", status)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("fallback model never observed")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if _, err := os.Stat(bin + ".overlay"); err == nil {
		t.Fatal("chain job got a config overlay")
	}
}

func TestPlanFallback(t *testing.T) {
	list, err := planFallback("bifrost/omp-gw/anthropic/claude-fable-5-2:high", "bifrost/omp-gw/anthropic/claude-fable-5-2", "high", "bifrost/Opera/claude-fable-5-2:high, bifrost/anthropic/claude-fable-5-2")
	if err != nil {
		t.Fatal(err)
	}
	wantAllowed := []string{"bifrost/omp-gw/anthropic/claude-fable-5-2", "bifrost/Opera/claude-fable-5-2", "bifrost/anthropic/claude-fable-5-2"}
	if !reflect.DeepEqual(list.Allowed, wantAllowed) {
		t.Fatalf("allowed = %v", list.Allowed)
	}
	chains := list.Overlay["retry"].(map[string]any)["fallbackChains"].(map[string]any)
	if !reflect.DeepEqual(chains["bifrost/omp-gw/anthropic/claude-fable-5-2"], []string{"bifrost/Opera/claude-fable-5-2:high", "bifrost/anthropic/claude-fable-5-2"}) {
		t.Fatalf("chains = %v", chains)
	}
	if !reflect.DeepEqual(chains["bifrost/Opera/claude-fable-5-2"], []string{}) {
		t.Fatalf("listed entries must end the walk: %v", chains)
	}
	if role, _ := planFallback("@review", "@review", "", ""); role.Overlay != nil || role.Allowed != nil {
		t.Fatalf("role request changed: %+v", role)
	}
	if _, err := planFallback("p/m", "p/m", "", "@smol"); err == nil {
		t.Fatal("role entry accepted")
	}
}

func TestPlanFallbackRoleList(t *testing.T) {
	plan, err := planFallback("@review", "@review", "", "bifrost/omp-gw/anthropic/claude-opus-5-5, bifrost/Raycast/claude-opus-5-5")
	if err != nil {
		t.Fatal(err)
	}
	if plan.Policy != "bifrost/omp-gw/anthropic/claude-opus-5-5,bifrost/Raycast/claude-opus-5-5" {
		t.Fatalf("policy = %q", plan.Policy)
	}
	if plan.Allowed != nil {
		t.Fatalf("role list must not arm the model guard: %v", plan.Allowed)
	}
	retry := plan.Overlay["retry"].(map[string]any)
	if retry["modelFallback"] != true || retry["usageAwareFallback"] != false {
		t.Fatalf("overlay = %v", plan.Overlay)
	}
	chains := retry["fallbackChains"].(map[string]any)
	want := map[string]any{
		"review": []string{"bifrost/omp-gw/anthropic/claude-opus-5-5", "bifrost/Raycast/claude-opus-5-5"},
		"bifrost/omp-gw/anthropic/claude-opus-5-5": []string{},
		"bifrost/Raycast/claude-opus-5-5":          []string{},
	}
	if !reflect.DeepEqual(chains, want) {
		t.Fatalf("chains = %v, want %v", chains, want)
	}
}

func TestPlanFallbackDefaultList(t *testing.T) {
	for _, raw := range []string{"", "@default"} {
		plan, err := planFallback(raw, "", "", "bifrost/omp-gw/anthropic/claude-opus-5-5")
		if err != nil {
			t.Fatalf("raw %q: %v", raw, err)
		}
		chains := plan.Overlay["retry"].(map[string]any)["fallbackChains"].(map[string]any)
		want := map[string]any{
			"default": []string{"bifrost/omp-gw/anthropic/claude-opus-5-5"},
			"bifrost/omp-gw/anthropic/claude-opus-5-5": []string{},
		}
		if !reflect.DeepEqual(chains, want) {
			t.Fatalf("raw %q chains = %v, want %v", raw, chains, want)
		}
		if plan.Allowed != nil {
			t.Fatalf("raw %q armed the model guard: %v", raw, plan.Allowed)
		}
	}
}

func TestPlanFallbackRoleNoneAndChain(t *testing.T) {
	none, err := planFallback("@review", "@review", "", "none")
	if err != nil {
		t.Fatal(err)
	}
	retry := none.Overlay["retry"].(map[string]any)
	if retry["modelFallback"] != false || retry["usageAwareFallback"] != false || retry["rateLimitWalksChain"] != false {
		t.Fatalf("overlay = %v", none.Overlay)
	}
	if _, hasChains := retry["fallbackChains"]; hasChains {
		t.Fatalf("none must not write chains: %v", none.Overlay)
	}
	if _, waitSet := retry["waitForUsageReset"]; waitSet {
		t.Fatalf("none must not pin waitForUsageReset: %v", none.Overlay)
	}
	if none.Allowed != nil {
		t.Fatalf("role none armed the model guard: %v", none.Allowed)
	}
	chain, err := planFallback("@review", "@review", "", "chain")
	if err != nil {
		t.Fatal(err)
	}
	if chain.Overlay != nil || chain.Allowed != nil || chain.Policy != "chain" {
		t.Fatalf("role chain changed: %+v", chain)
	}
}

func TestPlanFallbackRoleListErrors(t *testing.T) {
	if _, err := planFallback("@review", "@review", "", "a/b, @smol"); err == nil {
		t.Fatal("role entry inside a role list accepted")
	}
	if _, err := planFallback("p/m", "p/m", "", "p/m:high, p/m"); err == nil {
		t.Fatal("list of only duplicates accepted")
	}
	if _, err := planFallback("@review", "@review", "", "review"); err == nil {
		t.Fatal("list repeating the role key accepted")
	}

	plan, err := planFallback("@review", "@review", "", "a/b, a/b:high, c/d")
	if err != nil {
		t.Fatal(err)
	}
	if plan.Policy != "a/b,c/d" {
		t.Fatalf("policy = %q", plan.Policy)
	}
	again, err := planFallback("@review", "@review", "", plan.Policy)
	if err != nil {
		t.Fatalf("policy %q did not round-trip: %v", plan.Policy, err)
	}
	if !reflect.DeepEqual(again.Overlay, plan.Overlay) {
		t.Fatalf("round-trip overlay = %v, want %v", again.Overlay, plan.Overlay)
	}
}

func TestGuardAcceptsRoutePrefixedAllowedModel(t *testing.T) {
	job := &Job{Status: "running", AllowedModels: []string{"anthropic/claude-fable-5-2"}, ModelResolved: "bifrost/omp-gw/anthropic/claude-fable-5-2"}
	if msg := job.guardModelLocked(); msg != "" {
		t.Fatalf("route prefix tripped the guard: %s", msg)
	}
	job.ModelsUsed = []string{"bifrost/omp-gw/anthropic/claude-opus-5-5"}
	if msg := job.guardModelLocked(); msg == "" {
		t.Fatal("another model passed the guard")
	}
}

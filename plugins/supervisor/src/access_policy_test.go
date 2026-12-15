package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/mark3labs/mcp-go/server"
)

func tokenDigest(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func writePolicy(t *testing.T, data string) {
	t.Helper()
	for _, name := range []string{"ops", "ci", "ro", "guest"} {
		data = strings.ReplaceAll(data, "{{"+name+"}}", tokenDigest("tok-"+name))
	}
	path := filepath.Join(t.TempDir(), "policy.json")
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SUPERVISOR_POLICY_FILE", path)
}

func policyServer(t *testing.T) *httptest.Server {
	t.Helper()
	ts := httptest.NewServer(server.NewStreamableHTTPServer(newSupervisorMCPServer(), server.WithStateLess(true), server.WithHTTPContextFunc(callerHTTPContext)))
	t.Cleanup(ts.Close)
	return ts
}

func mcpPost(t *testing.T, ts *httptest.Server, token, method string, params map[string]any) map[string]any {
	t.Helper()
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
	req, _ := http.NewRequest(http.MethodPost, ts.URL, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if token != "" {
		req.Header.Set("X-Supervisor-Caller-Token", token)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var out struct {
		Result map[string]any `json:"result"`
	}
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		t.Fatalf("%s: decode: %v", method, err)
	}
	return out.Result
}

func callAs(t *testing.T, ts *httptest.Server, token, tool string, args map[string]any) map[string]any {
	t.Helper()
	result := mcpPost(t, ts, token, "tools/call", map[string]any{"name": tool, "arguments": args})
	payload := map[string]any{}
	content, _ := result["content"].([]any)
	if len(content) == 0 {
		t.Fatalf("%s: no content in %v", tool, result)
	}
	text, _ := content[0].(map[string]any)["text"].(string)
	_ = json.Unmarshal([]byte(text), &payload)
	if isErr, _ := result["isError"].(bool); isErr {
		payload["__error_text"] = text
	}
	return payload
}

func listedTools(t *testing.T, ts *httptest.Server, token string) []string {
	t.Helper()
	result := mcpPost(t, ts, token, "tools/list", map[string]any{})
	var names []string
	tools, _ := result["tools"].([]any)
	for _, tool := range tools {
		names = append(names, tool.(map[string]any)["name"].(string))
	}
	sort.Strings(names)
	return names
}

func machineIDs(t *testing.T, payload map[string]any) []string {
	t.Helper()
	var ids []string
	list, _ := payload["machines"].([]any)
	for _, m := range list {
		ids = append(ids, m.(map[string]any)["id"].(string))
	}
	sort.Strings(ids)
	return ids
}

func errText(payload map[string]any) string {
	text, _ := payload["__error_text"].(string)
	return text
}

func stubDestinationPolicy(t *testing.T) {
	t.Helper()
	old := loadMachinePolicy
	loadMachinePolicy = func(context.Context, *remoteMachine) (*modelPolicy, error) { return nil, nil }
	machinePolicyMu.Lock()
	machinePolicyCache = map[string]machinePolicyEntry{}
	machinePolicyMu.Unlock()
	t.Cleanup(func() {
		loadMachinePolicy = old
		machinePolicyMu.Lock()
		machinePolicyCache = map[string]machinePolicyEntry{}
		machinePolicyMu.Unlock()
	})
}

const policyMachines = `{
	"cloud": {"kind": "fake", "policy": {"callers": ["ops", "ci"], "models": ["small"]}},
	"vault": {"kind": "fake", "policy": {"callers": ["ops"]}},
	"farm": {"sshHost": "farm", "command": "runner", "home": "/h", "policy": {"callers": ["ops"]}}
}`

const policyCallers = `{
	"callers": {
		"ops": {"token_sha256": ["{{ops}}"]},
		"ci": {"token_sha256": ["{{ci}}"], "machines": ["cloud", "control"], "models": {"control": ["anthropic/*"]}, "tools": ["read", "grep"]},
		"ro": {"token_sha256": ["{{ro}}"], "ops": ["spawn", "status", "result", "machines"]}
	},
	"anonymous": {"ops": ["machines"]}
}`

func TestMachinesListsOnlyLaunchTargetsOfTheCaller(t *testing.T) {
	setupFakeBackend(t)
	writeMachines(t, policyMachines)
	writePolicy(t, policyCallers)
	ts := policyServer(t)

	sees := func(token string) string {
		return "," + strings.Join(machineIDs(t, callAs(t, ts, token, "machines", nil)), ",") + ","
	}
	for _, tc := range []struct {
		token     string
		want, not []string
	}{
		{"tok-ops", []string{"cloud", "control", "farm", "vault"}, nil},
		{"tok-ci", []string{"cloud", "control"}, []string{"farm", "vault"}},
		{"", []string{"control"}, []string{"cloud", "farm", "vault"}},
	} {
		got := sees(tc.token)
		for _, id := range tc.want {
			if !strings.Contains(got, ","+id+",") {
				t.Fatalf("%q does not see %s: %s", tc.token, id, got)
			}
		}
		for _, id := range tc.not {
			if strings.Contains(got, ","+id+",") {
				t.Fatalf("%q sees %s it may not launch on: %s", tc.token, id, got)
			}
		}
	}
	if refused := callAs(t, ts, "tok-ci", "machines", map[string]any{"machine": "vault"}); !strings.Contains(errText(refused), "may not launch on machine vault") {
		t.Fatalf("ci read vault's inventory: %v", refused)
	}
}

func TestLaunchRefusedOnMachineOutsideCallerAccess(t *testing.T) {
	fake, _ := setupFakeBackend(t)
	writeMachines(t, policyMachines)
	writePolicy(t, policyCallers)
	ts := policyServer(t)

	refused := callAs(t, ts, "tok-ci", "run", map[string]any{"machine": "vault", "prompt": "p"})
	if !strings.Contains(errText(refused), "caller ci may not launch on machine vault") {
		t.Fatalf("ci launched on vault: %v", refused)
	}
	refused = callAs(t, ts, "tok-unknown", "run", map[string]any{"machine": "cloud", "prompt": "p", "model": "small"})
	if !strings.Contains(errText(refused), "anonymous (unrecognized caller token) may not use run") {
		t.Fatalf("an unrecognized token launched: %v", refused)
	}
	fake.mu.Lock()
	spawned := len(fake.spawned)
	fake.mu.Unlock()
	if spawned != 0 {
		t.Fatalf("refused launches reached the vendor %d times", spawned)
	}
	ok := callAs(t, ts, "tok-ops", "run", map[string]any{"machine": "vault", "prompt": "p"})
	if errText(ok) != "" || ok["job_id"] == nil {
		t.Fatalf("ops launch on vault: %v", ok)
	}
	waitStatus(t, ok["job_id"].(string), "running")
}

func TestLaunchRefusedForModelOutsideMachinePolicy(t *testing.T) {
	setupFakeBackend(t)
	writeMachines(t, policyMachines)
	writePolicy(t, policyCallers)
	ts := policyServer(t)

	refused := callAs(t, ts, "tok-ops", "run", map[string]any{"machine": "cloud", "prompt": "p", "model": "large"})
	if !strings.Contains(errText(refused), "model large is outside machines.json policy.models of cloud") {
		t.Fatalf("large ran on cloud: %v", refused)
	}
	refused = callAs(t, ts, "tok-ops", "run", map[string]any{"machine": "cloud", "prompt": "p"})
	if !strings.Contains(errText(refused), "cannot be checked") {
		t.Fatalf("the vendor default ran unchecked on cloud: %v", refused)
	}
	ok := callAs(t, ts, "tok-ops", "run", map[string]any{"machine": "cloud", "prompt": "p", "model": "small"})
	if errText(ok) != "" {
		t.Fatalf("small on cloud: %v", ok)
	}
}

func TestOpsPolicyHidesAndRefusesTools(t *testing.T) {
	setupFakeBackend(t)
	writeMachines(t, policyMachines)
	writePolicy(t, policyCallers)
	ts := policyServer(t)

	if got := strings.Join(listedTools(t, ts, "tok-ro"), ","); got != "capabilities,machines,result,run,status" {
		t.Fatalf("ro lists %s", got)
	}
	if refused := callAs(t, ts, "tok-ro", "cancel", map[string]any{"job_id": "sub_x"}); !strings.Contains(errText(refused), "caller ro may not use cancel") {
		t.Fatalf("ro canceled: %v", refused)
	}
	if refused := callAs(t, ts, "tok-ro", "cron", map[string]any{"action": "list"}); !strings.Contains(errText(refused), "may not use cron:list") {
		t.Fatalf("ro listed crons: %v", refused)
	}
	if got := len(listedTools(t, ts, "tok-ops")); got != len(supervisorToolNames) {
		t.Fatalf("ops lists %d tools, want all %d", got, len(supervisorToolNames))
	}
	if got := strings.Join(listedTools(t, ts, ""), ","); got != "machines" {
		t.Fatalf("anonymous lists %s", got)
	}
}

func TestBrokenPolicyRefusesEveryTool(t *testing.T) {
	setupFakeBackend(t)
	writeMachines(t, policyMachines)
	writePolicy(t, `{"callers": {"ops": {"token_sha256": ["not-a-digest"]}}}`)
	ts := policyServer(t)
	if refused := callAs(t, ts, "tok-ops", "machines", nil); !strings.Contains(errText(refused), "every Supervisor tool is refused") {
		t.Fatalf("a broken policy let machines through: %v", refused)
	}
	if got := listedTools(t, ts, "tok-ops"); len(got) != 0 {
		t.Fatalf("a broken policy lists %v", got)
	}
}

func TestToolCapBecomesTheJobsToolsAndRefusesMore(t *testing.T) {
	dir := t.TempDir()
	newTestStores(t)
	writeMachines(t, `{}`)
	writePolicy(t, policyCallers)
	stubDestinationPolicy(t)
	fakeOmp(t, dir, "0")
	ts := policyServer(t)

	refused := callAs(t, ts, "tok-ci", "run", map[string]any{"prompt": "p", "model": "anthropic/claude-a", "cwd": dir, "tools": []any{"bash"}})
	if !strings.Contains(errText(refused), "tool bash is outside the job tool cap") {
		t.Fatalf("ci ran bash: %v", refused)
	}
	ok := callAs(t, ts, "tok-ci", "run", map[string]any{"prompt": "p", "model": "anthropic/claude-a", "cwd": dir})
	if errText(ok) != "" {
		t.Fatalf("capped launch: %v", ok)
	}
	waitForJobSettled(t, ok["job_id"].(string))
	argv, _ := os.ReadFile(filepath.Join(dir, "argv.log"))
	if !strings.Contains(string(argv), "--tools=read,grep") {
		t.Fatalf("the capped job ran without --tools: %s", argv)
	}
}

func TestCallerModelPolicyRefusesLaunchOutsideIt(t *testing.T) {
	dir := t.TempDir()
	newTestStores(t)
	writeMachines(t, `{}`)
	stubDestinationPolicy(t)
	fakeOmp(t, dir, "0")
	callerPolicy := map[string]any{"mode": "enforce", "models": map[string]any{"anthropic/claude-a": []any{"high"}}, "routes": []any{"bifrost/omp-gw/"}}

	_, refused := callTool(t, handleRun, map[string]any{"prompt": "p", "model": "openai/gpt-z", "cwd": dir, "caller_model_policy": callerPolicy})
	if !strings.Contains(errText(refused), "refused by the caller's modelPolicy") {
		t.Fatalf("a model outside the caller's policy ran: %v", refused)
	}
	_, refused = callTool(t, handleRun, map[string]any{"prompt": "p", "model": "anthropic/claude-a:low", "cwd": dir, "caller_model_policy": callerPolicy})
	if !strings.Contains(errText(refused), "effort low is not allowed") {
		t.Fatalf("an effort outside the caller's policy ran: %v", refused)
	}
	_, ok := callTool(t, handleRun, map[string]any{"prompt": "p", "model": "bifrost/omp-gw/anthropic/claude-a:high", "cwd": dir, "caller_model_policy": callerPolicy})
	if errText(ok) != "" {
		t.Fatalf("a routed model inside the caller's policy: %v", ok)
	}
	waitForJobSettled(t, ok["job_id"].(string))
	if _, err := os.Stat(filepath.Join(dir, "argv.log")); err != nil {
		t.Fatalf("the allowed launch never started omp: %v", err)
	}
}

func TestCallerModelPolicyCoversBackendModels(t *testing.T) {
	setupFakeBackend(t)
	callerPolicy := map[string]any{"models": map[string]any{"fake/small": []any{}}}
	_, refused := callTool(t, handleRun, map[string]any{"machine": "cloud", "prompt": "p", "model": "large", "caller_model_policy": callerPolicy})
	if !strings.Contains(errText(refused), "refused by the caller's modelPolicy") {
		t.Fatalf("a backend model outside the caller's policy ran: %v", refused)
	}
	_, ok := callTool(t, handleRun, map[string]any{"machine": "cloud", "prompt": "p", "model": "small", "caller_model_policy": callerPolicy})
	if errText(ok) != "" {
		t.Fatalf("a backend model inside the caller's policy: %v", ok)
	}
}

func TestBackendSpawnOptionsAreValidated(t *testing.T) {
	fake, _ := setupFakeBackend(t)
	backendSpawnOptions["fake"] = []string{"repo", "branch"}
	t.Cleanup(func() { delete(backendSpawnOptions, "fake") })
	writeMachines(t, `{"cloud": {"kind": "fake", "policy": {"options": ["repo"]}}, "remote-host": {"sshHost": "farm", "command": "runner", "home": "/h"}}`)

	_, refused := callTool(t, handleRun, map[string]any{"machine": "cloud", "prompt": "p", "options": map[string]any{"repos": []any{"a/b"}}})
	if !strings.Contains(errText(refused), "unknown spawn option repos") {
		t.Fatalf("an unknown option reached the vendor: %v", refused)
	}
	_, refused = callTool(t, handleRun, map[string]any{"machine": "cloud", "prompt": "p", "options": map[string]any{"branch": "dev"}})
	if !strings.Contains(errText(refused), "spawn option branch is not allowed on machine cloud") {
		t.Fatalf("a policy-excluded option reached the vendor: %v", refused)
	}
	_, refused = callTool(t, handleRun, map[string]any{"machine": "remote-host", "prompt": "p", "options": map[string]any{"repo": "a/b"}})
	if !strings.Contains(errText(refused), "options apply to agent backend machines only") {
		t.Fatalf("options on an omp host: %v", refused)
	}
	_, ok := callTool(t, handleRun, map[string]any{"machine": "cloud", "prompt": "p", "options": map[string]any{"repo": "a/b"}})
	if errText(ok) != "" {
		t.Fatalf("an allowed option: %v", ok)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.spawned) != 1 {
		t.Fatalf("vendor spawns = %d, want only the allowed one", len(fake.spawned))
	}
}

func TestBackendWithoutToolRestrictionRefusesToolCap(t *testing.T) {
	fake, _ := setupFakeBackend(t)
	writeMachines(t, `{"cloud": {"kind": "fake", "policy": {"tools": ["read"]}}}`)
	_, refused := callTool(t, handleRun, map[string]any{"machine": "cloud", "prompt": "p"})
	if !strings.Contains(errText(refused), "cannot restrict the tools a job uses") {
		t.Fatalf("a tool cap was ignored on a backend: %v", refused)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.spawned) != 0 {
		t.Fatal("the capped job reached the vendor")
	}
}

func TestCallerTokenPassesTheMCPBearerGate(t *testing.T) {
	writePolicy(t, policyCallers)
	auth := &registryAuth{}
	handler, required, err := gateMCPHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }), "required", "0.0.0.0", auth)
	if err != nil || !required {
		t.Fatalf("gate: %v %v", required, err)
	}
	for _, tc := range []struct {
		header, value string
		want          int
	}{
		{"X-Supervisor-Caller-Token", "tok-ci", http.StatusNoContent},
		{"Authorization", "Bearer tok-ops", http.StatusNoContent},
		{"X-Supervisor-Caller-Token", "tok-nobody", http.StatusUnauthorized},
	} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/mcp", nil)
		req.Header.Set(tc.header, tc.value)
		handler.ServeHTTP(rec, req)
		if rec.Code != tc.want {
			t.Fatalf("%s %s: status %d, want %d", tc.header, tc.value, rec.Code, tc.want)
		}
	}
}

func TestCronAndScheduleCheckTheirCaller(t *testing.T) {
	setupFakeBackend(t)
	writeMachines(t, policyMachines)
	writePolicy(t, policyCallers)
	dir := t.TempDir()
	crons, err := newCronStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	old := globalCrons
	globalCrons = crons
	t.Cleanup(func() { globalCrons = old })
	ts := policyServer(t)

	refused := callAs(t, ts, "tok-ci", "cron", map[string]any{"action": "create", "prompt": "p", "schedule": "every 1h", "machine": "farm"})
	if !strings.Contains(errText(refused), "caller ci may not launch on machine farm") {
		t.Fatalf("ci created a cron on farm: %v", refused)
	}
	created := callAs(t, ts, "tok-ops", "cron", map[string]any{"action": "create", "prompt": "p", "schedule": "every 1h", "machine": "farm"})
	if errText(created) != "" {
		t.Fatalf("ops cron on farm: %v", created)
	}
	refused = callAs(t, ts, "tok-ci", "cron", map[string]any{"action": "run", "cron_id": created["cron_id"]})
	if !strings.Contains(errText(refused), "caller ci may not launch on machine farm") {
		t.Fatalf("ci ran ops' cron on farm: %v", refused)
	}

	job := callAs(t, ts, "tok-ops", "run", map[string]any{"machine": "vault", "prompt": "p"})
	if errText(job) != "" {
		t.Fatalf("ops run on vault: %v", job)
	}
	refused = callAs(t, ts, "tok-ci", "schedule", map[string]any{"job_id": job["job_id"], "prompt": "next"})
	if !strings.Contains(errText(refused), "caller ci may not launch on machine vault") {
		t.Fatalf("ci queued a follow-up on vault: %v", refused)
	}
}

func TestModelGuardStopsAModelOutsideItsRules(t *testing.T) {
	job := &Job{Status: "running", ModelRules: []modelRule{{Source: "the caller's modelPolicy", Patterns: []string{"anthropic/claude-a"}, Routes: []string{"bifrost/omp-gw/"}}}}
	job.ModelResolved = "bifrost/omp-gw/anthropic/claude-a"
	if msg := job.guardModelLocked(); msg != "" {
		t.Fatalf("an allowed routed model tripped the guard: %s", msg)
	}
	job.ModelsUsed = []string{"bifrost/omp-gw/anthropic/claude-a", "openai/gpt-z"}
	if msg := job.guardModelLocked(); !strings.Contains(msg, "openai/gpt-z answered, but the caller's modelPolicy allows only anthropic/claude-a") {
		t.Fatalf("a fallback outside the rules ran on: %q", msg)
	}
}

func TestRoleResolvesThroughDestinationOrDefersToTheGuard(t *testing.T) {
	writeMachines(t, `{}`)
	check := launchCheck{
		Machine: "control", Selector: "@task",
		Policy: &machinePolicy{Models: []string{"anthropic/*"}},
	}
	check.Role = func(string) (string, bool) { return "openai/gpt-z", true }
	if _, err := authorizeLaunch(check); err == nil || !strings.Contains(err.Error(), "@task (openai/gpt-z) is outside") {
		t.Fatalf("a role resolving outside the machine's models ran: %v", err)
	}
	check.Role = func(string) (string, bool) { return "", false }
	grant, err := authorizeLaunch(check)
	if err != nil || len(grant.ModelRules) != 1 || !grant.ModelRules[0].admits("anthropic/claude-a") || grant.ModelRules[0].admits("openai/gpt-z") {
		t.Fatalf("an unresolved role must run under the guard: %+v %v", grant, err)
	}
	check.Policy = &machinePolicy{Models: []string{"@task"}}
	if grant, err = authorizeLaunch(check); err != nil || len(grant.ModelRules) != 0 {
		t.Fatalf("a listed role is allowed as configured: %+v %v", grant, err)
	}
}

func TestCanonicalModelRunsThroughTheDestinationRoute(t *testing.T) {
	dir := t.TempDir()
	newTestStores(t)
	writeMachines(t, `{}`)
	stubDestinationPolicy(t)
	loadMachinePolicy = func(context.Context, *remoteMachine) (*modelPolicy, error) {
		return &modelPolicy{Configured: true, Mode: "enforce", Models: []policyModel{
			{ID: "anthropic/claude-a", Route: "bifrost/omp-gw/anthropic/claude-a", Efforts: []string{"high"}, Available: true},
			{ID: "devin/swe", Route: "bifrost/omp-gw/devin/swe", Efforts: []string{"max"}, Available: true},
		}}, nil
	}
	fakeOmp(t, dir, "0")
	_, payload := callTool(t, handleRun, map[string]any{"prompt": "p", "model": "anthropic/claude-a:high", "fallback": "devin/swe:max", "cwd": dir})
	if errText(payload) != "" {
		t.Fatalf("an in-policy canonical id was refused: %v", payload)
	}
	waitForJobSettled(t, payload["job_id"].(string))
	argv, err := os.ReadFile(filepath.Join(dir, "argv.log"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(argv), "bifrost/omp-gw/anthropic/claude-a") {
		t.Fatalf("the destination did not get its route for the canonical id: %s", argv)
	}
	overlay, err := os.ReadFile(globalStore.get(payload["job_id"].(string)).LogPath + ".config.json")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(overlay), "bifrost/omp-gw/devin/swe:max") {
		t.Fatalf("the fallback entry kept its canonical id: %s", overlay)
	}
}

func TestReviewFixesCloseBypasses(t *testing.T) {
	setupFakeBackend(t)
	backendSpawnOptions["fake"] = []string{"secret_env"}
	t.Cleanup(func() { delete(backendSpawnOptions, "fake") })

	writeMachines(t, `{"cloud": {"kind": "fake", "policy": {"options": []}}}`)
	_, refused := callTool(t, handleRun, map[string]any{"machine": "cloud", "prompt": "p", "secret_env": []any{"HOST_VAR"}})
	if !strings.Contains(errText(refused), "pass the secret_env spawn option inside options") {
		t.Fatalf("a top-level option skipped the option checks: %v", refused)
	}

	if modelPatternMatch("anthropic/*", "gpt-5", nil) || !modelPatternMatch("anthropic/claude-sonnet-5-5", "claude-sonnet-5-5", nil) {
		t.Fatal("a slashless vendor id must match only a literal trailing id")
	}

	check := launchCheck{Machine: "control", Selector: "@task", Fallback: "openai/gpt-5", Policy: &machinePolicy{Models: []string{"@task", "anthropic/*"}}}
	if _, err := authorizeLaunch(check); err == nil || !strings.Contains(err.Error(), "fallback model openai/gpt-5 is outside") {
		t.Fatalf("a listed role carried an unlisted fallback: %v", err)
	}

	writeMachines(t, `{"cloud": {"kind": "fake"}}`)
	_, ok := callTool(t, handleRun, map[string]any{"machine": "cloud", "prompt": "p", "caller_model_policy": map[string]any{"models": map[string]any{"fake/small": []any{}}}})
	if errText(ok) != "" {
		t.Fatalf("a vendor default without any administrator model rule was refused: %v", ok)
	}

	writePolicy(t, `{"callers": {"ops": {"token_sha256": ["{{ops}}"]}}}`)
	if err := preflightLaunch(jobSpec{Machine: "cloud", Prompt: "p", Caller: callerIdentity{Name: "gone"}}); err == nil || !strings.Contains(err.Error(), "caller gone is no longer configured") {
		t.Fatalf("a removed caller's stored launch ran: %v", err)
	}
}

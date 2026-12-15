package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestCapabilitiesThroughMCP(t *testing.T) {
	_, dir := setupFakeBackend(t)
	writePolicy(t, strings.Replace(policyCallers, `"spawn", "status"`, `"capabilities", "spawn", "status"`, 1))
	ts := policyServer(t)
	if got := callAs(t, ts, "", "capabilities", nil); !strings.Contains(errText(got), "may not use capabilities") {
		t.Fatalf("unexpected anonymous access: %v", got)
	}
	newTestIdempotency(t, dir)
	globalIdempotency = nil
	t.Setenv("SUPERVISOR_CALLBACK_WEBHOOKS", "invalid")
	query := func() map[string]any { return callAs(t, ts, "tok-ro", "capabilities", map[string]any{}) }
	got := query()
	if got["protocolVersion"] != float64(1) {
		t.Fatalf("bad response: %v", got)
	}
	ops := got["operations"].(map[string]any)
	run := ops["run"].(map[string]any)
	schedule := ops["schedule"].(map[string]any)
	if run["allowed"] != true || run["ready"] != true || run["idempotency_key"] != false || schedule["allowed"] != false || schedule["ready"] != false || got["completion"].(map[string]any)["callback_webhooks_configured"] != false {
		t.Fatalf("bad readiness: %v", got)
	}
	newTestIdempotency(t, dir)
	globalSchedules = &ScheduleStore{}
	t.Setenv("SUPERVISOR_CALLBACK_WEBHOOKS", `[{"id":"fabric-steps","url":"http://127.0.0.1/private-endpoint","key":"private-key"}]`)
	got = callAs(t, ts, "tok-ops", "capabilities", map[string]any{})
	for _, op := range []string{"run", "schedule"} {
		if got["operations"].(map[string]any)[op].(map[string]any)["idempotency_key"] != true {
			t.Fatalf("missing idempotency: %v", got)
		}
	}
	data, _ := json.Marshal(got)
	if got["completion"].(map[string]any)["callback_webhooks_configured"] != true || strings.Contains(string(data), "private-") || strings.Contains(string(data), "fabric-steps") {
		t.Fatalf("bad callback summary: %s", data)
	}
}

func TestCapabilityActionScopes(t *testing.T) {
	setupFakeBackend(t)
	writePolicy(t, `{"anonymous":{"ops":["capabilities","cron:list","result"]}}`)
	got := callAs(t, policyServer(t), "", "capabilities", map[string]any{})
	ops := got["operations"].(map[string]any)
	actions := ops["cron"].(map[string]any)["actions"].(map[string]any)
	if actions["list"] != true || actions["create"] != false || ops["cancel"].(map[string]any)["allowed"] != false || ops["result"].(map[string]any)["allowed"] != true || got["implementation"].(map[string]any)["distribution"] != "blyzer" {
		t.Fatalf("unexpected discovery: %v", got)
	}
}
func TestCapabilitiesReportDurableLaunchSupportPerCaller(t *testing.T) {
	dir := newTestStores(t)
	newTestIdempotency(t, dir)
	writePolicy(t, policyCallers)
	t.Setenv("SUPERVISOR_CALLBACK_WEBHOOKS", `[{"id":"fabric-steps","url":"http://127.0.0.1/private-hook","key":"k"}]`)
	ts := policyServer(t)

	got := callAs(t, ts, "tok-ro", "capabilities", map[string]any{})
	ops, _ := got["operations"].(map[string]any)
	run, _ := ops["run"].(map[string]any)
	schedule, _ := ops["schedule"].(map[string]any)
	completion, _ := got["completion"].(map[string]any)
	if got["protocolVersion"] != float64(1) ||
		run["allowed"] != true || run["ready"] != true || run["idempotency_key"] != true ||
		schedule["allowed"] != false || schedule["ready"] != true ||
		completion["notify_on_completion"] != true || completion["completion_target"] != true ||
		completion["agent_targets"] != false || completion["callback_webhooks_configured"] != true {
		t.Fatalf("capabilities for a run-only caller without the prompt op = %v", got)
	}
	data, _ := json.Marshal(got)
	if strings.Contains(string(data), "fabric-steps") || strings.Contains(string(data), "private-hook") {
		t.Fatalf("capabilities disclosed webhook configuration: %s", data)
	}

	if refused := callAs(t, ts, "", "capabilities", map[string]any{}); !strings.Contains(errText(refused), "may not use capabilities") {
		t.Fatalf("anonymous capabilities = %v", refused)
	}

	globalIdempotency = nil
	got = callAs(t, ts, "tok-ops", "capabilities", map[string]any{})
	for _, op := range []string{"run", "schedule"} {
		row := got["operations"].(map[string]any)[op].(map[string]any)
		if row["allowed"] != true || row["ready"] != true || row["idempotency_key"] != false {
			t.Fatalf("%s without an idempotency store = %v", op, row)
		}
	}
}

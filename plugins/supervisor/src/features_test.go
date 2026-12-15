package main

import (
	"strings"
	"testing"
)

func TestDisabledHubServices(t *testing.T) {
	if _, err := parseDisabledServices("crno"); err == nil {
		t.Fatal("accepted typo")
	}
	old := disabledServices
	t.Cleanup(func() { disabledServices = old })
	disabledServices, _ = parseDisabledServices("cron, schedule, callbacks")
	writePolicy(t, policyCallers)
	ts := policyServer(t)
	tools := "," + strings.Join(listedTools(t, ts, "tok-ops"), ",") + ","
	if strings.Contains(tools, ",cron,") || strings.Contains(tools, ",schedule,") || !strings.Contains(tools, ",run,") {
		t.Fatal(tools)
	}
	if validateCompletionNotification(true, "fabric", callerIdentity{}) == nil {
		t.Fatal("accepted callback")
	}
	got := callAs(t, ts, "tok-ops", "capabilities", map[string]any{})
	services := got["services"].(map[string]any)
	if services["cron"] != false || services["idempotency"] != true {
		t.Fatal(got)
	}
}

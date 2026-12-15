package main

import (
	"context"

	"github.com/mark3labs/mcp-go/mcp"
)

// Results describe hub readiness and operation permissions. Target-specific
// restrictions are still checked by the launch handlers.
func handleCapabilities(ctx context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	policy, err := loadAccessPolicy()
	if err != nil {
		return mcp.NewToolResultError("cannot read hub access policy"), nil
	}
	var rule *callerRule
	if policy != nil {
		rule = policy.ruleFor(policy.resolve(callerFrom(ctx)))
	}
	operations := map[string]any{}
	for _, op := range []string{"run", "schedule"} {
		ready := globalStore != nil && (op != "schedule" || globalSchedules != nil)
		operations[op] = map[string]bool{
			"allowed":         rule.allowsOp(op, nil),
			"ready":           ready,
			"idempotency_key": ready && globalIdempotency != nil,
		}
	}
	for _, op := range []string{"status", "result", "cancel", "events", "jobs", "extend"} {
		operations[op] = map[string]bool{"allowed": rule.allowsOp(op, nil), "ready": globalStore != nil}
	}
	actions := map[string]bool{}
	for _, action := range cronActions {
		actions[action] = rule.allowsOp("cron", map[string]any{"action": action})
	}
	operations["cron"] = map[string]any{"ready": globalCrons != nil, "actions": actions}
	configured := false
	if !disabledServices["callbacks"] {
		targets, err := loadCallbackWebhookTargets()
		configured = err == nil && len(targets) > 0
	}
	return jsonToolResult(map[string]any{
		"protocolVersion": 1, "services": serviceStates(),
		"implementation": map[string]string{"name": "omp-supervisor", "distribution": "blyzer", "version": "0.7.2"},
		"launch_options": map[string]string{"max_cost": "omp hosts only", "max_time": "target dependent"},
		"operations":     operations,
		"completion": map[string]bool{
			"notify_on_completion":         !disabledServices["callbacks"],
			"callback_webhooks_configured": configured,
		},
	})
}

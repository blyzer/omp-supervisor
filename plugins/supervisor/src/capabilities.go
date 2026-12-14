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
	targets, err := loadCallbackWebhookTargets()
	return jsonToolResult(map[string]any{
		"protocolVersion": 1,
		"operations":      operations,
		"completion": map[string]bool{
			"notify_on_completion":         true,
			"callback_webhooks_configured": err == nil && len(targets) > 0,
		},
	})
}

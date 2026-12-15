package main

import (
	"fmt"
	"strings"
)

// Read once at process startup. A client's tool preferences never change a shared hub.
var disabledServices map[string]bool

func parseDisabledServices(raw string) (map[string]bool, error) {
	disabled := map[string]bool{}
	for _, key := range strings.Split(raw, ",") {
		name := strings.TrimSpace(key)
		switch name {
		case "":
			continue
		case "cron", "schedule", "callbacks", "grok_asks", "idempotency", "retention":
			disabled[name] = true
		default:
			return nil, fmt.Errorf("unknown SUPERVISOR_DISABLED_SERVICES entry %q", name)
		}
	}
	return disabled, nil
}

func serviceStates() map[string]bool {
	states := map[string]bool{}
	for _, name := range []string{"cron", "schedule", "callbacks", "grok_asks", "idempotency", "retention"} {
		states[name] = !disabledServices[name]
	}
	return states
}

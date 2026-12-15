package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

const (
	fallbackNone  = "none"
	fallbackChain = "chain"

	modelGuardExit = 125
)

type fallbackPlan struct {
	Policy  string
	Overlay map[string]any
	Allowed []string
}

func planFallback(rawModel, modelName, thinking, fallback string) (fallbackPlan, error) {
	fallback = strings.TrimSpace(fallback)
	concrete := modelName != "" && !isModelRoleSelector(rawModel) && rawModel != defaultModelSelector
	if fallback == "" {
		if !concrete {
			return fallbackPlan{}, nil
		}
		fallback = fallbackNone
	}
	switch fallback {
	case fallbackChain:
		return fallbackPlan{Policy: fallbackChain}, nil
	case fallbackNone:

		plan := fallbackPlan{
			Policy:  fallbackNone,
			Overlay: map[string]any{"retry": map[string]any{"modelFallback": false, "usageAwareFallback": false, "rateLimitWalksChain": false}},
		}
		if concrete {
			plan.Allowed = []string{modelBase(modelName)}
		}
		return plan, nil
	}
	entries := strings.FieldsFunc(fallback, func(r rune) bool { return r == ',' || r == ' ' || r == '\n' || r == '\t' })

	chainKey := modelBase(modelName)
	if !concrete {
		chainKey = "default"
		if key := modelBase(strings.TrimPrefix(strings.TrimSpace(rawModel), "@")); key != "" {
			chainKey = key
		}
	}
	chains := map[string]any{}
	chain := []string{}
	seen := []string{chainKey}
	for _, entry := range entries {
		if strings.HasPrefix(entry, "@") {
			return fallbackPlan{}, fmt.Errorf("fallback entry %q is a role; list concrete provider/model selectors", entry)
		}
		base := modelBase(entry)

		if containsString(seen, base) {
			continue
		}
		seen = append(seen, base)
		chain = append(chain, entry)
		chains[base] = []string{}
	}
	if len(chain) == 0 {
		return fallbackPlan{}, fmt.Errorf("fallback %q names no model other than %s; use none", fallback, chainKey)
	}
	chains[chainKey] = chain
	plan := fallbackPlan{
		Policy:  strings.Join(chain, ","),
		Overlay: map[string]any{"retry": map[string]any{"modelFallback": true, "usageAwareFallback": false, "fallbackChains": chains}},
	}
	if concrete {
		plan.Allowed = seen
	}

	return plan, nil
}

func modelBase(selector string) string {
	selector = strings.TrimSpace(selector)
	if idx := strings.LastIndex(selector, ":"); idx != -1 && knownThinkingLevels[selector[idx+1:]] {
		return selector[:idx]
	}
	return selector
}

func containsString(list []string, s string) bool {
	for _, item := range list {
		if item == s {
			return true
		}
	}
	return false
}

func writeConfigOverlay(path string, overlay map[string]any) error {
	data, err := json.Marshal(overlay)
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0600)
}

func (j *Job) guardModelLocked() string {
	if (len(j.AllowedModels) == 0 && len(j.ModelRules) == 0) || j.guardTripped || j.Status != "running" {
		return ""
	}
	for _, model := range append([]string{j.ModelResolved}, j.ModelsUsed...) {
		base := modelBase(model)
		if base == "" {
			continue
		}
		if len(j.AllowedModels) > 0 && !allowsModel(j.AllowedModels, base) {
			j.guardTripped = true
			return fmt.Sprintf("Model guard stopped the job: it switched to %s, but only %s may run (fallback: %s)",
				base, strings.Join(j.AllowedModels, ", "), j.FallbackPolicy)
		}
		for _, rule := range j.ModelRules {
			if !rule.admits(base) {
				j.guardTripped = true
				return fmt.Sprintf("Model guard stopped the job: %s answered, but %s allows only %s",
					base, rule.Source, strings.Join(rule.Patterns, ", "))
			}
		}
	}
	return ""
}

func (s *JobStore) stopForModelGuard(j *Job, message string) {
	s.stopRunning(j, modelGuardExit, message, true, func() bool { return true })
}

func allowsModel(allowed []string, model string) bool {
	for _, a := range allowed {
		if model == a || strings.HasSuffix(model, "/"+a) {
			return true
		}
	}
	return false
}

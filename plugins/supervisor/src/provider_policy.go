package main

import (
	"encoding/json"
	"strings"
)

const providerPolicyReason = "provider_policy"

var stockPolicyPrefixes = []string{
	"400 ", "502 ", "unknown: ", "invalid_request_error: ", "invalid_response: ", "response.failed: ",
	"Error Code unknown: ", "Error Code invalid_request_error: ", "Error Code invalid_response: ",
}

var providerPolicyRefusalMessages = []string{
	"Invalid prompt: your prompt was flagged as potentially violating our usage policy.",
	"This content was flagged for possible cybersecurity risk.",
	"Request blocked. (code=invalid_request_error)",
	"Request blocked. (code=invalid_request_error, ",
	"Request blocked. (code=invalid_response)",
	"Request blocked. (code=invalid_response, ",
}

func providerPolicyEnvelope(errorMessage string) bool {
	text := strings.TrimSpace(errorMessage)
	for _, prefix := range stockPolicyPrefixes {
		if rest, ok := strings.CutPrefix(text, prefix); ok {
			text = rest
			break
		}
	}
	rest, ok := strings.CutPrefix(text, "Codex error event: ")
	if !ok {
		rest, ok = strings.CutPrefix(text, "Codex response failed: ")
		if !ok {
			return false
		}
	}
	for _, refusal := range providerPolicyRefusalMessages {
		if strings.HasPrefix(rest, refusal) {
			return true
		}
	}
	return false
}

func stopDetailsProviderPolicy(raw json.RawMessage) bool {
	var details struct {
		Type     string `json:"type"`
		Category string `json:"category"`
	}
	if len(raw) == 0 || json.Unmarshal(raw, &details) != nil {
		return false
	}
	return details.Type == "refusal" && details.Category == providerPolicyReason
}

func providerPolicyRefusal(message rpcMessage) bool {
	return message.Role == "assistant" && message.StopReason == "error" &&
		(stopDetailsProviderPolicy(message.StopDetails) || providerPolicyEnvelope(message.ErrorMessage))
}

func providerPolicyReport(errorMessage string) string {
	report := "Provider policy refusal: the job stopped without scheduling another attempt."
	if detail := strings.Join(strings.Fields(errorMessage), " "); detail != "" {
		report += " Provider message: " + detail
	}
	return report
}

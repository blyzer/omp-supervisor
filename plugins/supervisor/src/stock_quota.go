package main

import (
	"regexp"
	"strconv"
	"strings"
	"time"
)

var (
	stockLimit      = regexp.MustCompile(`(?i)^(?:http )?429\b.*\b(?:rate[ _-]?limit(?:ed|[ _-](?:error|exceeded))?|usage[ _-]limit(?:[ _-]reached)?|too many requests)\b`)
	stockDenied     = regexp.MustCompile(`(?i)billing|credit|balance|spend|insufficient|payment|prepaid|recharge|top[ -]?up|policy|denied|blocked|forbidden|disabled|unauthorized|cancel|aborted|allowance|upgrade|budget|hard[ _-]limit`)
	stockRetryAfter = regexp.MustCompile(`(?i)\bretry-after-ms=([0-9]+)(?: \(type=[^\s()]+(?: param=[^\s()]+(?: code=[^\s()]+)?)?\))?\s*$`)
)

func stockQuotaResetAt(frame rpcFrame, now time.Time) time.Time {
	text := frame.ErrorMessage
	if frame.Type == "auto_retry_end" {
		text = frame.FinalError
		if strings.HasPrefix(text, "Provider requested ") || strings.HasPrefix(text, "Retry requires ") {
			_, text, _ = strings.Cut(text, " Original error: ")
		}
	} else if frame.DelayMs <= 0 {

		return time.Time{}
	}
	if !stockLimit.MatchString(text) || stockDenied.MatchString(text) {
		return time.Time{}
	}
	hint := stockRetryAfter.FindStringSubmatch(text)
	if hint == nil {
		return time.Time{}
	}
	ms, err := strconv.ParseInt(hint[1], 10, 64)
	if err != nil || ms <= 0 || ms > maxTimeLimit.Milliseconds() {
		return time.Time{}
	}
	return now.Add(time.Duration(ms) * time.Millisecond)
}

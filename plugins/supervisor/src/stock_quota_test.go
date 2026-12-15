package main

import (
	"testing"
	"time"
)

func TestStockQuotaRecovery(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	const limited = `429 {"error":{"type":"rate_limit_error"}} retry-after-ms=17400000`
	want := now.Add(4*time.Hour + 50*time.Minute)
	ok, failed, declined := true, false, 0.0
	for _, frame := range []rpcFrame{
		{Type: "auto_retry_start", DelayMs: 17_400_000, ErrorMessage: limited},
		{Type: "auto_retry_end", Success: &failed, FinalError: limited},
		{Type: "auto_retry_end", Success: &failed, FinalError: "429 Usage limit reached. retry-after-ms=17400000 (type=rate_limit_error param=rate_limit_exceeded)"},
		{Type: "auto_retry_end", Success: &failed, FinalError: "Provider requested 17400000ms wait, exceeds retry.maxDelayMs (300000ms). Original error: " + limited},
	} {
		if got := frameQuotaResetAt(frame, now); !got.Equal(want) {
			t.Errorf("stock %s: got %v, want %v", frame.Type, got, want)
		}
	}
	for _, frame := range []rpcFrame{
		{Type: "auto_retry_start", DelayMs: 0, ErrorMessage: limited},
		{Type: "auto_retry_end", Success: &ok, FinalError: limited},
		{Type: "auto_retry_end", Success: &failed, FinalError: limited, QuotaResetAtMs: &declined},
		{Type: "auto_retry_end", Success: &failed, FinalError: "Retry cancelled"},
		{Type: "auto_retry_end", Success: &failed, FinalError: "Retry continuation failed locally. Original error: " + limited},
		{Type: "auto_retry_end", Success: &failed, FinalError: "429 rate_limit_error insufficient_quota retry-after-ms=5000"},
		{Type: "auto_retry_end", Success: &failed, FinalError: "429 rate limit account policy denied retry-after-ms=5000"},
		{Type: "auto_retry_end", Success: &failed, FinalError: limited + " (type=insufficient_quota)"},
		{Type: "auto_retry_end", Success: &failed, FinalError: limited + " (type=rate_limit_error) unrelated text"},
		{Type: "auto_retry_end", Success: &failed, FinalError: "429 Usage limit reached"},
		{Type: "auto_retry_end", Success: &failed, FinalError: "429 Usage limit reached retry-after-ms=18446744073709551615"},
		{Type: "auto_retry_end", Success: &failed, FinalError: "503 Too many requests retry-after-ms=5000"},
	} {
		if got := frameQuotaResetAt(frame, now); !got.IsZero() {
			t.Errorf("unexpected automatic recovery at %v for %+v", got, frame)
		}
	}
}

package slurmparse

import "strings"

const Separator = "\x1f"

func Format(fields ...string) string {
	return strings.Join(fields, Separator)
}

func SplitExact(line string, n int) ([]string, bool) {
	parts := strings.Split(strings.TrimSpace(line), Separator)
	if len(parts) != n {
		return nil, false
	}
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return parts, true
}

func SplitPipeExact(line string, n int) ([]string, bool) {
	parts := strings.Split(strings.TrimSpace(line), "|")
	if len(parts) != n {
		return nil, false
	}
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return parts, true
}

func NormalizeState(raw string) string {
	return strings.ToLower(strings.TrimSpace(raw))
}

func ValidState(raw string) bool {
	state := strings.ToUpper(strings.TrimSpace(raw))
	if state == "" {
		return false
	}
	if idx := strings.IndexAny(state, "+ "); idx >= 0 {
		state = state[:idx]
	}
	_, ok := validStates[state]
	return ok
}

var validStates = map[string]struct{}{
	"BOOT_FAIL":     {},
	"CANCELLED":     {},
	"COMPLETED":     {},
	"CONFIGURING":   {},
	"COMPLETING":    {},
	"DEADLINE":      {},
	"FAILED":        {},
	"NODE_FAIL":     {},
	"OUT_OF_MEMORY": {},
	"PENDING":       {},
	"PREEMPTED":     {},
	"REQUEUE_FED":   {},
	"REQUEUE_HOLD":  {},
	"REQUEUED":      {},
	"RESIZING":      {},
	"RESV_DEL_HOLD": {},
	"REVOKED":       {},
	"RUNNING":       {},
	"SIGNALING":     {},
	"SPECIAL_EXIT":  {},
	"STAGE_OUT":     {},
	"STOPPED":       {},
	"SUSPENDED":     {},
	"TIMEOUT":       {},
}

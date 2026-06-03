package slurmparse

import (
	"strconv"
	"strings"
)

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
	"EXPEDITING":    {},
	"FAILED":        {},
	"LAUNCH_FAILED": {},
	"NODE_FAIL":     {},
	"OOM":           {},
	"OUT_OF_MEMORY": {},
	"PENDING":       {},
	"POWER_UP_NODE": {},
	"PREEMPTED":     {},
	"RECONFIG_FAIL": {},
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
	"UPDATE_DB":     {},
}

func ParseGPUCount(raw string) float64 {
	total := 0.0
	for _, token := range strings.Split(raw, ",") {
		token = strings.TrimSpace(token)
		if token == "" || !strings.Contains(strings.ToLower(token), "gpu") {
			continue
		}
		if idx := strings.Index(token, "("); idx >= 0 {
			token = token[:idx]
		}
		if idx := strings.LastIndex(token, "="); idx >= 0 {
			if v, ok := parseFloatPrefix(token[idx+1:]); ok {
				total += v
				continue
			}
		}
		parts := strings.Split(token, ":")
		if len(parts) > 1 {
			if v, ok := parseFloatPrefix(parts[len(parts)-1]); ok {
				total += v
			}
		}
	}
	return total
}

func parseFloatPrefix(raw string) (float64, bool) {
	raw = strings.TrimSpace(raw)
	end := 0
	for end < len(raw) {
		ch := raw[end]
		if (ch < '0' || ch > '9') && ch != '.' {
			break
		}
		end++
	}
	if end == 0 {
		return 0, false
	}
	value, err := strconv.ParseFloat(raw[:end], 64)
	return value, err == nil
}

package slurmacct

import (
	"context"
	"encoding/json"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/collector/slurmparse"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	sacct             string
	since             string
	includeStates     map[string]bool
	terminalCacheTTL  time.Duration
	terminalCachePath string
	queryMu           sync.Mutex
	queryMode         *accountingQueryMode
	mu                sync.Mutex
	terminalCache     map[string]terminalJobEntry
}

type terminalJobEntry struct {
	Labels    map[string]string `json:"labels"`
	StepID    string            `json:"step_id,omitempty"`
	Submit    float64           `json:"submit,omitempty"`
	Start     float64           `json:"start,omitempty"`
	End       float64           `json:"end,omitempty"`
	Elapsed   float64           `json:"elapsed,omitempty"`
	AllocCPUS float64           `json:"alloc_cpus,omitempty"`
	OOM       bool              `json:"oom,omitempty"`
	ExpiresAt int64             `json:"expires_at"`
}

type accountingFormat int

const (
	accountingLegacy accountingFormat = iota
	accountingArray
)

type accountingQueryMode struct {
	format       accountingFormat
	delimiter    bool
	filterStates bool
}

type accountingRow struct {
	jobID, arrayJobID, arrayTaskID, jobName, user, state, exitCode, nodes, submit, start, end, elapsed, allocCPUS, reqMem, partition string
}

func New(cfg config.SlurmAcctConfig) *Collector {
	if cfg.Sacct == "" {
		cfg.Sacct = "sacct"
	}
	if cfg.Since == "" {
		cfg.Since = "24h"
	}
	if len(cfg.IncludeStates) == 0 {
		cfg.IncludeStates = []string{"BOOT_FAIL", "CANCELLED", "COMPLETED", "DEADLINE", "FAILED", "NODE_FAIL", "OUT_OF_MEMORY", "PREEMPTED", "TIMEOUT", "LAUNCH_FAILED", "RECONFIG_FAIL", "REVOKED", "SPECIAL_EXIT", "OOM"}
	}
	if cfg.TerminalCacheTTL.Duration <= 0 {
		cfg.TerminalCacheTTL.Duration = 30 * 24 * time.Hour
	}
	if cfg.TerminalCachePath == "" {
		cfg.TerminalCachePath = "/var/lib/cluster-metrics-exporter/slurm_terminal_job_cache.json"
	}
	if cfg.TerminalCachePath == "-" {
		cfg.TerminalCachePath = ""
	}
	states := map[string]bool{}
	for _, state := range cfg.IncludeStates {
		states[strings.ToUpper(strings.TrimSpace(state))] = true
	}
	c := &Collector{
		sacct:             cfg.Sacct,
		since:             cfg.Since,
		includeStates:     states,
		terminalCacheTTL:  cfg.TerminalCacheTTL.Duration,
		terminalCachePath: cfg.TerminalCachePath,
		terminalCache:     map[string]terminalJobEntry{},
	}
	c.loadTerminalCache()
	return c
}

func (c *Collector) Name() string { return "slurm_acct" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	start := sinceStart(c.since)
	raw, splitExact, format, err := c.queryAccounting(ctx, start)
	if err != nil {
		return nil, err
	}
	var out []metrics.Metric
	badRows := 0
	now := time.Now()
	dirty := false
	c.mu.Lock()
	for jobID, entry := range c.terminalCache {
		if entry.ExpiresAt <= now.Unix() {
			delete(c.terminalCache, jobID)
			dirty = true
		}
	}
	for _, line := range strings.Split(raw, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		parts, ok := splitExact(line, accountingExpectedFields(format))
		if !ok {
			badRows++
			continue
		}
		row := parseAccountingRow(parts, format)
		jobID := cleanJobID(row.jobID)
		stepID, numericStep := numericStepID(row.jobID)
		if jobID == "" || (strings.Contains(row.jobID, ".") && !numericStep) {
			continue
		}
		cacheKey := jobID
		if numericStep {
			cacheKey += "." + stepID
		}
		if _, exists := c.terminalCache[cacheKey]; exists {
			continue
		}
		state := normalizeAcctState(row.state)
		if !slurmparse.ValidState(state) {
			badRows++
			continue
		}
		exitCode := strings.TrimSpace(row.exitCode)
		oom := isOOM(state, exitCode)
		if numericStep {
			if !oom && !c.includeStates[state] {
				continue
			}
			if !isAbnormalStepState(state, oom) {
				continue
			}
			labels := accountingLabels(jobID, row, state, exitCode)
			labels["step_id"] = stepID
			c.terminalCache[cacheKey] = terminalJobEntry{
				Labels:    labels,
				StepID:    stepID,
				ExpiresAt: now.Add(c.terminalCacheTTL).Unix(),
			}
			dirty = true
			continue
		}
		if !oom && !c.includeStates[state] {
			continue
		}
		if !isTerminalState(state) && !oom {
			continue
		}
		labels := accountingLabels(jobID, row, state, exitCode)
		entry := terminalJobEntry{
			Labels:    labels,
			Submit:    parseSlurmTimestamp(row.submit, now.Location()),
			Start:     parseSlurmTimestamp(row.start, now.Location()),
			End:       parseSlurmTimestamp(row.end, now.Location()),
			Elapsed:   parseSlurmDuration(row.elapsed),
			AllocCPUS: parseFloat(row.allocCPUS),
			OOM:       oom,
			ExpiresAt: now.Add(c.terminalCacheTTL).Unix(),
		}
		c.terminalCache[cacheKey] = entry
		dirty = true
	}
	if dirty {
		c.saveTerminalCacheLocked()
	}
	out = append(out, c.terminalMetricsLocked()...)
	cacheEntries := len(c.terminalCache)
	c.mu.Unlock()
	out = append(out,
		metrics.Metric{Name: "slurm_acct_terminal_cache_entries", Value: float64(cacheEntries)},
		metrics.Metric{Name: "slurm_acct_query_window_seconds", Value: queryWindowSeconds(c.since)},
		metrics.Metric{Name: "slurm_acct_parse_bad_rows_total", Value: float64(badRows)},
	)
	return out, nil
}

func (c *Collector) queryAccounting(ctx context.Context, start string) (string, func(string, int) ([]string, bool), accountingFormat, error) {
	c.queryMu.Lock()
	defer c.queryMu.Unlock()

	if c.queryMode != nil {
		raw, split, err := c.queryAccountingWithMode(ctx, start, *c.queryMode)
		return raw, split, c.queryMode.format, err
	}
	var lastErr error
	for _, mode := range accountingQueryModes() {
		raw, split, err := c.queryAccountingWithMode(ctx, start, mode)
		if err == nil {
			c.queryMode = &mode
			return raw, split, mode.format, nil
		}
		lastErr = err
	}
	return "", nil, accountingLegacy, lastErr
}

func accountingQueryModes() []accountingQueryMode {
	return []accountingQueryMode{
		{format: accountingArray, delimiter: true, filterStates: true},
		{format: accountingArray, delimiter: false, filterStates: true},
		{format: accountingLegacy, delimiter: true, filterStates: true},
		{format: accountingLegacy, delimiter: false, filterStates: true},
		{format: accountingArray, delimiter: true, filterStates: false},
		{format: accountingArray, delimiter: false, filterStates: false},
		{format: accountingLegacy, delimiter: true, filterStates: false},
		{format: accountingLegacy, delimiter: false, filterStates: false},
	}
}

func (c *Collector) queryAccountingWithMode(ctx context.Context, start string, mode accountingQueryMode) (string, func(string, int) ([]string, bool), error) {
	fields := "JobID,JobName,User,State,ExitCode,NodeList,Submit,Start,End,Elapsed,AllocCPUS,ReqMem,Partition"
	if mode.format == accountingArray {
		fields = "JobID,ArrayJobID,ArrayTaskID,JobName,User,State,ExitCode,NodeList,Submit,Start,End,Elapsed,AllocCPUS,ReqMem,Partition"
	}
	args := append(c.sacctBaseArgs(start, mode.filterStates), "--format="+fields, "--parsable2", "--noheader")
	if mode.delimiter {
		args = append(args, "--delimiter="+slurmparse.Separator)
	}
	raw, err := collector.RunCommand(ctx, c.sacct, args...)
	if mode.delimiter {
		return raw, slurmparse.SplitExact, err
	}
	return raw, slurmparse.SplitPipeExact, err
}

func (c *Collector) sacctBaseArgs(start string, filterStates bool) []string {
	args := []string{"-S", start, "-a"}
	if filterStates {
		if states := c.sacctStateFilter(); states != "" {
			args = append(args, "--state="+states)
		}
	}
	return args
}

func (c *Collector) sacctStateFilter() string {
	states := make([]string, 0, len(c.includeStates))
	for state := range c.includeStates {
		state = strings.ToUpper(strings.TrimSpace(state))
		if state == "" || state == "OOM" {
			continue
		}
		states = append(states, state)
	}
	sort.Strings(states)
	return strings.Join(states, ",")
}

func accountingExpectedFields(format accountingFormat) int {
	if format == accountingArray {
		return 15
	}
	return 13
}

func parseAccountingRow(parts []string, format accountingFormat) accountingRow {
	if format == accountingArray {
		return accountingRow{
			jobID: parts[0], arrayJobID: parts[1], arrayTaskID: parts[2], jobName: parts[3], user: parts[4], state: parts[5], exitCode: parts[6],
			nodes: parts[7], submit: parts[8], start: parts[9], end: parts[10], elapsed: parts[11], allocCPUS: parts[12], reqMem: parts[13], partition: parts[14],
		}
	}
	return accountingRow{
		jobID: parts[0], jobName: parts[1], user: parts[2], state: parts[3], exitCode: parts[4],
		nodes: parts[5], submit: parts[6], start: parts[7], end: parts[8], elapsed: parts[9], allocCPUS: parts[10], reqMem: parts[11], partition: parts[12],
	}
}

func normalizeArrayJobID(jobID, arrayJobID, arrayTaskID string) string {
	arrayJobID = strings.TrimSpace(arrayJobID)
	arrayTaskID = normalizeArrayTaskID(arrayTaskID)
	if arrayJobID == "" || arrayTaskID == "" || arrayJobID == jobID {
		return ""
	}
	return arrayJobID
}

func normalizeArrayTaskID(arrayTaskID string) string {
	arrayTaskID = strings.TrimSpace(arrayTaskID)
	switch strings.ToUpper(arrayTaskID) {
	case "", "N/A", "NO_VAL", "NULL", "(NULL)":
		return ""
	default:
		return arrayTaskID
	}
}

func isOOM(state, exitCode string) bool {
	return strings.Contains(state, "OOM") || strings.Contains(state, "OUT_OF_MEMORY") || strings.HasPrefix(exitCode, "137:")
}

func normalizeAcctState(raw string) string {
	state := strings.ToUpper(strings.TrimSpace(raw))
	if idx := strings.IndexAny(state, "+ "); idx >= 0 {
		state = state[:idx]
	}
	return strings.TrimSpace(state)
}

func isTerminalState(state string) bool {
	switch normalizeAcctState(state) {
	case "BOOT_FAIL", "CANCELLED", "COMPLETED", "DEADLINE", "FAILED", "NODE_FAIL", "OUT_OF_MEMORY", "PREEMPTED", "TIMEOUT", "LAUNCH_FAILED", "RECONFIG_FAIL", "REVOKED", "SPECIAL_EXIT", "OOM":
		return true
	default:
		return false
	}
}

func isAbnormalStepState(state string, oom bool) bool {
	if oom {
		return true
	}
	switch normalizeAcctState(state) {
	case "BOOT_FAIL", "CANCELLED", "DEADLINE", "FAILED", "LAUNCH_FAILED", "NODE_FAIL", "PREEMPTED", "RECONFIG_FAIL", "REVOKED", "SPECIAL_EXIT", "TIMEOUT":
		return true
	default:
		return false
	}
}

func numericStepID(raw string) (string, bool) {
	raw = strings.TrimSpace(raw)
	idx := strings.LastIndex(raw, ".")
	if idx < 1 || idx == len(raw)-1 {
		return "", false
	}
	stepID := raw[idx+1:]
	for _, ch := range stepID {
		if ch < '0' || ch > '9' {
			return "", false
		}
	}
	return stepID, true
}

func accountingLabels(jobID string, row accountingRow, state, exitCode string) map[string]string {
	return map[string]string{
		"job_id":        jobID,
		"array_job_id":  normalizeArrayJobID(jobID, row.arrayJobID, row.arrayTaskID),
		"array_task_id": normalizeArrayTaskID(row.arrayTaskID),
		"job_name":      limitLabel(row.jobName, 120),
		"user":          limitLabel(row.user, 80),
		"state":         strings.ToLower(state),
		"exit_code":     exitCode,
		"nodes":         limitLabel(row.nodes, 200),
		"partition":     limitLabel(row.partition, 80),
		"req_mem":       limitLabel(row.reqMem, 40),
	}
}

func (c *Collector) terminalMetricsLocked() []metrics.Metric {
	var out []metrics.Metric
	totalOOM := 0
	for _, entry := range c.terminalCache {
		labels := copyLabels(entry.Labels)
		if entry.StepID != "" {
			out = append(out, metrics.Metric{Name: "slurm_acct_job_step_info", Labels: labels, Value: 1})
			continue
		}
		out = append(out, metrics.Metric{Name: "slurm_acct_job_info", Labels: labels, Value: 1})
		appendValueMetric(&out, "slurm_acct_job_submit_timestamp_seconds", labels, entry.Submit)
		appendValueMetric(&out, "slurm_acct_job_start_timestamp_seconds", labels, entry.Start)
		appendValueMetric(&out, "slurm_acct_job_end_timestamp_seconds", labels, entry.End)
		appendValueMetric(&out, "slurm_acct_job_elapsed_seconds", labels, entry.Elapsed)
		appendValueMetric(&out, "slurm_acct_job_alloc_cpus", labels, entry.AllocCPUS)
		if entry.OOM {
			totalOOM++
			out = append(out, metrics.Metric{Name: "slurm_oom_job_info", Labels: labels, Value: 1})
		}
	}
	out = append(out, metrics.Metric{Name: "slurm_oom_jobs_total", Value: float64(totalOOM)})
	return out
}

func appendValueMetric(out *[]metrics.Metric, name string, labels map[string]string, value float64) {
	if value > 0 {
		*out = append(*out, metrics.Metric{Name: name, Labels: labels, Value: value})
	}
}

func copyLabels(in map[string]string) map[string]string {
	out := map[string]string{}
	for key, value := range in {
		out[key] = value
	}
	return out
}

func (c *Collector) loadTerminalCache() {
	if c.terminalCachePath == "" {
		return
	}
	body, err := os.ReadFile(c.terminalCachePath)
	if err != nil {
		return
	}
	var parsed map[string]terminalJobEntry
	if err := json.Unmarshal(body, &parsed); err != nil {
		return
	}
	now := time.Now().Unix()
	for jobID, entry := range parsed {
		if entry.ExpiresAt > now && len(entry.Labels) > 0 {
			c.terminalCache[jobID] = entry
		}
	}
}

func (c *Collector) saveTerminalCacheLocked() {
	if c.terminalCachePath == "" {
		return
	}
	snapshot := map[string]terminalJobEntry{}
	now := time.Now().Unix()
	for jobID, entry := range c.terminalCache {
		if entry.ExpiresAt > now {
			snapshot[jobID] = entry
		}
	}
	collector.WriteJSONAtomic(c.terminalCachePath, snapshot)
}

func cleanJobID(raw string) string {
	raw = strings.TrimSpace(raw)
	raw = strings.Split(raw, ".")[0]
	if raw == "" {
		return ""
	}
	for i, r := range raw {
		if (r < '0' || r > '9') && r != '_' {
			return raw[:i]
		}
	}
	return raw
}

func sinceStart(raw string) string {
	return sinceStartAt(raw, time.Now())
}

func sinceStartAt(raw string, now time.Time) string {
	d, err := time.ParseDuration(raw)
	if err == nil {
		return now.Add(-d).Format("2006-01-02T15:04:05")
	}
	return raw
}

func queryWindowSeconds(raw string) float64 {
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0
	}
	return d.Seconds()
}

func parseSlurmDuration(raw string) float64 {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "N/A" || raw == "Unknown" || raw == "UNLIMITED" {
		return -1
	}
	days := 0
	if strings.Contains(raw, "-") {
		parts := strings.SplitN(raw, "-", 2)
		parsedDays, err := strconv.Atoi(parts[0])
		if err != nil {
			return -1
		}
		days = parsedDays
		raw = parts[1]
	}
	parts := strings.Split(raw, ":")
	total := days * 24 * 3600
	switch len(parts) {
	case 1:
		v, err := strconv.Atoi(parts[0])
		if err != nil {
			return -1
		}
		total += v * 60
	case 2:
		m, err1 := strconv.Atoi(parts[0])
		s, err2 := strconv.Atoi(parts[1])
		if err1 != nil || err2 != nil {
			return -1
		}
		total += m*60 + s
	case 3:
		h, err1 := strconv.Atoi(parts[0])
		m, err2 := strconv.Atoi(parts[1])
		s, err3 := strconv.Atoi(parts[2])
		if err1 != nil || err2 != nil || err3 != nil {
			return -1
		}
		total += h*3600 + m*60 + s
	default:
		return -1
	}
	return float64(total)
}

func parseSlurmTimestamp(raw string, loc *time.Location) float64 {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "N/A" || raw == "Unknown" || raw == "None" {
		return 0
	}
	layouts := []string{"2006-01-02T15:04:05", "2006-01-02T15:04", "2006-01-02 15:04:05"}
	for _, layout := range layouts {
		if t, err := time.ParseInLocation(layout, raw, loc); err == nil {
			return float64(t.Unix())
		}
	}
	return 0
}

func parseFloat(raw string) float64 {
	value, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil {
		return 0
	}
	return value
}

func limitLabel(raw string, n int) string {
	raw = strings.TrimSpace(raw)
	if len(raw) > n {
		return raw[:n]
	}
	return raw
}

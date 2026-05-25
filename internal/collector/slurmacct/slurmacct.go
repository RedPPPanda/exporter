package slurmacct

import (
	"context"
	"strings"
	"time"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/collector/slurmparse"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	sacct         string
	since         string
	includeStates map[string]bool
}

func New(cfg config.SlurmAcctConfig) *Collector {
	if cfg.Sacct == "" {
		cfg.Sacct = "sacct"
	}
	if cfg.Since == "" {
		cfg.Since = "24h"
	}
	if len(cfg.IncludeStates) == 0 {
		cfg.IncludeStates = []string{"OUT_OF_MEMORY", "OOM", "FAILED", "CANCELLED"}
	}
	states := map[string]bool{}
	for _, state := range cfg.IncludeStates {
		states[strings.ToUpper(strings.TrimSpace(state))] = true
	}
	return &Collector{sacct: cfg.Sacct, since: cfg.Since, includeStates: states}
}

func (c *Collector) Name() string { return "slurm_acct" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	start := sinceStart(c.since)
	raw, splitExact, err := c.queryAccounting(ctx, start)
	if err != nil {
		return nil, err
	}
	var out []metrics.Metric
	totalOOM := 0
	badRows := 0
	for _, line := range strings.Split(raw, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		parts, ok := splitExact(line, 6)
		if !ok {
			badRows++
			continue
		}
		jobID := cleanJobID(parts[0])
		if jobID == "" || strings.Contains(parts[0], ".") {
			continue
		}
		state := strings.ToUpper(strings.TrimSpace(parts[3]))
		if !slurmparse.ValidState(state) {
			badRows++
			continue
		}
		exitCode := strings.TrimSpace(parts[4])
		oom := isOOM(state, exitCode)
		if !oom && !c.includeStates[state] {
			continue
		}
		labels := map[string]string{
			"job_id":    jobID,
			"job_name":  limitLabel(parts[1], 120),
			"user":      limitLabel(parts[2], 80),
			"state":     strings.ToLower(state),
			"exit_code": exitCode,
			"nodes":     limitLabel(parts[5], 200),
		}
		if oom {
			totalOOM++
			out = append(out, metrics.Metric{Name: "slurm_oom_job_info", Labels: labels, Value: 1})
		}
	}
	out = append(out,
		metrics.Metric{Name: "slurm_oom_jobs_total", Value: float64(totalOOM)},
		metrics.Metric{Name: "slurm_acct_query_window_seconds", Value: queryWindowSeconds(c.since)},
		metrics.Metric{Name: "slurm_acct_parse_bad_rows_total", Value: float64(badRows)},
	)
	return out, nil
}

func (c *Collector) queryAccounting(ctx context.Context, start string) (string, func(string, int) ([]string, bool), error) {
	args := []string{"-S", start, "-a", "--format=JobID,JobName,User,State,ExitCode,NodeList", "--parsable2", "--noheader", "--delimiter=" + slurmparse.Separator}
	raw, err := collector.RunCommand(ctx, c.sacct, args...)
	if err == nil {
		return raw, slurmparse.SplitExact, nil
	}
	raw, err = collector.RunCommand(ctx, c.sacct, "-S", start, "-a", "--format=JobID,JobName,User,State,ExitCode,NodeList", "--parsable2", "--noheader")
	return raw, slurmparse.SplitPipeExact, err
}

func isOOM(state, exitCode string) bool {
	return strings.Contains(state, "OOM") || strings.Contains(state, "OUT_OF_MEMORY") || strings.HasPrefix(exitCode, "137:")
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
	d, err := time.ParseDuration(raw)
	if err == nil {
		return time.Now().Add(-d).Format("2006-01-02")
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

func limitLabel(raw string, n int) string {
	raw = strings.TrimSpace(raw)
	if len(raw) > n {
		return raw[:n]
	}
	return raw
}

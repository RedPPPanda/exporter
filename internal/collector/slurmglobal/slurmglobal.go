package slurmglobal

import (
	"context"
	"strconv"
	"strings"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/collector/slurmparse"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	scontrol     string
	squeue       string
	includeJobs  bool
	includeNodes bool
	states       []string
}

func New(cfg config.SlurmGlobalConfig) *Collector {
	if cfg.Scontrol == "" {
		cfg.Scontrol = "scontrol"
	}
	if cfg.Squeue == "" {
		cfg.Squeue = "squeue"
	}
	if len(cfg.States) == 0 {
		cfg.States = []string{"RUNNING", "PENDING", "COMPLETING", "CONFIGURING"}
	}
	return &Collector{
		scontrol:     cfg.Scontrol,
		squeue:       cfg.Squeue,
		includeJobs:  cfg.IncludeJobs,
		includeNodes: cfg.IncludeNodes,
		states:       cfg.States,
	}
}

func (c *Collector) Name() string { return "slurm_global" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	var out []metrics.Metric
	var firstErr error
	if c.includeJobs {
		ms, err := c.collectJobs(ctx)
		if err != nil {
			firstErr = err
		} else {
			out = append(out, ms...)
		}
	}
	if c.includeNodes {
		ms, err := c.collectNodes(ctx)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
		} else {
			out = append(out, ms...)
		}
	}
	if firstErr != nil && len(out) == 0 {
		return out, firstErr
	}
	return out, nil
}

func (c *Collector) collectJobs(ctx context.Context) ([]metrics.Metric, error) {
	format := slurmparse.Format("%i", "%j", "%u", "%T", "%P", "%D", "%C", "%m", "%b", "%M", "%l", "%S", "%R")
	args := []string{"-h", "-t", strings.Join(c.states, ","), "-o", format}
	raw, err := collector.RunCommand(ctx, c.squeue, args...)
	if err != nil {
		return nil, err
	}
	counts := map[string]int{}
	var out []metrics.Metric
	badRows := 0
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts, ok := slurmparse.SplitExact(line, 13)
		if !ok {
			badRows++
			continue
		}
		jobID := parts[0]
		jobName := parts[1]
		user := parts[2]
		if !slurmparse.ValidState(parts[3]) {
			badRows++
			continue
		}
		state := normalizeState(parts[3])
		partition := parts[4]
		reason := parts[12]
		if jobID == "" {
			badRows++
			continue
		}
		labels := map[string]string{"job_id": jobID, "job_name": jobName, "user": user, "state": state, "partition": partition}
		out = append(out,
			metrics.Metric{Name: "slurm_job_info", Labels: merge(labels, map[string]string{"reason": reason}), Value: 1},
			metrics.Metric{Name: "slurm_job_state", Labels: labels, Value: 1},
		)
		out = appendFloat(out, "slurm_job_nodes_requested", parts[5], labels)
		out = appendFloat(out, "slurm_job_cpus_requested", parts[6], labels)
		if mem := parseMemoryMB(parts[7]); mem >= 0 {
			out = append(out, metrics.Metric{Name: "slurm_job_memory_requested_megabytes", Labels: labels, Value: mem})
		}
		if gres := strings.TrimSpace(parts[8]); gres != "" && gres != "N/A" {
			out = append(out, metrics.Metric{Name: "slurm_job_gres_info", Labels: merge(labels, map[string]string{"gres": gres}), Value: 1})
			if gpus := slurmparse.ParseGPUCount(gres); gpus > 0 {
				out = append(out, metrics.Metric{Name: "slurm_job_gpus_requested", Labels: labels, Value: gpus})
			}
		}
		counts[state+"\xff"+partition]++
	}
	out = append(out, metrics.Metric{Name: "slurm_job_parse_bad_rows_total", Value: float64(badRows)})
	for key, count := range counts {
		parts := strings.Split(key, "\xff")
		out = append(out, metrics.Metric{Name: "slurm_jobs", Labels: map[string]string{"state": parts[0], "partition": parts[1]}, Value: float64(count)})
	}
	return out, nil
}

func (c *Collector) collectNodes(ctx context.Context) ([]metrics.Metric, error) {
	raw, err := collector.RunCommand(ctx, c.scontrol, "show", "nodes")
	if err != nil {
		return nil, err
	}
	var out []metrics.Metric
	for _, node := range splitNodeStanzas(raw) {
		fields := parseKV(node)
		name := fields["NodeName"]
		if name == "" {
			continue
		}
		state := normalizeNodeState(fields["State"])
		labels := map[string]string{"node": name}
		out = append(out,
			metrics.Metric{Name: "slurm_node_info", Labels: merge(labels, map[string]string{"state": state}), Value: 1},
			metrics.Metric{Name: "slurm_node_state", Labels: map[string]string{"node": name, "state": state}, Value: 1},
		)
		out = appendFloat(out, "slurm_node_cpus_total", fields["CPUTot"], labels)
		out = appendFloat(out, "slurm_node_cpus_allocated", fields["CPUAlloc"], labels)
		out = appendFloat(out, "slurm_node_memory_total_megabytes", fields["RealMemory"], labels)
		out = appendFloat(out, "slurm_node_memory_allocated_megabytes", fields["AllocMem"], labels)
		if gres := fields["Gres"]; gres != "" && gres != "(null)" {
			out = append(out, metrics.Metric{Name: "slurm_node_gres_info", Labels: map[string]string{"node": name, "gres": gres}, Value: 1})
		}
		totalGPUs := slurmparse.ParseGPUCount(fields["CfgTRES"])
		if totalGPUs <= 0 {
			totalGPUs = slurmparse.ParseGPUCount(fields["Gres"])
		}
		if totalGPUs > 0 {
			out = append(out, metrics.Metric{Name: "slurm_node_gpus_total", Labels: labels, Value: totalGPUs})
		}
		if allocatedGPUs := slurmparse.ParseGPUCount(fields["AllocTRES"]); allocatedGPUs > 0 {
			out = append(out, metrics.Metric{Name: "slurm_node_gpus_allocated", Labels: labels, Value: allocatedGPUs})
		}
	}
	return out, nil
}

func splitNodeStanzas(raw string) []string {
	var out []string
	var current []string
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "NodeName=") && len(current) > 0 {
			out = append(out, strings.Join(current, " "))
			current = nil
		}
		current = append(current, line)
	}
	if len(current) > 0 {
		out = append(out, strings.Join(current, " "))
	}
	return out
}

func parseKV(raw string) map[string]string {
	out := map[string]string{}
	for _, token := range strings.Fields(raw) {
		parts := strings.SplitN(token, "=", 2)
		if len(parts) == 2 {
			out[parts[0]] = parts[1]
		}
	}
	return out
}

func appendFloat(out []metrics.Metric, name, raw string, labels map[string]string) []metrics.Metric {
	value, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err == nil {
		out = append(out, metrics.Metric{Name: name, Labels: labels, Value: value})
	}
	return out
}

func parseMemoryMB(raw string) float64 {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "N/A" {
		return -1
	}
	unit := raw[len(raw)-1]
	num := raw
	multiplier := 1.0
	switch unit {
	case 'K', 'k':
		num = raw[:len(raw)-1]
		multiplier = 1.0 / 1024.0
	case 'M', 'm':
		num = raw[:len(raw)-1]
	case 'G', 'g':
		num = raw[:len(raw)-1]
		multiplier = 1024
	case 'T', 't':
		num = raw[:len(raw)-1]
		multiplier = 1024 * 1024
	}
	value, err := strconv.ParseFloat(num, 64)
	if err != nil {
		return -1
	}
	return value * multiplier
}

func normalizeState(raw string) string {
	return strings.ToLower(strings.TrimSpace(raw))
}

func normalizeNodeState(raw string) string {
	raw = strings.ToLower(strings.TrimSpace(raw))
	if idx := strings.Index(raw, "+"); idx >= 0 {
		raw = raw[:idx]
	}
	if raw == "" {
		return "unknown"
	}
	return raw
}

func merge(a, b map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}
	return out
}

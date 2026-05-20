package slurm

import (
	"context"
	"os"
	"strconv"
	"strings"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	scontrol string
	squeue   string
	nodeName string
}

func New(cfg config.SlurmConfig) *Collector {
	if cfg.Scontrol == "" {
		cfg.Scontrol = "scontrol"
	}
	if cfg.Squeue == "" {
		cfg.Squeue = "squeue"
	}
	return &Collector{scontrol: cfg.Scontrol, squeue: cfg.Squeue, nodeName: cfg.NodeName}
}

func (c *Collector) Name() string { return "slurm" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	node := c.nodeName
	if node == "" {
		host, _ := os.Hostname()
		node = host
	}
	out, err := collector.RunCommand(ctx, c.scontrol, "show", "node", node)
	if err != nil {
		return nil, err
	}
	fields := parseKV(out)
	labels := map[string]string{"node": node}
	var ms []metrics.Metric
	ms = append(ms,
		metrics.Metric{Name: "slurm_node_info", Labels: labels, Value: 1},
	)
	if state := fields["State"]; state != "" {
		base := strings.Split(state, "+")[0]
		for _, candidate := range []string{"IDLE", "ALLOCATED", "MIXED", "DOWN", "DRAIN", "COMPLETING", "UNKNOWN"} {
			v := 0.0
			if strings.EqualFold(base, candidate) || strings.Contains(strings.ToUpper(state), candidate) {
				v = 1
			}
			ms = append(ms, metrics.Metric{Name: "slurm_node_state", Labels: map[string]string{"node": node, "state": strings.ToLower(candidate)}, Value: v})
		}
	}
	ms = appendIntField(ms, "slurm_node_cpus_total", fields["CPUTot"], labels)
	ms = appendIntField(ms, "slurm_node_cpus_allocated", fields["CPUAlloc"], labels)
	ms = appendIntField(ms, "slurm_node_memory_total_megabytes", fields["RealMemory"], labels)
	ms = appendIntField(ms, "slurm_node_memory_allocated_megabytes", fields["AllocMem"], labels)
	if gres := fields["Gres"]; gres != "" {
		ms = append(ms, metrics.Metric{Name: "slurm_node_gres_info", Labels: map[string]string{"node": node, "gres": gres}, Value: 1})
	}
	if jobs, err := c.runningJobs(ctx, node); err == nil {
		ms = append(ms, metrics.Metric{Name: "slurm_node_jobs_running", Labels: labels, Value: float64(jobs)})
	}
	return ms, nil
}

func (c *Collector) runningJobs(ctx context.Context, node string) (int, error) {
	out, err := collector.RunCommand(ctx, c.squeue, "-h", "-w", node, "-t", "RUNNING", "-o", "%i")
	if err != nil {
		return 0, err
	}
	count := 0
	for _, line := range strings.Split(out, "\n") {
		if strings.TrimSpace(line) != "" {
			count++
		}
	}
	return count, nil
}

func parseKV(out string) map[string]string {
	result := map[string]string{}
	for _, token := range strings.Fields(out) {
		if !strings.Contains(token, "=") {
			continue
		}
		parts := strings.SplitN(token, "=", 2)
		result[parts[0]] = parts[1]
	}
	return result
}

func appendIntField(ms []metrics.Metric, name, raw string, labels map[string]string) []metrics.Metric {
	v, err := strconv.ParseFloat(raw, 64)
	if err == nil {
		ms = append(ms, metrics.Metric{Name: name, Labels: labels, Value: v})
	}
	return ms
}

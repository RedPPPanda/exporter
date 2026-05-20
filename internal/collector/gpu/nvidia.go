package gpu

import (
	"context"
	"encoding/csv"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type NVIDIA struct {
	command          string
	collectProcesses bool
	includeUserLabel bool
	uidLookupCommand string
	uidCacheTTL      time.Duration
	uidCache         map[string]cacheEntry
}

type cacheEntry struct {
	value     string
	expiresAt time.Time
}

type jobGPUAgg struct {
	memoryUsedBytes float64
	processes       int
}

func NewNVIDIA(cfg config.NVIDIAConfig) *NVIDIA {
	if cfg.Command == "" {
		cfg.Command = "nvidia-smi"
	}
	if cfg.UIDCacheTTL.Duration == 0 {
		cfg.UIDCacheTTL.Duration = 12 * time.Hour
	}
	return &NVIDIA{
		command:          cfg.Command,
		collectProcesses: cfg.CollectProcesses,
		includeUserLabel: cfg.IncludeUserLabel,
		uidLookupCommand: cfg.UIDLookupCommand,
		uidCacheTTL:      cfg.UIDCacheTTL.Duration,
		uidCache:         map[string]cacheEntry{},
	}
}

func (c *NVIDIA) Name() string { return "nvidia" }

func (c *NVIDIA) Collect(ctx context.Context) ([]metrics.Metric, error) {
	ms, err := c.collectGPU(ctx)
	if err != nil {
		return nil, err
	}
	if c.collectProcesses {
		ms = append(ms, c.collectApps(ctx)...)
	}
	return ms, nil
}

func (c *NVIDIA) collectGPU(ctx context.Context) ([]metrics.Metric, error) {
	query := strings.Join([]string{
		"index",
		"uuid",
		"name",
		"driver_version",
		"persistence_mode",
		"utilization.gpu",
		"utilization.memory",
		"memory.total",
		"memory.used",
		"temperature.gpu",
		"power.draw",
		"power.limit",
		"clocks.sm",
		"clocks.mem",
		"clocks.gr",
		"pcie.link.gen.current",
		"pcie.link.width.current",
		"fan.speed",
	}, ",")
	out, err := collector.RunCommand(ctx, c.command, "--query-gpu="+query, "--format=csv,noheader,nounits")
	if err != nil {
		if noNVIDIA(out) {
			return nil, nil
		}
		return nil, err
	}
	reader := csv.NewReader(strings.NewReader(out))
	reader.TrimLeadingSpace = true
	rows, err := reader.ReadAll()
	if err != nil {
		return nil, err
	}
	var ms []metrics.Metric
	for _, row := range rows {
		if len(row) < 18 {
			continue
		}
		labels := map[string]string{"index": trim(row[0]), "uuid": trim(row[1]), "name": trim(row[2])}
		ms = append(ms, metrics.Metric{Name: "gpu_info", Labels: merge(labels, map[string]string{"driver_version": trim(row[3]), "persistence_mode": trim(row[4])}), Value: 1})
		ms = appendMaybe(ms, "gpu_utilization_ratio", percent(row[5]), labels)
		ms = appendMaybe(ms, "gpu_memory_utilization_ratio", percent(row[6]), labels)
		ms = appendMaybe(ms, "gpu_memory_total_bytes", mib(row[7]), labels)
		ms = appendMaybe(ms, "gpu_memory_used_bytes", mib(row[8]), labels)
		ms = appendMaybe(ms, "gpu_memory_free_bytes", mibDiff(row[7], row[8]), labels)
		ms = appendMaybe(ms, "gpu_temperature_celsius", parse(row[9]), labels)
		ms = appendMaybe(ms, "gpu_power_watts", parse(row[10]), labels)
		ms = appendMaybe(ms, "gpu_power_limit_watts", parse(row[11]), labels)
		ms = appendMaybe(ms, "gpu_clock_sm_mhz", parse(row[12]), labels)
		ms = appendMaybe(ms, "gpu_clock_memory_mhz", parse(row[13]), labels)
		ms = appendMaybe(ms, "gpu_clock_graphics_mhz", parse(row[14]), labels)
		ms = appendMaybe(ms, "gpu_pcie_link_gen_current", parse(row[15]), labels)
		ms = appendMaybe(ms, "gpu_pcie_link_width_current", parse(row[16]), labels)
		ms = appendMaybe(ms, "gpu_fan_speed_ratio", percent(row[17]), labels)
	}
	return ms, nil
}

func (c *NVIDIA) collectApps(ctx context.Context) []metrics.Metric {
	query := "pid,gpu_uuid,process_name,used_memory"
	out, err := collector.RunCommand(ctx, c.command, "--query-compute-apps="+query, "--format=csv,noheader,nounits")
	if err != nil || noNVIDIA(out) {
		return nil
	}
	reader := csv.NewReader(strings.NewReader(out))
	reader.TrimLeadingSpace = true
	rows, err := reader.ReadAll()
	if err != nil {
		return nil
	}
	var ms []metrics.Metric
	jobAggs := map[string]*jobGPUAgg{}
	jobUsers := map[string]string{}
	for _, row := range rows {
		if len(row) < 4 {
			continue
		}
		pid := trim(row[0])
		uuid := trim(row[1])
		processName := trim(row[2])
		used := mib(row[3])
		if pid == "" || uuid == "" || used < 0 {
			continue
		}
		jobID := slurmJobID(pid)
		uid := processUID(pid)
		user := c.resolveUID(ctx, uid)
		labels := map[string]string{"pid": pid, "uuid": uuid, "process": processName}
		if jobID != "" {
			labels["job_id"] = jobID
		}
		if c.includeUserLabel {
			labels["user"] = user
		}
		ms = append(ms, metrics.Metric{Name: "gpu_process_memory_used_bytes", Labels: labels, Value: used})
		if jobID != "" {
			key := jobID + "\xff" + uuid + "\xff" + user
			if _, ok := jobAggs[key]; !ok {
				jobAggs[key] = &jobGPUAgg{}
			}
			jobAggs[key].memoryUsedBytes += used
			jobAggs[key].processes++
			jobUsers[key] = user
		}
	}
	for key, agg := range jobAggs {
		parts := strings.Split(key, "\xff")
		if len(parts) != 3 {
			continue
		}
		labels := map[string]string{"job_id": parts[0], "uuid": parts[1]}
		if c.includeUserLabel {
			labels["user"] = jobUsers[key]
		}
		ms = append(ms,
			metrics.Metric{Name: "slurm_job_gpu_memory_used_bytes", Labels: labels, Value: agg.memoryUsedBytes},
			metrics.Metric{Name: "slurm_job_gpu_processes", Labels: labels, Value: float64(agg.processes)},
		)
	}
	return ms
}

func appendMaybe(ms []metrics.Metric, name string, value float64, labels map[string]string) []metrics.Metric {
	if value >= 0 {
		ms = append(ms, metrics.Metric{Name: name, Labels: labels, Value: value})
	}
	return ms
}

func parse(raw string) float64 {
	raw = trim(raw)
	if raw == "" || raw == "[N/A]" || raw == "N/A" || raw == "Not Supported" || raw == "[Not Supported]" {
		return -1
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return -1
	}
	return v
}

func percent(raw string) float64 {
	v := parse(raw)
	if v < 0 {
		return -1
	}
	return v / 100
}

func mib(raw string) float64 {
	v := parse(raw)
	if v < 0 {
		return -1
	}
	return v * 1024 * 1024
}

func mibDiff(totalRaw, usedRaw string) float64 {
	total := mib(totalRaw)
	used := mib(usedRaw)
	if total < 0 || used < 0 {
		return -1
	}
	return total - used
}

func trim(v string) string {
	return strings.TrimSpace(v)
}

func noNVIDIA(out string) bool {
	return strings.Contains(out, "not found") || strings.Contains(out, "No devices were found") || strings.Contains(out, "NVIDIA-SMI has failed")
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

func slurmJobID(pid string) string {
	data, err := os.ReadFile(filepath.Join("/proc", pid, "environ"))
	if err != nil {
		return ""
	}
	for _, item := range strings.Split(string(data), "\x00") {
		if strings.HasPrefix(item, "SLURM_JOB_ID=") {
			return strings.TrimPrefix(item, "SLURM_JOB_ID=")
		}
		if strings.HasPrefix(item, "SLURM_JOBID=") {
			return strings.TrimPrefix(item, "SLURM_JOBID=")
		}
	}
	return ""
}

func processUID(pid string) string {
	data, err := os.ReadFile(filepath.Join("/proc", pid, "status"))
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "Uid:") {
			fields := strings.Fields(line)
			if len(fields) > 1 {
				return fields[1]
			}
		}
	}
	return ""
}

func (c *NVIDIA) resolveUID(ctx context.Context, uid string) string {
	if uid == "" {
		return "unknown"
	}
	now := time.Now()
	if entry, ok := c.uidCache[uid]; ok && now.Before(entry.expiresAt) {
		return entry.value
	}
	if c.uidLookupCommand == "" {
		c.uidCache[uid] = cacheEntry{value: uid, expiresAt: now.Add(c.uidCacheTTL)}
		return uid
	}
	out, err := collector.RunCommand(ctx, c.uidLookupCommand, "passwd", uid)
	if err != nil {
		c.uidCache[uid] = cacheEntry{value: uid, expiresAt: now.Add(5 * time.Minute)}
		return uid
	}
	line := strings.TrimSpace(strings.Split(out, "\n")[0])
	parts := strings.Split(line, ":")
	if len(parts) > 0 && parts[0] != "" {
		c.uidCache[uid] = cacheEntry{value: parts[0], expiresAt: now.Add(c.uidCacheTTL)}
		return parts[0]
	}
	c.uidCache[uid] = cacheEntry{value: uid, expiresAt: now.Add(5 * time.Minute)}
	return uid
}

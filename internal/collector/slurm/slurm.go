package slurm

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	scontrol         string
	squeue           string
	nodeName         string
	collectProcesses bool
	includeUserLabel bool
	userResolve      config.SlurmUserResolveConfig
	procPrev         map[string]procSample
	jobUserCache     map[string]cacheEntry
	uidUserCache     map[string]cacheEntry
	lastUserRefresh  time.Time
}

type procSample struct {
	cpuTicks uint64
	at       time.Time
}

type cacheEntry struct {
	value     string
	expiresAt time.Time
}

type jobAgg struct {
	processes  int
	rssBytes   float64
	readBytes  float64
	writeBytes float64
	cpuSeconds float64
}

func New(cfg config.SlurmConfig) *Collector {
	if cfg.Scontrol == "" {
		cfg.Scontrol = "scontrol"
	}
	if cfg.Squeue == "" {
		cfg.Squeue = "squeue"
	}
	if cfg.UserResolve.RefreshInterval.Duration == 0 {
		cfg.UserResolve.RefreshInterval.Duration = 5 * time.Minute
	}
	if cfg.UserResolve.JobUserCacheTTL.Duration == 0 {
		cfg.UserResolve.JobUserCacheTTL.Duration = time.Hour
	}
	if cfg.UserResolve.UIDCacheTTL.Duration == 0 {
		cfg.UserResolve.UIDCacheTTL.Duration = 12 * time.Hour
	}
	if cfg.UserResolve.UIDNegativeCacheTTL.Duration == 0 {
		cfg.UserResolve.UIDNegativeCacheTTL.Duration = 5 * time.Minute
	}
	if cfg.UserResolve.UIDLookupCommand == "" {
		cfg.UserResolve.UIDLookupCommand = "getent"
	}
	return &Collector{
		scontrol:         cfg.Scontrol,
		squeue:           cfg.Squeue,
		nodeName:         cfg.NodeName,
		collectProcesses: cfg.CollectProcesses,
		includeUserLabel: cfg.IncludeUserLabel,
		userResolve:      cfg.UserResolve,
		procPrev:         map[string]procSample{},
		jobUserCache:     map[string]cacheEntry{},
		uidUserCache:     map[string]cacheEntry{},
	}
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
	if c.collectProcesses {
		c.refreshJobUsers(ctx, node, false)
		ms = append(ms, c.collectJobProcesses(ctx)...)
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

func (c *Collector) refreshJobUsers(ctx context.Context, node string, force bool) {
	if !c.userResolve.Enabled || !c.includeUserLabel {
		return
	}
	now := time.Now()
	if !force && !c.lastUserRefresh.IsZero() && now.Sub(c.lastUserRefresh) < c.userResolve.RefreshInterval.Duration {
		return
	}
	out, err := collector.RunCommand(ctx, c.squeue, "-h", "-w", node, "-t", "RUNNING", "-o", "%i|%u")
	if err != nil {
		return
	}
	for _, line := range strings.Split(out, "\n") {
		parts := strings.Split(strings.TrimSpace(line), "|")
		if len(parts) < 2 || parts[0] == "" || parts[1] == "" {
			continue
		}
		c.jobUserCache[parts[0]] = cacheEntry{value: parts[1], expiresAt: now.Add(c.userResolve.JobUserCacheTTL.Duration)}
	}
	c.lastUserRefresh = now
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

func (c *Collector) collectJobProcesses(ctx context.Context) []metrics.Metric {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}
	pageSize := float64(os.Getpagesize())
	now := time.Now()
	nextPrev := map[string]procSample{}
	var out []metrics.Metric
	jobs := map[string]*jobAgg{}
	jobUsers := map[string]string{}
	for _, e := range entries {
		select {
		case <-ctx.Done():
			return out
		default:
		}
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		jobID := slurmJobID(pid)
		if jobID == "" {
			continue
		}
		uid := processUID(pid)
		userName := c.resolveJobUser(ctx, jobID, uid)
		jobUsers[jobID] = userName
		if _, ok := jobs[jobID]; !ok {
			jobs[jobID] = &jobAgg{}
		}
		jobs[jobID].processes++
		labels := map[string]string{"job_id": jobID, "pid": strconv.Itoa(pid)}
		if c.includeUserLabel {
			labels["user"] = userName
		}
		if cmd := commandName(pid); cmd != "" {
			labels["command"] = cmd
		}
		out = append(out, metrics.Metric{Name: "slurm_job_process_info", Labels: labels, Value: 1})
		if utime, stime, rss, ok := processStat(pid); ok {
			cpuTicks := utime + stime
			out = append(out,
				metrics.Metric{Name: "slurm_job_process_cpu_seconds_total", Labels: labels, Value: float64(cpuTicks) / 100.0},
				metrics.Metric{Name: "slurm_job_process_memory_rss_bytes", Labels: labels, Value: float64(rss) * pageSize},
			)
			jobs[jobID].cpuSeconds += float64(cpuTicks) / 100.0
			jobs[jobID].rssBytes += float64(rss) * pageSize
			key := jobID + ":" + strconv.Itoa(pid)
			if prev, ok := c.procPrev[key]; ok {
				elapsed := now.Sub(prev.at).Seconds()
				if elapsed > 0 && cpuTicks >= prev.cpuTicks {
					out = append(out, metrics.Metric{Name: "slurm_job_process_cpu_usage_ratio", Labels: labels, Value: (float64(cpuTicks-prev.cpuTicks) / 100.0) / elapsed})
				}
			}
			nextPrev[key] = procSample{cpuTicks: cpuTicks, at: now}
		}
		if readBytes, writeBytes, ok := processIO(pid); ok {
			out = append(out,
				metrics.Metric{Name: "slurm_job_process_read_bytes_total", Labels: labels, Value: float64(readBytes)},
				metrics.Metric{Name: "slurm_job_process_write_bytes_total", Labels: labels, Value: float64(writeBytes)},
			)
			jobs[jobID].readBytes += float64(readBytes)
			jobs[jobID].writeBytes += float64(writeBytes)
		}
	}
	for jobID, agg := range jobs {
		labels := map[string]string{"job_id": jobID}
		if c.includeUserLabel {
			labels["user"] = jobUsers[jobID]
		}
		out = append(out,
			metrics.Metric{Name: "slurm_job_processes", Labels: labels, Value: float64(agg.processes)},
			metrics.Metric{Name: "slurm_job_cpu_seconds_total", Labels: labels, Value: agg.cpuSeconds},
			metrics.Metric{Name: "slurm_job_memory_rss_bytes", Labels: labels, Value: agg.rssBytes},
			metrics.Metric{Name: "slurm_job_read_bytes_total", Labels: labels, Value: agg.readBytes},
			metrics.Metric{Name: "slurm_job_write_bytes_total", Labels: labels, Value: agg.writeBytes},
		)
	}
	out = append(out, metrics.Metric{Name: "slurm_job_process_network_metrics_supported", Labels: map[string]string{"method": "procfs"}, Value: 0})
	c.procPrev = nextPrev
	return out
}

func (c *Collector) resolveJobUser(ctx context.Context, jobID, uid string) string {
	if !c.includeUserLabel {
		return ""
	}
	now := time.Now()
	if entry, ok := c.jobUserCache[jobID]; ok && now.Before(entry.expiresAt) && entry.value != "" {
		return entry.value
	}
	if uid != "" {
		userName := c.resolveUID(ctx, uid)
		if userName != "" {
			c.jobUserCache[jobID] = cacheEntry{value: userName, expiresAt: now.Add(c.userResolve.JobUserCacheTTL.Duration)}
			return userName
		}
	}
	return "unknown"
}

func (c *Collector) resolveUID(ctx context.Context, uid string) string {
	if !c.userResolve.Enabled || uid == "" {
		return uid
	}
	now := time.Now()
	if entry, ok := c.uidUserCache[uid]; ok && now.Before(entry.expiresAt) {
		return entry.value
	}
	if c.userResolve.UIDLookupCommand == "" {
		c.uidUserCache[uid] = cacheEntry{value: uid, expiresAt: now.Add(c.userResolve.UIDNegativeCacheTTL.Duration)}
		return uid
	}
	out, err := collector.RunCommand(ctx, c.userResolve.UIDLookupCommand, "passwd", uid)
	if err != nil {
		c.uidUserCache[uid] = cacheEntry{value: uid, expiresAt: now.Add(c.userResolve.UIDNegativeCacheTTL.Duration)}
		return uid
	}
	line := strings.TrimSpace(strings.Split(out, "\n")[0])
	parts := strings.Split(line, ":")
	if len(parts) > 0 && parts[0] != "" {
		c.uidUserCache[uid] = cacheEntry{value: parts[0], expiresAt: now.Add(c.userResolve.UIDCacheTTL.Duration)}
		return parts[0]
	}
	c.uidUserCache[uid] = cacheEntry{value: uid, expiresAt: now.Add(c.userResolve.UIDNegativeCacheTTL.Duration)}
	return uid
}

func slurmJobID(pid int) string {
	data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "environ"))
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

func commandName(pid int) string {
	data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "comm"))
	if err == nil {
		return strings.TrimSpace(string(data))
	}
	return ""
}

func processUID(pid int) string {
	data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "status"))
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

func processStat(pid int) (uint64, uint64, int64, bool) {
	data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
	if err != nil {
		return 0, 0, 0, false
	}
	text := string(data)
	end := strings.LastIndex(text, ")")
	if end < 0 || len(text) <= end+2 {
		return 0, 0, 0, false
	}
	fields := strings.Fields(text[end+2:])
	if len(fields) < 22 {
		return 0, 0, 0, false
	}
	utime, err1 := strconv.ParseUint(fields[11], 10, 64)
	stime, err2 := strconv.ParseUint(fields[12], 10, 64)
	rss, err3 := strconv.ParseInt(fields[21], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil {
		return 0, 0, 0, false
	}
	return utime, stime, rss, true
}

func processIO(pid int) (uint64, uint64, bool) {
	data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "io"))
	if err != nil {
		return 0, 0, false
	}
	var readBytes, writeBytes uint64
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		value, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			continue
		}
		switch strings.TrimSuffix(fields[0], ":") {
		case "read_bytes":
			readBytes = value
		case "write_bytes":
			writeBytes = value
		}
	}
	return readBytes, writeBytes, true
}

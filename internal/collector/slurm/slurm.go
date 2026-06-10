package slurm

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/collector/slurmparse"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	scontrol                 string
	squeue                   string
	nodeName                 string
	schedulerRefreshInterval time.Duration
	collectProcesses         bool
	includeUserLabel         bool
	processMethods           []string
	cgroup                   config.SlurmCgroupConfig
	jobDirPatterns           []*regexp.Regexp
	userResolve              config.SlurmUserResolveConfig
	schedulerCache           schedulerSnapshot
	procPrev                 map[string]procSample
	jobUserCache             map[string]cacheEntry
	uidUserCache             map[string]cacheEntry
}

type schedulerSnapshot struct {
	fields          map[string]string
	runningJobUsers map[string]string
	runningKnown    bool
	runningJobCount int
	at              time.Time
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
	identity   slurmProcessIdentity
}

type discoveredJob struct {
	pids        map[int]bool
	memoryBytes float64
	identity    slurmProcessIdentity
}

type slurmProcessIdentity struct {
	JobID       string
	ArrayJobID  string
	ArrayTaskID string
}

func (id slurmProcessIdentity) arrayDisplayID() string {
	if id.ArrayJobID == "" || id.ArrayTaskID == "" || strings.EqualFold(id.ArrayTaskID, "N/A") {
		return ""
	}
	return id.ArrayJobID + "_" + id.ArrayTaskID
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
	if cfg.SchedulerRefreshInterval.Duration == 0 {
		cfg.SchedulerRefreshInterval.Duration = cfg.UserResolve.RefreshInterval.Duration
	}
	if cfg.UserResolve.JobUserCacheTTL.Duration == 0 {
		cfg.UserResolve.JobUserCacheTTL.Duration = time.Hour
	}
	if cfg.UserResolve.UIDCacheTTL.Duration == 0 {
		cfg.UserResolve.UIDCacheTTL.Duration = 365 * 24 * time.Hour
	}
	if cfg.UserResolve.UIDNegativeCacheTTL.Duration == 0 {
		cfg.UserResolve.UIDNegativeCacheTTL.Duration = 5 * time.Minute
	}
	if cfg.UserResolve.UIDLookupCommand == "" {
		cfg.UserResolve.UIDLookupCommand = "getent"
	}
	if len(cfg.ProcessDiscovery.Methods) == 0 {
		cfg.ProcessDiscovery.Methods = []string{"cgroup", "environ"}
	}
	if len(cfg.Cgroup.ProcFilePatterns) == 0 {
		cfg.Cgroup.ProcFilePatterns = []string{"cgroup.procs", "tasks"}
	}
	if cfg.Cgroup.MaxWalkDepth <= 0 {
		cfg.Cgroup.MaxWalkDepth = 10
	}
	return &Collector{
		scontrol:                 cfg.Scontrol,
		squeue:                   cfg.Squeue,
		nodeName:                 cfg.NodeName,
		schedulerRefreshInterval: cfg.SchedulerRefreshInterval.Duration,
		collectProcesses:         cfg.CollectProcesses,
		includeUserLabel:         cfg.IncludeUserLabel,
		processMethods:           cfg.ProcessDiscovery.Methods,
		cgroup:                   cfg.Cgroup,
		jobDirPatterns:           collector.CompileRegexps(cfg.Cgroup.JobDirPatterns),
		userResolve:              cfg.UserResolve,
		procPrev:                 map[string]procSample{},
		jobUserCache:             map[string]cacheEntry{},
		uidUserCache:             map[string]cacheEntry{},
	}
}

func (c *Collector) Name() string { return "slurm" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	node := c.nodeName
	if node == "" {
		host, _ := os.Hostname()
		node = host
	}
	snapshot, err := c.schedulerSnapshot(ctx, node)
	if err != nil {
		return nil, err
	}
	fields := snapshot.fields
	labels := map[string]string{"node": node}
	var ms []metrics.Metric
	ms = append(ms,
		metrics.Metric{Name: "slurm_node_info", Labels: labels, Value: 1},
		metrics.Metric{Name: "slurm_scheduler_cache_age_seconds", Labels: labels, Value: time.Since(snapshot.at).Seconds()},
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
	totalGPUs := slurmparse.ParseGPUCount(fields["CfgTRES"])
	if totalGPUs <= 0 {
		totalGPUs = slurmparse.ParseGPUCount(fields["Gres"])
	}
	if totalGPUs > 0 {
		ms = append(ms, metrics.Metric{Name: "slurm_node_gpus_total", Labels: labels, Value: totalGPUs})
	}
	if allocatedGPUs := slurmparse.ParseGPUCount(fields["AllocTRES"]); allocatedGPUs > 0 {
		ms = append(ms, metrics.Metric{Name: "slurm_node_gpus_allocated", Labels: labels, Value: allocatedGPUs})
	}
	runningJobUsers := snapshot.runningJobUsers
	runningJobsKnown := snapshot.runningKnown
	if runningJobsKnown {
		ms = append(ms, metrics.Metric{Name: "slurm_node_jobs_running", Labels: labels, Value: float64(snapshot.runningJobCount)})
		c.refreshJobUsersFromMap(runningJobUsers)
	}
	if c.collectProcesses {
		ms = append(ms, c.collectJobProcesses(ctx, runningJobUsers, runningJobsKnown)...)
	}
	return ms, nil
}

func (c *Collector) schedulerSnapshot(ctx context.Context, node string) (schedulerSnapshot, error) {
	now := time.Now()
	if c.schedulerCache.fields != nil && now.Sub(c.schedulerCache.at) < c.schedulerRefreshInterval {
		return c.schedulerCache, nil
	}
	out, err := collector.RunCommand(ctx, c.scontrol, "show", "node", node)
	if err != nil {
		if c.schedulerCache.fields != nil {
			return c.schedulerCache, nil
		}
		return schedulerSnapshot{}, err
	}
	snap := schedulerSnapshot{
		fields:          parseKV(out),
		runningJobUsers: map[string]string{},
		at:              now,
	}
	if jobs, err := c.runningJobUsers(ctx, node); err == nil {
		snap.runningJobUsers = jobs
		snap.runningKnown = true
		snap.runningJobCount = len(jobs)
	} else if c.schedulerCache.fields != nil {
		snap.runningJobUsers = c.schedulerCache.runningJobUsers
		snap.runningKnown = c.schedulerCache.runningKnown
		snap.runningJobCount = c.schedulerCache.runningJobCount
	}
	c.schedulerCache = snap
	return snap, nil
}

func (c *Collector) runningJobUsers(ctx context.Context, node string) (map[string]string, error) {
	out, err := collector.RunCommand(ctx, c.squeue, "-h", "-w", node, "-t", "RUNNING", "-o", slurmparse.Format("%i", "%u"))
	if err != nil {
		return nil, err
	}
	jobs := map[string]string{}
	for _, line := range strings.Split(out, "\n") {
		parts, ok := slurmparse.SplitExact(line, 2)
		if !ok || parts[0] == "" {
			continue
		}
		jobs[parts[0]] = parts[1]
	}
	return jobs, nil
}

func (c *Collector) refreshJobUsersFromMap(users map[string]string) {
	if !c.userResolve.Enabled || !c.includeUserLabel || len(users) == 0 {
		return
	}
	now := time.Now()
	for jobID, user := range users {
		if jobID != "" && user != "" {
			c.jobUserCache[jobID] = cacheEntry{value: user, expiresAt: now.Add(c.userResolve.JobUserCacheTTL.Duration)}
		}
	}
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

func (c *Collector) collectJobProcesses(ctx context.Context, runningJobs map[string]string, runningJobsKnown bool) []metrics.Metric {
	discovered, method := c.discoverJobProcesses(ctx)
	if len(discovered) == 0 {
		return nil
	}
	pageSize := float64(os.Getpagesize())
	now := time.Now()
	nextPrev := map[string]procSample{}
	var out []metrics.Metric
	jobs := map[string]*jobAgg{}
	jobUsers := map[string]string{}
	staleJobs := 0
	staleJobsWithProcesses := 0
	staleEmptyJobs := 0
	out = append(out, metrics.Metric{Name: "slurm_job_process_discovery_jobs", Labels: map[string]string{"method": method}, Value: float64(len(discovered))})
	for jobID, job := range discovered {
		c.enrichDiscoveredJobIdentity(jobID, job)
		if runningJobsKnown {
			if !jobIsRunning(jobID, job.identity, runningJobs) {
				staleJobs++
				if len(job.pids) == 0 && job.memoryBytes <= 0 {
					staleEmptyJobs++
					continue
				}
				if len(job.pids) > 0 {
					staleJobsWithProcesses++
				}
				staleLabels := jobLabels(jobID, job.identity)
				if c.includeUserLabel {
					staleLabels["user"] = c.resolveJobUserWithAliases(ctx, jobID, []string{job.identity.arrayDisplayID(), job.identity.ArrayJobID}, "")
				}
				out = append(out,
					metrics.Metric{Name: "slurm_job_stale_info", Labels: staleLabels, Value: 1},
					metrics.Metric{Name: "slurm_job_stale_processes", Labels: staleLabels, Value: float64(len(job.pids))},
				)
				if job.memoryBytes > 0 {
					out = append(out, metrics.Metric{Name: "slurm_job_stale_cgroup_memory_current_bytes", Labels: staleLabels, Value: job.memoryBytes})
				}
				continue
			}
		}
		if _, ok := jobs[jobID]; !ok {
			jobs[jobID] = &jobAgg{}
		}
		jobs[jobID].identity = job.identity
		if job.memoryBytes >= 0 {
			labels := jobLabels(jobID, job.identity)
			if c.includeUserLabel {
				labels["user"] = c.resolveJobUserWithAliases(ctx, jobID, []string{job.identity.arrayDisplayID(), job.identity.ArrayJobID}, "")
			}
			out = append(out, metrics.Metric{Name: "slurm_job_cgroup_memory_current_bytes", Labels: labels, Value: job.memoryBytes})
		}
		for pid := range job.pids {
			select {
			case <-ctx.Done():
				return out
			default:
			}
			uid := processUID(pid)
			userName := c.resolveJobUserWithAliases(ctx, jobID, []string{job.identity.arrayDisplayID(), job.identity.ArrayJobID}, uid)
			jobUsers[jobID] = userName
			jobs[jobID].processes++
			labels := jobLabels(jobID, job.identity)
			labels["pid"] = strconv.Itoa(pid)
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
	}
	if runningJobsKnown {
		out = append(out,
			metrics.Metric{Name: "slurm_job_stale_cgroups", Labels: map[string]string{"method": method}, Value: float64(staleJobs)},
			metrics.Metric{Name: "slurm_job_stale_cgroups_with_processes", Labels: map[string]string{"method": method}, Value: float64(staleJobsWithProcesses)},
			metrics.Metric{Name: "slurm_job_stale_empty_cgroups", Labels: map[string]string{"method": method}, Value: float64(staleEmptyJobs)},
		)
	}
	for jobID, agg := range jobs {
		labels := jobLabels(jobID, agg.identity)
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

func (c *Collector) discoverJobProcesses(ctx context.Context) (map[string]*discoveredJob, string) {
	var cgroupJobs map[string]*discoveredJob
	for _, method := range c.processMethods {
		switch strings.ToLower(strings.TrimSpace(method)) {
		case "cgroup":
			cgroupJobs = c.discoverCgroupJobs(ctx)
			if hasDiscoveredPIDs(cgroupJobs) {
				return cgroupJobs, "cgroup"
			}
		case "environ", "proc", "procfs":
			jobs := c.discoverEnvironJobs(ctx)
			if len(jobs) > 0 {
				mergeDiscoveredJobs(jobs, cgroupJobs)
				return jobs, "environ"
			}
		}
	}
	if len(cgroupJobs) > 0 {
		return cgroupJobs, "cgroup"
	}
	return nil, ""
}

func hasDiscoveredPIDs(jobs map[string]*discoveredJob) bool {
	for _, job := range jobs {
		if len(job.pids) > 0 {
			return true
		}
	}
	return false
}

func mergeDiscoveredJobs(dst, src map[string]*discoveredJob) {
	for jobID, srcJob := range src {
		dstJob := ensureDiscoveredJob(dst, jobID)
		for pid := range srcJob.pids {
			dstJob.pids[pid] = true
		}
		if srcJob.memoryBytes >= 0 {
			dstJob.memoryBytes = srcJob.memoryBytes
		}
	}
}

func (c *Collector) discoverCgroupJobs(ctx context.Context) map[string]*discoveredJob {
	if !c.cgroup.Enabled {
		return nil
	}
	jobs := map[string]*discoveredJob{}
	for _, root := range c.cgroup.Roots {
		select {
		case <-ctx.Done():
			return jobs
		default:
		}
		info, err := os.Stat(root)
		if err != nil || !info.IsDir() {
			continue
		}
		_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
			if err != nil || !d.IsDir() {
				return nil
			}
			if c.cgroup.MaxWalkDepth > 0 && pathDepth(root, path) > c.cgroup.MaxWalkDepth {
				return filepath.SkipDir
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
			jobID := c.jobIDFromPath(path)
			if jobID == "" {
				return nil
			}
			job := ensureDiscoveredJob(jobs, jobID)
			for _, pid := range readPIDsFromPatterns(path, c.cgroup.ProcFilePatterns) {
				job.pids[pid] = true
			}
			if c.jobIDFromBase(path) == jobID {
				if mem, ok := readFirstUintFile(path, c.cgroup.MemoryCurrentFiles); ok {
					job.memoryBytes = float64(mem)
				}
			}
			return nil
		})
	}
	for jobID, job := range jobs {
		if len(job.pids) == 0 && job.memoryBytes < 0 {
			delete(jobs, jobID)
		}
	}
	return jobs
}

func pathDepth(root, path string) int {
	rel, err := filepath.Rel(root, path)
	if err != nil || rel == "." {
		return 0
	}
	return len(strings.Split(rel, string(os.PathSeparator)))
}

func (c *Collector) discoverEnvironJobs(ctx context.Context) map[string]*discoveredJob {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}
	jobs := map[string]*discoveredJob{}
	for _, e := range entries {
		select {
		case <-ctx.Done():
			return jobs
		default:
		}
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		identity := slurmProcessIdentityFromPID(pid)
		if identity.JobID == "" {
			continue
		}
		job := ensureDiscoveredJob(jobs, identity.JobID)
		job.pids[pid] = true
		if identity.ArrayJobID != "" && identity.ArrayTaskID != "" {
			job.identity = identity
		}
	}
	return jobs
}

func (c *Collector) enrichDiscoveredJobIdentity(jobID string, job *discoveredJob) {
	if job == nil || (job.identity.ArrayJobID != "" && job.identity.ArrayTaskID != "") {
		return
	}
	for pid := range job.pids {
		identity := slurmProcessIdentityFromPID(pid)
		if identity.JobID == "" {
			continue
		}
		if identity.JobID == jobID || jobID == identity.arrayDisplayID() || jobID == identity.ArrayJobID {
			job.identity = identity
			return
		}
	}
}

func jobIsRunning(jobID string, identity slurmProcessIdentity, runningJobs map[string]string) bool {
	for _, candidate := range []string{jobID, identity.JobID, identity.arrayDisplayID(), identity.ArrayJobID} {
		if candidate == "" {
			continue
		}
		if _, ok := runningJobs[candidate]; ok {
			return true
		}
	}
	return false
}

func jobLabels(jobID string, identity slurmProcessIdentity) map[string]string {
	return map[string]string{
		"job_id":           jobID,
		"array_job_id":     identity.ArrayJobID,
		"array_task_id":    identity.ArrayTaskID,
		"array_display_id": identity.arrayDisplayID(),
	}
}

func (c *Collector) jobIDFromPath(path string) string {
	for _, re := range c.jobDirPatterns {
		matches := re.FindStringSubmatch(path)
		if len(matches) > 1 {
			return matches[1]
		}
	}
	return ""
}

func (c *Collector) jobIDFromBase(path string) string {
	base := filepath.Base(path)
	for _, re := range c.jobDirPatterns {
		matches := re.FindStringSubmatch(base)
		if len(matches) > 1 {
			return matches[1]
		}
	}
	return ""
}

func ensureDiscoveredJob(jobs map[string]*discoveredJob, jobID string) *discoveredJob {
	job, ok := jobs[jobID]
	if !ok {
		job = &discoveredJob{pids: map[int]bool{}, memoryBytes: -1}
		jobs[jobID] = job
	}
	return job
}

func readPIDsFromPatterns(root string, patterns []string) []int {
	seen := map[int]bool{}
	for _, pattern := range patterns {
		matches, _ := filepath.Glob(filepath.Join(root, pattern))
		for _, path := range matches {
			for _, pid := range readPIDFile(path) {
				seen[pid] = true
			}
		}
	}
	out := make([]int, 0, len(seen))
	for pid := range seen {
		out = append(out, pid)
	}
	return out
}

func readPIDFile(path string) []int {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var out []int
	for _, field := range strings.Fields(string(data)) {
		pid, err := strconv.Atoi(field)
		if err == nil && pid > 0 {
			out = append(out, pid)
		}
	}
	return out
}

func readFirstUintFile(root string, names []string) (uint64, bool) {
	for _, name := range names {
		data, err := os.ReadFile(filepath.Join(root, name))
		if err != nil {
			continue
		}
		value, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
		if err == nil {
			return value, true
		}
	}
	return 0, false
}

func (c *Collector) resolveJobUser(ctx context.Context, jobID, uid string) string {
	return c.resolveJobUserWithAliases(ctx, jobID, nil, uid)
}

func (c *Collector) resolveJobUserWithAliases(ctx context.Context, jobID string, aliases []string, uid string) string {
	if !c.includeUserLabel {
		return ""
	}
	now := time.Now()
	if entry, ok := c.jobUserCache[jobID]; ok && now.Before(entry.expiresAt) && entry.value != "" {
		return entry.value
	}
	for _, alias := range aliases {
		if alias == "" || alias == jobID {
			continue
		}
		if entry, ok := c.jobUserCache[alias]; ok && now.Before(entry.expiresAt) && entry.value != "" {
			c.jobUserCache[jobID] = cacheEntry{value: entry.value, expiresAt: entry.expiresAt}
			return entry.value
		}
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

func slurmProcessIdentityFromPID(pid int) slurmProcessIdentity {
	data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "environ"))
	if err != nil {
		return slurmProcessIdentity{}
	}
	return slurmProcessIdentityFromEnviron(string(data))
}

func slurmProcessIdentityFromEnviron(environ string) slurmProcessIdentity {
	var identity slurmProcessIdentity
	for _, item := range strings.Split(environ, "\x00") {
		if strings.HasPrefix(item, "SLURM_JOB_ID=") {
			identity.JobID = strings.TrimPrefix(item, "SLURM_JOB_ID=")
			continue
		}
		if strings.HasPrefix(item, "SLURM_JOBID=") {
			if identity.JobID == "" {
				identity.JobID = strings.TrimPrefix(item, "SLURM_JOBID=")
			}
			continue
		}
		if strings.HasPrefix(item, "SLURM_ARRAY_JOB_ID=") {
			identity.ArrayJobID = strings.TrimPrefix(item, "SLURM_ARRAY_JOB_ID=")
			continue
		}
		if strings.HasPrefix(item, "SLURM_ARRAY_TASK_ID=") {
			identity.ArrayTaskID = strings.TrimPrefix(item, "SLURM_ARRAY_TASK_ID=")
			continue
		}
	}
	return identity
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

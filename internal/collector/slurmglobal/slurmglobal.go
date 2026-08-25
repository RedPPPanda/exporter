package slurmglobal

import (
	"context"
	"encoding/json"
	"os"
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
	scontrol                string
	squeue                  string
	includeJobs             bool
	includeNodes            bool
	includeJobNodes         bool
	jobNodeCacheTTL         time.Duration
	jobNodeFailedRetryTTL   time.Duration
	jobNodeRetainTTL        time.Duration
	includeJobDetailPaths   bool
	jobDetailCacheTTL       time.Duration
	jobDetailFailedRetryTTL time.Duration
	jobDetailCachePath      string
	jobDetailPathLabels     []string
	states                  []string
	jobQueryMu              sync.Mutex
	jobQueryFormat          *jobListFormat
	jobNodeMu               sync.Mutex
	jobNodeCache            map[string]jobNodeCacheEntry
	jobDetailMu             sync.Mutex
	jobDetailCache          map[string]jobDetailCacheEntry
	jobRawMu                sync.Mutex
	jobRawCache             map[string]jobRawCacheEntry
}

type jobNodeCacheEntry struct {
	metrics   []metrics.Metric
	expiresAt time.Time
	retainAt  time.Time
	ok        bool
}

type jobDetailCacheEntry struct {
	metrics   []metrics.Metric
	expiresAt time.Time
	ok        bool
}

type persistedJobDetailEntry struct {
	Labels    map[string]string `json:"labels"`
	ExpiresAt int64             `json:"expires_at"`
}

type jobRawCacheEntry struct {
	raw       string
	expiresAt time.Time
	ok        bool
}

type jobSummary struct {
	id, arrayJobID, arrayTaskID, name, user, state, partition string
}

type jobListFormat int

const (
	jobListFallback jobListFormat = iota
	jobListExtended
	jobListArrayExtended
)

type jobListEntry struct {
	id, arrayJobID, arrayTaskID, name, user, state, partition string
	nodes, cpus, memory, gres, elapsed, timeLimit, start      string
	reason, submit, timeLeft                                  string
	extended                                                  bool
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
	if cfg.JobNodeCacheTTL.Duration <= 0 {
		cfg.JobNodeCacheTTL.Duration = 24 * time.Hour
	}
	if cfg.JobNodeFailedRetryTTL.Duration <= 0 {
		cfg.JobNodeFailedRetryTTL.Duration = time.Minute
	}
	if cfg.JobNodeRetainTTL.Duration <= 0 {
		cfg.JobNodeRetainTTL.Duration = 10 * time.Minute
	}
	if cfg.JobDetailCacheTTL.Duration <= 0 {
		cfg.JobDetailCacheTTL.Duration = 30 * 24 * time.Hour
	}
	if cfg.JobDetailFailedRetryTTL.Duration <= 0 {
		cfg.JobDetailFailedRetryTTL.Duration = 5 * time.Minute
	}
	if cfg.JobDetailCachePath == "" {
		cfg.JobDetailCachePath = "/var/lib/cluster-metrics-exporter/slurm_job_detail_cache.json"
	}
	if cfg.JobDetailCachePath == "-" {
		cfg.JobDetailCachePath = ""
	}
	if len(cfg.JobDetailPathLabels) == 0 {
		cfg.JobDetailPathLabels = []string{"command", "workdir", "stdout", "stderr"}
	}
	c := &Collector{
		scontrol:                cfg.Scontrol,
		squeue:                  cfg.Squeue,
		includeJobs:             cfg.IncludeJobs,
		includeNodes:            cfg.IncludeNodes,
		includeJobNodes:         cfg.IncludeJobNodes,
		jobNodeCacheTTL:         cfg.JobNodeCacheTTL.Duration,
		jobNodeFailedRetryTTL:   cfg.JobNodeFailedRetryTTL.Duration,
		jobNodeRetainTTL:        cfg.JobNodeRetainTTL.Duration,
		includeJobDetailPaths:   cfg.IncludeJobDetailPaths,
		jobDetailCacheTTL:       cfg.JobDetailCacheTTL.Duration,
		jobDetailFailedRetryTTL: cfg.JobDetailFailedRetryTTL.Duration,
		jobDetailCachePath:      cfg.JobDetailCachePath,
		jobDetailPathLabels:     cfg.JobDetailPathLabels,
		states:                  cfg.States,
		jobNodeCache:            map[string]jobNodeCacheEntry{},
		jobDetailCache:          map[string]jobDetailCacheEntry{},
		jobRawCache:             map[string]jobRawCacheEntry{},
	}
	c.loadJobDetailCache()
	return c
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
	if c.includeJobNodes {
		ms, err := c.collectJobNodes(ctx)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
		} else {
			out = append(out, ms...)
		}
	}
	if c.includeJobDetailPaths {
		ms, err := c.collectJobDetails(ctx)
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
	raw, format, err := c.queryJobs(ctx)
	if err != nil {
		return nil, err
	}
	return c.parseJobs(raw, format), nil
}

func (c *Collector) queryJobs(ctx context.Context) (string, jobListFormat, error) {
	c.jobQueryMu.Lock()
	defer c.jobQueryMu.Unlock()
	if c.jobQueryFormat != nil {
		raw, err := c.queryJobsWithFormat(ctx, *c.jobQueryFormat)
		return raw, *c.jobQueryFormat, err
	}
	var lastErr error
	for _, format := range []jobListFormat{jobListArrayExtended, jobListExtended, jobListFallback} {
		raw, err := c.queryJobsWithFormat(ctx, format)
		if err == nil {
			c.jobQueryFormat = &format
			return raw, format, nil
		}
		lastErr = err
	}
	return "", jobListFallback, lastErr
}

func (c *Collector) queryJobsWithFormat(ctx context.Context, format jobListFormat) (string, error) {
	fields := slurmparse.Format("%i", "%j", "%u", "%T", "%P", "%D", "%C", "%m", "%b", "%M", "%l", "%S", "%R")
	if format == jobListExtended {
		fields = slurmparse.Format("%i", "%j", "%u", "%T", "%P", "%D", "%C", "%m", "%b", "%M", "%l", "%S", "%R", "%V", "%L")
	}
	if format == jobListArrayExtended {
		fields = slurmparse.Format("%i", "%F", "%K", "%j", "%u", "%T", "%P", "%D", "%C", "%m", "%b", "%M", "%l", "%S", "%R", "%V", "%L")
	}
	return collector.RunCommand(ctx, c.squeue, "-h", "-t", strings.Join(c.states, ","), "-o", fields)
}

func (c *Collector) parseJobs(raw string, format jobListFormat) []metrics.Metric {
	counts := map[string]int{}
	var out []metrics.Metric
	badRows := 0
	now := time.Now()
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		expectedFields := jobListExpectedFields(format)
		parts, ok := slurmparse.SplitExact(line, expectedFields)
		if !ok {
			badRows++
			continue
		}
		row := parseJobListEntry(parts, format)
		if !slurmparse.ValidState(row.state) {
			badRows++
			continue
		}
		state := normalizeState(row.state)
		if row.id == "" {
			badRows++
			continue
		}
		labels := jobLabels(jobSummary{
			id:          row.id,
			arrayJobID:  row.arrayJobID,
			arrayTaskID: row.arrayTaskID,
			name:        row.name,
			user:        row.user,
			state:       state,
			partition:   row.partition,
		})
		out = append(out,
			metrics.Metric{Name: "slurm_job_info", Labels: merge(labels, map[string]string{"reason": row.reason}), Value: 1},
			metrics.Metric{Name: "slurm_job_state", Labels: labels, Value: 1},
		)
		out = appendFloat(out, "slurm_job_nodes_requested", row.nodes, labels)
		out = appendFloat(out, "slurm_job_cpus_requested", row.cpus, labels)
		appendJobTimeMetrics(&out, labels, state, row, now)
		if mem := parseMemoryMB(row.memory); mem >= 0 {
			out = append(out, metrics.Metric{Name: "slurm_job_memory_requested_megabytes", Labels: labels, Value: mem})
		}
		if gres := strings.TrimSpace(row.gres); gres != "" && gres != "N/A" {
			out = append(out, metrics.Metric{Name: "slurm_job_gres_info", Labels: merge(labels, map[string]string{"gres": gres}), Value: 1})
			if gpus := slurmparse.ParseGPUCount(gres); gpus > 0 {
				out = append(out, metrics.Metric{Name: "slurm_job_gpus_requested", Labels: labels, Value: gpus})
			}
		}
		counts[state+"\xff"+row.partition]++
	}
	out = append(out, metrics.Metric{Name: "slurm_job_parse_bad_rows_total", Value: float64(badRows)})
	for key, count := range counts {
		parts := strings.Split(key, "\xff")
		out = append(out, metrics.Metric{Name: "slurm_jobs", Labels: map[string]string{"state": parts[0], "partition": parts[1]}, Value: float64(count)})
	}
	return out
}

func jobListExpectedFields(format jobListFormat) int {
	switch format {
	case jobListArrayExtended:
		return 17
	case jobListExtended:
		return 15
	default:
		return 13
	}
}

func parseJobListEntry(parts []string, format jobListFormat) jobListEntry {
	if format == jobListArrayExtended {
		return jobListEntry{
			id: parts[0], arrayJobID: normalizeArrayJobID(parts[0], parts[1], parts[2]), arrayTaskID: normalizeArrayTaskID(parts[2]),
			name: parts[3], user: parts[4], state: parts[5], partition: parts[6], nodes: parts[7], cpus: parts[8], memory: parts[9], gres: parts[10],
			elapsed: parts[11], timeLimit: parts[12], start: parts[13], reason: parts[14], submit: parts[15], timeLeft: parts[16], extended: true,
		}
	}
	entry := jobListEntry{
		id: parts[0], name: parts[1], user: parts[2], state: parts[3], partition: parts[4], nodes: parts[5], cpus: parts[6], memory: parts[7], gres: parts[8],
		elapsed: parts[9], timeLimit: parts[10], start: parts[11], reason: parts[12],
	}
	if format == jobListExtended {
		entry.submit = parts[13]
		entry.timeLeft = parts[14]
		entry.extended = true
	}
	return entry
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
		for _, flag := range nodeStateFlags(fields["State"]) {
			out = append(out, metrics.Metric{Name: "slurm_node_state_flag", Labels: map[string]string{"node": name, "flag": flag}, Value: 1})
		}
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

func (c *Collector) collectJobNodes(ctx context.Context) ([]metrics.Metric, error) {
	jobs, err := c.runningJobs(ctx)
	if err != nil {
		return nil, err
	}
	c.jobNodeMu.Lock()
	defer c.jobNodeMu.Unlock()
	now := time.Now()
	active := map[string]bool{}
	var out []metrics.Metric
	failures := 0
	cacheHits := 0
	for _, job := range jobs {
		active[job.id] = true
		if cached, ok := c.jobNodeCache[job.id]; ok && cached.expiresAt.After(now) {
			if cached.ok {
				cacheHits++
				out = append(out, cached.metrics...)
			}
			continue
		}
		raw, ok := c.getJobDetailRaw(ctx, job.id, c.jobNodeCacheTTL, c.jobNodeFailedRetryTTL)
		if !ok {
			failures++
			c.jobNodeCache[job.id] = jobNodeCacheEntry{expiresAt: now.Add(c.jobNodeFailedRetryTTL), retainAt: now.Add(c.jobNodeRetainTTL)}
			continue
		}
		metricsForJob := parseJobNodeDetail(raw, job)
		if len(metricsForJob) == 0 {
			failures++
			c.jobNodeCache[job.id] = jobNodeCacheEntry{expiresAt: now.Add(c.jobNodeFailedRetryTTL), retainAt: now.Add(c.jobNodeRetainTTL)}
			continue
		}
		c.jobNodeCache[job.id] = jobNodeCacheEntry{metrics: metricsForJob, expiresAt: now.Add(c.jobNodeCacheTTL), retainAt: now.Add(c.jobNodeRetainTTL), ok: true}
		out = append(out, metricsForJob...)
	}
	for jobID, cached := range c.jobNodeCache {
		if active[jobID] {
			continue
		}
		if cached.retainAt.After(now) {
			if cached.ok {
				out = append(out, cached.metrics...)
			}
			continue
		}
		delete(c.jobNodeCache, jobID)
	}
	out = append(out,
		metrics.Metric{Name: "slurm_job_node_jobs_discovered", Value: float64(len(jobs))},
		metrics.Metric{Name: "slurm_job_node_cache_entries", Value: float64(len(c.jobNodeCache))},
		metrics.Metric{Name: "slurm_job_node_cache_hits", Value: float64(cacheHits)},
		metrics.Metric{Name: "slurm_job_node_query_failures", Value: float64(failures)},
	)
	return out, nil
}

func (c *Collector) runningJobs(ctx context.Context) ([]jobSummary, error) {
	format := slurmparse.Format("%i", "%F", "%K", "%j", "%u", "%T", "%P")
	raw, err := collector.RunCommand(ctx, c.squeue, "-h", "-t", "RUNNING,COMPLETING", "-o", format)
	if err != nil {
		format = slurmparse.Format("%i", "%j", "%u", "%T", "%P")
		raw, err = collector.RunCommand(ctx, c.squeue, "-h", "-t", "RUNNING,COMPLETING", "-o", format)
		return parseJobSummaries(raw, false), err
	}
	return parseJobSummaries(raw, true), nil
}

func (c *Collector) detailJobs(ctx context.Context) ([]jobSummary, error) {
	format := slurmparse.Format("%i", "%F", "%K", "%j", "%u", "%T", "%P")
	raw, err := collector.RunCommand(ctx, c.squeue, "-h", "-t", strings.Join(c.states, ","), "-o", format)
	if err != nil {
		format = slurmparse.Format("%i", "%j", "%u", "%T", "%P")
		raw, err = collector.RunCommand(ctx, c.squeue, "-h", "-t", strings.Join(c.states, ","), "-o", format)
		return parseJobSummaries(raw, false), err
	}
	return parseJobSummaries(raw, true), nil
}

func parseJobSummaries(raw string, hasArrayFields bool) []jobSummary {
	var jobs []jobSummary
	seen := map[string]bool{}
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		expectedFields := 5
		if hasArrayFields {
			expectedFields = 7
		}
		parts, ok := slurmparse.SplitExact(line, expectedFields)
		if !ok || parts[0] == "" || seen[parts[0]] {
			continue
		}
		seen[parts[0]] = true
		if hasArrayFields {
			jobs = append(jobs, jobSummary{
				id:          parts[0],
				arrayJobID:  normalizeArrayJobID(parts[0], parts[1], parts[2]),
				arrayTaskID: normalizeArrayTaskID(parts[2]),
				name:        parts[3],
				user:        parts[4],
				state:       normalizeState(parts[5]),
				partition:   parts[6],
			})
			continue
		}
		jobs = append(jobs, jobSummary{
			id:        parts[0],
			name:      parts[1],
			user:      parts[2],
			state:     normalizeState(parts[3]),
			partition: parts[4],
		})
	}
	return jobs
}

func (c *Collector) collectJobDetails(ctx context.Context) ([]metrics.Metric, error) {
	jobs, err := c.detailJobs(ctx)
	if err != nil {
		return nil, err
	}
	c.jobDetailMu.Lock()
	defer c.jobDetailMu.Unlock()
	now := time.Now()
	var out []metrics.Metric
	cacheHits := 0
	failures := 0
	dirty := false
	for jobID, cached := range c.jobDetailCache {
		if !cached.expiresAt.After(now) {
			delete(c.jobDetailCache, jobID)
			dirty = true
		}
	}
	for _, job := range jobs {
		if cached, ok := c.jobDetailCache[job.id]; ok && cached.expiresAt.After(now) {
			if cached.ok {
				cacheHits++
				out = append(out, cached.metrics...)
			}
			continue
		}
		raw, ok := c.getJobDetailRaw(ctx, job.id, c.jobDetailCacheTTL, c.jobDetailFailedRetryTTL)
		if !ok {
			failures++
			c.jobDetailCache[job.id] = jobDetailCacheEntry{expiresAt: now.Add(c.jobDetailFailedRetryTTL)}
			dirty = true
			continue
		}
		metricsForJob := c.parseJobDetailInfo(raw, job)
		if len(metricsForJob) == 0 {
			failures++
			c.jobDetailCache[job.id] = jobDetailCacheEntry{expiresAt: now.Add(c.jobDetailFailedRetryTTL)}
			dirty = true
			continue
		}
		c.jobDetailCache[job.id] = jobDetailCacheEntry{metrics: metricsForJob, expiresAt: now.Add(c.jobDetailCacheTTL), ok: true}
		dirty = true
		out = append(out, metricsForJob...)
	}
	if dirty {
		c.saveJobDetailCacheLocked()
	}
	out = append(out,
		metrics.Metric{Name: "slurm_job_detail_jobs_discovered", Value: float64(len(jobs))},
		metrics.Metric{Name: "slurm_job_detail_cache_entries", Value: float64(len(c.jobDetailCache))},
		metrics.Metric{Name: "slurm_job_detail_cache_hits", Value: float64(cacheHits)},
		metrics.Metric{Name: "slurm_job_detail_query_failures", Value: float64(failures)},
	)
	return out, nil
}

func (c *Collector) loadJobDetailCache() {
	if c.jobDetailCachePath == "" {
		return
	}
	body, err := os.ReadFile(c.jobDetailCachePath)
	if err != nil {
		return
	}
	var parsed map[string]persistedJobDetailEntry
	if err := json.Unmarshal(body, &parsed); err != nil {
		return
	}
	now := time.Now()
	for jobID, entry := range parsed {
		expiresAt := time.Unix(entry.ExpiresAt, 0)
		if !expiresAt.After(now) || len(entry.Labels) == 0 {
			continue
		}
		c.jobDetailCache[jobID] = jobDetailCacheEntry{
			metrics:   []metrics.Metric{{Name: "slurm_job_detail_info", Labels: entry.Labels, Value: 1}},
			expiresAt: expiresAt,
			ok:        true,
		}
	}
}

func (c *Collector) saveJobDetailCacheLocked() {
	if c.jobDetailCachePath == "" {
		return
	}
	snapshot := map[string]persistedJobDetailEntry{}
	now := time.Now()
	for jobID, entry := range c.jobDetailCache {
		if !entry.ok || !entry.expiresAt.After(now) || len(entry.metrics) == 0 {
			continue
		}
		labels := map[string]string{}
		for key, value := range entry.metrics[0].Labels {
			labels[key] = value
		}
		snapshot[jobID] = persistedJobDetailEntry{Labels: labels, ExpiresAt: entry.expiresAt.Unix()}
	}
	collector.WriteJSONAtomic(c.jobDetailCachePath, snapshot)
}

func (c *Collector) getJobDetailRaw(ctx context.Context, jobID string, successTTL, failureTTL time.Duration) (string, bool) {
	now := time.Now()
	c.jobRawMu.Lock()
	defer c.jobRawMu.Unlock()
	for cachedJobID, cached := range c.jobRawCache {
		if !cached.expiresAt.After(now) {
			delete(c.jobRawCache, cachedJobID)
		}
	}
	if cached, ok := c.jobRawCache[jobID]; ok && cached.expiresAt.After(now) {
		return cached.raw, cached.ok
	}
	raw, err := collector.RunCommand(ctx, c.scontrol, "show", "job", "-d", jobID)
	if err != nil {
		c.jobRawCache[jobID] = jobRawCacheEntry{expiresAt: now.Add(failureTTL)}
		return "", false
	}
	c.jobRawCache[jobID] = jobRawCacheEntry{raw: raw, expiresAt: now.Add(successTTL), ok: true}
	return raw, true
}

func (c *Collector) parseJobDetailInfo(raw string, fallback jobSummary) []metrics.Metric {
	fields := parseKV(strings.Join(strings.Fields(raw), " "))
	job := jobSummary{
		id:          firstNonEmpty(fields["JobId"], fallback.id),
		arrayJobID:  firstNonEmpty(normalizeArrayJobID(firstNonEmpty(fields["JobId"], fallback.id), fields["ArrayJobId"], fields["ArrayTaskId"]), fallback.arrayJobID),
		arrayTaskID: firstNonEmpty(normalizeArrayTaskID(fields["ArrayTaskId"]), fallback.arrayTaskID),
		name:        firstNonEmpty(fields["JobName"], fallback.name),
		user:        parseUserName(firstNonEmpty(fields["UserId"], fallback.user)),
		state:       normalizeState(firstNonEmpty(fields["JobState"], fallback.state)),
		partition:   firstNonEmpty(fields["Partition"], fallback.partition),
	}
	if job.id == "" {
		return nil
	}
	labels := jobLabels(job)
	labels["account"] = cleanNull(fields["Account"])
	pathValues := map[string]string{
		"command": fields["Command"],
		"workdir": fields["WorkDir"],
		"stdout":  fields["StdOut"],
		"stderr":  fields["StdErr"],
	}
	for _, label := range c.jobDetailPathLabels {
		label = strings.ToLower(strings.TrimSpace(label))
		if value, ok := pathValues[label]; ok {
			labels[label] = cleanNull(value)
		}
	}
	return []metrics.Metric{{Name: "slurm_job_detail_info", Labels: labels, Value: 1}}
}

func parseJobNodeDetail(raw string, fallback jobSummary) []metrics.Metric {
	stanza := strings.Join(strings.Fields(raw), " ")
	fields := parseKV(stanza)
	job := jobSummary{
		id:          firstNonEmpty(fields["JobId"], fallback.id),
		arrayJobID:  firstNonEmpty(normalizeArrayJobID(firstNonEmpty(fields["JobId"], fallback.id), fields["ArrayJobId"], fields["ArrayTaskId"]), fallback.arrayJobID),
		arrayTaskID: firstNonEmpty(normalizeArrayTaskID(fields["ArrayTaskId"]), fallback.arrayTaskID),
		name:        firstNonEmpty(fields["JobName"], fallback.name),
		user:        parseUserName(firstNonEmpty(fields["UserId"], fallback.user)),
		state:       normalizeState(firstNonEmpty(fields["JobState"], fallback.state)),
		partition:   firstNonEmpty(fields["Partition"], fallback.partition),
	}
	account := cleanNull(fields["Account"])
	allocations := parseNodeAllocations(raw)
	if len(allocations) == 0 {
		allocations = estimateNodeAllocations(fields)
	}
	var out []metrics.Metric
	for _, alloc := range allocations {
		if alloc.node == "" {
			continue
		}
		labels := jobLabels(job)
		labels["account"] = account
		labels["node"] = alloc.node
		out = append(out, metrics.Metric{Name: "slurm_job_node_info", Labels: labels, Value: 1})
		if alloc.cpus >= 0 {
			out = append(out, metrics.Metric{Name: "slurm_job_node_cpus_allocated", Labels: labels, Value: alloc.cpus})
		}
		if alloc.memBytes >= 0 {
			out = append(out, metrics.Metric{Name: "slurm_job_node_memory_allocated_bytes", Labels: labels, Value: alloc.memBytes})
		}
		if alloc.gres != "" && alloc.gres != "(null)" {
			out = append(out, metrics.Metric{Name: "slurm_job_node_gres_info", Labels: merge(labels, map[string]string{"gres": alloc.gres}), Value: 1})
		}
		if alloc.estimated {
			out = append(out, metrics.Metric{Name: "slurm_job_node_allocation_estimated", Labels: labels, Value: 1})
		}
	}
	return out
}

type nodeAllocation struct {
	node      string
	gres      string
	cpus      float64
	memBytes  float64
	estimated bool
}

func parseNodeAllocations(raw string) []nodeAllocation {
	var out []nodeAllocation
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "Nodes=") {
			continue
		}
		fields := parseKV(line)
		nodeList := expandNodeList(fields["Nodes"])
		cpus := countCPUSet(fields["CPU_IDs"])
		memBytes := parseMemoryBytes(fields["Mem"])
		gres := strings.TrimSpace(fields["GRES"])
		for _, node := range nodeList {
			out = append(out, nodeAllocation{node: node, cpus: cpus, memBytes: memBytes, gres: gres})
		}
	}
	return out
}

func estimateNodeAllocations(fields map[string]string) []nodeAllocation {
	nodes := expandNodeList(fields["NodeList"])
	if len(nodes) == 0 {
		return nil
	}
	numCPUs, ok := parseFloat(fields["NumCPUs"])
	if !ok {
		numCPUs = -1
	}
	cpusPerNode := numCPUs
	if len(nodes) > 0 && numCPUs >= 0 {
		cpusPerNode = numCPUs / float64(len(nodes))
	}
	out := make([]nodeAllocation, 0, len(nodes))
	for _, node := range nodes {
		out = append(out, nodeAllocation{node: node, cpus: cpusPerNode, memBytes: -1, estimated: true})
	}
	return out
}

func expandNodeList(raw string) []string {
	raw = cleanNull(raw)
	if raw == "" {
		return nil
	}
	var out []string
	for _, part := range splitTopLevel(raw, ',') {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		open := strings.Index(part, "[")
		close := strings.LastIndex(part, "]")
		if open < 0 || close < open {
			out = append(out, part)
			continue
		}
		prefix := part[:open]
		for _, item := range strings.Split(part[open+1:close], ",") {
			item = strings.TrimSpace(item)
			if item == "" {
				continue
			}
			if strings.Contains(item, "-") {
				bounds := strings.SplitN(item, "-", 2)
				start, err1 := strconv.Atoi(bounds[0])
				end, err2 := strconv.Atoi(bounds[1])
				if err1 == nil && err2 == nil && end >= start {
					width := len(bounds[0])
					for i := start; i <= end; i++ {
						out = append(out, prefix+leftPadInt(i, width))
					}
					continue
				}
			}
			out = append(out, prefix+item)
		}
	}
	return out
}

func splitTopLevel(raw string, sep rune) []string {
	var out []string
	depth := 0
	start := 0
	for i, r := range raw {
		switch r {
		case '[':
			depth++
		case ']':
			if depth > 0 {
				depth--
			}
		default:
			if r == sep && depth == 0 {
				out = append(out, raw[start:i])
				start = i + len(string(r))
			}
		}
	}
	out = append(out, raw[start:])
	return out
}

func leftPadInt(value, width int) string {
	raw := strconv.Itoa(value)
	for len(raw) < width {
		raw = "0" + raw
	}
	return raw
}

func countCPUSet(raw string) float64 {
	raw = cleanNull(raw)
	if raw == "" {
		return -1
	}
	total := 0
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if strings.Contains(part, "-") {
			bounds := strings.SplitN(part, "-", 2)
			start, err1 := strconv.Atoi(bounds[0])
			end, err2 := strconv.Atoi(bounds[1])
			if err1 == nil && err2 == nil && end >= start {
				total += end - start + 1
				continue
			}
			return -1
		}
		if _, err := strconv.Atoi(part); err != nil {
			return -1
		}
		total++
	}
	return float64(total)
}

func parseMemoryBytes(raw string) float64 {
	raw = cleanNull(raw)
	if raw == "" {
		return -1
	}
	if raw == "0" {
		return 0
	}
	unit := raw[len(raw)-1]
	num := raw
	multiplier := 1.0
	switch unit {
	case 'K', 'k':
		num = raw[:len(raw)-1]
		multiplier = 1024
	case 'M', 'm':
		num = raw[:len(raw)-1]
		multiplier = 1024 * 1024
	case 'G', 'g':
		num = raw[:len(raw)-1]
		multiplier = 1024 * 1024 * 1024
	case 'T', 't':
		num = raw[:len(raw)-1]
		multiplier = 1024 * 1024 * 1024 * 1024
	}
	value, err := strconv.ParseFloat(num, 64)
	if err != nil {
		return -1
	}
	return value * multiplier
}

func parseUserName(raw string) string {
	raw = strings.TrimSpace(raw)
	if idx := strings.Index(raw, "("); idx > 0 {
		return raw[:idx]
	}
	return raw
}

func cleanNull(raw string) string {
	raw = strings.TrimSpace(raw)
	switch raw {
	case "", "(null)", "N/A", "None", "Unknown":
		return ""
	default:
		return raw
	}
}

func parseFloat(raw string) (float64, bool) {
	value, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	return value, err == nil
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		value = cleanNull(value)
		if value != "" {
			return value
		}
	}
	return ""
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

func jobLabels(job jobSummary) map[string]string {
	return map[string]string{
		"job_id":        job.id,
		"array_job_id":  job.arrayJobID,
		"array_task_id": job.arrayTaskID,
		"job_name":      job.name,
		"user":          job.user,
		"state":         job.state,
		"partition":     job.partition,
	}
}

func normalizeArrayJobID(jobID, arrayJobID, arrayTaskID string) string {
	arrayJobID = cleanNull(arrayJobID)
	arrayTaskID = normalizeArrayTaskID(arrayTaskID)
	if arrayJobID == "" || arrayTaskID == "" {
		return ""
	}
	if arrayJobID == jobID {
		return ""
	}
	return arrayJobID
}

func normalizeArrayTaskID(arrayTaskID string) string {
	arrayTaskID = cleanNull(arrayTaskID)
	switch strings.ToUpper(strings.TrimSpace(arrayTaskID)) {
	case "", "N/A", "NO_VAL", "NULL", "(NULL)":
		return ""
	default:
		return strings.TrimSpace(arrayTaskID)
	}
}

func appendJobTimeMetrics(out *[]metrics.Metric, labels map[string]string, state string, row jobListEntry, now time.Time) {
	elapsed := parseSlurmDuration(row.elapsed)
	if elapsed >= 0 {
		*out = append(*out, metrics.Metric{Name: "slurm_job_elapsed_seconds", Labels: labels, Value: elapsed})
	}
	timeLimit := parseSlurmDuration(row.timeLimit)
	if timeLimit >= 0 {
		*out = append(*out, metrics.Metric{Name: "slurm_job_time_limit_seconds", Labels: labels, Value: timeLimit})
	}
	startTS := parseSlurmTimestamp(row.start, now.Location())
	if startTS > 0 {
		*out = append(*out, metrics.Metric{Name: "slurm_job_start_timestamp_seconds", Labels: labels, Value: startTS})
	}
	if !row.extended {
		return
	}
	submitTS := parseSlurmTimestamp(row.submit, now.Location())
	if submitTS > 0 {
		*out = append(*out, metrics.Metric{Name: "slurm_job_submit_timestamp_seconds", Labels: labels, Value: submitTS})
		if state == "pending" {
			if queueSeconds := now.Sub(time.Unix(int64(submitTS), 0)).Seconds(); queueSeconds >= 0 {
				*out = append(*out, metrics.Metric{Name: "slurm_job_queue_duration_seconds", Labels: labels, Value: queueSeconds})
			}
		} else if startTS > 0 && startTS >= submitTS {
			*out = append(*out, metrics.Metric{Name: "slurm_job_queue_duration_seconds", Labels: labels, Value: startTS - submitTS})
		}
	}
	timeLeft := parseSlurmDuration(row.timeLeft)
	if timeLeft >= 0 {
		*out = append(*out, metrics.Metric{Name: "slurm_job_time_left_seconds", Labels: labels, Value: timeLeft})
	}
}

func parseSlurmDuration(raw string) float64 {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return -1
	}
	switch strings.ToUpper(raw) {
	case "N/A", "UNLIMITED", "INVALID", "NOT_SET", "UNKNOWN":
		return -1
	}
	dayPart := ""
	timePart := raw
	if strings.Contains(raw, "-") {
		parts := strings.SplitN(raw, "-", 2)
		dayPart = parts[0]
		timePart = parts[1]
	}
	days := int64(0)
	if dayPart != "" {
		value, err := strconv.ParseInt(dayPart, 10, 64)
		if err != nil {
			return -1
		}
		days = value
	}
	fields := strings.Split(timePart, ":")
	var hours, minutes, seconds int64
	switch len(fields) {
	case 3:
		var ok bool
		hours, ok = parseIntField(fields[0])
		if !ok {
			return -1
		}
		minutes, ok = parseIntField(fields[1])
		if !ok {
			return -1
		}
		seconds, ok = parseIntField(fields[2])
		if !ok {
			return -1
		}
	case 2:
		var ok bool
		minutes, ok = parseIntField(fields[0])
		if !ok {
			return -1
		}
		seconds, ok = parseIntField(fields[1])
		if !ok {
			return -1
		}
	case 1:
		value, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil {
			return -1
		}
		minutes = value
	default:
		return -1
	}
	return float64(days*86400 + hours*3600 + minutes*60 + seconds)
}

func parseIntField(raw string) (int64, bool) {
	value, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		return 0, false
	}
	return value, true
}

func parseSlurmTimestamp(raw string, loc *time.Location) float64 {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	switch strings.ToUpper(raw) {
	case "N/A", "NONE", "UNKNOWN", "NOT_SET", "INVALID":
		return 0
	}
	layouts := []string{
		time.RFC3339,
		"2006-01-02T15:04:05",
		"2006-01-02T15:04",
		"2006-01-02 15:04:05",
		"2006-01-02 15:04",
		"2006-01-02",
	}
	for _, layout := range layouts {
		if strings.Contains(layout, "Z07") {
			if ts, err := time.Parse(layout, raw); err == nil {
				return float64(ts.Unix())
			}
			continue
		}
		if ts, err := time.ParseInLocation(layout, raw, loc); err == nil {
			return float64(ts.Unix())
		}
	}
	return 0
}

func normalizeState(raw string) string {
	state := strings.ToUpper(strings.TrimSpace(raw))
	if idx := strings.IndexAny(state, "+ "); idx >= 0 {
		state = state[:idx]
	}
	if state == "" {
		return "unknown"
	}
	return strings.ToLower(state)
}

func normalizeNodeState(raw string) string {
	raw = strings.ToLower(strings.TrimSpace(raw))
	parts := strings.Split(raw, "+")
	base := parts[0]
	if base == "" {
		return "unknown"
	}
	for _, flag := range nodeStateFlags(raw) {
		if flag != "drain" {
			continue
		}
		// Slurm derives DRAINING only when DRAIN is combined with an
		// allocated/error/mixed base state. All other DRAIN combinations are
		// DRAINED (for example IDLE+DRAIN after the last job exits).
		switch base {
		case "allocated", "error", "mixed":
			return "draining"
		default:
			return "drained"
		}
	}
	return base
}

// nodeStateFlags preserves every state flag reported after the base state in
// scontrol's State field (for example MIXED+DRAIN+NO_RESPONDING).
func nodeStateFlags(raw string) []string {
	parts := strings.Split(strings.ToLower(strings.TrimSpace(raw)), "+")
	seen := map[string]bool{}
	flags := make([]string, 0, len(parts)-1)
	for _, part := range parts[1:] {
		if part == "" || seen[part] {
			continue
		}
		seen[part] = true
		flags = append(flags, part)
	}
	return flags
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

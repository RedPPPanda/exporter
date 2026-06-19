package slurmprogram

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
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
	includeUserLabel   bool
	includeJobInfo     bool
	includeProcessInfo bool
	maxProcessesPerJob int
	squeue             string
	scontrol           string
	nodeName           string
	states             []string
	schedulerEnabled   bool
	scontrolFallback   bool
	scontrolCacheTTL   time.Duration
	scontrolRetryTTL   time.Duration
	cgroup             config.SlurmCgroupConfig
	jobDirPatterns     []*regexp.Regexp
	ignore             map[string]bool
	exact              map[string]string
	regex              []regexRule
	jobDetailMu        sync.Mutex
	jobDetailCache     map[string]jobDetailCacheEntry
}

type regexRule struct {
	re      *regexp.Regexp
	program string
}

type jobInfo struct {
	user, state string
}

type discoveredJob struct {
	pids     map[int]bool
	pidOrder []int
}

type localJobMetadata struct {
	user          string
	firstPID      int
	secondPID     int
	firstCmdline  string
	secondCmdline string
	scriptPath    string
}

type jobAgg struct {
	program   string
	source    string
	user      string
	state     string
	processes int
	commands  map[string]int
}

type programDetection struct {
	program string
	command string
	source  string
	score   int
}

type jobDetailCacheEntry struct {
	detection programDetection
	expiresAt time.Time
	ok        bool
}

func New(cfg config.SlurmProgramConfig) *Collector {
	if cfg.Squeue == "" {
		cfg.Squeue = "squeue"
	}
	if cfg.Scontrol == "" {
		cfg.Scontrol = "scontrol"
	}
	if cfg.NodeName == "" {
		host, _ := os.Hostname()
		cfg.NodeName = host
	}
	if len(cfg.States) == 0 {
		cfg.States = []string{"RUNNING", "COMPLETING"}
	}
	if cfg.MaxProcessesPerJob <= 0 {
		cfg.MaxProcessesPerJob = 20
	}
	if cfg.ScontrolCacheTTL.Duration <= 0 {
		cfg.ScontrolCacheTTL.Duration = 24 * time.Hour
	}
	if cfg.ScontrolRetryTTL.Duration <= 0 {
		cfg.ScontrolRetryTTL.Duration = time.Minute
	}
	if len(cfg.Cgroup.ProcFilePatterns) == 0 {
		cfg.Cgroup.ProcFilePatterns = []string{"cgroup.procs", "tasks"}
	}
	if cfg.Cgroup.MaxWalkDepth <= 0 {
		cfg.Cgroup.MaxWalkDepth = 10
	}
	ignore := map[string]bool{}
	for _, base := range cfg.Rules.IgnoreBases {
		ignore[strings.ToLower(base)] = true
	}
	exact := map[string]string{}
	for k, v := range cfg.Rules.Exact {
		exact[strings.ToLower(k)] = v
	}
	var rules []regexRule
	for _, r := range cfg.Rules.Regex {
		if re, err := regexp.Compile("(?i)" + r.Pattern); err == nil && r.Program != "" {
			rules = append(rules, regexRule{re: re, program: r.Program})
		}
	}
	return &Collector{
		includeUserLabel:   cfg.IncludeUserLabel,
		includeJobInfo:     cfg.IncludeJobInfo,
		includeProcessInfo: cfg.IncludeProcessInfo,
		maxProcessesPerJob: cfg.MaxProcessesPerJob,
		squeue:             cfg.Squeue,
		scontrol:           cfg.Scontrol,
		nodeName:           cfg.NodeName,
		states:             cfg.States,
		schedulerEnabled:   cfg.SchedulerEnabled,
		scontrolFallback:   cfg.ScontrolFallback,
		scontrolCacheTTL:   cfg.ScontrolCacheTTL.Duration,
		scontrolRetryTTL:   cfg.ScontrolRetryTTL.Duration,
		cgroup:             cfg.Cgroup,
		jobDirPatterns:     collector.CompileRegexps(cfg.Cgroup.JobDirPatterns),
		ignore:             ignore,
		exact:              exact,
		regex:              rules,
		jobDetailCache:     map[string]jobDetailCacheEntry{},
	}
}

func (c *Collector) Name() string { return "slurm_program" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	jobs := c.discoverCgroupJobs(ctx)
	if len(jobs) == 0 {
		jobs = c.discoverEnvironJobs(ctx)
	}
	if len(jobs) == 0 {
		return nil, nil
	}
	sq := map[string]jobInfo{}
	if c.schedulerEnabled {
		sq = c.squeueJobs(ctx)
	}
	aggs := map[string]*jobAgg{}
	programJobs := map[string]int{}
	programProcs := map[string]int{}
	sourceJobs := map[string]int{}
	var out []metrics.Metric
	staleJobs := 0
	staleJobsWithProcesses := 0
	scontrolFallbacks := 0
	for jobID, job := range jobs {
		pids := job.pids
		local := localJobMetadataFromJob(job)
		info, running := sq[jobID]
		if !c.schedulerEnabled {
			running = true
			info.state = "running"
			info.user = local.user
		}
		if !running {
			staleJobs++
			if len(pids) > 0 {
				staleJobsWithProcesses++
			}
			continue
		}
		agg := &jobAgg{program: "other", source: "unknown", user: info.user, state: info.state, commands: map[string]int{}}
		if agg.state == "" {
			agg.state = "unknown"
		}
		best := programDetection{program: "other", source: "unknown"}
		for _, pid := range orderedPIDs(job) {
			detection := c.classifyPID(pid)
			if detection.command != "" {
				agg.commands[detection.command]++
			}
			if betterDetection(detection, best) {
				best = detection
			}
			if agg.user == "" {
				agg.user = uidToUser(processUID(pid))
			}
			agg.processes++
			if c.includeProcessInfo && agg.processes <= c.maxProcessesPerJob {
				labels := map[string]string{"job_id": jobID, "pid": strconv.Itoa(pid), "program": programOrOther(detection.program), "command": detection.command, "source": sourceOrUnknown(detection.source)}
				if c.includeUserLabel {
					labels["user"] = userOrUnknown(agg.user)
				}
				out = append(out, metrics.Metric{Name: "slurm_program_process_info", Labels: labels, Value: 1})
			}
		}
		if c.schedulerEnabled && c.scontrolFallback && (best.program == "" || best.program == "other") {
			if detection, ok := c.classifyJobDetail(ctx, jobID); ok {
				best = detection
				scontrolFallbacks++
			}
		}
		agg.program = programOrOther(best.program)
		agg.source = sourceOrUnknown(best.source)
		if agg.user == "" {
			agg.user = "unknown"
		}
		aggs[jobID] = agg
		key := agg.program + "\xff" + agg.user + "\xff" + agg.state
		programJobs[key]++
		programProcs[key] += agg.processes
		sourceJobs[agg.source]++
	}
	out = append(out,
		metrics.Metric{Name: "slurm_program_stale_jobs", Value: float64(staleJobs)},
		metrics.Metric{Name: "slurm_program_stale_jobs_with_processes", Value: float64(staleJobsWithProcesses)},
		metrics.Metric{Name: "slurm_program_scontrol_fallbacks", Value: float64(scontrolFallbacks)},
	)
	for source, count := range sourceJobs {
		out = append(out, metrics.Metric{Name: "slurm_program_detect_source_jobs", Labels: map[string]string{"source": source}, Value: float64(count)})
	}
	for key, count := range programJobs {
		parts := strings.Split(key, "\xff")
		labels := map[string]string{"program": parts[0], "state": parts[2]}
		if c.includeUserLabel {
			labels["user"] = parts[1]
		}
		out = append(out, metrics.Metric{Name: "slurm_program_jobs", Labels: labels, Value: float64(count)})
		out = append(out, metrics.Metric{Name: "slurm_program_processes", Labels: labels, Value: float64(programProcs[key])})
	}
	if c.includeJobInfo {
		for jobID, agg := range aggs {
			labels := map[string]string{"job_id": jobID, "program": agg.program, "state": agg.state, "source": agg.source}
			if c.includeUserLabel {
				labels["user"] = agg.user
			}
			out = append(out,
				metrics.Metric{Name: "slurm_program_job_info", Labels: labels, Value: 1},
				metrics.Metric{Name: "slurm_program_job_processes", Labels: labels, Value: float64(agg.processes)},
			)
			if local := localJobMetadataFromJob(jobs[jobID]); local.hasUseful() {
				commandLabels := map[string]string{
					"job_id":         jobID,
					"first_pid":      intLabel(local.firstPID),
					"second_pid":     intLabel(local.secondPID),
					"first_cmdline":  local.firstCmdline,
					"second_cmdline": local.secondCmdline,
					"script_path":    local.scriptPath,
				}
				if c.includeUserLabel {
					commandLabels["user"] = userOrUnknown(local.user)
				}
				out = append(out, metrics.Metric{Name: "slurm_program_job_command_info", Labels: commandLabels, Value: 1})
			}
		}
	}
	out = append(out, metrics.Metric{Name: "slurm_program_jobs_discovered", Value: float64(len(jobs))})
	out = append(out, metrics.Metric{Name: "slurm_program_jobs_running_discovered", Value: float64(len(aggs))})
	return out, nil
}

func (c *Collector) classifyPID(pid int) programDetection {
	var candidates []string
	exe := readlink(filepath.Join("/proc", strconv.Itoa(pid), "exe"))
	candidates = append(candidates, exe, baseName(exe))
	argv := readCmdline(pid)
	if len(argv) > 0 {
		candidates = append(candidates, strings.Join(argv, " "))
		for _, arg := range argv {
			candidates = append(candidates, arg, baseName(arg))
		}
	}
	if comm := readFirst(filepath.Join("/proc", strconv.Itoa(pid), "comm")); comm != "" {
		candidates = append(candidates, baseName(comm))
	}
	return c.classifyCandidates(candidates, "process")
}

func (c *Collector) classifyCandidates(candidates []string, source string) programDetection {
	best := programDetection{program: "other", source: "unknown"}
	for _, candidate := range candidates {
		candidate = strings.TrimSpace(candidate)
		if candidate == "" {
			continue
		}
		baseName := baseName(candidate)
		base := strings.ToLower(baseName)
		full := strings.ToLower(candidate)
		if base == "" || c.ignore[base] {
			continue
		}
		if program := c.exact[base]; program != "" {
			d := programDetection{program: program, command: baseName, source: source + ":exact", score: 100}
			if betterDetection(d, best) {
				best = d
			}
			continue
		}
		for _, rule := range c.regex {
			if rule.re.MatchString(candidate) || rule.re.MatchString(baseName) || rule.re.MatchString(full) {
				d := programDetection{program: rule.program, command: baseName, source: source + ":regex", score: 90}
				if betterDetection(d, best) {
					best = d
				}
				break
			}
		}
		if best.command == "" {
			best = programDetection{program: "other", command: baseName, source: "unknown", score: 1}
		}
	}
	return best
}

func (c *Collector) classifyJobDetail(ctx context.Context, jobID string) (programDetection, bool) {
	now := time.Now()
	c.jobDetailMu.Lock()
	if cached, ok := c.jobDetailCache[jobID]; ok && cached.expiresAt.After(now) {
		c.jobDetailMu.Unlock()
		return cached.detection, cached.ok
	}
	c.jobDetailMu.Unlock()

	raw, err := collector.RunCommand(ctx, c.scontrol, "show", "job", "-d", jobID)
	if err != nil {
		c.cacheJobDetail(jobID, programDetection{}, now.Add(c.scontrolRetryTTL), false)
		return programDetection{}, false
	}
	fields := parseKV(strings.Join(strings.Fields(raw), " "))
	candidates := []string{
		fields["Command"],
		baseName(fields["Command"]),
		fields["WorkDir"],
		fields["JobName"],
		fields["StdOut"],
		fields["StdErr"],
	}
	detection := c.classifyCandidates(candidates, "scontrol")
	ok := detection.program != "" && detection.program != "other"
	ttl := c.scontrolCacheTTL
	if !ok {
		ttl = c.scontrolRetryTTL
	}
	c.cacheJobDetail(jobID, detection, now.Add(ttl), ok)
	return detection, ok
}

func (c *Collector) cacheJobDetail(jobID string, detection programDetection, expiresAt time.Time, ok bool) {
	c.jobDetailMu.Lock()
	defer c.jobDetailMu.Unlock()
	c.jobDetailCache[jobID] = jobDetailCacheEntry{detection: detection, expiresAt: expiresAt, ok: ok}
}

func betterDetection(candidate, current programDetection) bool {
	if candidate.program == "" {
		return false
	}
	if current.program == "" {
		return true
	}
	if candidate.program != "other" && current.program == "other" {
		return true
	}
	return candidate.score > current.score
}

func parseKV(raw string) map[string]string {
	out := map[string]string{}
	for _, field := range strings.Fields(raw) {
		parts := strings.SplitN(field, "=", 2)
		if len(parts) == 2 {
			out[parts[0]] = parts[1]
		}
	}
	return out
}

func (c *Collector) squeueJobs(ctx context.Context) map[string]jobInfo {
	out := map[string]jobInfo{}
	args := []string{"-h", "-t", strings.Join(c.states, ","), "-o", slurmparse.Format("%i", "%u", "%T")}
	if c.nodeName != "" {
		args = append([]string{"-h", "-w", c.nodeName}, args[1:]...)
	}
	raw, err := collector.RunCommand(ctx, c.squeue, args...)
	if err != nil {
		return out
	}
	for _, line := range strings.Split(raw, "\n") {
		parts, ok := slurmparse.SplitExact(line, 3)
		if !ok || !slurmparse.ValidState(parts[2]) {
			continue
		}
		out[cleanJobID(parts[0])] = jobInfo{user: parts[1], state: slurmparse.NormalizeState(parts[2])}
	}
	return out
}

func (c *Collector) discoverCgroupJobs(ctx context.Context) map[string]*discoveredJob {
	if !c.cgroup.Enabled {
		return nil
	}
	jobs := map[string]*discoveredJob{}
	for _, root := range c.cgroup.Roots {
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
			for _, pid := range readPIDsFromPatterns(path, c.cgroup.ProcFilePatterns) {
				addDiscoveredPID(ensureJob(jobs, jobID), pid)
			}
			return nil
		})
	}
	return jobs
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
		jobID := slurmJobID(pid)
		if jobID != "" {
			addDiscoveredPID(ensureJob(jobs, jobID), pid)
		}
	}
	return jobs
}

func (c *Collector) jobIDFromPath(path string) string {
	for _, re := range c.jobDirPatterns {
		matches := re.FindStringSubmatch(path)
		if len(matches) > 1 {
			return cleanJobID(matches[1])
		}
	}
	return ""
}

func ensureJob(jobs map[string]*discoveredJob, jobID string) *discoveredJob {
	if jobs[jobID] == nil {
		jobs[jobID] = &discoveredJob{pids: map[int]bool{}}
	}
	return jobs[jobID]
}

func addDiscoveredPID(job *discoveredJob, pid int) {
	if job == nil || pid <= 0 {
		return
	}
	if !job.pids[pid] {
		job.pidOrder = append(job.pidOrder, pid)
	}
	job.pids[pid] = true
}

func readPIDsFromPatterns(root string, patterns []string) []int {
	seen := map[int]bool{}
	var out []int
	for _, pattern := range patterns {
		matches, _ := filepath.Glob(filepath.Join(root, pattern))
		for _, path := range matches {
			for _, pid := range readPIDFile(path) {
				if !seen[pid] {
					seen[pid] = true
					out = append(out, pid)
				}
			}
		}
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

func localJobMetadataFromJob(job *discoveredJob) localJobMetadata {
	if job == nil {
		return localJobMetadata{}
	}
	meta := localJobMetadata{}
	ordered := orderedPIDs(job)
	firstTwo := ordered
	if len(firstTwo) > 2 {
		firstTwo = firstTwo[:2]
	}
	for i, pid := range firstTwo {
		meta.mergePID(pid)
		if i == 0 {
			meta.firstPID = pid
			meta.firstCmdline = strings.Join(readCmdline(pid), " ")
		}
		if i == 1 {
			meta.secondPID = pid
			meta.secondCmdline = strings.Join(readCmdline(pid), " ")
		}
	}
	if meta.hasUseful() {
		return meta
	}
	taskPID := 0
	for _, pid := range ordered {
		env := readEnvironMap(pid)
		if raw := env["SLURM_TASK_PID"]; raw != "" {
			if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 {
				taskPID = parsed
				break
			}
		}
	}
	if taskPID > 0 {
		meta.mergePID(taskPID)
		if meta.firstPID == 0 {
			meta.firstPID = taskPID
			meta.firstCmdline = strings.Join(readCmdline(taskPID), " ")
		}
	}
	for _, pid := range ordered {
		meta.mergePID(pid)
	}
	return meta
}

func orderedPIDs(job *discoveredJob) []int {
	if job == nil {
		return nil
	}
	if len(job.pidOrder) > 0 {
		return append([]int(nil), job.pidOrder...)
	}
	out := make([]int, 0, len(job.pids))
	for pid := range job.pids {
		out = append(out, pid)
	}
	return out
}

func (m *localJobMetadata) mergePID(pid int) {
	if pid <= 0 {
		return
	}
	env := readEnvironMap(pid)
	m.user = firstNonEmpty(m.user, env["SLURM_JOB_USER"], env["USER"], env["LOGNAME"])
	m.scriptPath = firstNonEmpty(m.scriptPath, scriptPathFromCmdline(readCmdline(pid)))
}

func (m localJobMetadata) hasUseful() bool {
	return m.user != "" || m.firstCmdline != "" || m.secondCmdline != "" || m.scriptPath != ""
}

func readEnvironMap(pid int) map[string]string {
	data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "environ"))
	if err != nil {
		return nil
	}
	out := map[string]string{}
	for _, item := range strings.Split(string(data), "\x00") {
		if item == "" {
			continue
		}
		parts := strings.SplitN(item, "=", 2)
		if len(parts) == 2 {
			out[parts[0]] = parts[1]
		}
	}
	return out
}

func scriptPathFromCmdline(argv []string) string {
	for _, arg := range argv {
		if strings.Contains(arg, "/slurm_script") || strings.Contains(arg, "/var/spool/slurmd/job") {
			return arg
		}
	}
	return ""
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func intLabel(v int) string {
	if v <= 0 {
		return ""
	}
	return strconv.Itoa(v)
}

func slurmJobID(pid int) string {
	data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "environ"))
	if err != nil {
		return ""
	}
	for _, item := range strings.Split(string(data), "\x00") {
		for _, key := range []string{"SLURM_JOB_ID=", "SLURM_JOBID=", "SLURM_ARRAY_JOB_ID="} {
			if strings.HasPrefix(item, key) {
				return cleanJobID(strings.TrimPrefix(item, key))
			}
		}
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

func uidToUser(uid string) string {
	if uid == "" {
		return ""
	}
	return uid
}

func readCmdline(pid int) []string {
	data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "cmdline"))
	if err != nil {
		return nil
	}
	var out []string
	for _, part := range strings.Split(string(data), "\x00") {
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

func readFirst(path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(strings.SplitN(string(data), "\n", 2)[0])
}

func readlink(path string) string {
	v, err := os.Readlink(path)
	if err != nil {
		return ""
	}
	return v
}

func baseName(v string) string {
	if v == "" {
		return ""
	}
	return filepath.Base(v)
}

func cleanJobID(raw string) string {
	raw = strings.TrimSpace(strings.Split(raw, ".")[0])
	for i, r := range raw {
		if (r < '0' || r > '9') && r != '_' {
			return raw[:i]
		}
	}
	return raw
}

func pathDepth(root, path string) int {
	rel, err := filepath.Rel(root, path)
	if err != nil || rel == "." {
		return 0
	}
	return len(strings.Split(rel, string(os.PathSeparator)))
}

func programOrOther(program string) string {
	if program == "" {
		return "other"
	}
	return program
}

func userOrUnknown(user string) string {
	if user == "" {
		return "unknown"
	}
	return user
}

func sourceOrUnknown(source string) string {
	if source == "" {
		return "unknown"
	}
	return source
}

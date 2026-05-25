package slurmprogram

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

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
	nodeName           string
	states             []string
	cgroup             config.SlurmCgroupConfig
	jobDirPatterns     []*regexp.Regexp
	ignore             map[string]bool
	exact              map[string]string
	regex              []regexRule
}

type regexRule struct {
	re      *regexp.Regexp
	program string
}

type jobInfo struct {
	user, state string
}

type jobAgg struct {
	program   string
	user      string
	state     string
	processes int
	commands  map[string]int
}

func New(cfg config.SlurmProgramConfig) *Collector {
	if cfg.Squeue == "" {
		cfg.Squeue = "squeue"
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
	return &Collector{includeUserLabel: cfg.IncludeUserLabel, includeJobInfo: cfg.IncludeJobInfo, includeProcessInfo: cfg.IncludeProcessInfo, maxProcessesPerJob: cfg.MaxProcessesPerJob, squeue: cfg.Squeue, nodeName: cfg.NodeName, states: cfg.States, cgroup: cfg.Cgroup, jobDirPatterns: collector.CompileRegexps(cfg.Cgroup.JobDirPatterns), ignore: ignore, exact: exact, regex: rules}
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
	sq := c.squeueJobs(ctx)
	aggs := map[string]*jobAgg{}
	programJobs := map[string]int{}
	programProcs := map[string]int{}
	var out []metrics.Metric
	staleJobs := 0
	staleJobsWithProcesses := 0
	for jobID, pids := range jobs {
		info, running := sq[jobID]
		if !running {
			staleJobs++
			if len(pids) > 0 {
				staleJobsWithProcesses++
			}
			continue
		}
		agg := &jobAgg{program: "other", user: info.user, state: info.state, commands: map[string]int{}}
		if agg.state == "" {
			agg.state = "unknown"
		}
		for pid := range pids {
			program, command := c.classifyPID(pid)
			if command != "" {
				agg.commands[command]++
			}
			if program != "" && program != "other" && agg.program == "other" {
				agg.program = program
			}
			if agg.user == "" {
				agg.user = uidToUser(processUID(pid))
			}
			agg.processes++
			if c.includeProcessInfo && agg.processes <= c.maxProcessesPerJob {
				labels := map[string]string{"job_id": jobID, "pid": strconv.Itoa(pid), "program": programOrOther(program), "command": command}
				if c.includeUserLabel {
					labels["user"] = userOrUnknown(agg.user)
				}
				out = append(out, metrics.Metric{Name: "slurm_program_process_info", Labels: labels, Value: 1})
			}
		}
		if agg.user == "" {
			agg.user = "unknown"
		}
		aggs[jobID] = agg
		key := agg.program + "\xff" + agg.user + "\xff" + agg.state
		programJobs[key]++
		programProcs[key] += agg.processes
	}
	out = append(out,
		metrics.Metric{Name: "slurm_program_stale_jobs", Value: float64(staleJobs)},
		metrics.Metric{Name: "slurm_program_stale_jobs_with_processes", Value: float64(staleJobsWithProcesses)},
	)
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
			labels := map[string]string{"job_id": jobID, "program": agg.program, "state": agg.state}
			if c.includeUserLabel {
				labels["user"] = agg.user
			}
			out = append(out,
				metrics.Metric{Name: "slurm_program_job_info", Labels: labels, Value: 1},
				metrics.Metric{Name: "slurm_program_job_processes", Labels: labels, Value: float64(agg.processes)},
			)
		}
	}
	out = append(out, metrics.Metric{Name: "slurm_program_jobs_discovered", Value: float64(len(jobs))})
	out = append(out, metrics.Metric{Name: "slurm_program_jobs_running_discovered", Value: float64(len(aggs))})
	return out, nil
}

func (c *Collector) classifyPID(pid int) (string, string) {
	candidates := []string{baseName(readlink(filepath.Join("/proc", strconv.Itoa(pid), "exe")))}
	argv := readCmdline(pid)
	if len(argv) > 0 {
		candidates = append(candidates, baseName(argv[0]))
	}
	if comm := readFirst(filepath.Join("/proc", strconv.Itoa(pid), "comm")); comm != "" {
		candidates = append(candidates, baseName(comm))
	}
	command := ""
	for _, candidate := range candidates {
		base := strings.ToLower(candidate)
		if base == "" || c.ignore[base] {
			continue
		}
		if command == "" {
			command = candidate
		}
		if program := c.exact[base]; program != "" {
			return program, command
		}
		for _, rule := range c.regex {
			if rule.re.MatchString(candidate) {
				return rule.program, command
			}
		}
	}
	if command != "" {
		return "other", command
	}
	return "other", ""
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

func (c *Collector) discoverCgroupJobs(ctx context.Context) map[string]map[int]bool {
	if !c.cgroup.Enabled {
		return nil
	}
	jobs := map[string]map[int]bool{}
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
				ensureJob(jobs, jobID)[pid] = true
			}
			return nil
		})
	}
	return jobs
}

func (c *Collector) discoverEnvironJobs(ctx context.Context) map[string]map[int]bool {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}
	jobs := map[string]map[int]bool{}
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
			ensureJob(jobs, jobID)[pid] = true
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

func ensureJob(jobs map[string]map[int]bool, jobID string) map[int]bool {
	if jobs[jobID] == nil {
		jobs[jobID] = map[int]bool{}
	}
	return jobs[jobID]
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

package slurmprogram

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"node-metrics-exporter/internal/collector/slurmparse"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

func preserveCollectorGlobals(t *testing.T) {
	t.Helper()
	oldSqueueBin := squeueBin
	oldScontrolBin := scontrolBin
	oldActiveStates := append([]string(nil), activeStates...)
	oldScontrolFallback := scontrolJobFallback
	oldExportPerJob := exportPerJob
	oldExportProgramUser := exportProgramUser
	oldConfiguredRegexRules := append([]configuredRegexRule(nil), configuredRegexRules...)
	oldCommandRunner := commandRunner
	oldProcRoot := procRoot
	oldReadPathHook := readPathHook
	oldProcOwnerUIDFunc := procOwnerUIDFunc
	t.Cleanup(func() {
		squeueBin = oldSqueueBin
		scontrolBin = oldScontrolBin
		activeStates = oldActiveStates
		scontrolJobFallback = oldScontrolFallback
		exportPerJob = oldExportPerJob
		exportProgramUser = oldExportProgramUser
		configuredRegexRules = oldConfiguredRegexRules
		commandRunner = oldCommandRunner
		procRoot = oldProcRoot
		readPathHook = oldReadPathHook
		procOwnerUIDFunc = oldProcOwnerUIDFunc
	})
}

func writeProcFixture(t *testing.T, root string, pid, uid int, jobID, command string) {
	t.Helper()
	dir := filepath.Join(root, strconv.Itoa(pid))
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	status := fmt.Sprintf("Name:\t%s\nUmask:\t0022\nState:\tS (sleeping)\nPPid:\t1\nUid:\t%d\t%d\t%d\t%d\n", filepath.Base(command), uid, uid, uid, uid)
	if err := os.WriteFile(filepath.Join(dir, "status"), []byte(status), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cmdline"), []byte(command+"\x00--fixture\x00"), 0644); err != nil {
		t.Fatal(err)
	}
	env := "USER=fixture\x00LOGNAME=fixture\x00"
	if jobID != "" {
		env = "SLURM_JOB_ID=" + jobID + "\x00" + env
	}
	if err := os.WriteFile(filepath.Join(dir, "environ"), []byte(env), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cgroup"), []byte("0::/sys/fs/cgroup/slurm/job_"+jobID+"/step_batch\n"), 0644); err != nil {
		t.Fatal(err)
	}
}

func fixtureCollector(t *testing.T, procDir, cgroupRoot string, scheduler bool) *Collector {
	t.Helper()
	return New(config.SlurmProgramConfig{
		IncludeUserLabel: true,
		IncludeJobInfo:   true,
		SchedulerEnabled: scheduler,
		ScontrolFallback: true,
		Cgroup: config.SlurmCgroupConfig{
			Enabled:          true,
			Roots:            []string{cgroupRoot},
			MaxWalkDepth:     8,
			JobDirPatterns:   []string{`job_([0-9]+)`},
			ProcFilePatterns: []string{"step_*/cgroup.procs", "step_*/tasks"},
		},
		FallbackUIDMin: 1000,
		FallbackUIDMax: 60000,
	})
}

func TestParseSqueueJobWithPipeInName(t *testing.T) {
	line := slurmparse.Format("1073247", "hzhh", "RUNNING", "train|phase-1", "gnode08")
	parts, ok := slurmparse.SplitExact(line, 5)
	if !ok || parts[3] != "train|phase-1" {
		t.Fatalf("squeue job name was not preserved: %#v, ok=%t", parts, ok)
	}
}

func TestCanonicalFromArgvRoaryWinsOverPerl(t *testing.T) {
	got := canonicalFromArgv([]string{"/usr/bin/perl", "/opt/roary/bin/roary", "-e", "--mafft"})
	if got.Program != "roary" {
		t.Fatalf("expected roary, got %#v", got)
	}
}

func TestCanonicalFromArgvBBMapWinsOverJava(t *testing.T) {
	got := canonicalFromArgv([]string{"/usr/bin/java", "-cp", "/opt/bbmap-39.01-1/current/", "align2.BBMap"})
	if got.Program != "bbmap" {
		t.Fatalf("expected bbmap, got %#v", got)
	}
}

func TestCanonicalFromArgvDeconwolfShortBinary(t *testing.T) {
	got := canonicalFromArgv([]string{"/opt/deconwolf/builddir/dw", "--input", "image.tif"})
	if got.Program != "deconwolf" {
		t.Fatalf("expected deconwolf, got %#v", got)
	}
}

func TestCanonicalFromBaseSlurmstepdIsIgnored(t *testing.T) {
	got := canonicalFromBase("slurmstepd_1061822.0")
	if got.Program != "" {
		t.Fatalf("expected wrapper process to be ignored, got %#v", got)
	}
}

func TestCanonicalFromBasePython(t *testing.T) {
	got := canonicalFromBase("python3.11")
	if got.Program != "python" {
		t.Fatalf("expected python, got %#v", got)
	}
}

func TestCollectorSchedulerEnabledUsesScheduler(t *testing.T) {
	preserveCollectorGlobals(t)
	t.Setenv("CLUSTER", "test-cluster")

	var commands [][]string
	commandRunner = func(_ context.Context, cmd []string, _ int) (int, string, string) {
		commands = append(commands, append([]string(nil), cmd...))
		switch cmd[0] {
		case "fake-squeue":
			return 0, slurmparse.Format("12345", "alice", "RUNNING", "demo", "cn001") + "\n", ""
		case "fake-scontrol":
			return 0, "JobId=12345 JobName=demo Command=/bin/bash", ""
		default:
			return 127, "", "unexpected command"
		}
	}

	c := New(config.SlurmProgramConfig{
		Squeue:           "fake-squeue",
		Scontrol:         "fake-scontrol",
		IncludeUserLabel: true,
		IncludeJobInfo:   true,
		SchedulerEnabled: true,
		ScontrolFallback: true,
		States:           []string{"RUNNING"},
	})
	got, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("scheduler-enabled collection failed: %v", err)
	}

	seen := map[string]bool{}
	for _, cmd := range commands {
		seen[cmd[0]] = true
	}
	if !seen["fake-squeue"] || !seen["fake-scontrol"] {
		t.Fatalf("expected scheduler commands, got %#v", commands)
	}
	jobNameOK := false
	for _, metric := range got {
		if metric.Name == "slurm_real_program_local_job_info" && metric.Labels["jobname"] == "demo" && metric.Labels["user"] == "alice" {
			jobNameOK = true
		}
	}
	if !jobNameOK {
		t.Fatalf("scheduler metadata labels changed: %#v", got)
	}
}

func TestCollectorSchedulerDisabledUsesLocalDataOnly(t *testing.T) {
	preserveCollectorGlobals(t)
	t.Setenv("CLUSTER", "test-cluster")

	var commands [][]string
	commandRunner = func(_ context.Context, cmd []string, _ int) (int, string, string) {
		commands = append(commands, append([]string(nil), cmd...))
		return 127, "", "scheduler command must not be called"
	}

	c := New(config.SlurmProgramConfig{
		Squeue:           "fake-squeue",
		Scontrol:         "fake-scontrol",
		SchedulerEnabled: false,
		ScontrolFallback: true,
		Cgroup: config.SlurmCgroupConfig{
			Enabled:        true,
			Roots:          []string{t.TempDir()},
			JobDirPatterns: []string{`job_([0-9]+)`, `job([0-9]+)`},
		},
	})
	got, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("scheduler-disabled local collection failed: %v", err)
	}
	if len(commands) != 0 {
		t.Fatalf("scheduler-disabled collection executed commands: %#v", commands)
	}
	var localUp bool
	for _, metric := range got {
		if metric.Name == "slurm_real_program_local_up" && metric.Value == 1 {
			localUp = true
		}
	}
	if !localUp {
		t.Fatalf("scheduler-disabled collection did not report success: %#v", got)
	}
}

func TestSchedulerDisabledSkipsScontrolFallback(t *testing.T) {
	preserveCollectorGlobals(t)
	scontrolJobFallback = true
	called := false
	commandRunner = func(_ context.Context, _ []string, _ int) (int, string, string) {
		called = true
		return 0, "", ""
	}

	details := getScontrolJobDetails(context.Background(), map[string]*JobInfo{
		"12345": {JobID: "12345"},
	}, false)
	if called {
		t.Fatal("scontrol fallback ran while scheduler was disabled")
	}
	if len(details) != 0 {
		t.Fatalf("expected no scheduler details, got %#v", details)
	}
}

func TestBuildLocalJobsFromProcesses(t *testing.T) {
	jobs := buildLocalJobs(map[int]*ProcInfo{
		101: {AssignedJobID: "12345", User: "alice"},
		102: {AssignedJobID: "12345", User: "alice"},
	})
	job := jobs["12345"]
	if job == nil {
		t.Fatalf("local job was not discovered: %#v", jobs)
	}
	if job.User != "alice" || job.State != "RUNNING" || job.JobName != "unknown" {
		t.Fatalf("unexpected local job identity: %#v", job)
	}
}

func TestParseCgroupJobIDsUsesConfiguredPatterns(t *testing.T) {
	patterns := compileCgroupJobIDPatterns([]string{`job_([0-9]+)`, `job([0-9]+)`})
	got := parseCgroupJobIDs("0::/sys/fs/cgroup/slurm/uid_1000/job987/step_batch", patterns)
	if len(got) != 1 || got[0] != "987" {
		t.Fatalf("expected configured cgroup job id, got %#v", got)
	}
}

func TestCgroupMaxWalkDepthHonored(t *testing.T) {
	root := t.TempDir()
	jobDir := filepath.Join(root, "a", "b", "job_12345", "step_batch")
	if err := os.MkdirAll(jobDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(jobDir, "cgroup.procs"), []byte("101\n"), 0644); err != nil {
		t.Fatal(err)
	}
	jobs := discoverCgroupJobs(context.Background(), []string{root}, 2, compileCgroupJobIDPatterns([]string{`job_([0-9]+)`}), []string{"step_*/cgroup.procs"})
	if len(jobs) != 0 {
		t.Fatalf("job beyond max_walk_depth was discovered: %#v", jobs)
	}
}

func TestSchedulerDisabledWithNoLocalDataReturnsEmptySuccess(t *testing.T) {
	jobs := buildLocalJobs(nil)
	if len(jobs) != 0 {
		t.Fatalf("expected no local jobs, got %#v", jobs)
	}
	metrics := buildMetrics("test-cluster", "cn001", jobs, 0, nil, nil, nil, 0, 0, 0)
	found := false
	for _, metric := range metrics {
		if metric.Name == "slurm_real_program_local_up" {
			found = true
			if metric.Value != 1 {
				t.Fatalf("empty local collection was not successful: %#v", metric)
			}
		}
	}
	if !found {
		t.Fatal("empty local collection did not emit success metric")
	}
}

func TestCgroupFirstReadsOnlyCgroupPIDs(t *testing.T) {
	preserveCollectorGlobals(t)
	t.Setenv("CLUSTER", "test-cluster")

	procDir := t.TempDir()
	cgroupRoot := t.TempDir()
	procRoot = procDir
	procOwnerUIDFunc = func(int) (int, bool) { return 2000, true }
	writeProcFixture(t, procDir, 101, 2000, "12345", "/opt/vasp_std")
	writeProcFixture(t, procDir, 102, 2000, "12345", "/opt/vasp_std")
	// This process would be found by the environ fallback, but must not be
	// touched while the cgroup contains a valid Job/PID set.
	writeProcFixture(t, procDir, 201, 2000, "99999", "/opt/other_app")

	stepDir := filepath.Join(cgroupRoot, "uid_2000", "job_12345", "step_batch")
	if err := os.MkdirAll(stepDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stepDir, "cgroup.procs"), []byte("101\n102\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stepDir, "tasks"), []byte("101\n102\n"), 0644); err != nil {
		t.Fatal(err)
	}
	reads := make(map[string]int)
	readPathHook = func(path string) { reads[path]++ }

	c := fixtureCollector(t, procDir, cgroupRoot, false)
	got, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("cgroup-first collection failed: %v", err)
	}
	if reads[filepath.Join(stepDir, "cgroup.procs")] != 1 || reads[filepath.Join(stepDir, "tasks")] != 1 {
		t.Fatalf("expected one cgroup.procs and one tasks read, got procs=%d tasks=%d (%#v)", reads[filepath.Join(stepDir, "cgroup.procs")], reads[filepath.Join(stepDir, "tasks")], reads)
	}
	if reads[filepath.Join(procDir, "201", "environ")] != 0 {
		t.Fatalf("cgroup-first path read fallback process environ: %#v", reads)
	}
	if gotMetricValue(got, "slurm_real_program_local_job_count") != 1 {
		t.Fatalf("expected one discovered job, metrics=%#v", got)
	}
	if gotMetricValue(got, "slurm_real_program_local_job_processes") != 2 {
		t.Fatalf("expected two cgroup processes, metrics=%#v", got)
	}
	t.Logf("cgroup-first reads: cgroup.procs=%d tasks=%d selected_env=%d unrelated_fallback_env=%d metrics=%d", reads[filepath.Join(stepDir, "cgroup.procs")], reads[filepath.Join(stepDir, "tasks")], reads[filepath.Join(procDir, "101", "environ")]+reads[filepath.Join(procDir, "102", "environ")], reads[filepath.Join(procDir, "201", "environ")], len(got))
}

func TestCgroupEmptyFallsBackToUIDFilteredProc(t *testing.T) {
	preserveCollectorGlobals(t)
	t.Setenv("CLUSTER", "test-cluster")

	procDir := t.TempDir()
	cgroupRoot := t.TempDir()
	procRoot = procDir
	ownerUIDs := map[int]int{1: 0, 301: 2000}
	procOwnerUIDFunc = func(pid int) (int, bool) {
		uid, ok := ownerUIDs[pid]
		return uid, ok
	}
	writeProcFixture(t, procDir, 1, 0, "", "/usr/bin/daemon")
	writeProcFixture(t, procDir, 301, 2000, "54321", "/opt/vasp_std")
	reads := make(map[string]int)
	readPathHook = func(path string) { reads[path]++ }

	c := fixtureCollector(t, procDir, cgroupRoot, false)
	got, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("proc fallback collection failed: %v", err)
	}
	if reads[filepath.Join(procDir, "301", "environ")] == 0 {
		t.Fatalf("expected ordinary-user candidate environ read: %#v", reads)
	}
	if reads[filepath.Join(procDir, "1", "environ")] != 0 {
		t.Fatalf("root process was not filtered before environ: %#v", reads)
	}
	if gotMetricValue(got, "slurm_real_program_local_job_count") != 1 {
		t.Fatalf("expected fallback job, metrics=%#v", got)
	}
	t.Logf("proc fallback reads: candidate_env=%d root_env=%d metrics=%d", reads[filepath.Join(procDir, "301", "environ")], reads[filepath.Join(procDir, "1", "environ")], len(got))
}

func gotMetricValue(items []metrics.Metric, name string) float64 {
	for _, item := range items {
		if item.Name == name {
			return item.Value
		}
	}
	return -1
}

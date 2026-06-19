package slurm

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
)

func TestDiscoverCgroupJobsReadsMemoryFromJobRoot(t *testing.T) {
	root := t.TempDir()
	jobDir := filepath.Join(root, "job_123")
	stepDir := filepath.Join(jobDir, "step_0")
	if err := os.MkdirAll(stepDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(jobDir, "memory.current"), []byte("1000\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stepDir, "memory.current"), []byte("100\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stepDir, "cgroup.procs"), []byte("42\n"), 0644); err != nil {
		t.Fatal(err)
	}

	c := New(config.SlurmConfig{
		Cgroup: config.SlurmCgroupConfig{
			Enabled:            true,
			Roots:              []string{root},
			MaxWalkDepth:       10,
			JobDirPatterns:     []string{`job_([0-9]+)`},
			ProcFilePatterns:   []string{"step_*/cgroup.procs", "cgroup.procs"},
			MemoryCurrentFiles: []string{"memory.current"},
		},
	})
	jobs := c.discoverCgroupJobs(context.Background())
	job := jobs["123"]
	if job == nil {
		t.Fatalf("job 123 not discovered: %#v", jobs)
	}
	if got := job.memoryBytes; got != 1000 {
		t.Fatalf("memoryBytes=%v, want job root memory 1000", got)
	}
	if !job.pids[42] {
		t.Fatalf("pid 42 not discovered: %#v", job.pids)
	}
	if len(job.pidOrder) != 1 || job.pidOrder[0] != 42 {
		t.Fatalf("pidOrder=%v, want [42]", job.pidOrder)
	}
}

func TestReadPIDsFromPatternsPreservesFileOrder(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "cgroup.procs"), []byte("3819176\n3819186\n3819190\n3819186\n"), 0644); err != nil {
		t.Fatal(err)
	}
	got := readPIDsFromPatterns(root, []string{"cgroup.procs"})
	want := []int{3819176, 3819186, 3819190}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
}

func TestCollectWithSchedulerDisabledDoesNotRunSlurmCommands(t *testing.T) {
	c := New(config.SlurmConfig{
		Scontrol:         "definitely-missing-scontrol",
		Squeue:           "definitely-missing-squeue",
		SchedulerEnabled: false,
		CollectProcesses: false,
	})
	tracer := collector.NewCommandTracer()
	_, err := c.Collect(collector.ContextWithCommandTracer(context.Background(), tracer))
	if err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	if entries := tracer.Entries(); len(entries) != 0 {
		t.Fatalf("commands were run with scheduler disabled: %#v", entries)
	}
}

func TestCollectJobProcessesSkipsEmptyCgroupsWhenSchedulerUnknown(t *testing.T) {
	root := t.TempDir()
	jobDir := filepath.Join(root, "job_123")
	if err := os.MkdirAll(jobDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(jobDir, "memory.current"), []byte("1000\n"), 0644); err != nil {
		t.Fatal(err)
	}

	c := New(config.SlurmConfig{
		CollectProcesses: true,
		Cgroup: config.SlurmCgroupConfig{
			Enabled:            true,
			Roots:              []string{root},
			MaxWalkDepth:       10,
			JobDirPatterns:     []string{`job_([0-9]+)`},
			ProcFilePatterns:   []string{"cgroup.procs"},
			MemoryCurrentFiles: []string{"memory.current"},
		},
	})
	out := c.collectJobProcesses(context.Background(), nil, false)
	for _, m := range out {
		if m.Name == "slurm_job_processes" {
			t.Fatalf("empty local cgroup emitted process metric: %#v", m)
		}
	}
}

func TestSlurmProcessIdentityFromEnvironReadsArrayFields(t *testing.T) {
	identity := slurmProcessIdentityFromEnviron(strings.Join([]string{
		"SLURM_JOBID=150483",
		"SLURM_ARRAY_TASK_ID=5",
		"SLURM_JOB_ID=150483",
		"SLURM_ARRAY_JOB_ID=150154",
	}, "\x00"))

	if identity.JobID != "150483" {
		t.Fatalf("JobID=%q, want 150483", identity.JobID)
	}
	if identity.ArrayJobID != "150154" {
		t.Fatalf("ArrayJobID=%q, want 150154", identity.ArrayJobID)
	}
	if identity.ArrayTaskID != "5" {
		t.Fatalf("ArrayTaskID=%q, want 5", identity.ArrayTaskID)
	}
	if got := identity.arrayDisplayID(); got != "150154_5" {
		t.Fatalf("arrayDisplayID=%q, want 150154_5", got)
	}
}

func TestJobIsRunningMatchesArrayDisplayID(t *testing.T) {
	identity := slurmProcessIdentity{JobID: "150483", ArrayJobID: "150154", ArrayTaskID: "5"}
	running := map[string]string{"150154_5": "huhn4"}
	if !jobIsRunning("150483", identity, running) {
		t.Fatalf("array task should match running squeue display id")
	}
}

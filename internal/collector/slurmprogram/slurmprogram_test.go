package slurmprogram

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
)

func testCollector() *Collector {
	return New(config.SlurmProgramConfig{
		IncludeUserLabel: true,
		Rules: config.SlurmProgramRulesConfig{
			IgnoreBases: []string{"bash", "mpirun", "srun"},
			Exact: map[string]string{
				"vasp_std": "vasp",
				"python3":  "python",
			},
			Regex: []config.SlurmProgramRegexRule{
				{Pattern: `^gmx(_mpi)?$`, Program: "gromacs"},
			},
		},
	})
}

func TestClassifyCandidatesUsesFullCmdlineArgs(t *testing.T) {
	c := testCollector()
	got := c.classifyCandidates([]string{"/usr/bin/mpirun /opt/vasp/vasp_std"}, "process")
	if got.program != "vasp" {
		t.Fatalf("program = %q, want vasp", got.program)
	}
	if got.source != "process:exact" {
		t.Fatalf("source = %q, want process:exact", got.source)
	}
}

func TestClassifyCandidatesIgnoresWrappers(t *testing.T) {
	c := testCollector()
	got := c.classifyCandidates([]string{"bash", "srun", "gmx_mpi"}, "process")
	if got.program != "gromacs" {
		t.Fatalf("program = %q, want gromacs", got.program)
	}
}

func TestClassifyCandidatesReturnsOtherWithCommand(t *testing.T) {
	c := testCollector()
	got := c.classifyCandidates([]string{"custom_solver"}, "process")
	if got.program != "other" || got.command != "custom_solver" {
		t.Fatalf("got program=%q command=%q, want other/custom_solver", got.program, got.command)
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
	root := t.TempDir()
	jobDir := filepath.Join(root, "job_123", "step_batch", "user", "task_0")
	if err := os.MkdirAll(jobDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(jobDir, "cgroup.procs"), []byte("999999\n999998\n"), 0644); err != nil {
		t.Fatal(err)
	}
	c := New(config.SlurmProgramConfig{
		Squeue:           "definitely-missing-squeue",
		Scontrol:         "definitely-missing-scontrol",
		SchedulerEnabled: false,
		Cgroup: config.SlurmCgroupConfig{
			Enabled:          true,
			Roots:            []string{root},
			MaxWalkDepth:     10,
			JobDirPatterns:   []string{`job_([0-9]+)`},
			ProcFilePatterns: []string{"step_*/user/task_*/cgroup.procs", "cgroup.procs"},
		},
		Rules: config.SlurmProgramRulesConfig{},
	})
	tracer := collector.NewCommandTracer()
	ms, err := c.Collect(collector.ContextWithCommandTracer(context.Background(), tracer))
	if err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	if entries := tracer.Entries(); len(entries) != 0 {
		t.Fatalf("commands were run with scheduler disabled: %#v", entries)
	}
	if len(ms) == 0 {
		t.Fatalf("expected local cgroup metrics")
	}
}

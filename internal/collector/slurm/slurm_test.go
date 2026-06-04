package slurm

import (
	"context"
	"os"
	"path/filepath"
	"testing"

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
}

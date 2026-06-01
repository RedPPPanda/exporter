package slurmprogram

import (
	"testing"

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

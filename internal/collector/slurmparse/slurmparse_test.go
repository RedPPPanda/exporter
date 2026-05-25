package slurmparse

import "testing"

func TestSplitExactKeepsPipesInsideFields(t *testing.T) {
	line := Format("123", "job|with|pipes", "alice", "RUNNING")
	parts, ok := SplitExact(line, 4)
	if !ok {
		t.Fatal("expected split to succeed")
	}
	if parts[1] != "job|with|pipes" {
		t.Fatalf("job name = %q", parts[1])
	}
}

func TestSplitPipeExactRejectsExtraDelimiters(t *testing.T) {
	if _, ok := SplitPipeExact("123|job|with|pipes|alice|RUNNING", 4); ok {
		t.Fatal("expected pipe parser to reject shifted row")
	}
}

func TestValidState(t *testing.T) {
	for _, state := range []string{"RUNNING", "pending", "COMPLETING+", "OUT_OF_MEMORY"} {
		if !ValidState(state) {
			t.Fatalf("expected valid state %q", state)
		}
	}
	for _, state := range []string{"1.67gpa", "0.6", "", "700"} {
		if ValidState(state) {
			t.Fatalf("expected invalid state %q", state)
		}
	}
}

func TestParseGPUCount(t *testing.T) {
	tests := map[string]float64{
		"gres/gpu=4":                      4,
		"gres/gpu:a100=8":                 8,
		"cpu=64,mem=256G,gres/gpu:a100=2": 2,
		"gpu:a100:8":                      8,
		"gpu:a100:8(S:0-1)":               8,
		"gpu:2,mps:100":                   2,
		"(null)":                          0,
		"cpu=64,mem=256G":                 0,
	}
	for raw, want := range tests {
		if got := ParseGPUCount(raw); got != want {
			t.Fatalf("ParseGPUCount(%q)=%v want %v", raw, got, want)
		}
	}
}

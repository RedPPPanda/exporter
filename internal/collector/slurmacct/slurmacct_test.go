package slurmacct

import (
	"testing"
	"time"

	"node-metrics-exporter/internal/metrics"
)

func TestNormalizeAcctState(t *testing.T) {
	cases := map[string]string{
		"COMPLETED":        "COMPLETED",
		"CANCELLED by 42":  "CANCELLED",
		"OUT_OF_MEMORY+":   "OUT_OF_MEMORY",
		" failed ":         "FAILED",
		"TIMEOUT+":         "TIMEOUT",
		"NODE_FAIL reason": "NODE_FAIL",
	}
	for input, want := range cases {
		if got := normalizeAcctState(input); got != want {
			t.Fatalf("normalizeAcctState(%q)=%q, want %q", input, got, want)
		}
	}
}

func TestParseSlurmDuration(t *testing.T) {
	cases := map[string]float64{
		"01:02:03":   3723,
		"2-01:00:00": 176400,
		"15:04":      904,
		"7":          420,
		"Unknown":    -1,
	}
	for input, want := range cases {
		if got := parseSlurmDuration(input); got != want {
			t.Fatalf("parseSlurmDuration(%q)=%v, want %v", input, got, want)
		}
	}
}

func TestSinceStartAtUsesExactDurationWindow(t *testing.T) {
	now := time.Date(2026, 7, 28, 15, 4, 5, 0, time.UTC)
	cases := map[string]string{
		"2h":         "2026-07-28T13:04:05",
		"24h":        "2026-07-27T15:04:05",
		"2026-07-01": "2026-07-01",
	}
	for input, want := range cases {
		if got := sinceStartAt(input, now); got != want {
			t.Fatalf("sinceStartAt(%q)=%q, want %q", input, got, want)
		}
	}
}

func TestAccountingQueryModesFallbackOrder(t *testing.T) {
	modes := accountingQueryModes()
	if len(modes) != 8 {
		t.Fatalf("got %d query modes, want 8", len(modes))
	}
	if got := modes[0]; got != (accountingQueryMode{format: accountingArray, delimiter: true, filterStates: true}) {
		t.Fatalf("first query mode = %#v", got)
	}
	if got := modes[len(modes)-1]; got != (accountingQueryMode{format: accountingLegacy, delimiter: false, filterStates: false}) {
		t.Fatalf("last query mode = %#v", got)
	}
}

func TestNumericStepID(t *testing.T) {
	cases := map[string]struct {
		step string
		ok   bool
	}{
		"1073183.0":       {step: "0", ok: true},
		"1073183_2.17":    {step: "17", ok: true},
		"1073183.batch":   {},
		"1073183.extern":  {},
		"1073183":         {},
		"1073183.0.batch": {},
	}
	for input, want := range cases {
		got, ok := numericStepID(input)
		if got != want.step || ok != want.ok {
			t.Fatalf("numericStepID(%q)=(%q, %t), want (%q, %t)", input, got, ok, want.step, want.ok)
		}
	}
}

func TestIsAbnormalStepState(t *testing.T) {
	if !isAbnormalStepState("FAILED", false) || !isAbnormalStepState("OUT_OF_MEMORY", true) {
		t.Fatal("failed and OOM steps should be abnormal")
	}
	if !isAbnormalStepState("CANCELLED", false) {
		t.Fatal("cancelled steps should be emitted")
	}
	if isAbnormalStepState("COMPLETED", false) {
		t.Fatal("completed steps should not be emitted")
	}
}

func TestTerminalMetricsLocked(t *testing.T) {
	c := &Collector{
		terminalCache: map[string]terminalJobEntry{
			"123": {
				Labels: map[string]string{
					"job_id":    "123",
					"job_name":  "train",
					"user":      "alice",
					"state":     "completed",
					"exit_code": "0:0",
					"nodes":     "gnode01",
					"partition": "gpu",
					"req_mem":   "80G",
				},
				Submit:    float64(time.Date(2026, 6, 3, 1, 2, 3, 0, time.UTC).Unix()),
				Start:     float64(time.Date(2026, 6, 3, 1, 3, 3, 0, time.UTC).Unix()),
				End:       float64(time.Date(2026, 6, 3, 2, 3, 3, 0, time.UTC).Unix()),
				Elapsed:   3600,
				AllocCPUS: 8,
				ExpiresAt: time.Now().Add(time.Hour).Unix(),
			},
			"124": {
				Labels: map[string]string{
					"job_id":    "124",
					"job_name":  "oom",
					"user":      "bob",
					"state":     "out_of_memory",
					"exit_code": "137:0",
					"nodes":     "gnode02",
				},
				OOM:       true,
				ExpiresAt: time.Now().Add(time.Hour).Unix(),
			},
			"125.0": {
				Labels: map[string]string{
					"job_id":    "125",
					"step_id":   "0",
					"state":     "failed",
					"exit_code": "5:0",
				},
				StepID:    "0",
				ExpiresAt: time.Now().Add(time.Hour).Unix(),
			},
		},
	}
	out := c.terminalMetricsLocked()
	assertMetric(t, out, "slurm_acct_job_info", "123")
	assertMetric(t, out, "slurm_acct_job_elapsed_seconds", "123")
	assertMetric(t, out, "slurm_oom_job_info", "124")
	assertMetric(t, out, "slurm_acct_job_step_info", "125")
	assertScalar(t, out, "slurm_oom_jobs_total", 1)
}

func TestParseAccountingRowArrayLabels(t *testing.T) {
	parts := []string{
		"153809_1", "153809", "1", "active-phase", "huhn4", "COMPLETED", "0:0", "anode50",
		"2026-06-09T09:55:00", "2026-06-09T10:00:00", "2026-06-09T11:00:00", "01:00:00", "24", "4G", "cpu",
	}
	row := parseAccountingRow(parts, accountingArray)
	labels := map[string]string{
		"job_id":        cleanJobID(row.jobID),
		"array_job_id":  normalizeArrayJobID(cleanJobID(row.jobID), row.arrayJobID, row.arrayTaskID),
		"array_task_id": normalizeArrayTaskID(row.arrayTaskID),
	}
	if labels["job_id"] != "153809_1" || labels["array_job_id"] != "153809" || labels["array_task_id"] != "1" {
		t.Fatalf("array labels = %#v", labels)
	}
}

func TestSacctStateFilterSkipsOOMAlias(t *testing.T) {
	c := &Collector{includeStates: map[string]bool{
		"FAILED":        true,
		"OOM":           true,
		"OUT_OF_MEMORY": true,
	}}
	if got, want := c.sacctStateFilter(), "FAILED,OUT_OF_MEMORY"; got != want {
		t.Fatalf("sacctStateFilter()=%q, want %q", got, want)
	}
}

func assertMetric(t *testing.T, ms []metrics.Metric, name, jobID string) {
	t.Helper()
	for _, m := range ms {
		if m.Name == name && m.Labels["job_id"] == jobID {
			return
		}
	}
	t.Fatalf("metric %s for job %s not found in %#v", name, jobID, ms)
}

func assertScalar(t *testing.T, ms []metrics.Metric, name string, want float64) {
	t.Helper()
	for _, m := range ms {
		if m.Name == name {
			if m.Value != want {
				t.Fatalf("metric %s=%v, want %v", name, m.Value, want)
			}
			return
		}
	}
	t.Fatalf("metric %s not found in %#v", name, ms)
}

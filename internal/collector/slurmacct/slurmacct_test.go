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
		},
	}
	out := c.terminalMetricsLocked()
	assertMetric(t, out, "slurm_acct_job_info", "123")
	assertMetric(t, out, "slurm_acct_job_elapsed_seconds", "123")
	assertMetric(t, out, "slurm_oom_job_info", "124")
	assertScalar(t, out, "slurm_oom_jobs_total", 1)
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

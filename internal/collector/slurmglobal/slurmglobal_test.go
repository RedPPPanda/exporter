package slurmglobal

import (
	"testing"
	"time"

	"node-metrics-exporter/internal/collector/slurmparse"
	"node-metrics-exporter/internal/metrics"
)

func TestParseSlurmDuration(t *testing.T) {
	tests := map[string]float64{
		"12":         720,
		"03:04":      184,
		"01:02:03":   3723,
		"2-01:02:03": 176523,
		"UNLIMITED":  -1,
		"N/A":        -1,
	}
	for raw, want := range tests {
		if got := parseSlurmDuration(raw); got != want {
			t.Fatalf("parseSlurmDuration(%q) = %v, want %v", raw, got, want)
		}
	}
}

func TestParseSlurmTimestamp(t *testing.T) {
	loc := time.FixedZone("test", 8*3600)
	got := parseSlurmTimestamp("2026-05-25T14:30:00", loc)
	want := float64(time.Date(2026, 5, 25, 14, 30, 0, 0, loc).Unix())
	if got != want {
		t.Fatalf("parseSlurmTimestamp() = %v, want %v", got, want)
	}
	if got := parseSlurmTimestamp("N/A", loc); got != 0 {
		t.Fatalf("parseSlurmTimestamp(N/A) = %v, want 0", got)
	}
}

func TestParseJobsExtendedTimeMetrics(t *testing.T) {
	line := slurmparse.Format(
		"12345", "train", "alice", "RUNNING", "gpu", "1", "8", "32G", "gpu:1",
		"01:02:03", "02:00:00", "2026-05-25T10:00:00", "gnode01", "2026-05-25T09:30:00", "00:57:57",
	)
	c := Collector{}
	out := c.parseJobs(line, true)

	assertMetric(t, out, "slurm_job_elapsed_seconds", 3723)
	assertMetric(t, out, "slurm_job_time_limit_seconds", 7200)
	assertMetric(t, out, "slurm_job_time_left_seconds", 3477)
	assertMetric(t, out, "slurm_job_submit_timestamp_seconds", float64(time.Date(2026, 5, 25, 9, 30, 0, 0, time.Local).Unix()))
	assertMetric(t, out, "slurm_job_start_timestamp_seconds", float64(time.Date(2026, 5, 25, 10, 0, 0, 0, time.Local).Unix()))
	assertMetric(t, out, "slurm_job_queue_duration_seconds", 1800)
}

func assertMetric(t *testing.T, got []metrics.Metric, name string, want float64) {
	t.Helper()
	for _, metric := range got {
		if metric.Name == name {
			if metric.Value != want {
				t.Fatalf("%s = %v, want %v", name, metric.Value, want)
			}
			return
		}
	}
	t.Fatalf("metric %s not found", name)
}

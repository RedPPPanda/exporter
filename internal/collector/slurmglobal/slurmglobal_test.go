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

func TestJobListFormatsUseCompatibleFallbackOrder(t *testing.T) {
	formats := []jobListFormat{jobListArrayExtended, jobListExtended, jobListFallback}
	if formats[0] != jobListArrayExtended || formats[len(formats)-1] != jobListFallback {
		t.Fatalf("unexpected job query fallback order: %#v", formats)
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

func TestNormalizeStateStripsSlurmFlags(t *testing.T) {
	if got := normalizeState("CANCELLED+"); got != "cancelled" {
		t.Fatalf("normalizeState(CANCELLED+)=%q, want cancelled", got)
	}
}

func TestNormalizeNodeStatePreservesDrainSemantics(t *testing.T) {
	tests := map[string]string{
		"MIXED+DRAIN":     "draining",
		"ALLOCATED+DRAIN": "draining",
		"ERROR+DRAIN":     "draining",
		"IDLE+DRAIN":      "drained",
		"DOWN+DRAIN":      "drained",
		"ALLOCATED":       "allocated",
		"DRAINED":         "drained",
		"":                "unknown",
	}
	for raw, want := range tests {
		if got := normalizeNodeState(raw); got != want {
			t.Errorf("normalizeNodeState(%q)=%q, want %q", raw, got, want)
		}
	}
}

func TestNodeStateFlagsPreservesAllFlags(t *testing.T) {
	got := nodeStateFlags("MIXED+DRAIN+NO_RESPONDING+DRAIN")
	want := []string{"drain", "no_responding"}
	if len(got) != len(want) {
		t.Fatalf("nodeStateFlags()=%#v, want %#v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("nodeStateFlags()[%d]=%q, want %q", i, got[i], want[i])
		}
	}
}

func TestParseJobsExtendedTimeMetrics(t *testing.T) {
	line := slurmparse.Format(
		"12345", "train", "alice", "RUNNING", "gpu", "1", "8", "32G", "gpu:1",
		"01:02:03", "02:00:00", "2026-05-25T10:00:00", "gnode01", "2026-05-25T09:30:00", "00:57:57",
	)
	c := Collector{}
	out := c.parseJobs(line, jobListExtended)

	assertMetric(t, out, "slurm_job_elapsed_seconds", 3723)
	assertMetric(t, out, "slurm_job_time_limit_seconds", 7200)
	assertMetric(t, out, "slurm_job_time_left_seconds", 3477)
	assertMetric(t, out, "slurm_job_submit_timestamp_seconds", float64(time.Date(2026, 5, 25, 9, 30, 0, 0, time.Local).Unix()))
	assertMetric(t, out, "slurm_job_start_timestamp_seconds", float64(time.Date(2026, 5, 25, 10, 0, 0, 0, time.Local).Unix()))
	assertMetric(t, out, "slurm_job_queue_duration_seconds", 1800)
}

func TestParseJobsArrayLabels(t *testing.T) {
	line := slurmparse.Format(
		"153809_1", "153809", "1", "active-phase", "huhn4", "RUNNING", "cpu", "1", "24", "4G", "N/A",
		"00:10:00", "01:00:00", "2026-06-09T10:00:00", "anode50", "2026-06-09T09:55:00", "00:50:00",
	)
	c := Collector{}
	out := c.parseJobs(line, jobListArrayExtended)

	assertLabel(t, out, "slurm_job_info", "job_id", "153809_1")
	assertLabel(t, out, "slurm_job_info", "array_job_id", "153809")
	assertLabel(t, out, "slurm_job_info", "array_task_id", "1")
}

func TestParseJobNodeDetail(t *testing.T) {
	raw := `JobId=918960 JobName=job_name
   UserId=lixx(11935) GroupId=scms(10035)
   Account=lixx QOS=qos_cpu_96c3tb
   JobState=RUNNING Reason=None
   Partition=CPU-96C3TB
   NodeList=fnode02
   NumNodes=1 NumCPUs=96 NumTasks=96 CPUs/Task=1
   TRES=cpu=96,node=1,billing=96
   JOB_GRES=(null)
     Nodes=fnode02 CPU_IDs=0-95 Mem=3000000M GRES=
`
	out := parseJobNodeDetail(raw, jobSummary{})
	assertMetric(t, out, "slurm_job_node_cpus_allocated", 96)
	assertMetric(t, out, "slurm_job_node_memory_allocated_bytes", 3000000*1024*1024)
	assertLabel(t, out, "slurm_job_node_info", "node", "fnode02")
	assertLabel(t, out, "slurm_job_node_info", "user", "lixx")
	assertLabel(t, out, "slurm_job_node_info", "account", "lixx")
}

func TestParseJobNodeDetailArrayLabels(t *testing.T) {
	raw := `JobId=153809_1 ArrayJobId=153809 ArrayTaskId=1 JobName=active-phase
   UserId=huhn4(1234) Account=huhn4 JobState=RUNNING Partition=cpu
   NodeList=anode50 NumCPUs=24
     Nodes=anode50 CPU_IDs=58-59,170-191 Mem=0 GRES=
`
	out := parseJobNodeDetail(raw, jobSummary{})
	assertMetric(t, out, "slurm_job_node_cpus_allocated", 24)
	assertLabel(t, out, "slurm_job_node_info", "array_job_id", "153809")
	assertLabel(t, out, "slurm_job_node_info", "array_task_id", "1")
}

func TestParseJobNodeDetailEstimatesFromNodeList(t *testing.T) {
	raw := `JobId=1 JobName=test UserId=alice(1000) Account=alice JobState=RUNNING Partition=cpu NodeList=cnode[01-02] NumCPUs=64`
	out := parseJobNodeDetail(raw, jobSummary{})
	assertMetric(t, out, "slurm_job_node_cpus_allocated", 32)
	assertMetric(t, out, "slurm_job_node_allocation_estimated", 1)
}

func TestParseJobDetailInfo(t *testing.T) {
	c := &Collector{jobDetailPathLabels: []string{"command", "workdir", "stdout", "stderr"}}
	raw := `JobId=918960 JobName=job_name
   UserId=lixx(11935) Account=lixx JobState=RUNNING Partition=CPU-96C3TB
   Command=/home/scms/lixx/home/lwl/test/57/ph/mpi_job.sh
   WorkDir=/home/scms/lixx/home/lwl/test/57/ph
   StdErr=/home/scms/lixx/home/lwl/test/57/ph/job-918960.err
   StdOut=/home/scms/lixx/home/lwl/test/57/ph/job-918960.log
`
	out := c.parseJobDetailInfo(raw, jobSummary{})
	assertLabel(t, out, "slurm_job_detail_info", "job_id", "918960")
	assertLabel(t, out, "slurm_job_detail_info", "user", "lixx")
	assertLabel(t, out, "slurm_job_detail_info", "command", "/home/scms/lixx/home/lwl/test/57/ph/mpi_job.sh")
	assertLabel(t, out, "slurm_job_detail_info", "workdir", "/home/scms/lixx/home/lwl/test/57/ph")
	assertLabel(t, out, "slurm_job_detail_info", "stdout", "/home/scms/lixx/home/lwl/test/57/ph/job-918960.log")
	assertLabel(t, out, "slurm_job_detail_info", "stderr", "/home/scms/lixx/home/lwl/test/57/ph/job-918960.err")
}

func TestExpandNodeList(t *testing.T) {
	got := expandNodeList("cnode[01-03,10],gnode02")
	want := []string{"cnode01", "cnode02", "cnode03", "cnode10", "gnode02"}
	if len(got) != len(want) {
		t.Fatalf("expandNodeList length = %d, want %d: %#v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("expandNodeList[%d] = %q, want %q", i, got[i], want[i])
		}
	}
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

func assertLabel(t *testing.T, got []metrics.Metric, name, label, want string) {
	t.Helper()
	for _, metric := range got {
		if metric.Name == name {
			if metric.Labels[label] != want {
				t.Fatalf("%s label %s = %q, want %q", name, label, metric.Labels[label], want)
			}
			return
		}
	}
	t.Fatalf("metric %s not found", name)
}

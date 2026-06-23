package gpfs

import (
	"bytes"
	"context"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	command     string
	filesystems map[string]bool
	prev        map[string]sample
}

type sample struct {
	filesystem string
	readBytes  float64
	writeBytes float64
	reads      float64
	writes     float64
	timestamp  float64
	wallTime   time.Time
}

func New(cfg config.GPFSConfig) *Collector {
	command := cfg.Command
	if command == "" {
		command = "/usr/lpp/mmfs/bin/mmpmon"
	}
	filesystems := map[string]bool{}
	for _, fs := range cfg.Filesystems {
		fs = strings.TrimSpace(fs)
		if fs != "" {
			filesystems[fs] = true
		}
	}
	return &Collector{
		command:     command,
		filesystems: filesystems,
		prev:        map[string]sample{},
	}
}

func (c *Collector) Name() string { return "gpfs" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	raw, err := runMMPMon(ctx, c.command)
	if err != nil {
		return []metrics.Metric{
			{Name: "gpfs_scrape_up", Value: 0},
			{Name: "gpfs_collect_error", Labels: map[string]string{"reason": limitReason(err.Error())}, Value: 1},
		}, nil
	}
	now := time.Now()
	samples := parseFSIOSamples(raw, now)
	out := []metrics.Metric{
		{Name: "gpfs_scrape_up", Value: 1},
		{Name: "gpfs_collect_error", Value: 0},
	}
	next := map[string]sample{}
	for _, cur := range samples {
		if len(c.filesystems) > 0 && !c.filesystems[cur.filesystem] {
			continue
		}
		labels := map[string]string{"filesystem": cur.filesystem}
		next[cur.filesystem] = cur
		out = append(out,
			metrics.Metric{Name: "gpfs_fs_read_bytes_total", Labels: labels, Value: cur.readBytes},
			metrics.Metric{Name: "gpfs_fs_write_bytes_total", Labels: labels, Value: cur.writeBytes},
			metrics.Metric{Name: "gpfs_fs_reads_total", Labels: labels, Value: cur.reads},
			metrics.Metric{Name: "gpfs_fs_writes_total", Labels: labels, Value: cur.writes},
		)
		if prev, ok := c.prev[cur.filesystem]; ok {
			elapsed := sampleElapsed(prev, cur)
			if elapsed > 0 {
				out = append(out,
					metrics.Metric{Name: "gpfs_fs_read_bytes_per_second", Labels: labels, Value: counterRate(prev.readBytes, cur.readBytes, elapsed)},
					metrics.Metric{Name: "gpfs_fs_write_bytes_per_second", Labels: labels, Value: counterRate(prev.writeBytes, cur.writeBytes, elapsed)},
					metrics.Metric{Name: "gpfs_fs_read_iops", Labels: labels, Value: counterRate(prev.reads, cur.reads, elapsed)},
					metrics.Metric{Name: "gpfs_fs_write_iops", Labels: labels, Value: counterRate(prev.writes, cur.writes, elapsed)},
				)
			}
		}
	}
	out = append(out, metrics.Metric{Name: "gpfs_filesystems", Value: float64(len(next))})
	c.prev = next
	return out, nil
}

func runMMPMon(ctx context.Context, command string) (string, error) {
	start := time.Now()
	cmd := exec.CommandContext(ctx, command, "-p", "-s")
	cmd.Stdin = strings.NewReader("once fs_io_s\n")
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err := cmd.Run()
	result := out.String()
	collector.TraceExternalCall(ctx, command, []string{"-p", "-s"}, time.Since(start), result, err)
	return result, err
}

func parseFSIOSamples(raw string, wallTime time.Time) []sample {
	var out []sample
	for _, line := range strings.Split(raw, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		values := keyedValues(fields)
		fs := values["_fs_"]
		if fs == "" {
			continue
		}
		timestamp := parseFloat(values["_t_"])
		if values["_tu_"] != "" {
			timestamp += parseFloat(values["_tu_"]) / 1e6
		}
		out = append(out, sample{
			filesystem: fs,
			readBytes:  parseFloat(values["_br_"]),
			writeBytes: parseFloat(values["_bw_"]),
			reads:      parseFloat(values["_rdc_"]),
			writes:     parseFloat(values["_wc_"]),
			timestamp:  timestamp,
			wallTime:   wallTime,
		})
	}
	return out
}

func keyedValues(fields []string) map[string]string {
	out := map[string]string{}
	for i := 0; i+1 < len(fields); i++ {
		if strings.HasPrefix(fields[i], "_") && strings.HasSuffix(fields[i], "_") {
			out[fields[i]] = fields[i+1]
			i++
		}
	}
	return out
}

func sampleElapsed(prev, cur sample) float64 {
	if prev.timestamp > 0 && cur.timestamp > 0 {
		return cur.timestamp - prev.timestamp
	}
	return cur.wallTime.Sub(prev.wallTime).Seconds()
}

func counterRate(prev, cur, elapsed float64) float64 {
	if elapsed <= 0 || cur < prev {
		return 0
	}
	return (cur - prev) / elapsed
}

func parseFloat(raw string) float64 {
	v, _ := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	return v
}

func limitReason(reason string) string {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return "unknown"
	}
	if len(reason) > 120 {
		return reason[:120]
	}
	return reason
}

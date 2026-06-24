package gpfs

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	command                string
	filesystems            map[string]bool
	filesystemList         []string
	collectFSIO            bool
	collectLocIO           bool
	includeMMPMonNodeLabel bool
	prevFS                 map[string]fsSample
	prevLoc                map[string]locSample
}

type fsSample struct {
	filesystem string
	readBytes  float64
	writeBytes float64
	reads      float64
	writes     float64
	timestamp  float64
	wallTime   time.Time
}

type locSample struct {
	mmpmonNode       string
	gpfsCluster      string
	filesystem       string
	pool             string
	readBytes        float64
	writeBytes       float64
	localReadBytes   float64
	localWriteBytes  float64
	reads            float64
	writes           float64
	localReads       float64
	localWrites      float64
	remoteReadBytes  float64
	remoteWriteBytes float64
	remoteReads      float64
	remoteWrites     float64
	timestamp        float64
	wallTime         time.Time
}

func New(cfg config.GPFSConfig) *Collector {
	command := cfg.Command
	if command == "" {
		command = "/usr/lpp/mmfs/bin/mmpmon"
	}
	filesystems := map[string]bool{}
	var filesystemList []string
	for _, fs := range cfg.Filesystems {
		fs = strings.TrimSpace(fs)
		if fs != "" && !filesystems[fs] {
			filesystems[fs] = true
			filesystemList = append(filesystemList, fs)
		}
	}
	collectFSIO := cfg.CollectFSIO
	collectLocIO := cfg.CollectLocIO
	if !collectFSIO && !collectLocIO {
		collectFSIO = true
	}
	return &Collector{
		command:                command,
		filesystems:            filesystems,
		filesystemList:         filesystemList,
		collectFSIO:            collectFSIO,
		collectLocIO:           collectLocIO,
		includeMMPMonNodeLabel: cfg.IncludeMMPMonNodeLabel,
		prevFS:                 map[string]fsSample{},
		prevLoc:                map[string]locSample{},
	}
}

func (c *Collector) Name() string { return "gpfs" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	out := []metrics.Metric{}
	failed := false
	if c.collectFSIO {
		ms, err := c.collectFS(ctx)
		if err != nil {
			failed = true
			out = append(out, metrics.Metric{Name: "gpfs_collect_error", Labels: map[string]string{"source": "fs_io_s", "reason": limitReason(err.Error())}, Value: 1})
		} else {
			out = append(out, ms...)
		}
	}
	if c.collectLocIO {
		ms, err := c.collectLoc(ctx)
		if err != nil {
			failed = true
			out = append(out, metrics.Metric{Name: "gpfs_collect_error", Labels: map[string]string{"source": "loc_io_s", "reason": limitReason(err.Error())}, Value: 1})
		} else {
			out = append(out, ms...)
		}
	}
	if failed {
		out = append(out,
			metrics.Metric{Name: "gpfs_scrape_up", Value: 0},
		)
	} else {
		out = append(out,
			metrics.Metric{Name: "gpfs_scrape_up", Value: 1},
			metrics.Metric{Name: "gpfs_collect_error", Value: 0},
		)
	}
	return out, nil
}

func (c *Collector) collectFS(ctx context.Context) ([]metrics.Metric, error) {
	raw, err := runMMPMon(ctx, c.command, "once fs_io_s", "-p", "-s")
	if err != nil {
		return nil, err
	}
	now := time.Now()
	samples := parseFSIOSamples(raw, now)
	out := []metrics.Metric{}
	next := map[string]fsSample{}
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
		if prev, ok := c.prevFS[cur.filesystem]; ok {
			elapsed := sampleElapsed(prev.timestamp, cur.timestamp, prev.wallTime, cur.wallTime)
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
	c.prevFS = next
	return out, nil
}

func (c *Collector) collectLoc(ctx context.Context) ([]metrics.Metric, error) {
	raw, err := c.runLocIO(ctx)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	samples := parseLocIOSamples(raw, now)
	out := []metrics.Metric{}
	next := map[string]locSample{}
	for _, cur := range samples {
		if len(c.filesystems) > 0 && !c.filesystems[cur.filesystem] {
			continue
		}
		labels := locLabels(cur, c.includeMMPMonNodeLabel)
		key := locKey(cur)
		next[key] = cur
		out = append(out,
			metrics.Metric{Name: "gpfs_remote_read_bytes_total", Labels: labels, Value: cur.remoteReadBytes},
			metrics.Metric{Name: "gpfs_remote_write_bytes_total", Labels: labels, Value: cur.remoteWriteBytes},
			metrics.Metric{Name: "gpfs_local_read_bytes_total", Labels: labels, Value: cur.localReadBytes},
			metrics.Metric{Name: "gpfs_local_write_bytes_total", Labels: labels, Value: cur.localWriteBytes},
			metrics.Metric{Name: "gpfs_remote_reads_total", Labels: labels, Value: cur.remoteReads},
			metrics.Metric{Name: "gpfs_remote_writes_total", Labels: labels, Value: cur.remoteWrites},
			metrics.Metric{Name: "gpfs_local_reads_total", Labels: labels, Value: cur.localReads},
			metrics.Metric{Name: "gpfs_local_writes_total", Labels: labels, Value: cur.localWrites},
		)
		if prev, ok := c.prevLoc[key]; ok {
			elapsed := sampleElapsed(prev.timestamp, cur.timestamp, prev.wallTime, cur.wallTime)
			if elapsed > 0 {
				out = append(out,
					metrics.Metric{Name: "gpfs_remote_read_bytes_per_second", Labels: labels, Value: counterRate(prev.remoteReadBytes, cur.remoteReadBytes, elapsed)},
					metrics.Metric{Name: "gpfs_remote_write_bytes_per_second", Labels: labels, Value: counterRate(prev.remoteWriteBytes, cur.remoteWriteBytes, elapsed)},
					metrics.Metric{Name: "gpfs_local_read_bytes_per_second", Labels: labels, Value: counterRate(prev.localReadBytes, cur.localReadBytes, elapsed)},
					metrics.Metric{Name: "gpfs_local_write_bytes_per_second", Labels: labels, Value: counterRate(prev.localWriteBytes, cur.localWriteBytes, elapsed)},
					metrics.Metric{Name: "gpfs_remote_read_iops", Labels: labels, Value: counterRate(prev.remoteReads, cur.remoteReads, elapsed)},
					metrics.Metric{Name: "gpfs_remote_write_iops", Labels: labels, Value: counterRate(prev.remoteWrites, cur.remoteWrites, elapsed)},
					metrics.Metric{Name: "gpfs_local_read_iops", Labels: labels, Value: counterRate(prev.localReads, cur.localReads, elapsed)},
					metrics.Metric{Name: "gpfs_local_write_iops", Labels: labels, Value: counterRate(prev.localWrites, cur.localWrites, elapsed)},
				)
			}
		}
	}
	out = append(out, metrics.Metric{Name: "gpfs_loc_io_records", Value: float64(len(next))})
	c.prevLoc = next
	return out, nil
}

func (c *Collector) runLocIO(ctx context.Context) (string, error) {
	if len(c.filesystemList) == 0 {
		return runMMPMon(ctx, c.command, "once loc_io_s", "-s")
	}
	var out strings.Builder
	for _, fs := range c.filesystemList {
		raw, err := runMMPMon(ctx, c.command, "once loc_io_s f fs "+fs, "-s")
		out.WriteString(raw)
		if !strings.HasSuffix(raw, "\n") {
			out.WriteString("\n")
		}
		if err != nil {
			return out.String(), fmt.Errorf("loc_io_s filesystem %s: %w", fs, err)
		}
	}
	return out.String(), nil
}

func runMMPMon(ctx context.Context, command, stdinLine string, args ...string) (string, error) {
	start := time.Now()
	cmd := exec.CommandContext(ctx, command, args...)
	cmd.Stdin = strings.NewReader(stdinLine + "\n")
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err := cmd.Run()
	result := out.String()
	collector.TraceExternalCall(ctx, command, args, time.Since(start), result, err)
	return result, err
}

func parseFSIOSamples(raw string, wallTime time.Time) []fsSample {
	var out []fsSample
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
		timestamp := parseMMPMonTimestamp(values["_t_"], values["_tu_"])
		out = append(out, fsSample{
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

func parseLocIOSamples(raw string, wallTime time.Time) []locSample {
	var out []locSample
	var cur *locSample
	flush := func() {
		if cur == nil || cur.filesystem == "" {
			return
		}
		cur.remoteReadBytes = counterDiff(cur.localReadBytes, cur.readBytes)
		cur.remoteWriteBytes = counterDiff(cur.localWriteBytes, cur.writeBytes)
		cur.remoteReads = counterDiff(cur.localReads, cur.reads)
		cur.remoteWrites = counterDiff(cur.localWrites, cur.writes)
		out = append(out, *cur)
	}
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "mmpmon ") && strings.Contains(line, " loc_io_s ") {
			flush()
			cur = &locSample{wallTime: wallTime}
			fields := strings.Fields(line)
			for i := 0; i+1 < len(fields); i++ {
				if fields[i] == "name" {
					cur.mmpmonNode = fields[i+1]
					break
				}
			}
			continue
		}
		if cur == nil {
			continue
		}
		key, value, ok := splitColonLine(line)
		if !ok {
			continue
		}
		switch key {
		case "cluster":
			cur.gpfsCluster = value
		case "filesystem":
			cur.filesystem = value
		case "pool":
			cur.pool = value
		case "timestamp":
			cur.timestamp = parseSlashTimestamp(value)
		case "bytes read":
			cur.readBytes = parseFloat(value)
		case "local bytes read":
			cur.localReadBytes = parseFloat(value)
		case "bytes written":
			cur.writeBytes = parseFloat(value)
		case "local bytes written":
			cur.localWriteBytes = parseFloat(value)
		case "reads":
			cur.reads = parseFloat(value)
		case "local reads":
			cur.localReads = parseFloat(value)
		case "writes":
			cur.writes = parseFloat(value)
		case "local writes":
			cur.localWrites = parseFloat(value)
		}
	}
	flush()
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

func splitColonLine(line string) (string, string, bool) {
	idx := strings.Index(line, ":")
	if idx < 0 {
		return "", "", false
	}
	return strings.ToLower(strings.TrimSpace(line[:idx])), strings.TrimSpace(line[idx+1:]), true
}

func parseMMPMonTimestamp(seconds, micros string) float64 {
	timestamp := parseFloat(seconds)
	if micros != "" {
		timestamp += parseFloat(micros) / 1e6
	}
	return timestamp
}

func parseSlashTimestamp(raw string) float64 {
	parts := strings.SplitN(strings.TrimSpace(raw), "/", 2)
	if len(parts) == 1 {
		return parseFloat(parts[0])
	}
	return parseMMPMonTimestamp(parts[0], parts[1])
}

func sampleElapsed(prevTimestamp, curTimestamp float64, prevWallTime, curWallTime time.Time) float64 {
	if prevTimestamp > 0 && curTimestamp > 0 {
		return curTimestamp - prevTimestamp
	}
	return curWallTime.Sub(prevWallTime).Seconds()
}

func counterRate(prev, cur, elapsed float64) float64 {
	if elapsed <= 0 || cur < prev {
		return 0
	}
	return (cur - prev) / elapsed
}

func counterDiff(local, total float64) float64 {
	if total < local {
		return 0
	}
	return total - local
}

func parseFloat(raw string) float64 {
	v, _ := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	return v
}

func locLabels(s locSample, includeMMPMonNode bool) map[string]string {
	labels := map[string]string{
		"filesystem":   s.filesystem,
		"pool":         s.pool,
		"gpfs_cluster": s.gpfsCluster,
	}
	if includeMMPMonNode {
		labels["mmpmon_node"] = s.mmpmonNode
	}
	return labels
}

func locKey(s locSample) string {
	return s.mmpmonNode + "\xff" + s.gpfsCluster + "\xff" + s.filesystem + "\xff" + s.pool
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

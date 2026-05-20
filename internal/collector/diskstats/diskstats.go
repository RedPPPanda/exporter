package diskstats

import (
	"bufio"
	"context"
	"os"
	"strconv"
	"strings"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	include []string
	exclude []string
}

func New(cfg config.DiskstatsConfig) *Collector {
	return &Collector{include: cfg.IncludeDevices, exclude: cfg.ExcludeDevices}
}

func (c *Collector) Name() string { return "diskstats" }

func (c *Collector) Collect(_ context.Context) ([]metrics.Metric, error) {
	f, err := os.Open("/proc/diskstats")
	if err != nil {
		return nil, err
	}
	defer f.Close()
	includes := collector.CompileRegexps(c.include)
	excludes := collector.CompileRegexps(c.exclude)
	var out []metrics.Metric
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 14 {
			continue
		}
		dev := fields[2]
		if len(includes) > 0 && !collector.MatchesAny(dev, includes) {
			continue
		}
		if collector.MatchesAny(dev, excludes) {
			continue
		}
		labels := map[string]string{"device": dev}
		readSectors := parse(fields[5])
		writeSectors := parse(fields[9])
		out = append(out,
			metrics.Metric{Name: "node_disk_reads_completed_total", Labels: labels, Value: float64(parse(fields[3]))},
			metrics.Metric{Name: "node_disk_writes_completed_total", Labels: labels, Value: float64(parse(fields[7]))},
			metrics.Metric{Name: "node_disk_read_bytes_total", Labels: labels, Value: float64(readSectors * 512)},
			metrics.Metric{Name: "node_disk_written_bytes_total", Labels: labels, Value: float64(writeSectors * 512)},
			metrics.Metric{Name: "node_disk_read_time_seconds_total", Labels: labels, Value: float64(parse(fields[6])) / 1000},
			metrics.Metric{Name: "node_disk_write_time_seconds_total", Labels: labels, Value: float64(parse(fields[10])) / 1000},
			metrics.Metric{Name: "node_disk_io_now", Labels: labels, Value: float64(parse(fields[11]))},
			metrics.Metric{Name: "node_disk_io_time_seconds_total", Labels: labels, Value: float64(parse(fields[12])) / 1000},
			metrics.Metric{Name: "node_disk_weighted_io_time_seconds_total", Labels: labels, Value: float64(parse(fields[13])) / 1000},
		)
	}
	return out, scanner.Err()
}

func parse(raw string) uint64 {
	v, _ := strconv.ParseUint(raw, 10, 64)
	return v
}

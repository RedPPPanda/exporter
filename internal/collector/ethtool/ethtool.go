package ethtool

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	exclude      []string
	collectStats bool
	includeStats map[string]bool
	command      string
}

func New(cfg config.EthtoolConfig) *Collector {
	stats := map[string]bool{}
	for _, s := range cfg.IncludeStats {
		stats[s] = true
	}
	if cfg.Command == "" {
		cfg.Command = "ethtool"
	}
	return &Collector{exclude: cfg.ExcludeInterfaces, collectStats: cfg.CollectStats, includeStats: stats, command: cfg.Command}
}

func (c *Collector) Name() string { return "ethtool" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	entries, err := os.ReadDir("/sys/class/net")
	if err != nil {
		return nil, err
	}
	res := collector.CompileRegexps(c.exclude)
	var out []metrics.Metric
	for _, e := range entries {
		dev := e.Name()
		if collector.MatchesAny(dev, res) {
			continue
		}
		labels := map[string]string{"device": dev}
		out = appendMaybe(out, "node_net_speed_bytes_per_second", floatFile(filepath.Join("/sys/class/net", dev, "speed"), 125000), labels)
		out = appendMaybe(out, "node_net_mtu_bytes", floatFile(filepath.Join("/sys/class/net", dev, "mtu"), 1), labels)
		out = appendMaybe(out, "node_net_carrier", floatFile(filepath.Join("/sys/class/net", dev, "carrier"), 1), labels)
		up := 0.0
		if strings.TrimSpace(read(filepath.Join("/sys/class/net", dev, "operstate"))) == "up" {
			up = 1
		}
		out = append(out, metrics.Metric{Name: "node_net_up", Labels: labels, Value: up})
		duplex := strings.TrimSpace(read(filepath.Join("/sys/class/net", dev, "duplex")))
		driver := driverName(dev)
		out = append(out, metrics.Metric{Name: "node_net_info", Labels: map[string]string{"device": dev, "driver": driver, "duplex": duplex}, Value: 1})
		if c.collectStats && len(c.includeStats) > 0 {
			out = append(out, c.stats(ctx, dev)...)
		}
	}
	return out, nil
}

func (c *Collector) stats(ctx context.Context, dev string) []metrics.Metric {
	raw, err := collector.RunCommand(ctx, c.command, "-S", dev)
	if err != nil {
		return nil
	}
	var out []metrics.Metric
	for _, line := range strings.Split(raw, "\n") {
		parts := strings.SplitN(strings.TrimSpace(line), ":", 2)
		if len(parts) != 2 || !c.includeStats[parts[0]] {
			continue
		}
		v, err := strconv.ParseFloat(strings.Fields(parts[1])[0], 64)
		if err != nil {
			continue
		}
		out = append(out, metrics.Metric{Name: "node_ethtool_stat", Labels: map[string]string{"device": dev, "stat": parts[0]}, Value: v})
	}
	return out
}

func read(path string) string {
	data, _ := os.ReadFile(path)
	return string(data)
}

func floatFile(path string, scale float64) float64 {
	v, err := strconv.ParseFloat(strings.TrimSpace(read(path)), 64)
	if err != nil || v < 0 {
		return -1
	}
	return v * scale
}

func appendMaybe(out []metrics.Metric, name string, value float64, labels map[string]string) []metrics.Metric {
	if value >= 0 {
		out = append(out, metrics.Metric{Name: name, Labels: labels, Value: value})
	}
	return out
}

func driverName(dev string) string {
	link, err := os.Readlink(filepath.Join("/sys/class/net", dev, "device", "driver"))
	if err != nil {
		return ""
	}
	return filepath.Base(link)
}

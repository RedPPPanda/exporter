package netdevstats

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
	exclude []string
	include map[string]bool
	prev    map[string]uint64
}

func New(cfg config.NetdevStatsConfig) *Collector {
	include := map[string]bool{}
	for _, stat := range cfg.IncludeStats {
		include[stat] = true
	}
	return &Collector{exclude: cfg.ExcludeInterfaces, include: include, prev: map[string]uint64{}}
}

func (c *Collector) Name() string { return "netdev_stats" }

func (c *Collector) Collect(_ context.Context) ([]metrics.Metric, error) {
	entries, err := os.ReadDir("/sys/class/net")
	if err != nil {
		return nil, err
	}
	exclude := collector.CompileRegexps(c.exclude)
	next := map[string]uint64{}
	var out []metrics.Metric
	found := 0.0
	for _, e := range entries {
		iface := e.Name()
		if collector.MatchesAny(iface, exclude) {
			continue
		}
		statsDir := filepath.Join("/sys/class/net", iface, "statistics")
		statEntries, err := os.ReadDir(statsDir)
		if err != nil {
			continue
		}
		info := netdevInfo(iface)
		for _, se := range statEntries {
			if se.IsDir() {
				continue
			}
			stat := se.Name()
			if len(c.include) > 0 && !c.include[stat] {
				continue
			}
			value, ok := readUint(filepath.Join(statsDir, stat))
			if !ok {
				continue
			}
			found = 1
			key := iface + "\xff" + stat
			next[key] = value
			labels := map[string]string{
				"iface":     iface,
				"stat":      stat,
				"ifindex":   info.ifindex,
				"bdf":       info.bdf,
				"driver":    info.driver,
				"operstate": info.operstate,
				"carrier":   info.carrier,
			}
			increased, delta, reset := deltaState(c.prev[key], value, c.prev, key)
			out = append(out,
				metrics.Metric{Name: "netdev_stat_total", Labels: labels, Value: float64(value)},
				metrics.Metric{Name: "netdev_stat_increase", Labels: labels, Value: increased},
				metrics.Metric{Name: "netdev_stat_delta", Labels: labels, Value: delta},
				metrics.Metric{Name: "netdev_stat_reset", Labels: labels, Value: reset},
			)
		}
	}
	c.prev = next
	out = append(out, metrics.Metric{Name: "netdev_stats_interfaces_found", Value: found})
	return out, nil
}

type ifaceInfo struct {
	ifindex, bdf, driver, operstate, carrier string
}

func netdevInfo(iface string) ifaceInfo {
	base := filepath.Join("/sys/class/net", iface)
	return ifaceInfo{
		ifindex:   readString(filepath.Join(base, "ifindex")),
		bdf:       deviceBase(filepath.Join(base, "device")),
		driver:    driverName(filepath.Join(base, "device", "driver")),
		operstate: readString(filepath.Join(base, "operstate")),
		carrier:   readString(filepath.Join(base, "carrier")),
	}
}

func readString(path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(data))
}

func readUint(path string) (uint64, bool) {
	value, err := strconv.ParseUint(readString(path), 10, 64)
	return value, err == nil
}

func deviceBase(path string) string {
	real, err := filepath.EvalSymlinks(path)
	if err != nil {
		return ""
	}
	return filepath.Base(real)
}

func driverName(path string) string {
	real, err := filepath.EvalSymlinks(path)
	if err != nil {
		return ""
	}
	return filepath.Base(real)
}

func deltaState(prev, cur uint64, prevMap map[string]uint64, key string) (float64, float64, float64) {
	if _, ok := prevMap[key]; !ok {
		return 0, 0, 0
	}
	if cur > prev {
		return 1, float64(cur - prev), 0
	}
	if cur < prev {
		return 0, 0, 1
	}
	return 0, 0, 0
}

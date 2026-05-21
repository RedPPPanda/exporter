package edac

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct{}

func New(_ config.CollectorConfig) *Collector { return &Collector{} }

func (c *Collector) Name() string { return "edac" }

func (c *Collector) Collect(_ context.Context) ([]metrics.Metric, error) {
	entries, err := os.ReadDir("/sys/devices/system/edac/mc")
	if err != nil {
		return []metrics.Metric{{Name: "edac_memory_controllers_found", Value: 0}}, nil
	}
	var out []metrics.Metric
	found := 0.0
	for _, e := range entries {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), "mc") {
			continue
		}
		found = 1
		base := filepath.Join("/sys/devices/system/edac/mc", e.Name())
		labels := map[string]string{"mc": e.Name(), "mc_name": readString(filepath.Join(base, "mc_name"))}
		out = append(out,
			metrics.Metric{Name: "edac_memory_ce_count_total", Labels: labels, Value: readUint(filepath.Join(base, "ce_count"))},
			metrics.Metric{Name: "edac_memory_ce_noinfo_count_total", Labels: labels, Value: readUint(filepath.Join(base, "ce_noinfo_count"))},
			metrics.Metric{Name: "edac_memory_ue_count_total", Labels: labels, Value: readUint(filepath.Join(base, "ue_count"))},
		)
	}
	out = append(out, metrics.Metric{Name: "edac_memory_controllers_found", Value: found})
	return out, nil
}

func readString(path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(data))
}

func readUint(path string) float64 {
	value, err := strconv.ParseUint(readString(path), 10, 64)
	if err != nil {
		return 0
	}
	return float64(value)
}

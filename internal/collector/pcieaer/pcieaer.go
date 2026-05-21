package pcieaer

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	roots        []string
	maxWalkDepth int
	prev         map[string]uint64
}

func New(cfg config.PCIeAERConfig) *Collector {
	if len(cfg.Roots) == 0 {
		cfg.Roots = []string{"/sys/devices"}
	}
	if cfg.MaxWalkDepth <= 0 {
		cfg.MaxWalkDepth = 12
	}
	return &Collector{roots: cfg.Roots, maxWalkDepth: cfg.MaxWalkDepth, prev: map[string]uint64{}}
}

func (c *Collector) Name() string { return "pcie_aer" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	var out []metrics.Metric
	found := 0.0
	next := map[string]uint64{}
	for _, root := range c.roots {
		_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			if d.IsDir() {
				if c.maxWalkDepth > 0 && pathDepth(root, path) > c.maxWalkDepth {
					return filepath.SkipDir
				}
				return nil
			}
			if d.Name() != "aer_dev_correctable" {
				return nil
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
			bdf := filepath.Base(filepath.Dir(path))
			value, ok := readTotalErrCor(path)
			if !ok {
				return nil
			}
			found = 1
			next[bdf] = value
			labels := map[string]string{"bdf": bdf}
			increased, delta, reset := deltaState(c.prev[bdf], value, c.prev, bdf)
			out = append(out,
				metrics.Metric{Name: "pcie_aer_correctable_total", Labels: labels, Value: float64(value)},
				metrics.Metric{Name: "pcie_aer_correctable_increase", Labels: labels, Value: increased},
				metrics.Metric{Name: "pcie_aer_correctable_delta", Labels: labels, Value: delta},
				metrics.Metric{Name: "pcie_aer_correctable_reset", Labels: labels, Value: reset},
			)
			return nil
		})
	}
	c.prev = next
	out = append(out, metrics.Metric{Name: "pcie_aer_devices_found", Value: found})
	return out, nil
}

func readTotalErrCor(path string) (uint64, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == "TOTAL_ERR_COR" {
			value, err := strconv.ParseUint(fields[1], 10, 64)
			return value, err == nil
		}
	}
	return 0, false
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

func pathDepth(root, path string) int {
	rel, err := filepath.Rel(root, path)
	if err != nil || rel == "." {
		return 0
	}
	return len(strings.Split(rel, string(os.PathSeparator)))
}

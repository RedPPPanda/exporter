package vmstat

import (
	"bufio"
	"context"
	"os"
	"strconv"
	"strings"

	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	fields map[string]bool
}

func New(cfg config.VMStatConfig) *Collector {
	fields := map[string]bool{}
	for _, f := range cfg.Fields {
		fields[f] = true
	}
	return &Collector{fields: fields}
}

func (c *Collector) Name() string { return "vmstat" }

func (c *Collector) Collect(_ context.Context) ([]metrics.Metric, error) {
	f, err := os.Open("/proc/vmstat")
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []metrics.Metric
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) != 2 || !c.fields[fields[0]] {
			continue
		}
		v, _ := strconv.ParseFloat(fields[1], 64)
		out = append(out, metrics.Metric{Name: "node_vmstat_" + fields[0], Value: v})
	}
	return out, scanner.Err()
}

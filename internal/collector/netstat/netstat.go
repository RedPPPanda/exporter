package netstat

import (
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

func New(cfg config.NetstatConfig) *Collector {
	fields := map[string]bool{}
	for _, f := range cfg.Fields {
		fields[f] = true
	}
	return &Collector{fields: fields}
}

func (c *Collector) Name() string { return "netstat" }

func (c *Collector) Collect(_ context.Context) ([]metrics.Metric, error) {
	values := map[string]float64{}
	for _, path := range []string{"/proc/net/snmp", "/proc/net/netstat"} {
		parseFile(path, values)
	}
	var out []metrics.Metric
	for k, v := range values {
		if c.fields[k] {
			out = append(out, metrics.Metric{Name: "node_netstat_" + strings.ToLower(k), Value: v})
		}
	}
	return out, nil
}

func parseFile(path string, values map[string]float64) {
	data, err := os.ReadFile(path)
	if err != nil {
		return
	}
	lines := strings.Split(string(data), "\n")
	for i := 0; i+1 < len(lines); i += 2 {
		h := strings.Fields(lines[i])
		v := strings.Fields(lines[i+1])
		if len(h) < 2 || len(v) < 2 || h[0] != v[0] {
			continue
		}
		prefix := strings.TrimSuffix(h[0], ":")
		for j := 1; j < len(h) && j < len(v); j++ {
			n, err := strconv.ParseFloat(v[j], 64)
			if err == nil {
				values[prefix+"_"+h[j]] = n
			}
		}
	}
}

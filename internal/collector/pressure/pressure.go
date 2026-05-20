package pressure

import (
	"context"
	"os"
	"strconv"
	"strings"

	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	resources []string
}

func New(cfg config.PressureConfig) *Collector {
	return &Collector{resources: cfg.Resources}
}

func (c *Collector) Name() string { return "pressure" }

func (c *Collector) Collect(_ context.Context) ([]metrics.Metric, error) {
	var out []metrics.Metric
	for _, res := range c.resources {
		data, err := os.ReadFile("/proc/pressure/" + res)
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(data), "\n") {
			fields := strings.Fields(line)
			if len(fields) < 2 {
				continue
			}
			kind := fields[0]
			labels := map[string]string{"resource": res, "type": kind}
			for _, f := range fields[1:] {
				kv := strings.SplitN(f, "=", 2)
				if len(kv) != 2 {
					continue
				}
				v, err := strconv.ParseFloat(kv[1], 64)
				if err != nil {
					continue
				}
				name := "node_pressure_" + kv[0]
				if kv[0] == "total" {
					name = "node_pressure_total_seconds"
					v = v / 1000000
				}
				out = append(out, metrics.Metric{Name: name, Labels: labels, Value: v})
			}
		}
	}
	return out, nil
}

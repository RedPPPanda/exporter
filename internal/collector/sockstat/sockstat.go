package sockstat

import (
	"context"
	"os"
	"strconv"
	"strings"

	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct{}

func New(_ config.CollectorConfig) *Collector { return &Collector{} }

func (c *Collector) Name() string { return "sockstat" }

func (c *Collector) Collect(_ context.Context) ([]metrics.Metric, error) {
	var out []metrics.Metric
	for _, file := range []string{"/proc/net/sockstat", "/proc/net/sockstat6"} {
		ipv := "4"
		if strings.HasSuffix(file, "sockstat6") {
			ipv = "6"
		}
		data, err := os.ReadFile(file)
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(data), "\n") {
			fields := strings.Fields(line)
			if len(fields) < 3 {
				continue
			}
			proto := strings.TrimSuffix(strings.ToLower(fields[0]), ":")
			for i := 1; i+1 < len(fields); i += 2 {
				v, err := strconv.ParseFloat(fields[i+1], 64)
				if err != nil {
					continue
				}
				out = append(out, metrics.Metric{Name: "node_sockstat_sockets", Labels: map[string]string{"ip_version": ipv, "protocol": proto, "type": fields[i]}, Value: v})
			}
		}
	}
	return out, nil
}

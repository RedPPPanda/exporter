package services

import (
	"context"
	"strings"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	names []string
}

func New(cfg config.ServicesConfig) *Collector {
	return &Collector{names: cfg.Names}
}

func (c *Collector) Name() string { return "services" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	var out []metrics.Metric
	for _, name := range c.names {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		state := "unknown"
		up := 0.0
		raw, err := collector.RunCommand(ctx, "systemctl", "is-active", name)
		if err == nil {
			state = strings.ToLower(strings.TrimSpace(raw))
			if state == "active" {
				up = 1
			}
		}
		labelName := strings.TrimSuffix(name, ".service")
		out = append(out,
			metrics.Metric{Name: "service_up", Labels: map[string]string{"service": labelName, "state": state}, Value: up},
			metrics.Metric{Name: "service_info", Labels: map[string]string{"service": labelName, "unit": name}, Value: 1},
		)
	}
	return out, nil
}

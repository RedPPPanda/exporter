package users

import (
	"bufio"
	"context"
	"strings"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	collectLoginSessions   bool
	collectZombieProcesses bool
}

func New(cfg config.UsersConfig) *Collector {
	return &Collector{collectLoginSessions: cfg.CollectLoginSessions, collectZombieProcesses: cfg.CollectZombieProcesses}
}

func (c *Collector) Name() string { return "users" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	var ms []metrics.Metric
	if c.collectLoginSessions {
		ms = append(ms, metrics.Metric{Name: "user_login_sessions_total", Value: float64(loginSessionCount(ctx))})
	}
	if c.collectZombieProcesses {
		ms = append(ms, metrics.Metric{Name: "user_zombie_processes_total", Value: float64(zombieProcessCount(ctx))})
	}
	return ms, nil
}

func loginSessionCount(ctx context.Context) int {
	out, err := collector.RunCommand(ctx, "who")
	if err != nil {
		return 0
	}
	count := 0
	for _, fields := range collector.FieldsByLine(out) {
		if len(fields) > 0 {
			count++
		}
	}
	return count
}

func zombieProcessCount(ctx context.Context) int {
	out, err := collector.RunCommand(ctx, "ps", "-eo", "user=,stat=")
	if err != nil {
		return 0
	}
	count := 0
	scanner := bufio.NewScanner(strings.NewReader(out))
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) >= 2 && strings.Contains(fields[1], "Z") {
			count++
		}
	}
	return count
}

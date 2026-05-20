package users

import (
	"bufio"
	"context"
	"regexp"
	"strconv"
	"strings"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	inactiveDays    int
	exposeUserLabel bool
	excludeUsers    []*regexp.Regexp
}

func New(cfg config.UsersConfig) *Collector {
	return &Collector{inactiveDays: cfg.InactiveDays, exposeUserLabel: cfg.ExposeUserLabel, excludeUsers: collector.CompileRegexps(cfg.ExcludeUsers)}
}

func (c *Collector) Name() string { return "users" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	var ms []metrics.Metric
	sessions := c.loginSessions(ctx)
	for name, count := range sessions {
		if c.excluded(name) {
			continue
		}
		labels := c.userLabels(name)
		ms = append(ms, metrics.Metric{Name: "user_login_sessions", Labels: labels, Value: float64(count)})
	}
	inactive := c.inactiveUsers(ctx)
	for name, days := range inactive {
		if c.excluded(name) {
			continue
		}
		labels := c.userLabels(name)
		ms = append(ms, metrics.Metric{Name: "user_inactive_days", Labels: labels, Value: float64(days)})
		if c.inactiveDays > 0 {
			v := 0.0
			if days >= c.inactiveDays {
				v = 1
			}
			ms = append(ms, metrics.Metric{Name: "user_inactive", Labels: labels, Value: v})
		}
	}
	zombies := zombieByUser(ctx)
	for name, count := range zombies {
		if c.excluded(name) {
			continue
		}
		ms = append(ms, metrics.Metric{Name: "user_zombie_processes", Labels: c.userLabels(name), Value: float64(count)})
	}
	return ms, nil
}

func (c *Collector) excluded(name string) bool {
	return collector.MatchesAny(name, c.excludeUsers)
}

func (c *Collector) userLabels(name string) map[string]string {
	if !c.exposeUserLabel {
		return nil
	}
	return map[string]string{"user": name}
}

func (c *Collector) loginSessions(ctx context.Context) map[string]int {
	out, err := collector.RunCommand(ctx, "who")
	if err != nil {
		return nil
	}
	result := map[string]int{}
	for _, fields := range collector.FieldsByLine(out) {
		if len(fields) > 0 {
			result[fields[0]]++
		}
	}
	return result
}

func (c *Collector) inactiveUsers(ctx context.Context) map[string]int {
	out, err := collector.RunCommand(ctx, "lastlog", "-b", strconv.Itoa(c.inactiveDays))
	if err != nil {
		return nil
	}
	result := map[string]int{}
	scanner := bufio.NewScanner(strings.NewReader(out))
	first := true
	for scanner.Scan() {
		line := scanner.Text()
		if first {
			first = false
			continue
		}
		fields := strings.Fields(line)
		if len(fields) > 0 {
			result[fields[0]] = c.inactiveDays
		}
	}
	return result
}

func zombieByUser(ctx context.Context) map[string]int {
	out, err := collector.RunCommand(ctx, "ps", "-eo", "user=,stat=")
	if err != nil {
		return nil
	}
	result := map[string]int{}
	scanner := bufio.NewScanner(strings.NewReader(out))
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) >= 2 && strings.Contains(fields[1], "Z") {
			result[fields[0]]++
		}
	}
	return result
}

package ipmi

import (
	"context"
	"regexp"
	"strconv"
	"strings"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	command        string
	args           []string
	includeSensors []*regexp.Regexp
	excludeSensors []*regexp.Regexp
}

func New(cfg config.IPMIConfig) *Collector {
	if cfg.Command == "" {
		cfg.Command = "ipmitool"
	}
	if cfg.Mode == "" {
		cfg.Mode = "sensor list"
	}
	return &Collector{
		command:        cfg.Command,
		args:           strings.Fields(cfg.Mode),
		includeSensors: collector.CompileRegexps(cfg.IncludeSensors),
		excludeSensors: collector.CompileRegexps(cfg.ExcludeSensors),
	}
}

func (c *Collector) Name() string { return "ipmi" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	out, err := collector.RunCommand(ctx, c.command, c.args...)
	if err != nil {
		return nil, err
	}
	var ms []metrics.Metric
	for _, line := range strings.Split(out, "\n") {
		parts := splitSensor(line)
		if len(parts) < 3 {
			continue
		}
		name := strings.TrimSpace(parts[0])
		if !c.includeSensor(name) || collector.MatchesAny(name, c.excludeSensors) {
			continue
		}
		raw := strings.TrimSpace(parts[1])
		unit := strings.TrimSpace(parts[2])
		value, ok := parseValue(raw)
		if !ok {
			continue
		}
		labels := map[string]string{"name": name, "unit": unit}
		switch classify(unit, name) {
		case "temp":
			ms = append(ms, metrics.Metric{Name: "ipmi_temperature_celsius", Labels: labels, Value: value})
		case "voltage":
			ms = append(ms, metrics.Metric{Name: "ipmi_voltage_volts", Labels: labels, Value: value})
		case "fan":
			ms = append(ms, metrics.Metric{Name: "ipmi_fan_speed_rpm", Labels: labels, Value: value})
		case "power":
			ms = append(ms, metrics.Metric{Name: "ipmi_power_watts", Labels: labels, Value: value})
		default:
			ms = append(ms, metrics.Metric{Name: "ipmi_sensor_value", Labels: labels, Value: value})
		}
	}
	return ms, nil
}

func (c *Collector) includeSensor(name string) bool {
	if len(c.includeSensors) == 0 {
		return true
	}
	return collector.MatchesAny(name, c.includeSensors)
}

func splitSensor(line string) []string {
	if strings.Contains(line, "|") {
		return strings.Split(line, "|")
	}
	return strings.Fields(line)
}

func parseValue(raw string) (float64, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.EqualFold(raw, "na") || strings.EqualFold(raw, "disabled") || strings.EqualFold(raw, "no") {
		return 0, false
	}
	v, err := strconv.ParseFloat(raw, 64)
	return v, err == nil
}

func classify(unit, name string) string {
	u := strings.ToLower(unit + " " + name)
	switch {
	case strings.Contains(u, "degrees c") || strings.Contains(u, "degree c") || strings.Contains(u, "temp"):
		return "temp"
	case strings.Contains(u, "volts") || strings.Contains(u, "volt"):
		return "voltage"
	case strings.Contains(u, "rpm") || strings.Contains(u, "fan"):
		return "fan"
	case strings.Contains(u, "watts") || strings.Contains(u, "watt") || strings.Contains(u, "power"):
		return "power"
	default:
		return "generic"
	}
}

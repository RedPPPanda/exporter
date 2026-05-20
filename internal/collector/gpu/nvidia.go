package gpu

import (
	"context"
	"encoding/csv"
	"strconv"
	"strings"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type NVIDIA struct {
	command string
}

func NewNVIDIA(cfg config.NVIDIAConfig) *NVIDIA {
	if cfg.Command == "" {
		cfg.Command = "nvidia-smi"
	}
	return &NVIDIA{command: cfg.Command}
}

func (c *NVIDIA) Name() string { return "nvidia" }

func (c *NVIDIA) Collect(ctx context.Context) ([]metrics.Metric, error) {
	query := "index,uuid,name,utilization.gpu,memory.total,memory.used,temperature.gpu,power.draw,fan.speed"
	out, err := collector.RunCommand(ctx, c.command, "--query-gpu="+query, "--format=csv,noheader,nounits")
	if err != nil {
		if strings.Contains(out, "not found") || strings.Contains(out, "No devices were found") {
			return nil, nil
		}
		return nil, err
	}
	reader := csv.NewReader(strings.NewReader(out))
	reader.TrimLeadingSpace = true
	rows, err := reader.ReadAll()
	if err != nil {
		return nil, err
	}
	var ms []metrics.Metric
	for _, row := range rows {
		if len(row) < 9 {
			continue
		}
		labels := map[string]string{"index": strings.TrimSpace(row[0]), "uuid": strings.TrimSpace(row[1]), "name": strings.TrimSpace(row[2])}
		ms = append(ms, metrics.Metric{Name: "gpu_info", Labels: labels, Value: 1})
		ms = appendMaybe(ms, "gpu_utilization_ratio", percent(row[3]), labels)
		ms = appendMaybe(ms, "gpu_memory_total_bytes", mib(row[4]), labels)
		ms = appendMaybe(ms, "gpu_memory_used_bytes", mib(row[5]), labels)
		ms = appendMaybe(ms, "gpu_temperature_celsius", parse(row[6]), labels)
		ms = appendMaybe(ms, "gpu_power_watts", parse(row[7]), labels)
		ms = appendMaybe(ms, "gpu_fan_speed_ratio", percent(row[8]), labels)
	}
	return ms, nil
}

func appendMaybe(ms []metrics.Metric, name string, value float64, labels map[string]string) []metrics.Metric {
	if value >= 0 {
		ms = append(ms, metrics.Metric{Name: name, Labels: labels, Value: value})
	}
	return ms
}

func parse(raw string) float64 {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "[N/A]" || raw == "N/A" {
		return -1
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return -1
	}
	return v
}

func percent(raw string) float64 {
	v := parse(raw)
	if v < 0 {
		return -1
	}
	return v / 100
}

func mib(raw string) float64 {
	v := parse(raw)
	if v < 0 {
		return -1
	}
	return v * 1024 * 1024
}

package textfile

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
	directories []string
}

func New(cfg config.TextfileConfig) *Collector {
	return &Collector{directories: cfg.Directories}
}

func (c *Collector) Name() string { return "textfile" }

func (c *Collector) Collect(_ context.Context) ([]metrics.Metric, error) {
	var out []metrics.Metric
	for _, dir := range c.directories {
		matches, _ := filepath.Glob(filepath.Join(dir, "*.prom"))
		for _, path := range matches {
			info, err := os.Stat(path)
			if err != nil {
				continue
			}
			data, err := os.ReadFile(path)
			success := 0.0
			if err == nil {
				success = 1
			}
			out = append(out,
				metrics.Metric{Name: "textfile_mtime_timestamp", Labels: map[string]string{"file": path}, Value: float64(info.ModTime().Unix())},
				metrics.Metric{Name: "textfile_size_bytes", Labels: map[string]string{"file": path}, Value: float64(info.Size())},
				metrics.Metric{Name: "textfile_scrape_success", Labels: map[string]string{"file": path}, Value: success},
			)
			if err == nil {
				out = append(out, parseProm(string(data))...)
			}
		}
	}
	return out, nil
}

func parseProm(data string) []metrics.Metric {
	var out []metrics.Metric
	for _, line := range strings.Split(data, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		value, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			continue
		}
		name, labels := splitNameLabels(fields[0])
		if name == "" {
			continue
		}
		out = append(out, metrics.Metric{Name: name, Labels: labels, Value: value})
	}
	return out
}

func splitNameLabels(raw string) (string, map[string]string) {
	idx := strings.Index(raw, "{")
	if idx < 0 {
		return raw, nil
	}
	name := raw[:idx]
	end := strings.LastIndex(raw, "}")
	if end < idx {
		return name, nil
	}
	labels := map[string]string{}
	body := raw[idx+1 : end]
	for _, part := range strings.Split(body, ",") {
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 {
			continue
		}
		labels[strings.TrimSpace(kv[0])] = strings.Trim(strings.TrimSpace(kv[1]), `"`)
	}
	return name, labels
}

package textfile

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	directories       []string
	maxFileSizeBytes  int64
	includeMetricExpr []*regexp.Regexp
	excludeMetricExpr []*regexp.Regexp
}

func New(cfg config.TextfileConfig) *Collector {
	return &Collector{
		directories:       cfg.Directories,
		maxFileSizeBytes:  cfg.MaxFileSizeBytes,
		includeMetricExpr: collector.CompileRegexps(cfg.IncludeMetrics),
		excludeMetricExpr: collector.CompileRegexps(cfg.ExcludeMetrics),
	}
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
			success := 0.0
			var data []byte
			var readErr error
			if c.maxFileSizeBytes <= 0 || info.Size() <= c.maxFileSizeBytes {
				data, readErr = os.ReadFile(path)
			}
			if readErr == nil && data != nil {
				success = 1
			}
			out = append(out,
				metrics.Metric{Name: "textfile_mtime_timestamp", Labels: map[string]string{"file": path}, Value: float64(info.ModTime().Unix())},
				metrics.Metric{Name: "textfile_size_bytes", Labels: map[string]string{"file": path}, Value: float64(info.Size())},
				metrics.Metric{Name: "textfile_scrape_success", Labels: map[string]string{"file": path}, Value: success},
			)
			if readErr == nil && data != nil {
				out = append(out, c.parseProm(string(data))...)
			}
		}
	}
	return out, nil
}

func (c *Collector) parseProm(data string) []metrics.Metric {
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
		if !c.includeMetric(name) || collector.MatchesAny(name, c.excludeMetricExpr) {
			continue
		}
		out = append(out, metrics.Metric{Name: name, Labels: labels, Value: value})
	}
	return out
}

func (c *Collector) includeMetric(name string) bool {
	if len(c.includeMetricExpr) == 0 {
		return true
	}
	return collector.MatchesAny(name, c.includeMetricExpr)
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

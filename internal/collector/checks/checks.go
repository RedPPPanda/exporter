package checks

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"strconv"

	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	files []config.FileCheckConfig
	prev  map[string]string
}

func New(cfg config.ChecksConfig) *Collector {
	return &Collector{files: cfg.Files, prev: map[string]string{}}
}

func (c *Collector) Name() string { return "checks" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	var out []metrics.Metric
	for _, file := range c.files {
		if file.Path == "" {
			continue
		}
		select {
		case <-ctx.Done():
			return out, ctx.Err()
		default:
		}
		labels := map[string]string{"path": file.Path}
		info, err := os.Stat(file.Path)
		if err != nil {
			out = append(out,
				metrics.Metric{Name: "check_file_exists", Labels: labels, Value: 0},
				metrics.Metric{Name: "check_file_changed", Labels: labels, Value: 0},
			)
			continue
		}
		fingerprint := strconv.FormatInt(info.Size(), 10) + ":" + strconv.FormatInt(info.ModTime().UnixNano(), 10)
		if file.SHA256 {
			sum, err := sha256File(file.Path)
			if err == nil {
				fingerprint += ":" + sum
			}
		}
		changed := 0.0
		if prev, ok := c.prev[file.Path]; ok && prev != fingerprint {
			changed = 1
		}
		c.prev[file.Path] = fingerprint
		out = append(out,
			metrics.Metric{Name: "check_file_exists", Labels: labels, Value: 1},
			metrics.Metric{Name: "check_file_size_bytes", Labels: labels, Value: float64(info.Size())},
			metrics.Metric{Name: "check_file_mtime_timestamp", Labels: labels, Value: float64(info.ModTime().Unix())},
			metrics.Metric{Name: "check_file_changed", Labels: labels, Value: changed},
		)
	}
	return out, nil
}

func sha256File(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

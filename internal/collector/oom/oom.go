package oom

import (
	"context"
	"regexp"
	"strconv"
	"strings"
	"time"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	sources         []string
	journalCommand  string
	dmesgCommand    string
	since           string
	includeMessages bool
	maxMessages     int
}

var (
	killRe   = regexp.MustCompile(`(?i)(killed process|kill process|oom-kill)`)
	cgroupRe = regexp.MustCompile(`(?i)(memory cgroup out of memory|task in .* killed as a result of limit)`)
	oomRe    = regexp.MustCompile(`(?i)(out of memory|oom-kill|killed process|kill process)`)
	pidRe    = regexp.MustCompile(`(?i)(?:killed process|kill process)\s+([0-9]+)`)
	commRe   = regexp.MustCompile(`(?i)(?:\(|comm:|process )([A-Za-z0-9_.:+-]{1,80})(?:\)|\s)`)
)

func New(cfg config.OOMConfig) *Collector {
	if len(cfg.Sources) == 0 {
		cfg.Sources = []string{"journal", "dmesg"}
	}
	if cfg.JournalCommand == "" {
		cfg.JournalCommand = "journalctl"
	}
	if cfg.DmesgCommand == "" {
		cfg.DmesgCommand = "dmesg"
	}
	if cfg.Since == "" {
		cfg.Since = "10m"
	}
	if cfg.MaxMessages <= 0 {
		cfg.MaxMessages = 20
	}
	return &Collector{sources: cfg.Sources, journalCommand: cfg.JournalCommand, dmesgCommand: cfg.DmesgCommand, since: cfg.Since, includeMessages: cfg.IncludeMessages, maxMessages: cfg.MaxMessages}
}

func (c *Collector) Name() string { return "oom" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	var lastErr error
	for _, source := range c.sources {
		raw, err := c.readSource(ctx, strings.ToLower(strings.TrimSpace(source)))
		if err != nil {
			lastErr = err
			continue
		}
		return c.parse(raw, source), nil
	}
	return nil, lastErr
}

func (c *Collector) readSource(ctx context.Context, source string) (string, error) {
	switch source {
	case "journal", "journalctl":
		return collector.RunCommand(ctx, c.journalCommand, "-k", "--since", c.since, "--no-pager", "-o", "short-unix")
	case "dmesg":
		return collector.RunCommand(ctx, c.dmesgCommand)
	default:
		return "", nil
	}
}

func (c *Collector) parse(raw, source string) []metrics.Metric {
	total, kills, cgroup := 0, 0, 0
	lastTS := 0.0
	var out []metrics.Metric
	messageCount := 0
	for _, line := range strings.Split(raw, "\n") {
		if !oomRe.MatchString(line) {
			continue
		}
		total++
		if killRe.MatchString(line) {
			kills++
		}
		if cgroupRe.MatchString(line) {
			cgroup++
		}
		if ts := unixTimestamp(line); ts > lastTS {
			lastTS = ts
		}
		if c.includeMessages && messageCount < c.maxMessages {
			out = append(out, metrics.Metric{Name: "oom_event_info", Labels: map[string]string{"source": source, "type": oomType(line), "pid": firstMatch(pidRe, line), "comm": firstMatch(commRe, line)}, Value: 1})
			messageCount++
		}
	}
	out = append(out,
		metrics.Metric{Name: "oom_events_window", Labels: map[string]string{"source": source}, Value: float64(total)},
		metrics.Metric{Name: "oom_kill_events_window", Labels: map[string]string{"source": source}, Value: float64(kills)},
		metrics.Metric{Name: "oom_cgroup_events_window", Labels: map[string]string{"source": source}, Value: float64(cgroup)},
		metrics.Metric{Name: "oom_last_event_timestamp", Labels: map[string]string{"source": source}, Value: lastTS},
		metrics.Metric{Name: "oom_source_up", Labels: map[string]string{"source": source}, Value: 1},
	)
	return out
}

func unixTimestamp(line string) float64 {
	fields := strings.Fields(line)
	if len(fields) == 0 {
		return 0
	}
	v, err := strconv.ParseFloat(fields[0], 64)
	if err == nil && v > 1000000000 {
		return v
	}
	return float64(time.Now().Unix())
}

func oomType(line string) string {
	switch {
	case cgroupRe.MatchString(line):
		return "cgroup"
	case killRe.MatchString(line):
		return "kill"
	default:
		return "oom"
	}
}

func firstMatch(re *regexp.Regexp, line string) string {
	m := re.FindStringSubmatch(line)
	if len(m) > 1 {
		return m[1]
	}
	return ""
}

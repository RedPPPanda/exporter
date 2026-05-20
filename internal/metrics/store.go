package metrics

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
)

type Metric struct {
	Name   string
	Labels map[string]string
	Value  float64
}

type Store struct {
	mu        sync.RWMutex
	prefix    string
	bySource  map[string][]Metric
	status    map[string][]Metric
	sanitize  *regexp.Regexp
	updatedAt time.Time
}

func NewStore(prefix string) *Store {
	return &Store{
		prefix:   sanitizeName(prefix),
		bySource: map[string][]Metric{},
		status:   map[string][]Metric{},
		sanitize: regexp.MustCompile(`[^a-zA-Z0-9_]`),
	}
}

func (s *Store) Replace(source string, metrics []Metric) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bySource[source] = dedupe(metrics)
	s.updatedAt = time.Now()
}

func (s *Store) Status(source string, up bool, duration time.Duration, errors uint64) {
	value := 0.0
	if up {
		value = 1
	}
	now := float64(time.Now().Unix())
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status[source] = []Metric{
		{Name: "exporter_collector_up", Labels: map[string]string{"collector": source}, Value: value},
		{Name: "exporter_collector_last_run_timestamp", Labels: map[string]string{"collector": source}, Value: now},
		{Name: "exporter_collector_duration_seconds", Labels: map[string]string{"collector": source}, Value: duration.Seconds()},
		{Name: "exporter_collector_errors_total", Labels: map[string]string{"collector": source}, Value: float64(errors)},
	}
}

func (s *Store) Render() string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var out []string
	for _, group := range []map[string][]Metric{s.status, s.bySource} {
		keys := make([]string, 0, len(group))
		for k := range group {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			for _, m := range group[k] {
				out = append(out, s.renderMetric(m))
			}
		}
	}
	sort.Strings(out)
	return strings.Join(out, "\n") + "\n"
}

func (s *Store) renderMetric(m Metric) string {
	name := sanitizeName(s.prefix + "_" + m.Name)
	if len(m.Labels) == 0 {
		return fmt.Sprintf("%s %g", name, m.Value)
	}
	keys := make([]string, 0, len(m.Labels))
	for k := range m.Labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf(`%s="%s"`, sanitizeName(k), escapeLabel(m.Labels[k])))
	}
	return fmt.Sprintf("%s{%s} %g", name, strings.Join(parts, ","), m.Value)
}

func escapeLabel(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, "\n", `\n`)
	v = strings.ReplaceAll(v, `"`, `\"`)
	return v
}

func sanitizeName(v string) string {
	re := regexp.MustCompile(`[^a-zA-Z0-9_]`)
	v = re.ReplaceAllString(v, "_")
	v = strings.Trim(v, "_")
	if v == "" {
		return "node_ext"
	}
	if v[0] >= '0' && v[0] <= '9' {
		return "_" + v
	}
	return v
}

func dedupe(metrics []Metric) []Metric {
	seen := make(map[string]int, len(metrics))
	out := make([]Metric, 0, len(metrics))
	for _, m := range metrics {
		key := metricKey(m)
		if idx, ok := seen[key]; ok {
			out[idx] = m
			continue
		}
		seen[key] = len(out)
		out = append(out, m)
	}
	return out
}

func metricKey(m Metric) string {
	keys := make([]string, 0, len(m.Labels))
	for k := range m.Labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := []string{m.Name}
	for _, k := range keys {
		parts = append(parts, k+"="+m.Labels[k])
	}
	return strings.Join(parts, "\xff")
}

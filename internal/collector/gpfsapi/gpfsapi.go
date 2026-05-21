package gpfsapi

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	instances    []instance
	metricNames  config.GPFSAPIMetricNames
	latencyScale float64
	client       *http.Client
	insecure     *http.Client
}

type instance struct {
	name               string
	baseURL            string
	username           string
	password           string
	usernameEnv        string
	passwordEnv        string
	bucketSize         int
	insecureSkipVerify bool
	nodeKeySeparator   string
	nodeKeyIndex       int
	headers            map[string]string
	queryGroups        [][]string
}

type response struct {
	PerformanceData performanceData `json:"performanceData"`
}

type performanceData struct {
	Legend []legendEntry `json:"legend"`
	Rows   []rowEntry    `json:"rows"`
}

type legendEntry struct {
	Caption string   `json:"caption"`
	Keys    []string `json:"keys"`
}

type rowEntry struct {
	Tstamp float64    `json:"tstamp"`
	Values []*float64 `json:"values"`
}

func New(cfg config.GPFSAPIConfig) *Collector {
	if cfg.LatencyScale == 0 {
		cfg.LatencyScale = 1
	}
	cfg.MetricNames = defaultMetricNames(cfg.MetricNames)
	instances := make([]instance, 0, len(cfg.Instances))
	for _, raw := range cfg.Instances {
		if raw.BucketSize <= 0 {
			raw.BucketSize = 30
		}
		if raw.NodeKeySeparator == "" {
			raw.NodeKeySeparator = "|"
		}
		if raw.UsernameEnv == "" {
			raw.UsernameEnv = "GPFS_API_USER"
		}
		if raw.PasswordEnv == "" {
			raw.PasswordEnv = "GPFS_API_PASSWORD"
		}
		if raw.Name == "" {
			raw.Name = raw.BaseURL
		}
		if len(raw.QueryGroups) == 0 {
			raw.QueryGroups = [][]string{metricList(cfg.MetricNames)}
		}
		instances = append(instances, instance{
			name:               raw.Name,
			baseURL:            raw.BaseURL,
			username:           raw.Username,
			password:           raw.Password,
			usernameEnv:        raw.UsernameEnv,
			passwordEnv:        raw.PasswordEnv,
			bucketSize:         raw.BucketSize,
			insecureSkipVerify: raw.InsecureSkipVerify,
			nodeKeySeparator:   raw.NodeKeySeparator,
			nodeKeyIndex:       raw.NodeKeyIndex,
			headers:            raw.Headers,
			queryGroups:        raw.QueryGroups,
		})
	}
	return &Collector{
		instances:    instances,
		metricNames:  cfg.MetricNames,
		latencyScale: cfg.LatencyScale,
		client:       &http.Client{},
		insecure: &http.Client{Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec
		}},
	}
}

func (c *Collector) Name() string { return "gpfs_api" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	var out []metrics.Metric
	var firstErr error
	if len(c.instances) == 0 {
		return []metrics.Metric{{Name: "gpfs_api_instances_configured", Value: 0}}, nil
	}
	out = append(out, metrics.Metric{Name: "gpfs_api_instances_configured", Value: float64(len(c.instances))})
	for _, inst := range c.instances {
		ms, err := c.collectInstance(ctx, inst)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			out = append(out,
				metrics.Metric{Name: "gpfs_api_scrape_up", Labels: map[string]string{"cluster": inst.name}, Value: 0},
				metrics.Metric{Name: "gpfs_api_scrape_error", Labels: map[string]string{"cluster": inst.name, "reason": limitReason(err.Error())}, Value: 1},
			)
			continue
		}
		out = append(out, ms...)
	}
	if len(out) == 1 && firstErr != nil {
		return out, firstErr
	}
	return out, nil
}

func (c *Collector) collectInstance(ctx context.Context, inst instance) ([]metrics.Metric, error) {
	if inst.baseURL == "" {
		return nil, errors.New("base_url is required")
	}
	username := valueOrEnv(inst.username, inst.usernameEnv)
	password := valueOrEnv(inst.password, inst.passwordEnv)
	if username == "" || password == "" {
		return nil, errors.New("missing GPFS API credentials")
	}

	merged := performanceData{}
	for _, group := range inst.queryGroups {
		pd, err := c.fetch(ctx, inst, username, password, group)
		if err != nil {
			return nil, err
		}
		merged = mergePerformanceData(merged, pd)
	}
	return c.metricsForPerformanceData(inst, merged), nil
}

func (c *Collector) fetch(ctx context.Context, inst instance, username, password string, group []string) (performanceData, error) {
	query := fmt.Sprintf("metrics %s last 1 bucket_size %d", strings.Join(group, ","), inst.bucketSize)
	endpoint, err := url.Parse(inst.baseURL)
	if err != nil {
		return performanceData{}, err
	}
	values := endpoint.Query()
	values.Set("query", query)
	endpoint.RawQuery = values.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return performanceData{}, err
	}
	req.SetBasicAuth(username, password)
	req.Header.Set("Accept", "application/json")
	for key, value := range inst.headers {
		req.Header.Set(key, value)
	}

	start := time.Now()
	client := c.client
	if inst.insecureSkipVerify {
		client = c.insecure
	}
	resp, err := client.Do(req)
	if err != nil {
		collector.TraceExternalCall(ctx, "http", []string{"GET", endpoint.String()}, time.Since(start), "", err)
		return performanceData{}, err
	}
	defer resp.Body.Close()
	body, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		collector.TraceExternalCall(ctx, "http", []string{"GET", endpoint.String()}, time.Since(start), "", readErr)
		return performanceData{}, readErr
	}
	var callErr error
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		callErr = fmt.Errorf("gpfs api status %d", resp.StatusCode)
	}
	collector.TraceExternalCall(ctx, "http", []string{"GET", endpoint.String()}, time.Since(start), string(body), callErr)
	if callErr != nil {
		return performanceData{}, callErr
	}
	var parsed response
	if err := json.Unmarshal(body, &parsed); err != nil {
		return performanceData{}, err
	}
	return parsed.PerformanceData, nil
}

func (c *Collector) metricsForPerformanceData(inst instance, pd performanceData) []metrics.Metric {
	cluster := map[string]float64{}
	nodes := map[string]map[string]float64{}
	var bucketTimestamp float64
	if len(pd.Rows) > 0 {
		bucketTimestamp = pd.Rows[0].Tstamp
	}
	for i, legend := range pd.Legend {
		if len(pd.Rows) == 0 || i >= len(pd.Rows[0].Values) || pd.Rows[0].Values[i] == nil {
			continue
		}
		value := *pd.Rows[0].Values[i]
		metricName := legend.Caption
		cluster[metricName] += value
		node := nodeFromLegendKey(legend.Keys, inst.nodeKeySeparator, inst.nodeKeyIndex)
		if node != "" {
			if nodes[node] == nil {
				nodes[node] = map[string]float64{}
			}
			nodes[node][metricName] += value
		}
	}

	labels := map[string]string{"cluster": inst.name}
	readOps := cluster[c.metricNames.ReadOps]
	writeOps := cluster[c.metricNames.WriteOps]
	readBytes := cluster[c.metricNames.BytesRead]
	writeBytes := cluster[c.metricNames.BytesWritten]
	readLatency := safeDiv(cluster[c.metricNames.QueueWaitRead], readOps) * c.latencyScale
	writeLatency := safeDiv(cluster[c.metricNames.QueueWaitWrite], writeOps) * c.latencyScale

	out := []metrics.Metric{
		{Name: "gpfs_api_scrape_up", Labels: labels, Value: 1},
		{Name: "gpfs_api_bucket_size_seconds", Labels: labels, Value: float64(inst.bucketSize)},
		{Name: "gpfs_api_bucket_end_timestamp_seconds", Labels: labels, Value: bucketTimestamp},
		{Name: "gpfs_api_scrape_timestamp_seconds", Labels: labels, Value: float64(time.Now().Unix())},
		{Name: "gpfs_api_cluster_read_iops", Labels: labels, Value: readOps / float64(inst.bucketSize)},
		{Name: "gpfs_api_cluster_write_iops", Labels: labels, Value: writeOps / float64(inst.bucketSize)},
		{Name: "gpfs_api_cluster_overall_iops", Labels: labels, Value: (readOps + writeOps) / float64(inst.bucketSize)},
		{Name: "gpfs_api_cluster_read_bps", Labels: labels, Value: readBytes / float64(inst.bucketSize)},
		{Name: "gpfs_api_cluster_write_bps", Labels: labels, Value: writeBytes / float64(inst.bucketSize)},
		{Name: "gpfs_api_cluster_overall_bps", Labels: labels, Value: (readBytes + writeBytes) / float64(inst.bucketSize)},
		{Name: "gpfs_api_cluster_read_latency_seconds", Labels: labels, Value: readLatency},
		{Name: "gpfs_api_cluster_write_latency_seconds", Labels: labels, Value: writeLatency},
	}

	for node, values := range nodes {
		nodeLabels := map[string]string{"cluster": inst.name, "node": node}
		ro := values[c.metricNames.ReadOps]
		wo := values[c.metricNames.WriteOps]
		rb := values[c.metricNames.BytesRead]
		wb := values[c.metricNames.BytesWritten]
		out = append(out,
			metrics.Metric{Name: "gpfs_api_node_read_iops", Labels: nodeLabels, Value: ro / float64(inst.bucketSize)},
			metrics.Metric{Name: "gpfs_api_node_write_iops", Labels: nodeLabels, Value: wo / float64(inst.bucketSize)},
			metrics.Metric{Name: "gpfs_api_node_overall_iops", Labels: nodeLabels, Value: (ro + wo) / float64(inst.bucketSize)},
			metrics.Metric{Name: "gpfs_api_node_read_bps", Labels: nodeLabels, Value: rb / float64(inst.bucketSize)},
			metrics.Metric{Name: "gpfs_api_node_write_bps", Labels: nodeLabels, Value: wb / float64(inst.bucketSize)},
			metrics.Metric{Name: "gpfs_api_node_overall_bps", Labels: nodeLabels, Value: (rb + wb) / float64(inst.bucketSize)},
			metrics.Metric{Name: "gpfs_api_node_read_latency_seconds", Labels: nodeLabels, Value: safeDiv(values[c.metricNames.QueueWaitRead], ro) * c.latencyScale},
			metrics.Metric{Name: "gpfs_api_node_write_latency_seconds", Labels: nodeLabels, Value: safeDiv(values[c.metricNames.QueueWaitWrite], wo) * c.latencyScale},
		)
	}
	return out
}

func mergePerformanceData(dst, src performanceData) performanceData {
	if len(src.Rows) == 0 {
		return dst
	}
	dst.Legend = append(dst.Legend, src.Legend...)
	if len(dst.Rows) == 0 {
		dst.Rows = []rowEntry{{Tstamp: src.Rows[0].Tstamp}}
	}
	dst.Rows[0].Values = append(dst.Rows[0].Values, src.Rows[0].Values...)
	return dst
}

func defaultMetricNames(names config.GPFSAPIMetricNames) config.GPFSAPIMetricNames {
	if names.ReadOps == "" {
		names.ReadOps = "gpfs_nsdds_read_ops"
	}
	if names.WriteOps == "" {
		names.WriteOps = "gpfs_nsdds_write_ops"
	}
	if names.BytesRead == "" {
		names.BytesRead = "gpfs_nsdds_bytes_read"
	}
	if names.BytesWritten == "" {
		names.BytesWritten = "gpfs_nsdds_bytes_written"
	}
	if names.QueueWaitRead == "" {
		names.QueueWaitRead = "gpfs_nsdds_tot_queue_wait_rd"
	}
	if names.QueueWaitWrite == "" {
		names.QueueWaitWrite = "gpfs_nsdds_tot_queue_wait_wr"
	}
	return names
}

func metricList(names config.GPFSAPIMetricNames) []string {
	return []string{names.ReadOps, names.WriteOps, names.BytesRead, names.BytesWritten, names.QueueWaitRead, names.QueueWaitWrite}
}

func valueOrEnv(value, envName string) string {
	if value != "" {
		return value
	}
	if envName == "" {
		return ""
	}
	return os.Getenv(envName)
}

func nodeFromLegendKey(keys []string, sep string, index int) string {
	if len(keys) == 0 {
		return ""
	}
	key := keys[0]
	if sep == "" {
		sep = "|"
	}
	parts := strings.Split(key, sep)
	if index < 0 || index >= len(parts) {
		return strings.TrimSpace(key)
	}
	return strings.TrimSpace(parts[index])
}

func safeDiv(a, b float64) float64 {
	if b == 0 {
		return 0
	}
	return a / b
}

func limitReason(raw string) string {
	raw = strings.TrimSpace(raw)
	if len(raw) > 160 {
		return raw[:160]
	}
	return raw
}

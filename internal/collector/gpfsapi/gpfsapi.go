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
	"sync"
	"time"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	instances    []instance
	metricNames  config.GPFSAPIMetricNames
	latencyScale float64
	management   config.GPFSAPIManagementConfig
	quota        config.GPFSAPIQuotaConfig
	recovery     config.GPFSAPIRecoveryConfig
	client       *http.Client
	insecure     *http.Client
	mu           sync.Mutex
	cache        map[string]cachedMetrics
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

type cachedMetrics struct {
	nextRefresh time.Time
	metrics     []metrics.Metric
}

func New(cfg config.GPFSAPIConfig) *Collector {
	if cfg.LatencyScale == 0 {
		cfg.LatencyScale = 1
	}
	if cfg.Management.RefreshInterval.Duration == 0 {
		cfg.Management.RefreshInterval.Duration = 5 * time.Minute
	}
	if cfg.Quota.RefreshInterval.Duration == 0 {
		cfg.Quota.RefreshInterval.Duration = 24 * time.Hour
	}
	if cfg.Quota.MaxEntries <= 0 {
		cfg.Quota.MaxEntries = 100000
	}
	if cfg.Quota.BlockUnitBytes <= 0 {
		cfg.Quota.BlockUnitBytes = 1024
	}
	if len(cfg.Quota.IncludeTypes) == 0 {
		cfg.Quota.IncludeTypes = []string{"USR", "GRP", "FILESET"}
	}
	if cfg.RecoveryGroups.RefreshInterval.Duration == 0 {
		cfg.RecoveryGroups.RefreshInterval.Duration = 5 * time.Minute
	}
	if cfg.RecoveryGroups.MaxGroups <= 0 {
		cfg.RecoveryGroups.MaxGroups = 100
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
		management:   cfg.Management,
		quota:        cfg.Quota,
		recovery:     cfg.RecoveryGroups,
		client:       &http.Client{},
		insecure: &http.Client{Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec
		}},
		cache: map[string]cachedMetrics{},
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
	out := c.metricsForPerformanceData(inst, merged)
	if c.management.Enabled {
		out = append(out, c.cachedCollect(ctx, "management:"+inst.name, c.management.RefreshInterval.Duration, func() []metrics.Metric {
			ms, _ := c.collectManagement(ctx, inst, username, password)
			return ms
		})...)
	}
	if c.recovery.Enabled {
		out = append(out, c.cachedCollect(ctx, "recovery:"+inst.name, c.recovery.RefreshInterval.Duration, func() []metrics.Metric {
			ms, _ := c.collectRecovery(ctx, inst, username, password)
			return ms
		})...)
	}
	if c.quota.Enabled {
		out = append(out, c.cachedCollect(ctx, "quota:"+inst.name, c.quota.RefreshInterval.Duration, func() []metrics.Metric {
			ms, _ := c.collectQuota(ctx, inst, username, password)
			return ms
		})...)
	}
	return out, nil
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

func (c *Collector) fetchAPI(ctx context.Context, inst instance, username, password, path string, target any) error {
	root, err := apiRoot(inst.baseURL)
	if err != nil {
		return err
	}
	endpoint, err := url.Parse(root + path)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return err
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
		return err
	}
	defer resp.Body.Close()
	body, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		collector.TraceExternalCall(ctx, "http", []string{"GET", endpoint.String()}, time.Since(start), "", readErr)
		return readErr
	}
	var callErr error
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		callErr = fmt.Errorf("gpfs api status %d", resp.StatusCode)
	}
	collector.TraceExternalCall(ctx, "http", []string{"GET", endpoint.String()}, time.Since(start), string(body), callErr)
	if callErr != nil {
		return callErr
	}
	return json.Unmarshal(body, target)
}

func (c *Collector) cachedCollect(ctx context.Context, key string, ttl time.Duration, collect func() []metrics.Metric) []metrics.Metric {
	now := time.Now()
	c.mu.Lock()
	cached, ok := c.cache[key]
	if ok && now.Before(cached.nextRefresh) {
		out := append([]metrics.Metric(nil), cached.metrics...)
		c.mu.Unlock()
		return out
	}
	c.mu.Unlock()

	ms := collect()
	c.mu.Lock()
	c.cache[key] = cachedMetrics{nextRefresh: now.Add(ttl), metrics: append([]metrics.Metric(nil), ms...)}
	c.mu.Unlock()
	_ = ctx
	return ms
}

type filesystemsResponse struct {
	Filesystems []filesystemEntry `json:"filesystems"`
}

type filesystemEntry struct {
	Name    string `json:"name"`
	Version string `json:"version"`
	Type    string `json:"type"`
	Block   struct {
		BlockSize int64  `json:"blockSize"`
		Disks     string `json:"disks"`
		Pools     string `json:"pools"`
	} `json:"block"`
	Mount struct {
		MountPoint                  string   `json:"mountPoint"`
		Status                      string   `json:"status"`
		ReadOnly                    bool     `json:"readOnly"`
		NodesMountedInternally      []string `json:"nodesMountedInternally"`
		NodesMountedReadOnly        []string `json:"nodesMountedReadOnly"`
		NodesMountedReadWrite       []string `json:"nodesMountedReadWrite"`
		RemoteDeviceName            string   `json:"remoteDeviceName"`
		RemoteNodesMountedReadOnly  []string `json:"remoteNodesMountedReadOnly"`
		RemoteNodesMountedReadWrite []string `json:"remoteNodesMountedReadWrite"`
	} `json:"mount"`
	Quota struct {
		DefaultQuotasEnabled    string `json:"defaultQuotasEnabled"`
		FilesetDFEnabled        bool   `json:"filesetdfEnabled"`
		PerFilesetQuotas        bool   `json:"perfilesetQuotas"`
		QuotasAccountingEnabled string `json:"quotasAccountingEnabled"`
		QuotasEnforced          string `json:"quotasEnforced"`
	} `json:"quota"`
	Settings struct {
		NumNodes          int64 `json:"numNodes"`
		MaxNumberOfInodes int64 `json:"maxNumberOfInodes"`
	} `json:"settings"`
}

type filesetsResponse struct {
	Filesets []struct {
		FilesetName    string `json:"filesetName"`
		FilesystemName string `json:"filesystemName"`
	} `json:"filesets"`
}

func (c *Collector) collectManagement(ctx context.Context, inst instance, username, password string) ([]metrics.Metric, error) {
	filesystems, err := c.filesystemNames(ctx, inst, username, password, c.management.Filesystems)
	if err != nil {
		return []metrics.Metric{{Name: "gpfs_api_management_scrape_up", Labels: map[string]string{"cluster": inst.name}, Value: 0}}, err
	}
	out := []metrics.Metric{{Name: "gpfs_api_management_scrape_up", Labels: map[string]string{"cluster": inst.name}, Value: 1}}
	for _, fs := range filesystems {
		var detail filesystemsResponse
		if err := c.fetchAPI(ctx, inst, username, password, "/filesystems/"+url.PathEscape(fs), &detail); err != nil {
			out = append(out, metrics.Metric{Name: "gpfs_api_filesystem_scrape_up", Labels: map[string]string{"cluster": inst.name, "filesystem": fs}, Value: 0})
			continue
		}
		for _, entry := range detail.Filesystems {
			labels := map[string]string{"cluster": inst.name, "filesystem": entry.Name}
			infoLabels := mergeLabels(labels, map[string]string{"version": entry.Version, "type": entry.Type, "mountpoint": entry.Mount.MountPoint})
			out = append(out,
				metrics.Metric{Name: "gpfs_api_filesystem_scrape_up", Labels: labels, Value: 1},
				metrics.Metric{Name: "gpfs_api_filesystem_info", Labels: infoLabels, Value: 1},
				metrics.Metric{Name: "gpfs_api_filesystem_mounted", Labels: mergeLabels(labels, map[string]string{"mountpoint": entry.Mount.MountPoint, "status": entry.Mount.Status}), Value: boolFloat(strings.EqualFold(entry.Mount.Status, "mounted"))},
				metrics.Metric{Name: "gpfs_api_filesystem_readonly", Labels: labels, Value: boolFloat(entry.Mount.ReadOnly)},
				metrics.Metric{Name: "gpfs_api_filesystem_block_size_bytes", Labels: labels, Value: float64(entry.Block.BlockSize)},
				metrics.Metric{Name: "gpfs_api_filesystem_nodes_configured", Labels: labels, Value: float64(entry.Settings.NumNodes)},
				metrics.Metric{Name: "gpfs_api_filesystem_inodes_max", Labels: labels, Value: float64(entry.Settings.MaxNumberOfInodes)},
				metrics.Metric{Name: "gpfs_api_filesystem_disks", Labels: labels, Value: float64(countSemicolonList(entry.Block.Disks))},
				metrics.Metric{Name: "gpfs_api_filesystem_pools", Labels: labels, Value: float64(countSemicolonList(entry.Block.Pools))},
				metrics.Metric{Name: "gpfs_api_filesystem_mounted_nodes", Labels: mergeLabels(labels, map[string]string{"mode": "readwrite"}), Value: float64(len(entry.Mount.NodesMountedReadWrite))},
				metrics.Metric{Name: "gpfs_api_filesystem_mounted_nodes", Labels: mergeLabels(labels, map[string]string{"mode": "readonly"}), Value: float64(len(entry.Mount.NodesMountedReadOnly))},
				metrics.Metric{Name: "gpfs_api_filesystem_mounted_nodes", Labels: mergeLabels(labels, map[string]string{"mode": "internal"}), Value: float64(len(entry.Mount.NodesMountedInternally))},
				metrics.Metric{Name: "gpfs_api_filesystem_filesetdf_enabled", Labels: labels, Value: boolFloat(entry.Quota.FilesetDFEnabled)},
				metrics.Metric{Name: "gpfs_api_filesystem_perfileset_quotas", Labels: labels, Value: boolFloat(entry.Quota.PerFilesetQuotas)},
			)
			for _, typ := range []string{"user", "group", "fileset"} {
				out = append(out,
					metrics.Metric{Name: "gpfs_api_filesystem_quota_accounting_enabled", Labels: mergeLabels(labels, map[string]string{"type": typ}), Value: boolFloat(hasSemicolonValue(entry.Quota.QuotasAccountingEnabled, typ))},
					metrics.Metric{Name: "gpfs_api_filesystem_quota_enforced", Labels: mergeLabels(labels, map[string]string{"type": typ}), Value: boolFloat(hasSemicolonValue(entry.Quota.QuotasEnforced, typ))},
				)
			}
		}
		if c.management.CollectFilesets {
			var filesets filesetsResponse
			if err := c.fetchAPI(ctx, inst, username, password, "/filesystems/"+url.PathEscape(fs)+"/filesets", &filesets); err == nil {
				out = append(out, metrics.Metric{Name: "gpfs_api_filesets", Labels: map[string]string{"cluster": inst.name, "filesystem": fs}, Value: float64(len(filesets.Filesets))})
				for _, fileset := range filesets.Filesets {
					out = append(out, metrics.Metric{Name: "gpfs_api_fileset_info", Labels: map[string]string{"cluster": inst.name, "filesystem": fileset.FilesystemName, "fileset": fileset.FilesetName}, Value: 1})
				}
			}
		}
	}
	return out, nil
}

type quotasResponse struct {
	Quotas []quotaEntry   `json:"quotas"`
	Paging map[string]any `json:"paging"`
}

type quotaEntry struct {
	BlockInDoubt   float64 `json:"blockInDoubt"`
	BlockLimit     float64 `json:"blockLimit"`
	BlockQuota     float64 `json:"blockQuota"`
	BlockUsage     float64 `json:"blockUsage"`
	FilesInDoubt   float64 `json:"filesInDoubt"`
	FilesLimit     float64 `json:"filesLimit"`
	FilesQuota     float64 `json:"filesQuota"`
	FilesUsage     float64 `json:"filesUsage"`
	FilesetName    string  `json:"filesetName"`
	FilesystemName string  `json:"filesystemName"`
	IsDefaultQuota bool    `json:"isDefaultQuota"`
	ObjectID       int64   `json:"objectId"`
	ObjectName     string  `json:"objectName"`
	QuotaID        int64   `json:"quotaId"`
	QuotaType      string  `json:"quotaType"`
}

func (c *Collector) collectQuota(ctx context.Context, inst instance, username, password string) ([]metrics.Metric, error) {
	filesystems, err := c.filesystemNames(ctx, inst, username, password, c.quota.Filesystems)
	if err != nil {
		return []metrics.Metric{{Name: "gpfs_api_quota_scrape_up", Labels: map[string]string{"cluster": inst.name}, Value: 0}}, err
	}
	includeTypes := stringSet(c.quota.IncludeTypes)
	var out []metrics.Metric
	totalEntries := 0
	for _, fs := range filesystems {
		filesets := c.quota.Filesets
		if len(filesets) == 0 {
			filesets = []string{""}
		}
		for _, fileset := range filesets {
			path := "/filesystems/" + url.PathEscape(fs) + "/quotas"
			if fileset != "" {
				path = "/filesystems/" + url.PathEscape(fs) + "/filesets/" + url.PathEscape(fileset) + "/quotas"
			}
			labels := map[string]string{"cluster": inst.name, "filesystem": fs, "fileset": fileset}
			var parsed quotasResponse
			if err := c.fetchAPI(ctx, inst, username, password, path, &parsed); err != nil {
				out = append(out, metrics.Metric{Name: "gpfs_api_quota_scrape_up", Labels: labels, Value: 0})
				continue
			}
			out = append(out, metrics.Metric{Name: "gpfs_api_quota_scrape_up", Labels: labels, Value: 1})
			countByType := map[string]int{}
			for _, q := range parsed.Quotas {
				typ := strings.ToUpper(q.QuotaType)
				if len(includeTypes) > 0 && !includeTypes[typ] {
					continue
				}
				if totalEntries >= c.quota.MaxEntries {
					break
				}
				if !c.quota.EmitZeroUsage && q.BlockUsage == 0 && q.FilesUsage == 0 {
					continue
				}
				countByType[typ]++
				totalEntries++
				qLabels := map[string]string{
					"cluster": inst.name, "filesystem": q.FilesystemName, "fileset": q.FilesetName,
					"quota_type": typ, "object": q.ObjectName,
				}
				if qLabels["filesystem"] == "" {
					qLabels["filesystem"] = fs
				}
				if qLabels["fileset"] == "" {
					qLabels["fileset"] = fileset
				}
				blockUnit := c.quota.BlockUnitBytes
				out = append(out,
					metrics.Metric{Name: "gpfs_api_quota_info", Labels: mergeLabels(qLabels, map[string]string{"object_id": fmt.Sprint(q.ObjectID), "quota_id": fmt.Sprint(q.QuotaID), "is_default": fmt.Sprint(q.IsDefaultQuota)}), Value: 1},
					metrics.Metric{Name: "gpfs_api_quota_block_usage_bytes", Labels: qLabels, Value: q.BlockUsage * blockUnit},
					metrics.Metric{Name: "gpfs_api_quota_block_in_doubt_bytes", Labels: qLabels, Value: q.BlockInDoubt * blockUnit},
					metrics.Metric{Name: "gpfs_api_quota_files_usage", Labels: qLabels, Value: q.FilesUsage},
					metrics.Metric{Name: "gpfs_api_quota_files_in_doubt", Labels: qLabels, Value: q.FilesInDoubt},
				)
				if c.quota.EmitZeroLimits || q.BlockQuota != 0 || q.BlockLimit != 0 || q.FilesQuota != 0 || q.FilesLimit != 0 {
					out = append(out,
						metrics.Metric{Name: "gpfs_api_quota_block_quota_bytes", Labels: qLabels, Value: q.BlockQuota * blockUnit},
						metrics.Metric{Name: "gpfs_api_quota_block_limit_bytes", Labels: qLabels, Value: q.BlockLimit * blockUnit},
						metrics.Metric{Name: "gpfs_api_quota_files_quota", Labels: qLabels, Value: q.FilesQuota},
						metrics.Metric{Name: "gpfs_api_quota_files_limit", Labels: qLabels, Value: q.FilesLimit},
					)
				}
			}
			for typ, count := range countByType {
				out = append(out, metrics.Metric{Name: "gpfs_api_quota_entries", Labels: mergeLabels(labels, map[string]string{"quota_type": typ}), Value: float64(count)})
			}
			if totalEntries >= c.quota.MaxEntries {
				out = append(out, metrics.Metric{Name: "gpfs_api_quota_entries_limited", Labels: map[string]string{"cluster": inst.name}, Value: 1})
				return out, nil
			}
		}
	}
	out = append(out, metrics.Metric{Name: "gpfs_api_quota_entries_total", Labels: map[string]string{"cluster": inst.name}, Value: float64(totalEntries)})
	return out, nil
}

type recoveryGroupsResponse struct {
	RecoveryGroups []recoveryGroupEntry `json:"recoveryGroups"`
}

type recoveryGroupEntry struct {
	Name                  string   `json:"name"`
	DeclusteredArrayCount float64  `json:"declusteredArrayCount"`
	VDiskCount            float64  `json:"vDiskCount"`
	PDiskCount            float64  `json:"pDiskCount"`
	Capacity              float64  `json:"capacity"`
	FreeSpace             float64  `json:"freeSpace"`
	UsedSpace             float64  `json:"usedSpace"`
	Nodes                 []string `json:"nodes"`
	Type                  string   `json:"type"`
	IsMmvdiskControlled   bool     `json:"isMmvdiskControlled"`
	ClassName             string   `json:"className"`
}

func (c *Collector) collectRecovery(ctx context.Context, inst instance, username, password string) ([]metrics.Metric, error) {
	var list recoveryGroupsResponse
	if err := c.fetchAPI(ctx, inst, username, password, "/gnr/recoverygroups", &list); err != nil {
		return []metrics.Metric{{Name: "gpfs_api_recovery_groups_scrape_up", Labels: map[string]string{"cluster": inst.name}, Value: 0}}, err
	}
	out := []metrics.Metric{
		{Name: "gpfs_api_recovery_groups_scrape_up", Labels: map[string]string{"cluster": inst.name}, Value: 1},
		{Name: "gpfs_api_recovery_groups", Labels: map[string]string{"cluster": inst.name}, Value: float64(len(list.RecoveryGroups))},
	}
	for i, item := range list.RecoveryGroups {
		if i >= c.recovery.MaxGroups {
			out = append(out, metrics.Metric{Name: "gpfs_api_recovery_groups_limited", Labels: map[string]string{"cluster": inst.name}, Value: 1})
			break
		}
		name := item.Name
		var detail recoveryGroupsResponse
		if err := c.fetchAPI(ctx, inst, username, password, "/gnr/recoverygroups/"+url.PathEscape(name), &detail); err != nil || len(detail.RecoveryGroups) == 0 {
			continue
		}
		rg := detail.RecoveryGroups[0]
		labels := map[string]string{"cluster": inst.name, "recovery_group": rg.Name}
		out = append(out,
			metrics.Metric{Name: "gpfs_api_recovery_group_info", Labels: mergeLabels(labels, map[string]string{"type": rg.Type, "class": rg.ClassName, "mmvdisk_controlled": fmt.Sprint(rg.IsMmvdiskControlled)}), Value: 1},
			metrics.Metric{Name: "gpfs_api_recovery_group_capacity_bytes", Labels: labels, Value: rg.Capacity},
			metrics.Metric{Name: "gpfs_api_recovery_group_used_bytes", Labels: labels, Value: rg.UsedSpace},
			metrics.Metric{Name: "gpfs_api_recovery_group_free_bytes", Labels: labels, Value: rg.FreeSpace},
			metrics.Metric{Name: "gpfs_api_recovery_group_usage_ratio", Labels: labels, Value: safeDiv(rg.UsedSpace, rg.Capacity)},
			metrics.Metric{Name: "gpfs_api_recovery_group_pdisks", Labels: labels, Value: rg.PDiskCount},
			metrics.Metric{Name: "gpfs_api_recovery_group_vdisks", Labels: labels, Value: rg.VDiskCount},
			metrics.Metric{Name: "gpfs_api_recovery_group_declustered_arrays", Labels: labels, Value: rg.DeclusteredArrayCount},
			metrics.Metric{Name: "gpfs_api_recovery_group_nodes", Labels: labels, Value: float64(len(rg.Nodes))},
		)
	}
	return out, nil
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

func (c *Collector) filesystemNames(ctx context.Context, inst instance, username, password string, configured []string) ([]string, error) {
	if len(configured) > 0 {
		return configured, nil
	}
	var parsed filesystemsResponse
	if err := c.fetchAPI(ctx, inst, username, password, "/filesystems", &parsed); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(parsed.Filesystems))
	for _, fs := range parsed.Filesystems {
		if fs.Name != "" {
			out = append(out, fs.Name)
		}
	}
	return out, nil
}

func apiRoot(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	idx := strings.Index(u.Path, "/scalemgmt/v2")
	if idx >= 0 {
		u.Path = u.Path[:idx] + "/scalemgmt/v2"
		u.RawQuery = ""
		u.Fragment = ""
		return strings.TrimRight(u.String(), "/"), nil
	}
	u.RawQuery = ""
	u.Fragment = ""
	return strings.TrimRight(u.String(), "/"), nil
}

func mergeLabels(base, extra map[string]string) map[string]string {
	out := make(map[string]string, len(base)+len(extra))
	for key, value := range base {
		out[key] = value
	}
	for key, value := range extra {
		out[key] = value
	}
	return out
}

func boolFloat(v bool) float64 {
	if v {
		return 1
	}
	return 0
}

func countSemicolonList(raw string) int {
	if strings.TrimSpace(raw) == "" {
		return 0
	}
	count := 0
	for _, part := range strings.Split(raw, ";") {
		if strings.TrimSpace(part) != "" {
			count++
		}
	}
	return count
}

func hasSemicolonValue(raw, value string) bool {
	value = strings.ToLower(strings.TrimSpace(value))
	for _, part := range strings.Split(raw, ";") {
		if strings.ToLower(strings.TrimSpace(part)) == value {
			return true
		}
	}
	return false
}

func stringSet(values []string) map[string]bool {
	out := map[string]bool{}
	for _, value := range values {
		value = strings.ToUpper(strings.TrimSpace(value))
		if value != "" {
			out[value] = true
		}
	}
	return out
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

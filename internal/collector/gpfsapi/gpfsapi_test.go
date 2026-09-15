package gpfsapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

func TestMetricsForPerformanceData(t *testing.T) {
	c := New(config.GPFSAPIConfig{LatencyScale: 1})
	values := []*float64{ptr(60), ptr(30), ptr(6000), ptr(3000), ptr(6), ptr(9), ptr(30), ptr(15), ptr(3000), ptr(1500), ptr(3), ptr(6)}
	got := c.metricsForPerformanceData(instance{
		name:             "test",
		bucketSize:       30,
		nodeKeySeparator: "|",
		nodeKeyIndex:     0,
	}, performanceData{
		Legend: []legendEntry{
			{Caption: "gpfs_nsdds_read_ops", Keys: []string{"node-a|nsd1"}},
			{Caption: "gpfs_nsdds_write_ops", Keys: []string{"node-a|nsd1"}},
			{Caption: "gpfs_nsdds_bytes_read", Keys: []string{"node-a|nsd1"}},
			{Caption: "gpfs_nsdds_bytes_written", Keys: []string{"node-a|nsd1"}},
			{Caption: "gpfs_nsdds_tot_queue_wait_rd", Keys: []string{"node-a|nsd1"}},
			{Caption: "gpfs_nsdds_tot_queue_wait_wr", Keys: []string{"node-a|nsd1"}},
			{Caption: "gpfs_nsdds_read_ops", Keys: []string{"node-b|nsd2"}},
			{Caption: "gpfs_nsdds_write_ops", Keys: []string{"node-b|nsd2"}},
			{Caption: "gpfs_nsdds_bytes_read", Keys: []string{"node-b|nsd2"}},
			{Caption: "gpfs_nsdds_bytes_written", Keys: []string{"node-b|nsd2"}},
			{Caption: "gpfs_nsdds_tot_queue_wait_rd", Keys: []string{"node-b|nsd2"}},
			{Caption: "gpfs_nsdds_tot_queue_wait_wr", Keys: []string{"node-b|nsd2"}},
		},
		Rows: []rowEntry{{Tstamp: 1234, Values: values}},
	})
	assertMetric(t, got, "gpfs_api_cluster_read_iops", map[string]string{"cluster": "test"}, 3)
	assertMetric(t, got, "gpfs_api_cluster_write_iops", map[string]string{"cluster": "test"}, 1.5)
	assertMetric(t, got, "gpfs_api_cluster_overall_bps", map[string]string{"cluster": "test"}, 450)
	assertMetric(t, got, "gpfs_api_cluster_read_latency_seconds", map[string]string{"cluster": "test"}, 0.1)
	assertMetric(t, got, "gpfs_api_node_read_iops", map[string]string{"cluster": "test", "node": "node-a"}, 2)
	assertMetric(t, got, "gpfs_api_node_write_latency_seconds", map[string]string{"cluster": "test", "node": "node-b"}, 0.4)
}

func TestCollectGPFSAPIMissingCredentials(t *testing.T) {
	_ = os.Unsetenv("GPFS_API_USER")
	_ = os.Unsetenv("GPFS_API_PASSWORD")
	c := New(config.GPFSAPIConfig{
		Instances: []config.GPFSAPIInstanceConfig{{Name: "test", BaseURL: "http://127.0.0.1"}},
	})
	got, err := c.Collect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	assertMetric(t, got, "gpfs_api_scrape_up", map[string]string{"cluster": "test"}, 0)
}

func TestAPIEndpointPagingPath(t *testing.T) {
	got, err := apiEndpoint("https://127.0.0.1:443/scalemgmt/v2/perfmon/data", "/scalemgmt/v2/filesystems/gpfs/filesets/home/quotas?lastId=17926&fields=:all:")
	if err != nil {
		t.Fatal(err)
	}
	want := "https://127.0.0.1:443/scalemgmt/v2/filesystems/gpfs/filesets/home/quotas?lastId=17926&fields=:all:"
	if got != want {
		t.Fatalf("endpoint=%q want %q", got, want)
	}
}

func TestCollectQuotaScopes(t *testing.T) {
	tests := []struct {
		name        string
		filesets    []string
		wantPath    string
		wantScope   string
		wantFileset string
		quotaType   string
		object      string
	}{
		{
			name:        "filesystem-level",
			wantPath:    "/filesystems/gpfs/quotas",
			wantScope:   "filesystem",
			wantFileset: "",
			quotaType:   "FILESET",
			object:      "home",
		},
		{
			name:        "fileset-level",
			filesets:    []string{"home"},
			wantPath:    "/filesystems/gpfs/filesets/home/quotas",
			wantScope:   "fileset",
			wantFileset: "home",
			quotaType:   "USR",
			object:      "1000",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var paths []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				paths = append(paths, r.URL.Path)
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"quotas":[{"blockUsage":2,"filesUsage":3,"filesystemName":"gpfs","objectName":"` + tt.object + `","quotaType":"` + tt.quotaType + `"}]}`))
			}))
			defer server.Close()

			c := NewQuota(config.GPFSAPIConfig{
				Instances: []config.GPFSAPIInstanceConfig{{
					Name:     "test",
					BaseURL:  server.URL,
					Username: "user",
					Password: "pass",
				}},
				Quota: config.GPFSAPIQuotaConfig{
					Filesystems:    []string{"gpfs"},
					Filesets:       tt.filesets,
					IncludeTypes:   []string{"USR", "FILESET"},
					EmitZeroUsage:  true,
					BlockUnitBytes: 1,
				},
			})
			got, err := c.Collect(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if len(paths) != 1 || paths[0] != tt.wantPath {
				t.Fatalf("requested paths=%v want [%s]", paths, tt.wantPath)
			}

			scopeLabels := map[string]string{
				"cluster":     "test",
				"filesystem":  "gpfs",
				"fileset":     tt.wantFileset,
				"quota_scope": tt.wantScope,
			}
			assertMetric(t, got, "gpfs_api_quota_scrape_up", scopeLabels, 1)
			assertMetric(t, got, "gpfs_api_quota_pages", scopeLabels, 1)

			labels := map[string]string{
				"cluster":     "test",
				"filesystem":  "gpfs",
				"fileset":     tt.wantFileset,
				"quota_scope": tt.wantScope,
				"quota_type":  tt.quotaType,
				"object":      tt.object,
				"object_name": tt.object,
			}
			assertMetric(t, got, "gpfs_api_quota_block_usage_bytes", labels, 2)
			assertMetric(t, got, "gpfs_api_quota_files_usage", labels, 3)
			assertMetric(t, got, "gpfs_api_quota_entries", map[string]string{
				"cluster": "test", "filesystem": "gpfs", "fileset": tt.wantFileset,
				"quota_scope": tt.wantScope, "quota_type": tt.quotaType,
			}, 1)
		})
	}
}

func TestStoragePoolMetrics(t *testing.T) {
	got := storagePoolMetrics("test", "gpfs", storagePoolEntry{
		StoragePoolName: "system",
		TotalDataKB:     1024,
		FreeDataKB:      256,
		TotalMetaKB:     2048,
		FreeMetaKB:      1024,
	})
	labels := map[string]string{"cluster": "test", "filesystem": "gpfs", "pool": "system"}
	assertMetric(t, got, "gpfs_api_storage_pool_data_total_bytes", labels, 1048576)
	assertMetric(t, got, "gpfs_api_storage_pool_data_used_bytes", labels, 786432)
	assertMetric(t, got, "gpfs_api_storage_pool_data_usage_ratio", labels, 0.75)
	assertMetric(t, got, "gpfs_api_storage_pool_metadata_usage_ratio", labels, 0.5)
}

func TestParseGetentName(t *testing.T) {
	if got := parseGetentName("alice:x:1000:1000::/home/alice:/bin/bash\n"); got != "alice" {
		t.Fatalf("name=%q", got)
	}
	if got := parseGetentName("research:x:2000:\n"); got != "research" {
		t.Fatalf("group=%q", got)
	}
}

func ptr(v float64) *float64 {
	return &v
}

func assertMetric(t *testing.T, got []metrics.Metric, name string, labels map[string]string, value float64) {
	t.Helper()
	for _, m := range got {
		if m.Name != name {
			continue
		}
		if !sameLabels(m.Labels, labels) {
			continue
		}
		if m.Value != value {
			t.Fatalf("%s labels=%v value=%v want=%v", name, labels, m.Value, value)
		}
		return
	}
	t.Fatalf("missing metric %s labels=%v in %#v", name, labels, got)
}

func sameLabels(got, want map[string]string) bool {
	if len(got) != len(want) {
		return false
	}
	for key, value := range want {
		if got[key] != value {
			return false
		}
	}
	return true
}

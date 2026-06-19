package ib

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

func TestCounterDirUsesConfiguredTemplate(t *testing.T) {
	root := t.TempDir()
	custom := filepath.Join(root, "mlx5_0", "1", "custom_counters")
	if err := os.MkdirAll(custom, 0o755); err != nil {
		t.Fatal(err)
	}

	c := &Collector{
		counterPathTemplates: []string{
			"{base}/{hca}/ports/{port}/missing",
			"{base}/{hca}/{port}/custom_counters",
		},
	}

	got := c.counterDir(root, "mlx5_0", "1")
	if got != custom {
		t.Fatalf("counterDir() = %q, want %q", got, custom)
	}
}

func TestCounterDirFallsBackToFirstTemplate(t *testing.T) {
	c := &Collector{
		counterPathTemplates: []string{"{base}/{hca}/ports/{port}/counters"},
	}

	got := c.counterDir("/sys/class/infiniband", "mlx5_0", "1")
	want := "/sys/class/infiniband/mlx5_0/ports/1/counters"
	if got != want {
		t.Fatalf("counterDir() = %q, want %q", got, want)
	}
}

func TestCollectSysfsTrafficCounters(t *testing.T) {
	root := t.TempDir()
	counterDir := filepath.Join(root, "mlx5_0", "ports", "1", "counters")
	netDir := filepath.Join(root, "mlx5_0", "device", "net", "ib0")
	if err := os.MkdirAll(counterDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(netDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(root, "mlx5_0", "ports", "1", "state"), "4: ACTIVE\n")
	writeFile(t, filepath.Join(root, "mlx5_0", "ports", "1", "phys_state"), "5: LinkUp\n")
	writeFile(t, filepath.Join(root, "mlx5_0", "ports", "1", "rate"), "100 Gb/sec\n")
	writeFile(t, filepath.Join(counterDir, "port_rcv_data"), "10\n")
	writeFile(t, filepath.Join(counterDir, "port_xmit_data"), "20\n")

	c := New(config.IBConfig{Prefer: "sysfs", SysfsBasePath: root})
	ms, err := c.Collect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	assertMetricValue(t, ms, "ib_port_rcv_bytes_total", 40)
	assertMetricValue(t, ms, "ib_port_xmit_bytes_total", 80)
	assertMetricAbsent(t, ms, "ib_port_rcv_bytes_per_second")

	c.prevAt = c.prevAt.Add(-2 * time.Second)
	writeFile(t, filepath.Join(counterDir, "port_rcv_data"), "15\n")
	writeFile(t, filepath.Join(counterDir, "port_xmit_data"), "30\n")
	ms, err = c.Collect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	assertMetricValue(t, ms, "ib_port_rcv_bytes_total", 60)
	assertMetricValue(t, ms, "ib_port_xmit_bytes_total", 120)
	assertMetricApprox(t, ms, "ib_port_rcv_bytes_per_second", 10, 0.1)
	assertMetricApprox(t, ms, "ib_port_xmit_bytes_per_second", 20, 0.1)
}

func TestCollectSysfsFollowsHcaSymlink(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "devices", "mlx5_0")
	class := filepath.Join(root, "class")
	counterDir := filepath.Join(target, "ports", "1", "counters")
	netDir := filepath.Join(target, "device", "net", "ib0")
	if err := os.MkdirAll(counterDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(netDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(class, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(class, "mlx5_0")); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(target, "ports", "1", "state"), "4: ACTIVE\n")
	writeFile(t, filepath.Join(target, "ports", "1", "phys_state"), "5: LinkUp\n")
	writeFile(t, filepath.Join(target, "ports", "1", "rate"), "100 Gb/sec\n")
	writeFile(t, filepath.Join(counterDir, "port_rcv_data"), "10\n")
	writeFile(t, filepath.Join(counterDir, "port_xmit_data"), "20\n")

	c := New(config.IBConfig{Prefer: "sysfs", SysfsBasePath: class})
	ms, err := c.Collect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	assertMetricValue(t, ms, "ib_port_up", 1)
	assertMetricValue(t, ms, "ib_port_rcv_bytes_total", 40)
}

func writeFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

func assertMetricValue(t *testing.T, ms []metrics.Metric, name string, want float64) {
	t.Helper()
	for _, m := range ms {
		if m.Name == name {
			if m.Value != want {
				t.Fatalf("%s=%v, want %v", name, m.Value, want)
			}
			return
		}
	}
	t.Fatalf("%s not found in %#v", name, ms)
}

func assertMetricApprox(t *testing.T, ms []metrics.Metric, name string, want, tolerance float64) {
	t.Helper()
	for _, m := range ms {
		if m.Name == name {
			if math.Abs(m.Value-want) > tolerance {
				t.Fatalf("%s=%v, want %v +/- %v", name, m.Value, want, tolerance)
			}
			return
		}
	}
	t.Fatalf("%s not found in %#v", name, ms)
}

func assertMetricAbsent(t *testing.T, ms []metrics.Metric, name string) {
	t.Helper()
	for _, m := range ms {
		if m.Name == name {
			t.Fatalf("%s unexpectedly present: %#v", name, m)
		}
	}
}

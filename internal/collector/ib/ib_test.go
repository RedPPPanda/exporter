package ib

import (
	"os"
	"path/filepath"
	"testing"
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

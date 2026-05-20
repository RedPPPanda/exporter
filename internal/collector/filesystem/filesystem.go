package filesystem

import (
	"bufio"
	"context"
	"os"
	"strings"
	"syscall"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	excludeFSTypes         []string
	excludeMountpoints     []string
	expectedMountpoints    []string
	healthCheckMountpoints []string
	checkAllMountsHealth   bool
}

func New(cfg config.FilesystemConfig) *Collector {
	return &Collector{
		excludeFSTypes:         cfg.ExcludeFSTypes,
		excludeMountpoints:     cfg.ExcludeMountpoints,
		expectedMountpoints:    cfg.ExpectedMountpoints,
		healthCheckMountpoints: cfg.HealthCheckMountpoints,
		checkAllMountsHealth:   cfg.CheckAllMountsHealth,
	}
}

func (c *Collector) Name() string { return "filesystem" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	mounts, err := readMounts()
	if err != nil {
		return nil, err
	}
	fsRes := collector.CompileRegexps(c.excludeFSTypes)
	mpRes := collector.CompileRegexps(c.excludeMountpoints)
	healthSet := c.healthSet()
	var out []metrics.Metric
	seen := map[string]bool{}
	for _, m := range mounts {
		if collector.MatchesAny(m.fstype, fsRes) || collector.MatchesAny(m.mountpoint, mpRes) {
			continue
		}
		seen[m.mountpoint] = true
		checkHealth := c.checkAllMountsHealth || healthSet[m.mountpoint]
		st, err := statfsWithContext(ctx, m.mountpoint)
		if err != nil {
			out = append(out, metrics.Metric{Name: "node_filesystem_mount_present", Labels: map[string]string{"mountpoint": m.mountpoint}, Value: 1})
			if checkHealth {
				out = append(out, metrics.Metric{Name: "node_filesystem_mount_healthy", Labels: map[string]string{"mountpoint": m.mountpoint}, Value: 0})
			}
			continue
		}
		labels := map[string]string{"device": m.device, "mountpoint": m.mountpoint, "fstype": m.fstype}
		size := st.Blocks * uint64(st.Bsize)
		free := st.Bfree * uint64(st.Bsize)
		avail := st.Bavail * uint64(st.Bsize)
		files := st.Files
		filesFree := st.Ffree
		readonly := 0.0
		if strings.Contains(m.options, "ro") {
			readonly = 1
		}
		out = append(out,
			metrics.Metric{Name: "node_filesystem_mount_present", Labels: map[string]string{"mountpoint": m.mountpoint}, Value: 1},
			metrics.Metric{Name: "node_filesystem_size_bytes", Labels: labels, Value: float64(size)},
			metrics.Metric{Name: "node_filesystem_free_bytes", Labels: labels, Value: float64(free)},
			metrics.Metric{Name: "node_filesystem_avail_bytes", Labels: labels, Value: float64(avail)},
			metrics.Metric{Name: "node_filesystem_usage_ratio", Labels: labels, Value: fsRatio(size-avail, size)},
			metrics.Metric{Name: "node_filesystem_files_total", Labels: labels, Value: float64(files)},
			metrics.Metric{Name: "node_filesystem_files_free", Labels: labels, Value: float64(filesFree)},
			metrics.Metric{Name: "node_filesystem_readonly", Labels: labels, Value: readonly},
		)
		if checkHealth {
			out = append(out, metrics.Metric{Name: "node_filesystem_mount_healthy", Labels: map[string]string{"mountpoint": m.mountpoint}, Value: 1})
		}
	}
	for _, mountpoint := range c.expectedMountpoints {
		if seen[mountpoint] {
			continue
		}
		out = append(out,
			metrics.Metric{Name: "node_filesystem_mount_present", Labels: map[string]string{"mountpoint": mountpoint}, Value: 0},
			metrics.Metric{Name: "node_filesystem_mount_healthy", Labels: map[string]string{"mountpoint": mountpoint}, Value: 0},
		)
	}
	return out, nil
}

func (c *Collector) healthSet() map[string]bool {
	out := map[string]bool{}
	for _, mountpoint := range c.expectedMountpoints {
		out[mountpoint] = true
	}
	for _, mountpoint := range c.healthCheckMountpoints {
		out[mountpoint] = true
	}
	return out
}

func statfsWithContext(ctx context.Context, mountpoint string) (syscall.Statfs_t, error) {
	type result struct {
		stat syscall.Statfs_t
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		var st syscall.Statfs_t
		err := syscall.Statfs(mountpoint, &st)
		ch <- result{stat: st, err: err}
	}()
	select {
	case <-ctx.Done():
		return syscall.Statfs_t{}, ctx.Err()
	case res := <-ch:
		return res.stat, res.err
	}
}

type mount struct {
	device, mountpoint, fstype, options string
}

func readMounts() ([]mount, error) {
	f, err := os.Open("/proc/self/mounts")
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []mount
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) >= 4 {
			out = append(out, mount{device: unescape(fields[0]), mountpoint: unescape(fields[1]), fstype: fields[2], options: fields[3]})
		}
	}
	return out, scanner.Err()
}

func unescape(v string) string {
	v = strings.ReplaceAll(v, `\040`, " ")
	v = strings.ReplaceAll(v, `\011`, "\t")
	return v
}

func fsRatio(used, total uint64) float64 {
	if total == 0 {
		return 0
	}
	return float64(used) / float64(total)
}

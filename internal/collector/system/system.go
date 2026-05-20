package system

import (
	"bufio"
	"context"
	"os"
	"strconv"
	"strings"
	"time"

	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	prevCPU cpuStat
	haveCPU bool
}

type cpuStat struct {
	user, nice, system, idle, iowait, irq, softirq, steal uint64
}

func New(_ config.SystemConfig) *Collector {
	return &Collector{}
}

func (c *Collector) Name() string { return "system" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	var out []metrics.Metric

	cur, err := readCPU()
	if err == nil {
		if !c.haveCPU {
			select {
			case <-ctx.Done():
			case <-time.After(100 * time.Millisecond):
				c.prevCPU, c.haveCPU = cur, true
				if next, err := readCPU(); err == nil {
					cur = next
				}
			}
		}
		total := cur.total()
		idle := cur.idle + cur.iowait
		if c.haveCPU {
			prevTotal := c.prevCPU.total()
			prevIdle := c.prevCPU.idle + c.prevCPU.iowait
			dt := float64(total - prevTotal)
			if dt > 0 {
				out = append(out,
					metrics.Metric{Name: "node_cpu_usage_ratio", Value: 1 - float64(idle-prevIdle)/dt},
					metrics.Metric{Name: "node_cpu_iowait_ratio", Value: float64(cur.iowait-c.prevCPU.iowait) / dt},
				)
			}
		}
		c.prevCPU, c.haveCPU = cur, true
		out = append(out, cpuSecondsMetrics(cur)...)
	}

	if mem, err := readMeminfo(); err == nil {
		total := mem["MemTotal"] * 1024
		available := mem["MemAvailable"] * 1024
		swapTotal := mem["SwapTotal"] * 1024
		swapFree := mem["SwapFree"] * 1024
		out = append(out,
			metrics.Metric{Name: "node_memory_total_bytes", Value: float64(total)},
			metrics.Metric{Name: "node_memory_free_bytes", Value: float64(mem["MemFree"] * 1024)},
			metrics.Metric{Name: "node_memory_available_bytes", Value: float64(available)},
			metrics.Metric{Name: "node_memory_buffers_bytes", Value: float64(mem["Buffers"] * 1024)},
			metrics.Metric{Name: "node_memory_cached_bytes", Value: float64(mem["Cached"] * 1024)},
			metrics.Metric{Name: "node_memory_used_bytes", Value: float64(total - available)},
			metrics.Metric{Name: "node_memory_usage_ratio", Value: ratio(total-available, total)},
			metrics.Metric{Name: "node_swap_total_bytes", Value: float64(swapTotal)},
			metrics.Metric{Name: "node_swap_used_bytes", Value: float64(swapTotal - swapFree)},
		)
	}

	if load, err := os.ReadFile("/proc/loadavg"); err == nil {
		fields := strings.Fields(string(load))
		if len(fields) >= 3 {
			out = appendFloat(out, "node_load1", fields[0], nil)
			out = appendFloat(out, "node_load5", fields[1], nil)
			out = appendFloat(out, "node_load15", fields[2], nil)
		}
	}
	if uptime, err := os.ReadFile("/proc/uptime"); err == nil {
		fields := strings.Fields(string(uptime))
		if len(fields) > 0 {
			out = appendFloat(out, "node_uptime_seconds", fields[0], nil)
		}
	}
	totalProc, zombies := processCounts()
	out = append(out,
		metrics.Metric{Name: "node_processes_total", Value: float64(totalProc)},
		metrics.Metric{Name: "node_processes_zombie", Value: float64(zombies)},
	)
	return out, nil
}

func readCPU() (cpuStat, error) {
	f, err := os.Open("/proc/stat")
	if err != nil {
		return cpuStat{}, err
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) < 9 || fields[0] != "cpu" {
			continue
		}
		values := make([]uint64, 8)
		for i := range values {
			values[i], _ = strconv.ParseUint(fields[i+1], 10, 64)
		}
		return cpuStat{values[0], values[1], values[2], values[3], values[4], values[5], values[6], values[7]}, nil
	}
	return cpuStat{}, scanner.Err()
}

func cpuSecondsMetrics(c cpuStat) []metrics.Metric {
	modes := map[string]uint64{
		"user":    c.user,
		"nice":    c.nice,
		"system":  c.system,
		"idle":    c.idle,
		"iowait":  c.iowait,
		"irq":     c.irq,
		"softirq": c.softirq,
		"steal":   c.steal,
	}
	out := make([]metrics.Metric, 0, len(modes)+1)
	for mode, value := range modes {
		out = append(out, metrics.Metric{Name: "node_cpu_seconds_total", Labels: map[string]string{"mode": mode}, Value: float64(value) / 100.0})
	}
	out = append(out, metrics.Metric{Name: "node_cpu_online_cores", Value: float64(cpuOnlineCores())})
	return out
}

func cpuOnlineCores() int {
	data, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0
	}
	count := 0
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "cpu") && len(line) > 3 && line[3] >= '0' && line[3] <= '9' {
			count++
		}
	}
	return count
}

func (c cpuStat) total() uint64 {
	return c.user + c.nice + c.system + c.idle + c.iowait + c.irq + c.softirq + c.steal
}

func readMeminfo() (map[string]uint64, error) {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return nil, err
	}
	defer f.Close()
	out := map[string]uint64{}
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) >= 2 {
			key := strings.TrimSuffix(fields[0], ":")
			out[key], _ = strconv.ParseUint(fields[1], 10, 64)
		}
	}
	return out, scanner.Err()
}

func processCounts() (int, int) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return 0, 0
	}
	total, zombies := 0, 0
	for _, e := range entries {
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue
		}
		total++
		status, err := os.ReadFile("/proc/" + e.Name() + "/status")
		if err != nil {
			continue
		}
		stateZ := false
		for _, line := range strings.Split(string(status), "\n") {
			if strings.HasPrefix(line, "State:") && strings.Contains(line, "Z") {
				stateZ = true
			}
		}
		if stateZ {
			zombies++
		}
	}
	return total, zombies
}

func appendFloat(out []metrics.Metric, name, raw string, labels map[string]string) []metrics.Metric {
	v, err := strconv.ParseFloat(raw, 64)
	if err == nil {
		out = append(out, metrics.Metric{Name: name, Labels: labels, Value: v})
	}
	return out
}

func ratio(used, total uint64) float64 {
	if total == 0 {
		return 0
	}
	return float64(used) / float64(total)
}

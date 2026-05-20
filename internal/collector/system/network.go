package system

import (
	"bufio"
	"context"
	"os"
	"strconv"
	"strings"
	"time"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type NetworkCollector struct {
	exclude []string
	prev    map[string]netDev
	prevAt  time.Time
}

type netDev struct {
	rxBytes, rxPackets, rxErrs, rxDrop uint64
	txBytes, txPackets, txErrs, txDrop uint64
}

func NewNetwork(cfg config.NetworkConfig) *NetworkCollector {
	return &NetworkCollector{exclude: cfg.ExcludeInterfaces, prev: map[string]netDev{}}
}

func (c *NetworkCollector) Name() string { return "network" }

func (c *NetworkCollector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	devs, err := readNetDev()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	if c.prevAt.IsZero() {
		c.prev, c.prevAt = devs, now
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
			if next, err := readNetDev(); err == nil {
				devs = next
				now = time.Now()
			}
		}
	}
	res := collector.CompileRegexps(c.exclude)
	var out []metrics.Metric
	elapsed := now.Sub(c.prevAt).Seconds()
	for name, dev := range devs {
		if collector.MatchesAny(name, res) {
			continue
		}
		labels := map[string]string{"device": name}
		out = append(out,
			metrics.Metric{Name: "node_network_receive_bytes_total", Labels: labels, Value: float64(dev.rxBytes)},
			metrics.Metric{Name: "node_network_transmit_bytes_total", Labels: labels, Value: float64(dev.txBytes)},
			metrics.Metric{Name: "node_network_receive_errors_total", Labels: labels, Value: float64(dev.rxErrs)},
			metrics.Metric{Name: "node_network_transmit_errors_total", Labels: labels, Value: float64(dev.txErrs)},
			metrics.Metric{Name: "node_network_receive_dropped_total", Labels: labels, Value: float64(dev.rxDrop)},
			metrics.Metric{Name: "node_network_transmit_dropped_total", Labels: labels, Value: float64(dev.txDrop)},
		)
		if prev, ok := c.prev[name]; ok && elapsed > 0 {
			out = append(out,
				metrics.Metric{Name: "node_network_receive_bytes_per_second", Labels: labels, Value: float64(dev.rxBytes-prev.rxBytes) / elapsed},
				metrics.Metric{Name: "node_network_transmit_bytes_per_second", Labels: labels, Value: float64(dev.txBytes-prev.txBytes) / elapsed},
			)
		}
	}
	c.prev, c.prevAt = devs, now
	return out, nil
}

func readNetDev() (map[string]netDev, error) {
	f, err := os.Open("/proc/net/dev")
	if err != nil {
		return nil, err
	}
	defer f.Close()
	out := map[string]netDev{}
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.Contains(line, ":") {
			continue
		}
		parts := strings.SplitN(line, ":", 2)
		name := strings.TrimSpace(parts[0])
		fields := strings.Fields(parts[1])
		if len(fields) < 16 {
			continue
		}
		val := func(i int) uint64 {
			v, _ := strconv.ParseUint(fields[i], 10, 64)
			return v
		}
		out[name] = netDev{rxBytes: val(0), rxPackets: val(1), rxErrs: val(2), rxDrop: val(3), txBytes: val(8), txPackets: val(9), txErrs: val(10), txDrop: val(11)}
	}
	return out, scanner.Err()
}

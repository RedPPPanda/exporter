package ib

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	prefer               string
	sysfsBasePath        string
	counterPathTemplates []string
	prev                 map[string]portSample
	prevAt               time.Time
}

type port struct {
	hca, port, netdev, state, physState, rate string
	up                                        float64
	stateID, physStateID                      float64
	rcvErrors, linkDowned, symbolErrors       float64
	rcvBytes, xmitBytes                       float64
	hasTrafficCounters                        bool
}

type portSample struct {
	rcvBytes  float64
	xmitBytes float64
}

func New(cfg config.IBConfig) *Collector {
	if cfg.Prefer == "" {
		cfg.Prefer = "auto"
	}
	if cfg.SysfsBasePath == "" {
		cfg.SysfsBasePath = "/sys/class/infiniband"
	}
	if len(cfg.CounterPathTemplates) == 0 {
		cfg.CounterPathTemplates = []string{"{base}/{hca}/ports/{port}/counters"}
	}
	return &Collector{
		prefer:               strings.ToLower(cfg.Prefer),
		sysfsBasePath:        cfg.SysfsBasePath,
		counterPathTemplates: cfg.CounterPathTemplates,
		prev:                 map[string]portSample{},
	}
}

func (c *Collector) Name() string { return "ib" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	ports, source := c.collect(ctx)
	now := time.Now()
	elapsed := now.Sub(c.prevAt).Seconds()
	next := map[string]portSample{}
	var out []metrics.Metric
	out = append(out, metrics.Metric{Name: "ib_source", Labels: map[string]string{"source": source}, Value: 1})
	for _, p := range ports {
		labels := map[string]string{"hca": p.hca, "port": p.port, "netdev": p.netdev}
		out = append(out,
			metrics.Metric{Name: "ib_port_up", Labels: labels, Value: p.up},
			metrics.Metric{Name: "ib_port_info", Labels: map[string]string{"hca": p.hca, "port": p.port, "netdev": p.netdev, "state": p.state, "phys_state": p.physState, "rate": p.rate}, Value: 1},
		)
		if p.stateID >= 0 {
			out = append(out, metrics.Metric{Name: "ib_port_state_id", Labels: labels, Value: p.stateID})
		}
		if p.physStateID >= 0 {
			out = append(out, metrics.Metric{Name: "ib_port_physical_state_id", Labels: labels, Value: p.physStateID})
		}
		if p.rcvErrors >= 0 {
			out = append(out, metrics.Metric{Name: "ib_port_rcv_errors_total", Labels: labels, Value: p.rcvErrors})
		}
		if p.linkDowned >= 0 {
			out = append(out, metrics.Metric{Name: "ib_port_link_down_total", Labels: labels, Value: p.linkDowned})
		}
		if p.symbolErrors >= 0 {
			out = append(out, metrics.Metric{Name: "ib_port_symbol_error_total", Labels: labels, Value: p.symbolErrors})
		}
		if p.hasTrafficCounters {
			out = append(out,
				metrics.Metric{Name: "ib_port_rcv_bytes_total", Labels: labels, Value: p.rcvBytes},
				metrics.Metric{Name: "ib_port_xmit_bytes_total", Labels: labels, Value: p.xmitBytes},
			)
			key := p.hca + "\xff" + p.port + "\xff" + p.netdev
			if prev, ok := c.prev[key]; ok && elapsed > 0 {
				if p.rcvBytes >= prev.rcvBytes {
					out = append(out, metrics.Metric{Name: "ib_port_rcv_bytes_per_second", Labels: labels, Value: (p.rcvBytes - prev.rcvBytes) / elapsed})
				}
				if p.xmitBytes >= prev.xmitBytes {
					out = append(out, metrics.Metric{Name: "ib_port_xmit_bytes_per_second", Labels: labels, Value: (p.xmitBytes - prev.xmitBytes) / elapsed})
				}
			}
			next[key] = portSample{rcvBytes: p.rcvBytes, xmitBytes: p.xmitBytes}
		}
	}
	c.prev = next
	c.prevAt = now
	return out, nil
}

func (c *Collector) collect(ctx context.Context) ([]port, string) {
	try := func(name string) ([]port, bool) {
		switch name {
		case "sysfs":
			ports, err := c.fromSysfs()
			return ports, err == nil
		case "tools":
			ports, err := c.fromTools(ctx)
			return ports, err == nil
		case "net":
			ports, err := fromNet()
			return ports, err == nil
		default:
			return nil, false
		}
	}
	if c.prefer != "auto" {
		if ports, ok := try(c.prefer); ok {
			return ports, c.prefer
		}
		return nil, "unknown"
	}
	for _, source := range []string{"sysfs", "tools", "net"} {
		if ports, ok := try(source); ok {
			return ports, source
		}
	}
	return nil, "unknown"
}

func (c *Collector) fromSysfs() ([]port, error) {
	base := c.sysfsBasePath
	entries, err := os.ReadDir(base)
	if err != nil {
		return nil, err
	}
	var out []port
	for _, e := range entries {
		hca := e.Name()
		hcaPath := filepath.Join(base, hca)
		info, err := os.Stat(hcaPath)
		if err != nil || !info.IsDir() {
			continue
		}
		portsDir := filepath.Join(hcaPath, "ports")
		portEntries, err := os.ReadDir(portsDir)
		if err != nil {
			continue
		}
		for _, pe := range portEntries {
			if !pe.IsDir() {
				continue
			}
			portID := pe.Name()
			state := readFirst(filepath.Join(portsDir, portID, "state"))
			phys := readFirst(filepath.Join(portsDir, portID, "phys_state"))
			rate := readFirst(filepath.Join(portsDir, portID, "rate"))
			counterDir := c.counterDir(base, hca, portID)
			rcvBytes, hasRcv := readDataCounterBytes(filepath.Join(counterDir, "port_rcv_data"))
			xmitBytes, hasXmit := readDataCounterBytes(filepath.Join(counterDir, "port_xmit_data"))
			out = append(out, port{
				hca: hca, port: portID, netdev: firstNetdev(filepath.Join(base, hca, "device", "net")),
				state: state, physState: phys, rate: rate, up: upFromState(state),
				stateID:            leadingNumber(state),
				physStateID:        leadingNumber(phys),
				rcvErrors:          readCounter(filepath.Join(counterDir, "port_rcv_errors")),
				linkDowned:         readCounter(filepath.Join(counterDir, "link_downed")),
				symbolErrors:       readCounter(filepath.Join(counterDir, "symbol_error")),
				rcvBytes:           rcvBytes,
				xmitBytes:          xmitBytes,
				hasTrafficCounters: hasRcv || hasXmit,
			})
		}
	}
	if len(out) == 0 {
		return nil, errors.New("no ib ports")
	}
	return out, nil
}

func (c *Collector) fromTools(ctx context.Context) ([]port, error) {
	if _, err := exec.LookPath("ibstat"); err != nil {
		return nil, err
	}
	list, err := collector.RunCommand(ctx, "ibstat", "-l")
	if err != nil {
		return nil, err
	}
	var out []port
	for _, hca := range strings.Fields(list) {
		raw, err := collector.RunCommand(ctx, "ibstat", hca)
		if err != nil {
			continue
		}
		state := ""
		for _, line := range strings.Split(raw, "\n") {
			line = strings.TrimSpace(line)
			if strings.HasPrefix(strings.ToLower(line), "state:") {
				state = strings.TrimSpace(strings.TrimPrefix(line, "State:"))
			}
		}
		out = append(out, port{hca: hca, port: "1", netdev: firstNetdev(filepath.Join(c.sysfsBasePath, hca, "device", "net")), state: state, up: upFromState(state), stateID: -1, physStateID: -1, rcvErrors: -1, linkDowned: -1, symbolErrors: -1})
	}
	if len(out) == 0 {
		return nil, errors.New("no ibstat ports")
	}
	return out, nil
}

func (c *Collector) counterDir(base, hca, portID string) string {
	replacements := map[string]string{
		"{base}": base,
		"{hca}":  hca,
		"{port}": portID,
	}
	for _, tmpl := range c.counterPathTemplates {
		path := strings.TrimSpace(tmpl)
		for old, value := range replacements {
			path = strings.ReplaceAll(path, old, value)
		}
		if info, err := os.Stat(path); err == nil && info.IsDir() {
			return path
		}
	}
	path := c.counterPathTemplates[0]
	for old, value := range replacements {
		path = strings.ReplaceAll(path, old, value)
	}
	return path
}

func fromNet() ([]port, error) {
	entries, err := os.ReadDir("/sys/class/net")
	if err != nil {
		return nil, err
	}
	var out []port
	for _, e := range entries {
		iface := e.Name()
		if readFirst(filepath.Join("/sys/class/net", iface, "type")) != "32" {
			continue
		}
		state := readFirst(filepath.Join("/sys/class/net", iface, "operstate"))
		up := 0.0
		if strings.ToLower(state) == "up" {
			up = 1
		}
		out = append(out, port{hca: iface, port: "1", netdev: iface, state: state, physState: state, up: up, stateID: -1, physStateID: -1, rcvErrors: -1, linkDowned: -1, symbolErrors: -1})
	}
	if len(out) == 0 {
		return nil, errors.New("no ib netdev")
	}
	return out, nil
}

func readFirst(path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	line := strings.SplitN(string(data), "\n", 2)[0]
	return strings.TrimSpace(line)
}

func firstNetdev(path string) string {
	entries, err := os.ReadDir(path)
	if err != nil || len(entries) == 0 {
		return ""
	}
	return entries[0].Name()
}

func upFromState(state string) float64 {
	if strings.Contains(strings.ToUpper(state), "ACTIVE") {
		return 1
	}
	return 0
}

func leadingNumber(raw string) float64 {
	fields := strings.Fields(strings.TrimSpace(strings.ReplaceAll(raw, ":", " ")))
	if len(fields) == 0 {
		return -1
	}
	value, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return -1
	}
	return value
}

func readCounter(path string) float64 {
	value, err := strconv.ParseFloat(readFirst(path), 64)
	if err != nil {
		return -1
	}
	return value
}

func readDataCounterBytes(path string) (float64, bool) {
	value := readCounter(path)
	if value < 0 {
		return 0, false
	}
	return value * 4, true
}

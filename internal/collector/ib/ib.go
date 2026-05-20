package ib

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	prefer string
}

type port struct {
	hca, port, netdev, state, physState, rate string
	up                                        float64
}

func New(cfg config.IBConfig) *Collector {
	if cfg.Prefer == "" {
		cfg.Prefer = "auto"
	}
	return &Collector{prefer: strings.ToLower(cfg.Prefer)}
}

func (c *Collector) Name() string { return "ib" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	ports, source := c.collect(ctx)
	var out []metrics.Metric
	out = append(out, metrics.Metric{Name: "ib_source", Labels: map[string]string{"source": source}, Value: 1})
	for _, p := range ports {
		labels := map[string]string{"hca": p.hca, "port": p.port, "netdev": p.netdev}
		out = append(out,
			metrics.Metric{Name: "ib_port_up", Labels: labels, Value: p.up},
			metrics.Metric{Name: "ib_port_info", Labels: map[string]string{"hca": p.hca, "port": p.port, "netdev": p.netdev, "state": p.state, "phys_state": p.physState, "rate": p.rate}, Value: 1},
		)
	}
	return out, nil
}

func (c *Collector) collect(ctx context.Context) ([]port, string) {
	try := func(name string) ([]port, bool) {
		switch name {
		case "sysfs":
			ports, err := fromSysfs()
			return ports, err == nil
		case "tools":
			ports, err := fromTools(ctx)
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

func fromSysfs() ([]port, error) {
	base := "/sys/class/infiniband"
	entries, err := os.ReadDir(base)
	if err != nil {
		return nil, err
	}
	var out []port
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		hca := e.Name()
		portsDir := filepath.Join(base, hca, "ports")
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
			out = append(out, port{hca: hca, port: portID, netdev: firstNetdev(filepath.Join(base, hca, "device", "net")), state: state, physState: phys, rate: rate, up: upFromState(state)})
		}
	}
	if len(out) == 0 {
		return nil, errors.New("no ib ports")
	}
	return out, nil
}

func fromTools(ctx context.Context) ([]port, error) {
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
		out = append(out, port{hca: hca, port: "1", netdev: firstNetdev(filepath.Join("/sys/class/infiniband", hca, "device", "net")), state: state, up: upFromState(state)})
	}
	if len(out) == 0 {
		return nil, errors.New("no ibstat ports")
	}
	return out, nil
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
		out = append(out, port{hca: iface, port: "1", netdev: iface, state: state, physState: state, up: up})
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

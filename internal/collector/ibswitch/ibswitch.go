package ibswitch

import (
	"context"
	"encoding/csv"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/metrics"
)

type Collector struct {
	command        string
	localHCA       string
	localPort      string
	mappingFile    string
	maxConcurrency int
	validHeadroom  float64
	switches       []config.IBSwitchTarget
	prev           map[string]portCounters
	prevAt         time.Time
}

type mapping struct {
	node       string
	switchLID  string
	switchPort string
	linkGbps   float64
}

type portCounters struct {
	xmitData float64
	rcvData  float64
	xmitPkts float64
	rcvPkts  float64
}

type queryResult struct {
	lid      string
	ports    map[string]portCounters
	duration time.Duration
	err      error
}

func New(cfg config.IBSwitchConfig) *Collector {
	if cfg.Command == "" {
		cfg.Command = "perfquery"
	}
	if cfg.LocalHCA == "" {
		cfg.LocalHCA = "mlx5_0"
	}
	if cfg.LocalPort == "" {
		cfg.LocalPort = "1"
	}
	if cfg.MaxConcurrency <= 0 {
		cfg.MaxConcurrency = 1
	}
	if cfg.ValidHeadroom <= 0 {
		cfg.ValidHeadroom = 1.05
	}
	return &Collector{
		command:        cfg.Command,
		localHCA:       cfg.LocalHCA,
		localPort:      cfg.LocalPort,
		mappingFile:    cfg.MappingFile,
		maxConcurrency: cfg.MaxConcurrency,
		validHeadroom:  cfg.ValidHeadroom,
		switches:       cfg.Switches,
		prev:           map[string]portCounters{},
	}
}

func (c *Collector) Name() string { return "ib_switch_ports" }

func (c *Collector) Collect(ctx context.Context) ([]metrics.Metric, error) {
	mappings, err := readMappings(c.mappingFile)
	if err != nil {
		return []metrics.Metric{
			{Name: "ib_switch_ports_mappings_loaded", Value: 0},
			{Name: "ib_switch_ports_mapping_error", Labels: map[string]string{"reason": limitReason(err.Error())}, Value: 1},
		}, nil
	}
	if len(mappings) == 0 {
		return []metrics.Metric{{Name: "ib_switch_ports_mappings_loaded", Value: 0}}, nil
	}

	queryTargets := c.queryTargets(mappings)
	results := c.querySwitches(ctx, queryTargets)
	now := time.Now()
	elapsed := now.Sub(c.prevAt).Seconds()

	out := []metrics.Metric{{Name: "ib_switch_ports_mappings_loaded", Value: float64(len(mappings))}}
	next := map[string]portCounters{}
	byLID := map[string]queryResult{}
	for _, result := range results {
		byLID[result.lid] = result
		out = append(out,
			metrics.Metric{Name: "ib_switch_ports_query_duration_seconds", Labels: map[string]string{"sw_lid": result.lid}, Value: result.duration.Seconds()},
			metrics.Metric{Name: "ib_switch_ports_query_error", Labels: map[string]string{"sw_lid": result.lid}, Value: boolFloat(result.err != nil)},
		)
	}

	for _, m := range mappings {
		labels := map[string]string{"node": m.node, "sw_lid": m.switchLID, "sw_port": m.switchPort}
		out = append(out, metrics.Metric{Name: "ib_physical_link_speed_gbps", Labels: labels, Value: m.linkGbps})
		result, ok := byLID[m.switchLID]
		if !ok || result.err != nil {
			out = append(out,
				metrics.Metric{Name: "ib_physical_collect_error", Labels: labels, Value: 1},
				metrics.Metric{Name: "ib_physical_rate_valid", Labels: labels, Value: 0},
			)
			continue
		}
		cur, ok := result.ports[m.switchPort]
		if !ok {
			out = append(out,
				metrics.Metric{Name: "ib_physical_collect_error", Labels: labels, Value: 1},
				metrics.Metric{Name: "ib_physical_rate_valid", Labels: labels, Value: 0},
			)
			continue
		}
		key := mappingKey(m)
		next[key] = cur
		if prev, ok := c.prev[key]; ok && elapsed > 0 {
			rxBps := counterRate(prev.xmitData, cur.xmitData, elapsed) * 4
			txBps := counterRate(prev.rcvData, cur.rcvData, elapsed) * 4
			rxPps := counterRate(prev.xmitPkts, cur.xmitPkts, elapsed)
			txPps := counterRate(prev.rcvPkts, cur.rcvPkts, elapsed)
			valid := rateValid(rxBps, txBps, m.linkGbps, c.validHeadroom)
			out = append(out,
				metrics.Metric{Name: "ib_physical_collect_error", Labels: labels, Value: boolFloat(!valid)},
				metrics.Metric{Name: "ib_physical_rx_bytes_per_second", Labels: labels, Value: rxBps},
				metrics.Metric{Name: "ib_physical_tx_bytes_per_second", Labels: labels, Value: txBps},
				metrics.Metric{Name: "ib_physical_rx_packets_per_second", Labels: labels, Value: rxPps},
				metrics.Metric{Name: "ib_physical_tx_packets_per_second", Labels: labels, Value: txPps},
				metrics.Metric{Name: "ib_physical_rate_valid", Labels: labels, Value: boolFloat(valid)},
			)
		} else {
			out = append(out, metrics.Metric{Name: "ib_physical_collect_error", Labels: labels, Value: 0})
		}
	}
	c.prev = next
	c.prevAt = now
	return out, nil
}

func (c *Collector) queryTargets(mappings []mapping) map[string]string {
	targets := map[string]string{}
	for _, sw := range c.switches {
		if sw.LID != "" && sw.Ports != "" {
			targets[sw.LID] = sw.Ports
		}
	}
	if len(targets) > 0 {
		return targets
	}
	portsByLID := map[string][]int{}
	for _, m := range mappings {
		port, err := strconv.Atoi(m.switchPort)
		if err != nil {
			continue
		}
		portsByLID[m.switchLID] = append(portsByLID[m.switchLID], port)
	}
	for lid, ports := range portsByLID {
		targets[lid] = compactPorts(ports)
	}
	return targets
}

func (c *Collector) querySwitches(ctx context.Context, targets map[string]string) []queryResult {
	var wg sync.WaitGroup
	sem := make(chan struct{}, c.maxConcurrency)
	results := make(chan queryResult, len(targets))
	lids := make([]string, 0, len(targets))
	for lid := range targets {
		lids = append(lids, lid)
	}
	sort.Strings(lids)
	for _, lid := range lids {
		lid := lid
		ports := targets[lid]
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			start := time.Now()
			out, err := collector.RunCommand(ctx, c.command, "-x", "-C", c.localHCA, "-P", c.localPort, lid, ports)
			result := queryResult{lid: lid, duration: time.Since(start), err: err}
			if err == nil {
				result.ports = parsePerfquery(out)
			}
			results <- result
		}()
	}
	wg.Wait()
	close(results)
	out := make([]queryResult, 0, len(targets))
	for result := range results {
		out = append(out, result)
	}
	return out
}

func readMappings(path string) ([]mapping, error) {
	if path == "" {
		return nil, fmt.Errorf("mapping_file is required")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r := csv.NewReader(f)
	r.TrimLeadingSpace = true
	rows, err := r.ReadAll()
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	header := map[string]int{}
	for i, col := range rows[0] {
		header[strings.ToLower(strings.TrimSpace(col))] = i
	}
	required := []string{"node", "switch_lid", "switch_port", "link_gbps"}
	for _, col := range required {
		if _, ok := header[col]; !ok {
			return nil, fmt.Errorf("mapping file missing column %s", col)
		}
	}
	var out []mapping
	for _, row := range rows[1:] {
		get := func(col string) string {
			idx := header[col]
			if idx >= len(row) {
				return ""
			}
			return strings.TrimSpace(row[idx])
		}
		if get("node") == "" {
			continue
		}
		linkGbps, err := strconv.ParseFloat(get("link_gbps"), 64)
		if err != nil {
			return nil, fmt.Errorf("invalid link_gbps for node %s: %w", get("node"), err)
		}
		out = append(out, mapping{node: get("node"), switchLID: get("switch_lid"), switchPort: get("switch_port"), linkGbps: linkGbps})
	}
	return out, nil
}

func parsePerfquery(raw string) map[string]portCounters {
	out := map[string]portCounters{}
	port := ""
	for _, line := range strings.Split(raw, "\n") {
		if !strings.Contains(line, ":") {
			continue
		}
		parts := strings.SplitN(line, ":", 2)
		key := strings.TrimSpace(parts[0])
		value := cleanValue(parts[1])
		switch key {
		case "PortSelect":
			port = value
			if port != "" {
				out[port] = portCounters{}
			}
		case "PortXmitData", "PortRcvData", "PortXmitPkts", "PortRcvPkts":
			if port == "" {
				continue
			}
			counter := out[port]
			v, err := strconv.ParseFloat(value, 64)
			if err != nil {
				continue
			}
			switch key {
			case "PortXmitData":
				counter.xmitData = v
			case "PortRcvData":
				counter.rcvData = v
			case "PortXmitPkts":
				counter.xmitPkts = v
			case "PortRcvPkts":
				counter.rcvPkts = v
			}
			out[port] = counter
		}
	}
	return out
}

func cleanValue(raw string) string {
	raw = strings.TrimSpace(raw)
	raw = strings.TrimLeft(raw, ". ")
	return strings.TrimSpace(raw)
}

func compactPorts(ports []int) string {
	if len(ports) == 0 {
		return ""
	}
	sort.Ints(ports)
	uniq := ports[:0]
	for _, port := range ports {
		if len(uniq) == 0 || uniq[len(uniq)-1] != port {
			uniq = append(uniq, port)
		}
	}
	var parts []string
	start, prev := uniq[0], uniq[0]
	flush := func() {
		if start == prev {
			parts = append(parts, strconv.Itoa(start))
		} else {
			parts = append(parts, fmt.Sprintf("%d-%d", start, prev))
		}
	}
	for _, port := range uniq[1:] {
		if port == prev+1 {
			prev = port
			continue
		}
		flush()
		start, prev = port, port
	}
	flush()
	return strings.Join(parts, ",")
}

func mappingKey(m mapping) string {
	return m.node + "\xff" + m.switchLID + "\xff" + m.switchPort
}

func counterRate(prev, cur, elapsed float64) float64 {
	if cur < prev || elapsed <= 0 {
		return 0
	}
	return (cur - prev) / elapsed
}

func rateValid(rxBps, txBps, linkGbps, headroom float64) bool {
	if linkGbps <= 0 {
		return true
	}
	limitBps := linkGbps * headroom * 1e9 / 8
	return rxBps <= limitBps && txBps <= limitBps
}

func boolFloat(v bool) float64 {
	if v {
		return 1
	}
	return 0
}

func limitReason(reason string) string {
	reason = strings.TrimSpace(reason)
	if len(reason) > 120 {
		return reason[:120]
	}
	if reason == "" {
		return "unknown"
	}
	return reason
}

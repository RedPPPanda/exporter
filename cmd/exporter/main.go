package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/collector/checks"
	"node-metrics-exporter/internal/collector/diskstats"
	"node-metrics-exporter/internal/collector/ethtool"
	"node-metrics-exporter/internal/collector/filesystem"
	"node-metrics-exporter/internal/collector/gpu"
	"node-metrics-exporter/internal/collector/ib"
	"node-metrics-exporter/internal/collector/ipmi"
	"node-metrics-exporter/internal/collector/netstat"
	"node-metrics-exporter/internal/collector/pressure"
	"node-metrics-exporter/internal/collector/services"
	"node-metrics-exporter/internal/collector/slurm"
	"node-metrics-exporter/internal/collector/sockstat"
	"node-metrics-exporter/internal/collector/system"
	"node-metrics-exporter/internal/collector/textfile"
	"node-metrics-exporter/internal/collector/users"
	"node-metrics-exporter/internal/collector/vmstat"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/configui"
	"node-metrics-exporter/internal/metrics"
)

func main() {
	configPath := flag.String("config", "configs/exporter.yaml", "Path to exporter config file")
	printMetrics := flag.Bool("print-metrics", false, "Collect once, print Prometheus metrics to stdout, and exit")
	configInit := flag.Bool("config-init", false, "Write default config to --config path and exit")
	configCheck := flag.Bool("config-check", false, "Validate --config and exit")
	configPrint := flag.Bool("config-print", false, "Print merged config and exit")
	configUI := flag.Bool("config-ui", false, "Open interactive config editor and exit")
	configEdit := flag.Bool("config-edit", false, "Open --config in $EDITOR, validate, and exit")
	flag.Parse()

	if *configInit {
		if err := config.WriteDefault(*configPath, false); err != nil {
			log.Fatalf("init config: %v", err)
		}
		fmt.Printf("wrote default config: %s\n", *configPath)
		return
	}

	if *configEdit {
		if err := configui.EditWithEditor(*configPath); err != nil {
			log.Fatalf("edit config: %v", err)
		}
		fmt.Println("config ok")
		return
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	if *configCheck {
		if err := config.Validate(cfg); err != nil {
			log.Fatalf("config invalid: %v", err)
		}
		fmt.Println("config ok")
		return
	}
	if *configPrint {
		data, err := config.ToYAML(cfg)
		if err != nil {
			log.Fatalf("print config: %v", err)
		}
		fmt.Print(string(data))
		return
	}
	if *configUI {
		if err := configui.Run(*configPath, cfg); err != nil {
			log.Fatalf("config ui: %v", err)
		}
		return
	}

	store := metrics.NewStore(cfg.Metrics.Prefix)
	runner := collector.NewRunner(store)
	registerCollectors(runner, cfg)

	if *printMetrics {
		runner.CollectOnce(context.Background())
		fmt.Print(store.Render())
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	runner.Start(ctx)

	mux := http.NewServeMux()
	mux.HandleFunc(cfg.Server.MetricsPath, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write([]byte(store.Render()))
	})
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})

	server := &http.Server{
		Addr:              cfg.Server.Listen,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("listening on %s%s", cfg.Server.Listen, cfg.Server.MetricsPath)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		fmt.Fprintf(os.Stderr, "shutdown: %v\n", err)
	}
}

func registerCollectors(r *collector.Runner, cfg config.Config) {
	add := func(c collector.Collector, cc config.CollectorConfig) {
		if cc.Enabled {
			r.Add(c, cc.Interval.Duration, cc.Timeout.Duration)
		}
	}

	add(system.New(cfg.Collectors.System), cfg.Collectors.System.CollectorConfig)
	add(system.NewNetwork(cfg.Collectors.Network), cfg.Collectors.Network.CollectorConfig)
	add(diskstats.New(cfg.Collectors.Diskstats), cfg.Collectors.Diskstats.CollectorConfig)
	add(pressure.New(cfg.Collectors.Pressure), cfg.Collectors.Pressure.CollectorConfig)
	add(vmstat.New(cfg.Collectors.VMStat), cfg.Collectors.VMStat.CollectorConfig)
	add(sockstat.New(cfg.Collectors.Sockstat), cfg.Collectors.Sockstat)
	add(ethtool.New(cfg.Collectors.Ethtool), cfg.Collectors.Ethtool.CollectorConfig)
	add(netstat.New(cfg.Collectors.Netstat), cfg.Collectors.Netstat.CollectorConfig)
	add(textfile.New(cfg.Collectors.Textfile), cfg.Collectors.Textfile.CollectorConfig)
	add(filesystem.New(cfg.Collectors.Filesystem), cfg.Collectors.Filesystem.CollectorConfig)
	add(checks.New(cfg.Collectors.Checks), cfg.Collectors.Checks.CollectorConfig)
	add(services.New(cfg.Collectors.Services), cfg.Collectors.Services.CollectorConfig)
	add(ib.New(cfg.Collectors.IB), cfg.Collectors.IB.CollectorConfig)
	add(gpu.NewNVIDIA(cfg.Collectors.NVIDIA), cfg.Collectors.NVIDIA.CollectorConfig)
	add(ipmi.New(cfg.Collectors.IPMI), cfg.Collectors.IPMI.CollectorConfig)
	add(slurm.New(cfg.Collectors.Slurm), cfg.Collectors.Slurm.CollectorConfig)
	add(users.New(cfg.Collectors.Users), cfg.Collectors.Users.CollectorConfig)
}

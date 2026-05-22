package exporterapp

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"node-metrics-exporter/internal/collector"
	"node-metrics-exporter/internal/config"
	"node-metrics-exporter/internal/configui"
	"node-metrics-exporter/internal/metrics"
)

type RegisterFunc func(*collector.Runner, config.Config)

type Options struct {
	Name              string
	DefaultConfigPath string
	DefaultConfig     config.Config
	Register          RegisterFunc
}

func Run(opts Options) {
	if opts.DefaultConfigPath == "" {
		opts.DefaultConfigPath = "configs/exporter.yaml"
	}
	if opts.DefaultConfig.Server.Listen == "" {
		opts.DefaultConfig = config.Default()
	}

	configPath := flag.String("config", opts.DefaultConfigPath, "Path to exporter config file")
	printMetrics := flag.Bool("print-metrics", false, "Collect once, print Prometheus metrics to stdout, and exit")
	diagnose := flag.Bool("diagnose", false, "Collect once, print collector timing/command diagnostics to stderr, print metrics to stdout, and exit")
	diagnoseCollectors := flag.String("diagnose-collector", "", "Comma-separated collector names to run with --diagnose, for example gpfs_api,nvidia")
	diagnoseCommandOutput := flag.Bool("diagnose-command-output", false, "With --diagnose, include truncated raw command output in diagnostics")
	configInit := flag.Bool("config-init", false, "Write default config to --config path and exit")
	configCheck := flag.Bool("config-check", false, "Validate --config and exit")
	configPrint := flag.Bool("config-print", false, "Print merged config and exit")
	configUI := flag.Bool("config-ui", false, "Open interactive config editor and exit")
	configEdit := flag.Bool("config-edit", false, "Open --config in $EDITOR, validate, and exit")
	flag.Parse()

	if *configInit {
		if err := config.WriteConfig(*configPath, opts.DefaultConfig, false); err != nil {
			log.Fatalf("init config: %v", err)
		}
		fmt.Printf("wrote default config: %s\n", *configPath)
		return
	}

	if *configEdit {
		if _, err := os.Stat(*configPath); os.IsNotExist(err) {
			if err := config.WriteConfig(*configPath, opts.DefaultConfig, false); err != nil {
				log.Fatalf("create config: %v", err)
			}
		}
		if err := configui.EditWithEditor(*configPath); err != nil {
			log.Fatalf("edit config: %v", err)
		}
		fmt.Println("config ok")
		return
	}

	cfg, err := config.LoadWithDefault(*configPath, opts.DefaultConfig)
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
	runner.SetJitterRatio(cfg.Runtime.CollectionJitterRatio)
	opts.Register(runner, cfg)

	if *printMetrics {
		runner.CollectOnce(context.Background())
		fmt.Print(store.Render())
		return
	}
	if *diagnose {
		results := runner.DiagnoseOnly(context.Background(), parseCollectorFilter(*diagnoseCollectors))
		renderDiagnostics(os.Stderr, opts.Name, results, *diagnoseCommandOutput)
		fmt.Print(store.Render())
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	runner.Start(ctx)

	mux := http.NewServeMux()
	mux.HandleFunc(cfg.Server.MetricsPath, func(w http.ResponseWriter, r *http.Request) {
		writeMetrics(w, store.Render())
	})
	registerMetricsEndpoints(mux, store, runner, cfg)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})

	server := &http.Server{
		Addr:              cfg.Server.Listen,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("%s listening on %s%s", opts.Name, cfg.Server.Listen, cfg.Server.MetricsPath)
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

func writeMetrics(w http.ResponseWriter, body string) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write([]byte(body))
}

func registerMetricsEndpoints(mux *http.ServeMux, store *metrics.Store, runner *collector.Runner, cfg config.Config) {
	registered := map[string]bool{
		cfg.Server.MetricsPath: true,
		"/healthz":             true,
	}
	for _, source := range runner.Sources() {
		source := source
		path := strings.TrimRight(cfg.Server.MetricsPath, "/") + "/collectors/" + source
		if registered[path] {
			continue
		}
		registered[path] = true
		mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
			writeMetrics(w, store.RenderSources([]string{source}))
		})
	}
	for _, endpoint := range cfg.Metrics.Endpoints {
		endpoint := endpoint
		if endpoint.Path == "" || registered[endpoint.Path] {
			continue
		}
		sources := runner.SourcesForWithGroups(endpoint.Groups, endpoint.Collectors, cfg.Metrics.Groups)
		registered[endpoint.Path] = true
		mux.HandleFunc(endpoint.Path, func(w http.ResponseWriter, r *http.Request) {
			writeMetrics(w, store.RenderSources(sources))
		})
	}
}

func renderDiagnostics(w *os.File, name string, results []collector.DiagnosticResult, includeCommandOutput bool) {
	totalDuration := time.Duration(0)
	totalMetrics := 0
	failed := 0
	fmt.Fprintf(w, "# %s diagnostic report\n", name)
	fmt.Fprintf(w, "# collectors=%d\n", len(results))
	for _, result := range results {
		totalDuration += result.Duration
		totalMetrics += result.Metrics
		if !result.Up {
			failed++
		}
	}
	fmt.Fprintf(w, "# total_duration=%s total_metrics=%d failed_collectors=%d\n\n", totalDuration, totalMetrics, failed)
	for _, result := range results {
		status := "up"
		if !result.Up {
			status = "down"
		}
		if result.Skipped {
			status = "skipped"
		}
		fmt.Fprintf(w, "[collector] name=%s status=%s duration=%s interval=%s timeout=%s metrics=%d errors=%d commands=%d\n",
			result.Collector, status, result.Duration, result.Interval, result.Timeout, result.Metrics, result.Errors, len(result.Commands))
		if result.Error != nil {
			fmt.Fprintf(w, "  error: %v\n", result.Error)
		}
		for _, cmd := range result.Commands {
			cmdStatus := "ok"
			if cmd.Err != nil {
				cmdStatus = "error"
			}
			fmt.Fprintf(w, "  command: %s status=%s duration=%s output_bytes=%d\n",
				formatCommand(cmd.Command, cmd.Args), cmdStatus, cmd.Duration, len(cmd.Output))
			if cmd.Err != nil {
				fmt.Fprintf(w, "    error: %v\n", cmd.Err)
			}
			if includeCommandOutput && cmd.Output != "" {
				fmt.Fprintf(w, "    output:\n%s\n", indent(truncate(cmd.Output, 4096), "      "))
			}
		}
	}
	fmt.Fprintln(w)
	fmt.Fprintln(w, "# prometheus metrics follow on stdout")
}

func parseCollectorFilter(raw string) map[string]bool {
	out := map[string]bool{}
	for _, part := range strings.Split(raw, ",") {
		name := strings.TrimSpace(part)
		if name != "" {
			out[name] = true
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func formatCommand(command string, args []string) string {
	parts := []string{strconv.Quote(command)}
	for _, arg := range args {
		parts = append(parts, strconv.Quote(arg))
	}
	return strings.Join(parts, " ")
}

func truncate(value string, limit int) string {
	if len(value) <= limit {
		return strings.TrimRight(value, "\n")
	}
	return strings.TrimRight(value[:limit], "\n") + "\n... truncated ..."
}

func indent(value, prefix string) string {
	lines := strings.Split(value, "\n")
	for i := range lines {
		lines[i] = prefix + lines[i]
	}
	return strings.Join(lines, "\n")
}

package collector

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"sync/atomic"
	"time"

	"node-metrics-exporter/internal/metrics"
)

type Collector interface {
	Name() string
	Collect(context.Context) ([]metrics.Metric, error)
}

type Runner struct {
	store      *metrics.Store
	collectors []registered
	jitter     float64
}

type DiagnosticResult struct {
	Collector string
	Up        bool
	Skipped   bool
	Duration  time.Duration
	Interval  time.Duration
	Timeout   time.Duration
	Metrics   int
	Errors    uint64
	Error     error
	Commands  []CommandTraceEntry
}

type registered struct {
	collector Collector
	interval  time.Duration
	timeout   time.Duration
	group     string
	errors    uint64
}

func NewRunner(store *metrics.Store) *Runner {
	return &Runner{store: store}
}

func (r *Runner) SetJitterRatio(ratio float64) {
	if ratio < 0 {
		ratio = 0
	}
	if ratio > 1 {
		ratio = 1
	}
	r.jitter = ratio
}

func (r *Runner) Add(c Collector, interval, timeout time.Duration) {
	r.AddWithGroup(c, interval, timeout, "")
}

func (r *Runner) AddWithGroup(c Collector, interval, timeout time.Duration, group string) {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	r.collectors = append(r.collectors, registered{collector: c, interval: interval, timeout: timeout, group: group})
}

func (r *Runner) Sources() []string {
	out := make([]string, 0, len(r.collectors))
	for _, reg := range r.collectors {
		out = append(out, reg.collector.Name())
	}
	return out
}

func (r *Runner) SourcesFor(groups, collectors []string) []string {
	return r.SourcesForWithGroups(groups, collectors, nil)
}

func (r *Runner) SourcesForWithGroups(groups, collectors []string, configuredGroups map[string][]string) []string {
	fallbackGroupSet := map[string]bool{}
	collectorSet := stringSet(collectors)
	for _, group := range groups {
		if configuredCollectors, ok := configuredGroups[group]; ok {
			for _, collector := range configuredCollectors {
				if collector != "" {
					collectorSet[collector] = true
				}
			}
			continue
		}
		fallbackGroupSet[group] = true
	}
	seen := map[string]bool{}
	var out []string
	for _, reg := range r.collectors {
		name := reg.collector.Name()
		if fallbackGroupSet[reg.group] || collectorSet[name] {
			if !seen[name] {
				seen[name] = true
				out = append(out, name)
			}
		}
	}
	return out
}

func (r *Runner) Start(ctx context.Context) {
	for i := range r.collectors {
		reg := r.collectors[i]
		go r.loop(ctx, reg, r.initialDelay(reg.interval))
	}
}

func (r *Runner) CollectOnce(ctx context.Context) {
	for i := range r.collectors {
		reg := r.collectors[i]
		start := time.Now()
		up := true
		func() {
			defer func() {
				if rec := recover(); rec != nil {
					up = false
					atomic.AddUint64(&reg.errors, 1)
					log.Printf("collector %s panic: %v", reg.collector.Name(), rec)
				}
			}()
			collectCtx, cancel := context.WithTimeout(ctx, reg.timeout)
			defer cancel()
			ms, err := reg.collector.Collect(collectCtx)
			if err != nil {
				up = false
				atomic.AddUint64(&reg.errors, 1)
				log.Printf("collector %s failed: %v", reg.collector.Name(), err)
				return
			}
			r.store.Replace(reg.collector.Name(), ms)
		}()
		r.store.Status(reg.collector.Name(), up, time.Since(start), atomic.LoadUint64(&reg.errors))
	}
}

func (r *Runner) Diagnose(ctx context.Context) []DiagnosticResult {
	return r.DiagnoseOnly(ctx, nil)
}

func (r *Runner) DiagnoseOnly(ctx context.Context, only map[string]bool) []DiagnosticResult {
	results := make([]DiagnosticResult, 0, len(r.collectors))
	seen := map[string]bool{}
	for i := range r.collectors {
		reg := r.collectors[i]
		name := reg.collector.Name()
		if len(only) > 0 && !only[name] {
			continue
		}
		seen[name] = true
		tracer := NewCommandTracer()
		start := time.Now()
		result := DiagnosticResult{
			Collector: name,
			Up:        true,
			Interval:  reg.interval,
			Timeout:   reg.timeout,
		}
		func() {
			defer func() {
				if rec := recover(); rec != nil {
					result.Up = false
					result.Error = logPanicError(rec)
					atomic.AddUint64(&reg.errors, 1)
					log.Printf("collector %s panic: %v", reg.collector.Name(), rec)
				}
			}()
			collectCtx, cancel := context.WithTimeout(ContextWithCommandTracer(ctx, tracer), reg.timeout)
			defer cancel()
			ms, err := reg.collector.Collect(collectCtx)
			if err != nil {
				result.Up = false
				result.Error = err
				atomic.AddUint64(&reg.errors, 1)
				log.Printf("collector %s failed: %v", reg.collector.Name(), err)
				return
			}
			result.Metrics = len(ms)
			r.store.Replace(reg.collector.Name(), ms)
		}()
		result.Duration = time.Since(start)
		result.Errors = atomic.LoadUint64(&reg.errors)
		result.Commands = tracer.Entries()
		r.store.Status(reg.collector.Name(), result.Up, result.Duration, result.Errors)
		results = append(results, result)
	}
	for name := range only {
		if !seen[name] {
			results = append(results, DiagnosticResult{
				Collector: name,
				Up:        false,
				Skipped:   true,
				Error:     fmt.Errorf("collector not registered or disabled"),
			})
		}
	}
	return results
}

func (r *Runner) loop(ctx context.Context, reg registered, initialDelay time.Duration) {
	timer := time.NewTimer(initialDelay)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			start := time.Now()
			up := true
			func() {
				defer func() {
					if rec := recover(); rec != nil {
						up = false
						atomic.AddUint64(&reg.errors, 1)
						log.Printf("collector %s panic: %v", reg.collector.Name(), rec)
					}
				}()
				collectCtx, cancel := context.WithTimeout(ctx, reg.timeout)
				defer cancel()
				ms, err := reg.collector.Collect(collectCtx)
				if err != nil {
					up = false
					atomic.AddUint64(&reg.errors, 1)
					log.Printf("collector %s failed: %v", reg.collector.Name(), err)
					return
				}
				r.store.Replace(reg.collector.Name(), ms)
			}()
			r.store.Status(reg.collector.Name(), up, time.Since(start), atomic.LoadUint64(&reg.errors))
			timer.Reset(r.nextInterval(reg.interval))
		}
	}
}

func (r *Runner) initialDelay(interval time.Duration) time.Duration {
	if interval <= 0 || r.jitter <= 0 {
		return 0
	}
	max := int64(float64(interval) * r.jitter)
	if max <= 0 {
		return 0
	}
	return time.Duration(rand.Int63n(max + 1))
}

func (r *Runner) nextInterval(interval time.Duration) time.Duration {
	if interval <= 0 || r.jitter <= 0 {
		return interval
	}
	spread := int64(float64(interval) * r.jitter)
	if spread <= 0 {
		return interval
	}
	offset := rand.Int63n(spread*2+1) - spread
	next := interval + time.Duration(offset)
	if next < time.Second {
		return time.Second
	}
	return next
}

func logPanicError(rec any) error {
	return panicError{value: rec}
}

func stringSet(values []string) map[string]bool {
	out := map[string]bool{}
	for _, value := range values {
		if value != "" {
			out[value] = true
		}
	}
	return out
}

type panicError struct {
	value any
}

func (e panicError) Error() string {
	return "panic: " + fmt.Sprint(e.value)
}

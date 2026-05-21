package collector

import (
	"context"
	"fmt"
	"log"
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
	errors    uint64
}

func NewRunner(store *metrics.Store) *Runner {
	return &Runner{store: store}
}

func (r *Runner) Add(c Collector, interval, timeout time.Duration) {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	r.collectors = append(r.collectors, registered{collector: c, interval: interval, timeout: timeout})
}

func (r *Runner) Start(ctx context.Context) {
	for i := range r.collectors {
		reg := r.collectors[i]
		go r.loop(ctx, reg)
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

func (r *Runner) loop(ctx context.Context, reg registered) {
	timer := time.NewTimer(0)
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
			timer.Reset(reg.interval)
		}
	}
}

func logPanicError(rec any) error {
	return panicError{value: rec}
}

type panicError struct {
	value any
}

func (e panicError) Error() string {
	return "panic: " + fmt.Sprint(e.value)
}

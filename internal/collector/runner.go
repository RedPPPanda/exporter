package collector

import (
	"context"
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

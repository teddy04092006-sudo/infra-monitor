package checker

import (
	"context"
	"log"
	"math/rand"
	"sync"
	"time"

	"github.com/example/infra-monitor/internal/alerter"
	"github.com/example/infra-monitor/internal/models"
	"github.com/example/infra-monitor/internal/storage"
)

type result struct {
	m models.Monitor
	l models.CheckLog
}

// Engine wires three stages together with channels:
//
//	per-monitor scheduler goroutines --jobs--> worker pool --results--> collector
//
// The collector is the only writer of check results, which matches SQLite's
// single-writer model and keeps alert state consistent.
type Engine struct {
	store   *storage.Store
	alert   *alerter.Alerter
	publish func(models.Event)
	workers int

	jobs    chan models.Monitor
	results chan result

	ctx context.Context
	wg  sync.WaitGroup

	mu    sync.Mutex
	sched map[int64]context.CancelFunc
}

func NewEngine(store *storage.Store, al *alerter.Alerter, publish func(models.Event), workers int) *Engine {
	if workers < 1 {
		workers = 8
	}
	return &Engine{
		store: store, alert: al, publish: publish, workers: workers,
		jobs:    make(chan models.Monitor, 256),
		results: make(chan result, 256),
		sched:   map[int64]context.CancelFunc{},
	}
}

// Start launches the pool and schedules every active monitor. It returns immediately.
func (e *Engine) Start(ctx context.Context) error {
	e.ctx = ctx
	for i := 0; i < e.workers; i++ {
		e.wg.Add(1)
		go e.worker()
	}
	e.wg.Add(1)
	go e.collector()

	ms, err := e.store.ListMonitors()
	if err != nil {
		return err
	}
	for _, m := range ms {
		if m.IsActive {
			e.Schedule(m)
		}
	}
	return nil
}

// Wait blocks until every goroutine has exited (call after cancelling the context).
func (e *Engine) Wait() { e.wg.Wait() }

// Schedule (re)starts the periodic checker for one monitor.
func (e *Engine) Schedule(m models.Monitor) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if cancel, ok := e.sched[m.ID]; ok {
		cancel()
	}
	ctx, cancel := context.WithCancel(e.ctx)
	e.sched[m.ID] = cancel
	e.wg.Add(1)
	go e.loop(ctx, m)
}

func (e *Engine) Unschedule(id int64) {
	e.mu.Lock()
	if cancel, ok := e.sched[id]; ok {
		cancel()
		delete(e.sched, id)
	}
	e.mu.Unlock()
	e.alert.Forget(id)
}

func (e *Engine) loop(ctx context.Context, m models.Monitor) {
	defer e.wg.Done()
	interval := time.Duration(m.IntervalSeconds) * time.Second
	if interval <= 0 {
		interval = 10 * time.Second
	}
	// Small random start offset so monitors do not fire in lock-step.
	first := time.Duration(rand.Int63n(int64(min(interval, 3*time.Second))))
	select {
	case <-time.After(first):
	case <-ctx.Done():
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case e.jobs <- m:
		case <-ctx.Done():
			return
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

func (e *Engine) worker() {
	defer e.wg.Done()
	for {
		select {
		case <-e.ctx.Done():
			return
		case m := <-e.jobs:
			l := Check(e.ctx, m)
			if e.ctx.Err() != nil { // shutting down: discard the aborted sample
				return
			}
			select {
			case e.results <- result{m, l}:
			case <-e.ctx.Done():
				return
			}
		}
	}
}

func (e *Engine) collector() {
	defer e.wg.Done()
	for {
		select {
		case <-e.ctx.Done():
			return
		case r := <-e.results:
			e.process(r.m, r.l)
		}
	}
}

// RunNow performs an immediate, synchronous check (used by the "ping" API).
func (e *Engine) RunNow(m models.Monitor) models.CheckLog {
	return e.process(m, Check(e.ctx, m))
}

func (e *Engine) process(m models.Monitor, l models.CheckLog) models.CheckLog {
	// Evaluate first so the latency baseline does not include the current sample.
	events := e.alert.Evaluate(m, l)
	if err := e.store.InsertLog(&l); err != nil {
		log.Printf("store log (%s): %v", m.Name, err)
		return l
	}
	ev := models.Event{Type: "check", MonitorID: m.ID, Check: &l}
	if st, err := e.store.Stats(m.ID, time.Now().Add(-24*time.Hour)); err == nil {
		ev.Stats = &st
	}
	e.publish(ev)
	for _, x := range events {
		e.publish(x)
	}
	return l
}

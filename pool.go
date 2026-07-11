package wpool

import (
	"sync"
	"context"
)

type WorkerPool[In, Out any] interface {
    // send a job to the queue. Returns nil on success,
	// ErrQueueFull if the queue is full,
	// ErrPoolStopped if the pool was stopped
    Submit(job Job[In]) error

	// get a read-only channel with jobs results
    Results() <-chan Result[Out]

    // finish all remaining jobs and close the queue
	// returns after all jobs are completed
    Stop()

    // drop all remaining jobs and close the queue
	// returns immediately
    ForceStop()

    // get worker pool stats
    Stats() PoolStats
}

type pool[In, Out any] struct {
	jobs chan Job[In]
	results chan Result[Out]

	ctx context.Context
	cancel context.CancelFunc
	wg sync.WaitGroup

	mu sync.RWMutex
	stopped bool
	resultsClosed bool

	stats *PoolStats
}

func New[In, Out any](task Task[In, Out], opts ...Option) WorkerPool[In, Out] {
	cfg := defaultConfig()

	for _, opt := range opts {
		opt(cfg)
	}

	ctx, cancel := context.WithCancel(context.Background())

	p := &pool[In, Out]{
		jobs: make(chan Job[In], cfg.queueSize),
		results: make(chan Result[Out], cfg.resultsSize),
		ctx: ctx,
		cancel: cancel,
		stats: &PoolStats{},
	}

	wd := &workerDeps[In, Out]{
		task: task,
		jobs: p.jobs,
		results: p.results,
		ctx: ctx,
		timeout: cfg.timeout,
		stats: p.stats,
	}

	for w := 0; w < cfg.workers; w++ {
		p.wg.Add(1)
		go wd.run(&p.wg)
	}

	p.stats.setTotalWorkers(int64(cfg.workers))

	return p
}

func (p *pool[In, Out]) Submit(job Job[In]) error {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.stopped {
		return ErrPoolStopped
	}

	select {
	case p.jobs <- job:
		return nil
	default:
		return ErrQueueFull
	}
}

func (p *pool[In, Out]) Results() <-chan Result[Out] {
	return p.results
}

func (p *pool[In, Out]) Stop() {
	p.mu.Lock()
	if !p.stopped {
		p.stopped = true
		close(p.jobs)
	}
	p.mu.Unlock()

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		p.mu.Lock()
		if !p.resultsClosed {
			p.resultsClosed = true
			close(p.results)
		}
		p.mu.Unlock()
	case <-p.ctx.Done():
	}
}

func (p *pool[In, Out]) ForceStop() {
	p.mu.Lock()
	if !p.stopped {
		p.stopped = true
		close(p.jobs)
	}
	p.mu.Unlock()

	p.cancel()
	go func() {
		p.wg.Wait()

		p.mu.Lock()
		if !p.resultsClosed {
			p.resultsClosed = true
			close(p.results)
		}
		p.mu.Unlock()
	}()
}

func (p *pool[In, Out]) Stats() PoolStats {
	stats := p.stats.snapshot()
	stats.WaitingJobs = int64(len(p.jobs))
	return stats
}
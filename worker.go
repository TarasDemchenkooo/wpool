package wpool

import (
	"sync"
	"time"
	"context"
	"log"
)

type workerDeps[In, Out any] struct {
	task Task[In, Out]
	jobs <-chan Job[In]
	results chan<- Result[Out]

	ctx context.Context
	timeout time.Duration

	stats *PoolStats
}

func (w *workerDeps[In, Out]) run(wg *sync.WaitGroup) {
	defer wg.Done()

	for {
		select {
		case <-w.ctx.Done():
			return
		case job, ok := <-w.jobs:
			if !ok {
				return
			}

			select {
			case <-w.ctx.Done():
				return
			default:
			}

			w.stats.workerStarted()
			w.process(job)
			w.stats.workerFinished()
		}
	}
}

func (w *workerDeps[In, Out]) process(job Job[In]) {
	ctx := w.ctx

	if w.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, w.timeout)
		defer cancel()
	}

	out, err := w.task(ctx, job.Payload)

	if err != nil {
		w.stats.jobFailed()
	} else {
		w.stats.jobSucceeded()
	}

	result := Result[Out]{ JobID: job.ID, Value: out, Err: err }

	select {
	case w.results <- result:
	default:
		w.stats.resultDropped()
		log.Printf("wpool: result dropped for job %d", job.ID)
	}
}
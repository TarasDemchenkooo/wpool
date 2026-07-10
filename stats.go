package wpool

import "sync/atomic"

type PoolStats struct {
	TotalWorkers int64
	ActiveWorkers int64

	CompletedJobs int64
	WaitingJobs int64
	FailedJobs int64

	DroppedResults int64
}

func (s *PoolStats) setTotalWorkers(count int64) {
	atomic.StoreInt64(&s.TotalWorkers, count)
}

func (s *PoolStats) workerStarted() {
	atomic.AddInt64(&s.ActiveWorkers, 1)
}

func (s *PoolStats) workerFinished() {
	atomic.AddInt64(&s.ActiveWorkers, -1)
}

func (s *PoolStats) jobSucceeded() {
	atomic.AddInt64(&s.CompletedJobs, 1)
}

func (s *PoolStats) jobFailed() {
	atomic.AddInt64(&s.FailedJobs, 1)
}

func (s *PoolStats) resultDropped() {
	atomic.AddInt64(&s.DroppedResults, 1)
}

func (s *PoolStats) snapshot() PoolStats {
	return PoolStats{
		TotalWorkers: atomic.LoadInt64(&s.TotalWorkers),
		ActiveWorkers: atomic.LoadInt64(&s.ActiveWorkers),
		CompletedJobs: atomic.LoadInt64(&s.CompletedJobs),
		FailedJobs: atomic.LoadInt64(&s.FailedJobs),
		DroppedResults: atomic.LoadInt64(&s.DroppedResults),
	}
}
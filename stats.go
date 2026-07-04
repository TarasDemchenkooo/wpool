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

type poolStats struct {
	totalWorkers atomic.Int64
	activeWorkers atomic.Int64

	completedJobs atomic.Int64
	waitingJobs atomic.Int64
	failedJobs atomic.Int64

	droppedResults atomic.Int64
}

func (s *poolStats) setTotalWorkers(count int64) {
	s.totalWorkers.Store(count)
}

func (s *poolStats) workerStarted() {
	s.waitingJobs.Add(-1)
	s.activeWorkers.Add(1)
}

func (s *poolStats) workerFinished() {
	s.activeWorkers.Add(-1)
}

func (s *poolStats) jobAdded() {
	s.waitingJobs.Add(1)
}

func (s *poolStats) jobSucceeded() {
	s.completedJobs.Add(1)
}

func (s *poolStats) jobFailed() {
	s.failedJobs.Add(1)
}

func (s *poolStats) resultDropped() {
	s.droppedResults.Add(1)
}

func (s *poolStats) snapshot() PoolStats {
	return PoolStats{
		TotalWorkers: s.totalWorkers.Load(),
		ActiveWorkers: s.activeWorkers.Load(),
		CompletedJobs: s.completedJobs.Load(),
		WaitingJobs: s.waitingJobs.Load(),
		FailedJobs: s.failedJobs.Load(),
		DroppedResults: s.droppedResults.Load(),
	}
}
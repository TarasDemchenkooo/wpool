package wpool

import (
	"testing"
	"context"
	"time"
	"errors"
	"sync/atomic"
)

func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		if cond() {
			return
		}

		time.Sleep(2 * time.Millisecond)
	}

	t.Fatalf("condition not met within %s", timeout)
}

func TestSubmitAndReceiveResult(t *testing.T) {
	task := func (_ context.Context, payload int) (int, error) {
		return payload * 2, nil
	}

	p := New[int, int](task, WithWorkersCount(2))
	defer p.Stop()
 
	if err := p.Submit(Job[int]{ ID: 1, Payload: 21 }); err != nil {
		t.Fatalf("Submit returned error: %v", err)
	}
 
	select {
	case res := <-p.Results():
		if res.JobID != 1 {
			t.Errorf("expected JobID 1, got %d", res.JobID)
		}
		if res.Value != 42 {
			t.Errorf("expected Value 42, got %d", res.Value)
		}
		if res.Err != nil {
			t.Errorf("expected no error, got %v", res.Err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for result")
	}
}

func TestTaskError(t *testing.T) {
	wantErr := errors.New("task failed")

	task := func(_ context.Context, payload int) (int, error) {
		return 0, wantErr
	}
 
	p := New[int, int](task, WithWorkersCount(1))
	defer p.Stop()
 
	if err := p.Submit(Job[int]{ ID: 1, Payload: 1 }); err != nil {
		t.Fatalf("Submit returned error: %v", err)
	}
 
	select {
	case res := <-p.Results():
		if !errors.Is(res.Err, wantErr) {
			t.Errorf("expected error %v, got %v", wantErr, res.Err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for result")
	}
 
	waitForCondition(t, time.Second, func() bool {
		return p.Stats().FailedJobs == 1
	})
}

func TestSubmitQueueFull(t *testing.T) {
	block := make(chan struct{})

	task := func(ctx context.Context, payload int) (int, error) {
		<-block
		return payload, nil
	}
 
	p := New[int, int](task, WithWorkersCount(1), WithQueueSize(1))

	defer func() {
		close(block)
		p.Stop()
	}()
 
	if err := p.Submit(Job[int]{ ID: 1 }); err != nil {
		t.Fatalf("job 1 should be accepted: %v", err)
	}

	waitForCondition(t, time.Second, func() bool {
		return p.Stats().ActiveWorkers == 1
	})
 
	if err := p.Submit(Job[int]{ ID: 2 }); err != nil {
		t.Fatalf("job 2 should be accepted (fills queue): %v", err)
	}
 
	err := p.Submit(Job[int]{ ID: 3 })

	if !errors.Is(err, ErrQueueFull) {
		t.Fatalf("expected ErrQueueFull, got %v", err)
	}
}

func TestSubmitAfterStopReturnsErrPoolStopped(t *testing.T) {
	task := func (_ context.Context, payload int) (int, error) {
		return payload * 2, nil
	}
	
	p := New[int, int](task, WithWorkersCount(1))
	p.Stop()
 
	err := p.Submit(Job[int]{ ID: 1, Payload: 1 })

	if !errors.Is(err, ErrPoolStopped) {
		t.Fatalf("expected ErrPoolStopped, got %v", err)
	}
}

func TestStopWaitsForPendingJobs(t *testing.T) {
	var processed atomic.Int64

	task := func(_ context.Context, payload int) (int, error) {
		time.Sleep(20 * time.Millisecond)
		processed.Add(1)
		return payload, nil
	}
 
	p := New[int, int](task, WithWorkersCount(5))
 
	const n = 20

	for i := 0; i < n; i++ {
		if err := p.Submit(Job[int]{ ID: uint64(i), Payload: i }); err != nil {
			t.Fatalf("Submit(%d) failed: %v", i, err)
		}
	}
 
	p.Stop()
 
	if got := processed.Load(); got != n {
		t.Errorf("expected %d jobs processed after Stop returned, got %d", n, got)
	}
}

func TestStatsReflectCompletedAndFailedJobs(t *testing.T) {
	task := func(_ context.Context, payload int) (int, error) {
		if payload % 2 == 0 {
			return payload, nil
		}
		return 0, errors.New("odd input")
	}
 
	p := New[int, int](task, WithWorkersCount(3))
	defer p.Stop()
 
	if got := p.Stats().TotalWorkers; got != 3 {
		t.Fatalf("expected TotalWorkers 3 right after New, got %d", got)
	}
 
	const n = 10

	for i := 0; i < n; i++ {
		if err := p.Submit(Job[int]{ ID: uint64(i), Payload: i }); err != nil {
			t.Fatalf("Submit(%d) failed: %v", i, err)
		}
	}
 
	waitForCondition(t, time.Second, func() bool {
		s := p.Stats()
		return s.CompletedJobs + s.FailedJobs == n
	})
 
	stats := p.Stats()

	if stats.CompletedJobs != 5 {
		t.Errorf("expected 5 completed jobs, got %d", stats.CompletedJobs)
	}

	if stats.FailedJobs != 5 {
		t.Errorf("expected 5 failed jobs, got %d", stats.FailedJobs)
	}

	if stats.WaitingJobs != 0 {
		t.Errorf("expected WaitingJobs 0 after drain, got %d", stats.WaitingJobs)
	}

	if stats.ActiveWorkers != 0 {
		t.Errorf("expected ActiveWorkers 0 once all jobs are drained, got %d", stats.ActiveWorkers)
	}
}
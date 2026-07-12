package wpool

import "errors"

var (
	ErrQueueFull = errors.New("wpool: queue is full")
	ErrPoolStopped = errors.New("wpool: pool is stopped")
)
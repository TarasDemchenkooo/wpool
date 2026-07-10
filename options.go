package wpool

import "time"

type config struct {
	workers int
	queueSize int
	resultsSize int
	timeout time.Duration
}

const (
	defaultWorkers = 1
	defaultQueueSize = 64
	defaultResultsSize = 64
	defaultTimeout = 0
)

func defaultConfig() *config {
	return &config{
		workers: defaultWorkers,
		queueSize: defaultQueueSize,
		resultsSize: defaultResultsSize,
		timeout: defaultTimeout,
	}
}

type Option func(*config)

func WithWorkersCount(count int) Option {
	return func(c *config) {
		if count <= 0 {
			count = defaultWorkers
		}
		c.workers = count
	}
}

func WithQueueSize(size int) Option {
	return func(c *config) {
		if size <= 0 {
			size = defaultQueueSize
		}
		c.queueSize = size
	}
}

func WithResultsSize(size int) Option {
	return func(c *config) {
		if size < 0 {
			size = defaultResultsSize
		}
		c.resultsSize = size
	}
}

func WithTimeout(timeout time.Duration) Option {
	return func(c *config) {
		if timeout < 0 {
			timeout = defaultTimeout
		}
		c.timeout = timeout
	}
}
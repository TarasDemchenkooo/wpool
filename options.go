package wpool

import "time"

type config struct {
	workers int
	queueSize int
	resultsSize int
	timeout time.Duration
}

func defaultConfig() config {
	return config{
		workers: 1,
		queueSize: 64,
		resultsSize: 64,
		timeout: 0,
	}
}

type Option func(*config)

func WithWorkersCount(count int) Option {
	return func(c *config) {
		if count <= 0 {
			count = 1
		}
		c.workers = count
	}
}

func WithQueueSize(size int) Option {
	return func(c *config) {
		if size < 0 {
			size = 0
		}
		c.queueSize = size
	}
}

func WithResultsSize(size int) Option {
	return func(c *config) {
		if size < 0 {
			size = 0
		}
		c.resultsSize = size
	}
}

func WithTimeout(timeout time.Duration) Option {
	return func(c *config) {
		c.timeout = timeout
	}
}
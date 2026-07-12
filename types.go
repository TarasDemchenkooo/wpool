package wpool

import "context"

type Task[In, Out any] func(ctx context.Context, payload In) (Out, error)

type Job[T any] struct {
    ID uint64
    Payload T
}

type Result[T any] struct {
    JobID uint64
    Value T
    Err error
}
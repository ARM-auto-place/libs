package worker

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"
)

type countingReader struct {
	count *atomic.Int64
}

func (r *countingReader) Read(ctx context.Context, n uint64, tx *pgx.Tx) ([]int, error) {
	r.count.Add(1)
	return []int{1}, nil
}

type passthroughProcessor struct{}

func (passthroughProcessor) Process(ctx context.Context, in int, tx *pgx.Tx) (*int, error) {
	out := in
	return &out, nil
}

type noopWriter struct{}

func (noopWriter) Write(ctx context.Context, r int, tx *pgx.Tx) error { return nil }
func (noopWriter) Update(ctx context.Context, r int) error            { return nil }

func TestTickerWorker_SleepSkipsTicks(t *testing.T) {
	reads := &atomic.Int64{}
	params := ReaderWorkerParams{
		Logger:             &log.Logger,
		Ticker:             time.NewTicker(10 * time.Millisecond),
		BatchSize:          1,
		WorkerType:         "w1",
		RunImmediately:     false,
		ContextTimeout:     time.Second,
		ItemProcessTimeout: time.Second,
	}
	tw := NewReaderWorker[int, int](nil, params, nil)
	s := tw.(Sleepable)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go tw.Start(ctx, &countingReader{count: reads}, passthroughProcessor{}, noopWriter{})

	require.Eventually(t, func() bool { return reads.Load() > 0 }, time.Second, 10*time.Millisecond)

	s.Sleep()
	n0 := reads.Load()
	time.Sleep(80 * time.Millisecond)
	require.Equal(t, n0, reads.Load())

	s.WakeUp()
	require.Eventually(t, func() bool { return reads.Load() > n0 }, time.Second, 10*time.Millisecond)
}

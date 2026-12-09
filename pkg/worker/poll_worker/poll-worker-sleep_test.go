package poll_worker

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"

	"github.com/ARM-auto-place/libs/pkg/worker"
)

type countingPoller struct {
	calls *atomic.Int64
}

func (p *countingPoller) Poll(ctx context.Context) ([]Message[int], error) {
	p.calls.Add(1)
	return nil, nil
}
func (p *countingPoller) Commit(ctx context.Context, m Message[int]) error { return nil }
func (p *countingPoller) GetLag(ctx context.Context) (float64, error)      { return 0, nil }
func (p *countingPoller) Shutdown()                                        {}

type nopProc struct{}

func (nopProc) Process(ctx context.Context, v int, tx *pgx.Tx) (*int, error) { o := v; return &o, nil }

type nopW struct{}

func (nopW) Write(ctx context.Context, v int, tx *pgx.Tx) error { return nil }
func (nopW) Update(ctx context.Context, v int) error            { return nil }

func TestPollWorker_SleepSkipsPolling(t *testing.T) {
	calls := &atomic.Int64{}
	pw := NewPollWorker[int, int](&log.Logger, time.Second, 3, nil, "w1")
	s := pw.(worker.Sleepable)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop := make(chan struct{})
	defer close(stop)
	go pw.Start(ctx, stop, &countingPoller{calls: calls}, nopProc{}, nopW{})

	require.Eventually(t, func() bool { return calls.Load() > 0 }, time.Second, 10*time.Millisecond)

	s.Sleep()
	n0 := calls.Load()
	time.Sleep(80 * time.Millisecond)
	require.Equal(t, n0, calls.Load())

	s.WakeUp()
	require.Eventually(t, func() bool { return calls.Load() > n0 }, time.Second, 10*time.Millisecond)
}

package poll_worker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"

	"github.com/ARM-auto-place/libs/pkg/worker"
)

type mutablePoller struct {
	err error
}

func (p *mutablePoller) Poll(context.Context) ([]Message[int], error) { return nil, p.err }
func (p *mutablePoller) Commit(context.Context, Message[int]) error   { return nil }
func (p *mutablePoller) GetLag(context.Context) (float64, error)      { return 0, nil }
func (p *mutablePoller) Shutdown()                                    {}

func TestPollWorker_ConsecutivePollErrorsBecomeCritical(t *testing.T) {
	w := NewPollWorker[int, int](&log.Logger, time.Second, 3, nil, "w").(*pollWorker[int, int])
	poller := &mutablePoller{err: errors.New("kafka unavailable")}
	stop := make(chan struct{})

	for i := 1; i < maxConsecutivePollErrors; i++ {
		err := w.batchTick(context.Background(), stop, poller, nil, nil)
		require.Error(t, err)
		require.NotErrorIs(t, err, worker.ErrCritical, "attempt %d", i)
	}

	err := w.batchTick(context.Background(), stop, poller, nil, nil)
	require.ErrorIs(t, err, worker.ErrCritical)
}

func TestPollWorker_PollErrorsResetAfterSuccess(t *testing.T) {
	w := NewPollWorker[int, int](&log.Logger, time.Second, 3, nil, "w").(*pollWorker[int, int])
	poller := &mutablePoller{err: errors.New("kafka unavailable")}
	stop := make(chan struct{})

	for i := 1; i < maxConsecutivePollErrors; i++ {
		require.Error(t, w.batchTick(context.Background(), stop, poller, nil, nil))
	}

	poller.err = nil
	require.NoError(t, w.batchTick(context.Background(), stop, poller, nil, nil))
	require.Zero(t, w.pollErrors)

	poller.err = errors.New("kafka unavailable")
	for i := 1; i < maxConsecutivePollErrors; i++ {
		require.NotErrorIs(t, w.batchTick(context.Background(), stop, poller, nil, nil), worker.ErrCritical)
	}
	require.ErrorIs(t, w.batchTick(context.Background(), stop, poller, nil, nil), worker.ErrCritical)
}

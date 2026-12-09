package poll_worker

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ARM-auto-place/libs/pkg/metrics"
	"github.com/ARM-auto-place/libs/pkg/worker"
)

type fakeDedupStore struct {
	setValueNXReturns bool
	setValueNXCalled  int
	deletedKeys       []string
}

func (f *fakeDedupStore) SetValueNX(_ context.Context, key string, _ any, _ time.Duration) (bool, error) {
	f.setValueNXCalled++
	return f.setValueNXReturns, nil
}

func (f *fakeDedupStore) DeleteValue(_ context.Context, key string) error {
	f.deletedKeys = append(f.deletedKeys, key)
	return nil
}

type fakeProcessor[Req, Res any] struct {
	processed []Req
	err       error
	nilResult bool
}

func (p *fakeProcessor[Req, Res]) Process(_ context.Context, req Req, _ *pgx.Tx) (*Res, error) {
	p.processed = append(p.processed, req)
	if p.err != nil {
		return nil, p.err
	}
	if p.nilResult {
		return nil, nil
	}
	var res Res
	return &res, nil
}

type fakeWriter[Res any] struct {
	written []Res
	updated []Res
	err     error
}

func (w *fakeWriter[Res]) Write(_ context.Context, res Res, _ *pgx.Tx) error {
	w.written = append(w.written, res)
	return w.err
}

func (w *fakeWriter[Res]) Update(_ context.Context, res Res) error {
	w.updated = append(w.updated, res)
	return nil
}

func newDedupTestWorker(store DedupStore, maxRetries uint64) *pollWorker[string, string] {
	logger := zerolog.New(io.Discard)
	return NewPollWorker[string, string](
		&logger,
		time.Minute,
		maxRetries,
		nil,
		"test",
		WithDedup[string, string](store, func(_ context.Context, req string) (string, error) {
			return req, nil
		}),
	).(*pollWorker[string, string])
}

func testMessage() Message[string] {
	return Message[string]{Payload: "id-1", Metadata: &kgo.Record{}}
}

func TestDedup_NewMessage_Processed(t *testing.T) {
	store := &fakeDedupStore{setValueNXReturns: true}
	w := newDedupTestWorker(store, 1)

	proc := &fakeProcessor[string, string]{}
	wr := &fakeWriter[string]{}

	err := w.tick(context.Background(), proc, wr, testMessage())
	assert.NoError(t, err)
	assert.Equal(t, 1, store.setValueNXCalled)
	assert.Equal(t, []string{"id-1"}, proc.processed)
	assert.Empty(t, store.deletedKeys)
}

func TestDedup_DuplicateMessage_Skipped(t *testing.T) {
	store := &fakeDedupStore{setValueNXReturns: false}
	w := newDedupTestWorker(store, 1)

	proc := &fakeProcessor[string, string]{}
	wr := &fakeWriter[string]{}

	err := w.tick(context.Background(), proc, wr, testMessage())
	assert.NoError(t, err)
	assert.Equal(t, 1, store.setValueNXCalled)
	assert.Empty(t, proc.processed)
	assert.Empty(t, store.deletedKeys)
}

func TestDedup_ResultNil_DeletesKey(t *testing.T) {
	store := &fakeDedupStore{setValueNXReturns: true}
	w := newDedupTestWorker(store, 0)

	proc := &fakeProcessor[string, string]{nilResult: true}
	wr := &fakeWriter[string]{}

	err := w.tick(context.Background(), proc, wr, testMessage())
	assert.NoError(t, err)
	assert.Contains(t, store.deletedKeys, "processed-message:id-1")
}

func TestDedup_WriteError_UpdatesResult(t *testing.T) {
	store := &fakeDedupStore{setValueNXReturns: true}
	w := newDedupTestWorker(store, 0)

	proc := &fakeProcessor[string, string]{}
	wr := &fakeWriter[string]{err: errors.New("write boom")}

	err := w.tick(context.Background(), proc, wr, testMessage())
	assert.Error(t, err)
	// результат не затеняется — Update вызывается даже при ошибке записи
	assert.Equal(t, 1, len(wr.updated))
	assert.Contains(t, store.deletedKeys, "processed-message:id-1")
}

func TestDedup_ProcessingError_DeletesKey(t *testing.T) {
	store := &fakeDedupStore{setValueNXReturns: true}
	w := newDedupTestWorker(store, 0)

	proc := &fakeProcessor[string, string]{err: errors.New("boom")}
	wr := &fakeWriter[string]{}

	err := w.tick(context.Background(), proc, wr, testMessage())
	assert.Error(t, err)
	assert.Contains(t, store.deletedKeys, "processed-message:id-1")
}

func TestDedup_Disabled_ProcessesMessage(t *testing.T) {
	logger := zerolog.New(io.Discard)
	w := NewPollWorker[string, string](
		&logger,
		time.Minute,
		1,
		nil,
		"test",
	).(*pollWorker[string, string])

	proc := &fakeProcessor[string, string]{}
	wr := &fakeWriter[string]{}

	err := w.tick(context.Background(), proc, wr, testMessage())
	assert.NoError(t, err)
	assert.Equal(t, []string{"id-1"}, proc.processed)
}

type fakeSetProcessed struct {
	returns bool
	err     error
	keys    []string
	calls   int
}

func (f *fakeSetProcessed) mark(_ context.Context, _ pgx.Tx, key string) (bool, error) {
	f.calls++
	f.keys = append(f.keys, key)
	return f.returns, f.err
}

// recordingMetrics считает вызовы IncProcessedCount, остальное — no-op.
type recordingMetrics struct {
	metrics.NoopWorkerMetrics
	processedCount int
}

func (m *recordingMetrics) IncProcessedCount(string) { m.processedCount++ }

func newDedupTxTestWorker(sp *fakeSetProcessed, tx pgx.Tx, maxRetries uint64, opts ...PollWorkerOption[string, string]) *pollWorker[string, string] {
	logger := zerolog.New(io.Discard)
	all := []PollWorkerOption[string, string]{
		WithDedupTx[string, string](sp.mark, func(_ context.Context, req string) (string, error) {
			return req, nil
		}),
	}
	if tx != nil {
		all = append(all, WithGetTransaction[string, string](func(_ context.Context, _ bool) (pgx.Tx, error) {
			return tx, nil
		}))
	}
	return NewPollWorker[string, string](
		&logger,
		time.Minute,
		maxRetries,
		nil,
		"test",
		append(all, opts...)...,
	).(*pollWorker[string, string])
}

func TestDedupTx_NewMessage_Processed(t *testing.T) {
	sp := &fakeSetProcessed{returns: true}
	tx := &fakeTx{}
	w := newDedupTxTestWorker(sp, tx, 1)

	proc := &fakeProcessor[string, string]{}
	wr := &fakeWriter[string]{}

	err := w.tick(context.Background(), proc, wr, testMessage())
	assert.NoError(t, err)
	assert.Equal(t, 1, sp.calls)
	assert.Equal(t, []string{"id-1"}, proc.processed)
	assert.Equal(t, 1, len(wr.written))
	assert.True(t, tx.committed)
}

func TestDedupTx_Duplicate_SkipsProcessAndWrite_CommitsOffset(t *testing.T) {
	sp := &fakeSetProcessed{returns: false}
	tx := &fakeTx{}
	w := newDedupTxTestWorker(sp, tx, 1)
	m := &recordingMetrics{}
	w.metrics = m

	proc := &fakeProcessor[string, string]{}
	wr := &fakeWriter[string]{}

	err := w.tick(context.Background(), proc, wr, testMessage())
	assert.NoError(t, err) // nil ⇒ batchTick продолжает на коммит офсета в Kafka
	assert.Equal(t, 1, sp.calls)
	assert.Empty(t, proc.processed)
	assert.Empty(t, wr.written)
	assert.Equal(t, 0, m.processedCount, "IncProcessedCount не должен расти для дубликата")
	assert.True(t, tx.rolledBack) // пустая tx откачена defer'ом
	assert.False(t, tx.committed)
}

func TestDedupTx_KeyPrefixedWithWorkerName(t *testing.T) {
	sp := &fakeSetProcessed{returns: true}
	tx := &fakeTx{}
	w := newDedupTxTestWorker(sp, tx, 1)

	err := w.tick(context.Background(), &fakeProcessor[string, string]{}, &fakeWriter[string]{}, testMessage())

	assert.NoError(t, err)
	assert.Equal(t, []string{"test:id-1"}, sp.keys)
	assert.NotContains(t, sp.keys[0], "processed-message:")
}

func TestDedupTx_ProcessError_MarkRollsBackWithTx(t *testing.T) {
	sp := &fakeSetProcessed{returns: true}
	tx := &fakeTx{}
	// store добавляется ПОСЛЕ WithDedupTx (через opts): если бы tx-путь
	// ошибочно вызвал deleteDedupKey, ключ попал бы в store.deletedKeys
	store := &fakeDedupStore{setValueNXReturns: true}
	w := newDedupTxTestWorker(sp, tx, 0, WithDedup[string, string](store, func(_ context.Context, req string) (string, error) {
		return req, nil
	}))

	proc := &fakeProcessor[string, string]{err: errors.New("boom")}
	wr := &fakeWriter[string]{}

	err := w.tick(context.Background(), proc, wr, testMessage())
	assert.Error(t, err)
	assert.True(t, tx.rolledBack) // метка откачена вместе с tx
	assert.False(t, tx.committed)
	assert.Equal(t, 1, sp.calls)
	assert.Empty(t, store.deletedKeys)     // tx-путь не трогает Redis-ключи
	assert.Zero(t, store.setValueNXCalled) // и не помечает через SetValueNX
}

func TestDedupTx_ResultNil_CommitsTx(t *testing.T) {
	sp := &fakeSetProcessed{returns: true}
	tx := &fakeTx{}
	w := newDedupTxTestWorker(sp, tx, 1)

	proc := &fakeProcessor[string, string]{nilResult: true}
	wr := &fakeWriter[string]{}

	err := w.tick(context.Background(), proc, wr, testMessage())
	assert.NoError(t, err)
	assert.True(t, tx.committed) // сайд-эффекты Process сохраняются — не rollback
	assert.Empty(t, wr.written)
	assert.Equal(t, 1, sp.calls)
}

func TestDedupTx_NoTransaction_ReturnsError(t *testing.T) {
	sp := &fakeSetProcessed{returns: true}
	w := newDedupTxTestWorker(sp, nil, 0) // без WithGetTransaction

	proc := &fakeProcessor[string, string]{}

	err := w.tick(context.Background(), proc, &fakeWriter[string]{}, testMessage())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "WithDedupTx requires WithGetTransaction")
	assert.Empty(t, proc.processed)
	assert.Zero(t, sp.calls)
}

func TestDedup_OptionsMutuallyExclusive(t *testing.T) {
	for _, order := range []string{"dedup_then_dedupTx", "dedupTx_then_dedup"} {
		t.Run(order, func(t *testing.T) {
			store := &fakeDedupStore{setValueNXReturns: true}
			sp := &fakeSetProcessed{returns: true}
			tx := &fakeTx{}
			logger := zerolog.New(io.Discard)

			dedupOpt := WithDedup[string, string](store, func(_ context.Context, req string) (string, error) {
				return req, nil
			})
			dedupTxOpt := WithDedupTx[string, string](sp.mark, func(_ context.Context, req string) (string, error) {
				return req, nil
			})
			txOpt := WithGetTransaction[string, string](func(_ context.Context, _ bool) (pgx.Tx, error) {
				return tx, nil
			})

			opts := []PollWorkerOption[string, string]{dedupOpt, dedupTxOpt, txOpt}
			if order == "dedupTx_then_dedup" {
				opts = []PollWorkerOption[string, string]{dedupTxOpt, dedupOpt, txOpt}
			}

			w := NewPollWorker[string, string](&logger, time.Minute, 1, nil, "test", opts...).(*pollWorker[string, string])
			proc := &fakeProcessor[string, string]{}
			wr := &fakeWriter[string]{}

			err := w.tick(context.Background(), proc, wr, testMessage())
			assert.NoError(t, err)
			assert.Zero(t, store.setValueNXCalled) // Redis-путь не сработал
			assert.Equal(t, 1, sp.calls)           // tx-путь всегда выигрывает
			assert.Equal(t, []string{"id-1"}, proc.processed)
		})
	}
}

var _ worker.Processor[string, string] = (*fakeProcessor[string, string])(nil)
var _ worker.Writer[string] = (*fakeWriter[string])(nil)
var _ DedupStore = (*fakeDedupStore)(nil)

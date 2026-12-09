package poll_worker

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// PollWorkerOption конфигурирует PollWorker перед возвратом из NewPollWorker.
type PollWorkerOption[Req, Res any] func(*pollWorker[Req, Res])

// WithDedup включает дедупликацию сообщений Kafka. keyFunc вызывается для
// каждого сообщения и возвращает ключ дедупликации; если ключ уже помечен как
// обработанный, сообщение пропускается. dedupStore используется для атомарной
// пометки обработанных сообщений.
func WithDedup[Req, Res any](
	dedupStore DedupStore,
	keyFunc func(ctx context.Context, msg Req) (string, error),
) PollWorkerOption[Req, Res] {
	return func(w *pollWorker[Req, Res]) {
		w.dedupStore = dedupStore
		w.dedupKeyFunc = keyFunc
	}
}

// WithDedupTx включает дедупликацию с пометкой в той же транзакции pgx, что и
// эффект сообщения (обычно PgMarkProcessed): метка коммитится вместе с
// обработкой и откачивается вместе с ней — без TTL и отдельного хранилища.
// Требует WithGetTransaction. Имеет приоритет над WithDedup независимо от
// порядка опций.
func WithDedupTx[Req, Res any, Key ~string](
	setProcessed func(ctx context.Context, tx pgx.Tx, key Key) (bool, error),
	keyFunc func(ctx context.Context, msg Req) (Key, error),
) PollWorkerOption[Req, Res] {
	return func(w *pollWorker[Req, Res]) {
		w.setProcessed = func(ctx context.Context, tx pgx.Tx, key string) (bool, error) {
			return setProcessed(ctx, tx, Key(key))
		}
		w.dedupKeyFunc = func(ctx context.Context, msg Req) (string, error) {
			key, err := keyFunc(ctx, msg)
			if err != nil {
				return "", err
			}
			return string(key), nil
		}
		w.dedupStore = nil
	}
}

// WithGetTransaction задаёт фабрику транзакции pgx: на каждое сообщение
// открывается своя транзакция, коммитится после успешной записи результата.
// Если опция не передана — воркер работает без транзакции.
func WithGetTransaction[Req, Res any](
	getTransaction func(ctx context.Context, isMaster bool) (pgx.Tx, error),
) PollWorkerOption[Req, Res] {
	return func(w *pollWorker[Req, Res]) {
		w.getTransaction = getTransaction
	}
}

// WithRetry задаёт продюсер Kafka и топик, в который отправляются упавшие
// сообщения (retry-топик) после исчерпания попыток обработки. Если опция не
// передана — упавшие сообщения не отправляются в retry.
func WithRetry[Req, Res any](
	producer Producer,
	topic string,
) PollWorkerOption[Req, Res] {
	return func(w *pollWorker[Req, Res]) {
		w.kafkaProducer = producer
		w.kafkaProducerTopic = topic
	}
}

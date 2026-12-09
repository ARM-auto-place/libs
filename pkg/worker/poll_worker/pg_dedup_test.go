package poll_worker

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ARM-auto-place/libs/pkg/test_containers/postgresql"
)

// postgres_container.go ждёт database/sql драйвер с именем "postgres"
// (как у lib/pq), которого в графе модулей нет — регистрируем под этим
// именем драйвер pgx stdlib, иначе wait.ForSQL в SetupPostgres всегда падает.
func init() {
	sql.Register("postgres", stdlib.GetDefaultDriver())
}

type fakeTx struct {
	pgx.Tx
	tag        pgconn.CommandTag
	err        error
	committed  bool
	rolledBack bool
}

func (f *fakeTx) Exec(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
	return f.tag, f.err
}

func (f *fakeTx) Commit(context.Context) error {
	f.committed = true
	return nil
}

func (f *fakeTx) Rollback(context.Context) error {
	f.rolledBack = true
	return nil
}

func TestPgMarkProcessed_Inserted_ReturnsTrue(t *testing.T) {
	inserted, err := PgMarkProcessed(context.Background(), &fakeTx{tag: pgconn.NewCommandTag("INSERT 0 1")}, "key-1")

	assert.NoError(t, err)
	assert.True(t, inserted)
}

func TestPgMarkProcessed_Duplicate_ReturnsFalse(t *testing.T) {
	inserted, err := PgMarkProcessed(context.Background(), &fakeTx{tag: pgconn.NewCommandTag("INSERT 0 0")}, "key-1")

	assert.NoError(t, err)
	assert.False(t, inserted)
}

func TestPgMarkProcessed_ExecError_ReturnsError(t *testing.T) {
	execErr := errors.New("boom")

	inserted, err := PgMarkProcessed(context.Background(), &fakeTx{err: execErr}, "key-1")

	assert.ErrorIs(t, err, execErr)
	assert.False(t, inserted)
}

func TestPgMarkProcessed_NamedStringKey(t *testing.T) {
	type dedupKey string

	inserted, err := PgMarkProcessed(context.Background(), &fakeTx{tag: pgconn.NewCommandTag("INSERT 0 1")}, dedupKey("key-1"))

	assert.NoError(t, err)
	assert.True(t, inserted)
}

// DDL из миграции Task 3; testcontainer поднимает пустую базу, поэтому
// схема logs создаётся тестом.
const processedMessagesDDL = `CREATE TABLE IF NOT EXISTS logs.processed_messages (key text PRIMARY KEY, created_at timestamptz NOT NULL DEFAULT now())`

func TestPgMarkProcessed_Integration(t *testing.T) {
	ctx := context.Background()

	cfg := postgresql.NewTestConfig()
	container, pool, _, err := postgresql.SetupPostgres(ctx, &cfg)
	if err != nil {
		t.Skipf("postgres testcontainer unavailable (no Docker?): %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
		_ = container.Terminate(ctx)
	})

	_, err = pool.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS logs")
	require.NoError(t, err)
	_, err = pool.Exec(ctx, processedMessagesDDL)
	require.NoError(t, err)

	const key = "integration-key"

	tx1, err := pool.Begin(ctx)
	require.NoError(t, err)
	inserted, err := PgMarkProcessed(ctx, tx1, key)
	require.NoError(t, err)
	assert.True(t, inserted)
	require.NoError(t, tx1.Commit(ctx))

	tx2, err := pool.Begin(ctx)
	require.NoError(t, err)
	inserted, err = PgMarkProcessed(ctx, tx2, key)
	require.NoError(t, err)
	assert.False(t, inserted)
	require.NoError(t, tx2.Commit(ctx))

	_, err = pool.Exec(ctx, "TRUNCATE logs.processed_messages")
	require.NoError(t, err)

	tx3, err := pool.Begin(ctx)
	require.NoError(t, err)
	inserted, err = PgMarkProcessed(ctx, tx3, key)
	require.NoError(t, err)
	assert.True(t, inserted)
	require.NoError(t, tx3.Commit(ctx))
}

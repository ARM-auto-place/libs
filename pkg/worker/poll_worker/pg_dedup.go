package poll_worker

import (
	"context"

	"github.com/jackc/pgx/v5"
)

const markProcessedSQL = `INSERT INTO logs.processed_messages (key) VALUES ($1) ON CONFLICT (key) DO NOTHING`

// PgMarkProcessed marks the message key as processed inside the given
// transaction. It returns true when the row was inserted (new message) and
// false when the key already exists (duplicate).
func PgMarkProcessed[Key ~string](ctx context.Context, tx pgx.Tx, key Key) (bool, error) {
	tag, err := tx.Exec(ctx, markProcessedSQL, string(key))
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

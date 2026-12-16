// Package schema creates the tables used by the engine, ledger and simulated
// provider.
package schema

import (
	"context"
	_ "embed"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var SQL string

// Apply creates all tables if they do not exist. Run it once per database
// (tallyflow migrate), never from workers: CREATE INDEX IF NOT EXISTS takes
// a SHARE lock on the table even when the index already exists, so it waits
// behind any open writing transaction and every later writer queues behind
// it (see TestApplyQueuesBehindOpenWriters).
func Apply(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, SQL)
	return err
}

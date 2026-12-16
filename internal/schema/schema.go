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

// Apply creates all tables if they do not exist.
func Apply(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, SQL)
	return err
}

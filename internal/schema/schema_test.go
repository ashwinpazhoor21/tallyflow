package schema_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"tallyflow/internal/schema"
	"tallyflow/internal/testdb"
)

func TestMain(m *testing.M) { testdb.Main(m) }

func TestApplyIsRepeatable(t *testing.T) {
	pool := testdb.Pool(t) // already applied once
	if err := schema.Apply(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
}

// Why workers must not run Apply on start: even with every object already
// present, CREATE INDEX IF NOT EXISTS waits for a SHARE lock behind any open
// writing transaction (and later writers then queue behind it). Found while
// diagnosing slow recoveries in the fault benchmark.
func TestApplyQueuesBehindOpenWriters(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	// A worker mid-transaction on the task table (e.g. paused inside a commit).
	if _, err := tx.Exec(ctx, `UPDATE tasks SET claims = claims + 1`); err != nil {
		t.Fatal(err)
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SET lock_timeout = '200ms'`); err != nil {
		t.Fatal(err)
	}
	_, err = conn.Exec(ctx, schema.SQL)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "55P03" {
		t.Fatalf("Apply with an open writer: err = %v, want lock_not_available (55P03)", err)
	}
	conn.Exec(ctx, `RESET lock_timeout`)
}

// Package testdb gives each test a fresh database with the schema applied,
// on one throwaway cluster per test binary (see pgtest).
package testdb

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"tallyflow/internal/pgtest"
	"tallyflow/internal/schema"
)

var cluster *pgtest.Cluster

// Main starts the cluster, runs the tests and stops the cluster.
func Main(m *testing.M) {
	c, err := pgtest.Start(pgtest.Options{Settings: map[string]string{"fsync": "off"}})
	if err != nil {
		fmt.Fprintln(os.Stderr, "testdb:", err)
		os.Exit(1)
	}
	cluster = c
	code := m.Run()
	if err := c.Stop(); err != nil {
		fmt.Fprintln(os.Stderr, "testdb: stop:", err)
	}
	os.Exit(code)
}

// DSN creates a fresh database with the schema and returns its DSN.
func DSN(t testing.TB) string {
	t.Helper()
	ctx := context.Background()
	dsn, err := cluster.Fresh(ctx, "t")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := schema.Apply(ctx, pool); err != nil {
		t.Fatal(err)
	}
	return dsn
}

// Pool returns a pool on a fresh database, closed when the test ends.
func Pool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// Command tallyflow creates the schema, runs a worker process, or runs the
// history checker.
//
//	tallyflow migrate --dsn postgres://...
//	tallyflow worker --dsn postgres://... --id w1
//	tallyflow check  --dsn postgres://...
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"tallyflow/internal/checker"
	"tallyflow/internal/engine"
	"tallyflow/internal/ledger"
	"tallyflow/internal/provider"
	"tallyflow/internal/saga"
	"tallyflow/internal/schema"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: tallyflow migrate|worker|check [flags]")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "worker":
		err = worker(os.Args[2:])
	case "check":
		err = check(os.Args[2:])
	case "migrate":
		err = migrate(os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "tallyflow:", err)
		os.Exit(1)
	}
}

func worker(args []string) error {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	dsn := fs.String("dsn", os.Getenv("TALLYFLOW_DSN"), "Postgres DSN")
	id := fs.String("id", "", "worker id (default: host-pid)")
	conc := fs.Int("concurrency", 8, "workflows run at once")
	lease := fs.Duration("lease", time.Second, "lease length; heartbeats renew it every lease/3")
	poll := fs.Duration("poll", 20*time.Millisecond, "idle poll interval")
	failBefore := fs.Float64("fail-before", 0, "provider: chance a call fails before it is applied")
	failAfter := fs.Float64("fail-after", 0, "provider: chance a call is applied but its response is lost")
	minLat := fs.Duration("min-latency", 0, "provider: minimum simulated latency")
	maxLat := fs.Duration("max-latency", 0, "provider: maximum simulated latency")
	unsafeKeys := fs.Bool("unsafe-idempotency-keys", false, "NEGATIVE CONTROL ONLY: change idempotency keys on every attempt")
	fs.Parse(args)
	if *id == "" {
		host, _ := os.Hostname()
		*id = fmt.Sprintf("%s-%d", host, os.Getpid())
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	cfg, err := pgxpool.ParseConfig(*dsn)
	if err != nil {
		return err
	}
	cfg.MaxConns = int32(*conc*2 + 4)
	engine.ConfigurePool(cfg, *lease)
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer pool.Close()
	// Workers never run DDL: CREATE INDEX IF NOT EXISTS takes a SHARE lock
	// even when the index exists, so a restarting worker would queue every
	// other worker's writes behind any open transaction. Run
	// "tallyflow migrate" once instead.
	var ready bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('tasks') IS NOT NULL`).Scan(&ready); err != nil {
		return err
	}
	if !ready {
		return fmt.Errorf("schema missing: run 'tallyflow migrate' first")
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, nil)).With("worker", *id)
	deps := saga.Deps{
		Provider: &provider.Provider{Pool: pool, FailBefore: *failBefore, FailAfter: *failAfter, MinLatency: *minLat, MaxLatency: *maxLat},
		Ledger: &ledger.Ledger{Pool: pool, OnRetry: func(err error) {
			log.Info("ledger transaction retried", "event", "ledger_retry", "err", err)
		}},
	}
	reg := engine.NewRegistry()
	saga.Register(reg, deps)
	saga.RegisterSlow(reg, deps)
	w := &engine.Worker{Store: &engine.Store{Pool: pool}, Registry: reg, ID: *id, Concurrency: *conc,
		Lease: *lease, Poll: *poll, Log: log, UnsafeIdempotencyKeys: *unsafeKeys}
	log.Info("worker started", "event", "started", "concurrency", *conc, "lease", *lease)
	err = w.Run(ctx)
	log.Info("worker stopped", "event", "stopped", "ledger_retries", deps.Ledger.Retries.Load())
	return err
}

func migrate(args []string) error {
	fs := flag.NewFlagSet("migrate", flag.ExitOnError)
	dsn := fs.String("dsn", os.Getenv("TALLYFLOW_DSN"), "Postgres DSN")
	fs.Parse(args)
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, *dsn)
	if err != nil {
		return err
	}
	defer pool.Close()
	return schema.Apply(ctx, pool)
}

func check(args []string) error {
	fs := flag.NewFlagSet("check", flag.ExitOnError)
	dsn := fs.String("dsn", os.Getenv("TALLYFLOW_DSN"), "Postgres DSN")
	fs.Parse(args)
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, *dsn)
	if err != nil {
		return err
	}
	defer pool.Close()
	r, err := checker.Check(ctx, pool, nil)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	enc.Encode(r)
	if !r.OK() {
		return fmt.Errorf("checker found problems")
	}
	return nil
}

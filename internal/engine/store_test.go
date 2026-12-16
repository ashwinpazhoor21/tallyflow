package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"tallyflow/internal/testdb"
)

func TestMain(m *testing.M) { testdb.Main(m) }

func newStore(t *testing.T) (*Store, *pgxpool.Pool) {
	pool := testdb.Pool(t)
	return &Store{Pool: pool}, pool
}

// expire forces a lease to lapse without waiting for it.
func expire(t *testing.T, pool *pgxpool.Pool, id string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `UPDATE tasks SET visible_at = now() - interval '1 second' WHERE workflow_id = $1`, id); err != nil {
		t.Fatal(err)
	}
}

func mustSubmit(t *testing.T, s *Store, id string) {
	t.Helper()
	if _, err := s.Submit(context.Background(), id, "test", map[string]int{"n": 1}); err != nil {
		t.Fatal(err)
	}
}

func TestSubmitIsIdempotent(t *testing.T) {
	s, pool := newStore(t)
	ctx := context.Background()
	for i := range 3 {
		created, err := s.Submit(ctx, "wf-1", "test", map[string]int{"n": i})
		if err != nil || created != (i == 0) {
			t.Fatalf("submit %d: created=%v err=%v", i, created, err)
		}
	}
	var n int
	pool.QueryRow(ctx, `SELECT count(*) FROM history WHERE workflow_id = 'wf-1'`).Scan(&n)
	if n != 1 {
		t.Fatalf("history rows = %d, want 1", n)
	}
}

// Many concurrent claimers must never hand the same task to two of them.
func TestConcurrentClaimsNeverOverlap(t *testing.T) {
	s, _ := newStore(t)
	ctx := context.Background()
	const n = 300
	for i := range n {
		mustSubmit(t, s, fmt.Sprintf("wf-%03d", i))
	}
	var mu sync.Mutex
	got := map[string]int{}
	var wg sync.WaitGroup
	for w := range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				cl, err := s.Claim(ctx, fmt.Sprintf("w%d", w), time.Minute, 7)
				if err != nil {
					t.Error(err)
					return
				}
				if len(cl) == 0 {
					return
				}
				mu.Lock()
				for _, c := range cl {
					got[c.WorkflowID]++
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(got) != n {
		t.Fatalf("claimed %d distinct tasks, want %d", len(got), n)
	}
	for id, k := range got {
		if k != 1 {
			t.Fatalf("%s claimed %d times", id, k)
		}
	}
}

func TestLeaseHidesTaskUntilExpiry(t *testing.T) {
	s, pool := newStore(t)
	ctx := context.Background()
	mustSubmit(t, s, "wf")
	a, _ := s.Claim(ctx, "A", time.Minute, 1)
	if len(a) != 1 || a[0].Token != 1 {
		t.Fatalf("A claim = %+v", a)
	}
	if b, _ := s.Claim(ctx, "B", time.Minute, 1); len(b) != 0 {
		t.Fatalf("B claimed a leased task: %+v", b)
	}
	expire(t, pool, "wf")
	b, _ := s.Claim(ctx, "B", time.Minute, 1)
	if len(b) != 1 || b[0].Token != 2 {
		t.Fatalf("B claim after expiry = %+v, want token 2", b)
	}
}

func TestHeartbeatKeepsLease(t *testing.T) {
	s, _ := newStore(t)
	ctx := context.Background()
	mustSubmit(t, s, "wf")
	lease := 300 * time.Millisecond
	a, _ := s.Claim(ctx, "A", lease, 1)
	for range 6 {
		time.Sleep(100 * time.Millisecond)
		if err := s.Heartbeat(ctx, "wf", a[0].Token, lease); err != nil {
			t.Fatal(err)
		}
		if b, _ := s.Claim(ctx, "B", lease, 1); len(b) != 0 {
			t.Fatal("B claimed a task whose lease was being renewed")
		}
	}
}

// The paused-worker case. A claims, then stalls (GC pause, SIGSTOP, network
// partition) past its lease. B claims and makes progress. When A wakes, every
// write it attempts must be rejected, even though A still believes it holds
// the lease.
func TestPausedWorkerIsFenced(t *testing.T) {
	s, pool := newStore(t)
	ctx := context.Background()
	mustSubmit(t, s, "wf")
	lease := time.Minute
	a, _ := s.Claim(ctx, "A", lease, 1)
	expire(t, pool, "wf") // A is "paused" here
	b, _ := s.Claim(ctx, "B", lease, 1)
	if len(b) != 1 || b[0].Token != a[0].Token+1 {
		t.Fatalf("B claim = %+v", b)
	}

	// A wakes before B has written anything: still rejected.
	if _, _, err := s.Append(ctx, "wf", a[0].Token, "A", lease, Event{Seq: 2, Kind: StepCompleted, Name: "charge"}, nil); !errors.Is(err, ErrFenced) {
		t.Fatalf("A append before B wrote: err = %v, want ErrFenced", err)
	}
	if _, _, err := s.Append(ctx, "wf", b[0].Token, "B", lease, Event{Seq: 2, Kind: StepCompleted, Name: "charge"}, nil); err != nil {
		t.Fatalf("B append: %v", err)
	}
	// A tries every kind of write.
	if _, _, err := s.Append(ctx, "wf", a[0].Token, "A", lease, Event{Seq: 3, Kind: StepCompleted, Name: "next"}, nil); !errors.Is(err, ErrFenced) {
		t.Fatalf("A append: %v", err)
	}
	if err := s.Heartbeat(ctx, "wf", a[0].Token, lease); !errors.Is(err, ErrFenced) {
		t.Fatalf("A heartbeat: %v", err)
	}
	if err := s.Release(ctx, "wf", a[0].Token, time.Hour); !errors.Is(err, ErrFenced) {
		t.Fatalf("A release: %v", err)
	}
	if err := s.Finish(ctx, "wf", a[0].Token, "A", Event{Seq: 3, Kind: WorkflowCompleted}); !errors.Is(err, ErrFenced) {
		t.Fatalf("A finish: %v", err)
	}
	h, _ := s.History(ctx, "wf")
	if len(h) != 2 || h[1].WorkerID != "B" {
		t.Fatalf("history = %+v, want WorkflowStarted + B's step", h)
	}
}

// A lease that lapsed with nobody else claiming is still safe to use: the
// token is unchanged, so no other worker can have done the work.
func TestExpiredButUnclaimedLeaseStillCommits(t *testing.T) {
	s, pool := newStore(t)
	ctx := context.Background()
	mustSubmit(t, s, "wf")
	a, _ := s.Claim(ctx, "A", time.Minute, 1)
	expire(t, pool, "wf")
	if _, _, err := s.Append(ctx, "wf", a[0].Token, "A", time.Minute, Event{Seq: 2, Kind: StepCompleted, Name: "x"}, nil); err != nil {
		t.Fatalf("append: %v", err)
	}
}

// The history primary key is a second, independent guard: event N can be
// written once, whatever the token says.
func TestHistoryPrimaryKeyRejectsSecondEventAtSameSeq(t *testing.T) {
	s, _ := newStore(t)
	ctx := context.Background()
	mustSubmit(t, s, "wf")
	a, _ := s.Claim(ctx, "A", time.Minute, 1)
	ev := Event{Seq: 2, Kind: StepCompleted, Name: "x"}
	if _, _, err := s.Append(ctx, "wf", a[0].Token, "A", time.Minute, ev, nil); err != nil {
		t.Fatal(err)
	}
	_, _, err := s.Append(ctx, "wf", a[0].Token, "A", time.Minute, ev, nil)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
		t.Fatalf("second append at seq 2: err = %v, want unique violation", err)
	}
}

// --- end to end, in process -------------------------------------------------

type counterIn struct{ Sleep time.Duration }

func quietWorker(s *Store, r *Registry, id string, lease time.Duration) *Worker {
	return &Worker{Store: s, Registry: r, ID: id, Concurrency: 8, Lease: lease, Poll: 5 * time.Millisecond,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

// effects counts applied side effects per idempotency key, the way a real
// downstream service would dedupe.
func effect(ctx context.Context, pool *pgxpool.Pool, key string) error {
	_, err := pool.Exec(ctx, `INSERT INTO provider_ops (idempotency_key, payment_id, op, amount, status) VALUES ($1, '', 'test', 0, 'ok') ON CONFLICT DO NOTHING`, key)
	return err
}

func TestWorkersRunWorkflowsWithTimersAndRetries(t *testing.T) {
	s, pool := newStore(t)
	ctx := context.Background()
	var flaky atomic.Int64
	r := NewRegistry()
	Register(r, "test", func(c *Context, in counterIn) (int, error) {
		sum := 0
		for _, name := range []string{"one", "two"} {
			n, err := Step(c, name, func(a Activity) (int, error) {
				return 1, effect(a, pool, a.IdempotencyKey)
			})
			if err != nil {
				return 0, err
			}
			sum += n
		}
		c.Sleep("pause", in.Sleep)
		n, err := Step(c, "flaky", func(a Activity) (int, error) {
			if a.Attempt < 3 { // fail twice, then succeed
				flaky.Add(1)
				return 0, errors.New("transient")
			}
			return 1, effect(a, pool, a.IdempotencyKey)
		}, RetryPolicy{MaxAttempts: 5, Base: 20 * time.Millisecond, Max: 100 * time.Millisecond})
		return sum + n, err
	})
	const n = 40
	start := time.Now()
	for i := range n {
		if _, err := s.Submit(ctx, fmt.Sprintf("wf-%d", i), "test", counterIn{Sleep: 200 * time.Millisecond}); err != nil {
			t.Fatal(err)
		}
	}
	wctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for i := range 3 {
		wg.Add(1)
		go func() { defer wg.Done(); quietWorker(s, r, fmt.Sprintf("w%d", i), time.Second).Run(wctx) }()
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		var done int
		pool.QueryRow(ctx, `SELECT count(*) FROM workflows WHERE status = 'completed'`).Scan(&done)
		if done == n {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d/%d workflows completed", done, n)
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	wg.Wait()
	if time.Since(start) < 200*time.Millisecond {
		t.Fatal("finished before the timer could have fired")
	}
	var effects, attemptFails, early int
	pool.QueryRow(ctx, `SELECT count(*) FROM provider_ops`).Scan(&effects)
	pool.QueryRow(ctx, `SELECT count(*) FROM history WHERE kind = 'StepAttemptFailed'`).Scan(&attemptFails)
	// A timer must never fire before its fire_at.
	pool.QueryRow(ctx, `
		SELECT count(*) FROM history f JOIN history s
		  ON s.workflow_id = f.workflow_id AND s.kind = 'TimerStarted' AND f.kind = 'TimerFired' AND s.name = f.name
		WHERE f.created_at < (s.payload->>'fire_at')::timestamptz`).Scan(&early)
	if effects != 3*n || attemptFails != 2*n || early != 0 {
		t.Fatalf("effects=%d (want %d) attemptFails=%d (want %d) earlyTimers=%d", effects, 3*n, attemptFails, 2*n, early)
	}
	var res int
	st, raw, _, err := s.WorkflowStatus(ctx, "wf-0")
	if err != nil || st != "completed" || string(raw) != "3" {
		t.Fatalf("wf-0: %s %s %v %d", st, raw, err, res)
	}
}

func TestNonDeterministicWorkflowIsBlocked(t *testing.T) {
	s, pool := newStore(t)
	ctx := context.Background()
	mustSubmit(t, s, "wf")
	cl, _ := s.Claim(ctx, "A", time.Minute, 1)
	s.Append(ctx, "wf", cl[0].Token, "A", time.Minute, Event{Seq: 2, Kind: StepCompleted, Name: "old-step", Payload: []byte(`1`)}, nil)
	expire(t, pool, "wf")
	// New code renamed the step: replay must refuse to continue.
	r := NewRegistry()
	Register(r, "test", func(c *Context, _ map[string]int) (int, error) {
		return Step(c, "new-step", func(Activity) (int, error) { return 1, nil })
	})
	w := quietWorker(s, r, "B", time.Minute)
	cl, _ = s.Claim(ctx, "B", time.Minute, 1)
	w.RunTask(ctx, cl[0])
	st, _, errText, _ := s.WorkflowStatus(ctx, "wf")
	if st != "blocked" {
		t.Fatalf("status = %s (%s), want blocked", st, errText)
	}
	h, _ := s.History(ctx, "wf")
	if len(h) != 2 {
		t.Fatalf("history grew to %d events", len(h))
	}
}

// A worker stalled in the middle of a commit transaction holds the task's
// row lock. Without a server-side timeout, SKIP LOCKED claimers skip the row
// forever, lease or no lease. ConfigurePool's idle-in-transaction timeout
// ends the stalled session and frees the workflow.
func TestStalledTransactionDoesNotStrandWorkflow(t *testing.T) {
	for _, withTimeout := range []bool{false, true} {
		t.Run(fmt.Sprintf("timeout=%v", withTimeout), func(t *testing.T) {
			ctx := context.Background()
			dsn := testdb.DSN(t)
			s := &Store{Pool: mustPool(t, dsn, 0)}
			mustSubmit(t, s, "wf")
			lease := 300 * time.Millisecond
			var aPool *pgxpool.Pool
			if withTimeout {
				aPool = mustPool(t, dsn, lease)
			} else {
				aPool = mustPool(t, dsn, 0)
			}
			a := &Store{Pool: aPool}
			cl, _ := a.Claim(ctx, "A", lease, 1)
			// A starts its commit, takes the row lock in fence(), then stalls.
			tx, err := aPool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx)
			if _, err := fence(ctx, tx, "wf", cl[0].Token, lease, nil); err != nil {
				t.Fatal(err)
			}
			time.Sleep(3 * lease) // well past lease expiry
			b, err := s.Claim(ctx, "B", lease, 1)
			if err != nil {
				t.Fatal(err)
			}
			if withTimeout && len(b) != 1 {
				t.Fatal("with the timeout, B should take over the workflow")
			}
			if !withTimeout && len(b) != 0 {
				t.Fatal("expected the stalled lock to strand the workflow without the timeout")
			}
			if withTimeout {
				// A wakes up and tries to finish its commit: it must fail.
				if _, err := tx.Exec(ctx, insertEvent, "wf", 2, StepCompleted, "x", nil, "", 1, "A", cl[0].Token); err == nil {
					if err := tx.Commit(ctx); err == nil {
						t.Fatal("stalled worker's commit succeeded after its session should have ended")
					}
				}
			}
		})
	}
}

func mustPool(t *testing.T, dsn string, lease time.Duration) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if lease > 0 {
		ConfigurePool(cfg, lease)
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

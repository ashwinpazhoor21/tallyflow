package faults

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"tallyflow/internal/checker"
	"tallyflow/internal/engine"
	"tallyflow/internal/saga"
	"tallyflow/internal/testdb"
)

func TestMain(m *testing.M) { testdb.Main(m) }

var (
	buildOnce sync.Once
	binPath   string
	buildErr  error
)

// workerBin builds cmd/tallyflow once per test binary.
func workerBin(t *testing.T) string {
	t.Helper()
	buildOnce.Do(func() {
		dir, err := os.MkdirTemp("", "tallyflow-bin-")
		if err != nil {
			buildErr = err
			return
		}
		binPath = filepath.Join(dir, "tallyflow")
		out, err := exec.Command("go", "build", "-o", binPath, "tallyflow/cmd/tallyflow").CombinedOutput()
		if err != nil {
			buildErr = err
			t.Logf("%s", out)
		}
	})
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	return binPath
}

func requireClean(t *testing.T, r checker.Report) {
	t.Helper()
	if !r.OK() {
		t.Fatalf("checker found problems: %+v", r)
	}
}

// The kill-the-worker test: SIGKILL worker processes mid-run (and pause one
// past its lease), restart them, and require that every workflow completes
// with no duplicate step, no lost workflow and no ledger violation.
func TestKillWorkersEveryWorkflowCompletes(t *testing.T) {
	if testing.Short() {
		t.Skip("starts worker processes")
	}
	cfg := Config{
		Bin: workerBin(t), DSN: testdb.DSN(t), LogDir: t.TempDir(), Seed: 42,
		Workers: 3, Concurrency: 8, Lease: 500 * time.Millisecond,
		Workflows: 60, DeclineRate: 0.2, SettleDelay: 100 * time.Millisecond, SubmitOver: 1500 * time.Millisecond,
		Kills: 4, Pauses: 1, FaultWindow: 2 * time.Second, PauseFor: time.Second,
		FailBefore: 0.05, FailAfter: 0.05, MinLatency: 5 * time.Millisecond, MaxLatency: 30 * time.Millisecond,
		Timeout: time.Minute,
	}
	res, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	held := 0
	for _, f := range res.Faults {
		held += f.Held
		t.Logf("fault %s at %dms on %s: held %d, recovery ms %v, unrecovered %d", f.Kind, f.AtMS, f.WorkerID, f.Held, f.RecoveryMS, f.Unrecovered)
	}
	t.Logf("duration=%dms fenced=%d reexecuted=%d outcomes=%v", res.DurationMS, res.FencedRejections, res.Report.ReexecutedSteps, res.Report.Outcomes)
	if res.TimedOut {
		t.Fatal("timed out")
	}
	requireClean(t, res.Report)
	if res.Report.Workflows != cfg.Workflows || res.ContinuousViolations != 0 {
		t.Fatalf("workflows=%d continuous ledger violations=%d", res.Report.Workflows, res.ContinuousViolations)
	}
	if held == 0 {
		t.Fatal("no fault hit a worker holding a workflow, so the test proved nothing")
	}
}

// Negative control: with idempotency keys that change per attempt, the same
// faults must produce duplicates and the checker must see them. A checker
// that cannot fail proves nothing.
func TestCheckerCatchesBrokenIdempotency(t *testing.T) {
	if testing.Short() {
		t.Skip("starts worker processes")
	}
	cfg := Config{
		Bin: workerBin(t), DSN: testdb.DSN(t), LogDir: t.TempDir(), Seed: 7,
		Workers: 3, Concurrency: 8, Lease: 500 * time.Millisecond,
		Workflows: 40, SettleDelay: 50 * time.Millisecond, SubmitOver: time.Second,
		FailAfter: 0.3, MinLatency: 2 * time.Millisecond, MaxLatency: 10 * time.Millisecond,
		UnsafeIdempotencyKeys: true, Timeout: time.Minute,
	}
	res, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("duplicate effects=%d money mismatches=%d", res.Report.DuplicateEffects, res.Report.MoneyMismatches)
	if res.Report.DuplicateEffects == 0 {
		t.Fatalf("checker reported no duplicates with broken idempotency keys: %+v", res.Report)
	}
}

// The paused-worker case end to end with real processes: worker A is
// SIGSTOPped inside a step, its lease expires, worker B claims the workflow
// and finishes it, then A is resumed. A's late write must be refused and the
// effect must have happened once.
func TestPausedWorkerProcessIsFenced(t *testing.T) {
	if testing.Short() {
		t.Skip("starts worker processes")
	}
	ctx := context.Background()
	dsn := testdb.DSN(t)
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	bin := workerBin(t)
	logs := t.TempDir()
	startWorker := func(id string) (*exec.Cmd, string) {
		path := filepath.Join(logs, id+".log")
		f, _ := os.Create(path)
		cmd := exec.Command(bin, "worker", "--dsn", dsn, "--id", id, "--lease", "400ms", "--poll", "10ms")
		cmd.Stdout, cmd.Stderr = f, f
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cmd.Process.Signal(syscall.SIGCONT)
			cmd.Process.Kill()
			cmd.Wait()
			f.Close()
		})
		return cmd, path
	}
	waitFor := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	a, aLog := startWorker("A")
	waitFor("worker A to create the schema", func() bool {
		var ok bool
		pool.QueryRow(ctx, `SELECT to_regclass('tasks') IS NOT NULL`).Scan(&ok)
		return ok
	})
	store := &engine.Store{Pool: pool}
	if _, err := store.Submit(ctx, "slow-1", saga.SlowType, saga.SlowInput{StepMS: 1500}); err != nil {
		t.Fatal(err)
	}
	waitFor("A to claim", func() bool {
		var owner *string
		pool.QueryRow(ctx, `SELECT lease_owner FROM tasks WHERE workflow_id = 'slow-1'`).Scan(&owner)
		return owner != nil && *owner == "A"
	})
	time.Sleep(200 * time.Millisecond) // A is now inside the 1.5 s step
	a.Process.Signal(syscall.SIGSTOP)

	startWorker("B")
	waitFor("B to finish the workflow", func() bool {
		st, _, _, _ := store.WorkflowStatus(ctx, "slow-1")
		return st == "completed"
	})
	a.Process.Signal(syscall.SIGCONT)
	waitFor("A to report its write was fenced", func() bool {
		b, _ := os.ReadFile(aLog)
		return strings.Contains(string(b), "event=fenced")
	})

	h, err := store.History(ctx, "slow-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(h) != 3 || h[1].Kind != engine.StepCompleted || h[1].WorkerID != "B" || h[2].WorkerID != "B" {
		t.Fatalf("history = %+v; want started, step by B, completed by B", h)
	}
	var ops int
	pool.QueryRow(ctx, `SELECT count(*) FROM provider_ops WHERE payment_id = 'slow-1'`).Scan(&ops)
	if ops != 1 {
		t.Fatalf("provider ops = %d, want 1", ops)
	}
	r, err := checker.Check(ctx, pool, []string{"slow-1"})
	if err != nil {
		t.Fatal(err)
	}
	requireClean(t, r)
}

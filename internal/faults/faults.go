// Package faults runs the payment workload against real worker processes
// while killing (SIGKILL) and pausing (SIGSTOP/SIGCONT) them on a schedule
// derived from a seed, then runs the checker. The kill-the-worker test and
// the benchmark both use it.
package faults

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"tallyflow/internal/checker"
	"tallyflow/internal/engine"
	"tallyflow/internal/ledger"
	"tallyflow/internal/saga"
	"tallyflow/internal/schema"
)

// Config describes one run.
type Config struct {
	Bin         string        `json:"-"`
	DSN         string        `json:"-"`
	LogDir      string        `json:"-"`
	Seed        uint64        `json:"seed"`
	Workers     int           `json:"workers"`
	Concurrency int           `json:"concurrency"`
	Lease       time.Duration `json:"lease_ns"`
	Poll        time.Duration `json:"poll_ns"`

	Workflows   int           `json:"workflows"`
	Customers   int           `json:"customers"`
	Merchants   int           `json:"merchants"`
	DeclineRate float64       `json:"decline_rate"`
	SettleDelay time.Duration `json:"settle_delay_ns"`
	SubmitOver  time.Duration `json:"submit_over_ns"` // submissions are spread evenly over this window
	PreSubmit   bool          `json:"pre_submit"`     // submit everything before starting workers (throughput runs)

	Kills        int           `json:"kills"`
	Pauses       int           `json:"pauses"`
	FaultWindow  time.Duration `json:"fault_window_ns"` // faults happen at uniform random times in [0, FaultWindow)
	RestartAfter time.Duration `json:"restart_after_ns"`
	PauseFor     time.Duration `json:"pause_for_ns"`

	FailBefore float64       `json:"provider_fail_before"`
	FailAfter  float64       `json:"provider_fail_after"`
	MinLatency time.Duration `json:"provider_min_latency_ns"`
	MaxLatency time.Duration `json:"provider_max_latency_ns"`

	UnsafeIdempotencyKeys bool          `json:"unsafe_idempotency_keys"`
	Timeout               time.Duration `json:"timeout_ns"`
	LedgerCheckEvery      time.Duration `json:"ledger_check_every_ns"`
}

// Fault is one scheduled and executed fault.
type Fault struct {
	AtMS        int64     `json:"at_ms"`
	Kind        string    `json:"kind"` // kill or pause
	Worker      int       `json:"worker"`
	WorkerID    string    `json:"worker_id,omitempty"`
	Skipped     bool      `json:"skipped,omitempty"` // target was already down or paused
	Held        int       `json:"held_tasks"`        // tasks the worker held at the moment of the fault
	RecoveryMS  []float64 `json:"recovery_ms,omitempty"`
	Unrecovered int       `json:"unrecovered,omitempty"` // no other worker wrote to it after the fault
	// Timelines of held workflows that took longer than 1.5 leases to
	// resume, or never resumed elsewhere, for diagnosis.
	Slow []Timeline `json:"slow,omitempty"`
	at   time.Time
	held []string
}

// Timeline lists a workflow's history events around a fault: "ms
// kind(name) worker", with ms relative to the fault.
type Timeline struct {
	Workflow   string   `json:"workflow"`
	RecoveryMS *float64 `json:"recovery_ms"`
	Events     []string `json:"events"`
}

// Result is one run's outcome.
type Result struct {
	Seed                 uint64         `json:"seed"`
	DurationMS           int64          `json:"duration_ms"`
	TimedOut             bool           `json:"timed_out"`
	Faults               []Fault        `json:"faults"`
	Report               checker.Report `json:"report"`
	FencedRejections     int            `json:"fenced_rejections"` // stale writes refused, from worker logs
	LeaseLost            int            `json:"lease_lost"`        // heartbeats that found a newer claim
	LedgerRetries        int            `json:"ledger_retries"`    // SERIALIZABLE transfers rerun after 40001/40P01 or a concurrent duplicate key
	ContinuousChecks     int            `json:"continuous_ledger_checks"`
	ContinuousViolations int            `json:"continuous_ledger_violations"`
	WorkflowsPerSec      float64        `json:"workflows_per_sec"` // completed / (last finish - first submit)
}

type proc struct {
	cmd    *exec.Cmd
	id     string
	paused bool
	down   bool
	done   chan struct{}
}

type harness struct {
	cfg   Config
	mu    sync.Mutex
	procs []*proc
	gen   atomic.Int64
	logMu sync.Mutex // start runs from several restart goroutines
	logs  []string
}

func (h *harness) start(i int) (*proc, error) {
	id := fmt.Sprintf("w%d-g%d", i, h.gen.Add(1))
	logPath := filepath.Join(h.cfg.LogDir, id+".log")
	f, err := os.Create(logPath)
	if err != nil {
		return nil, err
	}
	args := []string{"worker", "--dsn", h.cfg.DSN, "--id", id,
		"--concurrency", fmt.Sprint(h.cfg.Concurrency), "--lease", h.cfg.Lease.String(), "--poll", h.cfg.Poll.String(),
		"--fail-before", fmt.Sprint(h.cfg.FailBefore), "--fail-after", fmt.Sprint(h.cfg.FailAfter),
		"--min-latency", h.cfg.MinLatency.String(), "--max-latency", h.cfg.MaxLatency.String()}
	if h.cfg.UnsafeIdempotencyKeys {
		args = append(args, "--unsafe-idempotency-keys")
	}
	cmd := exec.Command(h.cfg.Bin, args...)
	cmd.Stdout, cmd.Stderr = f, f
	if err := cmd.Start(); err != nil {
		f.Close()
		return nil, err
	}
	p := &proc{cmd: cmd, id: id, done: make(chan struct{})}
	go func() { cmd.Wait(); f.Close(); close(p.done) }()
	h.logMu.Lock()
	h.logs = append(h.logs, logPath)
	h.logMu.Unlock()
	return p, nil
}

func (c *Config) defaults() {
	if c.Workers == 0 {
		c.Workers = 4
	}
	if c.Concurrency == 0 {
		c.Concurrency = 8
	}
	if c.Lease == 0 {
		c.Lease = time.Second
	}
	if c.Poll == 0 {
		c.Poll = 20 * time.Millisecond
	}
	if c.Customers == 0 {
		c.Customers = 10
	}
	if c.Merchants == 0 {
		c.Merchants = 3
	}
	if c.Timeout == 0 {
		c.Timeout = 2 * time.Minute
	}
	if c.RestartAfter == 0 {
		c.RestartAfter = 300 * time.Millisecond
	}
	if c.PauseFor == 0 {
		c.PauseFor = 2 * c.Lease
	}
	if c.LedgerCheckEvery == 0 {
		c.LedgerCheckEvery = 250 * time.Millisecond
	}
}

// Schedule derives the fault schedule from the seed, so a run's faults can
// be replayed (timing relative to the workload is still subject to the OS
// scheduler).
func Schedule(cfg Config) []Fault {
	r := rand.New(rand.NewPCG(cfg.Seed, 0xfa17))
	var fs []Fault
	add := func(kind string, n int) {
		for range n {
			fs = append(fs, Fault{Kind: kind, AtMS: r.Int64N(max(cfg.FaultWindow.Milliseconds(), 1)), Worker: r.IntN(cfg.Workers)})
		}
	}
	add("kill", cfg.Kills)
	add("pause", cfg.Pauses)
	slices.SortStableFunc(fs, func(a, b Fault) int { return int(a.AtMS - b.AtMS) })
	return fs
}

// Run executes one fault run on a database that the caller created empty.
func Run(ctx context.Context, cfg Config) (Result, error) {
	cfg.defaults()
	res := Result{Seed: cfg.Seed}
	if err := os.MkdirAll(cfg.LogDir, 0o755); err != nil {
		return res, err
	}
	pcfg, err := pgxpool.ParseConfig(cfg.DSN)
	if err != nil {
		return res, err
	}
	pcfg.MaxConns = 16
	pool, err := pgxpool.NewWithConfig(ctx, pcfg)
	if err != nil {
		return res, err
	}
	defer pool.Close()
	if err := schema.Apply(ctx, pool); err != nil {
		return res, err
	}
	w := saga.Generate(cfg.Seed, fmt.Sprint(cfg.Seed), cfg.Workflows, cfg.Customers, cfg.Merchants, cfg.DeclineRate, cfg.SettleDelay)
	led := &ledger.Ledger{Pool: pool}
	if err := saga.Setup(ctx, led, w); err != nil {
		return res, err
	}

	store := &engine.Store{Pool: pool}
	if cfg.PreSubmit {
		for _, id := range w.Order {
			if _, err := store.Submit(ctx, id, saga.Type, w.Payments[id]); err != nil {
				return res, err
			}
		}
	}
	var startDB time.Time
	if err := pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&startDB); err != nil {
		return res, err
	}

	h := &harness{cfg: cfg}
	for i := range cfg.Workers {
		p, err := h.start(i)
		if err != nil {
			return res, err
		}
		h.procs = append(h.procs, p)
	}
	defer h.stopAll()

	start := time.Now()
	submitErr := make(chan error, 1)
	go func() {
		if cfg.PreSubmit {
			submitErr <- nil
			return
		}
		gap := time.Duration(0)
		if cfg.Workflows > 1 {
			gap = cfg.SubmitOver / time.Duration(cfg.Workflows)
		}
		for i, id := range w.Order {
			if d := time.Until(start.Add(time.Duration(i) * gap)); d > 0 {
				time.Sleep(d)
			}
			if _, err := store.Submit(ctx, id, saga.Type, w.Payments[id]); err != nil {
				submitErr <- err
				return
			}
		}
		submitErr <- nil
	}()

	// Continuous ledger invariant check while the run is going.
	stopCheck := make(chan struct{})
	checkDone := make(chan struct{})
	go func() {
		defer close(checkDone)
		t := time.NewTicker(cfg.LedgerCheckEvery)
		defer t.Stop()
		for {
			select {
			case <-stopCheck:
				return
			case <-t.C:
				if rep, err := ledger.Check(ctx, pool); err == nil {
					res.ContinuousChecks++
					res.ContinuousViolations += len(rep.Violations)
				}
			}
		}
	}()

	// Faults.
	faults := Schedule(cfg)
	var restarts sync.WaitGroup
	for i := range faults {
		f := &faults[i]
		if d := time.Until(start.Add(time.Duration(f.AtMS) * time.Millisecond)); d > 0 {
			time.Sleep(d)
		}
		h.mu.Lock()
		p := h.procs[f.Worker]
		if p.down || p.paused {
			f.Skipped = true
			h.mu.Unlock()
			continue
		}
		f.WorkerID = p.id
		if f.Kind == "kill" {
			p.cmd.Process.Signal(syscall.SIGKILL)
			p.down = true
		} else {
			p.cmd.Process.Signal(syscall.SIGSTOP)
			p.paused = true
		}
		h.mu.Unlock()
		// What did it hold at that moment? (A held task has its lease_owner
		// set and is not released or finished.)
		if err := pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&f.at); err != nil {
			return res, err
		}
		rows, err := pool.Query(ctx, `SELECT workflow_id FROM tasks WHERE lease_owner = $1 AND state = 'ready'`, p.id)
		if err != nil {
			return res, err
		}
		for rows.Next() {
			var id string
			rows.Scan(&id)
			f.held = append(f.held, id)
		}
		rows.Close()
		f.Held = len(f.held)
		restarts.Add(1)
		go func(i int, kind string, p *proc) {
			defer restarts.Done()
			if kind == "kill" {
				<-p.done
				time.Sleep(cfg.RestartAfter)
				np, err := h.start(i)
				if err != nil {
					return
				}
				h.mu.Lock()
				h.procs[i] = np
				h.mu.Unlock()
			} else {
				time.Sleep(cfg.PauseFor)
				h.mu.Lock()
				p.cmd.Process.Signal(syscall.SIGCONT)
				p.paused = false
				h.mu.Unlock()
			}
		}(f.Worker, f.Kind, p)
	}
	restarts.Wait()

	// Wait for every workflow to reach a final state.
	if err := <-submitErr; err != nil {
		return res, err
	}
	deadline := start.Add(cfg.Timeout)
	for {
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM workflows WHERE status <> 'running'`).Scan(&n); err != nil {
			return res, err
		}
		if n >= cfg.Workflows {
			break
		}
		if time.Now().After(deadline) {
			res.TimedOut = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	res.DurationMS = time.Since(start).Milliseconds()
	close(stopCheck)
	<-checkDone
	h.stopAll()

	// Recovery: for each workflow a killed or paused worker held, the time
	// until another worker next wrote to its history.
	for i := range faults {
		f := &faults[i]
		for _, wf := range f.held {
			var ms *float64
			if err := pool.QueryRow(ctx, `SELECT extract(epoch FROM min(created_at) - $2) * 1000 FROM history
				WHERE workflow_id = $1 AND created_at > $2 AND worker_id <> $3`, wf, f.at, f.WorkerID).Scan(&ms); err != nil {
				return res, err
			}
			if ms == nil {
				f.Unrecovered++
			} else {
				f.RecoveryMS = append(f.RecoveryMS, *ms)
			}
			if ms == nil || *ms > 1.5*float64(cfg.Lease.Milliseconds()) {
				tl := Timeline{Workflow: wf, RecoveryMS: ms}
				rows, err := pool.Query(ctx, `SELECT round(extract(epoch FROM created_at - $2) * 1000)::bigint, kind, name, worker_id
					FROM history WHERE workflow_id = $1 AND created_at > $2 - interval '3 seconds' ORDER BY seq`, wf, f.at)
				if err != nil {
					return res, err
				}
				for rows.Next() {
					var at int64
					var kind, name, worker string
					rows.Scan(&at, &kind, &name, &worker)
					tl.Events = append(tl.Events, fmt.Sprintf("%d %s(%s) %s", at, kind, name, worker))
				}
				rows.Close()
				f.Slow = append(f.Slow, tl)
			}
		}
	}
	res.Faults = faults

	var first, last *time.Time
	var completed int
	pool.QueryRow(ctx, `SELECT min(created_at), max(finished_at), count(*) FILTER (WHERE status = 'completed') FROM workflows`).Scan(&first, &last, &completed)
	if cfg.PreSubmit {
		first = &startDB
	}
	if first != nil && last != nil && last.After(*first) {
		res.WorkflowsPerSec = float64(completed) / last.Sub(*first).Seconds()
	}

	for _, l := range h.logs {
		b, _ := os.ReadFile(l)
		res.FencedRejections += strings.Count(string(b), "event=fenced")
		res.LeaseLost += strings.Count(string(b), "event=lease_lost")
		res.LedgerRetries += strings.Count(string(b), "event=ledger_retry")
	}
	res.Report, err = checker.Check(ctx, pool, w.Order)
	return res, err
}

// stopAll resumes paused workers and stops every worker (SIGTERM, then
// SIGKILL after 5 s).
func (h *harness) stopAll() {
	h.mu.Lock()
	procs := slices.Clone(h.procs)
	h.mu.Unlock()
	for _, p := range procs {
		select {
		case <-p.done:
			continue
		default:
		}
		p.cmd.Process.Signal(syscall.SIGCONT)
		p.cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-p.done:
		case <-time.After(5 * time.Second):
			p.cmd.Process.Signal(syscall.SIGKILL)
			<-p.done
		}
	}
}

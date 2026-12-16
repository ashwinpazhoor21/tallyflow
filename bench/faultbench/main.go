// Command faultbench runs the payment workload many times against real worker
// processes and writes the raw results, with the command, git commit, date
// and machine, to a JSON file in results/.
//
//	go run ./bench/faultbench -mode fault -runs 200 -out results/fault-200.json
//	go run ./bench/faultbench -mode throughput -runs 5 -out results/throughput.json
//
// Without -dsn it starts its own Postgres cluster under .pgdata/ (gitignored)
// and removes it at the end. Every run gets a fresh database.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"tallyflow/internal/faults"
	"tallyflow/internal/pgtest"
)

type machine struct {
	OS         string            `json:"os"`
	Arch       string            `json:"arch"`
	CPU        string            `json:"cpu"`
	CPUs       int               `json:"cpus"`
	MemoryGB   int64             `json:"memory_gb"`
	Go         string            `json:"go"`
	Postgres   string            `json:"postgres"`
	PGSettings map[string]string `json:"postgres_settings"`
	LoadAvg    string            `json:"load_avg_at_start"`
	Note       string            `json:"note"`
}

type spread struct {
	N      int     `json:"n"`
	Min    float64 `json:"min"`
	P25    float64 `json:"p25"`
	Median float64 `json:"median"`
	P75    float64 `json:"p75"`
	P99    float64 `json:"p99"`
	Max    float64 `json:"max"`
}

func quantile(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return math.NaN()
	}
	// Nearest-rank on the sorted sample.
	i := int(math.Ceil(q*float64(len(sorted)))) - 1
	return sorted[max(0, min(i, len(sorted)-1))]
}

func spreadOf(xs []float64) *spread {
	if len(xs) == 0 {
		return nil
	}
	s := slices.Clone(xs)
	slices.Sort(s)
	return &spread{N: len(s), Min: s[0], P25: quantile(s, .25), Median: quantile(s, .5), P75: quantile(s, .75), P99: quantile(s, .99), Max: s[len(s)-1]}
}

type summary struct {
	Runs                 int            `json:"runs"`
	CleanRuns            int            `json:"clean_runs"`
	TimedOutRuns         int            `json:"timed_out_runs"`
	Workflows            int            `json:"workflows"`
	Completed            int            `json:"completed"`
	Outcomes             map[string]int `json:"outcomes"`
	LostWorkflows        int            `json:"lost_workflows"`
	FailedWorkflows      int            `json:"failed_workflows"`
	DuplicateSteps       int            `json:"duplicate_steps"`
	DuplicateStepEvents  int            `json:"duplicate_step_events"`
	DuplicateEffects     int            `json:"duplicate_effects"`
	OrphanEffects        int            `json:"orphan_effects"`
	MissingEffects       int            `json:"missing_effects"`
	HistoryErrors        int            `json:"history_errors"`
	MoneyMismatches      int            `json:"money_mismatches"`
	LedgerViolations     int            `json:"ledger_violations_end_of_run"`
	ContinuousChecks     int            `json:"continuous_ledger_checks"`
	ContinuousViolations int            `json:"continuous_ledger_violations"`
	Transfers            int64          `json:"ledger_transfers"`

	Kills             int `json:"kills_executed"`
	Pauses            int `json:"pauses_executed"`
	SkippedFaults     int `json:"faults_skipped"`
	FaultsHittingWork int `json:"faults_that_hit_in_flight_workflows"`
	HeldAtKill        int `json:"workflows_held_by_killed_workers"`
	HeldAtPause       int `json:"workflows_held_by_paused_workers"`
	UnrecoveredKill   int `json:"kill_held_workflows_not_resumed_by_another_worker"`
	UnrecoveredPause  int `json:"pause_held_workflows_not_resumed_by_another_worker"`
	ReexecutedSteps   int `json:"reexecuted_step_keys"`
	ExtraCalls        int `json:"extra_side_effect_calls"`
	FencedRejections  int `json:"fenced_rejections"`
	LeaseLost         int `json:"lease_lost"`
	LedgerRetries     int `json:"ledger_retries"`

	RecoveryAfterKillMS  *spread `json:"recovery_after_kill_ms"`  // pooled over every held workflow
	RecoveryAfterPauseMS *spread `json:"recovery_after_pause_ms"` // pooled over every held workflow
	PerRunRecoveryP99MS  *spread `json:"per_run_kill_recovery_p99_ms"`
	RunDurationMS        *spread `json:"run_duration_ms"`
	WorkflowsPerSec      *spread `json:"workflows_per_sec"`
}

type output struct {
	Command   string          `json:"command"`
	GitCommit string          `json:"git_commit"`
	GitDirty  bool            `json:"git_dirty"`
	Date      string          `json:"date"`
	Machine   machine         `json:"machine"`
	Mode      string          `json:"mode"`
	Config    faults.Config   `json:"config"`
	BaseSeed  uint64          `json:"base_seed"`
	Summary   summary         `json:"summary"`
	Runs      []faults.Result `json:"runs"`
}

func sh(name string, args ...string) string {
	out, err := exec.Command(name, args...).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func main() {
	mode := flag.String("mode", "fault", "fault or throughput")
	runs := flag.Int("runs", 10, "number of runs")
	seed := flag.Uint64("seed", 1, "base seed; run i uses seed+i")
	out := flag.String("out", "", "output JSON path (default results/<mode>-<date>.json)")
	dsn := flag.String("dsn", "", "use this Postgres server instead of starting one")
	bin := flag.String("bin", "", "worker binary (default: build cmd/tallyflow into bin/)")

	cfg := faults.Config{}
	flag.IntVar(&cfg.Workers, "workers", 4, "worker processes")
	flag.IntVar(&cfg.Concurrency, "concurrency", 8, "workflows per worker")
	flag.DurationVar(&cfg.Lease, "lease", time.Second, "lease length")
	flag.DurationVar(&cfg.Poll, "poll", 20*time.Millisecond, "idle poll interval")
	flag.IntVar(&cfg.Workflows, "workflows", 100, "workflows per run")
	flag.IntVar(&cfg.Customers, "customers", 10, "customer accounts")
	flag.IntVar(&cfg.Merchants, "merchants", 3, "merchant accounts")
	flag.Float64Var(&cfg.DeclineRate, "decline-rate", 0.15, "chance a payment is declined at a provider step")
	flag.DurationVar(&cfg.SettleDelay, "settle", 100*time.Millisecond, "settlement timer")
	flag.DurationVar(&cfg.SubmitOver, "submit-over", 2*time.Second, "spread submissions over this window")
	flag.BoolVar(&cfg.PreSubmit, "pre-submit", false, "submit all workflows before starting workers")
	flag.IntVar(&cfg.Kills, "kills", 3, "SIGKILLs per run")
	flag.IntVar(&cfg.Pauses, "pauses", 1, "SIGSTOP pauses per run")
	flag.DurationVar(&cfg.FaultWindow, "fault-window", 2500*time.Millisecond, "faults happen in [0, window)")
	flag.DurationVar(&cfg.RestartAfter, "restart-after", 300*time.Millisecond, "restart a killed worker after")
	flag.DurationVar(&cfg.PauseFor, "pause-for", 2*time.Second, "how long a paused worker stays stopped")
	flag.Float64Var(&cfg.FailBefore, "fail-before", 0.05, "provider: failure before applying")
	flag.Float64Var(&cfg.FailAfter, "fail-after", 0.05, "provider: applied but response lost")
	flag.DurationVar(&cfg.MinLatency, "min-latency", 10*time.Millisecond, "provider latency min")
	flag.DurationVar(&cfg.MaxLatency, "max-latency", 40*time.Millisecond, "provider latency max")
	flag.BoolVar(&cfg.UnsafeIdempotencyKeys, "unsafe-idempotency-keys", false, "NEGATIVE CONTROL: break idempotency keys")
	flag.DurationVar(&cfg.Timeout, "timeout", 2*time.Minute, "per-run timeout")
	flag.Parse()
	if *mode == "throughput" {
		cfg.Kills, cfg.Pauses = 0, 0
	}
	if err := run(*mode, *runs, *seed, *out, *dsn, *bin, cfg); err != nil {
		fmt.Fprintln(os.Stderr, "faultbench:", err)
		os.Exit(1)
	}
}

func run(mode string, runs int, seed uint64, outPath, dsn, bin string, cfg faults.Config) error {
	ctx := context.Background()
	root := sh("git", "rev-parse", "--show-toplevel")
	if root == "" {
		root = "."
	}
	if bin == "" {
		bin = filepath.Join(root, "bin", "tallyflow")
		if out, err := exec.Command("go", "build", "-o", bin, "./cmd/tallyflow").CombinedOutput(); err != nil {
			return fmt.Errorf("build worker: %v: %s", err, out)
		}
	}
	cfg.Bin = bin

	var cluster *pgtest.Cluster
	var err error
	if dsn != "" {
		os.Setenv("TALLYFLOW_TEST_DSN", dsn)
	}
	// Benchmarks keep Postgres durability defaults (fsync on).
	cluster, err = pgtest.Start(pgtest.Options{Dir: filepath.Join(root, ".pgdata")})
	if err != nil {
		return err
	}
	defer cluster.Stop()

	m := machine{OS: runtime.GOOS, Arch: runtime.GOARCH, CPUs: runtime.NumCPU(), Go: runtime.Version(),
		CPU: sh("sysctl", "-n", "machdep.cpu.brand_string"), LoadAvg: sh("sysctl", "-n", "vm.loadavg"),
		Note:       "shared machine: other projects' benchmarks may run concurrently; see load_avg_at_start and per-run spread",
		PGSettings: map[string]string{}}
	if mem := sh("sysctl", "-n", "hw.memsize"); mem != "" {
		var b int64
		fmt.Sscan(mem, &b)
		m.MemoryGB = b >> 30
	}
	if v, err := cluster.Version(ctx); err == nil {
		m.Postgres = v
	}
	if conn, err := pgx.Connect(ctx, cluster.AdminDSN()); err == nil {
		for _, s := range []string{"fsync", "synchronous_commit", "shared_buffers", "max_connections", "default_transaction_isolation"} {
			var v string
			if conn.QueryRow(ctx, "SHOW "+s).Scan(&v) == nil {
				m.PGSettings[s] = v
			}
		}
		conn.Close(ctx)
	}

	o := output{
		Command:   strings.Join(os.Args, " "),
		GitCommit: sh("git", "rev-parse", "HEAD"),
		GitDirty:  sh("git", "status", "--porcelain", "--untracked-files=no") != "",
		Date:      time.Now().Format(time.RFC3339),
		Machine:   m, Mode: mode, Config: cfg, BaseSeed: seed,
	}
	if outPath == "" {
		outPath = filepath.Join(root, "results", fmt.Sprintf("%s-%s.json", mode, time.Now().Format("20060102-150405")))
	}
	logRoot := filepath.Join(root, "bench", "logs", time.Now().Format("20060102-150405"))

	for i := range runs {
		c := cfg
		c.Seed = seed + uint64(i)
		c.LogDir = filepath.Join(logRoot, fmt.Sprint(c.Seed))
		db, err := cluster.Fresh(ctx, "bench")
		if err != nil {
			return err
		}
		c.DSN = db
		res, err := faults.Run(ctx, c)
		if err != nil {
			return fmt.Errorf("run %d (seed %d): %w", i, c.Seed, err)
		}
		o.Runs = append(o.Runs, res)
		r := res.Report
		fmt.Fprintf(os.Stderr, "run %3d seed %d: %5dms clean=%v lost=%d dup=%d ledger=%d fenced=%d wf/s=%.1f\n",
			i, c.Seed, res.DurationMS, r.OK() && !res.TimedOut, r.Lost, r.DuplicateSteps(), r.LedgerViolations, res.FencedRejections, res.WorkflowsPerSec)
		dropDB(ctx, cluster.AdminDSN(), db)
	}
	o.Summary = summarize(o.Runs)
	if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(o, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(outPath, append(b, '\n'), 0o644); err != nil {
		return err
	}
	sb, _ := json.MarshalIndent(o.Summary, "", "  ")
	fmt.Printf("%s\nwrote %s\n", sb, outPath)
	return nil
}

func dropDB(ctx context.Context, admin, dsn string) {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return
	}
	conn, err := pgx.Connect(ctx, admin)
	if err != nil {
		return
	}
	defer conn.Close(ctx)
	conn.Exec(ctx, "DROP DATABASE IF EXISTS "+pgx.Identifier{cfg.Database}.Sanitize()+" WITH (FORCE)")
}

func summarize(runs []faults.Result) summary {
	s := summary{Runs: len(runs), Outcomes: map[string]int{}}
	var killRec, pauseRec, perRunP99, durations, wps []float64
	for _, res := range runs {
		r := res.Report
		if r.OK() && !res.TimedOut && res.ContinuousViolations == 0 {
			s.CleanRuns++
		}
		if res.TimedOut {
			s.TimedOutRuns++
		}
		s.Workflows += r.Workflows + r.Missing
		s.Completed += r.ByStatus["completed"]
		for k, v := range r.Outcomes {
			s.Outcomes[k] += v
		}
		s.LostWorkflows += r.Lost
		s.FailedWorkflows += r.Failed
		s.DuplicateSteps += r.DuplicateSteps()
		s.DuplicateStepEvents += r.DuplicateStepEvents
		s.DuplicateEffects += r.DuplicateEffects
		s.OrphanEffects += r.OrphanEffects
		s.MissingEffects += r.MissingEffects
		s.HistoryErrors += r.HistoryErrors
		s.MoneyMismatches += r.MoneyMismatches
		s.LedgerViolations += r.LedgerViolations
		s.ContinuousChecks += res.ContinuousChecks
		s.ContinuousViolations += res.ContinuousViolations
		s.Transfers += r.Ledger.Transfers
		s.ReexecutedSteps += r.ReexecutedSteps
		s.ExtraCalls += r.ExtraCalls
		s.FencedRejections += res.FencedRejections
		s.LeaseLost += res.LeaseLost
		s.LedgerRetries += res.LedgerRetries
		var runKill []float64
		for _, f := range res.Faults {
			if f.Skipped {
				s.SkippedFaults++
				continue
			}
			if f.Held > 0 {
				s.FaultsHittingWork++
			}
			if f.Kind == "kill" {
				s.Kills++
				s.UnrecoveredKill += f.Unrecovered
				s.HeldAtKill += f.Held
				killRec = append(killRec, f.RecoveryMS...)
				runKill = append(runKill, f.RecoveryMS...)
			} else {
				s.Pauses++
				s.UnrecoveredPause += f.Unrecovered
				s.HeldAtPause += f.Held
				pauseRec = append(pauseRec, f.RecoveryMS...)
			}
		}
		if len(runKill) > 0 {
			slices.Sort(runKill)
			perRunP99 = append(perRunP99, quantile(runKill, .99))
		}
		durations = append(durations, float64(res.DurationMS))
		if res.WorkflowsPerSec > 0 {
			wps = append(wps, res.WorkflowsPerSec)
		}
	}
	s.RecoveryAfterKillMS = spreadOf(killRec)
	s.RecoveryAfterPauseMS = spreadOf(pauseRec)
	s.PerRunRecoveryP99MS = spreadOf(perRunP99)
	s.RunDurationMS = spreadOf(durations)
	s.WorkflowsPerSec = spreadOf(wps)
	return s
}

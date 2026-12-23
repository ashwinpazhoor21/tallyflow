# Tallyflow

[![CI](https://github.com/ashwinpazhoor21/tallyflow/actions/workflows/ci.yml/badge.svg)](https://github.com/ashwinpazhoor21/tallyflow/actions/workflows/ci.yml) [![Go](https://img.shields.io/badge/Go-1.27-00ADD8?logo=go&logoColor=white)](go.mod) [![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A durable workflow engine on Postgres, built for payments and fintech backend
teams that move money through multi-step workflows (authorize, capture, post
to the ledger, pay out), with a double-entry ledger and a checker that proves,
after every run, that no money step ran twice and none was lost.

## The problem

A payment is several steps against several systems. Workers crash, get
redeployed, stall in garbage collection, or lose their network mid-step. When
that happens one of two things goes wrong, and both cost real money and
customer trust:

- **A money step runs twice.** The worker captured the card, died before it
  recorded that, and the retry captures it again. Or two workers both think
  they own the payment and both post it to the ledger.
- **A money step is lost.** The worker died, nothing noticed, and the payment
  sits half-done: captured but never paid out, or paid out but never posted.

## Why existing options fall short

- **A plain job queue** (Celery, Sidekiq, a queue table) gives at-least-once
  delivery at best: a crashed job is retried from the top, so every step must
  be made idempotent by hand, there is no record of which steps finished, a
  worker that stalls past its visibility timeout can still finish and write
  after its job was handed to someone else, and nothing checks that the
  ledger still balances afterwards.
- **Temporal** solves the workflow half well, but it is a separate cluster
  (frontend, history, matching and worker services plus its own database) for
  a team to run, upgrade and learn, and it says nothing about your ledger.

Tallyflow is the middle: workflow durability that lives in the Postgres you
already run, next to the ledger, in the same transactions, with the
correctness checks built in.

## What exactly-once means here (and why the real thing is impossible)

A worker can apply a side effect (charge a card) and die before it records
that it did. No code on the worker can make "do it" and "record that it was
done" one atomic act when the effect lives in another system, so a step's
code can always run more than once. Exactly-once *execution* is impossible.

What Tallyflow builds instead is **at-least-once execution + idempotent
effects + fencing**, which gives exactly-once *effects*:

1. **Replay.** Each step's result is appended to the workflow's history. A
   worker that picks up a workflow runs its code from the top and answers
   finished steps from history instead of re-running them.
2. **Idempotency keys.** Every side effect carries a key (`workflow id +
   step name`) that is the same on every retry, on every worker, after every
   crash. The receiver (the payment provider, the ledger) applies a key once
   and returns the original answer after that.
3. **Fencing tokens.** Every claim of a workflow increments a token, and
   every write a worker makes is conditioned on its token in the same
   transaction. A worker that stalled past its lease cannot record anything
   once another worker has claimed the workflow.

The benchmark reports both sides: how often steps *did* run more than once
(proof the faults bit) and how often an effect was *applied* more than once
(the thing that must be zero).

## Design decisions and their trade-offs

Each decision is stated for the team above: what it buys them and what it
costs them.

**Workflow state, the task queue and the ledger in one Postgres.** A step's
result and the queue's state change in one transaction (`Store.Append`), so
"the queue thinks it's done but the history doesn't" cannot happen, and there
is no broker to run. *Cost:* every step writes the task row; throughput is
bounded by one primary's commit rate, and workers poll (default 20 ms, with
jitter) instead of being pushed work.

**Claiming with `FOR UPDATE SKIP LOCKED`.** Concurrent workers skip rows
another worker has locked instead of waiting on them, so they never block one
another and never take the same workflow (`TestConcurrentClaimsNeverOverlap`).
*Cost:* the queue is ordered only approximately (`ORDER BY visible_at` among
unlocked rows), and a row locked by a stalled transaction is invisible to
claimers, which caused the first bug described under Results.

**Leases are a visibility time; ownership is a fencing token.** A claim sets
`visible_at = now() + lease`; heartbeats every `lease/3` push it forward;
timers and retry backoff set it to the wake time. The same column serves all
three, with one partial index. Ownership, though, is the token: a worker
paused past its lease (GC, `SIGSTOP`, a VM stall) wakes up believing it
still holds the lease, and leases alone would let its late write land. The
token check happens inside Postgres in the same statement as the write, so
there is no gap for a pause to fall into (`TestPausedWorkerIsFenced`,
`TestPausedWorkerProcessIsFenced`). *Cost:* recovery after a crash is bounded
below by the lease (1 s default). A shorter lease recovers faster but makes
a slow-but-alive worker lose its lease more often; that is safe (fencing
rejects it) but wastes work.

**All lease and timer arithmetic on the database clock.** Workers never
compare their own clocks. *Cost:* one more query when a timer is checked.

**The ledger uses `SERIALIZABLE`.** A transfer looks up its idempotency key,
reads balances, checks nothing goes negative, then writes: read-then-write
three times. Under `SERIALIZABLE`, Postgres aborts any transaction whose
reads were invalidated by a concurrent commit, so the code is correct as
written and `Transfer` reruns it. `TestIsolationLevelDecidesOverdraft` shows
two withdrawals of 80 from a balance of 100 ending at -60 under `READ
COMMITTED` and one of them aborted under `SERIALIZABLE`. *Cost:* retries
under contention, concentrated on hot accounts every payment touches (the
fee account). The alternative is `SELECT ... FOR UPDATE` under `READ
COMMITTED`: no retries, but every row you check must be remembered and
locked by hand.

**Ambiguous provider errors are retried, not compensated.** A timeout from
the provider may mean the charge happened. Giving up and refunding could undo
a charge that never happened, or leave one that did; so the saga retries the
same idempotency key (up to 50 attempts, exponential backoff with jitter)
until it gets a definite answer, and only a definite "declined" triggers
compensation. *Cost:* a provider outage makes payments wait rather than fail
fast.

**Workflows are deterministic Go functions, checked on replay.** Each `Step`
or `Sleep` must match the next recorded event by kind and name; a mismatch
parks the workflow as `blocked` instead of guessing. *Cost:* workflow code
must not read the clock, random numbers or map order directly, and there is
no versioning for in-flight workflows yet.

**A checker that trusts nothing.** Duplicates are counted from the effects
themselves (provider operations and ledger postings per payment), not from
the idempotency tables meant to prevent them. A negative control runs real
workers with deliberately broken idempotency keys and requires the checker to
report duplicates (`TestCheckerCatchesBrokenIdempotency`), and six
corruption tests require each problem class to be caught.

## Layout

| Path | What |
| --- | --- |
| `internal/engine` | History, replay (`context.go`), queue, leases, fencing (`store.go`), worker loop (`worker.go`), backoff |
| `internal/ledger` | Double-entry transfers and the invariant check |
| `internal/provider` | Simulated payment provider (latency, failures, lost responses, idempotency) |
| `internal/saga` | The payment saga and its compensations; workload generator |
| `internal/checker` | Post-run history and ledger checker |
| `internal/faults` | Runs worker processes and kills/pauses them on a seeded schedule |
| `internal/pgtest`, `internal/testdb` | Throwaway Postgres clusters for tests and benchmarks |
| `cmd/tallyflow` | `worker` and `check` commands |
| `bench/faultbench` | The benchmark; writes raw JSON to `results/` |
| `WALKTHROUGH.md` | The request path file by file, interview questions, limitations |

## Running it

Requirements: Go (see `go.mod`) and PostgreSQL 17 binaries (`initdb`,
`pg_ctl`). Tests find them on `PATH`, in `PG_BIN`, or in
`/opt/homebrew/opt/postgresql@17/bin`. Alternatively set
`TALLYFLOW_TEST_DSN` to an existing server (as CI does).

```sh
go vet ./...
go test ./...            # starts and removes a temporary cluster per test package
go test -short ./...     # skips the tests that start worker processes
```

Each test package starts one cluster in a temp directory (`initdb` + `pg_ctl`
on a free 127.0.0.1 port, no Unix socket, `fsync=off` for speed) and gives
every test its own database.

Outside the tests, create the schema once with `tallyflow migrate --dsn ...`,
then start any number of `tallyflow worker --dsn ... --id <name>` processes.
Workers never run DDL (see the second bug under Results).

Benchmarks:

```sh
# Fault runs: 4 workers, 100 payments per run, 3 SIGKILLs + 1 SIGSTOP per run
go run ./bench/faultbench -mode fault -runs 200 -seed 1 -out results/fault.json

# Throughput: drain a backlog of 5000 payments, no faults
go run ./bench/faultbench -mode throughput -runs 5 -pre-submit -workflows 5000 -customers 2000 \
  -concurrency 16 -settle 0s -min-latency 0s -max-latency 0s -fail-before 0 -fail-after 0 \
  -out results/throughput.json
```

The benchmark starts its own cluster under `.pgdata/` (gitignored, Postgres
defaults, `fsync=on`), uses a fresh database per run, and removes the
cluster at the end. Worker logs go to `bench/logs/` (gitignored). The JSON
records the exact command, git commit, a dirty flag, date, machine, load
average and Postgres settings, every run's raw result, and a summary.

CI (`.github/workflows/ci.yml`) runs `go vet`, `go test -race` and a 5-run
fault benchmark against a Postgres 17 service container, and fails if that
run is not clean.

## Results

Every number below is copied from a file in `results/`. Each file holds the
exact command (as run, via `go run`, so it shows the Go build-cache path of
the binary), the git commit, a dirty flag (false for all five), the date,
the machine, the load average at the start, the Postgres settings, every
run's raw result and the summary. Machine for all of them: Apple M1 Ultra,
20 CPUs, 64 GB, Go 1.27.5, PostgreSQL 17.12 with `fsync=on` and
`synchronous_commit=on`. **The machine was shared** with other projects'
benchmarks running at the same time; the 1-minute load average at the start
of each file ranged from 2.59 to 14.32. Medians and spreads are given for
that reason.

### Fault runs

One fault run = a fresh database, 4 worker processes (8 workflows each,
1 s lease), 100 payments submitted over 2 s against 10 customers and 3
merchants, 3 `SIGKILL`s and 1 `SIGSTOP` (held 2 s) at seeded random times in
the first 2.5 s, killed workers restarted after 300 ms, a provider with
10–40 ms latency that fails 5% of calls before applying and loses the
response on 5% after applying, 15% of payments declined at a random provider
step. Then the checker. The benchmark was run three times, 200 runs each,
with code fixes in between (see the next section).

```sh
go run ./bench/faultbench -mode fault -runs 200 -seed 1   -out results/fault-200-seed1.json    # commit 49b4d83
go run ./bench/faultbench -mode fault -runs 200 -seed 201 -out results/fault-200-seed201.json  # commit 1858855
go run ./bench/faultbench -mode fault -runs 200 -seed 401 -out results/fault-200-seed401.json  # commit e2b396b
```

| | seed1 (before fixes) | seed201 (fix 1) | seed401 (fixes 1 and 2) |
| --- | --- | --- | --- |
| fault runs / clean runs | 200 / 200 | 200 / 200 | 200 / 200 |
| payments | 20000 | 20000 | 20000 |
| lost workflows | 0 | 0 | 0 |
| failed workflows | 0 | 0 | 0 |
| **duplicate step executions** (history + effects) | **0** (0 + 0) | **0** (0 + 0) | **0** (0 + 0) |
| orphan / missing effects | 0 / 0 | 0 / 0 | 0 / 0 |
| money mismatches per payment | 0 | 0 | 0 |
| **ledger invariant violations**, end of run | **0** | **0** | **0** |
| ledger violations in continuous checks (checks run) | 0 (2557) | 0 (2550) | 0 (2489) |
| ledger transfers | 24122 | 23694 | 24292 |
| kills / pauses executed (skipped: target already down) | 498 / 185 (117) | 511 / 185 (104) | 504 / 176 (120) |
| workflows held by killed / paused workers | 587 / 190 | 584 / 167 | 556 / 158 |
| step keys executed more than once (extra calls) | 6410 (7193) | 6324 (7051) | 6202 (6942) |
| stale writes refused by fencing | 202 | 163 | 150 |
| recovery after kill, ms: median / p99 / max | 1017.1 / **2518.3** / 3175.4 | 1017.5 / 1894.9 / 2571.7 | 1016.9 / **1047.1** / 2044.6 |
| recovery after pause, ms: median / p99 / max | 1017.4 / 2133.9 / 3011.5 | 1020.4 / 2032.4 / 2212.5 | 1016.3 / **1048.5** / 2027.5 |
| paused-worker workflows no other worker resumed | 13 | 1 | 0 |
| ledger serialization retries | not recorded | 1948 | 1995 |
| outcomes: settled / compensated / declined | 10457 / 8478 / 1065 | 10249 / 8730 / 1021 | 10507 / 8466 / 1027 |

Recovery time is measured per workflow that a killed or paused worker held
at the moment of the fault: the time from the fault (database clock) to the
next history write for that workflow by a different worker. The median
sits just above the 1 s lease, as designed: the next worker can only claim
once the dead worker's lease runs out. "Step keys executed more than once"
shows the faults did force re-execution thousands of times; "duplicate step
executions" is the number of times that led to a step being recorded twice
or an effect being applied twice. In these fault runs 42–44% of payments
end compensated, mostly from insufficient funds (100 payments over 10
customers), which exercises the compensation paths heavily.

### Bugs the fault runs led to

**1. A worker paused inside a commit transaction stranded its workflow**
(fixed in `d68bffa`). The paused session kept its row lock on the task;
claimers use `SKIP LOCKED`, so nobody could take the workflow over however
long ago the lease expired, and fencing never came into play because nobody
could claim and bump the token. Safe (the stalled commit still carried a
current token) but recovery took as long as the pause. In `seed1`, 13
workflows held by paused workers were never resumed by any other worker:
the paused worker finished them itself after waking. Honest account of how
it was found: designing the `SIGSTOP` fault raised the question, and
`TestStalledTransactionDoesNotStrandWorkflow` reproduced it before the
first benchmark finished; the `seed1` numbers are consistent with it. Fix:
`engine.ConfigurePool` sets `idle_in_transaction_session_timeout` to the
lease, so Postgres ends a stalled session and frees the lock. In `seed201`
that count dropped to 1, but the kill-recovery p99 was still 1894.9 ms and
the pause p99 2032.4 ms.

**2. Worker start-up DDL stalled every other worker's writes** (fixed in
`e2b396b`). The `seed201` file records the history of every held workflow
that took more than 1.5 leases to resume. In several, nobody wrote to the
workflow for about two seconds although three other workers were running,
which suggested the live workers were blocked rather than absent. Cause: every worker
ran `schema.Apply` on start, after every restart, and `CREATE INDEX IF NOT
EXISTS` takes a `SHARE` lock even when the index already exists, so a
restarting worker waited behind any open writing transaction and every
other worker's writes queued behind it. Workers now only check that the
schema exists; `tallyflow migrate` applies it once.
`TestApplyQueuesBehindOpenWriters` pins the locking behaviour. In
`seed401` both recovery p99s are 1047.1 and 1048.5 ms. Not every slow case
in `seed201` was this bug: some were double faults, where the worker that
took the workflow over was itself killed or paused moments later, and the
four workflows (from three faults) that took longer than 1.5 leases in
`seed401` all look like that from their recorded timelines and fault lists.

Neither bug ever produced a duplicate step, a lost workflow or a ledger
violation; both were liveness bugs that showed up as recovery time.

### Throughput (no faults)

Drain a backlog: submit 5000 payments, then start 4 workers with 16
workflows each and measure completed payments / (last finish − worker
start). Provider latency and failures off, settlement timer 0, everything
else as in the fault runs. Five repetitions per file, same commit
(`e2b396b`).

```sh
go run ./bench/faultbench -mode throughput -runs 5 -pre-submit -workflows 5000 -customers 2000 \
  -concurrency 16 -settle 0s -min-latency 0s -max-latency 0s -fail-before 0 -fail-after 0 \
  -out results/throughput-5000x5-funded.json
```

| | `throughput-5000x5-funded.json` |
| --- | --- |
| payments per run × runs | 5000 × 5 |
| clean runs | 5 / 5 |
| workflows/s: median (min–max) | **411.0** (408.0–412.5) |
| run duration ms: median (min–max) | 12184 (12113–12262) |
| outcomes: settled / compensated / declined | 19520 / 4254 / 1226 |
| ledger transfers / serialization retries | 51260 / 205850 |

The retry count is the most likely limit: 205,850 serialization retries
against 51,260 transfers, about four per transfer, because every payment
posts a fee leg to the one `platform:fees` account and `SERIALIZABLE`
serializes them. That is a hypothesis from these two numbers; it has not
yet been confirmed by an experiment that removes the hot account.

`results/throughput-5000x5.json` is an earlier run of the same command
without `-customers 2000`. With only 10 customers most balances ran out,
23,468 of 25,000 payments took the short insufficient-funds path, and the
median of 1618.7 workflows/s measures that short path, not the saga. It is
kept for transparency and is not the throughput figure.

### Against the spec's targets

| Target (SPEC.md) | Status this round |
| --- | --- |
| 0 duplicate step executions across 1,000 fault runs (baseline: Celery) | **0 across 600** fault runs (three files above). 1,000 not yet run. Celery baseline not run. |
| 0 ledger violations after 1,000,000 transfers with kills and one failover (baseline: Celery) | **Not met as specified.** 0 violations at the end of every run and in every continuous check, over 24,122 + 23,694 + 24,292 transfers with kills and pauses, no failover. The 1,000,000-transfer failover run is not built. |
| ≥ 70% of Temporal's workflows/s on one 8-core machine | **Not measured.** No Temporal baseline yet; the 411.0 workflows/s median above is on a 20-core shared machine and is not comparable to anything yet. |
| p99 recovery after a worker kill < 2 s | **Met in `seed401`** (1047.1 ms) after two fixes; missed in `seed1` (2518.3 ms). Measured with the 1 s lease against no Temporal baseline. |

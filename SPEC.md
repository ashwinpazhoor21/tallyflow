# Tallyflow: spec

_A durable execution engine on Postgres that runs multi-step money movement exactly once while workers are killed, the database fails over and the network partitions; the hard part is proving no step runs twice and no cent is lost._

Status: Building (started 2026-12-16). Success metrics are fixed here **before** building; results are only what the committed benchmarks produce.

## Success metrics (set before building)
- Duplicate step executions under fault injection: baseline Celery with Postgres and at-least-once retries (expected to duplicate); target 0 across 1,000 fault runs
- Ledger invariant violations after 1,000,000 transfers with random worker kills and one database failover: baseline the same saga on the Celery queue; target 0
- Sustained workflow throughput on one 8-core machine: baseline Temporal dev server with Postgres persistence; target at least 70% of Temporal's workflows per second
- Recovery time after a worker kill (p99 time until the workflow resumes): baseline Temporal default timeouts; target under 2 seconds

## Architecture
- Workflow code is plain Python or Go functions; every step result is appended to an event history in Postgres, and a restarted worker replays the history instead of re-running finished steps.
- Task queue is a Postgres table claimed with SKIP LOCKED plus leases and fencing tokens, so a paused or partitioned worker cannot commit a stale step.
- Side effects go through idempotency keys; the sample workload is a payment saga (authorize, capture, post to ledger, pay out) with compensations on failure.
- Ledger is double-entry with serializable transfers and a balance invariant (debits equal credits, no negative balance) checked continuously.
- Fault injector kills workers, pauses processes, drops and delays connections and fails Postgres over to a replica, on a recorded schedule so every run can be replayed.
- Checker reads the full history after each run and reports duplicate step executions, lost workflows and ledger invariant breaks.
- Metrics and traces (OpenTelemetry) for queue lag, step latency and recovery time; a single dashboard is the only UI.

## Stack
Go (engine and workers), Python SDK, PostgreSQL, Docker Compose, Toxiproxy, OpenTelemetry, Prometheus, GitHub Actions

## Scope
- **minimal_version**: Single Postgres, event history, replay, leases with fencing, one payment saga, a kill-the-worker test and the duplicate-execution checker. Shippable in the first three weeks.
- **in**: Timers and retries with backoff; Compensations (saga); Double-entry ledger with invariant checker; Fault injection with replayable schedules; Throughput and recovery benchmark against Temporal and a Celery retry queue
- **out**: Multi-region replication; A workflow UI; Workflow versioning and migrations; Real payment processor integrations; A custom consensus protocol (Postgres is the source of truth)

## Milestones
- Week 1-2: event history, replay, task queue with leases; deterministic replay tests
- Week 3: payment saga and ledger; minimal version tagged, CI green
- Week 4-5: fault injector and history checker; fix every violation found and write each one up
- Week 6: benchmark harness against Temporal and the Celery baseline on the same machine
- Week 7: failover runs, README with the design decisions and the committed results

## Interview questions this must answer
- Why exactly-once execution is impossible and what is built instead: at-least-once delivery plus idempotent effects plus fencing. Walk through the paused-worker case that leases alone get wrong.
- Deterministic replay: what makes workflow code non-deterministic (time, randomness, map order) and how the engine detects a history mismatch.
- Postgres as the queue: SKIP LOCKED, isolation level chosen for the ledger and why, where it stops scaling and what would replace it.
- A real bug the fault injector found, how the history checker showed it, and the fix.
- How this compares with Temporal's design and where the measured gap in throughput comes from.

## Risks
- Scope creep toward rebuilding Temporal; the out-of-scope list is the guard.
- No direct IBM link beyond validation discipline (the before-and-after comparison work); the story is the correctness method.
- The Temporal comparison must be run fairly (same persistence, same machine) or the number is not defensible.

## Rules
- Every number in the README comes from a committed script and its raw output in `results/`, with the command, commit and date.
- Baselines (Celery retry queue, Temporal) are run on the same machine with the same persistence, or the comparison is not reported.
- Not built yet: anything listed under out of scope.

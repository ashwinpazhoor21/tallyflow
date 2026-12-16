# Walkthrough

This is for learning the code before an interview. It follows one payment
through the engine file by file, then works through the hardest questions an
interviewer is likely to ask, with the honest answer and where the code
answers it, then lists every known limitation.

Numbers in this file come only from files in `results/`; where a number is
quoted, the file is named.

## 1. The request path, file by file

The scenario: a payment of 1,000 cents from `customer:1-3` to
`merchant:1-0`, run by a pool of worker processes, one of which is killed
partway.

### 1.1 Submit — `internal/engine/store.go`, `Store.Submit`

One transaction inserts three rows:

- `workflows` (id, type `payment`, input JSON, status `running`),
- `history` event 1, `WorkflowStarted`, carrying the input,
- `tasks` (one row per workflow; `state = 'ready'`, `visible_at = now`,
  `fencing_token = 0`).

`ON CONFLICT (id) DO NOTHING` makes submit idempotent: a client that times
out and resubmits the same payment id gets the same workflow, not a second
one. Schema and comments: `internal/schema/schema.sql`.

### 1.2 Claim — `internal/engine/worker.go`, `Worker.Run`; `store.go`, `Store.Claim`

Each worker process (`cmd/tallyflow/main.go`, `worker` subcommand) runs one
loop that claims up to `free slots` tasks:

```sql
WITH c AS (SELECT workflow_id FROM tasks
           WHERE state = 'ready' AND visible_at <= now()
           ORDER BY visible_at LIMIT $3
           FOR UPDATE SKIP LOCKED)
UPDATE tasks t SET lease_owner = $1, visible_at = now() + lease,
                   fencing_token = t.fencing_token + 1, claims = t.claims + 1
FROM c WHERE t.workflow_id = c.workflow_id
RETURNING t.workflow_id, t.fencing_token, now()
```

- `SKIP LOCKED`: a row another claimer has locked is skipped, not waited on,
  so claimers never queue behind each other and never take the same row
  (`TestConcurrentClaimsNeverOverlap`: 12 claimers, 300 tasks, each claimed
  once).
- The lease is the same column as visibility: a claimed row is invisible
  until `now() + lease`. Timers and retry backoff reuse it by setting
  `visible_at` to the wake time. One partial index (`tasks_claimable`) serves
  all three.
- The fencing token goes up by one on every claim. It is the worker's proof
  of ownership for every later write.
- All times are the database clock, so worker clocks never need to agree.

### 1.3 Load and heartbeat — `Worker.RunTask`

After the claim the worker loads the workflow type and the whole history
(`Store.Load`). The order matters: any write by a previous owner either
committed before our claim (so we see it) or comes after it (so its token
check fails). There is no window in which a stale write lands unseen.

A heartbeat goroutine renews the lease every `lease/3`
(`Store.Heartbeat`, conditioned on the token). If the heartbeat finds the
token changed, it cancels the activity's context: someone else owns the
workflow now.

### 1.4 Replay — `internal/engine/context.go`

`runWorkflow` calls the workflow function from the top, every time. The
`Context` holds the history and a cursor. The workflow is
`saga.Deps.workflow` in `internal/saga/saga.go`.

`engine.Step(c, "authorize", fn)` → `Context.step`:

1. **Replay.** While the cursor is inside history, the next event must be
   for this step (`StepAttemptFailed`, `StepCompleted` or `StepFailed` with
   the same name). If it is `StepCompleted`, return the recorded JSON; `fn`
   is not called. If the event is for some other command, panic with
   `NonDeterminismError`.
2. **Live.** At the end of history, run `fn` through
   `taskRun.runActivity`, which builds an `Activity` with
   `IdempotencyKey = workflowID + "/" + step`. That key is the same on every
   attempt, on every worker, after every crash.
3. **Record.** On success, `appendLive` → `Store.Append`: one transaction
   runs `fence` (an `UPDATE tasks ... WHERE workflow_id = $1 AND
   fencing_token = $2` that renews the lease; zero rows means `ErrFenced`)
   then inserts the event at `seq = len(history) + 1`. The `(workflow_id,
   seq)` primary key is a second guard: event N can exist once.

Live results are round-tripped through JSON before being returned, so the
value the workflow sees is byte-for-byte the value a later replay will see.

### 1.5 Side effects — `internal/provider/provider.go`, `internal/ledger/ledger.go`

- `Provider.Call` is the simulated card provider. It logs the call
  (`effect_calls`, measurement only), sleeps a random latency, may fail
  *before* applying, applies with `INSERT ... ON CONFLICT
  (idempotency_key) DO NOTHING` and returns the stored answer, and may fail
  *after* applying (the response is "lost"). A repeated key always gets the
  original answer.
- `Ledger.Transfer` posts a double-entry transfer in a `SERIALIZABLE`
  transaction (`TransferTx`): look up the idempotency key, read balances,
  refuse if an ordinary account would go negative, insert the transfer and
  entries, update balances. Serialization failures (`40001`, `40P01`) and a
  concurrent duplicate key rerun the whole transaction.

### 1.6 Failure paths

- **Transient error** (`Context.step`): append `StepAttemptFailed` and, in
  the same transaction, set `visible_at = now + backoff(attempt)`
  (`RetryPolicy.Backoff` in `backoff.go`: exponential, capped, equal
  jitter). Then unwind with a `yield` panic. The retry happens on whichever
  worker claims the task after the wake time; replay counts the recorded
  failures to know the attempt number.
- **Permanent error** (`engine.Permanent`, e.g. insufficient funds) or
  attempts exhausted: append `StepFailed`; `Step` returns `*StepError` and
  the workflow runs its compensations (`saga.go`: void, refund, reverse).
- **Timer** (`Context.Sleep`): append `TimerStarted` and release the task
  until `fire_at` in one transaction; the `fire_at` stored in the event is
  the `visible_at` the same statement wrote. On the next claim, replay finds
  `TimerStarted` without `TimerFired`, checks the database clock, and either
  appends `TimerFired` or releases again until `fire_at` (the case where a
  crash made the task visible early).

### 1.7 The kill

Say the worker is SIGKILLed after the provider applied `capture` but before
`StepCompleted(capture)` committed. Nothing about that workflow changes in
the database: its task row still says `lease_owner = w1`, `visible_at =
(last renewal) + lease`. When that time passes, another worker's claim picks
the row up (token + 1), loads history (which ends at `authorize`), replays
`authorize` from history, and runs `capture` live with the same idempotency
key. The provider returns the stored answer; nothing is captured twice. The
measured gap between the kill and the next history write by another worker
is the recovery time (`internal/faults/faults.go`, end of `Run`).

### 1.8 Finish — `Store.Finish`

When the workflow function returns, `Context.finish` checks that every
recorded event was consumed (a workflow that returns early has diverged).
Then one fenced transaction marks the task `done`, appends
`WorkflowCompleted` (or `WorkflowFailed`) and writes the result to
`workflows`. Non-determinism or a panic in workflow code instead calls
`Store.Block`, which parks the workflow as `blocked` for an operator.

### 1.9 Checking — `internal/checker/checker.go`

After a run the checker reads everything in one `REPEATABLE READ` snapshot
and counts: workflows that never finished (lost), steps completed twice in
history, effects applied twice per payment and operation (counted from the
provider and ledger tables themselves, not from the idempotency mechanism),
effects with no recorded step (orphans), recorded steps with no effect
(missing), history gaps or events after the end, timers that fired early,
each payment's net ledger effect versus its outcome, and the ledger
invariants (`ledger.Check`). `checker_test.go` corrupts a clean run six
different ways and requires each to be caught; `TestCheckerCatchesBrokenIdempotency`
breaks the idempotency keys in real worker processes and requires
duplicates to be reported.

## 2. The hardest questions

### Q1. "Exactly-once is impossible. So what did you build?"

**Honest answer.** A worker can apply a side effect and die before it
records that it did; nothing on the worker's side can make "do the effect"
and "record that it was done" one atomic act when the effect is in another
system. So delivery is at-least-once: a step can *run* more than once. What
is built is at-least-once execution plus idempotent effects plus fencing:

- every effect carries a key that is stable across retries and workers
  (`taskRun.runActivity`), and the receiver dedupes by it
  (`Provider.Call`, `TransferTx`);
- a worker that has lost ownership cannot record anything (`fence`);
- the history primary key means a step result is recorded at most once.

The result is that each step's *effect* happens once and its *result* is
recorded once, even though its code may run several times. The benchmark
reports both sides: how many side-effect keys were called more than once
(`reexecuted_step_keys`, proof the faults forced re-execution) and how
many effects were applied more than once (`duplicate_effects`).

**The catch to say out loud:** this only holds if every effect's receiver
honours the idempotency key. A downstream system without idempotency would
be charged twice, and nothing in the engine can prevent that.

### Q2. "Walk me through the paused worker. Why aren't leases enough?"

Worker A claims a workflow with a 1 s lease, starts a step, and is paused
(a long GC, `SIGSTOP`, a VM migration) for 2 s. Its lease expires. Worker B
claims, re-runs the step and records it. A wakes up still believing it holds
the lease, because it checked the lease before the pause. With leases alone,
A's write lands: a duplicate or out-of-order event, or A releasing or
finishing a task B owns.

The fix: A's ownership is a token, not a time. B's claim incremented the
token; every write A makes is `UPDATE tasks ... WHERE fencing_token =
<A's token>` in the same transaction as the write, so it matches zero rows
and A gets `ErrFenced`. The check and the write are atomic inside
Postgres, so there is no gap for a pause to fall into.

Where: `TestPausedWorkerIsFenced` (`internal/engine/store_test.go`) tries
every kind of write from A; `TestPausedWorkerProcessIsFenced`
(`internal/faults/faults_test.go`) does it with real processes and
`SIGSTOP`/`SIGCONT`.

**Nuances to volunteer:**

- A lease that expired but that *nobody else claimed* is still usable: the
  token has not moved, so no one else can have done the work
  (`TestExpiredButUnclaimedLeaseStillCommits`).
- The `(workflow_id, seq)` primary key alone would also stop most stale
  history appends. The token is what protects the task row itself
  (heartbeat, release, finish), and it makes the rejection explicit.
- The token is **not** passed to the payment provider. The provider is
  protected by the idempotency key only. A system with a stronger story
  forwards the token so the downstream store rejects lower tokens.
- Leases and tokens only help once the stale worker's row lock is gone.
  See Q4 for the stalled-transaction problem this caused.

### Q3. "What makes workflow code non-deterministic, and how do you detect it?"

Anything that can differ between the first run and a replay: wall-clock
time, random numbers, map iteration order, reading a database or calling an
API directly from workflow code, goroutines, and changing the code while
workflows are in flight. The rule is that workflow code decides only from
its input and from step results, which come from history on replay.

Detection (`context.go`): each `Step` or `Sleep` must match the next
recorded event by kind and name; a workflow that returns while recorded
events remain has also diverged; and names must be unique within a run.
A mismatch raises `NonDeterminismError` and the worker parks the workflow
as `blocked` rather than guessing (`TestNonDeterminismDetected`,
`TestMapOrderNonDeterminismDetected`,
`TestNonDeterministicWorkflowIsBlocked`).

**What it does not catch:** it compares command kind, name and order, not
arguments. Code that calls the same step with a different amount on replay
is not detected (the recorded result is returned). There is no `Now()` or
`Random()` that records its value in history, and there is no versioning
API, so changing in-flight workflow code is unsupported (versioning is out
of scope in `SPEC.md`).

### Q4. "Why Postgres as a queue? Where does it stop scaling?"

**Why:** the history, the queue and the ledger live in one database, so a
step's result and the queue state change in one transaction (`Store.Append`
appends the event and moves `visible_at` together). That removes a whole
class of "queue says done, database says not" bugs, and a payments team
already runs Postgres. `FOR UPDATE SKIP LOCKED` gives contention-free
claiming without a separate broker.

**Two bugs this choice caused**, both liveness bugs, neither ever producing
a duplicate, a lost workflow or a ledger violation (details and numbers in
the README's Results section):

1. *A worker paused between `BEGIN` and `COMMIT` keeps its row lock on the
   task.* Claimers use `SKIP LOCKED`, so they skip that row, and the
   workflow cannot move however long ago the lease expired; fencing cannot
   help because nobody can claim and bump the token. Fix:
   `engine.ConfigurePool` sets `idle_in_transaction_session_timeout` to the
   lease, so Postgres ends the stalled session and frees the lock.
   `TestStalledTransactionDoesNotStrandWorkflow` shows both behaviours.
2. *Worker start-up ran DDL.* `CREATE INDEX IF NOT EXISTS` takes a `SHARE`
   lock even when the index exists, so every restarted worker waited
   behind any open writer and every other worker's writes queued behind
   it. Fix: workers only check the schema exists; `tallyflow migrate` runs
   it once. `TestApplyQueuesBehindOpenWriters` pins the lock behaviour.

**Where it stops scaling:**

- Every step writes the task row (fence) and heartbeats write it every
  `lease/3`. Under MVCC each update is a new row version, so the tasks
  table and its index churn and depend on autovacuum keeping up.
- Workers poll. Idle polling costs queries and adds up to a poll interval
  of latency; `LISTEN/NOTIFY` would cut both.
- All writes go to one primary. Throughput is bounded by one machine's
  WAL and commit rate, and every worker holds connections.
- The replacement at larger scale is what Temporal does: shard workflows by
  id across many history partitions (each owned by one node), and separate
  workflow tasks from activity tasks so long activities do not hold the
  workflow.

### Q5. "Which isolation level for the ledger, and why?"

`SERIALIZABLE`. A transfer is read-then-write three times over: look up the
idempotency key then insert; read balances then check "not negative" then
debit; touch several accounts at once. Under `SERIALIZABLE`, Postgres aborts
any transaction whose reads were invalidated by a concurrent commit, so the
code is correct as written, and `Transfer` reruns it on `40001`/`40P01`.

`TestIsolationLevelDecidesOverdraft` (`internal/ledger/ledger_test.go`)
shows the difference deterministically: two transactions both read a
balance of 100 and both withdraw 80. Under `READ COMMITTED` both commit and
the account ends at -60 (and `ledger.Check` reports it). Under
`SERIALIZABLE` the second gets `40001`.

**Trade-off:** retries and wasted work under contention. Every payment
touches `platform:fees`, so that row is hot and concurrent transfers
conflict on it: the throughput benchmark
(`results/throughput-5000x5-funded.json`) recorded 205,850 serialization
retries for 51,260 transfers. Alternatives an interviewer may push on: `SELECT ... FOR
UPDATE` on the accounts under `READ COMMITTED` (pessimistic, no retries,
must remember to lock every row you check), a `CHECK (balance >= 0 OR
allow_negative)` constraint (cheap extra guard for the one-row invariant;
not added yet), or not keeping a running balance on hot system accounts.

### Q6. "How does this compare with Temporal, and where does the gap come from?"

Not measured yet. The Temporal baseline (same machine, same Postgres) is
milestone 6, so no throughput ratio can be quoted. What exists is this
engine alone: a median of 411.0 workflows/s over five backlog-drain runs
(`results/throughput-5000x5-funded.json`) on a shared 20-core machine. The design differences
that will explain a gap either way:

- Temporal keeps a workflow's state cached on a sticky worker and only
  replays on a cache miss. This engine replays the full history on every
  claim, so a workflow with n steps does O(n²) replay work in total.
- Temporal runs activities as separate tasks with their own timeouts and
  heartbeats; here an activity runs inside the workflow task and holds the
  workflow's lease.
- Temporal shards history across partitions and pushes tasks to long-poll
  pollers; this engine has one table and polls.
- In this engine's favour: one database, one transaction per step, no
  separate cluster to run.

### Bonus: "A real bug the fault injector found?"

Use bug 2 from Q4; it is the one the benchmark data actually pointed at.
The story, in order:

1. `results/fault-200-seed201.json` (after fixing bug 1) still had a
   kill-recovery p99 of 1894.9 ms and a pause-recovery p99 of 2032.4 ms,
   against a median just above the 1 s lease.
2. The harness records the history timeline of every held workflow that
   took more than 1.5 leases to resume. Some of those timelines showed no
   write by anyone for about two seconds while three other workers were
   running, which suggested the live workers were blocked, not absent.
3. Every worker restart (one after every kill) ran `schema.Apply`. A
   manual experiment and then `TestApplyQueuesBehindOpenWriters` showed
   `CREATE INDEX IF NOT EXISTS` waiting behind an open writer even though
   the index existed; Postgres's lock queue then makes every later writer
   wait behind the DDL.
4. After the fix, `results/fault-200-seed401.json` has kill and pause p99s
   of 1047.1 ms and 1048.5 ms, and its remaining slow recoveries look like
   double faults (the new owner was itself killed or paused).

Be precise about bug 1: it came from reasoning about the pause fault and a
targeted test, not from the random schedule; the `seed1` data (13
paused-worker workflows that no other worker ever resumed) is consistent
with it. And be precise about what the checker has *not* found: no
duplicate step, lost workflow or ledger violation in 600 fault runs, so
there is no safety-bug story yet. The negative control
(`TestCheckerCatchesBrokenIdempotency`) is the evidence that the checker
would have reported one.

## 3. Known limitations

Correctness and semantics

- Effects are exactly-once only where the receiver honours idempotency
  keys. The engine cannot protect an effect that has none.
- The fencing token is not forwarded to the provider.
- Idempotency keys are `workflow id + step name`. Renaming a step breaks
  both replay and dedupe for in-flight workflows; there is no versioning.
- Non-determinism detection checks command kind, name and order, not
  arguments. No recorded `Now()`/`Random()` helpers.
- Workflow code must not recover panics (the engine unwinds with them).
  A panic in workflow code parks the workflow as `blocked`; nothing retries
  it automatically.
- Steps are sequential: there is no way to run two steps of one workflow in
  parallel.
- An ambiguous provider error is retried up to 50 times
  (`saga.longRetry`). If all fail, the workflow compensates or fails even
  though the provider may have applied the call; the checker would then
  report an orphan effect.

Performance and operations

- Full replay on every claim (no sticky cache).
- Activities run inside the workflow task; a long activity holds the
  workflow lease and depends on heartbeats.
- Polling, not push. Idle workers query every poll interval (20 ms default,
  with jitter).
- Recovery after a kill is bounded below by the lease (1 s default): the
  next worker can only claim once the dead worker's lease runs out.
- Hot ledger accounts (`platform:fees`, `external:payouts`) cause
  serialization retries. `results/throughput-5000x5-funded.json` records
  205,850 retries for 51,260 transfers; that this is what limits
  throughput is a hypothesis, not yet tested by removing the hot account.
- The `history` and `effect_calls` tables grow without bound; there is no
  archival.
- No metrics, traces or dashboard yet (OpenTelemetry is in the spec, not
  built).

Measurement

- The payment provider is simulated, in the same Postgres database. It
  models latency, failures and lost responses, not a real network.
- Faults injected so far: worker `SIGKILL` and `SIGSTOP`/`SIGCONT` only.
  No database failover, no dropped or delayed connections (Toxiproxy), no
  disk faults. Those are milestones 4 and 7.
- The fault schedule is reproducible from the seed; the timing of a fault
  relative to the workload is not, because it depends on the OS scheduler.
- Benchmarks ran on a 20-core Apple M1 Ultra shared with other projects'
  benchmarks, not on the 8-core machine the spec names. Load average at the
  start of each benchmark is recorded in its results file.
- Unit tests run Postgres with `fsync=off` for speed; benchmarks use the
  defaults (`fsync=on`, `synchronous_commit=on`).
- Spec targets not attempted this round: 1,000 fault runs (600 were run),
  1,000,000 transfers with a database failover, the Celery and Temporal
  baselines.
- The fault runs use 100 payments over 10 customers, so 42–44% of payments
  end compensated, mostly on insufficient funds. Good for exercising
  compensations; not a realistic payment mix.
- Recovery time is measured as "next history write by another worker", so
  it includes re-running the interrupted step, not just the claim.
- The Python SDK is not built.

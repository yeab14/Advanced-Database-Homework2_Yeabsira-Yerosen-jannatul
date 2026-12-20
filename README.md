# Advanced Databases – Homework 4

Group: Yerosen Hunduma Demise, Jannatul Ferdousi Sohana, Yeabsira Dereje Alemayhu

| Task | Done by | Report |
|---|---|---|
| 1. Isolation levels | Yerosen | [docs/homework4-isolation-and-deadlock-avoidance.md](docs/homework4-isolation-and-deadlock-avoidance.md) |
| 2. Deadlock avoidance (timestamps) | Yerosen | same report |
| 3. Atomic lock acquisition | Sohana | [section below](#homework-4-concurrency-control-system-setting--atomic-lock-acquisition-task-3) |
| 4. Deadlock detection | Yeabsira | [docs/homework4-task4-deadlock-detection.md](docs/homework4-task4-deadlock-detection.md) |

## How to run

Requires Java 21 or newer. Run every command from the repository root. No code changes are needed.

| Step | Command | Expected result |
|---|---|---|
| Tests, Tasks 1–2 | `./hw4 test` | `Both timestamp policies passed rollback and lock-release tests.` |
| Tests, Task 4 | `./hw4-task4 test` | `All 16 Task 4 tests passed.` |
| Task 1 | `./hw4 baseline ru` | dirty reads > 0 |
| | `./hw4 baseline rc` | `dirty_reads=0` |
| | `./hw4 baseline serial` | `dirty_reads=0 non_repeatable_reads=0` |
| | `timeout 35s ./hw4 baseline rr` | hangs (deadlock), stopped by the timeout |
| Task 2 | `./hw4 oldest_first rr` | `10 of 10` writers done, `dirty_reads=0 non_repeatable_reads=0` |
| | `./hw4 youngest_first rr` | same |
| Task 3 | `./hw4-task4 task3 2` | `dirty_reads=0 non_repeatable_reads=0` (strategy 0, 1 or 2) |
| Task 4 | `./hw4-task4 youngest eager rr` | `deadlocks=` > 0, `dirty_reads=0 non_repeatable_reads=0 verified=OK` |
| | `./hw4-task4 youngest eager rr 10 40 150` | many deadlocks, `verified=OK` |

Each run ends with one `[RESULT]` line that contains these values.

Task 4 options: `./hw4-task4 <youngest|fewest_locks|requester> <eager|timeout:MS|periodic:MS> <rc|rr> [writers] [updates] [hot_set]`

Benchmark of Tasks 2, 3 and 4 (optional, about 15 minutes): `./scripts/benchmark_hw4.sh`.
Our results: [results/hw4/summary.md](results/hw4/summary.md).

---

## Homework 4: Concurrency Control, System Setting & Atomic Lock-Acquisition (Task 3)

Author: Jannatul Ferdousi Sohana. Responsibilities: system setting, architecture documentation and Task 3.

### 1. System setting

The project simulates and evaluates concurrency control, SQL isolation levels and deadlock handling
with a multi-threaded in-memory database written in Java (`LockingTable`).

**Table.** One in-memory table (`tableData`) with 5,000,000 tuples (`numTuples`). Each tuple has
three attributes:

1. `DATA_ID`: primary identifier (0 to 4,999,999).
2. `DATA_VALUE`: random floating-point value (0.0 to 50.0).
3. `MODIFIED_BY`: id of the last writer that updated the tuple (initially -1, `NOT_MODIFIED`).

**Workload.** A fixed thread pool (`ThreadPoolExecutor`) runs two kinds of transactions:

* **Reader** (`Reader.java`): one long, read-only transaction that scans the whole table twice and
  repeats this until all writers are done. It counts:
  * dirty reads (`un_commited`): a tuple modified by a writer that has not committed yet;
  * non-repeatable reads (`non_repeatable`): a value that changed between the first and the second scan.
* **Writers** (`Writer.java`): 10 concurrent update transactions by default (`numTasks`). Each writer
  updates its own list of random, distinct tuple ids (`ids_to_update`, default
  `numQueriesPerTask = 100`). Each update waits 10 ms (`ADDITIONAL_WRITE_COST`) to simulate disk I/O.

**Locking.** Every tuple has a fair Java `Semaphore` (`rowLocks`) with `numTasks` permits:

* read lock (`getReadLock`): 1 permit, so several readers can hold it;
* write lock (`getWriteLock`): all `numTasks` permits, so the writer is alone.

Only reads and updates exist (no insert or delete, so no phantoms). Lock acquire and release are
provided by the starter code.

### 2. Task 3: atomic lock-acquisition phase

#### 2.1 Idea

In the baseline (Task 1) and in Task 2, a writer locks its tuples one by one and keeps the locks it
already has while it waits for the next one. In Task 1 this leads to deadlocks; Task 2 resolves the
conflicts by aborting and rolling back transactions.

Task 3 removes the cause instead. `Writer.update_atomic_locking()` works in two phases:

1. **Lock phase.** The writer tries to get **all** write locks in `ids_to_update` without waiting
   (`LockingTable.tryGetWriteLock()`, a non-blocking `tryAcquire`).
2. **All or nothing.** If even one lock is taken, the writer releases every lock it got in this
   attempt (`releaseWriteLock()`). So it never holds a lock while waiting: no hold-and-wait, no deadlock.
3. **Wait and retry.** It waits according to the chosen strategy and starts the lock phase again.
4. **Update phase.** With all locks held, it updates all tuples, sets `comitted = true` and releases
   all locks.

Bug fix: `Reader.run()` ran out of memory (`java.lang.OutOfMemoryError`) because `myReadLocks` kept
growing across scans. It now calls `begin_of_transaction()` at the start of each loop.

#### 2.2 Code changes

* `LockingTable.java`: added `tryGetWriteLock(int tid, Transaction t)`, a non-blocking write lock
  (`Semaphore.tryAcquire(numTasks)`).
* `Writer.java`: added `update_atomic_locking()` with three waiting strategies
  (`Writer.waitingStrategy`), used for `REPEATABLE_READ`.
* `Reader.java`: calls `begin_of_transaction()` in the main loop to clear the stored read locks.

### 3. Results (Task 3)

All runs: 10 writers, `REPEATABLE_READ`. No run deadlocked and no run had a dirty or
non-repeatable read.

#### 3.1 Waiting strategies (100 updates per writer)

| Strategy | Wait after a failed attempt | Total time (ms) | Reader executions |
|---|---|---:|---:|
| 0: constant | 10 ms | 2,616 | 2 |
| 1: random | uniform 1–20 ms | 2,621 | 2 |
| 2: exponential backoff | 2^attempt ms, at most 200 ms, plus jitter | 5,495 | 14 |

Single runs. A rerun on Yeabsira's laptop showed the same pattern: 3,427 / 3,526 / 6,624 ms.

**Do the strategies matter? Yes.** Constant and random waits are about equally fast. Exponential
backoff takes about twice as long, because a writer that failed several times waits up to 200 ms,
even when its locks are already free again.

The reader counted more executions with exponential backoff (14 instead of 2). This is mainly
because the run lasted longer: the reader repeats its two scans until all writers are done. It does
not mean that the reader got faster. In the 5-run benchmark the reader completed 1–3 executions at
100 updates.

#### 3.2 Workload size and comparison with Task 2

Exponential backoff (strategy 2), total time in ms. Our single run, and the median of 5 runs from the
[benchmark](results/hw4/summary.md) (min–max in brackets):

| Updates per writer | Single run | Benchmark median | Task 2 oldest-first | Task 2 youngest-first |
|---:|---:|---:|---:|---:|
| 50 | 1,629 | 1,831 (1,764–5,279) | 2,304 | 2,859 |
| 100 | 5,495 | 2,823 (2,701–3,823) | 3,399 | 2,804 |
| 200 | 13,285 | 5,520 (4,931–16,477) | 5,518 | 4,798 |

* The time grows with the number of locks per writer: a writer must find **all** its locks free at
  the same moment, and that gets less likely the more locks it needs.
* Task 3 is fastest of the three at 50 updates, equal to youngest-first at 100, and equal to
  oldest-first at 200.
* The spread is large: at 200 updates one of five runs took 16.5 s. The timing of the backoff decides
  how often writers run into each other again.

### 4. How to run

Without changing the code:

```bash
./hw4-task4 task3 <strategy 0|1|2> [writers] [updates]
./hw4-task4 task3 2 10 100
```

Or, as before: set `Writer.waitingStrategy` and `LockingTable.numQueriesPerTask` in
`LockingTable.main()` and run it.

## Homework 4 — Isolation levels and timestamp-based deadlock avoidance (Yerosen)

### Isolation levels and deadlock experiments

The [locking benchmark](TimestampLockingTable.java) reuses the supplied table,
reader, writer and semaphore-based locks. The baseline supports all four
isolation levels and uses incremental acquisition in the row-locking modes.
It reports reader executions, writer completion time, dirty reads and
non-repeatable reads.

Results from the validation run with 10 writers, 100 updates per writer and
5,000,000 tuples:

| Isolation level | Writer time (ms) | Reader executions | Dirty reads | Non-repeatable reads |
|---|---:|---:|---:|---:|
| Read uncommitted | 2,027 | 42 | 20,903 | 459 |
| Read committed | 2,048 | 1 | 0 | 14 |
| Repeatable read | Deadlock (timeout) | 0 | — | — |
| Serializable | 10,326 | 3 | 0 | 0 |

Read uncommitted uses no locks in this simulator. Read committed prevents
dirty reads by holding write locks until commit and releasing each read
lock after use. Repeatable read also retains read locks
across the two scans. Serializable uses an exclusive table lock. All
completed repeatable-read and serializable baseline runs had zero anomalies.
One writer executing one update completed successfully, while one writer
executing 100 updates deadlocked with the reader under repeatable read.

### Timestamp-based deadlock avoidance

- **Oldest-first:** an older requester aborts a younger transaction holding
  the required lock.
- **Youngest-first:** a younger requester aborts an older transaction holding
  the required lock.

Each transaction receives a timestamp and retains it on retry. A shared
monitor synchronizes ownership, cancellation and commit. The aborted writer
restores its original tuple values before releasing its locks and retries
the transaction. Priority-ordered waits prevent circular waits between
uncancelled transactions.

All 14 timestamp runs completed, including 20 writers with 200 updates
each. Every run had zero dirty reads. Under repeatable read, there were
also zero non-repeatable reads. The tests cover conflicting writes,
rollback, lock release, interrupted read-lock acquisition and retry.

Repeatable-read validation results with 10 writers:

| Updates per writer | Strategy | Writer time (ms) | Total time (ms) | Reader executions |
|---:|---|---:|---:|---:|
| 50 | Oldest-first | 1,416 | 1,820 | 2 |
| 50 | Youngest-first | 1,043 | 1,355 | 1 |
| 100 | Oldest-first | 2,834 | 3,144 | 3 |
| 100 | Youngest-first | 2,110 | 2,486 | 1 |
| 200 | Oldest-first | 4,521 | 4,871 | 2 |
| 200 | Youngest-first | 4,168 | 4,487 | 1 |

The total time includes the reader's final two-scan transaction and is
the metric to use for comparison with the atomic lock-acquisition
experiment. Timings depend on the machine and transaction scheduling.

### How to test isolation levels and deadlock avoidance

Run the commands from the repository root. Check that Java 21 or later is
installed.

```bash
java -version
javac -version
```

#### Step 1 — Run the correctness tests

```bash
./hw4 test
```

The final message should be `Both timestamp policies passed rollback and
lock-release tests.`

#### Step 2 — Test the four isolation levels

The [hw4 launcher](hw4) compiles and runs the benchmark. Pass the strategy
and isolation level, with optional writer and update counts. The defaults
are 10 writers and 100 updates per writer. Run `./hw4 --help` for usage.

```bash
./hw4 baseline ru
./hw4 baseline rc
timeout 35s ./hw4 baseline rr
./hw4 baseline serial
```

Compare the `[RESULT]` lines. Read uncommitted can show both anomalies,
read committed must have zero dirty reads, and serializable must have
zero of both. The repeatable-read baseline may print `Deadlock?`
repeatedly until the timeout stops it.

#### Step 3 — Test deadlocks with one writer

```bash
./hw4 baseline rr 1 1
timeout 35s ./hw4 baseline rr 1 100
```

The first run should complete. In the recorded 100-update run the reader
and writer waited for each other's locks until the timeout. A timeout
is expected in this deadlock experiment.

#### Step 4 — Test oldest-first and youngest-first

```bash
./hw4 oldest_first rr
./hw4 youngest_first rr
./hw4 oldest_first rc
./hw4 youngest_first rc
```

Both strategies should print `[WRITERS DONE] 10 of 10`. Under repeatable
read, `dirty_reads` and `non_repeatable_reads` should both be zero. Read
committed allows non-repeatable reads. The abort counts depend on the
order in which the transactions request locks.

#### Step 5 — Compare workload sizes

```bash
for queries in 50 200; do
  ./hw4 oldest_first rr 10 "$queries"
  ./hw4 youngest_first rr 10 "$queries"
done
./hw4 oldest_first rr 20 200
./hw4 youngest_first rr 20 200
```

Compare `writer_ms` (time until all writers complete), `total_ms` (also
includes the reader's last transaction), and `reader_executions` (number
of completed pairs of full-table scans).

See the [detailed isolation and deadlock-avoidance report](docs/homework4-isolation-and-deadlock-avoidance.md)
for the synchronization explanation, full benchmark tables, and assignment
verification results.

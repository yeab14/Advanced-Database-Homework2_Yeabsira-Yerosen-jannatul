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

Author: Sohana
Assigned Responsibilities: System Setting & Architecture Documentation, Task 3 (Atomic Lock-Acquisition Phase & Waiting Strategies)

1. System Setting & Experimental Architecture

This project simulates and evaluates concurrency control mechanisms, SQL isolation levels, and deadlock-handling protocols using a multi-threaded in-memory database prototype implemented in Java (LockingTable).

1.1 Database Schema & Storage Model

• Table Structure: A single in-memory table (tableData) initialized with 5,000,000 tuples (numTuples).
• Tuple Attributes: Each tuple contains three attributes:
	1. DATA_ID: Primary identifier (0 to 4,999,999).
	2. DATA_VALUE: Randomly generated floating-point value (0.0 to 50.0).
	3. MODIFIED_BY: Stores the ID of the last Writer transaction that updated the tuple (initialized to -1 / NOT_MODIFIED).

1.2 Transaction Workload

The workload executes concurrently using a fixed thread pool (ThreadPoolExecutor) with two types of transactions:
• Reader Transaction (Reader.java): A single analytical, read-only transaction that repeatedly performs two consecutive full-table scans until all writer tasks terminate. It measures read throughput and checks for concurrency anomalies:
	• Dirty Reads (un_commited): Verifies whether a modified tuple belongs to an uncommitted writer (comitted == false).
	• Non-Repeatable Reads (non_repeatable): Compares tuple values between the first and second scans.
• Writer Transactions (Writer.java): Multiple concurrent update transactions (default: numTasks = 10). Each writer updates a unique, unordered array of randomly selected tuple IDs (ids_to_update, default: numQueriesPerTask = 100). Each update includes an artificial latency (ADDITIONAL_WRITE_COST = 10 ms) to emulate disk I/O cost.

1.3 Locking Mechanism & Simplifications

• Semaphore-Based Locking: Tuple-level concurrency control is managed via an array of fair Java Semaphore objects (rowLocks), initialized with numTasks permits per tuple:
	• Shared Read Lock (getReadLock): Acquires 1 permit, allowing concurrent reads.
	• Exclusive Write Lock (getWriteLock): Acquires all numTasks permits, guaranteeing exclusive write access.
• Model Simplifications: Only READ and UPDATE operations are supported (no INSERT/DELETE, hence phantom reads are excluded), and basic lock acquisition/release primitives are pre-implemented.

2. Task 3: Atomic Lock-Acquisition Phase


2.1 Motivation & Approach

In standard REPEATABLE_READ execution (Task 2), writers acquire locks incrementally while holding previously acquired locks, leading to circular wait conditions (deadlocks) and costly transaction rollbacks.
To prevent deadlocks without rolling back partially executed writes, I implemented a two-phase Atomic Lock-Acquisition Protocol in Writer.java (update_atomic_locking()):
1. Atomic Lock-Acquisition Phase: Before performing any tuple updates, a writer attempts to acquire all required write locks in ids_to_update using a non-blocking tryAcquire() wrapper (LockingTable.tryGetWriteLock()).
2. All-or-Nothing Release: If even a single lock is unavailable, the writer immediately releases all locks acquired so far in that attempt (releaseWriteLock()), avoiding hold-and-wait deadlocks.
3. Backoff & Retry: The thread backs off according to a configurable waiting strategy before retrying from scratch.
4. Execution & Commit Phase: Once all locks are secured simultaneously, the writer safely performs all updates, sets comitted = true, and releases all locks.
(Bug Fix Note: Resolved a java.lang.OutOfMemoryError in Reader.run() by calling this.begin_of_transaction() at the start of each scan loop so myReadLocks does not accumulate stale lock IDs across iterations.)

3. Code Changes Summary

• LockingTable.java: Added tryGetWriteLock(int tid, Transaction t) for non-blocking exclusive lock acquisition using Semaphore.tryAcquire(numTasks).
• Writer.java: Implemented update_atomic_locking() with three selectable backoff strategies (Writer.waitingStrategy) and integrated it into the REPEATABLE_READ execution path.
• Reader.java: Added this.begin_of_transaction() inside the main while loop to clear stored read locks between full-table scans.

4. Experimental Evaluation (Task 3)

All experiments were executed with numTasks = 10 under REPEATABLE_READ isolation. Across all runs, 0 deadlocks and 0 concurrency anomalies (no dirty reads or non-repeatable reads) occurred.

4.1 Comparison of Waiting Strategies (numQueriesPerTask = 100)


Strategy ID	Waiting Strategy	Description	Total Execution Time (ms)	Reader Scans Completed	Anomalies Detected
0
	Constant Sleep	Fixed 10 ms sleep after failed lock attempt	2616.0 ms	2	0
1
	Random Sleep	Uniform random sleep (1–20 ms)	2621.0 ms	2	0
2
	Exponential Backoff	Exponential wait (\(2^{\text{attempt}}\) ms, capped at 200 ms) + jitter	5495.0 ms	14	0

Key Observation: Constant (2616 ms) and Random (2621 ms) backoff achieve the fastest writer completion time because writers aggressively retry and acquire locks quickly. However, Exponential Backoff yields a 7x higher reader throughput (14 full-table scans vs. 2), as backing off longer gives the long-running analytical Reader transaction windows to acquire read locks without starvation.

4.2 Scalability Across Varying Workload Sizes (waitingStrategy = 2)

(Ready for direct comparison with Task 2 benchmark results)

numQueriesPerTask	Task 3 Execution Time (ms)	Reader Scans Completed
50
	1629.0 ms	2
100
	5495.0 ms	14
200
	13285.0 ms	34

Key Observation: As numQueriesPerTask increases from 50 to 200, each writer requires more exclusive locks simultaneously, increasing lock contention with the full-table Reader scan. Exponential backoff gracefully prevents livelock/deadlock while scaling linearly with workload size.

5. How to Run

1. Open LockingTable.java.
2. In main(), configure Writer.waitingStrategy (0, 1, or 2) and LockingTable.numQueriesPerTask.
3. Run LockingTable.main().

Without editing the code: `./hw4-task4 task3 <0|1|2> [writers] [updates]`, for example `./hw4-task4 task3 2 10 100`.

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

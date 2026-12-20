# Homework 4 — Tasks 1 and 2

**Yerosen Hunduma Demise · Advanced Database · 18 December 2026**

## Running the experiments

`TimestampLockingTable` extends `LockingTable`. Its reader and writer
classes extend `Reader` and `Writer`. The baseline uses the original
incremental write-lock acquisition for repeatable read. Sohana's Task 3
experiment runs through `LockingTable.main()`.

Run from the repository root with Java 21 or later:

```bash
./hw4 baseline ru
./hw4 baseline rc
timeout 35s ./hw4 baseline rr
./hw4 baseline serial

./hw4 oldest_first rr
./hw4 youngest_first rr
```

The arguments are strategy, isolation level, and optionally the number of
writers and updates per writer (defaults: 10 and 100).
Both timestamp strategies support `rc` and `rr`.
The baseline repeatable-read run may deadlock. Stop that run with a timeout.
The runner compiles the Java sources and uses a 1 GiB maximum heap by default.
Set `HW4_HEAP` to change the heap size if necessary.

## Experimental setup

- Intel Core i5-6300U, four logical CPUs, OpenJDK 21.0.13.1, 1 GiB maximum heap.
- 5,000,000 tuples, initial random seed 123456, and the original 10 ms
  artificial write cost per update.
- One reader and ten writer transactions in the main experiment. As in the
  provided program, the executor has ten threads. With one writer, the
  experiment uses two executor threads so the reader and writer can both run.
- The initial benchmark tables report one measured run per configuration.
  Writer IDs and update targets are generated from the same initial seed
  before execution.
- `writer_ms` measures execution through the completion of every writer,
  excluding construction of the table and transactions. `total_ms` includes
  completion of the reader's last pair of scans. `reader_executions` is the
  number of completed two-scan reader transactions.
- The reader uses the original scans and locking rules. The baseline does not
  retain read-lock IDs, which avoids allocating a list of millions of IDs
  when checking the original locking behavior. The timestamp strategies track
  only currently held read locks.

## Task 1 — Isolation levels

Results with ten writers and 100 updates per writer:

| Isolation level | Writers finished | Writer time (ms) | Total time (ms) | Reader executions | Dirty reads | Non-repeatable reads |
|---|---:|---:|---:|---:|---:|---:|
| Read uncommitted | 10/10 | 2,031 | 2,112 | 40 | 20,284 | 477 |
| Read committed | 10/10 | 2,052 | 2,416 | 1 | 0 | 14 |
| Repeatable read | 3/10 | timeout | timeout | 0 | — | — |
| Serializable (table lock) | 10/10 | 10,299 | 10,359 | 3 | 0 | 0 |

Anomaly counts are observations during the reader's scans, so the same tuple
may be counted more than once. The unfinished repeatable-read run was stopped
after a 25-second process timeout and has no completed makespan.

### Task 1a — How the existing locks enforce isolation

- **Read uncommitted:** in this simplified implementation, neither the reader
  nor the writers request locks. The reader can observe an in-progress update
  and different values between scans. Both anomalies were observed.
- **Read committed:** writers acquire exclusive row locks and retain them until
  commitment. The reader takes a shared row lock for each access, releasing it
  immediately afterwards. It can only read committed values, and an update
  between the two accesses can cause a non-repeatable read. The run observed
  14 non-repeatable reads and zero dirty reads.
- **Repeatable read:** the reader holds every shared row lock acquired in the
  first scan until it has read that row again in the second scan. Writers hold
  exclusive locks until commitment. Updates cannot change the values between
  the two reads. Incremental acquisition allows circular waits.
- **Serializable:** the reader and each writer hold an exclusive table lock
  for their transaction. Transactions execute one at a time. Neither anomaly
  was observed, and ten writers with 100 updates each took about 10 seconds
  due to the serialized 10 ms updates.

### Task 1b — Deadlock experiments

| Isolation | Writers | Updates per writer | Writer time (ms) | Reader executions | Result |
|---|---:|---:|---:|---:|---|
| Repeatable read | 1 | 1 | 29 | 1 | Completed |
| Repeatable read | 1 | 100 | — | 0 | Deadlock |
| Repeatable read | 10 | 1 | 37 | 1 | Completed |
| Repeatable read | 10 | 100 | — | 0 | Deadlock |
| Read committed | 1 | 100 | 1,049 | 1 | Completed |

With one update per writer, one writer is the smallest positive writer count
tested without a deadlock. Ten writers also completed at that workload. A
writer that only needs one row can finish without waiting for another lock.
With 100 updates, repeatable read deadlocked even with a single writer
because the reader also participates in locking.

A finer sweep (Yeabsira, 3 runs per setting, baseline repeatable read) shows where the limit is:

| Updates per writer | 1 writer | 2 writers | 10 writers |
|---:|---:|---:|---:|
| 1 | 0 of 3 deadlocked | 0 of 3 | 0 of 3 |
| 2 | 0 of 3 | 0 of 3 | 0 of 3 |
| 5 | 3 of 3 | 3 of 3 | 3 of 3 |
| 20 | 3 of 3 | 3 of 3 | 3 of 3 |

So the answer to 1b depends on the updates per writer, not on the number of writers: with 1–2
updates even 10 writers finish; with 5 or more updates even a single writer deadlocks with the
reader, because the reader holds its read locks until both scans are done.

In the one-writer repeatable-read run, the same waiting messages appeared
repeatedly:

```text
Reader ... Waiting for read lock of tuple 1387692 Deadlock?
Task 0 updating [2414930, 1387692, 55520, ... Waiting for write lock of tuple 55520 Deadlock?
```

The writer holds the exclusive lock on its second tuple, 1387692, and needs
55520 next. The reader scans upward and already holds a shared lock on 55520
while waiting at 1387692. This is a circular wait. In the ten-writer run, the
reader waited on tuple 50327 held by writer 6, which was waiting on tuple
34093, already locked by the reader. Both runs were stopped with a timeout.
The completed repeatable-read runs each reported zero dirty and non-repeatable
reads.

## Task 2 — Timestamp-based deadlock avoidance

Each logical transaction receives a unique, increasing timestamp. A retry
keeps that timestamp.

| Strategy | Higher priority | On a conflicting lock |
|---|---|---|
| `oldest_first` | Smaller timestamp | Older requester cancels the younger holder. Younger requester waits. |
| `youngest_first` | Larger timestamp | Younger requester cancels the older holder. Older requester waits. |

Writers acquire each exclusive lock immediately before its update. The reader
uses the original read-committed or repeatable-read rules. The priority rule
also covers conflicts between the reader and writers.

### Correctness and synchronization

The table's Java monitor protects lock ownership, abort requests and commit
state. Shared and exclusive locks use the existing row semaphores. The
monitor is released during a lock wait or simulated update. A read lock is
recorded when the semaphore grants it, so an interrupted acquisition cannot
leave a false entry in the lock tracker.

When a higher-priority requester encounters a lower-priority holder, it
marks the holder for cancellation and wakes waiting transactions. The victim
checks for cancellation on its next lock operation or before commitment.
An in-progress update can reach a safe rollback point. The requester waits
until rollback releases the conflicting lock.

The writer saves the full before image returned by `LockingTable.update()`
for each applied update. The victim restores those images in reverse order
while it still owns the locks, including the original value and
`MODIFIED_BY`. Then it releases all acquired write locks, including a lock
whose update may not have executed yet. The reader releases its currently
held shared locks and retries its scan pair. Its observations from an aborted
attempt are discarded. Commitment updates the commit flag before releasing
write locks, under the same monitor that processes cancellation.

Every ordinary wait between uncancelled transactions follows strictly
increasing priority. A circular sequence of strictly increasing priorities
is impossible. A cancelled holder wakes from any lock wait, performs
rollback, and releases its locks even if its requester is waiting for it.
This prevents a persistent circular wait under either priority rule.

An aborted transaction waits for the attempt that cancelled it to finish
before retrying, while holding no locks. The continuous reader also waits
for writers it cancelled to finish before admitting its next scan pair.
This gives those writers a chance to progress despite the reader's repeated
transactions.

### Performance comparison

All rows below use ten writers. Every timestamp run completed all ten
writers and observed zero dirty reads.

**Read committed, 100 updates per writer**

| Strategy | Writer time (ms) | Total time (ms) | Reader executions | Non-repeatable reads | Writer aborts | Reader aborts |
|---|---:|---:|---:|---:|---:|---:|
| Baseline | 2,052 | 2,416 | 1 | 14 | 0 | 0 |
| Oldest first | 3,511 | 4,033 | 3 | 0 | 10 | 0 |
| Youngest first | 2,774 | 3,370 | 2 | 8 | 9 | 0 |

The baseline completed fastest in this read-committed experiment.
Cancellation, rollback, retry and coordination add cost. The two
timestamp runs completed despite conflicting locks.

**Repeatable read, one update per writer**

| Strategy | Writer time (ms) | Total time (ms) | Reader executions | Writer aborts | Reader aborts |
|---|---:|---:|---:|---:|---:|
| Baseline | 37 | 231 | 1 | 0 | 0 |
| Oldest first | 45 | 404 | 1 | 0 | 0 |
| Youngest first | 72 | 556 | 1 | 0 | 0 |

All three runs completed with zero dirty reads and zero non-repeatable reads.
With this short workload the baseline required no deadlock prevention.

**Repeatable read, varying workload sizes (for Task 3 comparison)**

| Updates per writer | Strategy | Writer time (ms) | Total time (ms) | Reader executions | Writer aborts | Reader aborts |
|---:|---|---:|---:|---:|---:|---:|
| 50 | Oldest first | 1,815 | 2,148 | 3 | 10 | 0 |
| 50 | Youngest first | 1,062 | 1,436 | 1 | 0 | 1 |
| 100 | Oldest first | 2,800 | 3,105 | 3 | 10 | 0 |
| 100 | Youngest first | 2,112 | 2,541 | 1 | 0 | 2 |
| 200 | Oldest first | 4,465 | 4,799 | 2 | 1 | 1 |
| 200 | Youngest first | 4,230 | 4,698 | 1 | 0 | 2 |

All six runs completed with zero dirty reads and zero non-repeatable reads.
The baseline at 100 updates deadlocked. Youngest-first completed the writers
faster in these measured repeatable-read runs, whereas oldest-first completed
more reader executions. The results are influenced by transaction order and
contention, so the single-run timings are specific to this experiment.

For comparison with Sohana's total execution time, use the `total_ms` column.
The `writer_ms` column separately answers the writing-performance requirement
in Task 1. Repeat these experiments on the same machine and with the same
heap settings for the final cross-task benchmark:

```bash
for queries in 50 100 200; do
  ./hw4 oldest_first rr 10 "$queries"
  ./hw4 youngest_first rr 10 "$queries"
done
```

### Verification

`tests/TimestampLockingTableTest.java` forces two writers to hold conflicting
rows. It checks priority, cancellation of a waiting victim, rejection of
a cancelled commit, restoration of both before images and release of locks.
It also checks reader rollback after an interrupted lock acquisition.
A second test for each policy runs two writers with opposite update orders,
verifying that the victim retries with its original timestamp and both
writers commit all their updates. All four tests passed.

```bash
./hw4 test
```

The original benchmark logs are in `out/hw4-task12-results-final/`.

The original Task 3 entry point was also checked with its existing default
settings (ten writers, 100 updates and exponential backoff). It completed
10/10 writers and 34 reader executions in approximately 11,977 ms, with no
reported anomalies. This smoke test confirms that Tasks 1 and 2 can be run
independently alongside Task 3.

### Requirements verification

The validation suite covered 22 configurations (eight baseline and
fourteen timestamp-policy runs). Twenty completed. The two baseline
repeatable-read experiments with 100 updates per writer timed out.
Their repeated lock-wait messages showed a circular wait between a writer
and the reader.

| Assignment requirement | Validation result |
|---|---|
| Task 1: four isolation levels | All four exercised. Expected anomalies observed under read uncommitted and read committed. |
| Task 1: reader executions and writer time | Recorded for every completed configuration. |
| Task 1: explain isolation | Locking rules documented above and checked against the observed anomalies. |
| Task 1: vary writers and queries | One writer with one update completed. Even one writer with 100 updates deadlocked under baseline repeatable read. Ten writers with one update each also completed. |
| Task 2: both timestamp priorities | Both passed the forced circular-wait tests and all seven benchmark configurations per policy. |
| Task 2: rollback and synchronization | Both restored all tested before images, released their locks, rejected cancelled commits and successfully retried with their original timestamps. |
| Task 2: compare performance | Completed-run timings and reader executions recorded for both policies and the baseline. |

Selected results from the fresh validation run:

| Strategy | Isolation | Writers | Updates | Writer time (ms) | Reader executions | Dirty reads | Non-repeatable reads |
|---|---|---:|---:|---:|---:|---:|---:|
| Baseline | RU | 10 | 100 | 2,027 | 42 | 20,903 | 459 |
| Baseline | RC | 10 | 100 | 2,048 | 1 | 0 | 14 |
| Baseline | RR | 10 | 100 | timeout | 0 | — | — |
| Baseline | Serializable | 10 | 100 | 10,326 | 3 | 0 | 0 |
| Oldest first | RC | 10 | 100 | 2,863 | 2 | 0 | 8 |
| Youngest first | RC | 10 | 100 | 3,567 | 2 | 0 | 62 |
| Oldest first | RR | 10 | 100 | 2,834 | 3 | 0 | 0 |
| Youngest first | RR | 10 | 100 | 2,110 | 1 | 0 | 0 |
| Oldest first | RR | 20 | 200 | 4,915 | 3 | 0 | 0 |
| Youngest first | RR | 20 | 200 | 4,208 | 1 | 0 | 0 |

Both policies also completed the one-writer repeatable-read workload that
deadlocked in the baseline. Every timestamp run reported zero dirty reads,
and every repeatable-read timestamp run reported zero non-repeatable reads.
The validation timings vary from the initial measurements due to scheduling
and contention. The full results and individual logs are in
`out/hw4-task12-acceptance/` on the test machine.

After checking interrupted read-lock acquisition, the four correctness
tests passed again. Both timestamp strategies also completed ten writers
with 100 updates each under read committed and repeatable read. All four
runs reported zero dirty reads, and both repeatable-read runs reported zero
non-repeatable reads. Logs are in `out/hw4-locking-review/`.

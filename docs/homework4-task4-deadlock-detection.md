# Homework 4 – Task 4: Deadlock detection and resolution

Author of this part: Yeabsira Dereje Alemayhu

Task 4 adds deadlock **detection** to the repeatable-read (strict 2PL) setup of the starter code.
Tasks 2 and 3 *avoid* deadlocks. Here deadlocks are allowed to happen. We find them in a waiting
graph, pick a victim, roll it back and restart it. Every point of the sheet is answered below
(sections 1 to 5). After that come the tests, the measurements and the commands to run everything.

| File | What it contains |
|---|---|
| `WaitForGraph.java` | The waiting graph and the two cycle searches |
| `DeadlockDetectionTable.java` | Lock manager with detection, victim choice, abort/rollback, restart, final check, `main` |
| `tests/DeadlockDetectionTest.java` | 16 tests: graph, victim policies, forced deadlocks, stress runs |
| `LockingTable.java` | Two small helper methods added (`tryAcquireRowLock`, `isRowUnlocked`); nothing else changed |
| `AtomicLockingBenchmark.java` | Command-line runner for Task 3, so Tasks 2, 3 and 4 can be measured the same way |
| `hw4-task4`, `scripts/run_hw4_task4.sh` | Launcher (`test`, single runs, Task 3 runs) |
| `scripts/benchmark_hw4.sh`, `scripts/summarize_hw4.py` | Repeated benchmark of Tasks 2, 3 and 4, median tables |

Nothing in the starter classes `Reader`, `Writer` or `Transaction` was changed. Task 4 uses
subclasses (`DetectingWriter`, `DetectingReader`) and overrides the lock methods of `LockingTable`.

---

## Why the baseline deadlocks

With repeatable read, the reader keeps a read lock on every tuple it has scanned until the second
scan is done. A writer locks its tuples one after the other and keeps them until commit. Example:

* writer T6 holds tuple 4,000,000 and waits for tuple 100;
* the reader has already scanned tuple 100 (holds it) and now waits for tuple 4,000,000.

Neither can continue. We measured this on the unchanged starter code (3 runs per setting):
with 1, 2 or 10 writers and 1–2 updates each, 0 of 3 runs deadlocked; with 5 or 20 updates
each, 3 of 3 runs deadlocked. Even **one** writer deadlocks with the reader once it updates five or
more random tuples. Writers can also deadlock with each other when they share tuples, which we
force with a small "hot set" of tuples (see the tests and the contention benchmark).

---

## 1. The waiting graph

### (a) Nodes: what they are and how long they live

* One node per **transaction slot**: writers `T0 … T(n-1)` and the reader `R` (node number `n`).
* A node lives for the whole run. A writer slot is used by its transaction and by all of its retries,
  so a restarted transaction is still the same node (and keeps its timestamp, see section 4).
  The reader slot is reused by each new reader transaction (one transaction = two full scans).
* A node only has outgoing edges while its transaction is in state `WAITING`.

### (b) Edges: meaning, when added, when removed

* **Direction:** `A → B` means "A waits for B": A wants a tuple that B holds in a conflicting mode.
  * A read request waits only for the writer that owns the tuple.
  * A write request waits for the owning writer **and** for the reader, if the reader holds the tuple.
* **Not stored, but derived.** The graph is built fresh from the lock table each time it is checked
  (`DeadlockDetectionTable.snapshot()`). The lock table keeps:
  * the write owner of each tuple (`AtomicIntegerArray writeOwner`),
  * the reader's held tuples (`AtomicBitSet readerHolds`, 5 million bits),
  * for each waiting transaction, the tuple it waits for and the requested mode.
* So an edge **appears** when a transaction starts waiting for a tuple that someone holds, and
  **disappears** by itself when the lock is granted, released at commit, or released by a rollback.
  There is no separate "remove edge" step that could be forgotten, and the graph can never be out
  of date with respect to the locks.
* Cost of a snapshot: `O(number of transactions)`, because each transaction waits for at most one tuple.
  It does not depend on the 5 million tuples.

**Why edges to the current holders are enough.** The row semaphores are fair (FIFO), so a
transaction may also wait behind another *waiting* transaction in the queue. We leave those queue
edges out on purpose. Anyone queued ahead of me on a tuple waits for the same holders that I conflict
with: writers conflict with every holder; the reader only queues on tuples it does not hold, so their
holder is a writer, which conflicts with the read. A cycle that uses a queue edge `me → X` therefore
also exists with the edge `me → holder`. Two facts in this code make this true:
no transaction ever asks again for a lock it already holds (writer ids are distinct, and the second
scan of the reader does not re-lock), and the reader is the only one taking shared locks.

### (c) Who checks for cycles, and when

Three strategies, chosen on the command line, all using the same graph:

| Mode | Who checks | When |
|---|---|---|
| `eager` (default) | the transaction that has to wait | right when it starts to wait, then again every 100 ms while it still waits (safety net) |
| `timeout:MS` | the waiting transaction | only after it has waited `MS` ms, then every `MS` ms (the PostgreSQL `deadlock_timeout` idea) |
| `periodic:MS` | one background detector thread | every `MS` ms, over the whole graph |

* A new cycle can only appear when some transaction starts to wait, and the **last** transaction
  to join the cycle closes it. That is why `eager` mode finds every deadlock right away.
  The 100 ms re-check covers the short moment when a lock is being handed over and the owner is
  not yet visible.
* `eager` and `timeout` search only for a cycle **through the waiting transaction**: an iterative
  DFS from that node (`WaitForGraph.findCycleThrough`). `periodic` searches the whole graph with a
  three-colour DFS (`findAnyCycle`) and repeats until no cycle is left. Both are
  `O(nodes + edges)` and iterative, so there is no recursion depth problem.
* All checks are serialised by one `detectorLock`. Two members of the same cycle can therefore never
  pick two victims for one deadlock. The lock is only held for the short graph search; nobody
  sleeps or waits for a row lock while holding it.

Trade-off: `eager` resolves deadlocks within fractions of a millisecond but runs a check on every
wait. `timeout` and `periodic` run fewer checks, but a deadlocked transaction sits idle for up to
one interval. The measurements below show how big this difference is here.

---

## 2. Choosing the victim

`chooseVictim(cycle, requester)` is one small method, and the policy is a parameter:

| Policy | Victim |
|---|---|
| `youngest` | the transaction with the newest timestamp (it has usually done the least work) |
| `fewest_locks` | the one holding the fewest locks: cheapest rollback, fewest tuples to restore; ties go to the youngest |
| `requester` | the transaction that just found the cycle, as in many real systems: no extra thread has to be woken |

For every policy one rule comes first: **the oldest transaction in the cycle is never the victim**
(section 4). The reader can be chosen like any writer. This matters for `fewest_locks`: the reader
may hold millions of read locks late in a scan, but only a few at the start of a scan. Early in a
scan it is the cheapest victim, so `fewest_locks` does abort it (16 reader aborts in the hot-set
runs, where all contended tuples are at the start of the table).

---

## 3. Abort and rollback

Problem: the victim is usually a *different* thread from the one that found the cycle, and it is
blocked inside a semaphore wait. Both sides use one atomic state per transaction:
`RUNNING`, `WAITING`, `ABORTING`.

1. **Mark.** The detector switches the victim `WAITING → ABORTING` with a compare-and-set.
   If the CAS fails, the victim was granted its lock in the meantime. The detector then rebuilds the
   graph and looks again. That cycle no longer exists.
2. **Wake up.** The detector interrupts the victim's thread. The victim's semaphore wait ends with
   `InterruptedException`, it sees `ABORTING` and throws `DeadlockVictim`.
3. **Grant/abort race.** When a waiter gets its lock it does its own CAS `WAITING → RUNNING`.
   Exactly one of the two CAS operations succeeds, so a transaction is either granted or aborted,
   never both. If the abort won but the lock arrived at the same time, the victim records the lock as
   held, so the rollback releases it.
4. **Victims are only aborted while waiting**, never in the middle of `update()`. No interrupt can hit
   a half-done write.
5. **Rollback** (`rollbackWriter`): restore the before-images in reverse order **while still holding
   the write locks**, then release the locks. No other transaction can see a value of the aborted
   attempt (no dirty read). The reader's rollback releases its read locks and discards the
   observations of the aborted attempt.
6. **Tell the graph.** Nothing to do: releasing the locks and setting the state back to `RUNNING`
   removes all edges of the victim, because the graph is derived from the lock table.
7. **Restart.** The interrupt flag is cleared. Then follows a short random pause (1–2 ms after the
   first abort, up to 32 ms after repeated aborts), so the two transactions do not run straight back
   into the same order. Then the transaction starts again from its first update, with the same
   tuples and the same timestamp.

---

## 4. No starvation

* Each logical transaction gets a timestamp from a global counter when it starts for the first time.
  **A retry keeps the timestamp.** The reader gets a new timestamp for each new reader transaction
  and keeps it across retries of that transaction.
* **The oldest transaction in a cycle is never aborted.**

Why this is enough: take the oldest unfinished transaction `O`. It is the oldest in every cycle it
is part of, so it is never chosen. `O` only waits for lock holders. Every holder is either running,
and will commit and release, or waiting in a cycle that is broken without touching `O`. So `O`
commits after a finite number of steps. Then the next transaction is the oldest, and the same
argument holds. By induction every transaction commits. An aborted transaction gets older with each
attempt compared to new arrivals, and that is what eventually protects it.

We also measure how often a single transaction was aborted (`max_aborts_one_txn`). It stays small
even in the hot-set stress run (see below).

---

## 5. What we built first, and how we tested it

Build order (each step was tested before the next one started):

1. `WaitForGraph` on its own, with unit tests: no cycle, 2-cycle, 3-cycle, a cycle that does not go
   through the start node, self-loops and duplicate edges ignored.
2. Victim policies as a pure function on hand-made cycles: the oldest is never chosen; youngest,
   fewest locks and requester pick what they should.
3. The lock manager without detection: lock bookkeeping must be exact (after every run all
   semaphores are full, there are no write owners and no reader bits).
4. **Forced deadlocks**, so the tests never depend on luck:
   * 2 writers with tuples {10, 20} and {20, 10}, a barrier after each first lock, in all three modes;
   * 3 writers in a ring (10→20→30→10) with every policy, plus the periodic detector; the test
     asserts that a cycle of length 3 was found;
   * reader–writer: one writer updates tuple 4,000,000 first and then tuple 100, so it meets the
     reader in opposite order. The test asserts at least one deadlock and no anomaly.
   * In the forced writer tests every update also checks that it never overwrites a value of a
     writer that has not committed (that would mean a rollback did not restore the old value).
5. Stress runs: 10 writers × 40 updates on only 150 tuples: each of the three policies with `eager`,
   `youngest` with `timeout` and with `periodic`, and `fewest_locks` with the reader running.
   Each run must produce deadlocks and still pass the final check.

Every run, including the benchmark runs, ends with an **independent check** (`verify`):

* all writers committed;
* no lock is left (all semaphores full, no owners, no reader bits);
* every tuple that was written holds the value of the writer that **committed last** on it. The
  commit order is a sequence number taken before the locks are released, so for each tuple it
  matches the order of the writes. If a rollback restored a wrong before-image, or an aborted write
  stayed in the table, this check fails;
* the reader found 0 dirty reads and 0 non-repeatable reads.

A benchmark run that fails the check exits with code 2, and the benchmark script marks it as FAILED.

All 16 tests passed in 3 consecutive runs (about 50 s per run).

---

## Measurements

Machine: 8 CPU cores, OpenJDK 25. Each row is the **median of 5 runs**, with min–max in brackets
where the runs differed. Generated by `./scripts/benchmark_hw4.sh`; all numbers are in
`results/hw4/summary.md`. All 135 runs finished; every Task 4 run passed the final check, and no run
of any task had a dirty or non-repeatable read.

### Tasks 2, 3 and 4 on the same workload (repeatable read, 10 writers, reader running)

Total time in ms (writers done and the reader's two scans finished):

| Updates per writer | Task 2 oldest_first | Task 2 youngest_first | Task 3 (exp. backoff) | Task 4 youngest | Task 4 fewest_locks | Task 4 requester |
|---:|---:|---:|---:|---:|---:|---:|
| 50 | 2,304 | 2,859 | 1,831 | **1,623** | 1,712 | 1,644 |
| 100 | 3,399 | **2,804** | 2,823 | 4,260 | 4,232 | 4,243 |
| 200 | 5,518 | **4,798** | 5,520 (up to 16,477) | 6,076 | 5,887 | 5,753 |

Task 4 deadlocks per run (median): 1 at 50 updates, 8 at 100, 7–28 at 200.

What this shows:

* With **few updates**, deadlocks are rare and Task 4 is the fastest. Detection costs nothing until a
  transaction actually has to wait, while avoidance (Task 2) and pre-locking (Task 3) pay their cost
  in every run.
* With **more updates**, every writer sooner or later meets the reader in the opposite order. Then
  Task 4 is 1.2–1.5× slower than Task 2 youngest_first. Detection only reacts **after** the cycle has
  formed: both transactions have already waited, and the victim throws away its work and starts again.
  Wound-wait in Task 2 decides at the first conflict, before a cycle can form.
* The **victim policy** hardly matters here: the three policies are within each other's min–max
  range. Almost all cycles are 2-cycles between one writer and the reader, and there the policies
  usually pick the same victim.
* Task 3 has the largest spread (up to 16.5 s at 200 updates): its backoff timing varies from run
  to run. Task 4 runs are steadier.

### Who checks and when (Task 4, youngest, 10 writers × 100 updates)

| Mode | Total ms | Avg. / max. time from cycle to resolution | Detector runs | Total time in detector |
|---|---:|---:|---:|---:|
| eager | 4,241 | **0.16 / 0.21 ms** | 91 | 23 ms |
| timeout:10 | 3,884 | 4.5 / 9.6 ms | 672 | 34 ms |
| timeout:100 | 2,973 (2,901–5,396) | 42 / 60 ms | 53 | 24 ms |
| timeout:1000 | 6,685 (up to 18,569) | 555 / 976 ms | 12 | 13 ms |
| periodic:10 | 4,297 | 4.6 / 9.9 ms | 420 | 40 ms |
| periodic:100 | 4,236 | 66 / 97 ms | 42 | 20 ms |

* Eager finds every deadlock within a fraction of a millisecond. The other modes need up to one
  interval, as expected.
* The detector itself is cheap in every mode: at most 40 ms per run, under 1% of the run time.
  So the choice between the modes is about **reaction time**, not CPU cost.
* A short timeout (10 ms) runs the most checks (672). Every waiting transaction checks again every
  10 ms, even when it waits for a normal lock release.
* A long timeout (1 s) is clearly bad here: deadlocked transactions sit idle for up to a second.
  The median is 6.7 s and the worst run took 18.6 s.
* timeout:100 had the lowest median, but its spread is large (2.9–5.4 s). Delaying the check changes
  the order in which transactions run, and in some runs fewer deadlocks happened (3 instead of 8).
  With 5 runs we do not see this as proof that it is better.

### Heavy contention (10 writers × 40 updates on only 150 tuples, reader running)

| Policy | Total ms | Deadlocks | Longest cycle | Writer / reader aborts | Max. aborts of one transaction |
|---|---:|---:|---:|---:|---:|
| youngest | 6,318 | 95 | 5 | 79 / 16 | 17 |
| fewest_locks | 6,210 | 96 | 5 | 80 / 16 | 17 |
| requester | 6,419 | 99 | 5 | 82 / 18 | 18 |

* Cycles of up to 5 transactions really happen. The detector finds them as one cycle.
* About 95 deadlocks per run, and every transaction still commits: no starvation. One transaction
  can be aborted up to 17–18 times under this load. Starvation-free means "finishes in the end",
  not "is rarely aborted".
* The policies are again within each other's range. The extra aborts of `requester` fit its rule:
  the transaction that finds the cycle is aborted, even when a younger one is in the cycle.

Note: during one of the 5 repetitions the test suite was running on the same machine. This widens
some min–max ranges, which is why we report medians.

---

## How to run

Java 17 or newer. Run from the repository root.

```bash
# All Task 4 tests (about 1 minute)
./hw4-task4 test

# One run: <youngest|fewest_locks|requester> <eager|timeout:MS|periodic:MS> <rc|rr> [writers] [updates] [hot_set]
./hw4-task4 youngest eager rr 10 100
./hw4-task4 fewest_locks periodic:10 rr 10 40 150      # writer-writer deadlocks on 150 tuples
HW4_DOT=1 ./hw4-task4 youngest eager rr 10 40 150      # also print each cycle as a Graphviz graph

# Task 3 from the command line: <0|1|2> [writers] [updates]
./hw4-task4 task3 2 10 100

# Full comparison of Tasks 2, 3, 4 (5 repetitions, about 15 minutes)
./scripts/benchmark_hw4.sh
```

Each run prints the first 10 deadlocks, for example

```
[DEADLOCK 1] T6(t7) -> R(t1) -> T6 | victim T6 | policy YOUNGEST | found by T6 | resolved 0.12 ms after the cycle closed
```

and ends with one `[RESULT]` line containing all numbers and `verified=OK`.

Homework 4: Concurrency Control, System Setting & Atomic Lock-Acquisition (Task 3)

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
package adb_homework_4;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import adb_homework_4.DeadlockDetectionTable.DetectionMode;
import adb_homework_4.DeadlockDetectionTable.TxnControl;
import adb_homework_4.DeadlockDetectionTable.VictimPolicy;

/**
 * Homework 4, Task 4 tests, in the order the code was built (sheet point 5):
 * 1. the graph and its cycle search alone,
 * 2. the victim decision alone,
 * 3. forced 2- and 3-transaction deadlocks with fixed tuple ids,
 * 4. the reader-writer deadlock from Task 1,
 * 5. a stress test with heavy contention, for every policy and detection mode.
 * Every run also checks: all writers committed, no lock left, every tuple holds the last committed
 * write, and no writer ever overwrote an uncommitted value (which would mean a broken rollback).
 */
public class DeadlockDetectionTest {
	private static int passed;

	public static void main(final String[] args) throws Exception {
		graphTests();
		victimPolicyTests();
		for (final DetectionMode mode : DetectionMode.values()) {
			twoWriterDeadlock(mode);
		}
		for (final VictimPolicy policy : VictimPolicy.values()) {
			threeWriterDeadlock(policy, DetectionMode.EAGER);
		}
		threeWriterDeadlock(VictimPolicy.YOUNGEST, DetectionMode.PERIODIC);
		readerWriterDeadlock();
		for (final VictimPolicy policy : VictimPolicy.values()) {
			stress(policy, DetectionMode.EAGER, false);
		}
		stress(VictimPolicy.YOUNGEST, DetectionMode.TIMEOUT, false);
		stress(VictimPolicy.YOUNGEST, DetectionMode.PERIODIC, false);
		stress(VictimPolicy.FEWEST_LOCKS, DetectionMode.EAGER, true);
		System.out.println("All " + passed + " Task 4 tests passed.");
	}

	// ------------------------------------------------------------------ 1. graph

	private static void graphTests() {
		WaitForGraph g = new WaitForGraph(4);
		g.addEdge(0, 1);
		g.addEdge(1, 2);
		check(g.findCycleThrough(0) == null && g.findAnyCycle() == null, "a chain is not a cycle");
		g.addEdge(2, 0);
		check(List.of(0, 1, 2).equals(g.findCycleThrough(0)), "3-cycle through 0");
		check(g.findAnyCycle().size() == 3, "3-cycle found by the full search");

		g = new WaitForGraph(4);
		g.addEdge(0, 1);
		g.addEdge(1, 2);
		g.addEdge(2, 1);
		check(g.findCycleThrough(0) == null, "0 only leads into a cycle; it is not on it");
		check(g.findAnyCycle().size() == 2, "the full search still finds the 1-2 cycle");

		g = new WaitForGraph(3);
		g.addEdge(0, 0);
		g.addEdge(0, 1);
		g.addEdge(0, 1);
		check(g.edges() == 1, "self-loops and duplicate edges are ignored");
		ok("waiting graph: chains, 2- and 3-cycles, cycle not through the start node, duplicates");
	}

	// ------------------------------------------------------------------ 2. decision component

	private static void victimPolicyTests() {
		LockingTable.numTasks = 3;
		LockingTable.numQueriesPerTask = 1;
		for (final VictimPolicy policy : VictimPolicy.values()) {
			final DeadlockDetectionTable t = new DeadlockDetectionTable(LockingTable.REPEATABLE_READ, policy,
					DetectionMode.EAGER, 0, 0);
			// T0 oldest with 1 lock, T1 middle with 5 locks, T2 youngest with 9 locks
			final long[] ts = { 1, 2, 3 };
			final int[] locks = { 1, 5, 9 };
			for (int i = 0; i < 3; i++) {
				t.txns[i].timestamp = ts[i];
				t.txns[i].locksHeld = locks[i];
			}
			final List<Integer> cycle = List.of(0, 1, 2);
			final TxnControl requester = t.txns[0];
			final TxnControl victim = t.chooseVictim(cycle, requester);
			check(victim != t.txns[0], policy + ": the oldest transaction must never be the victim");
			switch (policy) {
				case YOUNGEST -> check(victim == t.txns[2], "YOUNGEST picks T2");
				case FEWEST_LOCKS -> check(victim == t.txns[1], "FEWEST_LOCKS picks T1 (T0 has fewer but is oldest)");
				case REQUESTER -> check(victim == t.txns[2], "REQUESTER falls back to YOUNGEST if the requester is oldest");
			}
			check(t.chooseVictim(cycle, t.txns[1]) == (policy == VictimPolicy.REQUESTER ? t.txns[1] : victim),
					policy + ": requester T1");
		}
		ok("victim choice: each policy, and the oldest is never chosen");
	}

	// ------------------------------------------------------------------ 3. forced deadlocks

	/**
	 * A table whose writers use fixed tuples. Each writer's first update waits until every writer has
	 * done its first update, so all of them hold one lock and then request the next one: a cycle.
	 * Retries skip the barrier. Every update checks that it never overwrites an uncommitted value.
	 */
	static class ForcedTable extends DeadlockDetectionTable {
		final int[][] ids;
		final CountDownLatch firstUpdates;
		final AtomicInteger dirtyWrites = new AtomicInteger();

		ForcedTable(final int[][] ids, final VictimPolicy policy, final DetectionMode mode) {
			super(LockingTable.REPEATABLE_READ, policy, mode, 5, 0);
			this.ids = ids;
			this.firstUpdates = new CountDownLatch(ids.length);
			this.runReader = false;
			this.deadlockLogLimit = 3;
		}

		@Override
		void configureWriters() {
			for (int w = 0; w < ids.length; w++) {
				System.arraycopy(ids[w], 0, myWriter[w].ids_to_update, 0, ids[w].length);
			}
		}

		@Override
		public double[] update(final int tid, final int task, final double value) {
			final double[] before = super.update(tid, task, value);
			final int previous = (int) before[MODIFIED_BY];
			if (previous != NOT_MODIFIED && previous != task && !myWriter[previous].comitted.get()) {
				dirtyWrites.incrementAndGet(); // would mean a rollback did not restore the before image
			}
			if (txns[task].abortsThisTxn == 0 && firstUpdates.getCount() > 0 && tid == ids[task][0]) {
				firstUpdates.countDown();
				try {
					firstUpdates.await(5, TimeUnit.SECONDS);
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
				}
			}
			return before;
		}
	}

	private static void twoWriterDeadlock(final DetectionMode mode) {
		LockingTable.numTasks = 2;
		LockingTable.numQueriesPerTask = 2;
		final ForcedTable t = new ForcedTable(new int[][] { { 10, 20 }, { 20, 10 } }, VictimPolicy.YOUNGEST, mode);
		t.run();
		checkRun(t, "2-writer deadlock, " + mode);
		check(t.deadlocks.get() >= 1 && t.writerAborts.get() >= 1, "the deadlock was detected and a victim aborted");
		ok("forced 2-writer deadlock detected and resolved (" + mode + ")");
	}

	private static void threeWriterDeadlock(final VictimPolicy policy, final DetectionMode mode) {
		LockingTable.numTasks = 3;
		LockingTable.numQueriesPerTask = 2;
		final ForcedTable t = new ForcedTable(new int[][] { { 10, 20 }, { 20, 30 }, { 30, 10 } }, policy, mode);
		t.run();
		checkRun(t, "3-writer deadlock, " + policy + "/" + mode);
		check(t.longestCycle.get() == 3, "the 3-transaction cycle was found as one cycle");
		ok("forced 3-writer cycle T0 -> T1 -> T2 -> T0 resolved (" + policy + ", " + mode + ")");
	}

	// ------------------------------------------------------------------ 4. reader-writer deadlock

	/**
	 * The Task 1 deadlock, forced: the writer locks tuple 4,000,000 first, then asks for tuple 100,
	 * which the reader's first scan has already read-locked. When the scan reaches 4,000,000 the
	 * reader waits for the writer: R -> T0 -> R.
	 */
	private static void readerWriterDeadlock() {
		LockingTable.numTasks = 1;
		LockingTable.numQueriesPerTask = 2;
		final DeadlockDetectionTable t = new DeadlockDetectionTable(LockingTable.REPEATABLE_READ,
				VictimPolicy.YOUNGEST, DetectionMode.EAGER, 0, 0) {
			@Override
			void configureWriters() {
				myWriter[0].ids_to_update[0] = 4_000_000;
				myWriter[0].ids_to_update[1] = 100;
			}
		};
		t.deadlockLogLimit = 3;
		t.run();
		checkRun(t, "reader-writer deadlock");
		check(t.deadlocks.get() >= 1, "the reader-writer deadlock was detected");
		check(t.result.readerExecutions() >= 1, "the reader finished at least one transaction");
		check(t.result.dirtyReads() == 0 && t.result.nonRepeatableReads() == 0,
				"repeatable read: no dirty and no non-repeatable reads");
		ok("forced reader-writer deadlock R -> T0 -> R resolved (" + t.deadlocks.get() + " deadlock(s))");
	}

	// ------------------------------------------------------------------ 5. stress

	/** 10 writers x 40 updates on only 150 tuples: deadlocks all the time. */
	private static void stress(final VictimPolicy policy, final DetectionMode mode, final boolean withReader) {
		LockingTable.numTasks = 10;
		LockingTable.numQueriesPerTask = 40;
		final DeadlockDetectionTable t = new DeadlockDetectionTable(LockingTable.REPEATABLE_READ, policy, mode,
				mode == DetectionMode.EAGER ? 0 : 5, 150);
		t.runReader = withReader;
		t.deadlockLogLimit = 0;
		t.run();
		checkRun(t, "stress " + policy + "/" + mode);
		check(t.deadlocks.get() > 0, "the stress workload produced deadlocks");
		if (withReader) {
			check(t.result.dirtyReads() == 0 && t.result.nonRepeatableReads() == 0, "reader saw no anomalies");
		}
		ok(String.format("stress %s/%s%s: %d deadlocks, max %d aborts for one transaction",
				policy, mode, withReader ? " with reader" : "", t.deadlocks.get(), t.maxAbortsOneTxn.get()));
	}

	// ------------------------------------------------------------------ helpers

	private static void checkRun(final DeadlockDetectionTable t, final String what) {
		check("OK".equals(t.result.verified()), what + ": final check " + t.result.verified());
		check(t.tasksFinished.get() == LockingTable.numTasks, what + ": every writer finished");
		if (t instanceof ForcedTable f) {
			check(f.dirtyWrites.get() == 0, what + ": a writer overwrote an uncommitted value");
		}
	}

	private static void ok(final String message) {
		passed++;
		System.out.println("PASS " + message);
	}

	private static void check(final boolean condition, final String message) {
		if (!condition) {
			throw new AssertionError(message);
		}
	}
}

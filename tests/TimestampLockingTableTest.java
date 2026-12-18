package adb_homework_4;

import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;

import adb_homework_4.TimestampLockingTable.Aborted;
import adb_homework_4.TimestampLockingTable.Attempt;
import adb_homework_4.TimestampLockingTable.Strategy;
import adb_homework_4.TimestampLockingTable.TaskReader;
import adb_homework_4.TimestampLockingTable.TaskWriter;

public class TimestampLockingTableTest {
	public static void main(String[] args) throws Exception {
		LockingTable.numTasks = 2;
		LockingTable.numQueriesPerTask = 2;
		testPolicy(Strategy.OLDEST_FIRST);
		testPolicy(Strategy.YOUNGEST_FIRST);
		testWriterExecution(Strategy.OLDEST_FIRST);
		testWriterExecution(Strategy.YOUNGEST_FIRST);
		System.out.println("Both timestamp policies passed rollback and lock-release tests.");
	}

	private static void testPolicy(Strategy strategy) throws Exception {
		TimestampLockingTable table = new TimestampLockingTable(LockingTable.REPEATABLE_READ, strategy);
		TaskWriter older = new TaskWriter(0, table);
		TaskWriter younger = new TaskWriter(1, table);
		table.begin(older, table.timestamp());
		table.begin(younger, table.timestamp());
		TaskWriter winner = strategy == Strategy.OLDEST_FIRST ? older : younger;
		TaskWriter victim = winner == older ? younger : older;

		table.getWriteLock(10, winner);
		winner.beforeImages.add(table.update(10, winner.task, 10));
		double[] original = table.getTuple(20).clone();
		double[] secondOriginal = table.getTuple(22).clone();
		table.getWriteLock(20, victim);
		victim.beforeImages.add(table.update(20, victim.task, 20));
		table.getWriteLock(22, victim);
		victim.beforeImages.add(table.update(22, victim.task, 22));
		// Also hold a lock whose tuple has not been updated.
		table.getWriteLock(21, victim);

		ExecutorService executor = Executors.newSingleThreadExecutor();
		FutureTask<Void> blocked = new FutureTask<>(() -> {
			table.getWriteLock(10, victim);
			return null;
		});
		Thread waitingVictim = new Thread(blocked);
		try {
			waitingVictim.start();
			awaitWaiting(waitingVictim);
			synchronized (table) {
				check(winner.attempt.woundedBy == null, "Lower-priority requester wounded the holder");
			}
			Future<?> requested = executor.submit(() -> table.getWriteLock(20, winner));
			awaitWound(table, victim.attempt, winner.attempt);
			try {
				blocked.get(5, TimeUnit.SECONDS);
				throw new AssertionError("Wounded waiter continued");
			} catch (ExecutionException e) {
				check(e.getCause() instanceof Aborted, "Waiting victim did not abort");
			}
			try {
				table.finish(victim.attempt, true);
				throw new AssertionError("Wounded transaction committed");
			} catch (Aborted expected) {
				check(!victim.comitted.get(), "Wounded transaction marked committed");
			}
			check(!requested.isDone(), "Lock granted before victim rollback");
			victim.rollback();
			requested.get(5, TimeUnit.SECONDS);
			check(Arrays.equals(original, table.getTuple(20)), "Before image was not restored");
			check(Arrays.equals(secondOriginal, table.getTuple(22)), "Second before image was not restored");
			check(victim.beforeImages.isEmpty() && victim.myWriteLocks.isEmpty(), "Rollback retained state");
			table.finish(winner.attempt, true);
			check(winner.comitted.get(), "Winner failed to commit");

			// Retry using the original timestamp.
			table.begin(victim, victim.attempt.timestamp);
			table.getWriteLock(10, victim);
			table.getWriteLock(20, victim);
			table.getWriteLock(21, victim);
			table.getWriteLock(22, victim);
			table.finish(victim.attempt, true);
			check(victim.comitted.get(), "Victim could not retry");

			testReaderRollback(table, strategy, executor);
			testInterruptedRead(table);
		} finally {
			waitingVictim.interrupt();
			executor.shutdownNow();
		}
		System.out.println(strategy + " passed.");
	}

	private static void testWriterExecution(Strategy strategy) throws Exception {
		ConflictingTable table = new ConflictingTable(strategy);
		TaskWriter older = new TaskWriter(0, table);
		TaskWriter younger = new TaskWriter(1, table);
		older.ids_to_update[0] = 10;
		older.ids_to_update[1] = 20;
		younger.ids_to_update[0] = 20;
		younger.ids_to_update[1] = 10;
		table.myWriter[0] = older;
		table.myWriter[1] = younger;

		ExecutorService executor = Executors.newFixedThreadPool(2);
		try {
			Future<?> first = executor.submit(older);
			check(table.olderUpdated.await(5, TimeUnit.SECONDS), "Older writer did not reach its first update");
			Future<?> second = executor.submit(younger);
			first.get(10, TimeUnit.SECONDS);
			second.get(10, TimeUnit.SECONDS);
			int victim = 1 - table.winner;
			check(table.tasksFinished.get() == 2 && older.comitted.get() && younger.comitted.get(),
					"Both writers must commit");
			check(table.updates.get(table.winner) == 2 && table.updates.get(victim) == 3,
					"Expected one aborted attempt followed by a complete retry");
			check(table.restoredBeforeWinnerUpdate, "Winner observed the victim's uncommitted update");
			check(table.getTuple(10)[LockingTable.MODIFIED_BY] == victim
					&& table.getTuple(20)[LockingTable.MODIFIED_BY] == victim,
					"Retried writer did not apply both updates");
		} finally {
			executor.shutdownNow();
		}
		System.out.println(strategy + " writer retry passed.");
	}

	private static final class ConflictingTable extends TimestampLockingTable {
		final int winner;
		final double[] originalVictimRow;
		final CountDownLatch olderUpdated = new CountDownLatch(1);
		final CountDownLatch bothUpdated = new CountDownLatch(2);
		final AtomicIntegerArray updates = new AtomicIntegerArray(2);
		final long[] timestamps = new long[2];
		boolean restoredBeforeWinnerUpdate;

		ConflictingTable(Strategy strategy) {
			super(LockingTable.REPEATABLE_READ, strategy);
			winner = strategy == Strategy.OLDEST_FIRST ? 0 : 1;
			originalVictimRow = getTuple(winner == 0 ? 20 : 10).clone();
		}

		@Override
		public double[] update(int tid, int task, double newValue) {
			double[] before = super.update(tid, task, newValue);
			int count = updates.incrementAndGet(task);
			long timestamp = ((TaskWriter) myWriter[task]).attempt.timestamp;
			if (count == 1) {
				timestamps[task] = timestamp;
				if (task == 0) {
					olderUpdated.countDown();
				}
				bothUpdated.countDown();
				try {
					check(bothUpdated.await(5, TimeUnit.SECONDS), "Both first updates must hold their locks");
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					throw new AssertionError(e);
				}
			} else {
				check(timestamp == timestamps[task], "Retry changed the transaction timestamp");
			}
			if (task == winner && count == 2) {
				restoredBeforeWinnerUpdate = Arrays.equals(originalVictimRow, before);
			}
			return before;
		}
	}

	private static void testReaderRollback(TimestampLockingTable table, Strategy strategy,
			ExecutorService executor) throws Exception {
		TaskReader reader = new TaskReader(table);
		TaskWriter writer = new TaskWriter(0, table);
		long first = table.timestamp();
		long second = table.timestamp();
		reader.attempt = table.begin(reader, strategy == Strategy.OLDEST_FIRST ? second : first);
		table.begin(writer, strategy == Strategy.OLDEST_FIRST ? first : second);
		table.getReadLock(30, reader);
		table.releaseReadLock(30);
		table.getReadLock(31, reader);
		Future<?> requested = executor.submit(() -> {
			table.getWriteLock(30, writer);
			table.getWriteLock(31, writer);
		});
		awaitWound(table, reader.attempt, writer.attempt);
		reader.rollback();
		requested.get(5, TimeUnit.SECONDS);
		table.finish(writer.attempt, true);
		check(reader.isRolledBack(), "Reader was not rolled back");
	}

	private static void testInterruptedRead(TimestampLockingTable table) {
		TaskReader reader = new TaskReader(table);
		reader.attempt = table.begin(reader, table.timestamp());
		table.getReadLock(40, reader);
		Thread.currentThread().interrupt();
		try {
			table.getReadLock(41, reader);
			throw new AssertionError("Interrupted reader acquired a lock");
		} catch (IllegalStateException expected) {
			check(Thread.currentThread().isInterrupted(), "Reader lost its interrupt status");
		} finally {
			Thread.interrupted();
			reader.rollback();
		}

		TaskWriter writer = new TaskWriter(0, table);
		table.begin(writer, table.timestamp());
		table.getWriteLock(40, writer);
		table.getWriteLock(41, writer);
		table.finish(writer.attempt, true);
	}

	private static void awaitWound(TimestampLockingTable table, Attempt victim, Attempt requester)
			throws InterruptedException {
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
		synchronized (table) {
			while (victim.woundedBy == null) {
				long remaining = deadline - System.nanoTime();
				check(remaining > 0, "Expected transaction was not wounded");
				TimeUnit.NANOSECONDS.timedWait(table, remaining);
			}
			check(victim.woundedBy == requester, "Wrong transaction won priority");
		}
	}

	private static void awaitWaiting(Thread thread) throws InterruptedException {
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
		while (thread.getState() != Thread.State.WAITING) {
			check(thread.isAlive() && System.nanoTime() < deadline, "Expected lock wait");
			Thread.sleep(1);
		}
	}

	private static void check(boolean condition, String message) {
		if (!condition) {
			throw new AssertionError(message);
		}
	}
}

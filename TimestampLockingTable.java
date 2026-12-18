package adb_homework_4;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;

/** Baseline and timestamp-based locking for Homework 4. */
public class TimestampLockingTable extends LockingTable {
	enum Strategy {
		BASELINE, OLDEST_FIRST, YOUNGEST_FIRST
	}

	final Strategy strategy;
	private final Attempt[] writeOwners;
	private final boolean[] readerLocks;
	private final BitSet waitingForReader = new BitSet();
	private final Set<Writer> woundedByReader = new HashSet<>();
	private Attempt readerAttempt;
	private long nextTimestamp;
	private int readerAborts;
	private int writerAborts;

	TimestampLockingTable(int isolationLevel, Strategy strategy) {
		super(isolationLevel);
		this.strategy = strategy;
		this.writeOwners = strategy == Strategy.BASELINE ? null : new Attempt[numTuples];
		this.readerLocks = strategy == Strategy.BASELINE ? null : new boolean[numTuples];
	}

	public static void main(String[] args) {
		if (args.length != 4) {
			System.err.println("Usage: TimestampLockingTable <baseline|oldest_first|youngest_first> "
					+ "<ru|rc|rr|serial> <writers> <queries>");
			System.exit(1);
		}
		Strategy strategy = Strategy.valueOf(args[0].toUpperCase(java.util.Locale.ROOT));
		int isolationLevel = switch (args[1]) {
			case "ru" -> READ_UN_COMMITED;
			case "rc" -> READ_COMMITED;
			case "rr" -> REPEATABLE_READ;
			case "serial" -> USE_TABLE_LOCKS;
			default -> throw new IllegalArgumentException("Unknown isolation level: " + args[1]);
		};
		numTasks = Integer.parseInt(args[2]);
		numQueriesPerTask = Integer.parseInt(args[3]);
		if (numTasks < 1 || numQueriesPerTask < 1 || numQueriesPerTask >= 5 * THOUSAND * THOUSAND) {
			throw new IllegalArgumentException("Use positive writer and query counts within the table size");
		}
		if (strategy != Strategy.BASELINE && isolationLevel != READ_COMMITED && isolationLevel != REPEATABLE_READ) {
			throw new IllegalArgumentException("Timestamp avoidance requires row locking (rc or rr)");
		}
		new TimestampLockingTable(isolationLevel, strategy).run();
	}

	@Override
	public void run() {
		for (int i = 0; i < numTasks; i++) {
			myWriter[i] = new TaskWriter(i, this);
		}
		TaskReader reader = new TaskReader(this);
		// With one writer the reader still needs its own executor slot.
		ExecutorService executor = Executors.newFixedThreadPool(Math.max(2, numTasks));
		ArrayList<Future<?>> writers = new ArrayList<>();
		System.out.println("Strategy: " + strategy + ", writers: " + numTasks + ", queries: " + numQueriesPerTask);
		long start = System.nanoTime();
		Future<?> readerResult = executor.submit(reader);
		for (Writer writer : myWriter) {
			writers.add(executor.submit(writer));
		}
		executor.shutdown();
		try {
			for (Future<?> writer : writers) {
				writer.get();
			}
			long writerMillis = (System.nanoTime() - start) / 1_000_000;
			System.out.printf("[WRITERS DONE] %d of %d in %d ms%n",
					tasksFinished.get(), numTasks, writerMillis);
			readerResult.get();
			long totalMillis = (System.nanoTime() - start) / 1_000_000;
			System.out.printf("[RESULT] strategy=%s isolation=%s writers=%d queries=%d writer_ms=%d "
					+ "total_ms=%d reader_executions=%d dirty_reads=%d non_repeatable_reads=%d "
					+ "writer_aborts=%d reader_aborts=%d%n",
					strategy, LOCK_LEVEL_NAMES[isolationLevel], numTasks, numQueriesPerTask, writerMillis, totalMillis,
					reader.numExecutions, reader.un_commited.size(), reader.non_repeatable.size(),
					writerAborts, readerAborts);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException("Benchmark interrupted", e);
		} catch (ExecutionException e) {
			throw new IllegalStateException("Transaction failed", e.getCause());
		} finally {
			executor.shutdownNow();
		}
	}

	static final class Attempt {
		final Transaction transaction;
		final long timestamp;
		Attempt woundedBy;
		boolean active = true;

		Attempt(Transaction transaction, long timestamp) {
			this.transaction = transaction;
			this.timestamp = timestamp;
		}
	}

	static final class Aborted extends RuntimeException {
		private static final long serialVersionUID = 1L;
	}

	synchronized long timestamp() {
		return nextTimestamp++;
	}

	synchronized Attempt begin(Transaction transaction, long timestamp) {
		transaction.begin_of_transaction();
		transaction.isRolledBack.set(false);
		Attempt attempt = new Attempt(transaction, timestamp);
		if (transaction instanceof TaskWriter writer) {
			writer.attempt = attempt;
		} else {
			readerAttempt = attempt;
		}
		return attempt;
	}

	private boolean higherPriority(Attempt requester, Attempt holder) {
		if (strategy == Strategy.OLDEST_FIRST) {
			return requester.timestamp < holder.timestamp;
		}
		return requester.timestamp > holder.timestamp;
	}

	private void checkForAbort(Attempt attempt) {
		if (attempt.woundedBy != null) {
			throw new Aborted();
		}
	}

	private void waitForChange() {
		try {
			wait();
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException("Lock wait interrupted", e);
		}
	}

	@Override
	public void getReadLock(int tid, Transaction transaction) {
		if (strategy == Strategy.BASELINE) {
			super.getReadLock(tid, transaction);
		} else {
			acquire(tid, readerAttempt, false);
		}
	}

	@Override
	public void getWriteLock(int tid, Transaction transaction) {
		if (strategy == Strategy.BASELINE) {
			super.getWriteLock(tid, transaction);
		} else {
			acquire(tid, ((TaskWriter) transaction).attempt, true);
		}
	}

	private synchronized void acquire(int tid, Attempt requester, boolean write) {
		while (true) {
			checkForAbort(requester);
			Attempt holder = writeOwners[tid];
			if (holder == null && write && readerLocks[tid]) {
				holder = readerAttempt;
				waitingForReader.set(tid);
			}
			if (holder == null) {
				if (write) {
					if (!super.tryGetWriteLock(tid, requester.transaction)) {
						throw new IllegalStateException("Write lock ownership mismatch");
					}
					writeOwners[tid] = requester;
				} else {
					if (!Thread.currentThread().isInterrupted()) {
						super.getReadLock(tid, requester.transaction);
					}
					if (!readerLocks[tid]) {
						Thread.currentThread().interrupt();
						throw new IllegalStateException("Read lock acquisition interrupted");
					}
				}
				return;
			}
			// Cancellation and ownership changes share this monitor. Only the victim rolls back.
			if (holder.woundedBy == null && higherPriority(requester, holder)) {
				holder.woundedBy = requester;
				if (requester.transaction instanceof Reader && holder.transaction instanceof Writer writer) {
					woundedByReader.add(writer);
				}
				notifyAll();
			}
			waitForChange();
		}
	}

	@Override
	public void releaseReadLock(int tid) {
		if (strategy == Strategy.BASELINE) {
			super.releaseReadLock(tid);
			return;
		}
		synchronized (this) {
			checkForAbort(readerAttempt);
			readerLocks[tid] = false;
			super.releaseReadLock(tid);
			if (waitingForReader.get(tid)) {
				waitingForReader.clear(tid);
				notifyAll();
			}
		}
	}

	synchronized void finish(Attempt attempt, boolean commit) {
		if (commit) {
			checkForAbort(attempt);
		}
		if (attempt.transaction instanceof TaskWriter writer) {
			if (commit) {
				writer.comitted.set(true);
			} else {
				// A lock may have been granted just before cancellation, with no update yet.
				for (int i = writer.beforeImages.size() - 1; i >= 0; i--) {
					restoreOldTupleValues(writer.beforeImages.get(i), writer.myWriteLocks.get(i));
				}
				writerAborts++;
			}
			for (int tid : writer.myWriteLocks) {
				super.releaseWriteLock(tid);
				writeOwners[tid] = null;
			}
			writer.beforeImages.clear();
			writer.myWriteLocks.clear();
		} else {
			for (int tid = 0; tid < readerLocks.length; tid++) {
				if (readerLocks[tid]) {
					super.releaseReadLock(tid);
					readerLocks[tid] = false;
				}
			}
			waitingForReader.clear();
			readerAttempt = null;
			if (!commit) {
				readerAborts++;
			}
		}
		attempt.transaction.isRolledBack.set(!commit);
		attempt.active = false;
		notifyAll();
	}

	synchronized void awaitRetry(Attempt failed) {
		// Wait for the cancelling attempt to finish before retrying.
		while (failed.woundedBy.active) {
			waitForChange();
		}
	}

	private synchronized void awaitReaderTurn() {
		// A continuous reader must give the writers it wounded a chance to finish.
		while (woundedByReader.stream().anyMatch(writer -> !writer.comitted.get())) {
			waitForChange();
		}
		woundedByReader.clear();
	}

	static class TaskWriter extends Writer {
		final TimestampLockingTable taskTable;
		Attempt attempt;

		TaskWriter(int id, TimestampLockingTable table) {
			super(id, table);
			this.taskTable = table;
		}

		@Override
		void update_atomic_locking() {
			// Writer.run() routes repeatable read through this method.
			if (taskTable.strategy == Strategy.BASELINE) {
				super.update_repeatable_read();
			} else {
				updateWithTimestamps();
			}
		}

		@Override
		void update_read_commited() {
			if (taskTable.strategy == Strategy.BASELINE) {
				super.update_read_commited();
			} else {
				updateWithTimestamps();
			}
		}

		private void updateWithTimestamps() {
			long timestamp = taskTable.timestamp();
			while (true) {
				attempt = taskTable.begin(this, timestamp);
				try {
					for (int tid : ids_to_update) {
						taskTable.getWriteLock(tid, this);
						double newValue = ThreadLocalRandom.current().nextDouble() * taskTable.maxValue;
						beforeImages.add(taskTable.update(tid, task, newValue));
					}
					taskTable.finish(attempt, true);
					return;
				} catch (Aborted e) {
					rollback();
					taskTable.awaitRetry(attempt);
				} catch (RuntimeException e) {
					rollback();
					throw e;
				}
			}
		}

		@Override
		public boolean rollback() {
			taskTable.finish(attempt, false);
			return true;
		}
	}

	static class TaskReader extends Reader {
		final TimestampLockingTable taskTable;
		Attempt attempt;

		TaskReader(TimestampLockingTable table) {
			super(table);
			this.taskTable = table;
		}

		@Override
		public void readLockGranted(int id) {
			// Track the lock only after the semaphore grants it.
			if (taskTable.strategy != Strategy.BASELINE) {
				taskTable.readerLocks[id] = true;
			}
		}

		@Override
		void read_commited() {
			if (taskTable.strategy == Strategy.BASELINE) {
				super.read_commited();
			} else {
				readWithTimestamps(false);
			}
		}

		@Override
		void read_repeatable() {
			if (taskTable.strategy == Strategy.BASELINE) {
				super.read_repeatable();
			} else {
				readWithTimestamps(true);
			}
		}

		private void readWithTimestamps(boolean repeatable) {
			taskTable.awaitReaderTurn();
			long timestamp = taskTable.timestamp();
			int dirtyReads = un_commited.size();
			int nonRepeatableReads = non_repeatable.size();
			while (true) {
				attempt = taskTable.begin(this, timestamp);
				try {
					if (repeatable) {
						super.read_repeatable();
					} else {
						super.read_commited();
					}
					taskTable.finish(attempt, true);
					return;
				} catch (Aborted e) {
					rollback();
					un_commited.subList(dirtyReads, un_commited.size()).clear();
					non_repeatable.subList(nonRepeatableReads, non_repeatable.size()).clear();
					taskTable.awaitRetry(attempt);
				} catch (RuntimeException e) {
					rollback();
					throw e;
				}
			}
		}

		@Override
		public boolean rollback() {
			taskTable.finish(attempt, false);
			return true;
		}
	}
}

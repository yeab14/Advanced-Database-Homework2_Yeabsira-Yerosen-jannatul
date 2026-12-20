package adb_homework_4;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Homework 4, Task 4 (Yeabsira): deadlock resolution with a waiting graph.
 *
 * <p>Writers take their locks one by one (normal 2PL growing phase), so deadlocks can happen.
 * When a transaction has to wait, the waiting graph is checked for a cycle. If there is one,
 * one transaction of the cycle is chosen as victim, rolled back and restarted.
 *
 * <p>Answers to the sheet (details in docs/homework4-task4-deadlock-detection.md):
 * <ul>
 * <li>Nodes: transactions (every writer and the reader). A node keeps its id and its start
 * timestamp across restarts.</li>
 * <li>Edge a -> b: a waits for a tuple that b holds in a conflicting mode. Rebuilt from the
 * lock table at every check, so it disappears by itself on grant, release or abort.</li>
 * <li>Who checks when: configurable. EAGER = the transaction that starts to wait checks at once;
 * TIMEOUT = it checks after waiting a while (PostgreSQL style); PERIODIC = a background thread.</li>
 * <li>Victim: pluggable policy, but never the oldest transaction of the cycle (starvation).</li>
 * <li>Abort: the victim is marked with a compare-and-set and interrupted while it waits, restores
 * its before images in reverse order, releases all locks and restarts with its old timestamp.</li>
 * </ul>
 */
public class DeadlockDetectionTable extends LockingTable {

	enum VictimPolicy {
		/** Abort the youngest transaction (least work lost on average). */
		YOUNGEST,
		/** Abort the transaction holding the fewest locks (cheapest rollback). */
		FEWEST_LOCKS,
		/** Abort the transaction whose wait closed the cycle. */
		REQUESTER
	}

	enum DetectionMode {
		/** The waiting transaction checks immediately when it starts to wait. */
		EAGER,
		/** The waiting transaction checks after waiting {@code interval} (like PostgreSQL's deadlock_timeout). */
		TIMEOUT,
		/** A background thread checks the whole graph every {@code interval}. */
		PERIODIC
	}

	static final int RUNNING = 0;
	static final int WAITING = 1;
	static final int ABORTING = 2;

	/** A waiting transaction re-checks at least this often (catches edges that were not visible yet). */
	static final long SAFETY_RECHECK_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

	/** Thrown inside a transaction that was chosen as deadlock victim. No stack trace: it is control flow. */
	static final class DeadlockVictim extends RuntimeException {
		private static final long serialVersionUID = 1L;

		DeadlockVictim() {
			super("chosen as deadlock victim", null, false, false);
		}
	}

	/**
	 * What the detector needs to know about one transaction. One object per transaction, kept for the
	 * whole run, so a restarted transaction is the same node with the same timestamp.
	 */
	static final class TxnControl {
		final int id;
		final String name;
		final boolean reader;
		/** Start time of the logical transaction. Kept on restart, so the transaction gets older. */
		volatile long timestamp = -1;
		/** RUNNING -> WAITING -> RUNNING, or WAITING -> ABORTING (only via compare-and-set). */
		final AtomicInteger state = new AtomicInteger(RUNNING);
		/** Tuple this transaction waits for, -1 if none. Written before state becomes WAITING. */
		volatile int waitingFor = -1;
		volatile boolean waitingExclusive;
		volatile long waitStartNanos;
		volatile Thread thread;
		/** Number of locks held. Only the owning thread writes it; the detector reads it. */
		volatile int locksHeld;
		/** Aborts of the current logical transaction (owner thread only). */
		int abortsThisTxn;

		TxnControl(final int id, final String name, final boolean reader) {
			this.id = id;
			this.name = name;
			this.reader = reader;
		}
	}

	/** One bit per tuple, readable by other threads. Records which tuples the reader has read-locked. */
	static final class AtomicBitSet {
		private final AtomicLongArray words;

		AtomicBitSet(final int bits) {
			this.words = new AtomicLongArray((bits + 63) >>> 6);
		}

		void set(final int i) {
			final long mask = 1L << i;
			words.accumulateAndGet(i >>> 6, mask, (a, b) -> a | b);
		}

		void clear(final int i) {
			final long mask = ~(1L << i);
			words.accumulateAndGet(i >>> 6, mask, (a, b) -> a & b);
		}

		boolean get(final int i) {
			return (words.get(i >>> 6) & (1L << i)) != 0;
		}

		int nextSetBit(final int from) {
			int w = from >>> 6;
			if (w >= words.length()) {
				return -1;
			}
			long word = words.get(w) & (-1L << from);
			while (true) {
				if (word != 0) {
					return (w << 6) + Long.numberOfTrailingZeros(word);
				}
				if (++w == words.length()) {
					return -1;
				}
				word = words.get(w);
			}
		}
	}

	// ------------------------------------------------------------------ configuration
	final VictimPolicy policy;
	final DetectionMode mode;
	final long intervalNanos;
	/** Writers pick their tuples from [0, hotSet) instead of the whole table (stress test). 0 = off. */
	final int hotSet;
	int deadlockLogLimit = 10;
	boolean printDot = false;

	// ------------------------------------------------------------------ lock table additions
	/** Write-lock owner per tuple: writer id + 1, 0 = no writer. */
	private final AtomicIntegerArray writeOwner;
	/** Tuples the reader currently holds a read lock on. */
	private final AtomicBitSet readerHolds;

	// ------------------------------------------------------------------ transactions
	final TxnControl[] txns;
	final TxnControl readerCtl;
	final String[] names;
	private final AtomicLong nextTimestamp = new AtomicLong();
	private final AtomicInteger commitCounter = new AtomicInteger();
	private final ReentrantLock detectorLock = new ReentrantLock();

	// ------------------------------------------------------------------ metrics
	final AtomicLong lockWaits = new AtomicLong();
	final AtomicLong deadlocks = new AtomicLong();
	final AtomicLong writerAborts = new AtomicLong();
	final AtomicLong readerAborts = new AtomicLong();
	final AtomicLong detectionRuns = new AtomicLong();
	final AtomicLong detectionNanos = new AtomicLong();
	final AtomicLong resolveNanosTotal = new AtomicLong();
	final AtomicLong resolveNanosMax = new AtomicLong();
	final AtomicInteger maxAbortsOneTxn = new AtomicInteger();
	final AtomicLong longestCycle = new AtomicLong();
	final AtomicInteger readerVictims = new AtomicInteger();

	DeadlockDetectionTable(final int isolationLevel, final VictimPolicy policy, final DetectionMode mode,
			final long intervalMillis, final int hotSet) {
		super(isolationLevel);
		if (isolationLevel != READ_COMMITED && isolationLevel != REPEATABLE_READ) {
			throw new IllegalArgumentException("Deadlock detection needs row locking (rc or rr)");
		}
		if (hotSet != 0 && hotSet < numQueriesPerTask) {
			throw new IllegalArgumentException("The hot set must hold at least numQueriesPerTask tuples");
		}
		this.policy = policy;
		this.mode = mode;
		this.intervalNanos = TimeUnit.MILLISECONDS.toNanos(intervalMillis);
		this.hotSet = hotSet;
		this.writeOwner = new AtomicIntegerArray(numTuples);
		this.readerHolds = new AtomicBitSet(numTuples);
		this.txns = new TxnControl[numTasks + 1];
		this.names = new String[numTasks + 1];
		for (int i = 0; i < numTasks; i++) {
			txns[i] = new TxnControl(i, "T" + i, false);
			names[i] = txns[i].name;
		}
		this.readerCtl = new TxnControl(numTasks, "R", true);
		txns[numTasks] = readerCtl;
		names[numTasks] = "R";
	}

	// ================================================================== lock manager

	private TxnControl ctlOf(final Transaction t) {
		return t instanceof DetectingWriter w ? txns[w.task] : readerCtl;
	}

	@Override
	public void getWriteLock(final int tid, final Transaction t) {
		acquire(tid, ctlOf(t), true, t);
	}

	@Override
	public void getReadLock(final int tid, final Transaction t) {
		acquire(tid, ctlOf(t), false, t);
	}

	@Override
	public void releaseWriteLock(final int tid) {
		writeOwner.set(tid, 0); // clear ownership first: after the release someone else may own it
		super.releaseWriteLock(tid);
	}

	/** Only the reader takes read locks in this infrastructure, so the owner is always the reader. */
	@Override
	public void releaseReadLock(final int tid) {
		readerHolds.clear(tid);
		readerCtl.locksHeld--;
		super.releaseReadLock(tid);
	}

	/**
	 * 2PL lock request with deadlock detection.
	 *
	 * <p>Fast path: if the lock is free, take it. Slow path: publish which tuple we wait for, switch
	 * to WAITING, check for a cycle (depending on the mode), then wait in time slices. A victim is
	 * switched WAITING -> ABORTING by compare-and-set and interrupted; the interrupt ends the wait.
	 * If the lock was granted at the same moment, our own WAITING -> RUNNING CAS fails, so exactly
	 * one of "granted" and "aborted" wins and we never continue as a victim.
	 */
	private void acquire(final int tid, final TxnControl me, final boolean exclusive, final Transaction t) {
		try {
			if (tryAcquireRowLock(tid, exclusive, 0L)) {
				granted(tid, me, exclusive, t);
				return;
			}
			lockWaits.incrementAndGet();
			me.waitingFor = tid;
			me.waitingExclusive = exclusive;
			me.waitStartNanos = System.nanoTime();
			me.state.set(WAITING);
			if (mode == DetectionMode.EAGER) {
				detect(me);
			}
			final long slice = switch (mode) {
				case TIMEOUT -> intervalNanos;
				case EAGER -> SAFETY_RECHECK_NANOS;
				case PERIODIC -> TimeUnit.SECONDS.toNanos(1);
			};
			while (true) {
				if (me.state.get() == ABORTING) {
					me.waitingFor = -1;
					throw new DeadlockVictim();
				}
				final boolean ok = tryAcquireRowLock(tid, exclusive, slice);
				if (ok) {
					if (me.state.compareAndSet(WAITING, RUNNING)) {
						me.waitingFor = -1;
						granted(tid, me, exclusive, t);
						return;
					}
					// Chosen as victim at the same moment: keep the lock so the rollback releases it.
					granted(tid, me, exclusive, t);
					me.waitingFor = -1;
					throw new DeadlockVictim();
				}
				if (mode != DetectionMode.PERIODIC) {
					detect(me);
				}
			}
		} catch (InterruptedException e) {
			if (me.state.get() == ABORTING) {
				me.waitingFor = -1;
				throw new DeadlockVictim();
			}
			Thread.currentThread().interrupt();
			throw new IllegalStateException(me.name + " interrupted while waiting for tuple " + tid, e);
		}
	}

	private void granted(final int tid, final TxnControl me, final boolean exclusive, final Transaction t) {
		if (exclusive) {
			writeOwner.set(tid, me.id + 1);
			t.writeLockGranted(tid);
		} else {
			readerHolds.set(tid); // not added to myReadLocks: millions of boxed Integers per scan
		}
		me.locksHeld++;
	}

	// ================================================================== deadlock detection

	/**
	 * Builds the waiting graph from the lock table: for every WAITING transaction, an edge to every
	 * transaction that holds its tuple in a conflicting mode. A read waits only for the write owner;
	 * a write waits for the write owner and for the reader if the reader holds the tuple.
	 */
	WaitForGraph snapshot() {
		final WaitForGraph g = new WaitForGraph(txns.length);
		for (final TxnControl t : txns) {
			if (t.state.get() != WAITING) {
				continue;
			}
			final int tid = t.waitingFor;
			if (tid < 0) {
				continue;
			}
			final int owner = writeOwner.get(tid) - 1;
			if (owner >= 0) {
				g.addEdge(t.id, owner);
			}
			if (t.waitingExclusive && !t.reader && readerHolds.get(tid)) {
				g.addEdge(t.id, readerCtl.id);
			}
		}
		return g;
	}

	/**
	 * Checks for deadlocks and breaks them. requester != null: called by a waiting transaction, which
	 * only has to look for a cycle through itself. requester == null: periodic check of the whole
	 * graph, repeated until no cycle is left. Serialised by detectorLock, so two transactions of the
	 * same cycle never pick two victims for it.
	 */
	void detect(final TxnControl requester) {
		detectorLock.lock();
		final long t0 = System.nanoTime();
		try {
			detectionRuns.incrementAndGet();
			for (int round = 0; round <= txns.length; round++) {
				if (requester != null && requester.state.get() != WAITING) {
					return; // granted meanwhile, or already chosen as victim
				}
				final WaitForGraph g = snapshot();
				final List<Integer> cycle = requester != null ? g.findCycleThrough(requester.id) : g.findAnyCycle();
				if (cycle == null) {
					return;
				}
				final TxnControl victim = chooseVictim(cycle, requester);
				if (!abort(victim)) {
					continue; // the victim stopped waiting meanwhile; look again
				}
				record(cycle, victim, requester, g);
				if (requester != null) {
					return;
				}
			}
		} finally {
			detectionNanos.addAndGet(System.nanoTime() - t0);
			detectorLock.unlock();
		}
	}

	/** Never the oldest transaction of the cycle (starvation); among the others, by policy. */
	TxnControl chooseVictim(final List<Integer> cycle, final TxnControl requester) {
		TxnControl oldest = null;
		for (final int id : cycle) {
			if (oldest == null || txns[id].timestamp < oldest.timestamp) {
				oldest = txns[id];
			}
		}
		TxnControl best = null;
		for (final int id : cycle) {
			final TxnControl c = txns[id];
			if (c == oldest) {
				continue;
			}
			if (best == null) {
				best = c;
				continue;
			}
			switch (policy) {
				case YOUNGEST, REQUESTER -> {
					if (c.timestamp > best.timestamp) {
						best = c;
					}
				}
				case FEWEST_LOCKS -> {
					if (c.locksHeld < best.locksHeld
							|| (c.locksHeld == best.locksHeld && c.timestamp > best.timestamp)) {
						best = c;
					}
				}
			}
		}
		if (policy == VictimPolicy.REQUESTER && requester != null && requester != oldest) {
			return requester;
		}
		return best;
	}

	/** WAITING -> ABORTING by CAS, then interrupt the victim's wait. False if it no longer waits. */
	private boolean abort(final TxnControl victim) {
		if (!victim.state.compareAndSet(WAITING, ABORTING)) {
			return false;
		}
		final Thread th = victim.thread;
		if (th != null && th != Thread.currentThread()) {
			th.interrupt();
		}
		return true;
	}

	private void record(final List<Integer> cycle, final TxnControl victim, final TxnControl requester,
			final WaitForGraph g) {
		final long n = deadlocks.incrementAndGet();
		long closed = 0;
		for (final int id : cycle) {
			closed = Math.max(closed, txns[id].waitStartNanos);
		}
		final long resolve = Math.max(0, System.nanoTime() - closed);
		resolveNanosTotal.addAndGet(resolve);
		resolveNanosMax.accumulateAndGet(resolve, Math::max);
		longestCycle.accumulateAndGet(cycle.size(), Math::max);
		if (victim.reader) {
			readerVictims.incrementAndGet();
		}
		if (n <= deadlockLogLimit) {
			final StringBuilder path = new StringBuilder();
			for (final int id : cycle) {
				path.append(names[id]).append("(t").append(txns[id].timestamp).append(") -> ");
			}
			path.append(names[cycle.get(0)]);
			System.out.printf(Locale.ROOT, "[DEADLOCK %d] %s | victim %s | policy %s | found by %s | resolved %.2f ms after the cycle closed%n",
					n, path, victim.name, policy, requester == null ? "periodic detector" : requester.name,
					resolve / 1e6);
			if (printDot) {
				System.out.println(g.toDot(names, cycle));
			}
		}
	}

	// ================================================================== transaction lifecycle

	/** Starts a logical transaction or a retry of it. A retry keeps the timestamp. */
	void beginAttempt(final TxnControl ctl, final boolean newTransaction) {
		ctl.thread = Thread.currentThread();
		if (newTransaction) {
			ctl.timestamp = nextTimestamp.getAndIncrement();
			ctl.abortsThisTxn = 0;
		}
	}

	void commitWriter(final DetectingWriter w) {
		w.commitSeq = commitCounter.incrementAndGet(); // before the locks are released: per-tuple order = commit order
		w.comitted.set(true);
		for (final int tid : w.myWriteLocks) {
			releaseWriteLock(tid);
		}
		w.myWriteLocks.clear();
		w.beforeImages.clear();
		w.ctl.locksHeld = 0;
	}

	/** Undo in reverse order while still holding the locks, then release them. */
	void rollbackWriter(final DetectingWriter w) {
		final ArrayList<Integer> locks = w.myWriteLocks;
		for (int i = w.beforeImages.size() - 1; i >= 0; i--) {
			restoreOldTupleValues(w.beforeImages.get(i), locks.get(i));
		}
		for (final int tid : locks) {
			releaseWriteLock(tid);
		}
		locks.clear();
		w.beforeImages.clear();
		w.ctl.locksHeld = 0;
		afterAbort(w.ctl);
	}

	void rollbackReader() {
		for (int tid = readerHolds.nextSetBit(0); tid >= 0; tid = readerHolds.nextSetBit(tid + 1)) {
			releaseReadLock(tid);
		}
		readerCtl.locksHeld = 0;
		afterAbort(readerCtl);
	}

	/** Bookkeeping after a rollback, then a short randomised pause before the retry. */
	void afterAbort(final TxnControl ctl) {
		Thread.interrupted(); // clear a victim interrupt that arrived after the wait ended
		ctl.waitingFor = -1;
		ctl.state.set(RUNNING);
		ctl.abortsThisTxn++;
		maxAbortsOneTxn.accumulateAndGet(ctl.abortsThisTxn, Math::max);
		(ctl.reader ? readerAborts : writerAborts).incrementAndGet();
		final int cap = 1 << Math.min(ctl.abortsThisTxn, 5); // 2, 4, ... 32 ms
		try {
			Thread.sleep(ThreadLocalRandom.current().nextInt(1, cap + 1));
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	// ================================================================== transactions

	static final class DetectingWriter extends Writer {
		final DeadlockDetectionTable dt;
		final TxnControl ctl;
		/** Values written by the attempt that committed (for the final table check). */
		final double[] committedValues;
		volatile int commitSeq = -1;

		DetectingWriter(final int id, final DeadlockDetectionTable table) {
			super(id, table);
			this.dt = table;
			this.ctl = table.txns[id];
			this.committedValues = new double[ids_to_update.length];
		}

		/** Writer.run() sends REPEATABLE_READ here (Task 3 hook); Task 4 uses normal 2PL instead. */
		@Override
		void update_atomic_locking() {
			execute();
		}

		@Override
		void update_read_commited() {
			execute();
		}

		private void execute() {
			dt.beginAttempt(ctl, true);
			while (true) {
				begin_of_transaction();
				beforeImages.clear();
				try {
					for (int i = 0; i < ids_to_update.length; i++) {
						final int tid = ids_to_update[i];
						dt.getWriteLock(tid, this);
						final double value = ThreadLocalRandom.current().nextDouble() * dt.maxValue;
						beforeImages.add(dt.update(tid, task, value));
						committedValues[i] = value;
					}
					dt.commitWriter(this);
					return;
				} catch (DeadlockVictim victim) {
					rollback();
					dt.beginAttempt(ctl, false);
				}
			}
		}

		@Override
		public boolean rollback() {
			dt.rollbackWriter(this);
			return true;
		}
	}

	static final class DetectingReader extends Reader {
		final DeadlockDetectionTable dt;

		DetectingReader(final DeadlockDetectionTable table) {
			super(table);
			this.dt = table;
		}

		@Override
		void read_repeatable() {
			execute(true);
		}

		@Override
		void read_commited() {
			execute(false);
		}

		/** One reader transaction = two scans. On abort, its observations are discarded and it retries. */
		private void execute(final boolean repeatable) {
			dt.beginAttempt(dt.readerCtl, true);
			final int dirty = un_commited.size();
			final int nonRepeatable = non_repeatable.size();
			while (true) {
				try {
					if (repeatable) {
						super.read_repeatable();
					} else {
						super.read_commited();
					}
					dt.readerCtl.locksHeld = 0;
					return;
				} catch (DeadlockVictim victim) {
					un_commited.subList(dirty, un_commited.size()).clear();
					non_repeatable.subList(nonRepeatable, non_repeatable.size()).clear();
					rollback();
					dt.beginAttempt(dt.readerCtl, false);
				}
			}
		}

		@Override
		public boolean rollback() {
			dt.rollbackReader();
			return true;
		}
	}

	// ================================================================== run, verify, report

	/** Writers pick distinct tuples from [0, hotSet): many shared tuples, so writer-writer deadlocks. */
	private void useHotSet() {
		for (final Writer w : myWriter) {
			final Random r = new Random(1_000L + w.task);
			for (int q = 0; q < w.ids_to_update.length; q++) {
				int id;
				boolean dup;
				do {
					id = r.nextInt(hotSet);
					dup = false;
					for (int k = 0; k < q; k++) {
						dup |= w.ids_to_update[k] == id;
					}
				} while (dup);
				w.ids_to_update[q] = id;
			}
		}
	}

	Result result;

	/** Hook called after the writers are created and before they start. Default: apply the hot set. */
	void configureWriters() {
		if (hotSet > 0) {
			useHotSet();
		}
	}

	@Override
	public void run() {
		for (int i = 0; i < numTasks; i++) {
			myWriter[i] = new DetectingWriter(i, this);
		}
		configureWriters();
		final DetectingReader reader = new DetectingReader(this);
		// Same pool size as the Task 1/2 runner, so the numbers are comparable.
		final ExecutorService executor = Executors.newFixedThreadPool(Math.max(2, numTasks));
		final Thread detector = mode == DetectionMode.PERIODIC ? startDetector() : null;
		System.out.printf(Locale.ROOT, "Task 4: policy=%s detection=%s%s isolation=%s writers=%d queries=%d hot=%d%n",
				policy, mode, mode == DetectionMode.EAGER ? "" : ":" + TimeUnit.NANOSECONDS.toMillis(intervalNanos) + "ms",
				LOCK_LEVEL_NAMES[isolationLevel], numTasks, numQueriesPerTask, hotSet);
		final long start = System.nanoTime();
		// runReader is the switch provided in LockingTable; the tests turn it off for writer-only deadlocks.
		final Future<?> readerResult = runReader ? executor.submit(reader) : null;
		final List<Future<?>> writers = new ArrayList<>();
		for (final Writer w : myWriter) {
			writers.add(executor.submit(w));
		}
		executor.shutdown();
		long writerNanos;
		try {
			for (final Future<?> f : writers) {
				f.get();
			}
			writerNanos = System.nanoTime() - start;
			if (readerResult != null) {
				readerResult.get();
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException("Benchmark interrupted", e);
		} catch (ExecutionException e) {
			throw new IllegalStateException("Transaction failed", e.getCause());
		} finally {
			executor.shutdownNow();
			if (detector != null) {
				detector.interrupt();
			}
		}
		final long totalNanos = System.nanoTime() - start;
		final String verified = verify(reader);
		result = new Result(writerNanos, totalNanos, reader.numExecutions, reader.un_commited.size(),
				reader.non_repeatable.size(), verified);
		System.out.println(result.line(this));
	}

	private Thread startDetector() {
		final Thread t = new Thread(() -> {
			while (!Thread.currentThread().isInterrupted()) {
				try {
					Thread.sleep(TimeUnit.NANOSECONDS.toMillis(intervalNanos), (int) (intervalNanos % 1_000_000));
				} catch (InterruptedException e) {
					return;
				}
				detect(null);
			}
		}, "deadlock-detector");
		t.setDaemon(true);
		t.start();
		return t;
	}

	/**
	 * Checks after the run:
	 * 1. every writer committed;
	 * 2. no lock is left (no semaphore permit missing, no owner, no reader bit);
	 * 3. every written tuple holds the value of the writer that committed last on it. An aborted
	 *    write that survived, or a lost update, would break this.
	 */
	String verify(final DetectingReader reader) {
		for (final Writer w : myWriter) {
			if (!w.comitted.get()) {
				return "FAIL(writer " + w.task + " not committed)";
			}
		}
		if (readerHolds.nextSetBit(0) >= 0) {
			return "FAIL(reader still holds tuple " + readerHolds.nextSetBit(0) + ")";
		}
		for (int tid = 0; tid < numTuples; tid++) {
			if (writeOwner.get(tid) != 0 || !isRowUnlocked(tid)) {
				return "FAIL(lock left on tuple " + tid + ")";
			}
		}
		final Map<Integer, DetectingWriter> lastWriter = new HashMap<>();
		final Map<Integer, Integer> slot = new HashMap<>();
		for (final Writer w0 : myWriter) {
			final DetectingWriter w = (DetectingWriter) w0;
			for (int i = 0; i < w.ids_to_update.length; i++) {
				final int tid = w.ids_to_update[i];
				final DetectingWriter prev = lastWriter.get(tid);
				if (prev == null || w.commitSeq > prev.commitSeq) {
					lastWriter.put(tid, w);
					slot.put(tid, i);
				}
			}
		}
		for (final Map.Entry<Integer, DetectingWriter> e : lastWriter.entrySet()) {
			final double[] tuple = getTuple(e.getKey());
			final DetectingWriter w = e.getValue();
			if ((int) tuple[MODIFIED_BY] != w.task || tuple[DATA_VALUE] != w.committedValues[slot.get(e.getKey())]) {
				return "FAIL(tuple " + e.getKey() + " does not hold the last committed write)";
			}
		}
		return "OK";
	}

	record Result(long writerNanos, long totalNanos, int readerExecutions, int dirtyReads, int nonRepeatableReads,
			String verified) {
		String line(final DeadlockDetectionTable t) {
			final long d = t.deadlocks.get();
			return String.format(Locale.ROOT,
					"[RESULT] task=4 policy=%s detection=%s interval_ms=%d isolation=%s writers=%d queries=%d hot=%d "
							+ "writer_ms=%d total_ms=%d reader_executions=%d dirty_reads=%d non_repeatable_reads=%d "
							+ "lock_waits=%d deadlocks=%d longest_cycle=%d writer_aborts=%d reader_aborts=%d "
							+ "max_aborts_one_txn=%d detection_runs=%d detection_ms=%.3f avg_resolve_ms=%.3f "
							+ "max_resolve_ms=%.3f verified=%s",
					t.policy, t.mode, TimeUnit.NANOSECONDS.toMillis(t.intervalNanos), LOCK_LEVEL_NAMES[t.isolationLevel],
					numTasks, numQueriesPerTask, t.hotSet, writerNanos / 1_000_000, totalNanos / 1_000_000,
					readerExecutions, dirtyReads, nonRepeatableReads, t.lockWaits.get(), d, t.longestCycle.get(),
					t.writerAborts.get(), t.readerAborts.get(), t.maxAbortsOneTxn.get(), t.detectionRuns.get(),
					t.detectionNanos.get() / 1e6, d == 0 ? 0.0 : t.resolveNanosTotal.get() / 1e6 / d,
					t.resolveNanosMax.get() / 1e6, verified);
		}
	}

	/**
	 * Usage: DeadlockDetectionTable &lt;youngest|fewest_locks|requester&gt; &lt;eager|timeout:MS|periodic:MS&gt;
	 * &lt;rc|rr&gt; [writers] [queries] [hotSet]
	 */
	public static void main(final String[] args) {
		if (args.length < 3 || args.length > 6) {
			System.err.println("Usage: DeadlockDetectionTable <youngest|fewest_locks|requester> "
					+ "<eager|timeout:MS|periodic:MS> <rc|rr> [writers=10] [queries=100] [hot_set=0]");
			System.exit(1);
		}
		final VictimPolicy policy = VictimPolicy.valueOf(args[0].toUpperCase(Locale.ROOT));
		final String[] det = args[1].split(":");
		final DetectionMode mode = DetectionMode.valueOf(det[0].toUpperCase(Locale.ROOT));
		final long interval = mode == DetectionMode.EAGER ? 0
				: det.length > 1 ? Long.parseLong(det[1]) : (mode == DetectionMode.TIMEOUT ? 100 : 10);
		if (mode != DetectionMode.EAGER && interval < 1) {
			throw new IllegalArgumentException("The interval must be at least 1 ms");
		}
		final int isolation = switch (args[2]) {
			case "rc" -> READ_COMMITED;
			case "rr" -> REPEATABLE_READ;
			default -> throw new IllegalArgumentException("Isolation must be rc or rr");
		};
		numTasks = args.length > 3 ? Integer.parseInt(args[3]) : 10;
		numQueriesPerTask = args.length > 4 ? Integer.parseInt(args[4]) : 100;
		final int hot = args.length > 5 ? Integer.parseInt(args[5]) : 0;
		if (numTasks < 1 || numQueriesPerTask < 1) {
			throw new IllegalArgumentException("writers and queries must be positive");
		}
		final DeadlockDetectionTable table = new DeadlockDetectionTable(isolation, policy, mode, interval, hot);
		table.printDot = Boolean.getBoolean("hw4.dot");
		table.run();
		if (!"OK".equals(table.result.verified())) {
			System.exit(2);
		}
	}
}

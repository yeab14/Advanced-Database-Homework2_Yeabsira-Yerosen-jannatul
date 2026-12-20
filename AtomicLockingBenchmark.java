package adb_homework_4;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Command-line runner for Sohana's Task 3 (atomic lock acquisition, Writer.update_atomic_locking()),
 * so it can be benchmarked next to Tasks 2 and 4 without editing LockingTable.main().
 * It does not change Task 3; it only measures it the same way as the other runners:
 * same pool size, writer time and total time, and one [RESULT] line.
 *
 * Usage: AtomicLockingBenchmark &lt;waitingStrategy 0|1|2&gt; [writers=10] [queries=100]
 */
public class AtomicLockingBenchmark {
	public static void main(final String[] args) throws Exception {
		if (args.length < 1 || args.length > 3) {
			System.err.println("Usage: AtomicLockingBenchmark <0=constant|1=random|2=exponential> [writers] [queries]");
			System.exit(1);
		}
		Writer.waitingStrategy = Integer.parseInt(args[0]);
		LockingTable.numTasks = args.length > 1 ? Integer.parseInt(args[1]) : 10;
		LockingTable.numQueriesPerTask = args.length > 2 ? Integer.parseInt(args[2]) : 100;

		final LockingTable table = new LockingTable(LockingTable.REPEATABLE_READ);
		for (int i = 0; i < LockingTable.numTasks; i++) {
			table.myWriter[i] = new Writer(i, table);
		}
		final Reader reader = new Reader(table);
		final ExecutorService executor = Executors.newFixedThreadPool(Math.max(2, LockingTable.numTasks));
		final long start = System.nanoTime();
		final Future<?> readerResult = executor.submit(reader);
		final List<Future<?>> writers = new ArrayList<>();
		for (final Writer w : table.myWriter) {
			writers.add(executor.submit(w));
		}
		executor.shutdown();
		long writerNanos;
		try {
			for (final Future<?> f : writers) {
				f.get();
			}
			writerNanos = System.nanoTime() - start;
			readerResult.get();
		} catch (ExecutionException e) {
			throw new IllegalStateException("Transaction failed", e.getCause());
		} finally {
			executor.shutdownNow();
		}
		final long totalNanos = System.nanoTime() - start;
		System.out.printf(Locale.ROOT,
				"[RESULT] task=3 strategy=WAIT_%d isolation=REPEATABLE_READ writers=%d queries=%d writer_ms=%d "
						+ "total_ms=%d reader_executions=%d dirty_reads=%d non_repeatable_reads=%d%n",
				Writer.waitingStrategy, LockingTable.numTasks, LockingTable.numQueriesPerTask,
				writerNanos / 1_000_000, totalNanos / 1_000_000, reader.numExecutions, reader.un_commited.size(),
				reader.non_repeatable.size());
	}
}

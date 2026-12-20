package adb_homework_4;

import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicInteger;

public class LockingTable {
	/** Number of Writer tasks updating the DB concurrently. */
	static int numTasks			= 10;
	/** Number of update statements per tasks. */
	static int numQueriesPerTask 	= 100;
	/**
	 * These are the transactions issuing only write locks.
	 */
	final Writer[] myWriter;
	static final int THOUSAND = 1000;
	/** Parameter scaling the write cost in update()*/
	static final long ADDITIONAL_WRITE_COST = 10;
	
	Random rand = new Random(123456);
	int numTuples = 5*THOUSAND*THOUSAND;
	/** maximum value of data_value attribute*/
	double maxValue = 50.0f;
	/**
	 * Counts the number of finished tasks. Needs to be atomic, since multiple tasks may write to it concurrently..
	 */
	AtomicInteger tasksFinished;
	public static final int NOT_MODIFIED = -1;
	
	/** Shall we start the reader task?*/
	boolean runReader = true;
	/** Shall we start the writer task?*/
	boolean runWriter = true;
	
	/******************* Begin Table and pseudo schema ********************/
	private double[][] tableData;
	static final int DATA_ID 		= 0;
	static final int DATA_VALUE 	= 1;
	static final int MODIFIED_BY 	= 2;
	
	/******************* Begin SQL isolation levels ********************/
	static final int READ_UN_COMMITED	= 0;
	static final int READ_COMMITED	 	= READ_UN_COMMITED+1;
	static final int REPEATABLE_READ	= READ_COMMITED+1;
	static final int USE_TABLE_LOCKS 	= REPEATABLE_READ+1;

	final int isolationLevel;
	static final String[] LOCK_LEVEL_NAMES = {"READ_UN_COMMITED",  "READ_COMMITED" , "REPEATABLE_READ" , "SERIAL"};
	
	/******************* Begin locking stuff ********************/
	private final Semaphore rowLocks[];
	private final Semaphore table_lock = new Semaphore(1, true);
	long TIME_OUT = 5; // seconds
	
	public LockingTable(final int isolation_level){
		System.out.println("Creating Table with isolation level "+LOCK_LEVEL_NAMES[isolation_level] +" with "+numTuples+" tuples");
		this.isolationLevel = isolation_level;
		this.tasksFinished 	= new AtomicInteger(0);
		this.myWriter 		= new Writer[numTasks];
		
		this.tableData 		= new double[numTuples][3];
		this.rowLocks 		= new Semaphore[numTuples];
		
		System.out.print("Creating DB ");
		for(int i=0;i<numTuples;i++){
			this.tableData[i][DATA_ID] 		= i;
			this.tableData[i][DATA_VALUE] 	= rand.nextDouble()*maxValue;
			this.tableData[i][MODIFIED_BY] 	= NOT_MODIFIED;
			
			this.rowLocks[i] = new Semaphore(numTasks, true);
		}
		System.out.println("[DONE]");
	}
	
	void startWriters(ThreadPoolExecutor executor) {
		for(int i=0;i<numTasks;i++) {
			myWriter[i] = new Writer(i, this); 
		}
	
		for(Writer task : myWriter) {
			System.out.println("Starting "+task);
			executor.execute((Runnable) task);
		}
		executor.shutdown();
	}
	
	public void run() {		
		if(runReader==false) {
			System.out.println("Not running reader");
		}
		if(runWriter==false) {
			System.out.println("Not running writers");
		}		
		ThreadPoolExecutor executor = 
				  (ThreadPoolExecutor) Executors.newFixedThreadPool(numTasks);
		
		if(runReader) {
			Reader r = new Reader(this);   
			executor.execute((Runnable) r);
		}
		
		if(runWriter) {
			startWriters(executor);
		}
		
		double start, stop;
		start = System.currentTimeMillis();
		
		while(!executor.isTerminated()) {
			try {
				Thread.sleep(100);
			} catch (InterruptedException e) {
				e.printStackTrace();
			}
		}
		stop = System.currentTimeMillis();
		System.out.println("[DONE] Task execution after roughly "+(stop-start)+" ms finished: "+tasksFinished+" of "+numTasks);
	}
	
	public static void main(String[] args){
		int isolation_level = REPEATABLE_READ;
		LockingTable.numTasks = 10;
		LockingTable.numQueriesPerTask = 100; // Change this to 50, 100, 200, 500 for testing
		
		// Set waiting strategy for Task 3: 0 = Constant, 1 = Random, 2 = Exponential Backoff
		Writer.waitingStrategy = 2; 
		
		LockingTable b = new LockingTable(isolation_level);
		b.run();
	}

	public double[] getTuple(final int tid) {
		return this.tableData[tid];
	}

	public double[] update(final int tid, final int task, final double new_value) {
		double[] tuple = this.tableData[tid];
		double[] beforeImage = new double[tuple.length]; 
		System.arraycopy(tuple, 0, beforeImage, 0, tuple.length);
		tuple[MODIFIED_BY] = task;
		tuple[DATA_VALUE]  = new_value;
		try {
			Thread.sleep(ADDITIONAL_WRITE_COST);
		} catch (InterruptedException e) {
			e.printStackTrace();
		}
		return beforeImage;
	}
	
	public void restoreOldTupleValues(double[] beforeImage, int tid) {
		double[] tuple = this.tableData[tid];
		System.arraycopy(beforeImage, 0, tuple, 0, tuple.length);
	}
	
	public void getTableLock() {
		this.table_lock.acquireUninterruptibly();
	}
	
	public void releaseTableLock() {
		this.table_lock.release();
	}
	
	public void getReadLock(final int tid, Transaction t){
		try {
			while(!this.rowLocks[tid].tryAcquire(TIME_OUT, java.util.concurrent.TimeUnit.SECONDS)) {
				System.out.println(t.toString()+" Waiting for read lock of tuple "+tid+ " Deadlock?");
			}
			t.readLockGranted(tid);
		} catch (InterruptedException e) {
			e.printStackTrace();
		}
	}
	
	public void getWriteLock(final int tid,  Transaction t){
		try {
			while(!this.rowLocks[tid].tryAcquire(numTasks,TIME_OUT, java.util.concurrent.TimeUnit.SECONDS)) {
				System.out.println(t.toString()+" Waiting for write lock of tuple "+tid+ " Deadlock?");
			}
			t.writeLockGranted(tid);
		} catch (InterruptedException e) {
			e.printStackTrace();
		}
	}
	
	public void releaseReadLock(final int tid){
		this.rowLocks[tid].release();
	}
	
	public void releaseWriteLock(final int tid){
		this.rowLocks[tid].release(numTasks);
	}

	/**
	 * [ADDED FOR TASK 3]
	 * Attempts to acquire an exclusive write lock immediately without waiting (non-blocking).
	 * Returns true if all permits are acquired, false otherwise.
	 */
	public boolean tryGetWriteLock(final int tid, Transaction t) {
		if (this.rowLocks[tid].tryAcquire(numTasks)) {
			t.writeLockGranted(tid);
			return true;
		}
		return false;
	}
	
	/**
	 * [ADDED FOR TASK 4]
	 * Timed row-lock acquisition that, unlike getReadLock()/getWriteLock(), reports an interrupt
	 * to the caller instead of swallowing it. That is how a waiting deadlock victim is woken up.
	 * A timeout of 0 tries once without waiting but still respects the fair queue.
	 * The lock is not recorded in the transaction; the caller does that once it keeps the lock.
	 */
	public boolean tryAcquireRowLock(final int tid, final boolean exclusive, final long timeoutNanos)
			throws InterruptedException {
		return this.rowLocks[tid].tryAcquire(exclusive ? numTasks : 1, timeoutNanos,
				java.util.concurrent.TimeUnit.NANOSECONDS);
	}

	/** [ADDED FOR TASK 4] True if nobody holds a read or write lock on the tuple (lock-leak check). */
	public boolean isRowUnlocked(final int tid) {
		return this.rowLocks[tid].availablePermits() == numTasks;
	}

	void upgrateReadToWriteLock(final int tid){
		try {
			Semaphore s = this.rowLocks[tid];
			if(s.availablePermits()==numTasks) {
				System.err.println("I am sure you have no read lock on this tuple "+tid);
			}
			s.acquire(numTasks-1);
		} catch (InterruptedException e) {
			e.printStackTrace();
		}
	}
	
	void downgrateWriteToReadLock(final int tid){
		Semaphore s = this.rowLocks[tid];
		if(s.availablePermits()!=0) {
			System.err.println("There are permits left. So, no one has an exclusive lock "+tid);
		}
		s.release(numTasks-1);
	}
}

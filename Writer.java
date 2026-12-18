package adb_homework_4;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;

public class Writer extends Transaction {
	final int task;
	final int[] ids_to_update;
	final public AtomicBoolean comitted = new AtomicBoolean(false); 
	final LockingTable table;
	final ArrayList<double[]> beforeImages = new ArrayList<double[]>();

	/**
	 * [ADDED FOR TASK 3]
	 * Waiting strategy selector:
	 * 0 = Constant Sleep (10ms)
	 * 1 = Random Sleep (1ms to 20ms)
	 * 2 = Exponential Backoff with Jitter
	 */
	public static int waitingStrategy = 2;
	
	public Writer(int id, LockingTable t){
		this.task  = id;
		this.table = t;
		this.ids_to_update = new int[LockingTable.numQueriesPerTask];
		getTuplesForUpdate();
	}
	
	private void getTuplesForUpdate() {
		for(int q=0;q<ids_to_update.length;q++) { 
			int id;
			while(contains((id = table.rand.nextInt(table.numTuples)),this.ids_to_update));
			ids_to_update[q] = id;
		}
	}

	private boolean contains(int id, int[] array) {
		for(int v : array ) {
			if(v==id) {
				return true;
			}
		}
		return false;
	}

	@Override
	public void run() {
		if(table.isolationLevel == LockingTable.USE_TABLE_LOCKS) {
			table.getTableLock();		// (1) Exclusively lock the table
			update();					// (2) Do the work
			comitted.set(true);			// Needs to done before the locks are released
			table.releaseTableLock();	// (3) Release the exclusive lock
		}else if(table.isolationLevel == LockingTable.REPEATABLE_READ) {
			// [MODIFIED FOR TASK 3] Calls atomic lock acquisition instead of standard repeatable read
			update_atomic_locking();
		}else if(table.isolationLevel == LockingTable.READ_COMMITED) {
			update_read_commited();
		}else if(table.isolationLevel == LockingTable.READ_UN_COMMITED) {
			update();
			comitted.set(true);
		}else{
			System.err.println("ISOLATION_LEVEL="+table.isolationLevel+" currently not supported.");
			return;
		}
		
		System.out.println("Done task "+task+". I am finisher number "+table.tasksFinished.incrementAndGet());
	}

	/**
	 * [ADDED FOR TASK 3]
	 * Atomic Lock-Acquisition Phase:
	 * 1. Tries to acquire all write locks in ids_to_update before performing any updates.
	 * 2. If any lock cannot be acquired immediately, releases all locks acquired so far.
	 * 3. Waits according to the selected waitingStrategy and retries.
	 * 4. Once all locks are held, performs all updates, sets committed flag, and releases locks.
	 */
	void update_atomic_locking() {
		boolean allLocksAcquired = false;
		int attempt = 0;

		while (!allLocksAcquired) {
			this.begin_of_transaction();
			boolean failed = false;

			// Phase 1: Try to acquire all required write locks atomically
			for (int tid : ids_to_update) {
				if (!table.tryGetWriteLock(tid, this)) {
					failed = true;
					break;
				}
			}

			if (!failed) {
				allLocksAcquired = true;
			} else {
				// Phase 2: Release all locks acquired so far if at least one failed
				for (int tid : this.myWriteLocks) {
					table.releaseWriteLock(tid);
				}
				this.myWriteLocks.clear();
				attempt++;

				// Phase 3: Apply waiting strategy before retrying
				try {
					if (waitingStrategy == 0) {
						// Strategy 0: Constant sleep (10 ms)
						Thread.sleep(10);
					} else if (waitingStrategy == 1) {
						// Strategy 1: Random sleep (1 to 20 ms)
						Thread.sleep(ThreadLocalRandom.current().nextInt(1, 21));
					} else if (waitingStrategy == 2) {
						// Strategy 2: Exponential backoff with random jitter (capped at 200 ms)
						long baseSleep = Math.min(200, (long) Math.pow(2, attempt));
						long jitter = ThreadLocalRandom.current().nextInt(1, 10);
						Thread.sleep(baseSleep + jitter);
					}
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
				}
			}
		}

		// Phase 4: All locks are secured; safely perform all tuple updates
		for (int tid : ids_to_update) {
			double new_value = ThreadLocalRandom.current().nextDouble() * table.maxValue;
			table.update(tid, task, new_value);
		}

		// Phase 5: Commit and release all locks
		comitted.set(true);
		for (int tid : ids_to_update) {
			table.releaseWriteLock(tid);
		}
		this.myWriteLocks.clear();
	}

	void update_repeatable_read() {
		for(int tid : ids_to_update) {
			table.getWriteLock(tid, this);
			double new_value = table.rand.nextDouble()*table.maxValue;
			table.update(tid,task,new_value);
		}
		comitted.set(true);
		for(int tid : ids_to_update) {
			table.releaseWriteLock(tid);
		}
	}

	void update_read_commited() {
		for(int tid : ids_to_update) {
			table.getWriteLock(tid, this);
			double new_value = table.rand.nextDouble()*table.maxValue;
			table.update(tid,task,new_value);
		}
		comitted.set(true);
		for(int tid : ids_to_update) {
			table.releaseWriteLock(tid);
		}
	}
	
	private void update() {
		for(int tid : ids_to_update) {
			double new_value = table.rand.nextDouble()*table.maxValue;
			table.update(tid,task,new_value);
		}
	}
	
	public String toString() {
		return "Task "+task +" updating "+ ( (ids_to_update.length < 10 ) ? Arrays.toString(ids_to_update) : "["+ids_to_update[0]+", "+ids_to_update[1]+", "+ids_to_update[2]+", ... ");
	}

	@Override
	public boolean rollback() {
		for(int i=0;i<this.myWriteLocks.size();i++) {
			int tid = this.myWriteLocks.get(i);
			double[] beforeImage = this.beforeImages.get(i);
			this.table.restoreOldTupleValues(beforeImage, tid);
			this.table.releaseWriteLock(tid);
		}
		if(!this.myReadLocks.isEmpty()) {
			for(int tid : myReadLocks) {
				this.table.releaseReadLock(tid);
			}
		}
		return true;
	}
}

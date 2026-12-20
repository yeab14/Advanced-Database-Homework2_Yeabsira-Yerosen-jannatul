package adb_homework_4;

import java.util.ArrayList;

/**
 * Executes two (read only) full-table scans per transaction and checks whether it sees uncommitted changes.
 * In addition, it checks for non-repeatable reads.
 * Emulates some read workload on the table and measures throughput.
 */
public class Reader extends Transaction {
	public boolean displayErrors = false;
	final double[] repeatbale_read_checking;
	long start, stop, last_stop;
	int numExecutions = 0;
	ArrayList<UncommittedReads> un_commited = new ArrayList<UncommittedReads>();
	ArrayList<NonRepeatableReads> non_repeatable = new ArrayList<NonRepeatableReads>();
	
	final LockingTable table;
	
	public Reader(LockingTable t){
		this.table = t;
		this.repeatbale_read_checking = new double[table.numTuples];
	}
	
	@Override
	public void run() {
		start = System.currentTimeMillis();
		last_stop = start;
		while(table.tasksFinished.get()!=LockingTable.numTasks) { // Runs until last Writer task is done.
			// [FIXED] Clear stored read locks at the start of each iteration to prevent OutOfMemoryError
			this.begin_of_transaction();
			
			if(table.isolationLevel == LockingTable.USE_TABLE_LOCKS) {
				table.getTableLock();
				read();
				table.releaseTableLock();
			}else if(table.isolationLevel == LockingTable.REPEATABLE_READ) {
				read_repeatable();
			}else if(table.isolationLevel == LockingTable.READ_COMMITED) {
				read_commited();
			}else if(table.isolationLevel == LockingTable.READ_UN_COMMITED) {
				read(); // No locks required for READ_UN_COMMITED
			}else{
				System.err.println("ISOLATION_LEVEL="+table.isolationLevel+" currently not supported.");
				return;
			}
			stop = System.currentTimeMillis();
			
			// Print statistics
			System.out.println("Reader finished query "+(numExecutions++)+" needed "+(stop-last_stop)+ " avg run time is "+(stop-start)/(long)numExecutions);
			last_stop = stop;
			
			if(!un_commited.isEmpty()) {
				if(table.isolationLevel <= LockingTable.READ_UN_COMMITED)
					System.out.println("Found un_commited data "+this.un_commited.size()+ " [OK for this level]");
				else
					System.err.println("Found un_commited data "+this.un_commited.size());
			}
			if(!non_repeatable.isEmpty()) {
				if(table.isolationLevel < LockingTable.REPEATABLE_READ)
					System.out.println("Found non_repeatable reads "+this.non_repeatable.size()+ " [OK for this level]");
				else
					System.err.println("Found non_repeatable reads "+this.non_repeatable.size());
			}
		}
	}

	void read_commited() {
		// First full-table scan
		for(int tid=0;tid<table.numTuples;tid++) {
			table.getReadLock(tid, this);
			check_query_1(tid);
			table.releaseReadLock(tid);
		}
		
		// Second full-table scan
		for(int tid=0;tid<table.numTuples;tid++) {
			table.getReadLock(tid, this);
			check_query_2(tid);
			table.releaseReadLock(tid);
		}
	}

	void read_repeatable() {
		// First full-table scan
		for(int tid=0;tid<table.numTuples;tid++) {
			table.getReadLock(tid, this);
			check_query_1(tid);
		}
		
		// Second full-table scan
		for(int tid=0;tid<table.numTuples;tid++) {
			check_query_2(tid);
			table.releaseReadLock(tid);
		}
	}

	/**
	 * Checks whether the current tuple contains uncommitted changes and stores the value for the 2nd scan.
	 */
	void check_query_1(final int tid) {
		double[] tuple = table.getTuple(tid);
		
		double check = tuple[LockingTable.DATA_VALUE];
		repeatbale_read_checking[tid] = check;
		int modified_by = (int) tuple[LockingTable.MODIFIED_BY];
		if(modified_by != LockingTable.NOT_MODIFIED) {
			if(!table.myWriter[modified_by].comitted.get()) {
				if(displayErrors) System.err.println("Seeing non comitted values of task "+modified_by +" at "+tid);
				this.un_commited.add(new UncommittedReads(numExecutions, tid, modified_by));
			}
		}
	}
	
	/**
	 * Checks for uncommitted data and non-repeatable reads.
	 */
	private void check_query_2(final int tid) {
		double[] tuple = table.getTuple(tid);
		
		double check = tuple[LockingTable.DATA_VALUE];
		if(check != repeatbale_read_checking[tid]){
			if(displayErrors) System.err.println("Found non-repeatable read at "+tid+ " issued by "+ tuple[LockingTable.MODIFIED_BY]);
			this.non_repeatable.add(new NonRepeatableReads(numExecutions, tid));
		}
		int modified_by = (int) tuple[LockingTable.MODIFIED_BY];
		if(modified_by != LockingTable.NOT_MODIFIED) {
			if(!table.myWriter[modified_by].comitted.get()) {
				if(displayErrors) System.err.println("Seeing non comitted values of task "+modified_by +" at "+tid);
				this.un_commited.add(new UncommittedReads(numExecutions, tid, modified_by));
			}
		}
	}
	
	private void read() {
		// First full-table scan
		for(int tid=0;tid<table.numTuples;tid++) {
			check_query_1(tid);
		}
		
		// Second full-table scan
		for(int tid=0;tid<table.numTuples;tid++) {
			check_query_2(tid);
		}
	}

	class UncommittedReads{
		final int num_executions, tid, modified_by;
		
		public UncommittedReads(int num_executions, int tid, int modified_by) {
			this.tid = tid;
			this.num_executions = num_executions;
			this.modified_by = modified_by;
		}
		public String toString() {
			return "Seeing non comitted values of task " + modified_by + " at " + tid;
		}
	}
	
	class NonRepeatableReads{
		final int num_executions, tid;
		
		public NonRepeatableReads(int num_executions, int tid) {
			this.tid = tid;
			this.num_executions = num_executions;
		}
		public String toString() {
			return "Found non-repeatable read at "+tid;
		}
	}

	@Override
	public boolean rollback() {
		if(!myWriteLocks.isEmpty()) {
			System.err.println("rollback(): Readers should not holds write locks");
		}
		for(int tid_locked : myReadLocks) {
			this.table.releaseReadLock(tid_locked);
		}
		return true;
	}
}

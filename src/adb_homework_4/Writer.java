package adb_homework_4;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * This is simply a task attempting to hold many write locks for long time and updating major parts of the database.
 * @author Martin Schaeler martin.schaeler@kit.edu
 *
 *# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in
# all copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
# THE SOFTWARE.
 */
public class Writer extends Transaction  {
	final int task;
	/**
	 * Contains the id's of the tuples that shall be updated.
	 * (1) The id's must not be ordered. 
	 * (2) The id's must not contain duplicates. Otherwise, we will lock the table multiple times.
	 */
	final int[] ids_to_update;
	/** Indicates whether the results of this transaction should be visible already. Is only used for checking by the reader.*/
	final public AtomicBoolean comitted = new AtomicBoolean(false); 
	final LockingTable table;
	/** beforeImages.get(i) belongs to ids_to_update[i]. */
	final ArrayList<double[]> beforeImages= new ArrayList<double[]>();
	/** The values written by the last attempt and the position in the commit order. Used by LockingTable.verify() only. */
	final double[] writtenValues;
	int commitNumber = -1;
	/** Number of updates in the current attempt. Read by other threads to choose a victim. */
	private volatile int updatesDone = 0;
	
	/**
	 * 
	 * @param id - some unique id
	 * @param t  - which table to we write to?
	 */
	public Writer(int id, LockingTable t){
		this.task  = id;
		this.table = t;
		this.ids_to_update = new int[LockingTable.numQueriesPerTask];
		this.writtenValues = new double[ids_to_update.length];
		getTuplesForUpdate();
	}
	
	/**
	 * (1) The id's must not be ordered. 
	 * (2) The id's must not contain duplicates. Otherwise, we will lock the table multiple times.
	 */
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
			commitNumber = table.commitOrder.getAndIncrement();
			comitted.set(true);			// Needs to done before the locks are released
			table.releaseTableLock();	// (3) Release the exclusive lock
		}else if(table.isolationLevel == LockingTable.REPEATABLE_READ) {
			if(!execute()) return;		// only if the experiment was cancelled
		}else if(table.isolationLevel == LockingTable.READ_COMMITED) {
			if(!execute()) return;		// both levels keep the write locks until commit
		}else if(table.isolationLevel == LockingTable.READ_UN_COMMITED) {
			update();
			commitNumber = table.commitOrder.getAndIncrement();
			comitted.set(true);
		}else{
			System.err.println("ISOLATION_LEVEL="+table.isolationLevel+" currently not supported.");
			return;
		}
		
		int finisher;
		synchronized(table) {//the last writer has to set the time before the main thread sees that all are done
			table.writersDoneTime = System.nanoTime();
			finisher = table.tasksFinished.incrementAndGet();
		}
		if(LockingTable.verbose) System.out.println("Done task "+task+". I am finisher number "+finisher);
	}

	/**
	 * Repeats the transaction until it commits. 
	 * @return false if the experiment was cancelled
	 */
	private boolean execute() {
		newTransaction(table);// keep the timestamp when restarting
		while(!table.stopped) {
			begin_of_transaction();
			beforeImages.clear();
			updatesDone = 0;
			try {
				if(LockingTable.strategy == Strategy.ATOMIC_LOCKS) {
					lockAll();
				}
				for(int i=0;i<ids_to_update.length;i++) {
					if(LockingTable.strategy != Strategy.ATOMIC_LOCKS) {
						table.getWriteLock(ids_to_update[i], this);// throws TransactionAborted
					}
					write(i);
				}
				if(!tryCommit()) throw TransactionAborted.INSTANCE;
			} catch(TransactionAborted e) {
				rollback();
				if(!table.stopped) {
					aborts++;
					table.writerAborts.incrementAndGet();
					LockingTable.sleepBeforeRestart();
				}
				continue;
			}
			commitNumber = table.commitOrder.getAndIncrement();
			comitted.set(true);	// Needs to done before the locks are released
			for(int tid : ids_to_update) {
				table.releaseWriteLock(tid);
			}
			return true;
		}
		return false;
	}
	
	private void write(final int i) {
		double new_value = table.rand.nextDouble()*table.maxValue;//some hopefully different value
		writtenValues[i] = new_value;
		beforeImages.add(table.update(ids_to_update[i],task,new_value));
		updatesDone = i+1;
	}
	
	/**
	 * Task 3: atomic growing phase. Either we get all locks without waiting, or we release all of them, wait and try again. 
	 */
	private void lockAll() {
		int first = -1;// tuple which was missing in the last attempt (WAIT_FOR_LOCK only)
		for(int attempt=1;;attempt++) {
			if(table.stopped) throw TransactionAborted.INSTANCE;
			if(first != -1) {
				table.waitForWriteLock(first, this);// the only wait, and we hold no lock here
			}
			int missing = -1;
			for(int tid : ids_to_update) {
				if(tid != first && !table.tryWriteLock(tid, this)) {
					missing = tid;
					break;
				}
			}
			if(missing == -1) return;// got all of them
			
			for(int tid : myWriteLocks) {
				table.releaseWriteLock(tid);
			}
			myWriteLocks.clear();
			table.lockRetries.incrementAndGet();
			if(LockingTable.waitStrategy == WaitStrategy.WAIT_FOR_LOCK) {
				first = missing;
			}else{
				LockingTable.sleep(LockingTable.waitStrategy.sleepMs(attempt));
			}
		}
	}
	
	/**
	 * Called if table.isolationLevel == LockingTable.USE_TABLE_LOCKS (after getting the table lock), or in case no locks are use at all (table.isolationLevel == LockingTable.READ_UN_COMMITED). 
	 */
	private void update() {
		for(int i=0;i<ids_to_update.length;i++) {
			write(i);
		}
	}
	
	public String toString() {
		return "Task "+task +" updating "+ ( (ids_to_update.length < 10 ) ? Arrays.toString(ids_to_update) : "["+ids_to_update[0]+", "+ids_to_update[1]+", "+ids_to_update[2]+", ... ");
	}

	@Override
	double workDoneMs() {
		return updatesDone * (double) LockingTable.ADDITIONAL_WRITE_COST;
	}

	/** (1) Restore all before images, (2) then release the locks. In between, nobody else can see the tuples. */
	@Override
	public boolean rollback() {
		for(int i=0;i<this.beforeImages.size();i++) {
			this.table.restoreOldTupleValues(beforeImages.get(i), ids_to_update[i]);
		}
		for(int tid : myWriteLocks) {
			this.table.releaseWriteLock(tid);
		}
		beforeImages.clear();
		myWriteLocks.clear();
		isRolledBack.set(true);
		return true;
	}
}

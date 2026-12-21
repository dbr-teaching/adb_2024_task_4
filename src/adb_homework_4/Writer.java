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
	final ArrayList<double[]> beforeImages= new ArrayList<double[]>();

	/**
	 *
	 * @param id - some unique id
	 * @param t  - which table to we write to?
	 */
	public Writer(int id, LockingTable t){
		this.task  = id;
		this.table = t;
		this.ids_to_update = new int[LockingTable.numQueriesPerTask];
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
		while (true) {
			begin_of_transaction();
			comitted.set(false);
			beforeImages.clear();

			if(table.isolationLevel == LockingTable.USE_TABLE_LOCKS) {
				table.getTableLock();
				update();
				comitted.set(true);
				table.releaseTableLock();
			}else if(table.isolationLevel == LockingTable.REPEATABLE_READ) {
				if (LockingTable.deadlockHandling == LockingTable.ATOMIC_LOCK) {
					update_atomic_lock();
				} else {
					update_repeatable_read();
				}
			}else if(table.isolationLevel == LockingTable.READ_COMMITED) {
				update_read_commited();
			}else if(table.isolationLevel == LockingTable.READ_UN_COMMITED) {
				update();
				comitted.set(true);
			}else{
				System.err.println("ISOLATION_LEVEL="+table.isolationLevel+" currently not supported.");
				return;
			}

			if (abortRequested && !comitted.get()) {
				rollback();
				continue;
			}
			break;
		}
		System.out.println("Done task "+task+". I am finisher number "+table.tasksFinished.incrementAndGet());
	}

	void update_atomic_lock() {
		int attempt = 0;
		while (true) {
			boolean acquiredAll = true;
			for (int tid : ids_to_update) {
				if (!table.tryGetWriteLock(tid, this)) {
					acquiredAll = false;
					break;
				}
			}
			if (acquiredAll) break;
			for (int tid : myWriteLocks) {
				table.releaseWriteLock(tid);
			}
			myWriteLocks.clear();
			sleepBeforeRetry(attempt++);
		}
		for (int tid : ids_to_update) {
			double new_value = table.rand.nextDouble() * table.maxValue;
			beforeImages.add(table.update(tid, task, new_value));
		}
		comitted.set(true);
		for (int tid : ids_to_update) {
			table.releaseWriteLock(tid);
		}
		myWriteLocks.clear();
		beforeImages.clear();
	}

	private void sleepBeforeRetry(int attempt) {
		if (LockingTable.waitStrategy == LockingTable.WAIT_NO_SLEEP) {
			return;
		}
		long ms;
		if (LockingTable.waitStrategy == LockingTable.WAIT_FIXED) {
			ms = 50;
		} else if (LockingTable.waitStrategy == LockingTable.WAIT_BACKOFF) {
			ms = Math.min(200, 10L << Math.min(attempt, 4));
		} else {
			ms = 10 + (long) (Math.random() * 90);
		}
		try {
			Thread.sleep(ms);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	void update_repeatable_read() {
		for(int tid : ids_to_update) {
			table.getWriteLock(tid, this);
			if (abortRequested) return;
			double new_value = table.rand.nextDouble()*table.maxValue;
			beforeImages.add(table.update(tid,task,new_value));
			if (abortRequested) return;
		}
		if (abortRequested) return;
		comitted.set(true);
		for(int tid : ids_to_update) {
			table.releaseWriteLock(tid);
		}
		myWriteLocks.clear();
		beforeImages.clear();
		table.waitingGraph.removeTransaction(this);
	}

	void update_read_commited() {
		for(int tid : ids_to_update) {
			table.getWriteLock(tid, this);
			double new_value = table.rand.nextDouble()*table.maxValue;//some hopefully different value
			table.update(tid,task,new_value);
		}
		comitted.set(true);	// Needs to done before first lock is released
		for(int tid : ids_to_update) {
			table.releaseWriteLock(tid);
		}
	}

	/**
	 * Called if table.isolationLevel == LockingTable.USE_TABLE_LOCKS (after getting the table lock), or in case no locks are use at all (table.isolationLevel == LockingTable.READ_UN_COMMITED).
	 */
	private void update() {
		for(int tid : ids_to_update) {
			double new_value = table.rand.nextDouble()*table.maxValue;//some hopefully different value
			table.update(tid,task,new_value);
		}
	}

	public String toString() {
		return "Task "+task +" updating "+ ( (ids_to_update.length < 10 ) ? Arrays.toString(ids_to_update) : "["+ids_to_update[0]+", "+ids_to_update[1]+", "+ids_to_update[2]+", ... ");
	}
	@Override
	public boolean rollback() {
		comitted.set(false);
		for (int i = 0; i < beforeImages.size(); i++) {
			table.restoreOldTupleValues(beforeImages.get(i), myWriteLocks.get(i));
		}
		for (int tid : myWriteLocks) {
			table.releaseWriteLock(tid);
		}
		beforeImages.clear();
		myWriteLocks.clear();
		table.waitingGraph.removeTransaction(this);
		abortCount.incrementAndGet();
		isRolledBack.set(true);
		return true;
	}
}

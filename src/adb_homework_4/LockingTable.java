package adb_homework_4;

import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * 
 * @author Martin Schaeler martin.schaeler@kit.edu
 * 
# Permission is hereby granted, free of charge, to any person obtaining a copy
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
	static long ADDITIONAL_WRITE_COST = 10;
	
	static long seed = 123456;
	private final long SEED = seed;
	Random rand = new Random(SEED);
	static int defaultNumTuples = 5*THOUSAND*THOUSAND;
	final int numTuples = defaultNumTuples;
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
	
	/******************* Begin configuration of Homework 4. Set it before creating LockingTable ********************/
	/** How to deal with deadlocks (Task 1-4). */
	static Strategy strategy = Strategy.NONE;
	/** Task 3: what to do if we do not get all locks. */
	static WaitStrategy waitStrategy = WaitStrategy.WAIT_FOR_LOCK;
	/** Task 4: a transaction looks for a deadlock each time it waited that long for the same tuple. */
	static long detectionTimeoutMs = 10;
	/** Task 4: whom to abort. */
	static WaitsForGraph.VictimPolicy victimPolicy = WaitsForGraph.VictimPolicy.LEAST_WORK;
	/** Tasks 2 (PREFER_YOUNG) and 4: a transaction aborted that often is preferred from then on. Avoids starvation. */
	static int maxAborts = 3;
	/** Give up after that time. Only relevant for experiments that starve. */
	static long maxRunTimeMs = 120*THOUSAND;
	/** Print progress on the console? */
	static boolean verbose = true;
	/** A waiting transaction checks that often whether it shall abort. */
	private static final long POLL_MS = 1;
	
	/******************* Begin statistics ********************/
	/** Logical clock for the transaction timestamps. */
	final AtomicLong clock = new AtomicLong();
	/** Gives the commit order of the writers. Drawn while holding all locks. */
	final AtomicInteger commitOrder = new AtomicInteger();
	final AtomicInteger writerAborts = new AtomicInteger();
	final AtomicInteger readerAborts = new AtomicInteger();
	/** Task 3: number of failed attempts to get all locks. */
	final AtomicInteger lockRetries = new AtomicInteger();
	/** Task 4: number of resolved deadlocks. */
	final AtomicInteger deadlocks = new AtomicInteger();
	/** Task 1: the first deadlock found, or null. */
	volatile String deadlockFound = null;
	/** Set if the experiment is cancelled: deadlock in Task 1 or time out. */
	volatile boolean stopped = false;
	volatile long startTime, writersDoneTime;
	Reader reader;
	
	/******************* Begin Table and pseudo schema ********************/
	/**
	 * tableData[tid] gives me the tid'th tuple.
	 * Each tuple has three attributes. You can access them via:  table_data[tid][data_id] etc.
	 */
	private double[][] tableData;
	/**  Attribute offset of DATA_ID in tuple, i.e., use tuple[DATA_ID]	 */
	static final int DATA_ID 		= 0;
	/**  Attribute offset of DATA_VALUE in tuple, i.e., use tuple[DATA_VALUE]	 */
	static final int DATA_VALUE 	= 1;
	/**  Attribute offset of MODIFIED_BY in tuple, i.e., use tuple[MODIFIED_BY]	 */
	static final int MODIFIED_BY 	= 2;
	
	/******************* Begin SQL isolation levels ********************/
	
	/** Definition according to SQL standard: No Islation */
	static final int READ_UN_COMMITED	= 0;
	/** Definition according to SQL standard:  Nonrepeatable reads and phantom reads possible*/
	static final int READ_COMMITED	 	= READ_UN_COMMITED+1;
	/** Definition according to SQL standard phantom reads possible*/
	static final int REPEATABLE_READ	= READ_COMMITED+1;
	/** enforce serial execution: no anomaly possible */
	static final int USE_TABLE_LOCKS 	= REPEATABLE_READ+1;

	final int isolationLevel;
	static final String[] LOCK_LEVEL_NAMES = {"READ_UN_COMMITED",  "READ_COMMITED" , "REPEATABLE_READ" , "SERIAL"};
	//static final long ADDTIONAL_QUERY_COST = 1;//For Thread.sleep()
	
	/******************* Begin locking stuff ********************/
	
	/** Read/Write lock for each tuple. Use functions getReadLock(), getWriteLock, releaseReadLock, releaseWriteLock */
	private final Semaphore rowLocks[];
	/** Table lock for serial execution. */
	private final Semaphore table_lock = new Semaphore(1, true);//only one Table can access, FIFO guarantee.
	/** Which Writer has the write lock of a tuple. Set after getting the lock and removed before releasing it. */
	private final AtomicReferenceArray<Transaction> writeLockHolder;
	private final WaitsForGraph waitsForGraph = new WaitsForGraph(this);
	long TIME_OUT = 5;//seconds
	
	public LockingTable(final int isolation_level){
		if(verbose) System.out.println("Creating Table with isolation level "+LOCK_LEVEL_NAMES[isolation_level] +" with "+numTuples+" tuples");
		this.isolationLevel = isolation_level;
		this.tasksFinished 	= new AtomicInteger(0);
		this.myWriter 		= new Writer[numTasks];
		
		this.tableData 		= new double[numTuples][3];	//three attributes
		this.rowLocks 		= new Semaphore[numTuples];	//one for each tuple
		
		this.writeLockHolder = new AtomicReferenceArray<Transaction>(numTuples);
		
		if(verbose) System.out.print("Creating DB ");
		//insert data and prepare locks
		for(int i=0;i<numTuples;i++){
			this.tableData[i][DATA_ID] 		= i;							//set key 
			this.tableData[i][DATA_VALUE] 	= rand.nextDouble()*maxValue;	//some value
			this.tableData[i][MODIFIED_BY] 	= NOT_MODIFIED;					//no one modified me
			
			//also create locking stuff
			this.rowLocks[i] = new Semaphore(numTasks, true);//they all can read concurrently requiring one permit. A write, however, requires *all* permits.
		}
		if(verbose) System.out.println("[DONE]");
	}
	
	void startWriters(ThreadPoolExecutor executor) {
		//start them
		for(Writer task : myWriter) {
			if(verbose) System.out.println("Starting "+task);
			executor.execute((Runnable) task);
		}
		executor.shutdown();
	}
	
	/**
	 * Call this to start the experiment.
	 */
	public void run() {		
		if(runReader==false && verbose) {
			System.out.println("Not running reader");
		}
		if(runWriter==false && verbose) {
			System.out.println("Not running writers");
		}		
		//Create the writers before starting the reader, because it accesses myWriter
		for(int i=0;i<numTasks;i++) {
			myWriter[i] = new Writer(i, this); 
		}
		//Execute tasks
		//One thread more than writers. Otherwise, the reader blocks one writer (and for numTasks=1 nothing ever finishes).
		ThreadPoolExecutor executor = 
				  (ThreadPoolExecutor) Executors.newFixedThreadPool(numTasks+1);
		
		startTime = System.nanoTime();
		if(runReader) {
			reader = new Reader(this);   
			executor.execute((Runnable) reader);
		}
		
		if(runWriter) {
			startWriters(executor);
		}
		
		//wait for the tasks to finish
		while(!executor.isTerminated()) {
			try {
				Thread.sleep(10);
			} catch (InterruptedException e) {
				e.printStackTrace();
			}
			if(System.nanoTime()-startTime > maxRunTimeMs*1000000L) {
				stopped = true;
			}
		}
		if(verbose) {
			if(deadlockFound != null) System.out.println("DEADLOCK: "+deadlockFound);
			System.out.println("[DONE] Task execution after roughly "+writerTimeMs()+" ms finished: "+tasksFinished+" of "+numTasks
				+". Aborts of writers: "+writerAborts+", aborts of reader: "+readerAborts);
		}
	}
	
	/** @return time until the last writer was done or until the experiment was cancelled */
	long writerTimeMs() {
		long end = (tasksFinished.get()==numTasks) ? writersDoneTime : System.nanoTime();
		return (end-startTime)/1000000L;
	}
	
	public static void main(String[] args){
		//Config the infrastructure
		int isolation_level;
		//isolation_level = USE_TABLE_LOCKS;
		isolation_level = REPEATABLE_READ;
		//isolation_level = READ_COMMITED;
		//isolation_level = READ_UN_COMMITED;
		LockingTable.numTasks = 10;// On my machine 10 tasks is enough plenty of deadlocks for REPEATABLE_READ isolation level. XXX-set it before creating LockingTable
		
		//LockingTable.strategy = Strategy.NONE;			// Task 1
		//LockingTable.strategy = Strategy.PREFER_OLD;		// Task 2, variant 1
		//LockingTable.strategy = Strategy.PREFER_YOUNG;	// Task 2, variant 2
		//LockingTable.strategy = Strategy.ATOMIC_LOCKS;	// Task 3
		LockingTable.strategy = Strategy.DETECTION;			// Task 4
		
		//Create DB
		LockingTable b = new LockingTable(isolation_level);

		//Parameters relevant for experimentation
		//b.run_reader = false;//set it to true if you want only writers to start.
		b.run();
	}

	/**
	 * Only for reading. Do not modify the tuple. 
	 * It will be visible in the table without any isolation level guarantees. 
	 * For writing to a tuple call update();
	 * @param tid
	 * @return
	 */
	public double[] getTuple(final int tid) {
		return this.tableData[tid];
	}

	/**
	 * Use this method to update a tuple. It sleeps after the actual write to emulate that writing usually is costly.
	 * @param tid
	 * @param task
	 * @param new_value
	 * @return before image of the modified tuple
	 */
	public double[] update(final int tid, final int task, final double new_value) {
		double[] tuple = this.tableData[tid];
		double[] beforeImage = new double[tuple.length]; 
		System.arraycopy(tuple, 0, beforeImage, 0, tuple.length);//copy tuple into beforeImage
		tuple[MODIFIED_BY] = task;
		tuple[DATA_VALUE]  = new_value;
		if(ADDITIONAL_WRITE_COST > 0) try {
			Thread.sleep(ADDITIONAL_WRITE_COST);
		} catch (InterruptedException e) {
			e.printStackTrace();
		}
		return beforeImage;
	}
	
	/**
	 * Call this in rollback to restore the old values of a tuple. 
	 * Note, we assume that you hold a write lock on this tuple, or no locking is required. 
	 * @param beforeImage
	 * @param tid
	 */
	public void restoreOldTupleValues(double[] beforeImage, int tid) {
		double[] tuple = this.tableData[tid];
		System.arraycopy(beforeImage, 0, tuple, 0, tuple.length);//copy beforeImage into tuple
	}
	
	/**
	 * Exclusively lock the table. Do not forget to release this lock. There is no check for row locks. So, do not mix the isolation levels.
	 */
	public void getTableLock() {
		this.table_lock.acquireUninterruptibly();
	}
	
	public void releaseTableLock() {
		this.table_lock.release();
	}
	
	/**
	 * Get a non exclusive lock on this tuple. It uses one permit of the Semaphore. 
	 * @param tid
	 * @throws TransactionAborted if t was aborted while waiting
	 */
	public void getReadLock(final int tid, Transaction t){
		acquire(tid, 1, t);
		t.readLockGranted(tid);
	}
	
	/**
	 * Get an exclusive lock, by using all permits.
	 * @param tid
	 * @throws TransactionAborted if t was aborted while waiting
	 */
	public void getWriteLock(final int tid,  Transaction t){
		acquire(tid, numTasks, t);
		writeLockHolder.set(tid, t);
		t.writeLockGranted(tid);
	}
	
	/**
	 * Task 3: get an exclusive lock only if this is possible without waiting. 
	 */
	boolean tryWriteLock(final int tid, Transaction t) {
		if(!tryAcquireNow(rowLocks[tid], numTasks)) return false;
		writeLockHolder.set(tid, t);
		t.writeLockGranted(tid);
		return true;
	}
	
	/** In contrast to Semaphore.tryAcquire() this one does not overtake threads which are already waiting. */
	private static boolean tryAcquireNow(Semaphore s, int permits) {
		try {
			return s.tryAcquire(permits, 0, TimeUnit.MILLISECONDS);
		} catch (InterruptedException e) {
			throw new IllegalStateException("We never interrupt threads", e);
		}
	}
	
	/** The common part of all lock requests: wait for the lock and let the strategy resolve conflicts. */
	private void acquire(final int tid, final int permits, final Transaction t) {
		t.checkAborted();
		final Semaphore s = this.rowLocks[tid];
		if(tryAcquireNow(s, permits)) return;
		
		//We have to wait: draw the edge in the waits-for graph
		t.waitNumber++;
		t.waitsForTuple = tid;
		try {
			final long begin = System.nanoTime();
			long nextDetection = begin + detectionTimeoutMs*1000000L;
			long nextMessage   = begin + TIME_OUT*1000000000L;
			do {
				if(stopped) throw TransactionAborted.INSTANCE;
				t.checkAborted();
				if(strategy == Strategy.PREFER_OLD || strategy == Strategy.PREFER_YOUNG) {
					abortHolderIfLessImportant(tid, t);
				}else if(System.nanoTime() >= nextDetection) {
					if(strategy == Strategy.DETECTION) {
						waitsForGraph.resolveDeadlock(t);
						t.checkAborted();//maybe we are the victim
					}else if(strategy == Strategy.NONE) {
						reportDeadlock(t);
					}
					nextDetection = System.nanoTime() + detectionTimeoutMs*1000000L;
				}
				if(verbose && System.nanoTime() >= nextMessage) {
					System.out.println(t.toString()+" Waiting for lock of tuple "+tid+ " Deadlock?");
					nextMessage += TIME_OUT*1000000000L;
				}
			} while(!s.tryAcquire(permits, POLL_MS, TimeUnit.MILLISECONDS));
		} catch (InterruptedException e) {
			throw new IllegalStateException("We never interrupt threads", e);
		} finally {
			t.waitsForTuple = -1;//remove the edge: we got the lock or we abort
		}
	}
	
	/**
	 * Task 2. Order is important: (1) read the status of the holder, (2) check that it holds the lock and compare priorities, 
	 * (3) request the abort for the status of step 1. So we never abort a later attempt by mistake.
	 */
	private void abortHolderIfLessImportant(final int tid, final Transaction t) {
		Transaction holder = getHolder(tid);
		if(holder == null || holder == t) return;//lock is just handed over. We try again in POLL_MS
		long status = holder.status.get();
		if(getHolder(tid) == holder && holder.priority < t.priority) {
			holder.requestAbort(status);
		}
	}
	
	/** Task 1: there is no strategy to resolve the deadlock, so we stop the experiment. */
	private void reportDeadlock(final Transaction t) {
		String cycle = waitsForGraph.describeCycle(t);
		if(cycle != null) {
			synchronized(this) {
				if(deadlockFound == null) deadlockFound = cycle;
			}
			stopped = true;
		}
	}
	
	/** @return the transaction that has locked the tuple. null if it is not locked or if the lock is just handed over. */
	Transaction getHolder(final int tid) {
		Transaction writer = writeLockHolder.get(tid);
		if(writer != null) return writer;
		Reader r = this.reader;
		return (r != null && r.holdsReadLock(tid)) ? r : null;
	}
	
	/** Task 3: wait for a single lock while holding no other lock. */
	void waitForWriteLock(final int tid, Transaction t) {
		getWriteLock(tid, t);
	}
	
	/** Sleep a short random time before a transaction is restarted. */
	static void sleepBeforeRestart() {
		sleep(ThreadLocalRandom.current().nextLong(1, 6));
	}
	
	static void sleep(long ms) {
		try {
			Thread.sleep(ms);
		} catch (InterruptedException e) {
			throw new IllegalStateException("We never interrupt threads", e);
		}
	}
	
	/**
	 * Release a non exclusive lock on this tuple.
	 * @param tid
	 */
	public void releaseReadLock(final int tid){
		this.rowLocks[tid].release();
	}
	
	/**
	 * Release an exclusive lock, by giving back all permits.
	 * @param tid
	 */
	public void releaseWriteLock(final int tid){
		this.writeLockHolder.set(tid, null);//before the release. Afterwards the tuple may already belong to someone else.
		this.rowLocks[tid].release(numTasks);
	}
	
	/**
	 * Checks the table after all tasks are done: 
	 * (1) all locks are released, (2) each tuple contains the value of the last committed writer or its original value.
	 * @return number of errors
	 */
	int verify() {
		int errors = 0;
		//Expected content: replay the committed writers in commit order
		Random r = new Random(SEED);
		double[] value = new double[numTuples];
		int[] modifiedBy = new int[numTuples];
		for(int tid=0;tid<numTuples;tid++) {
			value[tid] = r.nextDouble()*maxValue;
			modifiedBy[tid] = NOT_MODIFIED;
		}
		Writer[] serial = new Writer[numTasks];
		for(Writer w : myWriter) {
			if(w.comitted.get()) serial[w.commitNumber] = w;
		}
		for(Writer w : serial) {
			if(w == null) continue;
			for(int i=0;i<w.ids_to_update.length;i++) {
				value[w.ids_to_update[i]] = w.writtenValues[i];
				modifiedBy[w.ids_to_update[i]] = w.task;
			}
		}
		for(int tid=0;tid<numTuples;tid++) {
			if(rowLocks[tid].availablePermits() != numTasks || writeLockHolder.get(tid) != null) errors++;
			if(tableData[tid][DATA_VALUE] != value[tid] || tableData[tid][MODIFIED_BY] != modifiedBy[tid]) errors++;
		}
		return errors;
	}
}

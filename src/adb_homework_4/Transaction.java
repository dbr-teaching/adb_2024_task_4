package adb_homework_4;

import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Extends Java's runnable Interface with an additional rollback() method. And other stuff you need to manage transactions and avoid or release deadlocks.
 * 
 * For deadlock detection the Transaction should known what locks the hold, and what type they are.
 * 
 * Life cycle of one attempt: ACTIVE -> COMMITTED, or ACTIVE -> ABORT_REQUESTED -> rollback() -> next attempt.
 * Both transitions out of ACTIVE are a compare-and-set on the same variable, so exactly one of them wins.
 * @author b1074672
 *
 */
public abstract class  Transaction implements Runnable{
	/** Phases of an attempt. Stored in the two lowest bits of status. */
	static final int ACTIVE = 0, ABORT_REQUESTED = 1, COMMITTED = 2;
	/** 
	 * Base priority of transactions that were aborted too often under PREFER_YOUNG. Larger than any timestamp, so they win against all others. 
	 * Among themselves the *oldest* wins. With "youngest wins" the Reader, which starts new transactions all the time, would starve the Writers.
	 */
	private static final long BOOST = 1L << 40;

	/**
	 * In this list you should manage all the read locks the transaction currently holds.
	 */
	ArrayList<Integer> myReadLocks = new ArrayList<Integer>();
	/**
	 * In this list you should manage all the write locks the transaction currently holds.
	 */
	ArrayList<Integer> myWriteLocks = new ArrayList<Integer>();
	/**
	 * true should indicate that the transaction was rolled back and thus needs t be started again.
	 */
	AtomicBoolean isRolledBack = new AtomicBoolean(false);

	/** attempt number * 4 + phase. The attempt number protects a restarted transaction against late abort requests for its previous attempt. */
	final AtomicLong status = new AtomicLong(COMMITTED);
	/** Start time (logical clock). Is kept over restarts. Small = old. */
	volatile long timestamp;
	/** Used by Task 2 only. The larger one may abort the smaller one. Unique and constant during an attempt. */
	volatile long priority;
	/** How often this transaction was aborted since it got its timestamp. */
	volatile int aborts = 0;

	/** Outgoing edge of this node in the waits-for graph: the tuple we are waiting for, or -1. */
	volatile int waitsForTuple = -1;
	/** Incremented whenever a wait begins, so that two different waits are never confused. */
	volatile long waitNumber = 0;

	/** Call this once per transaction, but not again when it is restarted after an abort. */
	void newTransaction(LockingTable table) {
		this.timestamp = table.clock.incrementAndGet();
		this.aborts = 0;
	}

	/** Starts the next attempt. */
	public boolean begin_of_transaction() {
		//clear just in case there are locks remaining from last execution attemp
		myReadLocks.clear();
		myWriteLocks.clear();
		isRolledBack.set(false);
		if(LockingTable.strategy == Strategy.PREFER_YOUNG) {
			boolean boosted = aborts >= LockingTable.maxAborts;
			priority = boosted ? BOOST - timestamp : timestamp;
		}else{
			priority = -timestamp;
		}
		status.set(((status.get() >> 2) + 1) << 2 | ACTIVE);//last step: from now on others can abort us
		return true;
	}

	static int phase(long status) {
		return (int) (status & 3);
	}

	/**
	 * Lazy cancellation as in ToyExample: we only set a flag. The victim does the rollback itself.
	 * @param observedStatus the status seen when deciding to abort. If it changed since then, the request has no effect.
	 * @return true if this call aborted the transaction
	 */
	boolean requestAbort(long observedStatus) {
		return phase(observedStatus) == ACTIVE && status.compareAndSet(observedStatus, observedStatus + ABORT_REQUESTED);
	}

	/** @return true if we may commit. From then on nobody can abort us. false: somebody was faster and we have to roll back. */
	boolean tryCommit() {
		long s = status.get();
		return phase(s) == ACTIVE && status.compareAndSet(s, s + COMMITTED);
	}

	void checkAborted() {
		if(phase(status.get()) == ABORT_REQUESTED) {
			throw TransactionAborted.INSTANCE;
		}
	}

	/** Rough estimate of the work (in ms) that is lost if this transaction is aborted now. */
	abstract double workDoneMs();
	
	public ArrayList<Integer> myReadLocks() {
		return this.myReadLocks;
	}

	public ArrayList<Integer> myWriteLocks() {
		return this.myWriteLocks;
	}
	
	public abstract boolean rollback();
	
	/**
	 * If you do not change the LockingTable implementation, this method ensures that all the read locks you acquire are stored.
	 * @param id
	 */
	public void readLockGranted(final int id){
		myReadLocks.add(id);
	}
	/**
	 * If you do not change the LockingTable implementation, this method ensures that all the read locks you acquire are stored.
	 * @param id
	 */
	public void writeLockGranted(final int id){
		myWriteLocks.add(id);
	}
	
	public boolean isRolledBack() {
		return this.isRolledBack.get();
	}
	
}

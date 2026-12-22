package adb_homework_4;

import java.util.ArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.IntConsumer;

/**
 * Extends Java's runnable Interface with an additional rollback() method. And other stuff you need to manage transactions and avoid or release deadlocks.
 *
 * For deadlock detection the Transaction should known what locks the hold, and what type they are.
 *
 * What a transaction knows in addition to the starter code:
 * <ul>
 * <li>a timestamp (age) that is used by the deadlock prevention strategies and as tie breaker for victim selection,</li>
 * <li>an abort flag that others set to ask the transaction to abort (lazy cancellation),</li>
 * <li>how often the current logical transaction has been aborted (starvation avoidance),</li>
 * <li>its read locks as a bit set. A full table scan holds millions of read locks, so a list of boxed Integers does not scale.
 *     Other threads can ask {@link #holdsReadLock(int)} to find out who blocks them.</li>
 * </ul>
 * @author b1074672
 *
 */
public abstract class  Transaction implements Runnable{
	/** Logical clock handing out timestamps. Smaller means older. */
	static final AtomicLong CLOCK = new AtomicLong();
	/** YOUNG_FAVORED: timestamps from this value on belong to transactions that were aborted too often. */
	static final long ESCALATED = 1L<<40;
	static final int STARVATION_LIMIT = 4;

	final LockingTable table;

	/**
	 * In this list you should manage all the write locks the transaction currently holds.
	 * Index i belongs to index i of the before images of a Writer.
	 */
	ArrayList<Integer> myWriteLocks = new ArrayList<Integer>();
	/** Number of write locks held. Volatile copy of myWriteLocks.size(), such that other threads may read it. */
	volatile int writeLockCount = 0;
	/** All read locks the transaction currently holds. Lazily allocated, since writers do not need it. */
	private volatile ReadLockSet myReadLocks;

	/**
	 * true should indicate that the transaction was rolled back and thus needs t be started again.
	 */
	AtomicBoolean isRolledBack = new AtomicBoolean(false);
	/** Set by somebody else (wound or deadlock resolution) to request that this transaction aborts. */
	final AtomicBoolean abortRequested = new AtomicBoolean(false);
	/** Age of the transaction. Smaller = older. Whether it survives a restart depends on the strategy, see beginAttempt(). */
	volatile long timestamp = -1;
	/** How often the current logical transaction was aborted so far. Reset when a new logical transaction starts. */
	volatile int abortCount = 0;

	protected Transaction(LockingTable table) {
		this.table = table;
	}

	public boolean begin_of_transaction() {
		return beginAttempt(false);
	}

	/**
	 * Starts an execution attempt.
	 * @param restart true if the logical transaction is re-executed after an abort, false if it is a new transaction.
	 */
	public boolean beginAttempt(boolean restart) {
		//clear just in case there are locks remaining from last execution attemp
		myWriteLocks.clear();
		writeLockCount = 0;
		if(myReadLocks != null) {
			myReadLocks.clear();
		}
		abortRequested.set(false);
		isRolledBack.set(false);

		switch(table.strategy) {
		case YOUNG_FAVORED:
			//A restarted transaction becomes the youngest one. It is the one who is favored, i.e., it is not aborted by the others that are older.
			//Starvation: if all restarted transactions become the youngest one in turn, they keep on aborting each other (livelock). Therefore, a transaction
			//that was aborted STARVATION_LIMIT times is escalated into a band of timestamps that is younger than all normal ones, and
			//keeps its (escalated) timestamp over further restarts. Only transactions escalated later can abort it, which can happen only finitely often.
			if(restart && timestamp >= ESCALATED) {
				//keep
			}else if(restart && abortCount >= STARVATION_LIMIT) {
				timestamp = ESCALATED + CLOCK.incrementAndGet();
			}else {
				timestamp = CLOCK.incrementAndGet();
			}
			break;
		default:
			//The age is kept. In OLD_FAVORED this is crucial for starvation freedom: a transaction becomes older and older and finally cannot be aborted anymore.
			if(!restart || timestamp < 0) {
				timestamp = CLOCK.incrementAndGet();
			}
		}
		if(!restart) {
			abortCount = 0;
		}
		table.graph.register(this);
		return true;
	}

	/** Must be called when the transaction committed or finished its rollback. */
	void endAttempt() {
		table.graph.unregister(this);
	}

	/** Called by the owning thread after a rollback caused by an abort. Sleeps randomly (exponentially growing) to avoid immediate re-collision. */
	void abortedAndRolledBack() {
		abortCount++;
		isRolledBack.set(true);
		endAttempt();
		long max = Math.min(1L << Math.min(abortCount, 6), 50);
		try {
			Thread.sleep(1 + ThreadLocalRandom.current().nextLong(max));
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	/** Ask this transaction to abort. It will do so at its next lock request. Safe to call from any thread. */
	void requestAbort() {
		abortRequested.set(true);
	}

	/** Checkpoint. Throws if somebody asked this transaction to abort. */
	void checkAbort() {
		if(abortRequested.get()) {
			throw new TransactionAbortedException();
		}
	}

	public ArrayList<Integer> myWriteLocks() {
		return this.myWriteLocks;
	}

	public int locksHeld() {
		ReadLockSet r = myReadLocks;
		return writeLockCount + (r == null ? 0 : r.size());
	}

	public abstract boolean rollback();

	/**
	 * If you do not change the LockingTable implementation, this method ensures that all the read locks you acquire are stored.
	 * @param id
	 */
	public void readLockGranted(final int id){
		ReadLockSet r = myReadLocks;
		if(r == null) {
			r = new ReadLockSet(table.numTuples);
			myReadLocks = r;
			table.registerReader(this);
		}
		r.add(id);
	}

	public void readLockReleased(final int id){
		ReadLockSet r = myReadLocks;
		if(r != null) {
			r.remove(id);
		}
	}

	/**
	 * If you do not change the LockingTable implementation, this method ensures that all the read locks you acquire are stored.
	 * @param id
	 */
	public void writeLockGranted(final int id){
		myWriteLocks.add(id);
		writeLockCount = myWriteLocks.size();
	}

	/** May be called by other threads: does this transaction currently hold a read lock on tuple id? */
	public boolean holdsReadLock(final int id) {
		ReadLockSet r = myReadLocks;
		return r != null && r.contains(id);
	}

	/** Release all read locks. Used during rollback and commit. */
	void releaseAllReadLocks() {
		final ReadLockSet r = myReadLocks;
		if(r != null) {
			r.forEach(tid -> table.releaseReadLockRaw(tid));
			r.clear();
		}
	}

	public boolean isRolledBack() {
		return this.isRolledBack.get();
	}

	/**
	 * Set of tuple ids as bit set that is safe to be read by other threads. There is only one writing thread (the owner).
	 */
	static final class ReadLockSet {
		private final AtomicLongArray bits;
		private volatile int size = 0;

		ReadLockSet(int numTuples){
			bits = new AtomicLongArray((numTuples+63)>>>6);
		}

		void add(int id) {
			final int w = id>>>6;
			final long m = 1L<<(id&63);
			long old = bits.get(w);
			if((old & m) == 0) {
				bits.set(w, old | m);
				size++;
			}
		}

		void remove(int id) {
			final int w = id>>>6;
			final long m = 1L<<(id&63);
			long old = bits.get(w);
			if((old & m) != 0) {
				bits.set(w, old & ~m);
				size--;
			}
		}

		boolean contains(int id) {
			return (bits.get(id>>>6) & (1L<<(id&63))) != 0;
		}

		int size() {
			return size;
		}

		void forEach(IntConsumer c) {
			for(int w=0; w<bits.length(); w++) {
				long v = bits.get(w);
				while(v != 0) {
					int b = Long.numberOfTrailingZeros(v);
					c.accept((w<<6)+b);
					v &= v-1;
				}
			}
		}

		void clear() {
			if(size != 0) {
				for(int w=0; w<bits.length(); w++) {
					bits.set(w, 0L);
				}
				size = 0;
			}
		}
	}
}

package adb_homework_4;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.Consumer;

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
	static final long ADDITIONAL_WRITE_COST = 10;
	
	Random rand = new Random(123456);
	/** Table size used for new tables. Only changed by the benchmark and the tests. */
	static int defaultNumTuples = 5*1000*1000;
	/** Print progress information? The benchmark switches this off. */
	static boolean verbose = true;
	int numTuples = defaultNumTuples;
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

	/**
	 * How are deadlocks dealt with (only relevant for the row locking isolation levels REPEATABLE_READ and READ_COMMITED)?
	 */
	enum Strategy {
		/** Task 1: nothing. Transactions wait for ever, the program only reports "Deadlock?". */
		NONE,
		/** Task 2.1: timestamp based prevention. Older transactions are favored: an older transaction needing a lock aborts the younger holder (wound-wait). */
		OLD_FAVORED,
		/** Task 2.2: timestamp based prevention. Younger transactions are favored: a younger transaction needing a lock aborts the older holder. */
		YOUNG_FAVORED,
		/** Task 3: writers acquire all their locks atomically (without ever waiting while holding a lock). */
		ATOMIC,
		/** Task 4: waits-for graph, cycle detection and victim selection. */
		DETECT
	}
	/** Task 3: what does a writer do if it could not get all locks? */
	enum Backoff {
		/** Sleep a constant time. */
		FIXED,
		/** Sleep a random time. */
		RANDOM,
		/** Sleep a random time whose upper bound doubles with every failure. */
		EXPONENTIAL,
		/** Do not poll: wait until the lock that caused the conflict is free, then retry. */
		WAIT_ON_CONFLICT
	}
	/** Set before run(). */
	Strategy strategy = Strategy.NONE;
	Backoff backoff = Backoff.WAIT_ON_CONFLICT;
	/** Parameter of the Backoff strategies in ms. */
	long backoffMs = 5;
	/** How often a waiting transaction re-checks its abort flag, the lock owners, and the waits-for graph. */
	static final long POLL_MS = 2;
	
	static final String[] LOCK_LEVEL_NAMES = {"READ_UN_COMMITED",  "READ_COMMITED" , "REPEATABLE_READ" , "SERIAL"};
	//static final long ADDTIONAL_QUERY_COST = 1;//For Thread.sleep()
	
	/******************* Begin locking stuff ********************/
	
	/** Read/Write lock for each tuple. Use functions getReadLock(), getWriteLock, releaseReadLock, releaseWriteLock */
	private final Semaphore rowLocks[];
	/** Table lock for serial execution. */
	private final Semaphore table_lock = new Semaphore(1, true);//only one Table can access, FIFO guarantee.
	long TIME_OUT = 5;//seconds
	/** Who currently owns the write lock of a tuple (null if nobody). Needed to find out who to wound / who to wait for. */
	private final AtomicReferenceArray<Transaction> writeOwner;
	/** All transactions that ever acquired a read lock. Needed to find out which readers block a writer. */
	private final CopyOnWriteArrayList<Transaction> readers = new CopyOnWriteArrayList<Transaction>();
	/** Nodes and edges of the waits-for graph. */
	final WaitsForGraph graph = new WaitsForGraph((t, tid) -> isHolder(t, tid));
	
	/******************* Begin statistics ********************/
	final AtomicInteger writerAborts = new AtomicInteger();
	final AtomicInteger readerAborts = new AtomicInteger();
	final AtomicInteger deadlocksResolved = new AtomicInteger();
	final AtomicInteger woundsIssued = new AtomicInteger();
	final AtomicInteger atomicRetries = new AtomicInteger();
	final AtomicInteger waitWarnings = new AtomicInteger();
	volatile long runStartNanos, writersStartNanos, writersDoneNanos = -1;
	/** Writers start this long after the reader. Experiments only: shows what happens if writers arrive while the reader holds many locks. */
	long writerStartDelayMs = 0;
	Reader reader;
	/** Called (with the write locks still held) when a writer commits. Used by the tests. */
	Consumer<Writer> commitListener = null;
	
	public LockingTable(final int isolation_level){
		if(verbose) System.out.println("Creating Table with isolation level "+LOCK_LEVEL_NAMES[isolation_level] +" with "+numTuples+" tuples");
		this.isolationLevel = isolation_level;
		this.tasksFinished 	= new AtomicInteger(0);
		this.myWriter 		= new Writer[numTasks];
		
		this.tableData 		= new double[numTuples][3];	//three attributes
		this.rowLocks 		= new Semaphore[numTuples];	//one for each tuple
		this.writeOwner		= new AtomicReferenceArray<Transaction>(numTuples);
		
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
		//create them
		for(int i=0;i<numTasks;i++) {
			myWriter[i] = new Writer(i, this); 
		}
	
		//start them
		for(Writer task : myWriter) {
			if(verbose) System.out.println("Starting "+task);
			executor.execute((Runnable) task);
		}
		executor.shutdown();
	}
	
	/**
	 * Call this to start the experiment.
	 * @return statistics of the run
	 */
	public RunStats run() {		
		if(runReader==false) {
			System.out.println("Not running reader");
		}
		if(runWriter==false) {
			System.out.println("Not running writers");
		}		
		//Execute tasks. One thread per writer plus one for the reader. (Starter code: numTasks threads for numTasks+1 tasks,
		//i.e., the last writer only started after another one finished, and a single writer never started at all.)
		ThreadPoolExecutor executor = 
				  (ThreadPoolExecutor) Executors.newFixedThreadPool(numTasks+1);
		
		runStartNanos = System.nanoTime();
		if(runReader) {
			Reader r = new Reader(this);   
			this.reader = r;
			executor.execute((Runnable) r);
		}
		
		if(runWriter) {
			if(writerStartDelayMs > 0) {
				try {
					Thread.sleep(writerStartDelayMs);
				} catch (InterruptedException e) {
					e.printStackTrace();
				}
			}
			writersStartNanos = System.nanoTime();
			startWriters(executor);
		}
		
		//wait for the tasks to finish
		while(!executor.isTerminated()) {
			try {
				Thread.sleep(10);
			} catch (InterruptedException e) {
				e.printStackTrace();
			}
		}
		RunStats stats = stats();
		if(verbose) System.out.println("[DONE] Task execution after roughly "+stats.totalMs+" ms finished: "+tasksFinished+" of "+numTasks
				+ " | writers needed "+stats.writeMs+" ms, reader finished "+stats.readerExecutions+" full executions");
		return stats;
	}
	
	/** Statistics of a (running or finished) experiment. */
	static class RunStats {
		/** Time until everything (including the last reader execution) terminated. */
		long totalMs;
		/** Time from the start of the writers until the last writer committed, -1 if not all writers finished. */
		long writeMs;
		int writersFinished;
		int readerExecutions;
		long readerAvgMs;
		int uncommitted, nonRepeatable;
		int writerAborts, readerAborts, deadlocksResolved, wounds, atomicRetries, waitWarnings;
	}
	
	RunStats stats() {
		RunStats s = new RunStats();
		long now = System.nanoTime();
		s.totalMs = (now-runStartNanos)/1000000;
		s.writeMs = writersDoneNanos < 0 ? -1 : (writersDoneNanos-writersStartNanos)/1000000;
		s.writersFinished = tasksFinished.get();
		Reader r = reader;
		if(r != null) {
			s.readerExecutions = r.numExecutions;
			s.readerAvgMs = r.numExecutions == 0 ? -1 : (r.last_stop-r.start)/r.numExecutions;
			s.uncommitted = r.un_commited.size();
			s.nonRepeatable = r.non_repeatable.size();
		}
		s.writerAborts = writerAborts.get();
		s.readerAborts = readerAborts.get();
		s.deadlocksResolved = deadlocksResolved.get();
		s.wounds = woundsIssued.get();
		s.atomicRetries = atomicRetries.get();
		s.waitWarnings = waitWarnings.get();
		return s;
	}
	
	public static void main(String[] args){
		//Config the infrastructure
		int isolation_level;
		//isolation_level = USE_TABLE_LOCKS;
		isolation_level = REPEATABLE_READ;
		//isolation_level = READ_COMMITED;
		//isolation_level = READ_UN_COMMITED;
		LockingTable.numTasks = 10;// On my machine 10 tasks is enough plenty of deadlocks for REPEATABLE_READ isolation level. XXX-set it before creating LockingTable
		
		//Create DB
		LockingTable b = new LockingTable(isolation_level);
		//Deadlock handling (Task 2-4), only relevant for REPEATABLE_READ and READ_COMMITED. See also Benchmark.java
		//b.strategy = Strategy.NONE;
		//b.strategy = Strategy.OLD_FAVORED;
		//b.strategy = Strategy.YOUNG_FAVORED;
		//b.strategy = Strategy.ATOMIC;
		//b.strategy = Strategy.DETECT;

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
		try {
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
	
	private boolean managed() {
		return strategy == Strategy.OLD_FAVORED || strategy == Strategy.YOUNG_FAVORED || strategy == Strategy.DETECT;
	}
	
	/**
	 * Get a non exclusive lock on this tuple. It uses one permit of the Semaphore. 
	 * The calling Thread notifies you every TIME_OUT seconds when it is still waiting.
	 * With Strategy OLD_FAVORED, YOUNG_FAVORED or DETECT it may throw a TransactionAbortedException, in which case the lock is not held.
	 * @param tid
	 */
	public void getReadLock(final int tid, Transaction t){
		if(managed()) {
			acquireManaged(tid, t, false);
			return;
		}
		//try as long as we get this permit nd report every time_out second that I am still waiting
		try {
			while(!this.rowLocks[tid].tryAcquire(TIME_OUT, TimeUnit.SECONDS)) {
				waitWarnings.incrementAndGet();
				if(verbose) System.out.println(t.toString()+" Waiting for read lock of tuple "+tid+ " Deadlock?");
			}
			granted(tid, t, false);
		} catch (InterruptedException e) {
			e.printStackTrace();
		}
	}
	
	/**
	 * Get an exclusive lock, by using all permits.
	 * The calling Thread notifies you every TIME_OUT seconds when it is still waiting.
	 * With Strategy OLD_FAVORED, YOUNG_FAVORED or DETECT it may throw a TransactionAbortedException, in which case the lock is not held.
	 * @param tid
	 */
	public void getWriteLock(final int tid,  Transaction t){
		if(managed()) {
			acquireManaged(tid, t, true);
			return;
		}
		try {
			while(!this.rowLocks[tid].tryAcquire(numTasks,TIME_OUT, TimeUnit.SECONDS)) {
				waitWarnings.incrementAndGet();
				if(verbose) System.out.println(t.toString()+" Waiting for write lock of tuple "+tid+ " Deadlock?");
			}
			granted(tid, t, true);
		} catch (InterruptedException e) {
			e.printStackTrace();
		}
	}
	
	/**
	 * Non blocking attempt to get an exclusive lock (Task 3). Never waits.
	 * @return true if the lock was granted
	 */
	public boolean tryWriteLock(final int tid, Transaction t) {
		if(this.rowLocks[tid].tryAcquire(numTasks)) {
			granted(tid, t, true);
			return true;
		}
		return false;
	}
	
	/** Bookkeeping after the permits were acquired. Must not throw. */
	private void granted(final int tid, Transaction t, boolean write) {
		if(write) {
			writeOwner.set(tid, t);
			t.writeLockGranted(tid);
		}else {
			t.readLockGranted(tid);
		}
	}
	
	/**
	 * Lock acquisition for the deadlock prevention (Task 2) and resolution (Task 4) strategies.
	 * The transaction never blocks uninterruptibly: it polls with a short timeout and uses every iteration to
	 * (1) check whether somebody asked it to abort, and (2) apply the strategy to the current holders of the lock.
	 */
	private void acquireManaged(final int tid, final Transaction t, final boolean write) {
		final int permits = write ? numTasks : 1;
		final Semaphore s = this.rowLocks[tid];
		t.checkAbort();									//checkpoint: abort here is always safe, the previous tuple is completely processed
		if(!s.tryAcquire(permits)) {					//fast path, no conflict
			long lastReport = System.nanoTime();
			try {
				while(true) {
					resolveConflict(tid, t, write);
					t.checkAbort();						//we may have chosen ourselves as victim, or somebody else asked us
					if(s.tryAcquire(permits, POLL_MS, TimeUnit.MILLISECONDS)) {
						break;
					}
					if(System.nanoTime()-lastReport > TIME_OUT*1000000000L) {
						lastReport = System.nanoTime();
						waitWarnings.incrementAndGet();
						if(verbose) System.out.println(t.toString()+" Waiting for "+(write?"write":"read")+" lock of tuple "+tid+ " Deadlock?");
					}
				}
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				throw new TransactionAbortedException();
			} finally {
				if(strategy == Strategy.DETECT) {
					graph.stopWaiting(t);
				}
			}
		}
		granted(tid, t, write);
	}
	
	/** t waits for tid. Apply the strategy to the transactions that block t. */
	private void resolveConflict(final int tid, final Transaction t, final boolean write) {
		switch(strategy) {
		case OLD_FAVORED:
			//Wound: the requester is older than the holder => holder is aborted. Otherwise, the requester is younger and simply waits.
			for(Transaction h : holders(tid, t, write)) {
				if(h.timestamp > t.timestamp && !h.abortRequested.get()) {
					h.requestAbort();
					woundsIssued.incrementAndGet();
				}
			}
			break;
		case YOUNG_FAVORED:
			//Same, but the other way round: the requester is younger than the holder => holder is aborted.
			for(Transaction h : holders(tid, t, write)) {
				if(h.timestamp < t.timestamp && !h.abortRequested.get()) {
					h.requestAbort();
					woundsIssued.incrementAndGet();
				}
			}
			break;
		case DETECT:
			graph.waitsFor(t, tid, holders(tid, t, write));
			if(graph.detectAndResolve(t) != null) {
				deadlocksResolved.incrementAndGet();
			}
			break;
		default:
			break;
		}
	}
	
	/**
	 * The transactions that currently own a lock which is in conflict with the request of req.
	 * A write lock conflicts with everything, a read lock only with the write lock.
	 */
	private List<Transaction> holders(final int tid, final Transaction req, final boolean write) {
		List<Transaction> r = new ArrayList<Transaction>(2);
		Transaction w = writeOwner.get(tid);
		if(w != null && w != req) {
			r.add(w);
		}
		if(write) {
			for(Transaction rd : readers) {
				if(rd != req && rd.holdsReadLock(tid)) {
					r.add(rd);
				}
			}
		}
		return r;
	}
	
	/** Does transaction t hold a lock (of any kind) on tuple tid? */
	boolean isHolder(Transaction t, int tid) {
		return writeOwner.get(tid) == t || t.holdsReadLock(tid);
	}
	
	void registerReader(Transaction t) {
		readers.addIfAbsent(t);
	}
	
	/**
	 * Task 3: the writer could not get all locks and released everything it had so far. Wait a bit.
	 * @param failures how often the writer failed in a row
	 * @param conflictTid the tuple that could not be locked
	 */
	void backoff(int failures, int conflictTid) {
		try {
			switch(backoff) {
			case FIXED:
				Thread.sleep(backoffMs);
				break;
			case RANDOM:
				Thread.sleep(1 + ThreadLocalRandom.current().nextLong(2*backoffMs));
				break;
			case EXPONENTIAL:
				Thread.sleep(1 + ThreadLocalRandom.current().nextLong(Math.min(backoffMs << Math.min(failures, 5), 200)));
				break;
			case WAIT_ON_CONFLICT:
				//wait until the conflicting tuple is free, but do not keep it
				if(rowLocks[conflictTid].tryAcquire(numTasks, 100, TimeUnit.MILLISECONDS)) {
					rowLocks[conflictTid].release(numTasks);
				}
				break;
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}
	
	/**
	 * Release a non exclusive lock on this tuple.
	 * @param tid
	 */
	public void releaseReadLock(final int tid){
		this.rowLocks[tid].release();
	}
	
	/** Release a read lock and tell the transaction. */
	public void releaseReadLock(final int tid, Transaction t){
		t.readLockReleased(tid);
		this.rowLocks[tid].release();
	}
	
	/** Release the permit only. The caller maintains the lock set of the transaction. */
	void releaseReadLockRaw(final int tid){
		this.rowLocks[tid].release();
	}
	
	/**
	 * Release an exclusive lock, by giving back all permits.
	 * @param tid
	 */
	public void releaseWriteLock(final int tid){
		this.writeOwner.set(tid, null);	//before the permits are given back
		this.rowLocks[tid].release(numTasks);
	}
	
	/** All locks are free again? Only for tests, not thread safe. */
	boolean allLocksFree() {
		for(int i=0;i<numTuples;i++) {
			if(rowLocks[i].availablePermits() != numTasks || writeOwner.get(i) != null) {
				return false;
			}
		}
		return table_lock.availablePermits() == 1;
	}
	
	//You can play with these functions, but be careful. 
	void upgrateReadToWriteLock(final int tid){
		try {
			Semaphore s = this.rowLocks[tid];
			if(s.availablePermits()==numTasks) {
				System.err.println("I am sure you have no read lock on this tuple "+tid);
			}
			s.acquire(numTasks-1);//-1 Because we already use one permit for the read lock
		} catch (InterruptedException e) {
			e.printStackTrace();
		}
	}
	
	void downgrateWriteToReadLock(final int tid){
		Semaphore s = this.rowLocks[tid];
		if(s.availablePermits()!=0) {
			System.err.println("There are permits left. So, no one has an exclusive lock "+tid);
		}
		s.release(numTasks-1);//we keep one permit, i.e., a read lock preventing anybody from getting an exclusive lock on this tuple
	}
}

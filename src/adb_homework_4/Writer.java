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
	/** Before image of the i'th write lock in myWriteLocks, i.e., entry i is the tuple myWriteLocks.get(i) before this transaction modified it. */
	final ArrayList<double[]> beforeImages= new ArrayList<double[]>();
	
	/**
	 * 
	 * @param id - some unique id
	 * @param t  - which table to we write to?
	 */
	public Writer(int id, LockingTable t){
		super(t);
		this.task  = id;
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
		if(table.isolationLevel == LockingTable.USE_TABLE_LOCKS) {
			table.getTableLock();		// (1) Exclusively lock the table
			update();					// (2) Do the work
			comitted.set(true);			// Needs to done before the locks are released
			table.releaseTableLock();	// (3) Release the exclusive lock
		}else if(table.isolationLevel == LockingTable.REPEATABLE_READ || table.isolationLevel == LockingTable.READ_COMMITED) {
			//For writers both levels are the same (strict 2PL: write locks are held until commit), so are the strategies
			switch(table.strategy) {
			case NONE:
				if(table.isolationLevel == LockingTable.REPEATABLE_READ) update_repeatable_read();
				else update_read_commited();
				break;
			case ATOMIC:
				update_atomic();
				break;
			default:
				update_managed();
			}
		}else if(table.isolationLevel == LockingTable.READ_UN_COMMITED) {
			update();
			comitted.set(true);
		}else{
			System.err.println("ISOLATION_LEVEL="+table.isolationLevel+" currently not supported.");
			return;
		}
		
		final int finisher = table.tasksFinished.incrementAndGet();
		if(finisher == LockingTable.numTasks) {
			table.writersDoneNanos = System.nanoTime();
		}
		if(LockingTable.verbose) System.out.println("Done task "+task+". I am finisher number "+finisher);
	}

	void update_repeatable_read() {
		for(int tid : ids_to_update) {
			table.getWriteLock(tid, this);
			double new_value = table.rand.nextDouble()*table.maxValue;//some hopefully different value
			table.update(tid,task,new_value);
		}
		comitted.set(true);	// Needs to done before the locks are released
		for(int tid : ids_to_update) {
			table.releaseWriteLock(tid);
		}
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
	 * Task 2 and 4: strict 2PL with lock acquisition that may throw a TransactionAbortedException.
	 * In this case, the transaction rolls back and starts from scratch.
	 */
	void update_managed() {
		boolean restart = false;
		while(true) {
			beginAttempt(restart);
			try {
				for(int tid : ids_to_update) {
					table.getWriteLock(tid, this);	//may abort; we then hold no lock on tid and have no before image for it
					double new_value = table.rand.nextDouble()*table.maxValue;//some hopefully different value
					beforeImages.add(table.update(tid,task,new_value));
				}
				commit();
				return;
			}catch(TransactionAbortedException e) {
				table.writerAborts.incrementAndGet();
				rollback();
				abortedAndRolledBack();
				restart = true;
			}
		}
	}
	
	/**
	 * Task 3: atomic growing phase. Either we get all locks without waiting, or we release what we have and try again later.
	 * There is no waiting while holding locks => no deadlock. Since nothing was modified before all locks are held, nothing needs to be restored.
	 */
	void update_atomic() {
		boolean restart = false;
		int failures = 0;
		while(true) {
			beginAttempt(restart);
			int conflict = -1;
			for(int tid : ids_to_update) {
				if(!table.tryWriteLock(tid, this)) {
					conflict = tid;
					break;
				}
			}
			if(conflict < 0) {
				break;
			}
			releaseWriteLocks();
			endAttempt();
			table.atomicRetries.incrementAndGet();
			table.backoff(++failures, conflict);
			restart = true;
		}
		for(int tid : ids_to_update) {
			double new_value = table.rand.nextDouble()*table.maxValue;//some hopefully different value
			beforeImages.add(table.update(tid,task,new_value));
		}
		commit();
	}
	
	/** Commit: make the results visible and release all locks. */
	void commit() {
		if(table.commitListener != null) {
			table.commitListener.accept(this);
		}
		comitted.set(true);	// Needs to done before the locks are released
		releaseWriteLocks();
		beforeImages.clear();
		endAttempt();
	}
	
	/** Releases (and forgets) all write locks. */
	private void releaseWriteLocks() {
		for(int i=myWriteLocks.size()-1;i>=0;i--) {
			table.releaseWriteLock(myWriteLocks.get(i));
		}
		myWriteLocks.clear();
		writeLockCount = 0;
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

	/**
	 * Undo all modifications and release all locks.
	 * Index i of myWriteLocks and beforeImages belong to the same tuple: a write lock is granted and the tuple is updated (before image stored) without
	 * a checkpoint in between, an abort can only happen while waiting for the next lock. Restoring happens in reverse order, and always
	 * before the lock is released, so nobody sees the uncommitted values or an half restored tuple.
	 * Called by the thread of the transaction itself.
	 */
	@Override
	public boolean rollback() {
		for(int i=Math.min(this.myWriteLocks.size(), this.beforeImages.size())-1;i>=0;i--) {
			int tid = this.myWriteLocks.get(i);
			this.table.restoreOldTupleValues(this.beforeImages.get(i), tid);//order is important
		}
		releaseWriteLocks();
		beforeImages.clear();
		releaseAllReadLocks();
		return true;
	}
}

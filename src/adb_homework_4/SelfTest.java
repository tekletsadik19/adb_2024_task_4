package adb_homework_4;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import adb_homework_4.LockingTable.Strategy;

/**
 * Tests for the deadlock handling. Run: java adb_homework_4.SelfTest
 * <ol>
 * <li>Unit tests of the waits-for graph (cycle detection, stale edges, victim selection).</li>
 * <li>A deterministic deadlock: two writers lock the same two tuples in opposite order. Without a strategy this hangs (proves that the test
 *     really creates a deadlock), with each strategy both writers must commit.</li>
 * <li>A stress test on a tiny table (heavy lock conflicts) with several writers and the reader. Afterwards the table is verified against
 *     a log of the committed transactions: every tuple holds exactly the value of the last committer (so every rolled back
 *     transaction restored its before images), every writer committed exactly once, all locks are free, and the reader never saw
 *     an anomaly that is forbidden at the isolation level.</li>
 * </ol>
 */
public class SelfTest {
	static int failures = 0;
	static int checks = 0;

	static void check(boolean cond, String msg) {
		checks++;
		if(!cond) {
			failures++;
			System.out.println("  FAILED: "+msg);
		}
	}

	public static void main(String[] args) throws Exception {
		LockingTable.verbose = false;
		graphTests();

		Strategy[] strategies = { Strategy.OLD_FAVORED, Strategy.YOUNG_FAVORED, Strategy.DETECT, Strategy.ATOMIC };
		System.out.println("Opposite lock order, no strategy (expect a deadlock):");
		check(!oppositeOrder(Strategy.NONE, LockingTable.REPEATABLE_READ, 3), "NONE should deadlock");
		for(Strategy s : strategies) {
			System.out.println("Opposite lock order with "+s+":");
			for(int i=0;i<20;i++) {
				check(oppositeOrder(s, LockingTable.REPEATABLE_READ, 20), s+" did not resolve the deadlock (run "+i+")");
			}
		}
		for(Strategy s : strategies) {
			for(int iso : new int[] {LockingTable.REPEATABLE_READ, LockingTable.READ_COMMITED}) {
				for(int round=0; round<3; round++) {
					System.out.println("Stress test "+s+" "+LockingTable.LOCK_LEVEL_NAMES[iso]+" round "+round);
					stress(s, iso, 8, 20, 200, true, 1000+round);
					stress(s, iso, 6, 30, 100, false, 2000+round);
				}
			}
		}
		System.out.println(checks+" checks, "+failures+" failures");
		System.exit(failures == 0 ? 0 : 1);
	}

	/********************* Graph *********************/

	static class Dummy extends Transaction {
		final String name;
		Dummy(LockingTable t, String name) { super(t); this.name = name; }
		public void run() {}
		public boolean rollback() { return true; }
		public String toString() { return name; }
	}

	static void graphTests() {
		System.out.println("Graph unit tests");
		LockingTable.numTasks = 3;
		LockingTable.defaultNumTuples = 10;
		LockingTable t = new LockingTable(LockingTable.REPEATABLE_READ);
		final boolean[] valid = { true };
		WaitsForGraph g = new WaitsForGraph((x, tid) -> valid[0]);
		Dummy a = new Dummy(t, "a"), b = new Dummy(t, "b"), c = new Dummy(t, "c"), d = new Dummy(t, "d");
		for(Dummy x : new Dummy[] {a, b, c, d}) { g.register(x); x.timestamp = Transaction.CLOCK.incrementAndGet(); }

		g.waitsFor(a, 1, Arrays.<Transaction>asList(b));
		g.waitsFor(b, 2, Arrays.<Transaction>asList(c));
		check(g.findCycle(a) == null, "chain a->b->c is no cycle");
		g.waitsFor(c, 3, Arrays.<Transaction>asList(a, d));
		List<Transaction> cycle = g.findCycle(a);
		check(cycle != null && cycle.size() == 3 && cycle.contains(a) && cycle.contains(b) && cycle.contains(c), "cycle a->b->c->a found: "+cycle);
		check(g.findCycle(d) == null, "d is not on a cycle");
		valid[0] = false;
		check(g.findCycle(a) == null, "stale edges are ignored");
		valid[0] = true;

		//victim selection: fewer aborts loses, then fewer locks, then younger
		a.abortCount = 1; b.abortCount = 0; c.abortCount = 1;
		check(WaitsForGraph.chooseVictim(cycle) == b, "fewest aborts is victim");
		b.abortCount = 1;
		a.writeLockCount = 5; b.writeLockCount = 3; c.writeLockCount = 7;
		check(WaitsForGraph.chooseVictim(cycle) == b, "fewest locks is victim");
		b.writeLockCount = 5;
		check(WaitsForGraph.chooseVictim(cycle) == b, "equal aborts and locks: the younger of a and b is victim: "+WaitsForGraph.chooseVictim(cycle));
		a.abortCount = 100; b.abortCount = 50; c.abortCount = 99;
		a.writeLockCount = 9; b.writeLockCount = 1; c.writeLockCount = 9;
		check(WaitsForGraph.chooseVictim(cycle) == b, "abort counts are capped: above the cap the fewest locks decide");

		Transaction victim = g.detectAndResolve(a);
		check(victim == b, "detectAndResolve picks a victim: "+victim);
		check(b.abortRequested.get(), "victim got the abort request");
		check(g.detectAndResolve(c) == null, "no second victim for a deadlock that is already resolved");
		g.unregister(b);
		check(g.findCycle(a) == null, "removing the victim breaks the cycle");
		check(g.numNodes() == 3, "nodes after unregister");
	}

	/********************* Deterministic deadlock *********************/

	/**
	 * @return true if both writers committed within timeoutSeconds
	 */
	static boolean oppositeOrder(Strategy strategy, int iso, int timeoutSeconds) throws Exception {
		LockingTable.numTasks = 2;
		LockingTable.numQueriesPerTask = 3;
		LockingTable.defaultNumTuples = 100;
		final LockingTable table = new LockingTable(iso);
		table.strategy = strategy;
		table.runReader = false;
		final double[][] initial = snapshot(table);
		final AtomicInteger[] commits = { new AtomicInteger(), new AtomicInteger() };
		final int[] lastBy = new int[100];
		Arrays.fill(lastBy, LockingTable.NOT_MODIFIED);
		table.commitListener = w -> { commits[w.task].incrementAndGet(); for(int tid : w.ids_to_update) lastBy[tid] = w.task; };

		table.myWriter[0] = new Writer(0, table);
		table.myWriter[1] = new Writer(1, table);
		System.arraycopy(new int[] {10, 20, 30}, 0, table.myWriter[0].ids_to_update, 0, 3);
		System.arraycopy(new int[] {30, 20, 10}, 0, table.myWriter[1].ids_to_update, 0, 3);

		ExecutorService ex = Executors.newFixedThreadPool(2, r -> { Thread th = new Thread(r); th.setDaemon(true); return th; });
		ex.execute(table.myWriter[0]);
		ex.execute(table.myWriter[1]);
		ex.shutdown();
		boolean done = ex.awaitTermination(timeoutSeconds, TimeUnit.SECONDS);
		if(!done) {
			return false;
		}
		boolean ok = table.tasksFinished.get() == 2 && commits[0].get() == 1 && commits[1].get() == 1 && table.allLocksFree();
		ok &= verifyTable(table, initial, lastBy, null);
		return ok;
	}

	/********************* Stress *********************/

	static double[][] snapshot(LockingTable table) {
		double[][] r = new double[table.numTuples][];
		for(int i=0;i<table.numTuples;i++) {
			r[i] = table.getTuple(i).clone();
		}
		return r;
	}

	/** Compares the table with the committed state. lastVal may be null. */
	static boolean verifyTable(LockingTable table, double[][] initial, int[] lastBy, double[] lastVal) {
		for(int i=0;i<table.numTuples;i++) {
			double[] tuple = table.getTuple(i);
			if((int) tuple[LockingTable.MODIFIED_BY] != lastBy[i]) {
				System.out.println("  tuple "+i+" modified_by "+tuple[LockingTable.MODIFIED_BY]+" but last committer was "+lastBy[i]);
				return false;
			}
			if(lastBy[i] == LockingTable.NOT_MODIFIED) {
				if(tuple[LockingTable.DATA_VALUE] != initial[i][LockingTable.DATA_VALUE]) {
					System.out.println("  tuple "+i+" was changed although nobody committed to it");
					return false;
				}
			}else if(lastVal != null && tuple[LockingTable.DATA_VALUE] != lastVal[i]) {
				System.out.println("  tuple "+i+" has not the value of the last committer");
				return false;
			}
		}
		return true;
	}

	static void stress(Strategy strategy, int iso, int writers, int queries, int tuples, boolean withReader, long seed) throws Exception {
		LockingTable.numTasks = writers;
		LockingTable.numQueriesPerTask = queries;
		LockingTable.defaultNumTuples = tuples;
		final LockingTable table = new LockingTable(iso);
		table.rand.setSeed(seed);
		table.strategy = strategy;
		table.runReader = withReader;
		table.backoffMs = 1;
		final double[][] initial = snapshot(table);
		final AtomicInteger[] commits = new AtomicInteger[writers];
		for(int i=0;i<writers;i++) commits[i] = new AtomicInteger();
		final int[] lastBy = new int[tuples];
		final double[] lastVal = new double[tuples];
		Arrays.fill(lastBy, LockingTable.NOT_MODIFIED);
		//called with all write locks held => no data race on the tuples of w
		table.commitListener = w -> {
			commits[w.task].incrementAndGet();
			for(int tid : w.ids_to_update) {
				lastBy[tid] = w.task;
				lastVal[tid] = table.getTuple(tid)[LockingTable.DATA_VALUE];
			}
		};
		Thread th = new Thread(() -> table.run());
		th.setDaemon(true);
		th.start();
		th.join(120_000);
		if(th.isAlive()) {
			check(false, "hang: "+strategy+" "+LockingTable.LOCK_LEVEL_NAMES[iso]+" finished="+table.tasksFinished.get()+"/"+writers);
			return;
		}
		boolean eachOnce = true;
		for(AtomicInteger c : commits) eachOnce &= c.get() == 1;
		check(table.tasksFinished.get() == writers, "all writers finished");
		check(eachOnce, "every writer committed exactly once "+Arrays.toString(commits));
		check(table.allLocksFree(), "all locks are free afterwards");
		check(verifyTable(table, initial, lastBy, lastVal), "table equals the committed state (rollback restored all before images)");
		if(withReader) {
			check(table.reader.un_commited.isEmpty(), "reader saw uncommitted data");
			if(iso == LockingTable.REPEATABLE_READ) {
				check(table.reader.non_repeatable.isEmpty(), "reader saw non-repeatable reads");
			}
		}
		LockingTable.RunStats s = table.stats();
		System.out.println("  ok: writerAborts="+s.writerAborts+" readerAborts="+s.readerAborts+" wounds="+s.wounds+" deadlocksResolved="+s.deadlocksResolved
				+" atomicRetries="+s.atomicRetries+" readerExecutions="+s.readerExecutions+" writeMs="+s.writeMs);
	}

}

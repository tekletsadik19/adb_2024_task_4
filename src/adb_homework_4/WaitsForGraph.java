package adb_homework_4;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiPredicate;

/**
 * Waits-for graph used for deadlock detection (Task 4).
 * <ul>
 * <li><b>Nodes</b> are transactions. A node exists from the beginning of an execution attempt
 *     (register) until the attempt committed or finished its rollback (unregister). A restart is a new node.</li>
 * <li><b>Edges</b> are directed: waiter -&gt; holder means "the waiter requested a lock on tuple tid,
 *     could not get it, and the holder currently owns a conflicting lock". The edge is created when a transaction starts to wait,
 *     refreshed every polling interval (the owner of a lock may change while waiting), and removed when the lock is granted,
 *     the wait is given up (abort), or one of the two nodes disappears.</li>
 * <li><b>Who checks:</b> the waiting transaction itself, every time it (re-)publishes its edges.
 *     Every deadlock is closed by a transaction that starts waiting, so each cycle is found by one of its members.
 *     The graph has at most (number of tasks + 1) nodes, so a DFS from the waiter is negligible compared to the cost of a lock wait.</li>
 * </ul>
 * All methods are synchronized, so detection and victim selection see a consistent graph.
 * Edges can be slightly stale (the holder may just have released the lock), therefore every edge on a found
 * cycle is re-validated against the lock table before anybody is aborted.
 */
final class WaitsForGraph {
	/** Adjacency: waiter -> (holder -> tuple the waiter waits for). */
	private final Map<Transaction, Map<Transaction,Integer>> edges = new HashMap<Transaction, Map<Transaction,Integer>>();
	/** Is (transaction, tid) really a holder of tid? */
	private final BiPredicate<Transaction,Integer> isHolder;

	WaitsForGraph(BiPredicate<Transaction,Integer> isHolder) {
		this.isHolder = isHolder;
	}

	synchronized void register(Transaction t) {
		if(!edges.containsKey(t)) {
			edges.put(t, new HashMap<Transaction,Integer>());
		}
	}

	/** Removes the node and all edges from and to it. */
	synchronized void unregister(Transaction t) {
		if(edges.remove(t) != null) {
			for(Map<Transaction,Integer> out : edges.values()) {
				out.remove(t);
			}
		}
	}

	/** Replaces all outgoing edges of the waiter. */
	synchronized void waitsFor(Transaction waiter, int tid, Collection<Transaction> holders) {
		Map<Transaction,Integer> out = edges.get(waiter);
		if(out == null) {
			out = new HashMap<Transaction,Integer>();
			edges.put(waiter, out);
		}
		out.clear();
		for(Transaction h : holders) {
			if(h != waiter) {
				out.put(h, tid);
			}
		}
	}

	synchronized void stopWaiting(Transaction waiter) {
		Map<Transaction,Integer> out = edges.get(waiter);
		if(out != null) {
			out.clear();
		}
	}

	synchronized int numNodes() {
		return edges.size();
	}

	synchronized int numEdges() {
		int n = 0;
		for(Map<Transaction,Integer> out : edges.values()) {
			n += out.size();
		}
		return n;
	}

	/**
	 * Looks for a cycle going through the waiter. If there is one, a victim is selected and asked to abort.
	 * @return the victim, or null if there is no (new) deadlock
	 */
	synchronized Transaction detectAndResolve(Transaction waiter) {
		List<Transaction> cycle = findCycle(waiter);
		if(cycle == null) {
			return null;
		}
		for(Transaction t : cycle) {
			if(t.abortRequested.get()) {
				return null; //someone already resolves this deadlock, its victim is going to release its locks
			}
		}
		Transaction victim = chooseVictim(cycle);
		victim.requestAbort();
		return victim;
	}

	/**
	 * @return the transactions on a cycle containing start (start is the first element), or null
	 */
	synchronized List<Transaction> findCycle(Transaction start) {
		List<Transaction> path = new ArrayList<Transaction>();
		path.add(start);
		Set<Transaction> visited = new HashSet<Transaction>();
		visited.add(start);
		return dfs(start, start, path, visited);
	}

	private List<Transaction> dfs(Transaction start, Transaction current, List<Transaction> path, Set<Transaction> visited) {
		Map<Transaction,Integer> out = edges.get(current);
		if(out == null) {
			return null;
		}
		for(Map.Entry<Transaction,Integer> e : out.entrySet()) {
			final Transaction next = e.getKey();
			if(!isHolder.test(next, e.getValue())) {
				continue; //stale edge
			}
			if(next == start) {
				return new ArrayList<Transaction>(path);
			}
			if(visited.add(next)) {
				path.add(next);
				List<Transaction> r = dfs(start, next, path, visited);
				if(r != null) {
					return r;
				}
				path.remove(path.size()-1);
			}
		}
		return null;
	}

	/**
	 * Decision component: which transaction of the cycle is aborted?
	 * The one with the lowest priority, where priority is
	 * <ol>
	 * <li>the number of aborts the logical transaction suffered so far, capped at Transaction.STARVATION_LIMIT (more aborts = higher priority).
	 *     This is the starvation avoidance: whoever lost often enough is protected, so nobody can be the victim for ever. The cap avoids that
	 *     all transactions level out at the same count, which would make this criterion meaningless and hurts throughput.</li>
	 * <li>the number of locks held, i.e., the amount of work that is lost (more = higher priority),</li>
	 * <li>the age (older = higher priority), to make the choice deterministic.</li>
	 * </ol>
	 */
	static Transaction chooseVictim(List<Transaction> cycle) {
		Transaction victim = null;
		for(Transaction t : cycle) {
			if(victim == null || hasLowerPriority(t, victim)) {
				victim = t;
			}
		}
		return victim;
	}
	
	private static boolean hasLowerPriority(Transaction a, Transaction b) {
		final int ca = Math.min(a.abortCount, Transaction.STARVATION_LIMIT), cb = Math.min(b.abortCount, Transaction.STARVATION_LIMIT);
		if(ca != cb) {
			return ca < cb;
		}
		if(a.locksHeld() != b.locksHeld()) {
			return a.locksHeld() < b.locksHeld();
		}
		return a.timestamp > b.timestamp;
	}
}

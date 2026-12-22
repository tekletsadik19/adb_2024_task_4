package adb_homework_4;

import java.util.HashMap;
import java.util.Map;

import adb_homework_4.LockingTable.Backoff;
import adb_homework_4.LockingTable.RunStats;
import adb_homework_4.LockingTable.Strategy;

/**
 * Runs exactly one experiment and prints one line starting with RESULT. Use run_benchmarks.sh to run series.
 * One experiment per JVM, since a deadlocked run cannot be cleaned up (threads wait for ever) and the watchdog simply halts the JVM.
 *
 * Usage: java adb_homework_4.Benchmark key=value ...
 * <pre>
 *   iso      = RU | RC | RR | SERIAL                      (default RR)
 *   strat    = none | old | young | atomic | detect       (default none)
 *   backoff  = fixed | random | exp | wait                (default wait, only for atomic)
 *   backoffms= base of backoff in ms                      (default 5)
 *   tasks    = number of writers                          (default 10)
 *   queries  = updates per writer                         (default 100)
 *   tuples   = table size                                 (default 5000000)
 *   timeout  = seconds after which the run is declared deadlocked (default 60)
 *   reader   = true | false                               (default true)
 *   delay    = ms the writers start after the reader      (default 0)
 * </pre>
 */
public class Benchmark {
	public static void main(String[] args) {
		Map<String,String> a = new HashMap<String,String>();
		for(String arg : args) {
			String[] kv = arg.split("=", 2);
			a.put(kv[0], kv.length > 1 ? kv[1] : "true");
		}
		final String isoName = a.getOrDefault("iso", "RR");
		final int iso;
		switch(isoName) {
		case "RU": iso = LockingTable.READ_UN_COMMITED; break;
		case "RC": iso = LockingTable.READ_COMMITED; break;
		case "RR": iso = LockingTable.REPEATABLE_READ; break;
		case "SERIAL": iso = LockingTable.USE_TABLE_LOCKS; break;
		default: throw new IllegalArgumentException("iso="+isoName);
		}
		final String stratName = a.getOrDefault("strat", "none");
		Strategy strategy;
		switch(stratName) {
		case "none": strategy = Strategy.NONE; break;
		case "old": strategy = Strategy.OLD_FAVORED; break;
		case "young": strategy = Strategy.YOUNG_FAVORED; break;
		case "atomic": strategy = Strategy.ATOMIC; break;
		case "detect": strategy = Strategy.DETECT; break;
		default: throw new IllegalArgumentException("strat="+stratName);
		}
		final String backoffName = a.getOrDefault("backoff", "wait");
		Backoff backoff;
		switch(backoffName) {
		case "fixed": backoff = Backoff.FIXED; break;
		case "random": backoff = Backoff.RANDOM; break;
		case "exp": backoff = Backoff.EXPONENTIAL; break;
		case "wait": backoff = Backoff.WAIT_ON_CONFLICT; break;
		default: throw new IllegalArgumentException("backoff="+backoffName);
		}
		final int timeout = Integer.parseInt(a.getOrDefault("timeout", "60"));
		LockingTable.numTasks = Integer.parseInt(a.getOrDefault("tasks", "10"));
		LockingTable.numQueriesPerTask = Integer.parseInt(a.getOrDefault("queries", "100"));
		LockingTable.defaultNumTuples = Integer.parseInt(a.getOrDefault("tuples", "5000000"));
		LockingTable.verbose = false;

		final LockingTable table = new LockingTable(iso);
		table.strategy = strategy;
		table.backoff = backoff;
		table.backoffMs = Long.parseLong(a.getOrDefault("backoffms", "5"));
		table.runReader = Boolean.parseBoolean(a.getOrDefault("reader", "true"));
		table.writerStartDelayMs = Long.parseLong(a.getOrDefault("delay", "0"));
		final String config = "iso="+isoName+" strat="+stratName+(strategy==Strategy.ATOMIC ? " backoff="+backoffName+"/"+table.backoffMs : "")
				+" tasks="+LockingTable.numTasks+" queries="+LockingTable.numQueriesPerTask+(table.writerStartDelayMs > 0 ? " delay="+table.writerStartDelayMs : "");

		//Watchdog: a deadlocked run never ends
		Thread watchdog = new Thread(() -> {
			try {
				Thread.sleep(timeout*1000L);
			} catch (InterruptedException e) {
				return;
			}
			print(config, "DEADLOCK(timeout "+timeout+"s)", table.stats());
			Runtime.getRuntime().halt(0);
		});
		watchdog.setDaemon(true);
		watchdog.start();

		RunStats s = table.run();
		watchdog.interrupt();
		print(config, "OK", s);
		System.exit(0);
	}

	private static void print(String config, String status, RunStats s) {
		System.out.println("RESULT "+config+" status="+status
				+" writersFinished="+s.writersFinished
				+" writeMs="+s.writeMs
				+" totalMs="+s.totalMs
				+" readerExecutions="+s.readerExecutions
				+" readerAvgMs="+s.readerAvgMs
				+" writerAborts="+s.writerAborts
				+" readerAborts="+s.readerAborts
				+" wounds="+s.wounds
				+" deadlocksResolved="+s.deadlocksResolved
				+" atomicRetries="+s.atomicRetries
				+" waitWarnings="+s.waitWarnings
				+" uncommitted="+s.uncommitted
				+" nonRepeatable="+s.nonRepeatable);
	}
}

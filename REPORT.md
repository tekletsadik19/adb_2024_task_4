# Homework 4: locking protocols and deadlocks

All numbers were measured on one machine (10 cores, macOS, OpenJDK 17, `-Xmx4g`) with the default workload of the
starter code: 5,000,000 tuples, 10 writers with 100 updates each (every update sleeps 10 ms, so a writer needs at least
1 s, 1.2 s in practice, because `Thread.sleep(10)` takes about 12 ms), and one reader that repeats a two-scan transaction until the last writer is done, isolation level `REPEATABLE_READ`
unless stated otherwise. Raw output of every run is in [`results/`](results/), the commands are in
[`run_benchmarks.sh`](run_benchmarks.sh). Code: [`src/adb_homework_4/`](src/adb_homework_4/).

**Please read the numbers as orders of magnitude, not as precise values.** There are 3 runs per configuration. The random
generator has a fixed seed, so every run touches the same tuples and only the thread timing differs between runs. The JIT
needs some time to warm up, which matters for the first reader execution.

## Changes to the starter code

* `LockingTable.run()` created a pool with `numTasks` threads for `numTasks + 1` tasks (reader + writers). The last writer
  therefore started only after another writer had finished, and with one writer the reader occupied the only thread, so the
  writer never ran. The pool now has `numTasks + 1` threads.
* The reader's `last_stop` was never updated, so "needed ... ms" always measured the time since the start. Fixed.
* The read locks of a transaction were stored in an `ArrayList<Integer>`. A full scan holds 5 million read locks (and with
  read committed the list grew with every lock ever taken), so they are kept in a bit set now. The bit set can also be
  queried by other threads, which is needed to find out who blocks whom.
* `LockingTable.Strategy` selects the deadlock handling, `Backoff` the waiting strategy of Task 3. `verbose=false`
  silences the console output for the benchmarks, `run()` returns the statistics.
* Rollback of `Writer` was rewritten (see Task 2).

## Task 1: the four isolation levels

| isolation level | time of all writers [ms] | reader: full executions | anomalies the reader found |
|---|---|---|---|
| READ_UN_COMMITED | 1219 | 58 (avg. 21 ms each) | 58,755 uncommitted reads, 512 non-repeatable reads (both allowed) |
| READ_COMMITED | 1210 | 1 (1416 ms) | 8 non-repeatable reads (allowed), no dirty reads |
| REPEATABLE_READ | **deadlock** (3 of 10 writers done after 40 s) | 0 | none |
| SERIAL (table lock) | 11,993 | 2 (avg. 6008 ms each) | none |

* READ_UN_COMMITED does not lock at all: fastest, but the reader sees data of writers that did not commit yet.
* READ_COMMITED: the reader is about 70 times slower than without locks, because every tuple costs two lock operations.
  The writer time does not suffer. The few non-repeatable reads show that a writer can change a tuple between the two scans.
* REPEATABLE_READ needs a deadlock handling, see 1b. It is the only row-locking level without any anomaly, but with the
  starter code it does not finish.
* SERIAL gives the strongest guarantee, but the writers are executed one after the other: 10 x 1.2 s, 10 times slower.

**(a) How does the locking ensure the isolation level?** Every tuple has a fair `Semaphore` with `numTasks` permits.
A read lock takes one permit, so up to `numTasks` readers can read a tuple together. A write lock takes all permits, so it
excludes readers and writers. Writers always keep their write locks until they committed (`comitted` is set before
the first lock is released), therefore nobody can read uncommitted data as soon as readers take locks, that is, from
READ_COMMITED on. The levels differ in how long the reader keeps its read locks:
READ_COMMITED releases the lock right after reading the tuple, so a writer can change the tuple before the second scan
(non-repeatable read). REPEATABLE_READ keeps all read locks of the first scan until the second scan read the tuple again
(two-phase locking: acquire during scan 1, release during scan 2), so no writer can change a tuple the reader has seen.
There are no inserts and deletes, so phantoms cannot occur. SERIAL replaces the row locks by one table lock.

**(b) Smallest number of writers.** Writers that wait for each other almost never deadlock (100 random tuples out of
5,000,000). The deadlocks we saw all involve the reader: the reader holds the read locks of tuples `0..p` and waits at a tuple
`a > p` that a writer holds, while this writer waits for a tuple `b < p` that the reader holds. This is possible with a single
writer. Whether it happens depends on how long a writer needs, i.e., on `numQueriesPerTask` (a writer holds a lock for
at least 10 ms per update, in that time the reader gets through hundreds of thousands of tuples).
Deadlocked runs out of 3 (timeout 20 s, `numTasks` = number of writers, rows = `numQueriesPerTask`, empty = not run):

| updates per writer \ writers | 1 | 2 | 3 | 5 | 10 |
|---|---|---|---|---|---|
| 1 | 0/3 | 0/3 | 0/3 | 0/3 | 0/3 |
| 2 | 0/3 | 0/3 | 0/3 | 0/3 | 0/3 |
| 3 | 3/3 | | | | 3/3 |
| 4 | 3/3 | | | | 3/3 |
| 5 | 3/3 | | | | 3/3 |
| 6 | 3/3 | | | | 0/3 |
| 8 | 3/3 | | | | 0/3 |
| 10 | 3/3 | 3/3 | 3/3 | 3/3 | 3/3 |
| 100 | 3/3 | 3/3 | 3/3 | 3/3 | 3/3 |

So with the default of 100 updates, **one writer is enough for a deadlock**, and with 10 or more updates per writer
every configuration deadlocked. Deadlocks are not observed with at most 2 updates per writer, for any number of writers
(up to 10): the writer is done before the reader gets in its way. The entries for 6 and 8 updates with 10 writers are
not a trend. The tuple ids are the same in each run (fixed seed), so the three runs of a cell are not independent,
and the writers finish within about 100 ms, which is a race against the reader's JIT warm-up.
If the question means "how many writers can I run without deadlocks" the honest answer is: with the reader running,
none (for 100 updates); without the reader, any number.

## Task 2: deadlock prevention with timestamps

**Mechanism** (`LockingTable.acquireManaged()`, `Writer.update_managed()`).

* Every transaction gets a timestamp when it begins (`Transaction.beginAttempt()`). The table remembers the owner of
  every write lock (`writeOwner`); the readers register themselves and answer `holdsReadLock(tid)`. Together this tells a waiting
  transaction who blocks it.
* A lock request first tries `tryAcquire`. If that fails, the transaction polls every 2 ms with a timed `tryAcquire`.
  In every round it checks its own abort flag and applies the strategy to the current holders.
* **Abort = lazy cancellation** (like `MyTaskLockLazyCancellation` in the toy example): the requester only sets
  `abortRequested` of the victim. The victim notices it at its next checkpoint, which is the start of every lock request and
  every polling round, throws `TransactionAbortedException`, and rolls itself back. We do not interrupt threads.
  Nobody else touches the data or the locks of the victim.
* Variant 1, `OLD_FAVORED` (wound-wait): if the requester is older than a holder, it sets the holder's flag. If it is younger it
  just waits. A restarted transaction **keeps its timestamp**.
* Variant 2, `YOUNG_FAVORED`: the same with the comparison inverted. A restarted transaction gets a new timestamp (it is now the
  youngest and therefore the favored one).

**Why there are no deadlocks.** In variant 1 a transaction waits for a holder only if the holder is older, because
otherwise it aborts the holder. Waiting edges thus always point from younger to older, which cannot form a cycle (timestamps
are unique). A wounded holder always finishes: it either sleeps in `update()` (10 ms), or waits in a polling round and sees its flag
within 2 ms, or it runs to its commit, and then its locks are released anyway. So every wait ends. Variant 2 is symmetric
(edges from older to younger).

**Why the rollback is correct.**

1. A write lock is granted and the tuple updated without a checkpoint in between, and the before image is stored right
   away. So `myWriteLocks[i]` and `beforeImages[i]` always belong to the same tuple, and an abort can never find a
   half-done tuple.
2. `rollback()` restores the before images in reverse order and only afterwards releases the write locks. The owner entry is
   cleared before the permits are given back. Nobody can see an uncommitted or half restored tuple.
3. `committed` is set before the locks are released, a rolled back transaction never sets it.
4. A rolled back transaction releases all read locks (bit set) and clears its lists. Then it sleeps a random, growing
   time (at most 50 ms) and starts again.
5. The flag is only a request. If the victim has already acquired its last lock, it commits normally and the requester
   simply waits for the lock. A stale flag at worst causes one unnecessary abort.

`SelfTest` checks this: a stress test on a tiny table (up to 8 writers, 20-30 updates each, 100-200 tuples, with and
without reader, REPEATABLE_READ and READ_COMMITED, all strategies) logs every commit and afterwards compares **every tuple**
with the log. Each tuple must contain the value and the `modified_by` of its last committer, untouched tuples must be
unchanged, every writer committed exactly once, all locks are free, and the reader saw no dirty or (for REPEATABLE_READ)
non-repeatable reads. A deterministic test locks the same tuples in opposite order. Without a strategy it must deadlock (it
does: the test would be useless otherwise), with each strategy both writers must commit, repeated 20 times. 322 checks, all pass.

**Starvation.** Variant 1 is starvation free, because a transaction keeps its timestamp: it gets older with every restart, and
the oldest transaction is never aborted. Variant 2 is not: in our stress test on a tiny table (8 writers, 200
tuples) no writer finished in 15 s, 1344 aborts, because every restarted writer becomes the youngest and kills the others.
We therefore added an escalation: after 4 aborts a transaction gets a timestamp from a band above all normal ones and keeps it.
Then only transactions that are escalated later can abort it, which can only happen finitely often. With this the tiny
workload finishes in about 2 s.

**The reader.** Every execution of the reader is a new transaction with a new timestamp. In variant 1 it is therefore
usually younger than the writers (except in its first execution) and loses against them. In variant 2 it gets aborted
whenever a writer needs a tuple it holds; this is why variant 2 is slow below.

## Task 3: atomic lock acquisition

`Writer.update_atomic()`: the writer tries to lock all its tuples with a non-blocking `tryAcquire`. If one tuple is locked
by somebody else, it releases everything and waits (`LockingTable.backoff()`), then it starts again. Nothing is modified before all locks
are held, so there is nothing to roll back or restore and no abort is needed. A writer never waits while it holds a lock, so
writers cannot be part of a deadlock (no hold-and-wait). The reader waits with ordinary blocking requests, but only for writers that hold all their
locks and are about to finish.

**Waiting strategies.** With the default workload the writers take all locks in the first few milliseconds, before the reader
holds many. There is never a conflict (0 retries) and every strategy gives the same time of about 1.2 s. To compare
the strategies, the writers start 300 ms after the reader, while it holds millions of locks. Now a writer has to
find a moment in which none of its 100 tuples is read locked, and the reader's pass takes about 0.6 s. Time for all writers [ms], 3 runs:

| waiting strategy | times of the 3 runs [ms] | average [ms] | retries (avg.) | reader executions (avg.) |
|---|---|---|---|---|
| sleep fixed 1 ms | 1444, 1496, 2928 | 1956 | 2887 | 3.0 |
| sleep fixed 5 ms | 6866, 7089, 1368 | 5108 | 2210 | 9.3 |
| sleep fixed 20 ms | 8979, 1674, 23124 | 11259 | 1025 | 29.0 |
| sleep random 1-10 ms | 9566, 6002, 1309 | 5626 | 2398 | 8.0 |
| sleep random, upper bound doubles (exponential, up to 160 ms) | none (60 s timeout, 9 of 10 writers done), 4199, 12584 | 8392 (2 runs) | 820 | 68.3 |
| **wait until the conflicting lock is free** (default) | 1577, 1646, 1302 | **1508** | 69 | 2.7 |

The waiting strategy has a big influence, and polling strategies are unpredictable: a writer needs all its tuples free at the same
moment, a sleeping writer has to hit this short window by chance, and the reader keeps starting new executions as
long as there are writers, so one unlucky writer can wait for a very long time (the timeout in the exponential row). Waiting on
the conflicting tuple wakes the writer exactly when the reader releases it and is the best and most stable strategy,
so it is the default. Very short sleeps are second best, but cost many more retries.

## Task 4: deadlock resolution with a waits-for graph

`Strategy.DETECT`, class [`WaitsForGraph`](src/adb_homework_4/WaitsForGraph.java). Writers use the same abort and rollback
code as in Task 2; only the decision who is aborted differs.

1. **Graph.**
   * a) *Nodes* are transactions, more precisely execution attempts. A node is created in `beginAttempt()` and removed
     when the attempt commits or has rolled back (`endAttempt()`, which also removes all edges from and to the node). A restarted
     transaction is a new node.
   * b) *Edges* are directed. `W -> H` means: W requested tuple `t`, did not get the lock immediately, and H currently holds a conflicting lock
     on `t` (the write owner, or, for a write request, every reader holding a read lock). W has one edge per blocking holder. The
     edges of a waiting transaction are replaced every polling round (2 ms), because the owner of a lock can change while it
     waits. They are removed when the lock is granted, when W is aborted, or when a node disappears.
   * c) *Who checks:* the waiting transaction itself, in every polling round right after it published its edges, by a DFS from its own
     node. Every deadlock is closed by a transaction that starts to wait, so one of its members always finds the cycle. With
     at most `numTasks + 1` nodes this costs nothing compared to a lock wait. All graph methods are synchronized so that the
     detection and the victim choice see a consistent state. Edges can be a few milliseconds old, so every edge of a
     found cycle is validated against the lock table (is H still the holder?) before somebody is aborted. This avoids false deadlocks.
     If a member of the cycle already has an abort request, nobody else is chosen.
2. **Decision.** The victim is the cycle member with the lowest priority: (i) fewest aborts so far, counted only up to 4, (ii) fewest
   locks held (least work lost; the reader with millions of locks is practically never chosen), (iii) youngest.
3. **Abort mechanism.** As in Task 2: abort flag, `TransactionAbortedException` at the next checkpoint (the victim is
   waiting, so within 2 ms), `rollback()` restores before images, releases the write locks and the read locks and removes the node
   with its edges from the graph.
4. **Starvation.** Criterion (i) protects a transaction after it was aborted 4 times; the cap keeps all transactions from converging to
   the same count, which would make the criterion useless. In addition, the random backoff before a restart. A transaction
   keeps its timestamp, which is the final tie breaker.
5. **Concept and tests.** In this order: (a) unit tests of the graph (chain, cycle, stale edges, victim choice, resolving
   a cycle only once), (b) the deterministic two-writer deadlock, (c) the stress test with the commit log (Task 2),
   (d) only then the benchmark. The tests found two real problems: the livelock of variant 2 and
   a victim criterion that levelled all abort counts (strictly "most aborts wins" lets all transactions drift to the same count and then
   aborts the one with the most work; hence the cap).

## Comparison

Default workload (10 writers, 100 updates, reader), `REPEATABLE_READ`, 3 runs each. The lower bound is about 1200 ms
(100 updates x ~12 ms; the run without any locks, READ_UN_COMMITED, needs 1219 ms). Reader: full executions during the run.

| strategy | time of all writers [ms] (3 runs) | avg. | reader executions | writer / reader aborts | resolved deadlocks / retries |
|---|---|---|---|---|---|
| Task 1, no handling | deadlock | - | 0 | - | - |
| Task 2.1 old favored | 1554, 1538, 1468 | 1520 | 2 | 19 / 1 | - |
| Task 2.2 young favored | 3668, 5051, 3595 | 4105 | 1 | 22 / 11 | - |
| Task 3 atomic, wait on conflict | 1203, 1214, 1201 | **1206** | 1 | 0 / 0 | 0 retries |
| Task 4 detection | 2504, 2500, 2505 | 2503 | 1 | 6 / 1 | 7 deadlocks |

* **Atomic acquisition is the fastest** (at the lower bound), because nothing is ever redone.
  It is as fast as READ_COMMITED without any locking problems. Its weakness is the possible starvation
  of a writer (see the waiting strategies), and the writers have to know all their tuples in advance. This is the case here,
  but not in general.
* **Old favored (wound-wait)** is second: its few aborts happen early, while the aborted writers hold little.
  The writers are also practically never aborted in the late phase, because they get older.
* **Young favored** is the slowest: the reader (restarted with a new timestamp after every abort) and the writers abort each other
  often, 33 aborts instead of 20, and some of them late, after much work was done. It is also the only variant that needs an
  anti-starvation mechanism to terminate at all.
* **Detection** needs the cycle to be formed first, so the victim has already done its work. 7 deadlocks cost 1.3 s on top of the
  lower bound here. The result of 2.5 s was the same in all 3 runs. We did not investigate further why each deadlock costs
  about 0.2 s; it is consistent with the aborted writer having to wait for the reader's current pass again, but we did not measure that.
  Its advantage is that it needs no timestamps and no knowledge about the access pattern, and it aborts only if there really is a deadlock
  (wound-wait aborts on every conflict with a younger transaction, also when there would not have been a deadlock).

**Different `numQueriesPerTask`** (Task 2 vs. 3, plus Task 4). Time for all writers [ms]; in square brackets the reader executions, after the slash the
aborts (writers + reader) or retries; average of 3 runs.

| updates per writer | old favored | young favored | atomic | detection |
|---|---|---|---|---|
| 1 | 13 [1.0] / 0 | 13 [1.0] / 0 | 13 [1.0] / 0 | 13 [1.0] / 0 |
| 10 | 317 [1.7] / 15 | 524 [1.0] / 21 | 123 [1.0] / 0 | 1075 [2.0] / 20 |
| 50 | 1020 [2.0] / 24 | 2700 [1.0] / 32 | 607 [1.0] / 0 | 4176 [2.0] / 32 |
| 100 | 1502 [2.0] / 19 | 3726 [1.0] / 32 | 1214 [1.0] / 0 | 3964 [1.3] / 21 |
| 200 | 2680 [2.0] / 19 | 7065 [1.0] / 43 | 2413 [1.0] / 0 | 4720 [1.0] / 4 |

With one update there is nothing to resolve (a transaction with one lock cannot be in a cycle). From 10 updates on, the atomic
variant stays at the lower bound (about `12 ms x numQueriesPerTask`). Old favored adds 0.2-0.7 s (25 % at 200 updates, 2.5 times at 10
updates), young favored is 3-4.5 times and detection 2-9 times above the bound and both vary more (detection at 50 and 100 updates is slower than at 200, simply because it had more
deadlocks there to resolve: 32 vs. 4 aborts; the number of deadlocks depends on the timing of reader and writers and is
the noisiest quantity in these measurements).

**Writers arriving while the reader is running** (300 ms delay, `results/late.txt`): old favored 1229 / 1232 / 1524 ms,
young favored about 3800 ms, atomic 1289-1660 ms, detection about 2600 ms. The order of the strategies stays the same.

## Limitations

* Three runs per configuration on one machine, a fixed random seed and timing noise. Differences of a few 10 % are not
  significant; the factors between strategies (about 3) are.
* The workload has a single reader and a fixed table. A reader that is aborted repeatedly is possible in variants 2 and 4, and the number
  of reader executions is small in all configurations, since the reader runs only as long as the writers.
* `SelfTest` is a plain `main`, no JUnit. With several readers the code should work (the registry of readers does not
  assume one), but it was not tested.

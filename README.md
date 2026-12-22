Skeleton Code of Java-based transaction management system

# Homework 4: locking protocols and deadlocks

The write-up with all results is in [REPORT.md](REPORT.md).

| File | Content |
|---|---|
| `src/adb_homework_4/LockingTable.java` | table, row locks, lock acquisition with the different deadlock strategies (`Strategy`, `Backoff`) |
| `src/adb_homework_4/Transaction.java` | transaction base class: timestamp, abort flag, lock bookkeeping |
| `src/adb_homework_4/Writer.java`, `Reader.java` | the transactions; writers contain the update loops of Task 1-4 including rollback |
| `src/adb_homework_4/WaitsForGraph.java` | waits-for graph, cycle detection, victim selection (Task 4) |
| `src/adb_homework_4/Benchmark.java` | runs one experiment and prints one result line |
| `src/adb_homework_4/SelfTest.java` | graph unit tests, deterministic deadlock, randomized stress test with a check of the final table state |
| `run_benchmarks.sh` | compiles and runs the experiment series, raw results go to `results/` |

```
javac -d build src/adb_homework_4/*.java

# one experiment, e.g. Task 4 with the default workload
java -Xmx4g -cp build adb_homework_4.Benchmark iso=RR strat=detect
# iso=RU|RC|RR|SERIAL  strat=none|old|young|atomic|detect  tasks=10  queries=100  (more options: see Benchmark.java)

# correctness tests (about 4 minutes)
java -Xmx2g -cp build adb_homework_4.SelfTest

# all experiments of the report
./run_benchmarks.sh
```

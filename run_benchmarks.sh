#!/bin/bash
# Compiles the sources and runs the experiments of the report (REPORT.md).
# Usage: ./run_benchmarks.sh [series ...]      series: task1 deadlock deadlock_q task2 backoff late compare   (default: all)
# One JVM per experiment (a deadlocked run cannot be cleaned up). Raw output goes to results/<series>.txt
set -u
cd "$(dirname "$0")"
mkdir -p build results
javac -d build src/adb_homework_4/*.java || exit 1

JAVA="java -Xmx4g -cp build adb_homework_4.Benchmark"

run() {  # run <series> <benchmark args...>
	local series=$1; shift
	$JAVA "$@" | grep '^RESULT' | tee -a "results/$series.txt"
}

series=("$@")
[ ${#series[@]} -eq 0 ] && series=(task1 deadlock deadlock_q task2 backoff late compare)

for s in "${series[@]}"; do
	rm -f "results/$s.txt"
	case $s in
	task1)
		# The four isolation levels without any deadlock handling (RR is expected to deadlock)
		for iso in RU RC RR SERIAL; do run task1 iso=$iso timeout=40; done
		;;
	deadlock)
		# Task 1b: how many writers / updates per writer are needed to see deadlocks in REPEATABLE_READ? 3 trials each
		for q in 1 2 10 100; do
			for n in 1 2 3 5 10; do
				for trial in 1 2 3; do run deadlock iso=RR strat=none tasks=$n queries=$q timeout=20; done
			done
		done
		;;
	deadlock_q)
		# Task 1b, finer: where between 2 and 10 updates per writer do the deadlocks start? 3 trials each
		for q in 3 4 5 6 8; do
			for n in 1 10; do
				for trial in 1 2 3; do run deadlock_q iso=RR strat=none tasks=$n queries=$q timeout=20; done
			done
		done
		;;
	task2)
		# Task 2, 3, 4 with the default workload (10 writers x 100 updates + reader), 3 trials each
		for trial in 1 2 3; do
			for st in old young atomic detect; do run task2 iso=RR strat=$st; done
		done
		;;
	backoff)
		# Task 3: waiting strategies. The writers start 300 ms after the reader, i.e., while it holds many locks. Otherwise
		# the writers grab all their locks before the reader has taken any, and there is nothing to wait for.
		for trial in 1 2 3; do
			for b in "fixed backoffms=1" "fixed backoffms=5" "fixed backoffms=20" "random backoffms=5" "exp backoffms=5" "wait"; do
				run backoff iso=RR strat=atomic delay=300 backoff=$b
			done
		done
		;;
	late)
		# All strategies, writers arrive 300 ms after the reader started, 3 trials each
		for trial in 1 2 3; do
			for st in old young atomic detect; do run late iso=RR strat=$st delay=300 timeout=120; done
		done
		;;
	compare)
		# Task 2 vs. 3 (vs. 4) for different numbers of updates per task
		for q in 1 10 50 100 200; do
			for trial in 1 2 3; do
				for st in old young atomic detect; do run compare iso=RR strat=$st queries=$q timeout=120; done
			done
		done
		;;
	esac
done

#!/usr/bin/env bash
# Homework 4 benchmark: Tasks 2, 3 and 4 on the same machine, same workload, repeated.
#   ./scripts/benchmark_hw4.sh                # 5 repetitions, about 25 minutes
#   HW4_REPEATS=3 ./scripts/benchmark_hw4.sh
# Raw results: results/hw4/runs.csv   Summary (medians): results/hw4/summary.md
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

REPEATS="${HW4_REPEATS:-5}"
QUERIES="${HW4_QUERIES:-50 100 200}"
RESULTS=results/hw4
LOGS="$RESULTS/logs"
OUT=out/hw4-bench
HEAP="-Xmx${HW4_HEAP:-2g}"
mkdir -p "$LOGS" "$OUT"

javac -d "$OUT" LockingTable.java Transaction.java Reader.java Writer.java TimestampLockingTable.java \
  WaitForGraph.java DeadlockDetectionTable.java AtomicLockingBenchmark.java
{
  java -version 2>&1 | head -1
  echo "processors=$(nproc 2>/dev/null || echo ?)"
  echo "repeats=$REPEATS queries=$QUERIES"
} > "$RESULTS/environment.txt"

: > "$RESULTS/runs.csv"
# run <experiment> <label> <java main class and args...>
run() {
  local experiment="$1" label="$2"; shift 2
  local log="$LOGS/${experiment}-${label// /_}-r${rep}.log"
  if ! timeout 300 java "$HEAP" -cp "$OUT" "$@" > "$log" 2>&1; then
    echo "FAILED: $experiment $label (see $log)" >&2
    echo "$experiment,$label,$rep,FAILED" >> "$RESULTS/runs.csv"
    return 0
  fi
  local line
  line="$(grep '^\[RESULT\]' "$log" | tail -1 | sed 's/^\[RESULT\] //; s/ /;/g')"
  echo "$experiment,$label,$rep,$line" >> "$RESULTS/runs.csv"
  echo "  $experiment $label (repetition $rep): $(grep -o 'total_ms=[0-9]*' "$log" | tail -1)"
}

T4=adb_homework_4.DeadlockDetectionTable
T2=adb_homework_4.TimestampLockingTable
T3=adb_homework_4.AtomicLockingBenchmark

for ((rep = 1; rep <= REPEATS; rep++)); do
  echo "Repetition $rep of $REPEATS"
  # A. Tasks 2, 3, 4 side by side: repeatable read, 10 writers, different numbers of updates.
  for q in $QUERIES; do
    run compare "q=$q task2-oldest_first"   $T2 oldest_first rr 10 "$q"
    run compare "q=$q task2-youngest_first" $T2 youngest_first rr 10 "$q"
    run compare "q=$q task3-exponential"    $T3 2 10 "$q"
    run compare "q=$q task4-youngest"       $T4 youngest eager rr 10 "$q"
    run compare "q=$q task4-fewest_locks"   $T4 fewest_locks eager rr 10 "$q"
    run compare "q=$q task4-requester"      $T4 requester eager rr 10 "$q"
  done
  # B. Who checks when: eager vs. PostgreSQL-style timeout vs. background detector.
  for d in eager timeout:10 timeout:100 timeout:1000 periodic:10 periodic:100; do
    run detection "$d" $T4 youngest "$d" rr 10 100
  done
  # C. Heavy contention: 10 writers x 40 updates on only 150 tuples (writer-writer deadlocks).
  for p in youngest fewest_locks requester; do
    run contention "$p" $T4 "$p" eager rr 10 40 150
  done
done

python3 scripts/summarize_hw4.py "$RESULTS/runs.csv" > "$RESULTS/summary.md"
echo "Summary: $RESULTS/summary.md"

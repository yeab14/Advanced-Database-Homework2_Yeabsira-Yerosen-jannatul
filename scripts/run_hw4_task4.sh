#!/usr/bin/env bash
# Homework 4, Task 4: deadlock detection with a waiting graph.
#   ./hw4-task4 test
#   ./hw4-task4 <youngest|fewest_locks|requester> <eager|timeout:MS|periodic:MS> <rc|rr> [writers] [queries] [hot_set]
#   ./hw4-task4 task3 <0|1|2> [writers] [queries]     (Task 3 runner, for comparisons)
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

usage() {
  cat <<'EOF'
Usage:
  ./hw4-task4 test                         run the Task 4 tests (about 1 minute)
  ./hw4-task4 <policy> <detection> <rc|rr> [writers=10] [queries=100] [hot_set=0]
      policy:    youngest | fewest_locks | requester
      detection: eager | timeout:MS | periodic:MS
      hot_set:   > 0 makes writers pick their tuples from [0, hot_set) (stress test)
  ./hw4-task4 task3 <0|1|2> [writers] [queries]   Task 3 with a chosen waiting strategy

Examples:
  ./hw4-task4 youngest eager rr
  ./hw4-task4 fewest_locks periodic:10 rr 10 100
  ./hw4-task4 youngest eager rr 10 40 150
Set HW4_DOT=1 to print each detected cycle as a Graphviz graph.
EOF
}

if [[ $# -eq 0 || "$1" == "-h" || "$1" == "--help" ]]; then
  usage
  exit 0
fi

OUT=out/hw4-task4
mkdir -p "$OUT"
SOURCES=(LockingTable.java Transaction.java Reader.java Writer.java TimestampLockingTable.java
  WaitForGraph.java DeadlockDetectionTable.java AtomicLockingBenchmark.java)
HEAP="-Xmx${HW4_HEAP:-2g}"

if [[ "$1" == "test" ]]; then
  javac -Xlint:all -d "$OUT" "${SOURCES[@]}" tests/DeadlockDetectionTest.java
  exec java "$HEAP" -cp "$OUT" adb_homework_4.DeadlockDetectionTest
fi

javac -d "$OUT" "${SOURCES[@]}"
if [[ "$1" == "task3" ]]; then
  shift
  exec java "$HEAP" -cp "$OUT" adb_homework_4.AtomicLockingBenchmark "$@"
fi
exec java "$HEAP" "-Dhw4.dot=${HW4_DOT:+true}" -cp "$OUT" adb_homework_4.DeadlockDetectionTable "$@"

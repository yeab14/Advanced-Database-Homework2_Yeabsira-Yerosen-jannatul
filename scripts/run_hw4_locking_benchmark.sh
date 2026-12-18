#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

usage() {
  printf '%s\n' 'Usage: ./hw4 <baseline|oldest_first|youngest_first> <ru|rc|rr|serial> [writers] [queries]'
  printf '%s\n' '       ./hw4 test' 'Defaults: 10 writers, 100 updates per writer.'
}

if [[ $# -eq 0 || "$1" == "--help" || "$1" == "-h" ]]; then
  usage
  exit 0
fi

if [[ "$1" == "test" ]]; then
  if [[ $# -ne 1 ]]; then
    usage >&2
    exit 1
  fi
elif (( $# < 2 || $# > 4 )); then
  usage >&2
  exit 1
fi

OUT=out/hw4-locking-benchmark
SOURCES=(LockingTable.java Transaction.java Reader.java Writer.java TimestampLockingTable.java)
mkdir -p "$OUT"

if [[ "$1" == "test" ]]; then
  javac -Xlint:all -d "$OUT" "${SOURCES[@]}" tests/TimestampLockingTableTest.java
  exec java "-Xmx${HW4_HEAP:-1g}" -cp "$OUT" adb_homework_4.TimestampLockingTableTest
fi

javac -d "$OUT" "${SOURCES[@]}"
exec java "-Xmx${HW4_HEAP:-1g}" -cp "$OUT" adb_homework_4.TimestampLockingTable "$1" "$2" "${3:-10}" "${4:-100}"

#!/usr/bin/env python3
"""Turn results/hw4/runs.csv into Markdown tables (median of the repetitions, with min-max)."""
import statistics
import sys
from collections import OrderedDict, defaultdict

COLUMNS = {
    "compare": [("writer_ms", "Writer time (ms)"), ("total_ms", "Total time (ms)"),
                ("reader_executions", "Reader executions"), ("deadlocks", "Deadlocks resolved"),
                ("writer_aborts", "Writer aborts"), ("reader_aborts", "Reader aborts"),
                ("dirty_reads", "Dirty reads"), ("non_repeatable_reads", "Non-repeatable reads")],
    "detection": [("writer_ms", "Writer time (ms)"), ("total_ms", "Total time (ms)"),
                  ("deadlocks", "Deadlocks"), ("avg_resolve_ms", "Avg. time to resolve (ms)"),
                  ("max_resolve_ms", "Max. time to resolve (ms)"), ("detection_runs", "Detector runs"),
                  ("detection_ms", "Time in detector (ms)")],
    "contention": [("writer_ms", "Writer time (ms)"), ("total_ms", "Total time (ms)"),
                   ("deadlocks", "Deadlocks"), ("longest_cycle", "Longest cycle"),
                   ("writer_aborts", "Writer aborts"), ("reader_aborts", "Reader aborts"),
                   ("max_aborts_one_txn", "Max. aborts of one txn"), ("reader_executions", "Reader executions")],
}
TITLES = {
    "compare": "Tasks 2, 3 and 4 compared (repeatable read, 10 writers)",
    "detection": "Task 4: who checks for cycles, and when (youngest victim, 10 writers x 100 updates)",
    "contention": "Task 4: victim policies under heavy contention (10 writers x 40 updates on 150 tuples)",
}

groups = defaultdict(OrderedDict)
failures = defaultdict(int)
verified = defaultdict(set)
with open(sys.argv[1]) as fh:
    for raw in fh:
        exp, label, _rep, rest = raw.rstrip("\n").split(",", 3)
        if rest == "FAILED":
            failures[(exp, label)] += 1
            groups[exp].setdefault(label, [])
            continue
        values = dict(kv.split("=", 1) for kv in rest.split(";") if "=" in kv)
        groups[exp].setdefault(label, []).append(values)
        if "verified" in values:
            verified[(exp, label)].add(values["verified"])


def cell(runs, key):
    nums = [float(r[key]) for r in runs if key in r]
    if not nums:
        return "–"
    med = statistics.median(nums)
    fmt = (lambda x: f"{x:,.0f}") if all(n.is_integer() for n in nums) else (lambda x: f"{x:,.2f}")
    return fmt(med) if min(nums) == max(nums) else f"{fmt(med)} ({fmt(min(nums))}–{fmt(max(nums))})"


reps = max((len(r) for g in groups.values() for r in g.values()), default=0)
print("# Homework 4 benchmark\n")
print(f"Median of {reps} repetitions per row; min–max in brackets. Same machine and workload for every row.\n")
for exp in ("compare", "detection", "contention"):
    if exp not in groups:
        continue
    cols = COLUMNS[exp]
    print(f"## {TITLES[exp]}\n")
    print("| Run | " + " | ".join(h for _, h in cols) + " | Checks |")
    print("|---|" + "---:|" * len(cols) + "---|")
    for label, runs in groups[exp].items():
        checks = ", ".join(sorted(verified[(exp, label)])) or "–"
        if failures[(exp, label)]:
            checks += f", {failures[(exp, label)]} FAILED"
        print(f"| {label} | " + " | ".join(cell(runs, k) for k, _ in cols) + f" | {checks} |")
    print()

# Advanced Database – Homework 3 (Homework 2 revisited)

Group: Yeabsira Dereje Alemayhu, Yerosen Hunduma Demise, Jannatul Ferdousi Sohana
Deadline: 24.11.2026 01:00 (Blackboard)

This README explains how to set up and run our solution, and how to check each point of the Homework 3 sheet. The Homework 2 programs are still in the project and unchanged; they are described briefly at the end.

The slides are in `docs/Advanced_Database_HW3_Presentation_Final.pptx`.

---

## 1. Requirements

- Java 17 or newer. We used OpenJDK 25. The code also compiles with `--release 17`.
- PostgreSQL 16 or newer. We used PostgreSQL 18.6.
- The JDBC driver is included: `lib/postgresql-42.2.18.jar`.
- Client and database on the same machine, as recommended in the sheet.
- For the full benchmark script you need `bash` and `python3`. On Windows, use Git Bash or WSL for that one script. All other commands also work with `hw.cmd`.

Our test machine: Linux laptop, 8 logical CPUs, 50,000 rows in `blocking_data`.

## 2. Setup

**Step 1: create the database user and database.** If you already have the Homework 2 database, skip this step. On Linux, our script does it for you (it needs `sudo` for the `postgres` user):

```bash
./scripts/setup_db.sh
```

Or do it by hand in `psql` as a superuser:

```sql
CREATE USER hw2 WITH PASSWORD 'hw2' CREATEDB;
CREATE DATABASE adb_hw2 OWNER hw2;
```

**Step 2: connection settings.** Copy the example file and change the values if needed (for example the port):

```bash
cp .env.example .env
```

```text
HW2_DB_HOST=127.0.0.1
HW2_DB_PORT=5432
HW2_DB_NAME=adb_hw2
HW2_DB_USER=hw2
HW2_DB_PASSWORD=hw2
```

**Step 3: first run.** The `hw` script compiles the code and starts the program. This runs the stream for 10 seconds:

```bash
./hw WorkloadStream -Dhw3.seconds=10        # Linux / macOS
hw WorkloadStream -Dhw3.seconds=10          # Windows cmd
.\hw WorkloadStream "-Dhw3.seconds=10"      # Windows PowerShell (quotes are needed around -D options)
```

If the last lines start with `[DONE]`, everything works. The program creates and loads the table itself (50,000 rows). Loading is not part of the measured time.

## 3. How to check each requirement

All commands below are for Linux / macOS. On Windows, replace `./hw` with `hw` (see Step 3).

### Task 1.1 – New transaction types

Every transaction draws its own random number `p` in [0, 1). The code is in `src/WorkloadStream.java` (`Txn`, `kindOf`, and `commitRead`, `commitInsert`, `commitScan`, `commitWrite`).

| p | Type | What it does |
|---|---|---|
| p < 0.6 | Read | 3 × `SELECT data_value FROM blocking_data WHERE data_id = ?` on 3 different random rows, then prints the sum |
| 0.6 ≤ p < 0.7 | Insert | inserts one new row with `data_id = 50000 + i` |
| 0.7 ≤ p < 0.8 | Scan | `SELECT sum(data_value) FROM blocking_data`, then prints the sum |
| p ≥ 0.8 | Write | 3 × `UPDATE ... WHERE data_id = ?`, each update must change exactly one row |

Isolation level is READ COMMITTED. The ids of a write transaction are used in the order they were drawn. We never sort them.

**How to check:**

```bash
./hw WorkloadStream -Dhw3.seconds=10 -Dhw3.verbose=true
```

- You see lines like `read worker 2 ids=[...] sum=...`, `insert worker ...`, `scan worker 1 sum=...` and `write worker ...`.
- The line `[DONE] observed mix read=..% insert=..% scan=..% write=..%` should be close to 60/10/10/20.
- Run the command a second time. The first line now says `Restart cleanup: removed N inserted tuple(s)`. This shows that the rows inserted in the previous run are deleted before the new run starts (sheet point 1.1c).

Without `-Dhw3.verbose=true`, only the read and scan lines are printed. These are the ones the sheet asks for.

### Task 1.2 – Continuous stream and equilibrium

We start W worker threads (`-Dhw3.threads`, default 4). Each worker has its own connection. It takes the next transaction number from a shared counter, runs the transaction until COMMIT, and then takes the next one. There is no queue and no extra generator thread.

**How we found the equilibrium:** a worker only starts a new transaction after its previous one has committed. So the number of new transactions is always equal to the number of committed transactions, and exactly W transactions are running at any time. We did not have to tune an arrival rate. With a separate generator, a rate that is too high makes the queue grow without limit, and a rate that is too low leaves the database idle.

We also checked it with Little's law (throughput = W / average time per transaction). For 16 workers, 16 / 3.87 ms = 4,130 transactions/s expected; we measured 4,034.

**How to check:**

```bash
./hw WorkloadStream -Dhw3.threads=4 -Dhw3.seconds=30
```

- Every 5 seconds the line `[stream] in-flight=4/4 committed=...` is printed. The number of running transactions stays at 4.
- At the end: `[DONE] equilibrium check: workers=4, peak in-flight=4, in-flight after the tail=0`.

**Every transaction commits.** Reads and scans never wait for locks, and inserts use new ids, so only write transactions can deadlock. A write that is aborted (`40P01` deadlock or `40001`) is rolled back, waits a random 1–40 ms, and runs again with the same statements in the same order. After 3 aborts, it takes a fair lock in exclusive mode, so no other write runs at the same time and it cannot deadlock again.

With 50,000 rows we saw no deadlocks at all. To test the retry logic, use a table with only 6 rows so that writes collide all the time:

```bash
./hw WorkloadStream -Dhw3.tuples=6 -Dhw3.threads=8 -Dhw3.transactions=2000
```

Our result: all 2,000 transactions committed, 386 deadlock retries, 65 escalations, at most 3 aborts for one transaction. The run is slow (about 8 txn/s) because PostgreSQL only detects a deadlock after `deadlock_timeout` = 1 s.

The 6-row table is only for this test. The next normal run reloads the table with 50,000 rows.

### Task 1.3 – Throughput and number of threads

There are two ways to run the stream:

- `-Dhw3.seconds=N`: run for N seconds (used for the demo).
- `-Dhw3.transactions=N`: run exactly the first N transactions and measure how long they take. We used this for all benchmarks, because then every run does exactly the same work.

Transaction number i always gets the same random values (fixed seed `hw3.streamSeed`). So the serial run and every run with threads execute exactly the same transactions. We checked this: the per-type counts are the same in every run (5,969 / 1,015 / 1,041 / 1,975).

**Single runs, for example:**

```bash
./hw WorkloadStream -Dhw3.threads=1 -Dhw3.transactions=10000
./hw WorkloadStream -Dhw3.threads=8 -Dhw3.transactions=10000
```

Look at `[DONE] throughput ... txn/s`.

**Full benchmark** (about 15 minutes):

```bash
./scripts/benchmark_hw3_task2.sh
```

It does one warm-up run that is not recorded. Then it runs serial and 1, 2, 4, 8, 16 workers, for the original and the improved client, plus the ablation (one fix at a time, 4 workers), 5 times each. That is 80 measured runs. The raw data goes to `results/throughput/throughput.csv` and the summary table to `results/throughput/throughput.md`.

Results show that the speed-up is not linear (see section 4).

### Task 1.4 – Live demo (30 seconds)

```bash
./hw WorkloadStream -Dhw3.threads=4 -Dhw3.seconds=30
```

What to look at: the `Restart cleanup` line, the read and scan sums, the `[stream] in-flight=4/4` lines, and the `[DONE]` block (throughput, mix, retries, time per transaction type, equilibrium check).

The demo runs for 30 seconds and inserts about 7,000 new rows, so the table grows and the scans get slower. That is why its throughput (about 2,500 txn/s on our laptop) is lower than in the benchmark, which runs exactly 10,000 transactions after a warm-up.

### Task 2.1 – Serial execution

`src/SerialWorkloadStream.java` runs the same program with exactly one worker: one transaction at a time, same stream, same SQL, same client code.

```bash
./hw SerialWorkloadStream -Dhw3.transactions=10000 -Dhw3.profile=original
./hw WorkloadStream -Dhw3.threads=8 -Dhw3.transactions=10000 -Dhw3.profile=original
```

Compare the two `[DONE] committed 10000 of 10000 transactions in ... s` lines. In the serial run, `peak in-flight=1`.

Run each command once before you measure. Without a warm-up, the CPU power saving on a laptop can make the first run up to 3 times slower (see "Unexpected results").

### Task 2.2 – Bottleneck analysis

The full analysis is in `docs/bottleneck-analysis.md`. We used:

1. Our own time measurement per transaction type (printed as `[DONE] latency per kind`).
2. Java Flight Recorder (JFR).
3. `EXPLAIN (ANALYZE, BUFFERS)` in PostgreSQL.
4. Changing one thing at a time (the ablation in the benchmark).

`pg_stat_statements` and `log_min_duration_statement` need superuser rights, which our database user `hw2` does not have. That is why we measured the time per statement type in the client.

**Main findings:**

| | Bottleneck | Evidence | What we did |
|---|---|---|---|
| B1 | Full table scan uses server CPU | 10% of the transactions, about 50% of the time; seq scan over all rows, all in memory | Nothing in the query (not allowed); more workers run more scans at once. A parallel scan was slower. |
| B2 | TLS encryption on the local connection | JFR: most client CPU in AES-GCM code (`GHASH.processBlocks`, `CounterMode.implCrypt`) | `sslmode=disable` for 127.0.0.1 |
| B3 | One network round trip per statement | JFR: workers mostly wait in `SocketRead` | Autocommit for single-statement transactions (insert, scan) |
| B4 | Console output | `System.out` flushes and locks on every line | 64 KiB buffer, flushed every 5 s; all required sums are still printed |
| B5 | WAL flush on every commit | `synchronous_commit=off` gives +37% | Measured only, not used, because it gives up durability |
| B6 | 1 s deadlock timeout | only in the 6-row stress test | Needs superuser to change |

**How to check the query plans:**

```bash
set -a; source <(tr -d '\r' < .env); set +a
PGPASSWORD="$HW2_DB_PASSWORD" psql -h "$HW2_DB_HOST" -p "$HW2_DB_PORT" -U "$HW2_DB_USER" -d "$HW2_DB_NAME" \
  -c "EXPLAIN (ANALYZE, BUFFERS) SELECT data_value FROM blocking_data WHERE data_id = 42;" \
  -c "EXPLAIN (ANALYZE, BUFFERS) SELECT sum(data_value) FROM blocking_data;"
```

The point lookup uses `Index Scan using blocking_data_pkey` with 3 buffer hits. The sum uses `Seq Scan` over all rows, with only `shared hit` buffers (no disk reads).

**How to check the profiler result:**

```bash
./hw WorkloadStream -Dhw3.profile=original -Dhw3.threads=4 -Dhw3.transactions=10000 \
  -XX:StartFlightRecording=filename=run.jfr,settings=profile > jfr-run.log
jfr view hot-methods run.jfr
```

With the original client, the encryption methods are at the top. Run it again with `-Dhw3.profile=optimized` and they are gone.

### Task 2.3 – Fixes

The improved client is the default (`-Dhw3.profile=optimized`). `-Dhw3.profile=original` gives the client from Task 1, before the fixes. Each fix can also be switched on its own:

| Option | Fix |
|---|---|
| `-Dhw3.sslmode=disable` | no TLS on the local connection (B2) |
| `-Dhw3.autocommitSingle=true` | insert and scan in one round trip (B3) |
| `-Dhw3.bufferedOutput=true -Dhw3.verbose=false` | buffered output (B4) |
| `-Dhw3.asyncCommit=true` | `synchronous_commit=off` (B5, only measured, not used) |

What we did not change, as required by the sheet: the table schema, the SQL statements, the order of the write operations, and the JDBC connection to PostgreSQL.

Example: original client plus one fix, with 4 workers:

```bash
./hw WorkloadStream -Dhw3.profile=original -Dhw3.sslmode=disable -Dhw3.threads=4 -Dhw3.transactions=10000
```

### Task 2.4 – Comparison with serial execution

See section 4 below, `results/throughput/throughput.md`, and the slides. The "unexpected results" are also in section 4.

## 4. Our results

Same 10,000 transactions in every run, one warm-up run first, median of 5 runs. Speed-up is compared to serial execution with the original client. 0 deadlock retries in all runs.

| Client | Execution | Workers | Time (s) | Throughput (txn/s) | Speed-up |
|---|---|---:|---:|---:|---:|
| original | serial | 1 | 7.54 | 1,327 | 1.00× |
| original | threads | 2 | 4.79 | 2,089 | 1.57× |
| original | threads | 4 | 3.61 | 2,769 | 2.09× |
| original | threads | 8 | 3.12 | 3,207 | 2.42× |
| original | threads | 16 | 3.12 | 3,205 | 2.42× |
| improved | serial | 1 | 6.56 | 1,523 | 1.15× |
| improved | threads | 4 | 3.14 | 3,189 | 2.40× |
| improved | threads | 8 | 2.59 | 3,858 | 2.91× |
| improved | threads | 16 | 2.48 | 4,034 | 3.04× |

One fix at a time (original client, 4 workers): autocommit +1.2%, buffered output +1.5%, TLS off +15.1%, all three together +15.2%. With `synchronous_commit=off` it would be +37.3%, but we did not use that.

**Unexpected results:**

- The same serial run first gave 417, 480 or 1,336 txn/s. The laptop keeps the CPU slow (power saving) when only one connection is active, so the serial baseline was too low and the speed-up with threads looked bigger than 8×. After adding a warm-up run, serial was stable (1,314–1,376 txn/s) and the real speed-up was 2.4× with 8 workers.
- The speed-up is far from linear, and 16 workers are not faster than 8 with the original client. Client and PostgreSQL share the same 8 cores, and the scans need a lot of CPU.
- We expected console output to be the main client bottleneck. It gave only +1.5%. TLS on the local connection was much more important (+15%).
- Unlike Homework 2, there were no deadlocks: with 50,000 rows, two write transactions almost never touch the same rows.

## 5. All options

| Option | Default | Meaning |
|---|---|---|
| `hw3.threads` | 4 | number of workers (always 1 for `SerialWorkloadStream`) |
| `hw3.seconds` | 30 | run for this many seconds |
| `hw3.transactions` | 0 | if > 0: run exactly this many transactions instead |
| `hw3.profile` | optimized | `original` = client before the fixes |
| `hw3.verbose` | false (optimized), true (original) | also print insert and write lines |
| `hw3.tuples` | 50000 | rows in the table (only changed for the stress test) |
| `hw3.queries` | 3 | reads per read transaction, updates per write transaction |
| `hw3.streamSeed` | 20261124 | seed for the transaction stream |
| `hw3.seed` | 123456 | seed for the initial `data_value`s |
| `hw3.escalateAfter` | 3 | aborts before a write runs alone |
| `hw3.sslmode`, `hw3.autocommitSingle`, `hw3.bufferedOutput`, `hw3.asyncCommit` | from the profile | single fixes (Task 2.3) |

## 6. Files

| File | What it is |
|---|---|
| `src/WorkloadStream.java` | Task 1 and Task 2.3: the stream, the four transaction types, retries, fixes, output |
| `src/SerialWorkloadStream.java` | Task 2.1: serial execution |
| `src/ConnectionFactory.java` | JDBC connection from `.env` |
| `scripts/benchmark_hw3_task2.sh` | full benchmark |
| `scripts/summarize_hw3.py` | turns the CSV into the summary table |
| `results/throughput/throughput.csv`, `throughput.md` | our measurements |
| `docs/bottleneck-analysis.md` | Task 2.2 in detail |
| `docs/Advanced_Database_HW3_Presentation_Final.pptx` | slides |
| `results/throughput/throughput-task2-old-machine.*` | an earlier test on a different machine (4 CPUs, PostgreSQL 16, no fixed stream); not compared with the numbers above |

## 7. Contributions

| Member | Work | Share |
|---|---|---|
| Yeabsira Dereje Alemayhu | Task 1: transaction types, continuous stream, equilibrium, restart cleanup | 33% |
| Yerosen Hunduma Demise | Serial version, benchmarks, thread tests, live demo | 33% |
| Jannatul Ferdousi Sohana | Bottleneck analysis, fixes, slides | 33% |

Sources and tools: PostgreSQL documentation (EXPLAIN, MVCC, `synchronous_commit`, `deadlock_timeout`), pgJDBC documentation (`sslmode`), JDK Flight Recorder, Little's law (J. Little, 1961). We used Claude (AI) to help prepare the slides.

## 8. Homework 2 programs

The Homework 2 classes are unchanged and can still be run:

```bash
./hw Blocking          # range updates that deadlock; aborted tasks are not restarted
./hw RestartBlocking   # aborted transactions are restarted until they commit
./hw NoLiveLocks       # restart with random backoff and a fair queue after 3 aborts
./hw all               # all three in order
```

Options: `-Dhw2.tasks` (default 30), `-Dhw2.queries` (default 3), `-Dhw2.aging` (default 3, only `NoLiveLocks`).

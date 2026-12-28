# Perennial benchmarks

This repository holds the benchmarks behind the numbers of [Perennial](https://github.com/suleymanozkeskin/perennial) 0.9.0,
a task queue and workflow engine on PostgreSQL. You can run each engine alone or all of them, and compare your result with ours.

There are two benchmarks:

| Benchmark | Question | Unit |
|---|---|---|
| Durable functions | How fast does an engine run a function whose steps it records? | finished runs per second |
| Queue | How fast does a library empty a full queue? | finished jobs per second |

Both measure the cost of the engine. The steps and most jobs do no work, so real programs are slower than these numbers.

## Durable functions

**One run** is a function with 10 steps, one after the other. A step writes a time mark and returns.

**Load.** A driver keeps 8 (or 96) runs open. When one run ends, it starts the next one at once.

**Measured part.** The first 5 seconds are not counted. Then the benchmark counts the runs that end in 29.8 seconds. Each
engine has 3 rounds, in another order in each round. The table shows the best round, the median and the lowest one.

The engines run a step in one of two ways. **Compare only rows of the same way.**

| How a step runs | Engines here |
|---|---|
| In the process of the function | Perennial inline steps, DBOS steps, Temporal local activities |
| Dispatched to a worker | Perennial queued steps, Temporal activities, Hatchet child tasks, Inngest Python steps |

All engines run Python programs, so the language is the same in every row.

### Our result

Runs per second, the best valid run of each engine, with its day (December 2026):

| How a step runs | Engine | 8 open runs | 96 open runs |
|---|---|---:|---:|
| In the process | DBOS 3.9.0 | 444 (28 Dec) | 481 (28 Dec) |
|  | Perennial, run_inline_step | 238 (27 Dec) | 273 (27 Dec) |
|  | Temporal 1.33.0, local activities | 167 (28 Dec) | 207 (28 Dec) |
| Dispatched | Perennial, run_step | 64.4 (27 Dec) | 114 (27 Dec) |
|  | Temporal 1.33.0, activities, raised request limits | not run | 61.6 (27 Dec) |
|  | Temporal 1.33.0, activities, default request limits | 50.3 (27 Dec) | 55.0 (28 Dec), requests refused |
|  | Inngest 1.57.0, self-hosted, Python | 4.83 (28 Dec) | 33.7 (28 Dec) |
|  | Hatchet, SDK 2.2.0 | 15.4 (28 Dec) | 25.8 (28 Dec) |

Perennial 0.9.0 ran as two builds with the same engine code: commit `f43a6eb52e` on 27 December and `0c08938a42` on 28 December.

Speed is one half. The other half is what an engine records, and what it does with a step that ran when its process died:

| Engine | When a step is on record | A step that ran at the crash |
|---|---|---|
| Perennial (both forms) | before it starts, and after it ends | ends with a recorded loss; runs again only when its retry policy lists the loss |
| DBOS | after it ends | runs again |
| Temporal, local activities | when the workflow task ends: here, all 10 steps together | runs again, and the finished steps of that workflow task too |
| Temporal, activities | before it starts, and after it ends | runs again after its timeout |
| Hatchet | before it starts, and after it ends | runs again on another worker |
| Inngest | after it ends | runs again, 4 retries by default |

### Read this with the numbers

- With 96 open runs, the Temporal server refuses requests at its default limit of 2,400 per second for a namespace. The row with
  raised limits changes 7 request limits and nothing else (`durable/temporal_raised_limits.yaml`).
- DBOS has no driver: its 8 processes start their own runs.
- Inngest is the self-hosted server, not Inngest Cloud. Its queue is polled every 150 ms, the default. It keeps the state of its runs
  in Redis, which writes each change to disk before it answers (`appendfsync always`).

## Queue

A producer puts 20,000 jobs into the queue. Then the workers start and empty it.

**Measured part.** The rate between the moment when 10 % of the jobs have ended and the moment when 90 % have ended ("steady
jobs per second"). The start of the workers and the time to send the jobs are not in it. Each library has 3
rounds in each chart. When they differ by more than 10 %, it gets up to 3 more.

| Chart | Id | What the jobs do | Shape |
|---|---|---|---|
| No work, 8 processes × 1 job each | `no-work-1-per-process` | nothing | 1 job at a time in each process |
| No work, 8 processes × 100 jobs each | `no-work-100-per-process` | nothing | 100 jobs at a time in each process (coroutines or greenlets) |
| Mixed I/O and CPU jobs | `mixed-io-and-cpu` | 18,000 I/O jobs wait 100 ms, 2,000 CPU jobs compute for about 100 ms | set by each library |

Each library uses the settings that its own docs give for speed. `queue/libs/<library>/setups.toml` has every setting with a link to
its source.

### Our result

Steady jobs per second, the best valid run of each library, the fastest with 1 job per process first:

| Library | Version | Broker | No work, 8 processes × 1 job each | No work, 8 processes × 100 jobs each | Mixed I/O and CPU jobs |
|---|---|---|---:|---:|---:|
| ArdiQ | 1.2.1 | Redis | 7,255 | 28,616 | 981 |
| Perennial | 0.9.0 | PostgreSQL | 6,450 | 19,628 | 946 |
| Procrastinate | 3.11.0 | PostgreSQL | 3,103 | 4,126 | 384 |
| Dramatiq | 2.2.1 | Redis | 2,103 | 21,354 | 667 |
| AsyncTasQ | 1.7.0 | Redis | 1,529 | 32,861 | 1,008 |
| Celery | 5.7.0 | Redis | 1,163 | 2,396 | 309 |
| pgqueuer | 2.0.0 | PostgreSQL | 1,135 | 10,670 | 946 |
| Taskiq | 0.13.0 | Redis | 908 | 12,097 | 644 |
| RQ | 3.0.0 | Redis | 565 |  | 430 |
| Huey | 3.5.4 | Redis | 398 | 18,598 | 703 |

Perennial: the two charts with no work with commit `f43a6eb52e` on 27 December, the mixed chart with commit `0c08938a42` on 28 December.
RQ runs one job in each process, so it has no number for 100 jobs in each process. The other libraries ran in an earlier session than Perennial, on another server
of the same type.

## Run it

You need a Linux server that does nothing else, with root, cgroup v2 and at least 8 physical cores. **`host/provision.sh` changes the
system:** it installs Docker, raises kernel limits and stops system timers. Do not run it on a machine that you use for other work.

```sh
host/provision.sh        # once: Docker, uv, Python 3.13, limits
host/setup.sh            # the environment of every engine and library, from the lock files
./bench list             # the names of the engines and libraries
```

One engine or library, as a short test that it works:

```sh
./bench check durable dbos
./bench check queue celery
```

The measurement:

```sh
./bench run durable perennial_inline dbos temporal_local_activities     # some engines
./bench run durable                                                     # all: about 40 minutes
./bench run queue perennial procrastinate                               # some libraries
./bench run queue                                                       # all
```

Each command prints a table with the best, the median and the lowest valid round, and writes it to `summary.md` in its folder below `results/`. Every run has a `result.json` beside it.
`./bench clean` removes the containers that a killed run left.

## When a run counts

A run is left out of the table when one of these checks fails:

- The host was quiet before it: processor use below 5 %, and less than 16 MiB waiting to be written to disk.
- The host was free during it: programs outside the run used at most half a processor on average (`queue/harness/src/harness/validity.py`).
- No step ran twice, no job was lost, and no job ran twice.
- Every started run is completed in the tables of the engine. Without this, the run fails.

## Compare your result with ours

1. Run the engines that you compare **in one command**. The speed of a cloud server changes by itself: on ours, the same
   engine moved by up to 15 % between rounds.
2. Compare the order and the ratios, not the numbers. Your processor and disk are different. The disk matters most, because
   each step waits for a commit.

Our files are in `results/published-0.9.0/`: every durable run, every queue run of Perennial and of the other libraries, and
`conditions.json` with the hardware, the versions and the measured windows in UTC.

## The conditions

| | |
|---|---|
| Hardware of our result | 8 cores with 2 threads each (AMD EPYC-Milan), 64 GB, a dedicated cloud server |
| PostgreSQL | 18, `fsync` and `synchronous_commit` on, `max_connections = 200`, everything else at its default |
| Processors | cores 1 to 3 for the database, 4 to 7 for the engine or library, 8 for the driver and the harness |
| Processes | 8 for every engine and library |
| Images | pinned by digest in `durable/run.py` and `queue/harness/src/harness/brokers.py` |

## What is where

| Path | Content |
|---|---|
| `bench` | the one command |
| `durable/run.py` | one durable run: servers, workers, window, checks |
| `durable/*_app.py` | the function in each engine |
| `queue/harness/` | the queue harness and its tests |
| `queue/libs/` | one adapter for each library |
| `host/` | the set-up of the server |
| `results/published-0.9.0/` | our result |

A correction to the set-up of an engine or library is welcome: open an issue with a link to the docs that it comes from.

## Licence

MIT, see `LICENSE`.

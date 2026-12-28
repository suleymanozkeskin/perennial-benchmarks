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
engine has 3 rounds, in another order in each round. The result of a session is the median of its rounds.

The engines run a step in one of two ways. **Compare only rows of the same way.**

| How a step runs | Engines here |
|---|---|
| In the process of the function | Perennial inline steps, DBOS steps, Temporal local activities |
| Dispatched to a worker | Perennial queued steps, Temporal activities, Hatchet child tasks, Inngest Python steps |

All engines run Python programs, so the language is the same in every row.

### Our result

Runs per second. Each number is the median of 3 rounds, from the best session of that engine (December 2026). The rule is the same for every engine:

| How a step runs | Engine | 8 open runs | 96 open runs | Session |
|---|---|---:|---:|---|
| In the process | DBOS 3.9.0 | 419 | 426 | 28 Dec |
|  | **Perennial, `run_inline_step`** | **230** | **264** | 27 Dec |
|  | Temporal 1.33.0, local activities | 160 | 180 | 28 Dec |
| Dispatched | **Perennial, `run_step`** | **64.1** | **114** | 27 Dec |
|  | Temporal 1.33.0, activities, raised request limits | not run | 61.1 | 27 Dec |
|  | Temporal 1.33.0, activities, default request limits | 51.9 | 54.6, requests refused | 27 Dec |
|  | Inngest 1.57.0, self-hosted, Python | 4.83 | 33.5 | 28 Dec |
|  | Hatchet, SDK 2.2.0 | 14.8 | 25.8 | 28 Dec |

Perennial is the release candidate of 0.9.0, commit `f43a6eb52e`.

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

**Keeps the return value** says if the library stores what each job returns, so that a caller can read it later, and where. A library with "no" stores at most the final status of a job. Storing the value is one more thing to write for each job.

### Our result

Steady jobs per second. Each number is the median of 3 to 6 rounds, from the best session of that library. The table starts with the fastest library with 1 job
in each process:

| Library | Version | Broker | Keeps the return value | No work, 8 processes × 1 job each | No work, 8 processes × 100 jobs each | Mixed I/O and CPU jobs |
|---|---|---|---|---:|---:|---:|
| Perennial | 0.9.0 | PostgreSQL | yes, in PostgreSQL | 6,384 | 19,442 | 942 |
| ArdiQ | 1.2.1 | Redis | yes, in Redis | 6,232 | 28,216 | 978 |
| Procrastinate | 3.11.0 | PostgreSQL | no | 2,886 | 4,068 | 407 |
| Procrastinate | 3.12.0 | PostgreSQL | no | 2,877 | 3,372 | 378 |
| Dramatiq | 2.2.1 | Redis | yes, in Redis | 2,095 | 21,247 | 665 |
| AsyncTasQ | 1.7.0 | Redis | no | 1,423 | 31,693 | 1,005 |
| pgqueuer | 2.0.0 | PostgreSQL | no | 1,240 | 11,449 | 950 |
| pgqueuer | 2.4.0 | PostgreSQL | no | 1,196 | 25,407 | 920 |
| Celery | 5.7.0 | Redis | yes, in Redis | 1,151 | 2,232 | 299 |
| Taskiq | 0.13.0 | Redis | yes, in Redis | 895 | 12,073 | 640 |
| RQ | 3.0.0 | Redis | yes, in Redis | 549 |  | 426 |
| Huey | 3.5.4 | Redis | yes, in Redis | 398 | 18,434 | 688 |

Perennial is commit `f43a6eb52e`. RQ runs one job in each process, so it has no number for 100 jobs in each process. The other
libraries ran in an earlier session, on another server of the same type; pgqueuer and Procrastinate also ran on the server of Perennial.
Two libraries have two rows, one for each version that ran.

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

Our files are in `results/published-0.9.0/`: the durable runs, the queue runs of Perennial and of the other libraries, and
`conditions.json` with the hardware, the versions and the measured windows in UTC. `python3 results/published.py` makes our numbers from these files.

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

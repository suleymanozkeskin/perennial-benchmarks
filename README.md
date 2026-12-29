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

All engines run Python programs. The rows of Perennial's TypeScript client (on Bun) and Rust client are the exception.

### Our result

Runs per second. Each number is the median of 3 rounds, from the best session of that engine (December 2026). The rule is the same for every engine:

| How a step runs | Engine | 8 open runs | 96 open runs | Session |
|---|---|---:|---:|---|
| In the process | DBOS 3.9.0 | 419 | 426 | 28 Dec |
|  | Perennial, Rust client, inline steps | 257 | 266 | 29 Dec |
|  | Perennial, TypeScript client (Bun), inline steps | 244 | 267 | 29 Dec |
|  | **Perennial, `run_inline_step`** | **238** | **272** | 29 Dec |
|  | Temporal 1.33.0, local activities | 160 | 180 | 28 Dec |
| Dispatched | Perennial, Rust client, queued steps | 68.1 | 115 | 29 Dec |
|  | Perennial, TypeScript client (Bun), queued steps | 64.2 | 115 | 29 Dec |
|  | **Perennial, `run_step`** | **64.1** | **115** | 29 Dec |
|  | Temporal 1.33.0, activities, raised request limits | not run | 61.1 | 27 Dec |
|  | Temporal 1.33.0, activities, default request limits | 51.9 | 54.6, requests refused | 27 Dec |
|  | Inngest 1.57.0, self-hosted, Python | 4.83 | 33.5 | 28 Dec |
|  | Hatchet, SDK 2.2.0 | 14.8 | 25.8 | 28 Dec |

Perennial is the release candidate of 0.9.0: the Python client is commit `2574343cac`, the TypeScript and Rust clients are commit `a7aeeb1440`.
The engine code is the same in both. The three clients ran in the same sessions, with Bun 1.4.4 and rustc 1.95.0.

In every row of the Rust client, here and in the queue tables, the runtime of the worker program has 2 threads (`TOKIO_WORKER_THREADS=2`), as many
as the Python and TypeScript workers use. The docs give this setting for a worker with a core of its own (`ParentCpu::OwnCore`): the two charts
without work. In the other rows it is a choice of this benchmark.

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

### What a job gets

Perennial is the only library here with "yes" in every yes-or-no column. This is what a job gets in each library, at the version that ran and with the broker of the tables below:

| Library | Keeps the return value | Types of input and result checked | Idempotency key on send | Every attempt on record | Worker dies during a job | Late worker cannot overwrite | Durable multi-step workflows | Send in your own transaction | Web UI for the runs |
|---|---|---|---|---|---|---|---|---|---|
| **Perennial** 0.9.0 | [**yes**](https://suleymanozkeskin.github.io/perennial/tasks/retrieving-results/#waiting-for-the-end), in PostgreSQL, 7 days by default | [**yes**](https://suleymanozkeskin.github.io/perennial/tasks/errors/), by the type checker and at run time | [**yes**](https://suleymanozkeskin.github.io/perennial/tasks/sending-tasks/#keys), also after the end, for a time that you set | [**yes**](https://suleymanozkeskin.github.io/perennial/tasks/retrieving-results/#input-and-attempts), with start, end and cause | [The loss is recorded](https://suleymanozkeskin.github.io/perennial/workers/heartbeats-recovery/#what-a-lost-run-does-with-a-retry-policy). It runs again only when its retry policy allows it, so no side effect runs a second time without your choice | [**yes**](https://suleymanozkeskin.github.io/perennial/concepts/fencing-token/#why-and-when), every late write to its tables is refused | [**yes**](https://suleymanozkeskin.github.io/perennial/concepts/workflows/durable-functions/), durable functions and graphs | [**yes**](https://suleymanozkeskin.github.io/perennial/operations/send-in-your-transaction/) | [**yes**](https://suleymanozkeskin.github.io/perennial/monitoring/web-ui-overview/), in the library |
| ArdiQ 1.2.1 | [**yes**](https://github.com/17tayyy/ardiq/blob/v1.2.1/docs/src/content/docs/guides/results.md#fetching-the-result), in Redis, 5 minutes by default | [partly](https://github.com/17tayyy/ardiq/blob/v1.2.1/docs/src/content/docs/guides/tasks.md#type-checking), the input, by the type checker | [partly](https://github.com/17tayyy/ardiq/blob/v1.2.1/docs/src/content/docs/guides/enqueuing.md#unique-tasks), until the job ends | [no](https://github.com/17tayyy/ardiq/blob/v1.2.1/docs/src/content/docs/guides/results.md#the-taskresult), a count only | [Runs again](https://github.com/17tayyy/ardiq/blob/v1.2.1/docs/src/content/docs/guides/architecture.md#delivery-semantics-at-least-once), after 60 s by default | [no](https://github.com/17tayyy/ardiq/blob/v1.2.1/core/src/queue.rs#L564), it writes its result | [no](https://github.com/17tayyy/ardiq/blob/v1.2.1/README.md#features) | [no](https://github.com/17tayyy/ardiq/blob/v1.2.1/docs/src/content/docs/guides/introduction.md?plain=1#L64), Redis only | [no](https://github.com/17tayyy/ardiq/blob/v1.2.1/README.md#features), a status command |
| AsyncTasQ 1.7.0 | [no](https://github.com/adamrefaey/asynctasq/blob/v1.7.0/src/asynctasq/drivers/redis_driver.py#L243) | [no](https://github.com/adamrefaey/asynctasq/blob/v1.7.0/src/asynctasq/tasks/types/function_task.py#L226) | [no](https://github.com/adamrefaey/asynctasq/blob/v1.7.0/src/asynctasq/core/dispatcher.py#L100), each send gets a new id | [no](https://github.com/adamrefaey/asynctasq/blob/v1.7.0/docs/monitoring.md#event-types), live events only | [Is not run again](https://github.com/adamrefaey/asynctasq/blob/v1.7.0/src/asynctasq/drivers/redis_driver.py#L178), it stays in the list of running jobs | [no such case](https://github.com/adamrefaey/asynctasq/blob/v1.7.0/src/asynctasq/drivers/redis_driver.py#L178), a lost job is not run again | [no](https://github.com/adamrefaey/asynctasq/blob/v1.7.0/README.md#roadmap), on its roadmap | [no](https://github.com/adamrefaey/asynctasq/blob/v1.7.0/docs/queue-drivers.md#redis-driver) | [partly](https://github.com/adamrefaey/asynctasq/blob/v1.7.0/docs/monitoring.md#integration-with-asynctasq-monitor), a separate package |
| Celery 5.7.0 | [**yes**](https://docs.celeryq.dev/en/v5.7.0/userguide/configuration.html#result-expires), in Redis, 1 day by default | [partly](https://docs.celeryq.dev/en/v5.7.0/userguide/tasks.html#argument-validation-with-pydantic), at run time, with `pydantic=True` | [no](https://docs.celeryq.dev/en/v5.7.0/faq.html#can-i-use-natural-task-ids), a repeated id is undefined | [no](https://docs.celeryq.dev/en/v5.7.0/userguide/tasks.html#states), the last state only | [Is lost by default](https://docs.celeryq.dev/en/v5.7.0/getting-started/backends-and-brokers/redis.html#visibility-timeout). Runs again after 1 hour with late acknowledgement | [partly](https://github.com/celery/celery/blob/v5.7.0/celery/backends/base.py#L1369), a stored success stays | [partly](https://docs.celeryq.dev/en/v5.7.0/userguide/canvas.html), chains, groups and chords | [partly](https://docs.celeryq.dev/en/v5.7.0/userguide/tasks.html#database-transactions), sends after the commit, with Django | [partly](https://docs.celeryq.dev/en/v5.7.0/userguide/monitoring.html#flower-real-time-celery-web-monitor), Flower, a separate package |
| Dramatiq 2.2.1 | [**yes**](https://github.com/Bogdanp/dramatiq/blob/v2.2.1/docs/source/cookbook.rst#storing-message-results), in Redis, 10 minutes by default | [partly](https://github.com/Bogdanp/dramatiq/blob/v2.2.1/dramatiq/actor.py#L140), the input, by the type checker | [no](https://github.com/Bogdanp/dramatiq/blob/v2.2.1/dramatiq/brokers/redis/dispatch.lua#L145) | [no](https://github.com/Bogdanp/dramatiq/blob/v2.2.1/dramatiq/middleware/retries.py#L111), a count and the last error | [Runs again](https://github.com/Bogdanp/dramatiq/blob/v2.2.1/dramatiq/brokers/redis.py#L79), after 60 s by default | [no](https://github.com/Bogdanp/dramatiq/blob/v2.2.1/dramatiq/results/backends/redis.py#L105), it writes its result | [partly](https://github.com/Bogdanp/dramatiq/blob/v2.2.1/docs/source/cookbook.rst#pipelines), pipelines and groups | [no](https://github.com/Bogdanp/dramatiq/blob/v2.2.1/docs/source/reference.rst#brokers), RabbitMQ or Redis only | [no](https://github.com/Bogdanp/dramatiq/blob/v2.2.1/docs/source/advanced.rst#grafana-dashboard), metrics for Grafana |
| Huey 3.5.4 | [**yes**](https://github.com/coleifer/huey/blob/3.5.4/docs/api.rst?plain=1#L899), in Redis, until it is read | [no](https://github.com/coleifer/huey/blob/3.5.4/huey/api.py#L1038) | [no](https://github.com/coleifer/huey/blob/3.5.4/docs/recipes.rst#task-deduplication), a recipe skips a repeat while the first one runs | [partly](https://github.com/coleifer/huey/blob/3.5.4/docs/stats.rst?plain=1#L58), an event log that you turn on | [Is lost](https://github.com/coleifer/huey/blob/3.5.4/docs/deployment.rst?plain=1#L62) | [no such case](https://github.com/coleifer/huey/blob/3.5.4/docs/consumer.rst?plain=1#L265), a lost job is not run again | [partly](https://github.com/coleifer/huey/blob/3.5.4/docs/api.rst?plain=1#L785), pipelines, groups and chords | [partly](https://github.com/coleifer/huey/blob/3.5.4/docs/django.rst?plain=1#L332), sends after the commit, with Django | [**yes**](https://github.com/coleifer/huey/blob/3.5.4/docs/django.rst#admin-dashboard), in the admin of Django or Flask-Peewee |
| pgqueuer 2.0.0, 2.4.0 | [no](https://github.com/janbjorge/pgqueuer/blob/v2.4.0/docs/getting-started/when-to-use.md#use-a-different-design-when), the final status | [no](https://github.com/janbjorge/pgqueuer/blob/v2.4.0/docs/getting-started/when-to-use.md#use-a-different-design-when), the payload is bytes | [partly](https://github.com/janbjorge/pgqueuer/blob/v2.4.0/docs/guides/reliability.md#idempotency), until the job ends | [partly](https://github.com/janbjorge/pgqueuer/blob/v2.4.0/docs/guides/retry.md#traceability), each end with its error; a crash leaves none | [Runs again](https://github.com/janbjorge/pgqueuer/blob/v2.4.0/docs/guides/heartbeat.md#heartbeat-timeout), after 30 s by default | [**yes**](https://github.com/janbjorge/pgqueuer/blob/v2.4.0/docs/guides/reliability.md#worker-crash-recovery-stalled-jobs), a late result is dropped | [no](https://github.com/janbjorge/pgqueuer/blob/v2.4.0/docs/getting-started/when-to-use.md#use-a-different-design-when) | [**yes**](https://github.com/janbjorge/pgqueuer/blob/v2.4.0/docs/comparisons/celery-comparison.md) | [**yes**](https://github.com/janbjorge/pgqueuer/blob/v2.4.0/docs/integrations/web-dashboard.md), in the library |
| Procrastinate 3.11.0, 3.12.0 | [no](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/docs/quickstart.md?plain=1#L103), only in the log text | [partly](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/procrastinate/tasks.py#L189), the input, by the type checker | [partly](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/docs/howto/advanced/queueing_locks.md), while the job waits | [partly](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/docs/howto/advanced/events.md), start and end, not the error | [Stays marked as running](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/docs/howto/production/retry_stalled_jobs.md), until a periodic task that you add retries it | [no](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/procrastinate/sql/schema.sql#L302), it ends the job by the id alone | [no](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/docs/howto_index.md) | [**yes**](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/docs/howto/production/external_connection.md) | [partly](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/docs/howto/django/models.md), the tables in the Django admin |
| RQ 3.0.0 | [**yes**](https://github.com/rq/rq/blob/v3.0/docs/docs/results.md#job-results), in Redis, 500 s by default | [no](https://github.com/rq/rq/blob/v3.0/rq/queue.py#L1083) | [**yes**](https://github.com/rq/rq/blob/v3.0/docs/docs/index.md#unique-jobs), until the job is deleted | [partly](https://github.com/rq/rq/blob/v3.0/rq/worker/base.py#L767), the last 10; an error that is retried leaves none | [Ends as failed](https://github.com/rq/rq/blob/v3.0/rq/registry.py#L312). It runs again if it has retries left | [no](https://github.com/rq/rq/blob/v3.0/rq/job.py#L1637), it writes its result | [partly](https://github.com/rq/rq/blob/v3.0/docs/docs/index.md#job-dependencies), a job can wait for other jobs | [no](https://github.com/rq/rq/blob/v3.0/docs/docs/connections.md), Redis only | [partly](https://github.com/rq/rq/blob/v3.0/docs/docs/monitoring.md), RQ Dashboard, a separate package |
| Taskiq 0.13.0 | [**yes**](https://github.com/taskiq-python/taskiq-redis/blob/1.2.4/README.md#redisasyncresultbackend-configuration), in Redis, with no end by default | [partly](https://github.com/taskiq-python/taskiq/blob/0.13.0/docs/guide/cli.md#type-casts), the input, by the type checker; a wrong value still runs | [no](https://github.com/taskiq-python/taskiq/blob/0.13.0/taskiq/kicker.py#L68), a repeated id is not checked | [no](https://github.com/taskiq-python/taskiq/blob/0.13.0/taskiq/result/result.py#L19), the last result | [Runs again](https://github.com/taskiq-python/taskiq-redis/blob/1.2.4/taskiq_redis/redis_broker.py#L304), after 10 minutes by default, with Redis streams | [no](https://github.com/taskiq-python/taskiq-redis/blob/1.2.4/taskiq_redis/redis_backend.py#L94), it writes its result | [partly](https://github.com/taskiq-python/taskiq/blob/0.13.0/docs/extending-taskiq/middleware.md?plain=1#L31), pipelines, a separate package | [no](https://github.com/taskiq-python/taskiq/blob/0.13.0/docs/available-components/brokers.md) | [no](https://github.com/taskiq-python/taskiq/blob/0.13.0/docs/available-components/middlewares.md#prometheus-middleware), metrics for Prometheus |

"Runs again" means that the side effects of the job can happen twice.

Each cell links to its source: the docs or the code of that version. "Partly" says what is missing or what you must add. "No" means that the docs and the code of that version have no such part. A separate package counts only when the docs of the library name it.

### Our result

Steady jobs per second. Each number is the median of 3 to 6 rounds, from the best session of that library. The table starts with the fastest library with 1 job
in each process:

| Library | Version | Broker | No work, 8 processes × 1 job each | No work, 8 processes × 100 jobs each | Mixed I/O and CPU jobs |
|---|---|---|---:|---:|---:|
| Perennial, Rust client | 0.9.0 | PostgreSQL | 8,155 | 19,729 | 952 |
| Perennial | 0.9.0 | PostgreSQL | 6,384 | 19,442 | 942 |
| ArdiQ | 1.2.1 | Redis | 6,232 | 28,216 | 978 |
| Perennial, TypeScript client (Bun) | 0.9.0 | PostgreSQL | 5,325 | 19,020 | 979 |
| Procrastinate | 3.11.0 | PostgreSQL | 2,886 | 4,068 | 407 |
| Procrastinate | 3.12.0 | PostgreSQL | 2,877 | 3,372 | 378 |
| Dramatiq | 2.2.1 | Redis | 2,095 | 21,247 | 665 |
| AsyncTasQ | 1.7.0 | Redis | 1,423 | 31,693 | 1,005 |
| pgqueuer | 2.0.0 | PostgreSQL | 1,240 | 11,449 | 950 |
| pgqueuer | 2.4.0 | PostgreSQL | 1,196 | 25,407 | 920 |
| Celery | 5.7.0 | Redis | 1,151 | 2,232 | 299 |
| Taskiq | 0.13.0 | Redis | 895 | 12,073 | 640 |
| RQ | 3.0.0 | Redis | 549 |  | 426 |
| Huey | 3.5.4 | Redis | 398 | 18,434 | 688 |

Perennial is commit `f43a6eb52e`. RQ runs one job in each process, so it has no number for 100 jobs in each process. The other
libraries ran in an earlier session, on another server of the same type; pgqueuer and Procrastinate also ran on the server of Perennial.
Two libraries have two rows, one for each version that ran.

The TypeScript and the Rust client of Perennial are commit `a7aeeb1440`. Their CPU job in the mixed chart is the same arithmetic, set to 100 ms on
a free processor in each language. With all 8 processors busy, the Python job takes 154 to 166 ms and the two others 105 to 110 ms of processor
time, because the Python loop is slower when two processes share a core. So the CPU part of the mixed chart is lighter for these two rows.

## Run it

You need a Linux server that does nothing else, with root, cgroup v2 and at least 8 physical cores. **`host/provision.sh` changes the
system:** it installs Docker, raises kernel limits and stops system timers. Do not run it on a machine that you use for other work.

```sh
host/provision.sh        # once: Docker, uv, Python 3.13, limits
host/setup.sh            # the environment of every engine and library, from the lock files
./bench list             # the names of the engines and libraries
```

`host/setup.sh` does not build the TypeScript and the Rust client of Perennial. Name the engines and libraries that you run, as below, until you
have built these two.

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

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

The engines run a step in one of two ways. The column "A step runs" of the tables says which one.

| How a step runs | Engines here |
|---|---|
| In the process of the function | Perennial inline steps, DBOS steps, Temporal local activities |
| Dispatched to a worker | Perennial queued steps, Temporal activities, Hatchet child tasks, Inngest Python steps |

All engines run Python programs. The rows of Perennial's TypeScript client (on Bun) and Rust client are the exception.

### Our result

Each row is the best session of that engine by its runs per second, and every column is the median of the 3 rounds of that session. The rule is the same for every
engine. The sessions are from December 2026, in UTC.

- **Step** is the time from the start of one step to the start of the next one: the whole price of a step, with its record.
- **Send to first step** is how long a new run waits before its code runs a step. **Send to end** is the whole run of 10 steps.
- **p99** means that 99 of 100 are faster.
- **Steps run twice** counts the steps whose code ran more than once, in all rounds of the row. The programs count each start themselves.

The tables have two groups, because the engines do different work. **Compare first inside a group.**

#### Every step on record before it runs, 8 open runs

| Engine | A step runs | Runs per second | Step, median, ms | Step, p99, ms | Send to first step, median, ms | Send to end, median, ms | Send to end, p99, ms | Steps run twice | Session |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| **Perennial, Rust client** | in the process of the function | 257 | 2.04 | 4.00 | 9.03 | 29.2 | 50.5 | 0 | 29 Dec 01:53 |
| **Perennial, TypeScript client (Bun)** | in the process of the function | 244 | 2.24 | 4.50 | 9.22 | 31.5 | 53.6 | 0 | 29 Dec 01:15 |
| **Perennial, Python client** | in the process of the function | 238 | 2.32 | 4.30 | 9.07 | 32.0 | 51.4 | 0 | 29 Dec 01:15 |
| **Perennial, Rust client** | dispatched to a worker | 68.1 | 10.6 | 16.4 | 12.7 | 116 | 158 | 0 | 29 Dec 01:15 |
| **Perennial, TypeScript client (Bun)** | dispatched to a worker | 64.2 | 11.2 | 17.0 | 12.9 | 122 | 176 | 0 | 29 Dec 01:15 |
| **Perennial, Python client** | dispatched to a worker | 64.1 | 11.3 | 16.8 | 12.9 | 124 | 160 | 0 | 29 Dec 01:53 |
| Temporal 1.33.0, activities, default request limits | dispatched to a worker | 51.9 | 13.0 | 23.2 | 19.6 | 149 | 199 | 0 | 27 Dec morning |
| Hatchet, SDK 2.2.0 | dispatched to a worker | 15.2 | 50.6 | 84.2 | 33.8 | 521 | 658 | 0 | 29 Dec 06:19 |

Temporal with raised limits is not in this table: at 8 open runs no request is refused.

#### Every step on record before it runs, 96 open runs

| Engine | A step runs | Runs per second | Step, median, ms | Step, p99, ms | Send to first step, median, ms | Send to end, median, ms | Send to end, p99, ms | Steps run twice | Session |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| **Perennial, Python client** | in the process of the function | 272 | 12.1 | 31.9 | 228 | 350 | 480 | 0 | 29 Dec 01:53 |
| **Perennial, TypeScript client (Bun)** | in the process of the function | 267 | 12.4 | 31.2 | 230 | 354 | 518 | 0 | 29 Dec 01:15 |
| **Perennial, Rust client** | in the process of the function | 266 | 12.3 | 31.9 | 232 | 355 | 490 | 0 | 29 Dec 01:53 |
| **Perennial, TypeScript client (Bun)** | dispatched to a worker | 115 | 82.5 | 129 | 70.4 | 822 | 1,098 | 0 | 29 Dec 01:53 |
| **Perennial, Python client** | dispatched to a worker | 115 | 83.4 | 128 | 69.2 | 826 | 1,072 | 0 | 29 Dec 01:53 |
| **Perennial, Rust client** | dispatched to a worker | 115 | 85.0 | 142 | 68.1 | 833 | 1,181 | 0 | 29 Dec 01:53 |
| Temporal 1.33.0, activities, raised request limits | dispatched to a worker | 61.2 | 129 | 287 | 214 | 1,512 | 2,406 | 0 | 29 Dec 04:08 |
| Temporal 1.33.0, activities, default request limits (requests refused) | dispatched to a worker | 54.6 | 100 | 1,033 | 157 | 1,422 | 6,368 | 0 | 27 Dec 15:57 |
| Hatchet, SDK 2.2.0 | dispatched to a worker | 25.8 | 344 | 534 | 146 | 3,584 | 4,184 | 0 | 29 Dec 06:19 |

#### A step on record only after it ends, 8 open runs

| Engine | A step runs | Runs per second | Step, median, ms | Step, p99, ms | Send to first step, median, ms | Send to end, median, ms | Send to end, p99, ms | Steps run twice | Session |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| DBOS 3.9.0 | in the process of the function | 443 | 1.46 | 2.05 | 2.51 | 16.6 | 20.4 | 0 | 29 Dec 04:08 |
| Temporal 1.33.0, local activities | in the process of the function | 160 | 2.60 | 9.45 | 18.2 | 45.9 | 91.9 | 0 | 28 Dec |
| Inngest 1.57.0, self-hosted, Python | dispatched to a worker | 4.83 | 149 | 161 | 307 | 1,795 | 1,809 | 0 | 28 Dec |

#### A step on record only after it ends, 96 open runs

| Engine | A step runs | Runs per second | Step, median, ms | Step, p99, ms | Send to first step, median, ms | Send to end, median, ms | Send to end, p99, ms | Steps run twice | Session |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| DBOS 3.9.0 | in the process of the function | 457 | 17.3 | 30.3 | 31.2 | 199 | 248 | 0 | 29 Dec 06:19 |
| Temporal 1.33.0, local activities | in the process of the function | 199 | 33.9 | 163 | 76.2 | 421 | 1,516 | 0 | 29 Dec 06:19 |
| Inngest 1.57.0, self-hosted, Python | dispatched to a worker | 34.8 | 220 | 473 | 480 | 2,772 | 3,364 | 0 | 29 Dec 06:19 |

With 96 open runs, an inline run of Perennial waits longer for its first step than one of DBOS or of Temporal with local activities. Its steps and the whole run are faster than
those of Temporal.

### What one step writes

What an engine does for one step that succeeds:

| For one step that succeeds | Perennial, inline step | DBOS 3.9.0 | Temporal 1.33.0, local activity |
|---|---|---|---|
| On record before the step runs | **yes**: the step with a digest of its input, its task run, and the event "started" | no | no |
| Commits that write | 2 | 1 | 0 (8 for the whole run) |
| Rows written | 10 | 1 | 0 (18 for the whole run) |
| Statements | 3 | 2 | 0 (40 for the whole run) |
| Round trips to PostgreSQL | 4.4 | 4.4 | 0 (94.9 for the whole run) |
| Time in the statements, ms | 0.73 | 0.05 | 0 (2.71 for the whole run) |
| Written to the log of PostgreSQL, KiB | 2.6 | 0.6 | 0 (66 for the whole run) |
| A crash in the middle of the step | ends with a recorded loss; runs again only when its retry policy lists the loss | runs again | runs again, and so do the finished steps of the same workflow task |
| The step while it runs | **visible**, with its start time | no record of it yet | no record of it yet |

The numbers are counts from PostgreSQL and from its network packets, with 8 open runs. Each engine ran with 10 and with 20 steps in a run; the difference divided by 10 is
one step. DBOS writes one row, the result, after the step. Temporal writes the results of all local activities of a workflow task together.

| The 10 rows of a Perennial step | Commit | For |
|---|---|---|
| the task run | before the body | the attempt is on record, and the running step is visible |
| the step, with a digest of its input | before the body | a replay finds the step and checks its input |
| the event "started" | before the body | every change writes its event in the same transaction |
| the run: one more open step | before the body | the run shows its open steps |
| the end of the attempt | after the body | the full facts of the end |
| the event "ended" | after the body | as above |
| the outcome | after the body | the stored result, for a replay |
| the step: its state and end time | after the body | the step has ended |
| the run: one open step less | after the body | the order in which the steps ended |
| a notice | after the body | wakes a caller that waits for this step |

Later, in the background, Perennial moves the two events to the event feed and deletes the notice. That work is not in the 10 rows.

With 8 open runs, more than half of the extra time of a Perennial run against DBOS is in its steps, and the rest is the wait before the first step. With 96 open runs, a step of
Perennial is faster than one of DBOS (12.1 against 17.3 ms), and the whole difference is the wait before the first step.

### A step of Perennial and an activity of Temporal

What is on record for one step, and what a crash does to it:

| | Perennial, inline step | Temporal, activity (its most durable form) |
|---|---|---|
| **Before the step runs** | The step, its input, its first attempt and a started event | The [scheduled activity](https://docs.temporal.io/references/events#activitytaskscheduled), with its input, timeouts and retry policy |
| **While it runs** | Which attempt runs, and since when | No start in its history: it is written [only when the activity closes](https://docs.temporal.io/references/events#activitytaskstarted). The current attempt is in its workflow state |
| **A committed step survives a crash** | Yes | Yes |
| **Attempt history** | Every attempt, with its start, end and cause (immutable) | [Only the last attempt](https://docs.temporal.io/references/events#activitytaskstarted) (mutable) |
| **Crash semantics** | A recorded loss, retried only if your retry policy lists its code. A worker that loses its beat stops itself before its work goes to another worker. Each attempt has a fencing token | Runs again [after its timeout](https://docs.temporal.io/encyclopedia/detecting-activity-failures#start-to-close-timeout). The default retry policy has [no attempt limit](https://docs.temporal.io/encyclopedia/retry-policies#maximum-attempts) |
| **Durability with your data** | One commit in your own PostgreSQL database: a workflow start in your transaction, and a database step with your rows | A [separate service](https://docs.temporal.io/temporal-service): your commit and the workflow start are two writes |
| **Speed** (runs/s, 10 steps each) | **238 runs/s** at 8 runs open, **272** at 96 (**4.60×** and **4.45×**) | 51.9 runs/s at 8 runs open, 61.2 at 96 (with raised request limits) |

An inline step runs in the process of the function, and an activity goes to a worker. When Perennial also sends each step to a worker, it has 1.24× the speed of Temporal's activities at 8 open runs and 1.88× at 96, with
the same record of every attempt. While an activity runs, Temporal's Describe API shows it with its [attempt count](https://docs.temporal.io/encyclopedia/retry-policies#event-history). The speed is through the Python clients; at 96 open runs Temporal has raised
request limits.

### What each engine promises

What an engine records, and what it does with a step that ran when its process died:

| Engine | When a step is on record | A step that ran at the crash |
|---|---|---|
| Perennial (both forms) | before it starts, and after it ends | ends with a recorded loss; runs again only when its retry policy lists the loss |
| DBOS | after it ends | runs again |
| Temporal, local activities | when the workflow task ends: here, all 10 steps together | runs again, and the finished steps of that workflow task too |
| Temporal, activities | its schedule before it starts; its start and end after it closes. Not every attempt: [the count and the last failure](https://docs.temporal.io/references/events#activitytaskstarted) | runs again after its timeout |
| Hatchet | before it starts, and after it ends | runs again on another worker |
| Inngest | after it ends | runs again, 4 retries by default |

### Builds and settings of Perennial

Perennial is the release candidate of 0.9.0: the Python client is commit `2574343cac`, the TypeScript and Rust clients are commit `a7aeeb1440`.
The engine code is the same in both. The clients run with Python 3.13, Bun 1.4.4 and rustc 1.95.0.

In every row of the Rust client, here and in the queue tables, the runtime of the worker program has 2 threads (`TOKIO_WORKER_THREADS=2`), as many
as the Python and TypeScript workers use. The docs give this setting for a worker with a core of its own (`ParentCpu::OwnCore`): the two charts
without work. In the other rows it is a choice of this benchmark.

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

Each row is the best session of that library by its steady rate, and every column is the median of the 3 to 6 rounds of that session. A library has a row for each
version that ran.

- **Jobs per second** is the steady rate, without the first and the last 10 % of the jobs. **Whole queue** is the rate from the first job to the last one.
- **First job after** is the time from the start of the worker program to its first job.
- **Jobs lost** and **jobs run twice** count, in all rounds of the row, the jobs that never ended and the jobs that ended more than once.

#### No work, 8 processes × 1 job each

| Library | Version | Broker | Jobs per second | Whole queue, jobs per second | First job after, s | Jobs lost | Jobs run twice | Session |
|---|---|---|---:|---:|---:|---:|---:|---|
| **Perennial, Rust client** | 0.9.0 | PostgreSQL | 8,155 | 7,942 | 0.07 | 0 | 0 | 29 Dec 01:53 |
| ArdiQ | 1.2.1 | Redis | 7,578 | 7,557 | 0.38 | 0 | 0 | 29 Dec 06:19 |
| **Perennial, Python client** | 0.9.0 | PostgreSQL | 6,384 | 6,428 | 0.90 | 0 | 0 | 27 Dec |
| **Perennial, TypeScript client (Bun)** | 0.9.0 | PostgreSQL | 5,325 | 5,346 | 0.33 | 0 | 0 | 29 Dec 01:53 |
| Procrastinate | 3.11.0 | PostgreSQL | 3,304 | 3,279 | 0.33 | 0 | 0 | 29 Dec 06:19 |
| Procrastinate | 3.12.0 | PostgreSQL | 3,182 | 3,164 | 0.34 | 0 | 0 | 29 Dec 04:08 |
| Dramatiq | 2.2.1 | Redis | 2,202 | 2,201 | 0.28 | 0 | 0 | 29 Dec 06:19 |
| Taskiq | 0.13.0 | Redis | 2,118 | 2,111 | 0.32 | 0 | 0 | 29 Dec 06:19 |
| AsyncTasQ | 1.7.0 | Redis | 1,822 | 1,878 | 0.73 | 0 | 0 | 29 Dec 06:19 |
| Celery | 5.7.0 | Redis | 1,429 | 1,443 | 1.72 | 0 | 0 | 29 Dec 06:19 |
| pgqueuer | 2.0.0 | PostgreSQL | 1,353 | 1,362 | 0.50 | 0 | 0 | 29 Dec 06:19 |
| pgqueuer | 2.4.0 | PostgreSQL | 1,288 | 1,288 | 0.50 | 0 | 0 | 29 Dec 04:08 |
| RQ | 3.0.0 | Redis | 549 | 547 | 0.27 | 0 | 0 | earlier |
| Huey | 3.5.4 | Redis | 399 | 496 | 0.22 | 0 | 0 | 29 Dec 06:19 |

#### No work, 8 processes × 100 jobs each

| Library | Version | Broker | Jobs per second | Whole queue, jobs per second | First job after, s | Jobs lost | Jobs run twice | Session |
|---|---|---|---:|---:|---:|---:|---:|---|
| AsyncTasQ | 1.7.0 | Redis | 41,573 | 39,333 | 0.41 | 0 | 0 | 29 Dec 06:19 |
| pgqueuer | 2.4.0 | PostgreSQL | 28,332 | 26,947 | 0.49 | 0 | 0 | 29 Dec 06:19 |
| ArdiQ | 1.2.1 | Redis | 28,216 | 27,257 | 0.38 | 0 | 0 | earlier |
| Dramatiq | 2.2.1 | Redis | 23,819 | 18,862 | 0.32 | 0 | 0 | 29 Dec 06:19 |
| **Perennial, Rust client** | 0.9.0 | PostgreSQL | 19,729 | 19,296 | 0.12 | 0 | 0 | 29 Dec 01:53 |
| **Perennial, Python client** | 0.9.0 | PostgreSQL | 19,442 | 19,025 | 0.94 | 0 | 0 | 27 Dec |
| **Perennial, TypeScript client (Bun)** | 0.9.0 | PostgreSQL | 19,020 | 18,160 | 0.36 | 0 | 0 | 29 Dec 01:53 |
| Huey | 3.5.4 | Redis | 18,961 | 18,603 | 0.42 | 0 | 0 | 29 Dec 06:19 |
| Taskiq | 0.13.0 | Redis | 14,349 | 14,125 | 0.33 | 0 | 0 | 29 Dec 06:19 |
| pgqueuer | 2.0.0 | PostgreSQL | 12,295 | 11,024 | 0.52 | 0 | 0 | 29 Dec 06:19 |
| Procrastinate | 3.11.0 | PostgreSQL | 4,093 | 4,025 | 0.33 | 0 | 0 | 29 Dec 06:19 |
| Procrastinate | 3.12.0 | PostgreSQL | 3,684 | 3,649 | 0.35 | 0 | 0 | 29 Dec 06:19 |
| Celery | 5.7.0 | Redis | 2,232 | 2,221 | 1.55 | 0 | 0 | earlier |

RQ runs one job in each process, so it is not in this table.

#### Mixed I/O and CPU jobs

| Library | Version | Broker | Jobs per second | Whole queue, jobs per second | First job after, s | Jobs lost | Jobs run twice | Session |
|---|---|---|---:|---:|---:|---:|---:|---|
| AsyncTasQ | 1.7.0 | Redis | 1,008 | 467 | 0.30 | 0 | 0 | 29 Dec 06:19 |
| ArdiQ | 1.2.1 | Redis | 987 | 473 | 0.18 | 0 | 0 | 29 Dec 04:08 |
| **Perennial, TypeScript client (Bun)** | 0.9.0 | PostgreSQL | 979 | 756 | 0.32 | 0 | 0 | 29 Dec 01:53 |
| pgqueuer | 2.0.0 | PostgreSQL | 963 | 458 | 0.51 | 0 | 0 | 29 Dec 04:08 |
| **Perennial, Rust client** | 0.9.0 | PostgreSQL | 952 | 748 | 0.08 | 0 | 0 | 29 Dec 01:53 |
| **Perennial, Python client** | 0.9.0 | PostgreSQL | 942 | 459 | 0.92 | 0 | 0 | 27 Dec |
| pgqueuer | 2.4.0 | PostgreSQL | 942 | 467 | 0.52 | 0 | 0 | 29 Dec 04:08 |
| Dramatiq | 2.2.1 | Redis | 696 | 446 | 0.27 | 0 | 0 | 29 Dec 06:19 |
| Huey | 3.5.4 | Redis | 688 | 515 | 0.23 | 0 | 0 | earlier |
| Taskiq | 0.13.0 | Redis | 640 | 495 | 0.33 | 0 | 0 | earlier |
| Procrastinate | 3.11.0 | PostgreSQL | 437 | 426 | 0.36 | 0 | 0 | 29 Dec 06:19 |
| RQ | 3.0.0 | Redis | 426 | 255 | 0.30 | 0 | 0 | earlier |
| Procrastinate | 3.12.0 | PostgreSQL | 399 | 395 | 0.37 | 0 | 0 | 29 Dec 04:08 |
| Celery | 5.7.0 | Redis | 299 | 300 | 1.41 | 0 | 0 | earlier |

The CPU job is the same arithmetic in every language, set to 100 ms on a free processor. With all 8 processors busy, the Python job takes 154 to 166 ms and the
TypeScript and Rust jobs 105 to 110 ms of processor time, because the Python loop is slower when two processes share a core. So their CPU part is lighter, which shows
in the column "Whole queue".

In the session "earlier", the libraries ran on another server of the same type. All other sessions ran on the server of Perennial. The Python client of Perennial is
commit `f43a6eb52e` in its session of 27 December.

## CPU and memory

Two engines with the same speed can need very different servers. These tables show what the workers and the servers of each engine use while they work.

**Read [What a job gets](#what-a-job-gets) first.** An engine that records less also uses less. Where a row is ahead of Perennial's Python client, the last column says in
what, and what that engine does not do for each step or job. A durable row is compared with the Python row that runs its steps in the same way.

- **Workers** are all processes that run your code, with their child processes. **Servers** are PostgreSQL, Redis and the engine's own server.
- **CPU** is processor time for one step or one job. **Memory** is PSS, so a page that several processes share counts once. The page cache is not in it.
- Each row is the median of the rounds of its best session of two, both on 29 December 2026. All engines ran in both. The speed is the speed of these same rounds, so it can
  differ from the tables above, which use more sessions.
- The fastest queue rounds last less than 1 second and have only 2 to 5 memory samples. The durable rounds have 30.

### What the tables show

The lines on durable functions compare only engines that have every step on record before it runs: Perennial, Temporal with activities, and Hatchet. DBOS, Temporal with
local activities and Inngest have a step on record only after it ends. They are in the tables, marked as such.

- **Inline steps, CPU:** Perennial uses 2.75 ms for a step with 8 open runs and 2.82 ms with 96. Temporal's activities use 17.3 and 17.7 ms: 6.3 times as much. An inline
  step runs in the process of the function, and an activity goes to a worker.
- **Dispatched steps, CPU:** Perennial uses 10.3 and 7.93 ms, Temporal's activities 17.3 and 17.7, Hatchet 47.4 and 33.1.
- **Worker memory:** the Python workers of Perennial use 222 to 286 MiB, the workers of Temporal's activities 333 to 385, those of Hatchet 838 to 851.
- **The Rust client** has the lowest worker memory in every table, durable and queue: 46 to 152 MiB. With 1 job in each process Huey is close to it.
- **Queue on PostgreSQL:** Perennial has the lowest server memory of the libraries on PostgreSQL. The libraries on Redis use less server memory; Redis runs here with its
  default snapshots, and PostgreSQL writes each commit to disk.
- **What costs memory:** with 96 open runs, PostgreSQL uses about 1 GB for Perennial, because each of its 104 connections keeps its own query plans. In the queue tables the
  Python and TypeScript workers use more memory than those of most other libraries.
- **Mixed chart:** the CPU job is lighter for the TypeScript and Rust clients: the Python loop is slower when two processes share a core. So compare their worker CPU
  there only with each other.

### Durable functions, 8 open runs

| | A step is on record | A step runs | Runs/s | Total CPU, ms per step | Worker CPU, ms per step | Worker memory, MiB | Server CPU, ms per step | Server memory, MiB | Ahead of Perennial (Python) in |
|---|---|---|---:|---:|---:|---:|---:|---:|---|
| **Perennial, Rust client** | before it runs | in the process of the function | 251 | 2.22 | 0.44 | 61.5 | 1.79 | 387 |  |
| **Perennial, TypeScript client (Bun)** | before it runs | in the process of the function | 233 | 2.69 | 0.88 | 415 | 1.81 | 378 |  |
| **Perennial, Python client** | before it runs | in the process of the function | 226 | 2.75 | 0.94 | 222 | 1.82 | 378 |  |
| **Perennial, Rust client** | before it runs | dispatched to a worker | 66.3 | 8.54 | 2.42 | 69.9 | 6.12 | 381 |  |
| **Perennial, TypeScript client (Bun)** | before it runs | dispatched to a worker | 61.3 | 10.3 | 3.71 | 397 | 6.59 | 380 |  |
| **Perennial, Python client** | before it runs | dispatched to a worker | 61.1 | 10.3 | 3.83 | 228 | 6.43 | 382 |  |
| Temporal, default limits | before it runs | dispatched to a worker | 47.7 | 17.3 | 4.24 | 333 | 13.1 | 811 | nothing |
| Hatchet | before it runs | dispatched to a worker | 15.2 | 47.4 | 8.04 | 838 | 39.4 | 856 | nothing |
| DBOS | **only after it ends** | in the process of the function | 443 | 1.57 | 1.22 | 416 | 0.35 | 200 | speed, CPU, server memory. It writes no record before a step starts |
| Temporal, local activities | **only after it ends** | in the process of the function | 156 | 4.83 | 2.61 | 339 | 2.23 | 807 | nothing |
| Inngest, Python | **only after it ends** | dispatched to a worker | 4.83 | 13.2 | 2.71 | 332 | 10.5 | 254 | server memory. It writes no record before a step starts |

### Durable functions, 96 open runs

| | A step is on record | A step runs | Runs/s | Total CPU, ms per step | Worker CPU, ms per step | Worker memory, MiB | Server CPU, ms per step | Server memory, MiB | Ahead of Perennial (Python) in |
|---|---|---|---:|---:|---:|---:|---:|---:|---|
| **Perennial, Python client** | before it runs | in the process of the function | 267 | 2.82 | 0.82 | 239 | 2.03 | 979 |  |
| **Perennial, Rust client** | before it runs | in the process of the function | 265 | 2.45 | 0.44 | 98.4 | 2.02 | 988 |  |
| **Perennial, TypeScript client (Bun)** | before it runs | in the process of the function | 260 | 2.93 | 0.84 | 455 | 2.08 | 984 |  |
| **Perennial, Rust client** | before it runs | dispatched to a worker | 114 | 6.61 | 1.98 | 152 | 4.63 | 999 |  |
| **Perennial, TypeScript client (Bun)** | before it runs | dispatched to a worker | 113 | 7.66 | 2.95 | 503 | 4.72 | 995 |  |
| **Perennial, Python client** | before it runs | dispatched to a worker | 110 | 7.93 | 3.14 | 286 | 4.81 | 1,002 |  |
| Temporal, raised limits | before it runs | dispatched to a worker | 61.2 | 17.7 | 4.48 | 385 | 13.3 | 1,007 | nothing |
| Temporal, default limits | before it runs | dispatched to a worker | 54.3 | 18.8 | 4.70 | 383 | 14.1 | 968 | server memory. It records that a step is scheduled before it runs, but not every attempt; runs a step again after a crash |
| Hatchet | before it runs | dispatched to a worker | 25.8 | 33.1 | 7.31 | 851 | 25.7 | 1,178 | nothing |
| DBOS | **only after it ends** | in the process of the function | 457 | 2.12 | 1.64 | 430 | 0.47 | 433 | speed, CPU, server memory. It writes no record before a step starts |
| Temporal, local activities | **only after it ends** | in the process of the function | 199 | 4.83 | 2.67 | 408 | 2.17 | 898 | server memory. It records all 10 steps together, at the end |
| Inngest, Python | **only after it ends** | dispatched to a worker | 34.8 | 12.7 | 2.09 | 335 | 10.6 | 331 | server memory. It writes no record before a step starts |

### Queue: no work, 8 processes × 1 job each

| | Jobs/s | Worker CPU, ms per job | Worker memory, MiB | Server CPU, ms per job | Server memory, MiB | Ahead of Perennial (Python) in |
|---|---:|---:|---:|---:|---:|---|
| **Perennial, Rust client** | 7,645 | 0.29 | 45.8 | 0.41 | 136 |  |
| ArdiQ 1.2.1 (Redis) | 7,578 | 0.54 | 231 | 0.13 | 15.8 | speed, CPU, worker memory, server memory. It does not write a job to disk before it answers; keeps no record of each attempt; a late worker can overwrite a result |
| **Perennial, Python client** | 6,050 | 0.63 | 305 | 0.49 | 137 |  |
| **Perennial, TypeScript client (Bun)** | 5,133 | 0.97 | 301 | 0.58 | 137 |  |
| Procrastinate 3.11.0 (PostgreSQL) | 3,304 | 0.87 | 265 | 1.11 | 163 | worker memory. It keeps no return value and no error; a job of a dead worker stays marked as running |
| Procrastinate 3.12.0 (PostgreSQL) | 3,182 | 0.94 | 265 | 1.13 | 163 | worker memory. It keeps no return value and no error; a job of a dead worker stays marked as running |
| Dramatiq 2.2.1 (Redis) | 2,202 | 0.29 | 239 | 0.06 | 19.3 | CPU, worker memory, server memory. It does not write a job to disk before it answers; keeps no record of each attempt; a late worker can overwrite a result |
| Taskiq 0.13.0 (Redis) | 2,118 | 0.58 | 89.1 | 0.04 | 15.0 | CPU, worker memory, server memory. It does not write a job to disk before it answers; keeps the last result only; a late worker can overwrite a result |
| AsyncTasQ 1.7.0 (Redis) | 1,822 | 1.46 | 374 | 0.04 | 16.9 | server memory. It does not write a job to disk before it answers; keeps no return value and no attempts; does not run a lost job again |
| Celery 5.7.0 (Redis) | 1,429 | 0.95 | 268 | 0.09 | 30.6 | CPU, worker memory, server memory. It does not write a job to disk before it answers; keeps no record of each attempt; does not detect a repeated id |
| pgqueuer 2.0.0 (PostgreSQL) | 1,353 | 1.32 | 348 | 3.83 | 221 | nothing |
| pgqueuer 2.4.0 (PostgreSQL) | 1,288 | 1.22 | 327 | 4.12 | 194 | nothing |
| RQ 3.0.0 (Redis) | 546 | 13.8 | 110 | 0.50 | 67.4 | worker memory, server memory. It does not write a job to disk before it answers; keeps no record of an error that is retried; a late worker can overwrite a result |
| Huey 3.5.4 (Redis) | 399 | 0.25 | 47.1 | 0.06 | 12.7 | CPU, worker memory, server memory. It does not write a job to disk before it answers; loses a job when its worker dies |

### Queue: no work, 8 processes × 100 jobs each

| | Jobs/s | Worker CPU, ms per job | Worker memory, MiB | Server CPU, ms per job | Server memory, MiB | Ahead of Perennial (Python) in |
|---|---:|---:|---:|---:|---:|---|
| AsyncTasQ 1.7.0 (Redis) | 41,573 | 0.19 | 346 | 0.02 | 17.7 | speed, CPU, worker memory, server memory. It does not write a job to disk before it answers; keeps no return value and no attempts; does not run a lost job again |
| pgqueuer 2.4.0 (PostgreSQL) | 28,332 | 0.08 | 334 | 0.18 | 209 | speed, CPU, worker memory. It keeps no return value; does not check types; a crash leaves no record of the attempt |
| ArdiQ 1.2.1 (Redis) | 26,734 | 0.13 | 249 | 0.03 | 17.0 | speed, CPU, worker memory, server memory. It does not write a job to disk before it answers; keeps no record of each attempt; a late worker can overwrite a result |
| Dramatiq 2.2.1 (Redis) | 23,819 | 0.41 | 288 | 0.05 | 34.9 | speed, worker memory, server memory. It does not write a job to disk before it answers; keeps no record of each attempt; a late worker can overwrite a result |
| **Perennial, Python client** | 19,285 | 0.24 | 373 | 0.16 | 158 |  |
| Huey 3.5.4 (Redis) | 18,961 | 0.38 | 295 | 0.05 | 21.1 | worker memory, server memory. It does not write a job to disk before it answers; loses a job when its worker dies |
| **Perennial, Rust client** | 18,533 | 0.19 | 113 | 0.17 | 160 |  |
| **Perennial, TypeScript client (Bun)** | 18,194 | 0.31 | 457 | 0.17 | 160 |  |
| Taskiq 0.13.0 (Redis) | 14,349 | 0.54 | 218 | 0.03 | 16.1 | worker memory, server memory. It does not write a job to disk before it answers; keeps the last result only; a late worker can overwrite a result |
| pgqueuer 2.0.0 (PostgreSQL) | 12,295 | 0.17 | 329 | 0.49 | 504 | worker memory. It keeps no return value; does not check types; a crash leaves no record of the attempt |
| Procrastinate 3.11.0 (PostgreSQL) | 4,093 | 0.82 | 265 | 1.07 | 176 | worker memory. It keeps no return value and no error; a job of a dead worker stays marked as running |
| Procrastinate 3.12.0 (PostgreSQL) | 3,684 | 0.93 | 266 | 1.18 | 177 | worker memory. It keeps no return value and no error; a job of a dead worker stays marked as running |
| Celery 5.7.0 (Redis) | 2,214 | 3.58 | 438 | 0.19 | 43.9 | server memory. It does not write a job to disk before it answers; keeps no record of each attempt; does not detect a repeated id |

### Queue: mixed I/O and CPU jobs

| | Jobs/s | Worker CPU, ms per job | Worker memory, MiB | Server CPU, ms per job | Server memory, MiB | Ahead of Perennial (Python) in |
|---|---:|---:|---:|---:|---:|---|
| AsyncTasQ 1.7.0 (Redis) | 1,008 | 16.9 | 417 | 0.05 | 14.9 | speed, CPU, server memory. It does not write a job to disk before it answers; keeps no return value and no attempts; does not run a lost job again |
| ArdiQ 1.2.1 (Redis) | 987 | 16.8 | 258 | 0.12 | 17.4 | speed, CPU, worker memory, server memory. It does not write a job to disk before it answers; keeps no record of each attempt; a late worker can overwrite a result |
| **Perennial, TypeScript client (Bun)** | 973 | 10.6 | 362 | 0.80 | 168 |  |
| pgqueuer 2.0.0 (PostgreSQL) | 963 | 15.9 | 346 | 0.85 | 282 | speed, CPU, worker memory. It keeps no return value; does not check types; a crash leaves no record of the attempt |
| **Perennial, Rust client** | 950 | 10.3 | 116 | 0.71 | 169 |  |
| pgqueuer 2.4.0 (PostgreSQL) | 942 | 16.8 | 368 | 0.89 | 226 | nothing |
| **Perennial, Python client** | 933 | 16.8 | 354 | 0.96 | 171 |  |
| Dramatiq 2.2.1 (Redis) | 696 | 17.9 | 290 | 0.08 | 19.2 | worker memory, server memory. It does not write a job to disk before it answers; keeps no record of each attempt; a late worker can overwrite a result |
| Huey 3.5.4 (Redis) | 669 | 16.9 | 133 | 0.08 | 13.4 | CPU, worker memory, server memory. It does not write a job to disk before it answers; loses a job when its worker dies |
| Taskiq 0.13.0 (Redis) | 609 | 17.5 | 150 | 0.05 | 18.5 | worker memory, server memory. It does not write a job to disk before it answers; keeps the last result only; a late worker can overwrite a result |
| Procrastinate 3.11.0 (PostgreSQL) | 437 | 17.5 | 297 | 1.06 | 205 | worker memory. It keeps no return value and no error; a job of a dead worker stays marked as running |
| Procrastinate 3.12.0 (PostgreSQL) | 399 | 17.4 | 297 | 1.32 | 200 | worker memory. It keeps no return value and no error; a job of a dead worker stays marked as running |
| RQ 3.0.0 (Redis) | 381 | 34.3 | 1,021 | 0.64 | 112 | server memory. It does not write a job to disk before it answers; keeps no record of an error that is retried; a late worker can overwrite a result |
| Celery 5.7.0 (Redis) | 291 | 19.4 | 341 | 0.25 | 34.6 | worker memory, server memory. It does not write a job to disk before it answers; keeps no record of each attempt; does not detect a repeated id |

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
`conditions.json` with the hardware, the versions and the measured windows in UTC. `python3 results/published.py` makes our numbers from these files, and
`python3 results/resources.py` makes the tables of CPU and memory. `python3 results/step_work.py` makes the table of the work of one step.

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

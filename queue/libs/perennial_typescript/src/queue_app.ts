// The tasks and the worker of the queue charts. `perennial worker src/queue_app.ts` serves them.
// QBENCH_PERENNIAL_ASYNC = "<count>x<seats>" and QBENCH_PERENNIAL_ISOLATED = "<count>": the child processes; an absent one means none.
import { defineTask, Definitions, Duration, h, implement, ok, type TaskResult, type Worker } from "perennial-engine";

import { createApp } from "./app.ts";
import { cpuWork } from "./cpu.ts";
import { emit, EventKind, TaskKind, variable, type TaskKindCode } from "./records.ts";

const CLAIMS_AHEAD_PER_CHILD = 3;
const HTTP_TIMEOUT_MS = 30_000;
const TIMEOUT = Duration.seconds(60);
const jobId = h.int();
const shared = { input: jobId, output: jobId, execution: "SHARED_ASYNC", timeout: TIMEOUT } as const;
const isolated = { input: jobId, output: jobId, execution: "ISOLATED", timeout: TIMEOUT } as const;

export const noopShared = defineTask({ name: "qb_noop_shared", ...shared });
export const ioShared = defineTask({ name: "qb_io_shared", ...shared });
export const noopIsolated = defineTask({ name: "qb_noop_isolated", ...isolated });
export const cpuIsolated = defineTask({ name: "qb_cpu_isolated", ...isolated });

async function job(kind: TaskKindCode, id: number, work: () => Promise<void> | void): Promise<TaskResult<number>> {
  emit(EventKind.STARTED, kind, id);
  await work();
  emit(EventKind.FINISHED, kind, id);

  return ok(id);
}

async function askFakeApi(): Promise<void> {
  const answer = await fetch(`${variable("QBENCH_STUB_URL")}/delay/100`, { signal: AbortSignal.timeout(HTTP_TIMEOUT_MS) });

  await answer.arrayBuffer();

  if (answer.status !== 200) throw new Error(`the fake API answered ${answer.status}`);
}

const sharedBodies = [
  implement(noopShared, (_attempt, id) => job(TaskKind.NOOP, id, () => {})),
  implement(ioShared, (_attempt, id) => job(TaskKind.IO_ASYNC, id, askFakeApi)),
];
const isolatedBodies = [
  implement(noopIsolated, (_attempt, id) => job(TaskKind.NOOP, id, () => {})),
  implement(cpuIsolated, (_attempt, id) => job(TaskKind.CPU, id, () => void cpuWork(Number(variable("QBENCH_CPU_LOOPS"))))),
];

const asyncShape = process.env["QBENCH_PERENNIAL_ASYNC"] ?? "";
const isolatedCount = Number(process.env["QBENCH_PERENNIAL_ISOLATED"] ?? "0");
const [sharedCount = 0, seats = 0] = asyncShape === "" ? [] : asyncShape.split("x").map(Number);

/** The tasks of the child processes that the cell has: a worker must be able to serve every task. */
export const definitions = Definitions({ tasks: [...(sharedCount > 0 ? sharedBodies : []), ...(isolatedCount > 0 ? isolatedBodies : [])] });

function worker(): Worker {
  const recyclePerSlot = Number(variable("QBENCH_PERENNIAL_RECYCLE_PER_SLOT"));
  const parentCpu = variable("QBENCH_PERENNIAL_PARENT_CPU");

  if (parentCpu !== "SHARED" && parentCpu !== "OWN_CORE") throw new Error(`QBENCH_PERENNIAL_PARENT_CPU=${parentCpu}`);

  return {
    name: "bench",
    ...(sharedCount > 0
      ? { sharedAsync: { count: sharedCount, seatsPerProcess: seats, maxDrainTime: Duration.seconds(30), recycleAfterCount: recyclePerSlot * seats } }
      : {}),
    ...(isolatedCount > 0 ? { isolated: { count: isolatedCount, recycleAfterCount: recyclePerSlot } } : {}),
    prefetchBuffer: CLAIMS_AHEAD_PER_CHILD * (sharedCount + isolatedCount),
    claimLease: Duration.seconds(120),
    parentCpu,
  };
}

/** Only the worker module makes an app with a worker: the producer has none. */
export const app = process.env["QBENCH_ROLE"] === "producer" ? undefined : createApp(definitions, variable("QBENCH_PG_URL"), worker());

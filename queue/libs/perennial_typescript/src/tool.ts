// The processes beside the worker: `bun src/tool.ts calibrate | prepare | produce --schedule PATH | drive`.
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { SQL } from "bun";

import { createApp, workerServes } from "./app.ts";
import { calibrate } from "./cpu.ts";
import { decodeSchedule, emit, EventKind, mark, Mark, MarkReader, monotonicNs, TaskKind, variable } from "./records.ts";

const STOP_BOUND_MS = 60_000;
const STALL_MS = 60_000;
const POLL_MS = 1;

/** Makes the schema: a worker makes it when it starts, and a send before that is refused. */
async function prepare(): Promise<number> {
  process.env["QBENCH_ROLE"] = "producer";
  const url = variable("QBENCH_PG_URL");
  const database = new URL(url).pathname.slice(1);
  const sql = new SQL(url);

  await sql.unsafe(`ALTER DATABASE "${database}" SET idle_in_transaction_session_timeout = '30s'`);
  await sql.close();
  const { definitions } = await import("./queue_app.ts");
  const bin = Bun.resolveSync("perennial-engine/package.json", import.meta.dir).replace("package.json", "dist/tools/bin.js");
  const worker = Bun.spawn([process.execPath, bin, "worker", join(import.meta.dir, "queue_app.ts")], {
    // This step runs on the one control core, which cannot give the parent process a core of its own.
    env: { ...process.env, QBENCH_ROLE: "worker", QBENCH_PERENNIAL_PARENT_CPU: "SHARED" },
    stdout: "inherit",
    stderr: "inherit",
  });
  const app = createApp(definitions, url);
  const served = await workerServes(app);

  await app.close();
  worker.kill("SIGTERM");
  const code = await Promise.race([worker.exited, Bun.sleep(STOP_BOUND_MS).then(() => "no exit within 60 s" as const)]);

  if (served && code === 0) return 0;
  worker.kill("SIGKILL");
  console.error(`the worker served: ${served}; its exit: ${code}`);

  return 1;
}

async function produce(path: string): Promise<number> {
  process.env["QBENCH_ROLE"] = "producer";
  const jobs = decodeSchedule(readFileSync(path));
  const { cpuIsolated, definitions, ioShared, noopIsolated, noopShared } = await import("./queue_app.ts");
  const noop = (process.env["QBENCH_PERENNIAL_ASYNC"] ?? "") === "" ? noopIsolated : noopShared;
  const app = createApp(definitions, variable("QBENCH_PG_URL"));

  emit(EventKind.PRODUCER_STARTED, TaskKind.NOOP, 0);

  for (const { jobId, kind } of jobs) {
    const task = kind === TaskKind.NOOP ? noop : kind === TaskKind.IO_ASYNC ? ioShared : kind === TaskKind.CPU ? cpuIsolated : undefined;

    if (task === undefined) throw new Error(`no task runs a job of kind ${kind}`);
    const sent = await app.send(task, jobId);

    if (sent.kind !== "SENT") {
      console.error(JSON.stringify({ failed_job: jobId, cause: `${sent.kind}: ${sent.reason.code}` }));

      return 1;
    }
    emit(EventKind.ENQUEUED, kind as 1 | 2 | 4, jobId);
  }
  await app.close();
  console.log(JSON.stringify({ sent: jobs.length }));

  return 0;
}

/** The closed loop of durable/marks.py: the mark of the end of a run starts the next one. */
async function drive(): Promise<number> {
  process.env["DURABLE_ROLE"] = "driver";
  const { definitions, inlineSteps, queuedSteps } = await import("./durable_app.ts");
  const steps = variable("DURABLE_STEPS");
  const workflow = steps === "inline" ? inlineSteps : steps === "queued" ? queuedSteps : undefined;

  if (workflow === undefined) throw new Error(`DURABLE_STEPS=${steps}`);
  const folder = variable("DURABLE_MARKS");
  const concurrency = Number(variable("DURABLE_CONCURRENCY"));
  const app = createApp(definitions, variable("DURABLE_PG_URL"));

  if (!(await workerServes(app))) throw new Error("no worker served in time");
  const reader = new MarkReader(folder);
  const open = new Set<number>();
  let refused: string | undefined;

  const begin = (run: number): void => {
    open.add(run);
    mark(run, Mark.SENT);
    void app.start(workflow, run).then(
      (started) => {
        if (started.kind !== "STARTED") refused ??= `run ${run} was not started: ${started.kind} ${started.reason.code}`;
      },
      (cause: unknown) => {
        refused ??= `run ${run}: ${String(cause)}`;
      },
    );
  };
  const drain = async (first: number, stopAt: () => boolean): Promise<void> => {
    const step = first >= 0 ? 1 : -1;
    let number = first;

    for (let at = 0; at < concurrency; at++, number += step) begin(number);
    let lastEnd = performance.now();

    while (open.size > 0) {
      reader.read((run, what) => {
        if (what !== Mark.ENDED || !open.delete(run)) return;
        lastEnd = performance.now();

        if (stopAt()) return;
        begin(number);
        number += step;
      });

      if (refused !== undefined) throw new Error(refused);

      if (performance.now() - lastEnd > STALL_MS) throw new Error(`no run ended for ${STALL_MS / 1000} s; open: ${open.size}`);
      await Bun.sleep(POLL_MS);
    }
  };

  await drain(-1, () => true);
  writeFileSync(join(folder, "ready-driver"), "");
  const go = join(folder, "go");

  while (!existsSync(go)) await Bun.sleep(POLL_MS);
  const deadlineNs = BigInt(Math.round(Number(readFileSync(go, "utf8")) * 1e9));

  await drain(0, () => monotonicNs() >= deadlineNs);
  reader.close();
  await app.close();

  return 0;
}

const [command, ...rest] = process.argv.slice(2);

switch (command) {
  case "calibrate":
    console.log(JSON.stringify({ cpu_loops: calibrate() }));
    process.exit(0);
  case "prepare":
    process.exit(await prepare());
  case "produce":
    if (rest[0] !== "--schedule" || rest[1] === undefined) process.exit(2);
    process.exit(await produce(rest[1]));
  case "drive":
    process.exit(await drive());
  default:
    console.error("usage: tool.ts calibrate | prepare | produce --schedule PATH | drive");
    process.exit(2);
}

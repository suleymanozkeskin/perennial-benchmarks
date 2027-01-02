// The durable functions. `perennial worker src/durable_app.ts` serves them.
import { defineDurableFunction, defineTask, Definitions, Duration, h, implement, ok, type TaskResult, type WorkflowResult, RunDeadline } from "perennial-engine";

import { createApp } from "./app.ts";
import { mark, Mark, STEPS, variable } from "./records.ts";

export const noWork = defineTask({
  name: "no_work",
  input: h.object({ run: h.int(), step: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
});
const noWorkBody = implement(noWork, async (_attempt, { run, step }): Promise<TaskResult<number>> => {
  mark(run, Mark.FIRST_STEP + step);

  return ok(step);
});

const form = { version: 1, input: h.int(), output: h.int(), execution: "SHARED_ASYNC", deadline: RunDeadline.NO_DEADLINE } as const;

export const inlineSteps = defineDurableFunction({ name: "inline_steps", ...form });
const inlineBody = implement(inlineSteps, async (ctx, run): Promise<WorkflowResult<number>> => {
  mark(run, Mark.BEGUN);

  for (let step = 0; step < STEPS; step++) {
    const outcome = await ctx.runInlineStep(noWork, { run, step });

    if (outcome.kind !== "COMPLETED") return outcome;
  }
  mark(run, Mark.ENDED);

  return ok(STEPS);
});

export const queuedSteps = defineDurableFunction({ name: "queued_steps", ...form });
const queuedBody = implement(queuedSteps, async (ctx, run): Promise<WorkflowResult<number>> => {
  mark(run, Mark.BEGUN);

  for (let step = 0; step < STEPS; step++) {
    const outcome = await ctx.runStep(noWork, { run, step });

    if (outcome.kind !== "COMPLETED") return outcome;
  }
  mark(run, Mark.ENDED);

  return ok(STEPS);
});

export const definitions = Definitions({ tasks: [noWorkBody], workflows: [inlineBody, queuedBody] });

export const app =
  process.env["DURABLE_ROLE"] === "driver"
    ? undefined
    : createApp(definitions, variable("DURABLE_PG_URL"), {
        name: "durable",
        sharedAsync: { count: Number(variable("DURABLE_PROCESSES")), seatsPerProcess: Number(variable("DURABLE_SEATS")), maxDrainTime: Duration.seconds(30) },
        workflows: { wakeUpCrashLimit: 3 },
      });

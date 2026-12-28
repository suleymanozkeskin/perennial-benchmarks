// What both apps share: the app on the database of the run, and the wait for a worker that serves.
import { Perennial, type Definitions, type Worker } from "perennial-engine";

const SERVES_BOUND_MS = 90_000;
const POLL_MS = 200;

export function createApp(definitions: Definitions, url: string, worker?: Worker): Perennial {
  const created = Perennial.create(definitions, { database: { url }, ...(worker === undefined ? {} : { worker }) });

  if (created.kind !== "OK") throw new Error(created.error.problems.map((one) => `${one.code}: ${one.detail}`).join("; "));

  return created.value;
}

/** Whether a worker with a child process served within the bound. A send or a start before that is refused. */
export async function workerServes(app: Perennial): Promise<boolean> {
  const deadline = performance.now() + SERVES_BOUND_MS;

  while (performance.now() < deadline) {
    const health = await app.ops.health();

    if (health.kind === "FOUND" && health.value.workers.some((one) => one.kind === "WORKER_FACTS" && one.childProcessCount > 0)) return true;
    await Bun.sleep(POLL_MS);
  }

  return false;
}

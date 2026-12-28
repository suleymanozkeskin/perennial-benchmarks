// The binary records of the benchmark: job events (bench_common/events.py), time marks (durable/marks.py) and the job schedule
// (bench_common/schedule.py). Little endian. Each process appends to a file of its own, one write for each record.
import { dlopen, FFIType, ptr } from "bun:ffi";
import { closeSync, openSync, readSync, readdirSync, writeSync } from "node:fs";
import { join } from "node:path";

const CLOCK_MONOTONIC = 1;
const libc = dlopen("libc.so.6", { clock_gettime: { args: [FFIType.i32, FFIType.ptr], returns: FFIType.i32 } });
const timespec = new BigInt64Array(2);
const timespecAddress = ptr(timespec);

/** CLOCK_MONOTONIC in ns: the clock of the harness. The clock of Bun counts from another moment. */
export function monotonicNs(): bigint {
  if (libc.symbols.clock_gettime(CLOCK_MONOTONIC, timespecAddress) !== 0) throw new Error("clock_gettime failed");

  return timespec[0]! * 1_000_000_000n + timespec[1]!;
}

export function variable(name: string): string {
  const value = process.env[name];

  if (value === undefined || value === "") throw new Error(`${name} is not set`);

  return value;
}

function appender(folderVariable: string, suffix: string): (record: Buffer) => void {
  let file: number | undefined;

  return (record) => {
    file ??= openSync(join(variable(folderVariable), `${process.pid}${suffix}`), "a");

    if (writeSync(file, record) !== record.length) throw new Error(`short write of a ${suffix} record`);
  };
}

export const EventKind = { ENQUEUED: 1, STARTED: 2, FINISHED: 3, PRODUCER_STARTED: 4 } as const;
export const TaskKind = { NOOP: 1, IO_ASYNC: 2, CPU: 4 } as const;
export type TaskKindCode = (typeof TaskKind)[keyof typeof TaskKind];

const appendEvent = appender("QBENCH_EVENT_DIR", ".bin");
const event = Buffer.alloc(24);

export function emit(kind: (typeof EventKind)[keyof typeof EventKind], task: TaskKindCode, jobId: number): void {
  event.writeUInt8(kind, 0);
  event.writeUInt8(task, 1);
  event.writeUInt32LE(process.pid, 4);
  event.writeBigUInt64LE(BigInt(jobId), 8);
  event.writeBigUInt64LE(monotonicNs(), 16);
  appendEvent(event);
}

export type ScheduledJob = { readonly jobId: number; readonly kind: number };

export function decodeSchedule(data: Buffer): ScheduledJob[] {
  const size = 16;

  if (data.length % size !== 0) throw new Error(`the schedule does not end on a record: ${data.length} bytes`);

  return Array.from({ length: data.length / size }, (_, at) => ({
    jobId: Number(data.readBigUInt64LE(at * size)),
    kind: data.readUInt8(at * size + 8),
  }));
}

export const STEPS = 10;
export const Mark = { SENT: 0, BEGUN: 1, FIRST_STEP: 10, ENDED: 100 } as const;
const MARK_SIZE = 20;
const appendMark = appender("DURABLE_MARKS", ".marks");
const markRecord = Buffer.alloc(MARK_SIZE);

export function mark(run: number, what: number): void {
  markRecord.writeBigInt64LE(BigInt(run), 0);
  markRecord.writeInt32LE(what, 8);
  markRecord.writeBigInt64LE(monotonicNs(), 12);
  appendMark(markRecord);
}

/** Reads the new marks of every process, again and again. */
export class MarkReader {
  readonly #folder: string;
  readonly #files = new Map<string, { file: number; at: number }>();
  readonly #buffer = Buffer.allocUnsafe(MARK_SIZE * 4096);

  constructor(folder: string) {
    this.#folder = folder;
  }

  /** Calls `seen` with each new mark. A record that is not whole yet is read the next time. */
  read(seen: (run: number, what: number) => void): void {
    for (const name of readdirSync(this.#folder)) {
      if (!name.endsWith(".marks")) continue;
      let open = this.#files.get(name);

      if (open === undefined) this.#files.set(name, (open = { file: openSync(join(this.#folder, name), "r"), at: 0 }));

      for (;;) {
        const read = readSync(open.file, this.#buffer, 0, this.#buffer.length, open.at);
        const whole = read - (read % MARK_SIZE);

        for (let at = 0; at < whole; at += MARK_SIZE) seen(Number(this.#buffer.readBigInt64LE(at)), this.#buffer.readInt32LE(at + 8));
        open.at += whole;

        if (read < this.#buffer.length) break;
      }
    }
  }

  close(): void {
    for (const { file } of this.#files.values()) closeSync(file);
  }
}

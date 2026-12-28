// The CPU job: the arithmetic of bench_common/calibration.py, so many times that it takes 100 ms in this language.
const PROBES = 7;
const PROBE_LOOPS = 20_000_000;
const TARGET_MS = 100;

/** `loops` steps of value = (value * 1103515245 + 12345) mod 2^31. The result goes back to the caller, so the work stays. */
export function cpuWork(loops: number): number {
  let value = 1;

  for (let at = 0; at < loops; at++) value = (Math.imul(value, 1_103_515_245) + 12_345) & 0x7fff_ffff;

  return value;
}

/** The loops that take 100 ms on this processor: the median rate of the probes. The first one warms the compiler up. */
export function calibrate(): number {
  let sink = cpuWork(PROBE_LOOPS);
  const rates: number[] = [];

  for (let probe = 0; probe < PROBES; probe++) {
    const begun = performance.now();

    sink ^= cpuWork(PROBE_LOOPS);
    rates.push(PROBE_LOOPS / (performance.now() - begun));
  }

  if (sink < 0) throw new Error("the CPU job gave a negative number");

  return Math.max(1, Math.round(rates.sort((a, b) => a - b)[Math.floor(PROBES / 2)]! * TARGET_MS));
}

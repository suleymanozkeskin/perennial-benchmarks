//! The work of a CPU job, and the measurement that sets its length on a machine.

use std::hint::black_box;
use std::time::{Duration, Instant};

/// How long one CPU job runs, as in the Python rows.
const TARGET: Duration = Duration::from_millis(100);

/// The loops of one probe: some 10 ms on a processor of today, far above the resolution of the clock.
const PROBE_LOOPS: u64 = 10_000_000;
const PROBES: usize = 7;

/// `loops` steps of integer arithmetic, each one on the result of the step before. The compiler removes none.
pub fn work(loops: u64) -> u64 {
    let mut value = 1_u64;
    for _ in 0..loops {
        value = black_box((value * 1_103_515_245 + 12_345) & 0x7FFF_FFFF);
    }
    value
}

/// The loops that run for [`TARGET`] on this processor: from the median time of the probes.
pub fn calibrate() -> u64 {
    let mut times: Vec<Duration> = (0..PROBES)
        .map(|_| {
            let started = Instant::now();
            black_box(work(PROBE_LOOPS));
            started.elapsed()
        })
        .collect();
    times.sort_unstable();
    loops_for_target(times[PROBES / 2])
}

fn loops_for_target(probe: Duration) -> u64 {
    let loops = PROBE_LOOPS as f64 * TARGET.as_secs_f64() / probe.as_secs_f64();
    (loops.round() as u64).max(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_work_gives_the_values_of_the_python_body() {
        // cpu_work(1) and cpu_work(3) of bench_common/calibration.py
        assert_eq!(work(1), 1_103_527_590);
        assert_eq!(work(3), 662_824_084);
    }

    #[test]
    fn a_probe_of_half_the_target_gives_twice_its_loops() {
        assert_eq!(loops_for_target(TARGET / 2), 2 * PROBE_LOOPS);
    }
}

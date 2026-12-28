//! The closed loop: a fixed number of runs is open, and the end of a run starts the next one.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use perennial::{Client, DurableFunction, StartOutcome};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep};

use crate::durable::app::{InlineSteps, QueuedSteps, client_without_worker};
use crate::durable::marks::{FOLDER, Mark, MarkReader, mark};
use crate::environment::{required, required_number};
use crate::record_file::monotonic_ns;
use crate::served::a_worker_serves;

const WORKER_BOUND: Duration = Duration::from_secs(90);
const WORKER_POLL: Duration = Duration::from_millis(500);
const POLL: Duration = Duration::from_millis(1);
/// Far above any run here. A loop that sees no end for so long stops with an error.
const STALL: Duration = Duration::from_secs(60);

/// What the driver starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Steps {
    Inline,
    Queued,
}

fn steps_of(text: &str) -> Result<Steps, String> {
    match text {
        "inline" => Ok(Steps::Inline),
        "queued" => Ok(Steps::Queued),
        other => Err(format!("DURABLE_STEPS={other:?} is not inline or queued")),
    }
}

async fn start(client: &Client, steps: Steps, run: i64) -> Result<(), String> {
    let call = match steps {
        Steps::Inline => InlineSteps::call(run),
        Steps::Queued => QueuedSteps::call(run),
    };
    match client.start(call).await {
        StartOutcome::Started(_started) => Ok(()),
        StartOutcome::NotStarted(reason) => Err(format!("run {run} was not started: {reason}")),
        StartOutcome::MaybeStarted(maybe) => Err(format!("run {run} is maybe started: {}", maybe.reason)),
    }
}

/// When a phase starts no new run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Refill {
    /// The first runs are the only ones.
    Never,
    /// Until this time of the clock of the marks.
    Until { monotonic_ns: u64 },
}

impl Refill {
    fn is_open(self) -> bool {
        match self {
            Refill::Never => false,
            Refill::Until { monotonic_ns: end } => monotonic_ns() < end,
        }
    }
}

struct Driver {
    client: Arc<Client>,
    steps: Steps,
    concurrency: usize,
    reader: MarkReader,
}

impl Driver {
    /// Starts runs until `refill` closes, and waits until none is open. `numbers` gives the number of each run.
    async fn run_phase(&mut self, mut numbers: impl Iterator<Item = i64>, refill: Refill) -> Result<(), String> {
        let mut starts = JoinSet::new();
        let mut open = HashSet::new();
        let mut begin = |starts: &mut JoinSet<Result<(), String>>, open: &mut HashSet<i64>, count: usize| {
            for run in numbers.by_ref().take(count) {
                open.insert(run);
                mark(run, Mark::Sent);
                let (client, steps) = (Arc::clone(&self.client), self.steps);
                let _handle = starts.spawn(async move { start(&client, steps, run).await });
            }
        };
        begin(&mut starts, &mut open, self.concurrency);
        let mut last_end = Instant::now();
        let mut ended = Vec::new();
        while !open.is_empty() {
            ended.clear();
            self.reader.new_ends(&mut ended).map_err(|cause| format!("the marks cannot be read: {cause}"))?;
            for run in &ended {
                if open.remove(run) {
                    last_end = Instant::now();
                    if refill.is_open() {
                        begin(&mut starts, &mut open, 1);
                    }
                }
            }
            while let Some(started) = starts.try_join_next() {
                started.map_err(|cause| format!("a start stopped: {cause}"))??;
            }
            if last_end.elapsed() > STALL {
                return Err(format!("no run ended for {} s; open: {}", STALL.as_secs(), open.len()));
            }
            sleep(POLL).await;
        }
        // A run can end before the answer of its start is here.
        while let Some(started) = starts.join_next().await {
            started.map_err(|cause| format!("a start stopped: {cause}"))??;
        }
        Ok(())
    }
}

async fn wait_for_a_worker(client: &Client) -> Result<(), String> {
    let deadline = Instant::now() + WORKER_BOUND;
    while !a_worker_serves(client).await {
        if Instant::now() >= deadline {
            return Err(format!("no worker served within {} s", WORKER_BOUND.as_secs()));
        }
        sleep(WORKER_POLL).await;
    }
    Ok(())
}

/// The time in the text of the start signal: seconds of `CLOCK_MONOTONIC`, in nanoseconds.
fn deadline_of(text: &str) -> Result<u64, String> {
    match text.trim().parse::<f64>() {
        Ok(seconds) if seconds.is_finite() && seconds >= 0.0 => Ok((seconds * 1e9) as u64),
        Ok(_) | Err(_) => Err(format!("the start signal {text:?} is no time")),
    }
}

/// Waits for the start signal: the harness gives no time bound, and it kills a driver that it no longer needs.
async fn wait_for_go(folder: &Path) -> Result<u64, String> {
    let go = folder.join("go");
    loop {
        match std::fs::read_to_string(&go) {
            Ok(text) => return deadline_of(&text),
            Err(cause) if cause.kind() == std::io::ErrorKind::NotFound => sleep(POLL).await,
            Err(cause) => return Err(format!("{}: {cause}", go.display())),
        }
    }
}

pub async fn drive() -> Result<(), String> {
    let folder = required(FOLDER)?;
    let folder = Path::new(&folder);
    let mut driver = Driver {
        client: Arc::new(client_without_worker()?),
        steps: steps_of(&required("DURABLE_STEPS")?)?,
        concurrency: required_number("DURABLE_CONCURRENCY")?,
        reader: MarkReader::new(folder),
    };
    wait_for_a_worker(&driver.client).await?;
    driver.run_phase((1..).map(|number: i64| -number), Refill::Never).await?;
    let _ready =
        std::fs::File::create(folder.join("ready-driver")).map_err(|cause| format!("ready-driver: {cause}"))?;
    let end = wait_for_go(folder).await?;
    driver.run_phase(0.., Refill::Until { monotonic_ns: end }).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_start_signal_is_a_time_in_seconds() {
        assert_eq!(deadline_of("12.5"), Ok(12_500_000_000));
        for text in ["", "soon", "NaN", "-1"] {
            assert!(deadline_of(text).is_err(), "{text}");
        }
    }

    #[test]
    fn a_phase_that_never_refills_is_closed_from_the_start() {
        assert!(!Refill::Never.is_open());
        assert!(!Refill::Until { monotonic_ns: 0 }.is_open());
        assert!(Refill::Until { monotonic_ns: u64::MAX }.is_open());
    }
}

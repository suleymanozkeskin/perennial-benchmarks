//! The workload: a task that does nothing, and two durable functions that run it 10 times, one step after the other.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Client, Config, Database, Definitions, DurableFunction, DurableFunctionSpec, Execution,
    NoError, RunDeadline, RunStop, SharedAsyncProcesses, SharedProcessSpec, Task, TaskSpec, Worker, WorkflowContext,
    WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::durable::marks::{Mark, mark};
use crate::environment::{required, required_number};
use crate::served::problems_of;

const STEPS: i64 = 10;
const STEP_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_DRAIN_TIME: Duration = Duration::from_secs(30);
const WAKE_UP_CRASH_LIMIT: u32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepIn {
    run: i64,
    step: i64,
}

pub struct NoWork;

#[perennial::task]
impl Task for NoWork {
    const NAME: &'static str = "no_work";
    type Input = StepIn;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, STEP_TIMEOUT)
    }

    async fn run(_attempt: Attempt, value: StepIn) -> Result<i64, AttemptStop<NoError>> {
        mark(value.run, Mark::Step(value.step as i32));
        Ok(value.step)
    }
}

/// Each step runs in the seat of the function.
pub struct InlineSteps;

#[perennial::workflow]
impl DurableFunction for InlineSteps {
    const NAME: &'static str = "inline_steps";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }

    async fn run(ctx: WorkflowContext, run: i64) -> Result<i64, RunStop<NoError>> {
        mark(run, Mark::Begun);
        for step in 0..STEPS {
            ctx.run_inline_step(NoWork::inline_call(StepIn { run, step })).await?;
        }
        mark(run, Mark::Ended);
        Ok(STEPS)
    }
}

/// Each step goes through the queue.
pub struct QueuedSteps;

#[perennial::workflow]
impl DurableFunction for QueuedSteps {
    const NAME: &'static str = "queued_steps";
    const VERSION: u16 = 1;
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, RunDeadline::NoDeadline)
    }

    async fn run(ctx: WorkflowContext, run: i64) -> Result<i64, RunStop<NoError>> {
        mark(run, Mark::Begun);
        for step in 0..STEPS {
            ctx.run_step(NoWork::step_call(StepIn { run, step })).await?;
        }
        mark(run, Mark::Ended);
        Ok(STEPS)
    }
}

fn definitions() -> Definitions {
    Definitions::new().task::<NoWork>().durable_function::<InlineSteps>().durable_function::<QueuedSteps>()
}

fn config() -> Result<Config, String> {
    Ok(Config::new(Database::new(required("DURABLE_PG_URL")?)))
}

pub fn client_with_worker() -> Result<Client, String> {
    let spec = SharedProcessSpec {
        count: required_number("DURABLE_PROCESSES")?,
        seats_per_process: required_number("DURABLE_SEATS")?,
        max_drain_time: MAX_DRAIN_TIME,
    };
    let worker = Worker::new("durable")
        .shared_async(SharedAsyncProcesses::new(spec))
        .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT));
    Client::create(definitions(), config()?.worker(worker)).map_err(|invalid| problems_of(&invalid))
}

/// The client of the driver: it serves nothing.
pub fn client_without_worker() -> Result<Client, String> {
    Client::create(definitions(), config()?).map_err(|invalid| problems_of(&invalid))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_definitions_pass_the_check() {
        let passed = perennial::check(&definitions()).expect("the check passes");
        assert_eq!(passed.definitions, 3);
        assert!(passed.findings.is_empty(), "{:?}", passed.findings);
    }
}

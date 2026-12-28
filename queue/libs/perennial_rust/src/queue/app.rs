//! The client of the queue charts: with the worker of the cell, or with none.

use std::time::Duration;

use perennial::{
    Client, Config, Database, Definitions, IsolatedProcesses, ParentCpu, SharedAsyncProcesses, SharedProcessSpec,
    Worker,
};

use crate::environment::{number_in, optional, required, required_number};
use crate::queue::bodies::{CpuIsolated, IoShared, NoopIsolated, NoopShared};
use crate::served::problems_of;

pub const DATABASE_URL: &str = "QBENCH_PG_URL";
pub const PARENT_CPU: &str = "QBENCH_PERENNIAL_PARENT_CPU";
/// The value of [`PARENT_CPU`] for a parent process on any CPU.
pub const PARENT_CPU_SHARED: &str = "SHARED";
const ASYNC: &str = "QBENCH_PERENNIAL_ASYNC";
const ISOLATED: &str = "QBENCH_PERENNIAL_ISOLATED";
const RECYCLE_PER_SLOT: &str = "QBENCH_PERENNIAL_RECYCLE_PER_SLOT";

/// The claims that the worker holds ahead for each child process.
const BUFFER_PER_CHILD: u32 = 3;
const CLAIM_LEASE: Duration = Duration::from_secs(120);
const MAX_DRAIN_TIME: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AsyncGroup {
    count: u32,
    seats: u32,
}

/// The child processes of the cell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Groups {
    pub shared_async: Option<AsyncGroup>,
    isolated: Option<u32>,
}

fn async_group_of(text: &str) -> Result<AsyncGroup, String> {
    let (count, seats) = text.split_once('x').ok_or_else(|| format!("{ASYNC}={text:?} is not <count>x<seats>"))?;
    Ok(AsyncGroup { count: number_in(ASYNC, count)?, seats: number_in(ASYNC, seats)? })
}

impl Groups {
    pub fn of_the_cell() -> Result<Groups, String> {
        Ok(Groups {
            shared_async: optional(ASYNC).map(|text| async_group_of(&text)).transpose()?,
            isolated: optional(ISOLATED).map(|text| number_in(ISOLATED, &text)).transpose()?,
        })
    }

    fn child_processes(self) -> u32 {
        self.shared_async.map_or(0, |group| group.count) + self.isolated.unwrap_or(0)
    }

    /// The tasks of the groups that the cell has: a worker must be able to serve every task.
    fn definitions(self) -> Definitions {
        let mut definitions = Definitions::new();
        if self.shared_async.is_some() {
            definitions = definitions.task::<NoopShared>().task::<IoShared>();
        }
        if self.isolated.is_some() {
            definitions = definitions.blocking_task::<NoopIsolated>().blocking_task::<CpuIsolated>();
        }
        definitions
    }
}

fn parent_cpu_of(text: &str) -> Result<ParentCpu, String> {
    match text {
        PARENT_CPU_SHARED => Ok(ParentCpu::Shared),
        "OWN_CORE" => Ok(ParentCpu::OwnCore),
        other => Err(format!("{PARENT_CPU}={other:?} is not SHARED or OWN_CORE")),
    }
}

fn worker_of(groups: Groups) -> Result<Worker, String> {
    let recycle_per_slot: u32 = required_number(RECYCLE_PER_SLOT)?;
    let mut worker = Worker::new("bench")
        .prefetch_buffer(BUFFER_PER_CHILD * groups.child_processes())
        .claim_lease(CLAIM_LEASE)
        .parent_cpu(parent_cpu_of(&required(PARENT_CPU)?)?);
    if let Some(AsyncGroup { count, seats }) = groups.shared_async {
        let spec = SharedProcessSpec { count, seats_per_process: seats, max_drain_time: MAX_DRAIN_TIME };
        worker = worker.shared_async(SharedAsyncProcesses::new(spec).recycle_after_count(recycle_per_slot * seats));
    }
    if let Some(count) = groups.isolated {
        worker = worker.isolated(IsolatedProcesses::new(count).recycle_after_count(recycle_per_slot));
    }
    Ok(worker)
}

fn client_of(groups: Groups, worker: Option<Worker>) -> Result<Client, String> {
    let config = Config::new(Database::new(required(DATABASE_URL)?));
    let config = match worker {
        Some(worker) => config.worker(worker),
        None => config,
    };
    Client::create(groups.definitions(), config).map_err(|invalid| problems_of(&invalid))
}

pub fn client_with_worker() -> Result<Client, String> {
    let groups = Groups::of_the_cell()?;
    client_of(groups, Some(worker_of(groups)?))
}

/// The client of the producer and of the prepare step: it serves nothing.
pub fn client_without_worker(groups: Groups) -> Result<Client, String> {
    client_of(groups, None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_group_reads_its_count_and_its_seats() {
        assert_eq!(async_group_of("8x100"), Ok(AsyncGroup { count: 8, seats: 100 }));
        for text in ["8", "x", "8x", "ax1"] {
            assert!(async_group_of(text).is_err(), "{text}");
        }
    }

    #[test]
    fn the_definitions_of_each_cell_pass_the_check() {
        let group = Some(AsyncGroup { count: 1, seats: 100 });
        for (groups, count) in [
            (Groups { shared_async: group, isolated: None }, 2),
            (Groups { shared_async: None, isolated: Some(8) }, 2),
            (Groups { shared_async: group, isolated: Some(8) }, 4),
        ] {
            let passed = perennial::check(&groups.definitions()).expect("the check passes");
            assert_eq!(passed.definitions, count, "{groups:?}");
            assert!(passed.findings.is_empty(), "{groups:?}: {:?}", passed.findings);
        }
    }
}

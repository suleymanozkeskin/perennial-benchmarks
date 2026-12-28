//! The two workers of this program. A worker starts this program again for each child process, and a child must build the
//! definitions of its own worker.

use std::process::ExitCode;

use perennial::{Client, InvalidConfig, WorkerExitCode};
use tracing_subscriber::filter::LevelFilter;

use crate::{durable, queue};

/// The variable that tells a child process its worker.
const SERVED: &str = "PERENNIAL_BENCH_SERVED_WORKER";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServedWorker {
    Queue,
    Durable,
}

impl ServedWorker {
    const fn name(self) -> &'static str {
        match self {
            ServedWorker::Queue => "queue",
            ServedWorker::Durable => "durable",
        }
    }

    /// The worker that started this child process. `None`: no worker of this program did.
    pub fn of_the_parent() -> Option<ServedWorker> {
        let name = crate::environment::optional(SERVED)?;
        [ServedWorker::Queue, ServedWorker::Durable].into_iter().find(|worker| worker.name() == name)
    }

    /// Call it before any thread starts.
    pub fn tell_the_children(self) {
        // SAFETY: `main` calls it before it makes the runtime, so no other thread reads the environment.
        unsafe { std::env::set_var(SERVED, self.name()) }
    }

    fn client(self) -> Result<Client, String> {
        match self {
            ServedWorker::Queue => queue::app::client_with_worker(),
            ServedWorker::Durable => durable::app::client_with_worker(),
        }
    }
}

pub fn problems_of(invalid: &InvalidConfig) -> String {
    let problems = invalid.problems.iter().map(|problem| format!("{}: {}", problem.code.text(), problem.detail));
    problems.collect::<Vec<_>>().join("; ")
}

/// Runs the worker until a stop signal. In a child process it serves the runs of its parent.
pub async fn serve(worker: ServedWorker) -> ExitCode {
    // The engine keeps a subscriber that the program has set.
    tracing_subscriber::fmt().with_max_level(LevelFilter::WARN).with_writer(std::io::stderr).init();
    let client = match worker.client() {
        Ok(client) => client,
        Err(cause) => {
            eprintln!("perennial-bench: {cause}");
            return ExitCode::from(WorkerExitCode::ConfigInvalid.number());
        }
    };
    let served = client.serve().await;
    client.close().await;
    match served {
        Ok(_stopped) => ExitCode::from(WorkerExitCode::Stopped.number()),
        Err(reason) => {
            eprintln!("perennial-bench: the worker did not serve: {reason}");
            ExitCode::from(WorkerExitCode::of_serve_reason(&reason).number())
        }
    }
}

/// Whether the health read shows a worker with a child process. `false` also while the database has no schema.
pub async fn a_worker_serves(client: &Client) -> bool {
    client.ops().health().await.is_ok_and(|report| {
        report
            .workers
            .iter()
            .any(|entry| matches!(entry, perennial::WorkerEntry::Reported(facts) if facts.child_process_count > 0))
    })
}

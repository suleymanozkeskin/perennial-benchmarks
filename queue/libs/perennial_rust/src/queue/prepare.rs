//! The untimed step before a run: a worker makes the schema and registers the tasks, and a send before that is refused.

use std::process::ExitStatus;
use std::time::Duration;

use tokio::process::{Child, Command};
use tokio::time::{Instant, sleep, timeout};
use tokio_postgres::NoTls;

use crate::environment::required;
use crate::queue::app::{DATABASE_URL, Groups, PARENT_CPU, PARENT_CPU_SHARED, client_without_worker};
use crate::served::a_worker_serves;

const START_BOUND: Duration = Duration::from_secs(90);
const STOP_BOUND: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(200);

/// Perennial asks for a value above 0 and below the wake-up time limit (60 s).
async fn limit_idle_transactions() -> Result<(), String> {
    let failed = |cause: tokio_postgres::Error| format!("the limit of idle transactions was not set: {cause}");
    let (client, connection) = tokio_postgres::connect(&required(DATABASE_URL)?, NoTls).await.map_err(failed)?;
    let driver = tokio::spawn(connection);
    let statement = "DO $$ BEGIN EXECUTE format('ALTER DATABASE %I SET idle_in_transaction_session_timeout = ''30s''', \
                     current_database()); END $$";
    let answer = client.batch_execute(statement).await.map_err(failed);
    drop(client);
    // The driver ends with the client. Its own error does not change the answer of the statement.
    let _ended = driver.await;
    answer
}

/// Waits until the worker serves. `false`: it ended, or the time bound passed.
async fn wait_until_it_serves(worker: &mut Child) -> Result<bool, String> {
    let client = client_without_worker(Groups::of_the_cell()?)?;
    let deadline = Instant::now() + START_BOUND;
    let mut serves = false;
    while !serves && Instant::now() < deadline && matches!(worker.try_wait(), Ok(None)) {
        sleep(POLL).await;
        serves = a_worker_serves(&client).await;
    }
    client.close().await;
    Ok(serves)
}

/// Sends SIGTERM and waits for the end. A worker that does not end within the bound is killed.
async fn stop(worker: &mut Child) -> Result<ExitStatus, String> {
    // `id` is `None` for a worker that has ended and was waited for: then there is nothing to signal.
    if let Some(pid) = worker.id().and_then(|pid| libc::pid_t::try_from(pid).ok()) {
        // SAFETY: `kill` reads its two integers only. The child was not waited for, so the pid is still its own.
        let _ended_already = unsafe { libc::kill(pid, libc::SIGTERM) };
    }
    match timeout(STOP_BOUND, worker.wait()).await {
        Ok(ended) => ended.map_err(|cause| format!("the worker cannot be waited for: {cause}")),
        Err(_passed) => {
            let killed = worker.kill().await;
            Err(format!("the worker did not stop within {} s; killed: {killed:?}", STOP_BOUND.as_secs()))
        }
    }
}

pub async fn prepare() -> Result<(), String> {
    limit_idle_transactions().await?;
    let program = std::env::current_exe().map_err(|cause| format!("this program has no path: {cause}"))?;
    // This step runs on the control core, which cannot give the parent process a core of its own.
    let mut worker = Command::new(program)
        .args(["queue", "worker"])
        .env(PARENT_CPU, PARENT_CPU_SHARED)
        .kill_on_drop(true)
        .spawn()
        .map_err(|cause| format!("the worker did not start: {cause}"))?;
    let served = wait_until_it_serves(&mut worker).await;
    let ended = stop(&mut worker).await?;
    match served? {
        true if ended.success() => Ok(()),
        served => Err(format!("the worker served: {served}; its end: {ended}")),
    }
}

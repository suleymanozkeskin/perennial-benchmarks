//! The four tasks of the charts. Each body writes STARTED first and FINISHED last, and gives the job id back.

use std::sync::OnceLock;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, Execution, NoError, PerennialError, Task, TaskSpec, blocking,
};
use serde::{Deserialize, Serialize};

use crate::environment::{required, required_number};
use crate::queue::cpu;
use crate::queue::events::{Event, JobKind, emit};

/// Far above a job (about 100 ms) and above the timeout of the I/O client.
const TIMEOUT: Duration = Duration::from_secs(60);

const HTTP_TIMEOUT: Duration = Duration::from_secs(30);

/// The connections that a process keeps open. More than the seats of a child process, so no request opens a new one
/// after the first requests.
const HTTP_CONNECTIONS: usize = 1_000;

/// The fake API did not answer with status 200.
#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum IoError {
    #[perennial(code = "IO_FAILED")]
    IoFailed { cause: String },
}

struct Api {
    client: reqwest::Client,
    url: String,
}

/// The one HTTP client of this process.
fn api() -> &'static Api {
    static API: OnceLock<Api> = OnceLock::new();
    API.get_or_init(|| {
        let made = required("QBENCH_STUB_URL").and_then(|root| {
            let client = reqwest::Client::builder()
                .no_proxy()
                .pool_max_idle_per_host(HTTP_CONNECTIONS)
                .timeout(HTTP_TIMEOUT)
                .build()
                .map_err(|cause| cause.to_string())?;
            Ok(Api { client, url: format!("{}/delay/100", root.trim_end_matches('/')) })
        });
        made.unwrap_or_else(|cause| panic!("the I/O jobs have no HTTP client: {cause}"))
    })
}

/// One request, with its whole answer read, so that the connection is free again.
async fn get_with_delay() -> Result<(), IoError> {
    let Api { client, url } = api();
    let failed = |cause: String| IoError::IoFailed { cause: format!("GET {url}: {cause}") };
    let answer = client.get(url).send().await.map_err(|cause| failed(cause.to_string()))?;
    let status = answer.status();
    let _body = answer.bytes().await.map_err(|cause| failed(cause.to_string()))?;
    if status == reqwest::StatusCode::OK { Ok(()) } else { Err(failed(format!("status {status}"))) }
}

fn cpu_loops() -> u64 {
    static LOOPS: OnceLock<u64> = OnceLock::new();
    *LOOPS.get_or_init(|| {
        required_number("QBENCH_CPU_LOOPS").unwrap_or_else(|cause| panic!("the CPU jobs have no length: {cause}"))
    })
}

/// No work, on a shared async seat.
pub struct NoopShared;

#[perennial::task]
impl Task for NoopShared {
    const NAME: &'static str = "qb_noop_shared";
    type Input = u64;
    type Output = u64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, TIMEOUT)
    }

    async fn run(_attempt: Attempt, job_id: u64) -> Result<u64, AttemptStop<NoError>> {
        emit(Event::Started, JobKind::Noop, job_id);
        emit(Event::Finished, JobKind::Noop, job_id);
        Ok(job_id)
    }
}

/// One HTTP request of 100 ms, on a shared async seat.
pub struct IoShared;

#[perennial::task]
impl Task for IoShared {
    const NAME: &'static str = "qb_io_shared";
    type Input = u64;
    type Output = u64;
    type Error = IoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, TIMEOUT)
    }

    async fn run(_attempt: Attempt, job_id: u64) -> Result<u64, AttemptStop<IoError>> {
        emit(Event::Started, JobKind::IoAsync, job_id);
        get_with_delay().await?;
        emit(Event::Finished, JobKind::IoAsync, job_id);
        Ok(job_id)
    }
}

/// No work, in an isolated child process.
pub struct NoopIsolated;

#[perennial::task]
impl BlockingTask for NoopIsolated {
    const NAME: &'static str = "qb_noop_isolated";
    type Input = u64;
    type Output = u64;
    type Error = NoError;

    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, TIMEOUT)
    }

    fn run(_attempt: blocking::Attempt, job_id: u64) -> Result<u64, AttemptStop<NoError>> {
        emit(Event::Started, JobKind::Noop, job_id);
        emit(Event::Finished, JobKind::Noop, job_id);
        Ok(job_id)
    }
}

/// 100 ms of arithmetic, in an isolated child process.
pub struct CpuIsolated;

#[perennial::task]
impl BlockingTask for CpuIsolated {
    const NAME: &'static str = "qb_cpu_isolated";
    type Input = u64;
    type Output = u64;
    type Error = NoError;

    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, TIMEOUT)
    }

    fn run(_attempt: blocking::Attempt, job_id: u64) -> Result<u64, AttemptStop<NoError>> {
        emit(Event::Started, JobKind::Cpu, job_id);
        std::hint::black_box(cpu::work(cpu_loops()));
        emit(Event::Finished, JobKind::Cpu, job_id);
        Ok(job_id)
    }
}

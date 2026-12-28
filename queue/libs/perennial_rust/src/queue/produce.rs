//! The producer: one `send` for each job of the schedule, one after the other.

use std::process::ExitCode;

use perennial::{BlockingTask, Client, PerennialError, Reason, SendOutcome, Task, TaskCall};

use crate::queue::app::{Groups, client_without_worker};
use crate::queue::bodies::{CpuIsolated, IoShared, NoopIsolated, NoopShared};
use crate::queue::events::{Event, JobKind, emit};

/// Job id u64, kind u8, 7 zero bytes; little endian (`bench_common/schedule.py`).
const SCHEDULE_RECORD_BYTES: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Job {
    id: u64,
    kind: JobKind,
}

fn decode_schedule(data: &[u8]) -> Result<Vec<Job>, String> {
    let (records, rest) = data.as_chunks::<SCHEDULE_RECORD_BYTES>();
    if !rest.is_empty() {
        return Err(format!("{} bytes after the last whole record", rest.len()));
    }
    let job = |(position, record): (usize, &[u8; SCHEDULE_RECORD_BYTES])| {
        let [id @ .., kind, _, _, _, _, _, _, _] = record;
        let kind = JobKind::of_code(*kind).ok_or_else(|| format!("record {position} has the job kind {kind}"))?;
        Ok(Job { id: u64::from_le_bytes(*id), kind })
    };
    records.iter().enumerate().map(job).collect()
}

/// A job that was not sent, or whose send has no answer.
struct NotSent {
    job_id: u64,
    cause: String,
}

async fn send<E: PerennialError>(client: &Client, call: TaskCall<u64, u64, E>) -> Result<(), String> {
    match client.send(call).await {
        SendOutcome::Sent(_sent) => Ok(()),
        SendOutcome::NotSent(reason) => Err(described("not sent", &reason)),
        SendOutcome::MaybeSent(maybe) => Err(described("maybe sent", &maybe.reason)),
    }
}

fn described(outcome: &str, reason: &impl Reason) -> String {
    format!("{outcome}: {reason}")
}

async fn send_job(client: &Client, groups: Groups, job: Job) -> Result<(), String> {
    match (job.kind, groups.shared_async) {
        (JobKind::Noop, Some(_)) => send(client, NoopShared::call(job.id)).await,
        (JobKind::Noop, None) => send(client, NoopIsolated::call(job.id)).await,
        (JobKind::IoAsync, _) => send(client, IoShared::call(job.id)).await,
        (JobKind::Cpu, _) => send(client, CpuIsolated::call(job.id)).await,
    }
}

async fn send_all(client: &Client, groups: Groups, jobs: &[Job]) -> Result<(), NotSent> {
    emit(Event::ProducerStarted, JobKind::Noop, 0);
    for job in jobs {
        send_job(client, groups, *job).await.map_err(|cause| NotSent { job_id: job.id, cause })?;
        emit(Event::Enqueued, job.kind, job.id);
    }
    Ok(())
}

fn prepared(schedule: &str) -> Result<(Vec<Job>, Groups, Client), String> {
    let data = std::fs::read(schedule).map_err(|cause| format!("{schedule}: {cause}"))?;
    let jobs = decode_schedule(&data).map_err(|cause| format!("{schedule}: {cause}"))?;
    let groups = Groups::of_the_cell()?;
    Ok((jobs, groups, client_without_worker(groups)?))
}

/// Exit code 2: the schedule or the settings are wrong, and no job was sent. 1: a send failed.
pub async fn produce(schedule: &str) -> ExitCode {
    let (jobs, groups, client) = match prepared(schedule) {
        Ok(prepared) => prepared,
        Err(cause) => {
            eprintln!("perennial-bench: {cause}");
            return ExitCode::from(2);
        }
    };
    let sent = send_all(&client, groups, &jobs).await;
    client.close().await;
    match sent {
        Ok(()) => {
            println!("{}", serde_json::json!({ "sent": jobs.len() }));
            ExitCode::SUCCESS
        }
        Err(NotSent { job_id, cause }) => {
            eprintln!("{}", serde_json::json!({ "failed_job": job_id, "cause": cause }));
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(id: u64, kind: u8) -> Vec<u8> {
        [&id.to_le_bytes()[..], &[kind], &[0; 7]].concat()
    }

    #[test]
    fn a_schedule_gives_its_jobs_in_order() {
        let data = [record(7, 1), record(1 << 40, 4)].concat();
        let expected = vec![Job { id: 7, kind: JobKind::Noop }, Job { id: 1 << 40, kind: JobKind::Cpu }];
        assert_eq!(decode_schedule(&data), Ok(expected));
    }

    #[test]
    fn a_damaged_schedule_is_refused() {
        assert!(decode_schedule(&[0; 17]).is_err());
        assert!(decode_schedule(&record(1, 3)).is_err());
    }
}

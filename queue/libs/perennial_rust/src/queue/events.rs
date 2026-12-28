//! The job event record of the harness (`bench_common/events.py`).

use crate::record_file::{RecordFile, monotonic_ns};

static EVENTS: RecordFile = RecordFile::new("QBENCH_EVENT_DIR", "bin");

const RECORD_BYTES: usize = 24;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Event {
    Enqueued = 1,
    Started = 2,
    Finished = 3,
    /// The producer started to send (job 0).
    ProducerStarted = 4,
}

/// The kinds of a job that the three charts have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum JobKind {
    Noop = 1,
    IoAsync = 2,
    Cpu = 4,
}

impl JobKind {
    /// `None`: no chart of this adapter has a job of this kind.
    pub fn of_code(code: u8) -> Option<JobKind> {
        [JobKind::Noop, JobKind::IoAsync, JobKind::Cpu].into_iter().find(|kind| *kind as u8 == code)
    }
}

/// Event u8, kind u8, 2 zero bytes, pid u32, job id u64, time u64; little endian.
fn record_of(event: Event, kind: JobKind, pid: u32, job_id: u64, at_ns: u64) -> [u8; RECORD_BYTES] {
    let mut record = [0; RECORD_BYTES];
    record[0] = event as u8;
    record[1] = kind as u8;
    record[4..8].copy_from_slice(&pid.to_le_bytes());
    record[8..16].copy_from_slice(&job_id.to_le_bytes());
    record[16..24].copy_from_slice(&at_ns.to_le_bytes());
    record
}

/// Writes one record with the time of now.
pub fn emit(event: Event, kind: JobKind, job_id: u64) {
    EVENTS.append(&record_of(event, kind, std::process::id(), job_id, monotonic_ns()));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_record_has_the_layout_of_the_harness() {
        // struct.pack("<BBxxIQQ", 2, 4, 258, 3, 5)
        let expected = [2, 4, 0, 0, 2, 1, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0];
        assert_eq!(record_of(Event::Started, JobKind::Cpu, 258, 3, 5), expected);
    }
}

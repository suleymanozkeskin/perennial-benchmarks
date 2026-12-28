//! A file of fixed-size records for each process, and the clock of the records.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::OnceLock;

/// `CLOCK_MONOTONIC` in nanoseconds: the clock of `time.monotonic_ns` in the harness.
pub fn monotonic_ns() -> u64 {
    let mut now = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: `clock_gettime` writes one `timespec` to the address of `now`, which lives until the call returns.
    let answer = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &raw mut now) };
    assert_eq!(answer, 0, "CLOCK_MONOTONIC exists on every system of this benchmark");
    now.tv_sec.unsigned_abs() * 1_000_000_000 + now.tv_nsec.unsigned_abs()
}

/// The record file of this process: `<folder>/<pid>.<ending>`. A child process is a new program start, so it opens its own.
pub struct RecordFile {
    folder_variable: &'static str,
    ending: &'static str,
    file: OnceLock<File>,
}

impl RecordFile {
    pub const fn new(folder_variable: &'static str, ending: &'static str) -> RecordFile {
        RecordFile { folder_variable, ending, file: OnceLock::new() }
    }

    fn open(&self) -> Result<File, String> {
        let folder = crate::environment::required(self.folder_variable)?;
        let path = Path::new(&folder).join(format!("{}.{}", std::process::id(), self.ending));
        OpenOptions::new().create(true).append(true).open(&path).map_err(|cause| format!("{}: {cause}", path.display()))
    }

    /// Appends `record` with one `write` call. A record that is not written whole makes the run invalid, so the process
    /// ends.
    pub fn append(&self, record: &[u8]) {
        let mut file = self.file.get_or_init(|| self.open().unwrap_or_else(|cause| end_the_process(&cause)));
        match file.write(record) {
            Ok(written) if written == record.len() => {}
            Ok(written) => end_the_process(&format!("a short record: {written} of {} bytes", record.len())),
            Err(cause) => end_the_process(&format!("a record was not written: {cause}")),
        }
    }
}

fn end_the_process(cause: &str) -> ! {
    eprintln!("perennial-bench: process {}: {cause}", std::process::id());
    std::process::abort()
}

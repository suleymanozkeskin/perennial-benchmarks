//! The time marks of the runs (`durable/marks.py`): one file for each process, and the reader of all of them.

use std::collections::HashMap;
use std::ffi::OsString;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use crate::record_file::{RecordFile, monotonic_ns};

pub const FOLDER: &str = "DURABLE_MARKS";
const ENDING: &str = "marks";
static MARKS: RecordFile = RecordFile::new(FOLDER, ENDING);

const RECORD_BYTES: usize = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mark {
    Sent,
    Begun,
    /// A step body, counted from 0.
    Step(i32),
    Ended,
}

impl Mark {
    pub const fn code(self) -> i32 {
        match self {
            Mark::Sent => 0,
            Mark::Begun => 1,
            Mark::Step(step) => 10 + step,
            Mark::Ended => 100,
        }
    }
}

/// Run i64, code i32, time i64; little endian, no padding.
fn record_of(run: i64, mark: Mark, at_ns: u64) -> [u8; RECORD_BYTES] {
    let mut record = [0; RECORD_BYTES];
    record[..8].copy_from_slice(&run.to_le_bytes());
    record[8..12].copy_from_slice(&mark.code().to_le_bytes());
    record[12..].copy_from_slice(&at_ns.to_le_bytes());
    record
}

/// Writes one record with the time of now.
pub fn mark(run: i64, mark: Mark) {
    MARKS.append(&record_of(run, mark, monotonic_ns()));
}

/// Reads the new records of every process, again and again.
pub struct MarkReader {
    folder: PathBuf,
    /// The bytes that were read of each file. A record that is not whole yet is read again.
    read: HashMap<OsString, u64>,
    bytes: Vec<u8>,
}

impl MarkReader {
    pub fn new(folder: &Path) -> MarkReader {
        MarkReader { folder: folder.to_owned(), read: HashMap::new(), bytes: Vec::new() }
    }

    /// Adds to `ended` each run with a new mark of its end.
    pub fn new_ends(&mut self, ended: &mut Vec<i64>) -> std::io::Result<()> {
        for entry in std::fs::read_dir(&self.folder)? {
            let entry = entry?;
            if entry.path().extension().is_none_or(|ending| ending != ENDING) {
                continue;
            }
            let read = self.read.entry(entry.file_name()).or_insert(0);
            let mut file = File::open(entry.path())?;
            file.seek(SeekFrom::Start(*read))?;
            self.bytes.clear();
            file.read_to_end(&mut self.bytes)?;
            let (records, _not_whole_yet) = self.bytes.as_chunks::<RECORD_BYTES>();
            *read += (records.len() * RECORD_BYTES) as u64;
            ended.extend(records.iter().filter_map(run_that_ended));
        }
        Ok(())
    }
}

fn run_that_ended(record: &[u8; RECORD_BYTES]) -> Option<i64> {
    let [r0, r1, r2, r3, r4, r5, r6, r7, c0, c1, c2, c3, ..] = *record;
    let has_ended = i32::from_le_bytes([c0, c1, c2, c3]) == Mark::Ended.code();
    has_ended.then(|| i64::from_le_bytes([r0, r1, r2, r3, r4, r5, r6, r7]))
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;

    #[test]
    fn a_record_has_the_layout_of_the_harness() {
        // struct.pack("<qiq", -2, 13, 5)
        let expected = [254, 255, 255, 255, 255, 255, 255, 255, 13, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0];
        assert_eq!(record_of(-2, Mark::Step(3), 5), expected);
    }

    #[test]
    fn the_reader_gives_each_end_once_and_waits_for_a_whole_record() {
        let folder = std::env::temp_dir().join(format!("perennial-bench-marks-{}", std::process::id()));
        std::fs::create_dir_all(&folder).expect("a folder");
        let mut file = File::create(folder.join("1.marks")).expect("a file");
        let mut reader = MarkReader::new(&folder);
        let mut new_ends = || {
            let mut ended = Vec::new();
            reader.new_ends(&mut ended).expect("the marks read");
            ended
        };
        let (begun, ended) = (record_of(4, Mark::Begun, 1), record_of(4, Mark::Ended, 2));
        file.write_all(&[&begun[..], &ended[..7]].concat()).expect("a write");
        assert!(new_ends().is_empty());
        file.write_all(&ended[7..]).expect("a write");
        assert_eq!(new_ends(), [4]);
        assert!(new_ends().is_empty());
        std::fs::remove_file(folder.join("1.marks")).expect("the file goes");
        std::fs::remove_dir(&folder).expect("the folder goes");
    }
}

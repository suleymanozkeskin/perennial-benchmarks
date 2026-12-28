//! The benchmark adapter of the Rust client of Perennial: one program for the queue charts and the durable functions.
//!
//! Exit codes: 0; 1 for a failed command, with the cause on stderr; 2 for a wrong command. A worker that ends by itself
//! gives the exit code of `perennial::WorkerExitCode`.

mod durable;
mod environment;
mod queue;
mod record_file;
mod served;

use std::process::ExitCode;

use crate::served::ServedWorker;

const USAGE: &str = "usage: perennial-bench calibrate
       perennial-bench queue prepare | produce --schedule PATH | worker
       perennial-bench durable worker | drive";

/// The first argument of a child process that a worker of the engine starts from this program.
const CHILD_MODE: &str = "--perennial-child";

enum Command {
    Calibrate,
    Prepare,
    Produce { schedule: String },
    Drive,
    Serve(ServedWorker),
}

/// A command line, or `None` for one that this program does not know.
fn command_of(arguments: &[&str]) -> Option<Command> {
    match arguments {
        ["calibrate"] => Some(Command::Calibrate),
        ["queue", "prepare"] => Some(Command::Prepare),
        ["queue", "produce", "--schedule", schedule] => Some(Command::Produce { schedule: (*schedule).to_owned() }),
        ["queue", "worker"] => Some(Command::Serve(ServedWorker::Queue)),
        ["durable", "worker"] => Some(Command::Serve(ServedWorker::Durable)),
        ["durable", "drive"] => Some(Command::Drive),
        [CHILD_MODE, ..] => ServedWorker::of_the_parent().map(Command::Serve),
        _ => None,
    }
}

fn exit_code_of(ended: Result<(), String>) -> ExitCode {
    match ended {
        Ok(()) => ExitCode::SUCCESS,
        Err(cause) => {
            eprintln!("perennial-bench: {cause}");
            ExitCode::FAILURE
        }
    }
}

async fn run(command: Command) -> ExitCode {
    match command {
        Command::Calibrate => {
            println!("{}", serde_json::json!({ "cpu_loops": queue::cpu::calibrate() }));
            ExitCode::SUCCESS
        }
        Command::Prepare => exit_code_of(queue::prepare::prepare().await),
        Command::Produce { schedule } => queue::produce::produce(&schedule).await,
        Command::Drive => exit_code_of(durable::drive::drive().await),
        Command::Serve(worker) => served::serve(worker).await,
    }
}

fn main() -> ExitCode {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let words: Vec<&str> = arguments.iter().map(String::as_str).collect();
    let Some(command) = command_of(&words) else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    if let Command::Serve(worker) = &command {
        worker.tell_the_children();
    }
    match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(runtime) => runtime.block_on(run(command)),
        Err(cause) => exit_code_of(Err(format!("the runtime did not start: {cause}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_wrong_command_is_no_command() {
        for words in [&[][..], &["queue"], &["queue", "produce"], &["queue", "worker", "more"], &["drive"]] {
            assert!(command_of(words).is_none(), "{words:?}");
        }
    }

    #[test]
    fn each_command_line_gives_its_command() {
        assert!(matches!(command_of(&["calibrate"]), Some(Command::Calibrate)));
        assert!(matches!(command_of(&["queue", "prepare"]), Some(Command::Prepare)));
        assert!(matches!(
            command_of(&["queue", "produce", "--schedule", "jobs"]),
            Some(Command::Produce { schedule }) if schedule == "jobs"
        ));
        assert!(matches!(command_of(&["queue", "worker"]), Some(Command::Serve(ServedWorker::Queue))));
        assert!(matches!(command_of(&["durable", "worker"]), Some(Command::Serve(ServedWorker::Durable))));
        assert!(matches!(command_of(&["durable", "drive"]), Some(Command::Drive)));
    }
}

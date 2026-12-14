//! Linux pipeline supervisor.
//!
//! The binary owns the process signal mask and standard streams for the duration of a run.

#![deny(unsafe_code)]
#![deny(unsafe_op_in_unsafe_fn)]
#![warn(clippy::undocumented_unsafe_blocks)]

#[cfg(not(target_os = "linux"))]
compile_error!("pipeglass 0.1 supports Linux only");

mod cgroup;
mod cli;
mod metrics;
mod pipeline;
// Only the Linux module may call unsafe kernel interfaces.
#[allow(unsafe_code)]
mod platform;
mod relay;
mod render;
mod report;
mod spawn;
mod terminal;
mod trace;

use std::{path::PathBuf, process::ExitCode};

use clap::Parser;
use cli::Cli;
use thiserror::Error;

/// Result type shared by the supervisor's internal modules.
pub type Result<T> = std::result::Result<T, Error>;

/// User-facing failures with process and descriptor context, but no internal ownership bookkeeping in normal output.
#[derive(Debug, Error)]
pub enum Error {
    #[error("{0}")]
    Cli(String),
    #[error("pipeglass: failed to create relay pipe: {source}")]
    CreatePipe {
        #[source]
        source: std::io::Error,
    },
    #[error("pipeglass: failed to inspect relay pipe capacity: {source}")]
    PipeCapacity {
        #[source]
        source: std::io::Error,
    },
    #[error("pipeglass: could not resize relay pipe from {from} to {to} bytes: {source}")]
    ResizePipe {
        from: usize,
        to: usize,
        #[source]
        source: std::io::Error,
    },
    #[error(
        "pipeglass: requested {requested} bytes of buffering per edge, but Linux rounded the ingress/egress pipes to {actual} bytes (pipe capacities round to powers of two pages)"
    )]
    BufferSizeMismatch { requested: usize, actual: usize },
    #[error("pipeglass: failed to spawn stage {index} (`{command}`): {source}")]
    SpawnStage {
        index: usize,
        command: String,
        #[source]
        source: std::io::Error,
    },
    #[error("pipeglass: failed to create stderr pipe for stage {index} (`{command}`): {source}")]
    StderrPipe {
        index: usize,
        command: String,
        #[source]
        source: std::io::Error,
    },
    #[error("pipeglass: failed to open pidfd for stage {index} (`{command}`): {source}")]
    PidfdOpen {
        index: usize,
        command: String,
        #[source]
        source: std::io::Error,
    },
    #[error("pipeglass: relay failed between {from} and {to}: {source}")]
    Relay {
        from: String,
        to: String,
        #[source]
        source: std::io::Error,
    },
    #[error("pipeglass: {context}: {source}")]
    Reactor {
        context: &'static str,
        #[source]
        source: std::io::Error,
    },
    #[error("pipeglass: internal invariant failed: {0}")]
    Invariant(String),
    #[error("pipeglass: failed to wait for stage {index} (`{command}`): {source}")]
    WaitStage {
        index: usize,
        command: String,
        #[source]
        source: std::io::Error,
    },
    #[error("pipeglass: failed to write JSON report `{path}`: {source}")]
    Report {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("pipeglass: failed to write trace `{path}`: {source}")]
    Trace {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();

    match pipeline::run(&cli) {
        Ok(outcome) => ExitCode::from(outcome.exit_code as u8),
        Err(error) => {
            // A closed diagnostic sink must not hide the supervisor failure behind Rust's usual panic status of 101.
            let _ = terminal::write_stderr_line(&cli::sanitize_diagnostic(&error.to_string()));
            // Syntax and option errors use the conventional command-line status.
            // Runtime supervision errors keep status 1.
            ExitCode::from(if matches!(error, Error::Cli(_)) { 2 } else { 1 })
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::cli::sanitize_diagnostic;

    #[test]
    fn top_level_diagnostic_escapes_terminal_controls() {
        // Synthesized errors are Pipeglass output, unlike child stderr, so they may never replay terminal controls or bidi overrides.
        assert_eq!(
            sanitize_diagnostic("bad\n\u{1b}[2J\u{202e}path"),
            "bad\\n\\u{1b}[2J\\u{202e}path"
        );
    }
}

//! JSON report generation.
//!
//! A report is built in a temporary file beside its destination, then renamed into place so readers never see a partial document.

use std::{
    fs::{self, OpenOptions},
    io::{self, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    time::Duration,
};

use serde::Serialize;

use crate::{
    Error,
    metrics::{CpuAccountingScope, ProcessState},
    pipeline::{StageExit, StageResult},
    relay::{EdgeCompletion, EdgeKind, RelayStats},
};

#[derive(Serialize)]
struct ExecutionReport<'a> {
    schema_version: u32,
    pipeglass_version: &'static str,
    started_at: Option<&'a str>,
    elapsed_ns: u128,
    exit_code: i32,
    pipefail: bool,
    termination: Option<TerminationReport>,
    supervisor_failure: Option<SupervisorFailureReport>,
    stages: Vec<StageReport<'a>>,
    edges: Vec<EdgeReport>,
}

#[derive(Serialize)]
struct StageReport<'a> {
    index: usize,
    argv: &'a [String],
    #[serde(skip_serializing_if = "Option::is_none")]
    argv_bytes_hex: Option<&'a [String]>,
    display_name: &'a str,
    pid: u32,
    exit: ExitReport,
    observed_cpu_time_ns: Option<u64>,
    max_rss_bytes: Option<u64>,
    voluntary_context_switches: Option<u64>,
    involuntary_context_switches: Option<u64>,
    cpu_accounting_scope: &'static str,
    elapsed_ns: u128,
    last_process_state: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stderr_tail: Option<&'a str>,
}

#[derive(Serialize)]
struct ExitReport {
    kind: &'static str,
    value: Option<i32>,
}

#[derive(Serialize)]
struct TerminationReport {
    kind: &'static str,
    value: i32,
    name: &'static str,
}

#[derive(Serialize)]
struct SupervisorFailureReport {
    kind: &'static str,
    message: String,
}

#[derive(Serialize)]
struct EdgeReport {
    kind: &'static str,
    from: Option<usize>,
    to: Option<usize>,
    bytes: u64,
    active_duration_ns: u128,
    average_bytes_per_second: f64,
    peak_window_bytes_per_second: Option<f64>,
    pressure_ratio: f64,
    pressure_duration_ns: u128,
    starvation_ratio: f64,
    starvation_duration_ns: u128,
    final_state: &'static str,
    buffer_mode: &'static str,
    buffer_target_bytes: usize,
    buffer_capacity_bytes: usize,
    ingress_capacity_bytes: usize,
    egress_capacity_bytes: usize,
    buffer_degraded: bool,
}

/// Borrowed execution data serialized into one report artifact.
pub struct ReportInput<'a> {
    pub started_at: Option<&'a str>,
    pub elapsed: Duration,
    pub exit_code: i32,
    pub pipefail: bool,
    pub termination_signal: Option<i32>,
    pub supervisor_failure: Option<&'a Error>,
    pub stages: &'a [StageResult],
    pub relays: &'a [RelayStats],
}

/// A temporary report reserved before spawn and removed on failure.
pub struct PreparedReport {
    destination: PathBuf,
    directory: fs::File,
    temporary: Option<PathBuf>,
    file: Option<fs::File>,
}

impl PreparedReport {
    /// Return the final path used to contextualize serialization failures.
    pub fn destination(&self) -> &Path {
        &self.destination
    }

    /// Serialize, durably flush, and atomically commit the prepared report.
    pub fn write(mut self, input: ReportInput<'_>) -> io::Result<()> {
        let report = execution_report(input);
        let bytes = serde_json::to_vec_pretty(&report).map_err(io::Error::other)?;
        let temporary = self
            .temporary
            .as_ref()
            .ok_or_else(|| io::Error::other("prepared report no longer owns a temporary path"))?;
        let file = self
            .file
            .as_mut()
            .ok_or_else(|| io::Error::other("prepared report no longer owns its file"))?;
        file.write_all(&bytes)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        // Close the file before publishing its name.
        drop(self.file.take());
        fs::rename(temporary, &self.destination)?;
        // Rename consumes the temporary name.
        // Clear it before directory fsync so `Drop` cannot unlink the committed file if durability reporting fails.
        self.temporary = None;
        self.directory.sync_all()
    }
}

impl Drop for PreparedReport {
    fn drop(&mut self) {
        if let Some(temporary) = self.temporary.take() {
            // Cleanup is best-effort because an earlier startup, relay, or serialization error carries the actionable context.
            let _ = fs::remove_file(temporary);
        }
    }
}

/// Validate and reserve a report destination before creating processes.
pub fn prepare_report(path: &Path) -> io::Result<PreparedReport> {
    let directory = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    path.file_name().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "report path has no file name")
    })?;
    if fs::symlink_metadata(path).is_ok_and(|metadata| metadata.is_dir()) {
        return Err(io::Error::from_raw_os_error(libc::EISDIR));
    }
    let directory_handle = fs::File::open(directory)?;
    let (temporary, file) = create_temporary_report(directory)?;
    Ok(PreparedReport {
        destination: path.to_path_buf(),
        directory: directory_handle,
        temporary: Some(temporary),
        file: Some(file),
    })
}

fn execution_report(input: ReportInput<'_>) -> ExecutionReport<'_> {
    ExecutionReport {
        schema_version: 2,
        pipeglass_version: env!("CARGO_PKG_VERSION"),
        started_at: input.started_at,
        elapsed_ns: input.elapsed.as_nanos(),
        exit_code: input.exit_code,
        pipefail: input.pipefail,
        termination: input.termination_signal.map(termination_report),
        supervisor_failure: input.supervisor_failure.map(supervisor_failure_report),
        stages: input.stages.iter().map(stage_report).collect(),
        edges: input.relays.iter().map(edge_report).collect(),
    }
}

fn edge_report(relay: &RelayStats) -> EdgeReport {
    let average = if relay.active_duration.is_zero() {
        0.0
    } else {
        relay.bytes as f64 / relay.active_duration.as_secs_f64()
    };

    EdgeReport {
        kind: edge_kind_name(relay.kind),
        from: relay.from,
        to: relay.to,
        bytes: relay.bytes,
        active_duration_ns: relay.active_duration.as_nanos(),
        average_bytes_per_second: average,
        peak_window_bytes_per_second: relay.peak_window_bytes_per_second,
        pressure_ratio: relay.pressure_ratio,
        pressure_duration_ns: relay.pressure_duration.as_nanos(),
        starvation_ratio: relay.starvation_ratio,
        starvation_duration_ns: relay.starvation_duration.as_nanos(),
        final_state: relay.completion.map_or("open", completion_name),
        buffer_mode: if relay.automatic_capacity {
            "auto"
        } else {
            "explicit"
        },
        buffer_target_bytes: relay.target_capacity_bytes,
        buffer_capacity_bytes: relay.capacity_bytes,
        ingress_capacity_bytes: relay.ingress_capacity_bytes,
        egress_capacity_bytes: relay.egress_capacity_bytes,
        buffer_degraded: relay.capacity_bytes != relay.target_capacity_bytes,
    }
}

fn supervisor_failure_report(error: &Error) -> SupervisorFailureReport {
    let kind = match error {
        Error::Relay { .. } => "relay",
        Error::Reactor { .. } => "reactor",
        Error::Invariant(_) => "invariant",
        _ => "supervisor",
    };
    SupervisorFailureReport {
        kind,
        message: error.to_string(),
    }
}

pub(crate) fn edge_kind_name(kind: EdgeKind) -> &'static str {
    match kind {
        EdgeKind::Internal => "internal",
        EdgeKind::Input => "input",
        EdgeKind::Output => "output",
    }
}

pub(crate) fn completion_name(completion: EdgeCompletion) -> &'static str {
    match completion {
        EdgeCompletion::ProducerEof => "producer_eof",
        EdgeCompletion::ConsumerClosed => "consumer_closed",
        EdgeCompletion::Cancelled => "cancelled",
        EdgeCompletion::Failed => "failed",
    }
}

fn stage_report(stage: &StageResult) -> StageReport<'_> {
    StageReport {
        index: stage.index,
        argv: &stage.argv,
        argv_bytes_hex: stage.argv_bytes_hex.as_deref(),
        display_name: &stage.display_name,
        pid: stage.pid,
        exit: exit_report(&stage.exit),
        observed_cpu_time_ns: stage.cpu_time_ns,
        max_rss_bytes: stage.max_rss_bytes,
        voluntary_context_switches: stage.voluntary_context_switches,
        involuntary_context_switches: stage.involuntary_context_switches,
        cpu_accounting_scope: cpu_scope_name(stage.cpu_accounting_scope),
        elapsed_ns: stage.elapsed.as_nanos(),
        last_process_state: stage.last_process_state.map(process_state_name),
        stderr_tail: stage.stderr_tail.as_deref(),
    }
}

pub(crate) fn cpu_scope_name(scope: CpuAccountingScope) -> &'static str {
    match scope {
        CpuAccountingScope::StageRoot => "stage_root",
        CpuAccountingScope::CgroupV2 => "cgroup_v2",
    }
}

pub(crate) fn process_state_name(state: ProcessState) -> &'static str {
    match state {
        ProcessState::Running => "running",
        ProcessState::Sleeping => "sleeping",
        ProcessState::Uninterruptible => "uninterruptible",
        ProcessState::Stopped => "stopped",
        ProcessState::Zombie => "zombie",
        ProcessState::Other(_) => "other",
    }
}

fn exit_report(exit: &StageExit) -> ExitReport {
    match exit {
        StageExit::Code(value) => ExitReport {
            kind: "code",
            value: Some(*value),
        },
        StageExit::Signal(value) => ExitReport {
            kind: "signal",
            value: Some(*value),
        },
        StageExit::Other => ExitReport {
            kind: "other",
            value: None,
        },
    }
}

fn termination_report(signal: i32) -> TerminationReport {
    TerminationReport {
        kind: "signal",
        value: signal,
        name: match signal {
            libc::SIGINT => "SIGINT",
            libc::SIGTERM => "SIGTERM",
            libc::SIGHUP => "SIGHUP",
            libc::SIGQUIT => "SIGQUIT",
            _ => "unknown",
        },
    }
}

fn create_temporary_report(directory: &Path) -> io::Result<(PathBuf, fs::File)> {
    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    for attempt in 0..16u8 {
        let temporary = temporary_path(directory, timestamp, attempt);
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            // Reports contain complete argv values, which commonly include credentials or private paths.
            // Never expose the temporary or its atomically renamed destination through a permissive process umask.
            .mode(0o600)
            .open(&temporary)
        {
            Ok(file) => return Ok((temporary, file)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "could not allocate a unique temporary report path",
    ))
}

fn temporary_path(directory: &Path, timestamp: u128, attempt: u8) -> PathBuf {
    // The temporary basename does not extend the final one.
    // Appending a suffix to a valid near-NAME_MAX destination would fail before atomic commit.
    directory.join(format!(
        ".pipeglass-report.{}.{}.{}.tmp",
        std::process::id(),
        timestamp,
        attempt
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partial_reactor_failure_has_a_machine_readable_edge_state() {
        // A relay syscall can fail after moving bytes.
        // Keep the last byte count and record the failure.
        let relay = RelayStats {
            kind: EdgeKind::Internal,
            from: Some(0),
            to: Some(1),
            bytes: 4096,
            active_duration: Duration::from_secs(1),
            live_bytes_per_second: None,
            peak_window_bytes_per_second: None,
            pressure_ratio: 0.25,
            live_pressure_ratio: 0.0,
            pressure_duration: Duration::from_millis(250),
            starvation_ratio: 0.0,
            live_starvation_ratio: 0.0,
            starvation_duration: Duration::ZERO,
            occupancy_ratio: None,
            capacity_bytes: 65_536,
            ingress_capacity_bytes: 32_768,
            egress_capacity_bytes: 32_768,
            target_capacity_bytes: 65_536,
            automatic_capacity: true,
            completion: Some(EdgeCompletion::Failed),
        };
        let report = edge_report(&relay);

        assert_eq!(report.bytes, 4096);
        assert_eq!(report.final_state, "failed");
        assert_eq!(report.pressure_duration_ns, 250_000_000);
        assert_eq!(report.kind, "internal");
    }

    #[test]
    fn supervisor_failure_classifies_relay_errors() {
        // Stable coarse categories let automation identify a data-plane failure without parsing the contextual human message.
        let error = Error::Relay {
            from: "producer".to_string(),
            to: "consumer".to_string(),
            source: io::Error::from_raw_os_error(libc::EIO),
        };
        let report = supervisor_failure_report(&error);

        assert_eq!(report.kind, "relay");
        assert!(report.message.contains("producer"));
        assert!(report.message.contains("consumer"));
    }

    #[test]
    fn prepared_report_supports_a_near_limit_destination_name() -> io::Result<()> {
        // Appending a suffix to this long basename would exceed the component limit.
        let directory =
            std::env::temp_dir().join(format!("pipeglass-report-name-test-{}", std::process::id()));
        fs::create_dir_all(&directory)?;
        let destination = directory.join(format!("{}.json", "r".repeat(235)));
        let prepared = prepare_report(&destination)?;
        prepared.write(ReportInput {
            started_at: None,
            elapsed: Duration::ZERO,
            exit_code: 0,
            pipefail: true,
            termination_signal: None,
            supervisor_failure: None,
            stages: &[],
            relays: &[],
        })?;

        let report: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&destination)?).map_err(io::Error::other)?;
        assert_eq!(report["schema_version"], 2);
        fs::remove_file(destination)?;
        fs::remove_dir(directory)?;
        Ok(())
    }

    #[test]
    fn prepared_report_is_owner_only_before_and_after_commit() -> io::Result<()> {
        use std::os::unix::fs::PermissionsExt;

        // The temporary file is visible while a pipeline runs, so security must hold before rename as well as on the final report.
        let directory =
            std::env::temp_dir().join(format!("pipeglass-report-mode-test-{}", std::process::id()));
        fs::create_dir_all(&directory)?;
        let destination = directory.join("run.json");
        let prepared = prepare_report(&destination)?;
        let temporary = prepared
            .temporary
            .as_ref()
            .ok_or_else(|| io::Error::other("prepared report has no temporary path"))?;
        assert_eq!(fs::metadata(temporary)?.permissions().mode() & 0o077, 0);

        prepared.write(ReportInput {
            started_at: None,
            elapsed: Duration::ZERO,
            exit_code: 0,
            pipefail: true,
            termination_signal: None,
            supervisor_failure: None,
            stages: &[],
            relays: &[],
        })?;
        assert_eq!(fs::metadata(&destination)?.permissions().mode() & 0o077, 0);
        fs::remove_file(destination)?;
        fs::remove_dir(directory)?;
        Ok(())
    }

    #[test]
    fn complete_schema_v2_example_matches_the_golden_contract() -> io::Result<()> {
        // The golden fixes values as well as keys, including optional fields, enum spellings, units, and automatic-buffer degradation.
        let stages = vec![
            StageResult {
                index: 0,
                argv: vec![
                    "producer".to_string(),
                    "--count".to_string(),
                    "1".to_string(),
                ],
                argv_bytes_hex: None,
                display_name: "producer".to_string(),
                pid: 101,
                cpu_time_ns: Some(500_000_000),
                max_rss_bytes: Some(2_097_152),
                voluntary_context_switches: Some(12),
                involuntary_context_switches: Some(2),
                cpu_accounting_scope: CpuAccountingScope::StageRoot,
                last_process_state: Some(ProcessState::Sleeping),
                elapsed: Duration::from_millis(1500),
                exit: StageExit::Code(0),
                stderr_tail: None,
            },
            StageResult {
                index: 1,
                argv: vec!["consumer".to_string(), "a\u{fffd}".to_string()],
                argv_bytes_hex: Some(vec!["636f6e73756d6572".to_string(), "61ff".to_string()]),
                display_name: "consumer".to_string(),
                pid: 102,
                cpu_time_ns: Some(250_000_000),
                max_rss_bytes: Some(4_194_304),
                voluntary_context_switches: Some(4),
                involuntary_context_switches: Some(1),
                cpu_accounting_scope: CpuAccountingScope::CgroupV2,
                last_process_state: Some(ProcessState::Running),
                elapsed: Duration::from_secs(2),
                exit: StageExit::Signal(libc::SIGTERM),
                stderr_tail: Some("terminating".to_string()),
            },
        ];
        let relays = vec![RelayStats {
            kind: EdgeKind::Internal,
            from: Some(0),
            to: Some(1),
            bytes: 1_000,
            active_duration: Duration::from_secs(2),
            live_bytes_per_second: None,
            peak_window_bytes_per_second: Some(600.0),
            pressure_ratio: 0.25,
            live_pressure_ratio: 0.0,
            pressure_duration: Duration::from_millis(500),
            starvation_ratio: 0.125,
            live_starvation_ratio: 0.0,
            starvation_duration: Duration::from_millis(250),
            occupancy_ratio: None,
            capacity_bytes: 32_768,
            ingress_capacity_bytes: 16_384,
            egress_capacity_bytes: 16_384,
            target_capacity_bytes: 65_536,
            automatic_capacity: true,
            completion: Some(EdgeCompletion::Cancelled),
        }];
        let actual = serde_json::to_value(execution_report(ReportInput {
            started_at: Some("2026-08-01T12:00:00.000000000Z"),
            elapsed: Duration::from_secs(2),
            exit_code: 143,
            pipefail: true,
            termination_signal: Some(libc::SIGTERM),
            supervisor_failure: None,
            stages: &stages,
            relays: &relays,
        }))
        .map_err(io::Error::other)?;
        let expected: serde_json::Value =
            serde_json::from_str(include_str!("../tests/golden/report-v2.json"))
                .map_err(io::Error::other)?;

        assert_eq!(actual, expected);
        Ok(())
    }

    #[test]
    fn prepare_report_rejects_existing_directory() -> io::Result<()> {
        let directory =
            std::env::temp_dir().join(format!("pipeglass-report-dir-test-{}", std::process::id()));
        fs::create_dir_all(&directory)?;

        let result = prepare_report(&directory);
        let _ = fs::remove_dir(&directory);
        let error = result.err().expect("directory destination should fail");
        assert_eq!(error.raw_os_error(), Some(libc::EISDIR));
        Ok(())
    }
}

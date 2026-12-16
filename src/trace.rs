//! Periodic NDJSON flow trace writer (`--trace <PATH>`).

use std::{
    fs::{self, OpenOptions},
    io::{self, BufWriter, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    time::Duration,
};

use serde::Serialize;

use crate::{
    relay::RelayStats,
    report::{completion_name, edge_kind_name},
};

/// Live stage summary passed to one trace snapshot.
#[derive(Serialize)]
pub struct TraceStage<'a> {
    pub index: usize,
    pub display_name: &'a str,
    pub cpu_time_ns: Option<u64>,
    pub live_cpu_percent: Option<f64>,
    pub process_state: Option<&'static str>,
    pub running: bool,
}

#[derive(Serialize)]
struct TraceSnapshot<'a> {
    schema_version: u32,
    elapsed_ns: u128,
    stages: &'a [TraceStage<'a>],
    edges: Vec<TraceEdgeEntry>,
}

#[derive(Serialize)]
struct TraceEdgeEntry {
    kind: &'static str,
    from: Option<usize>,
    to: Option<usize>,
    bytes: u64,
    live_bytes_per_second: Option<f64>,
    pressure_ratio: f64,
    starvation_ratio: f64,
    occupancy_ratio: Option<f64>,
    state: &'static str,
}

/// NDJSON trace destination opened with `0600` permissions before spawning stages.
pub struct PreparedTrace {
    destination: PathBuf,
    writer: BufWriter<fs::File>,
    sync_on_finish: bool,
}

impl PreparedTrace {
    /// Open and truncate the trace destination prior to process spawning.
    pub fn prepare(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(path)?;
        // mode() only applies at creation.
        // Restrict an existing file through the same descriptor before discarding its contents or writing a trace.
        let metadata = file.metadata()?;
        let is_file = metadata.is_file();
        if is_file {
            if metadata.permissions().mode() & 0o077 != 0 {
                file.set_permissions(fs::Permissions::from_mode(0o600))?;
            }
            file.set_len(0)?;
        }
        Ok(Self {
            destination: path.to_path_buf(),
            writer: BufWriter::new(file),
            sync_on_finish: is_file,
        })
    }

    /// Destination path for error reporting.
    pub fn destination(&self) -> &Path {
        &self.destination
    }

    /// Write one compact NDJSON flow snapshot line.
    pub fn write_snapshot(
        &mut self,
        elapsed: Duration,
        stages: &[TraceStage<'_>],
        relays: &[RelayStats],
    ) -> io::Result<()> {
        let snapshot = TraceSnapshot {
            schema_version: 1,
            elapsed_ns: elapsed.as_nanos(),
            stages,
            edges: relays
                .iter()
                .map(|relay| TraceEdgeEntry {
                    kind: edge_kind_name(relay.kind),
                    from: relay.from,
                    to: relay.to,
                    bytes: relay.bytes,
                    live_bytes_per_second: relay.live_bytes_per_second,
                    pressure_ratio: relay.live_pressure_ratio,
                    starvation_ratio: relay.live_starvation_ratio,
                    occupancy_ratio: relay.occupancy_ratio,
                    state: relay.completion.map_or("open", completion_name),
                })
                .collect(),
        };
        serde_json::to_writer(&mut self.writer, &snapshot).map_err(io::Error::other)?;
        self.writer.write_all(b"\n")
    }

    /// Flush buffered trace lines and sync regular files to storage.
    pub fn finish(mut self) -> io::Result<()> {
        self.writer.flush()?;
        let file = self
            .writer
            .into_inner()
            .map_err(std::io::IntoInnerError::into_error)?;
        if self.sync_on_finish {
            file.sync_all()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use crate::relay::{EdgeCompletion, EdgeKind};

    use super::*;

    #[test]
    fn prepared_trace_writes_valid_ndjson_with_owner_only_permissions() -> io::Result<()> {
        let path = std::env::temp_dir().join(format!(
            "pipeglass-trace-test-{}.ndjson",
            std::process::id()
        ));
        let _ = fs::remove_file(&path);

        let mut trace = PreparedTrace::prepare(&path)?;
        assert_eq!(fs::metadata(&path)?.permissions().mode() & 0o077, 0);

        let stages = vec![
            TraceStage {
                index: 0,
                display_name: "cat",
                cpu_time_ns: Some(1_000_000),
                live_cpu_percent: Some(12.5),
                process_state: Some("running"),
                running: true,
            },
            TraceStage {
                index: 1,
                display_name: "wc",
                cpu_time_ns: Some(500_000),
                live_cpu_percent: Some(5.0),
                process_state: Some("sleeping"),
                running: false,
            },
        ];
        let relays = vec![RelayStats {
            kind: EdgeKind::Internal,
            from: Some(0),
            to: Some(1),
            bytes: 4096,
            active_duration: Duration::from_secs(1),
            live_bytes_per_second: Some(4096.0),
            peak_window_bytes_per_second: Some(4096.0),
            pressure_ratio: 0.0,
            live_pressure_ratio: 0.0,
            pressure_duration: Duration::ZERO,
            starvation_ratio: 0.0,
            live_starvation_ratio: 0.0,
            starvation_duration: Duration::ZERO,
            occupancy_ratio: Some(0.0),
            capacity_bytes: 65_536,
            ingress_capacity_bytes: 32_768,
            egress_capacity_bytes: 32_768,
            target_capacity_bytes: 65_536,
            automatic_capacity: true,
            completion: Some(EdgeCompletion::ProducerEof),
        }];

        trace.write_snapshot(Duration::from_secs(1), &stages, &relays)?;
        trace.write_snapshot(Duration::from_secs(2), &stages, &relays)?;
        trace.finish()?;

        let content = fs::read_to_string(&path)?;
        let _ = fs::remove_file(&path);
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines.len(), 2);

        let first: serde_json::Value = serde_json::from_str(lines[0]).map_err(io::Error::other)?;
        let second: serde_json::Value = serde_json::from_str(lines[1]).map_err(io::Error::other)?;
        assert_eq!(first["schema_version"], 1);
        assert_eq!(first["elapsed_ns"], 1_000_000_000u64);
        assert_eq!(second["elapsed_ns"], 2_000_000_000u64);
        assert_eq!(first["edges"][0]["kind"], "internal");
        assert_eq!(first["edges"][0]["state"], "producer_eof");
        Ok(())
    }

    #[test]
    fn prepared_trace_allows_non_regular_destination() -> io::Result<()> {
        let mut trace = PreparedTrace::prepare(Path::new("/dev/null"))?;
        trace.write_snapshot(Duration::from_millis(10), &[], &[])?;
        trace.finish()?;
        Ok(())
    }
}

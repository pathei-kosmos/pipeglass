//! Per-edge splice workers and the control reactor.
//!
//! Each logical edge owns Pipeglass's ingress read end and egress write end.
//! The producer and consumer keep blocking endpoints in their child processes.
//! Only supervisor-owned pipe descriptors are made non-blocking.
//! The reactor observes workers through snapshots and completion events.

mod control;
mod metrics;
mod worker;

use std::{
    os::fd::OwnedFd,
    time::{Duration, Instant},
};

pub use control::{
    ControlReactor, ReactorControl, StageExitSource, StageObservation, StageStderr, StderrTail,
};
use metrics::{EdgeMetrics, RollingStateWindow};
pub use worker::RelayWorker;

/// Classification of a logical relay edge.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum EdgeKind {
    Internal,
    Input,
    Output,
}

/// Terminal reason retained after a relay edge closes.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum EdgeCompletion {
    ProducerEof,
    ConsumerClosed,
    /// The supervisor stopped the relay before normal completion.
    Cancelled,
    Failed,
}

/// Edge instrumentation needed by the selected output mode.
///
/// `splice` results keep byte totals exact in every mode.
/// Summary mode adds rates and whole-run pressure.
/// Detailed animation and reports also sample occupancy and starvation.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum MetricDemand {
    Disabled,
    Summary,
    Detailed,
}

/// Result of one completed or live-sampled relay edge.
#[derive(Copy, Clone, Debug)]
pub struct RelayStats {
    pub kind: EdgeKind,
    pub from: Option<usize>,
    pub to: Option<usize>,
    pub bytes: u64,
    pub active_duration: Duration,
    pub live_bytes_per_second: Option<f64>,
    pub peak_window_bytes_per_second: Option<f64>,
    pub pressure_ratio: f64,
    pub live_pressure_ratio: f64,
    pub pressure_duration: Duration,
    pub starvation_ratio: f64,
    pub live_starvation_ratio: f64,
    pub starvation_duration: Duration,
    pub occupancy_ratio: Option<f64>,
    pub capacity_bytes: usize,
    pub ingress_capacity_bytes: usize,
    pub egress_capacity_bytes: usize,
    pub target_capacity_bytes: usize,
    pub automatic_capacity: bool,
    pub completion: Option<EdgeCompletion>,
}

/// Pipeglass-owned half of a logical edge.
pub struct RelayEdge {
    kind: EdgeKind,
    from: Option<usize>,
    to: Option<usize>,
    from_name: String,
    to_name: String,
    ingress_read: Option<OwnedFd>,
    egress_write: Option<OwnedFd>,
    bytes: u64,
    ingress_capacity_bytes: usize,
    egress_capacity_bytes: usize,
    capacity_bytes: usize,
    target_capacity_bytes: usize,
    automatic_capacity: bool,
    completion: Option<EdgeCompletion>,
    readiness: EdgeReadiness,
    buffered_bytes: Option<usize>,
    metrics: Option<EdgeMetrics>,
}

/// Readiness source currently allowed to schedule an open edge.
///
/// Level-triggered ingress interest is removed while downstream is blocked.
///
/// A registered non-empty or closed ingress descriptor would make `ppoll` wake continuously even though only consumer progress can free the egress pipe.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum EdgeReadiness {
    WaitingInput,
    WaitingOutput,
}

/// Immutable ownership and capacity inputs for one logical relay edge.
///
/// One named value makes it harder to transpose adjacent stage names or the distinct capacity measurements at call sites.
pub struct RelayEdgeConfig {
    pub kind: EdgeKind,
    pub from: Option<usize>,
    pub to: Option<usize>,
    pub from_name: String,
    pub to_name: String,
    pub ingress_read: OwnedFd,
    pub egress_write: OwnedFd,
    pub ingress_capacity_bytes: usize,
    pub egress_capacity_bytes: usize,
    pub target_capacity_bytes: usize,
    pub automatic_capacity: bool,
    /// Instrumentation selected once for the full execution.
    pub metric_demand: MetricDemand,
    /// Time when the producer first became eligible to emit into this edge.
    pub started_at: Instant,
}

impl RelayEdge {
    /// Build an open edge from descriptors left after spawning consumes child-only endpoints.
    pub fn new(config: RelayEdgeConfig) -> Self {
        Self {
            kind: config.kind,
            from: config.from,
            to: config.to,
            from_name: config.from_name,
            to_name: config.to_name,
            ingress_read: Some(config.ingress_read),
            egress_write: Some(config.egress_write),
            bytes: 0,
            ingress_capacity_bytes: config.ingress_capacity_bytes,
            egress_capacity_bytes: config.egress_capacity_bytes,
            capacity_bytes: config
                .ingress_capacity_bytes
                .saturating_add(config.egress_capacity_bytes),
            target_capacity_bytes: config.target_capacity_bytes,
            automatic_capacity: config.automatic_capacity,
            completion: None,
            readiness: EdgeReadiness::WaitingInput,
            buffered_bytes: None,
            metrics: (config.metric_demand != MetricDemand::Disabled).then(|| {
                EdgeMetrics::new(
                    config.started_at,
                    config.metric_demand == MetricDemand::Detailed,
                )
            }),
        }
    }

    pub(super) fn stats_at(&self, now: Instant) -> RelayStats {
        let active_duration = self
            .metrics
            .as_ref()
            .map_or(Duration::ZERO, |metrics| metrics.active_duration_at(now));
        let (live_pressure_ratio, live_starvation_ratio) = self
            .metrics
            .as_ref()
            .filter(|_| !self.complete())
            .and_then(|metrics| metrics.live_window.as_ref())
            .map_or((0.0, 0.0), RollingStateWindow::ratios);
        let buffered_bytes = (!self.complete()).then_some(self.buffered_bytes).flatten();
        RelayStats {
            kind: self.kind,
            from: self.from,
            to: self.to,
            bytes: self.bytes,
            active_duration,
            live_bytes_per_second: self
                .metrics
                .as_ref()
                .filter(|metrics| !self.complete() && metrics.rate_initialized)
                .map(|metrics| metrics.live_bytes_per_second),
            peak_window_bytes_per_second: self
                .metrics
                .as_ref()
                .and_then(|metrics| metrics.peak_window_bytes_per_second),
            pressure_ratio: self
                .metrics
                .as_ref()
                .map_or(0.0, |metrics| metrics.ratio_at(&metrics.pressure, now)),
            live_pressure_ratio,
            pressure_duration: self
                .metrics
                .as_ref()
                .map_or(Duration::ZERO, |metrics| metrics.pressure_duration_at(now)),
            starvation_ratio: self
                .metrics
                .as_ref()
                .map_or(0.0, |metrics| metrics.ratio_at(&metrics.starvation, now)),
            live_starvation_ratio,
            starvation_duration: self.metrics.as_ref().map_or(Duration::ZERO, |metrics| {
                metrics.starvation_duration_at(now)
            }),
            occupancy_ratio: buffered_bytes.map(|bytes| {
                if self.capacity_bytes == 0 {
                    0.0
                } else {
                    (bytes as f64 / self.capacity_bytes as f64).clamp(0.0, 1.0)
                }
            }),
            capacity_bytes: self.capacity_bytes,
            ingress_capacity_bytes: self.ingress_capacity_bytes,
            egress_capacity_bytes: self.egress_capacity_bytes,
            target_capacity_bytes: self.target_capacity_bytes,
            automatic_capacity: self.automatic_capacity,
            completion: self.completion,
        }
    }

    pub(super) fn complete(&self) -> bool {
        self.completion.is_some()
    }
}

//! Per-edge blocking relay worker threads.

use std::{
    io,
    os::fd::{AsFd, OwnedFd},
    sync::{Arc, Mutex},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use crate::{Error, Result, platform::linux};

use super::{EdgeCompletion, EdgeKind, EdgeReadiness, MetricDemand, RelayEdge, RelayStats};

const SPLICE_CHUNK: usize = 1024 * 1024;
const COPY_FALLBACK_CHUNK: usize = 64 * 1024;
const MAX_SPLICES_PER_DISPATCH: usize = 32;
const MAX_BYTES_PER_DISPATCH: usize = 8 * 1024 * 1024;
const REACTOR_TICK: Duration = Duration::from_millis(100);
const SUMMARY_METRIC_TICK: Duration = Duration::from_secs(1);

/// One independently scheduled data-plane worker.
///
/// Pipelines normally contain only a handful of edges.
/// Independent workers keep a slow terminal or a busy edge from stalling other relays.
pub struct RelayWorker {
    snapshot: Arc<Mutex<RelayStats>>,
    cancel: Arc<OwnedFd>,
    join: Option<JoinHandle<Result<RelayStats>>>,
}

/// Final edge state paired with an optional worker failure.
pub struct RelayWorkerOutcome {
    pub stats: RelayStats,
    pub error: Option<Error>,
}

impl RelayWorker {
    /// Start a worker after all stages have been spawned.
    ///
    /// Thread creation happens only after `Command::spawn` has finished using its post-fork hooks, so Pipeglass never forks a multithreaded Rust process.
    pub fn start(
        edge: RelayEdge,
        metric_demand: MetricDemand,
        worker_notify: Arc<OwnedFd>,
    ) -> Result<Self> {
        let ingress = edge
            .ingress_read
            .as_ref()
            .ok_or_else(|| Error::Invariant("relay edge missing ingress".to_string()))?;
        let ingress_is_pipe = linux::is_pipe_fd(ingress.as_fd()).unwrap_or(false);
        if edge.kind != EdgeKind::Input && ingress_is_pipe {
            linux::set_nonblocking(ingress.as_fd(), true).map_err(|source| Error::Reactor {
                context: "failed to set ingress pipe non-blocking",
                source,
            })?;
        }

        let egress = edge
            .egress_write
            .as_ref()
            .ok_or_else(|| Error::Invariant("relay edge missing egress".to_string()))?;
        let egress_is_pipe = linux::is_pipe_fd(egress.as_fd()).unwrap_or(false);
        if edge.kind != EdgeKind::Output && egress_is_pipe {
            linux::set_nonblocking(egress.as_fd(), true).map_err(|source| Error::Reactor {
                context: "failed to set egress pipe non-blocking",
                source,
            })?;
        }

        let snapshot = Arc::new(Mutex::new(edge.stats_at(Instant::now())));
        let cancel = Arc::new(linux::eventfd_cancel().map_err(|source| Error::Reactor {
            context: "failed to create relay cancellation descriptor",
            source,
        })?);
        let worker_snapshot = Arc::clone(&snapshot);
        let worker_cancel = Arc::clone(&cancel);
        let join = thread::Builder::new()
            .name("pipeglass-relay".to_string())
            .spawn(move || {
                EdgeWorkerRuntime::new(
                    edge,
                    metric_demand,
                    ingress_is_pipe,
                    egress_is_pipe,
                    worker_snapshot,
                    worker_cancel,
                    worker_notify,
                )
                .run()
            })
            .map_err(|source| Error::Reactor {
                context: "failed to spawn relay worker",
                source,
            })?;

        Ok(Self {
            snapshot,
            cancel,
            join: Some(join),
        })
    }

    /// Read the latest coherent metrics without touching worker-owned descriptors.
    pub fn snapshot(&self) -> RelayStats {
        *self
            .snapshot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Request cancellation and wake the worker's blocking `ppoll` immediately.
    pub fn cancel(&self) {
        let _ = linux::notify_eventfd(self.cancel.as_fd());
    }

    /// Join the worker and return its authoritative final counters.
    pub fn join(mut self) -> RelayWorkerOutcome {
        let fallback = self.snapshot();
        let Some(join) = self.join.take() else {
            // This branch is unreachable through the consuming public API, but a structured invariant error is safer than a teardown panic.
            return RelayWorkerOutcome {
                stats: fallback,
                error: Some(Error::Invariant("relay worker joined twice".to_string())),
            };
        };
        match join.join() {
            Ok(Ok(stats)) => RelayWorkerOutcome { stats, error: None },
            Ok(Err(error)) => RelayWorkerOutcome {
                // The worker publishes its final coherent snapshot before returning an error, preserving partial JSON counters.
                stats: self.snapshot(),
                error: Some(error),
            },
            Err(_) => RelayWorkerOutcome {
                stats: fallback,
                error: Some(Error::Invariant("relay worker panicked".to_string())),
            },
        }
    }
}

impl Drop for RelayWorker {
    fn drop(&mut self) {
        let _ = linux::notify_eventfd(self.cancel.as_fd());
        if let Some(join) = self.join.take() {
            // The eventfd wakes `ppoll` immediately, so rollback cannot strand a detached thread after a later worker fails to start.
            let _ = join.join();
        }
    }
}

/// Worker-local state.
/// No control-plane descriptor or callback enters this loop.
struct EdgeWorkerRuntime {
    edge: RelayEdge,
    metric_demand: MetricDemand,
    metric_interval: Option<Duration>,
    next_metric_at: Option<Instant>,
    ingress_is_pipe: bool,
    egress_is_pipe: bool,
    copy_fallback: bool,
    copy_buffer: Vec<u8>,
    copy_offset: usize,
    copy_len: usize,
    copy_ingress_eof: bool,
    snapshot: Arc<Mutex<RelayStats>>,
    cancel: Arc<OwnedFd>,
    worker_notify: Arc<OwnedFd>,
}

impl EdgeWorkerRuntime {
    fn new(
        edge: RelayEdge,
        metric_demand: MetricDemand,
        ingress_is_pipe: bool,
        egress_is_pipe: bool,
        snapshot: Arc<Mutex<RelayStats>>,
        cancel: Arc<OwnedFd>,
        worker_notify: Arc<OwnedFd>,
    ) -> Self {
        let metric_interval = match metric_demand {
            MetricDemand::Disabled => None,
            MetricDemand::Summary => Some(SUMMARY_METRIC_TICK),
            MetricDemand::Detailed => Some(REACTOR_TICK),
        };
        Self {
            edge,
            metric_demand,
            metric_interval,
            next_metric_at: metric_interval.map(|interval| Instant::now() + interval),
            ingress_is_pipe,
            egress_is_pipe,
            copy_fallback: false,
            copy_buffer: Vec::new(),
            copy_offset: 0,
            copy_len: 0,
            copy_ingress_eof: false,
            snapshot,
            cancel,
            worker_notify,
        }
    }

    fn run(mut self) -> Result<RelayStats> {
        // An idle producer can leave the very first ppoll asleep for a full tick.
        if self.metric_demand == MetricDemand::Detailed {
            self.observe_buffers(Instant::now(), self.ingress_unread());
        }
        while !self.edge.complete() {
            let ingress = self
                .edge
                .ingress_read
                .as_ref()
                .ok_or_else(|| Error::Invariant("relay edge missing ingress".to_string()))?;
            let egress = self
                .edge
                .egress_write
                .as_ref()
                .ok_or_else(|| Error::Invariant("relay edge missing egress".to_string()))?;
            // Disabled metrics have no deadline and therefore need no clock read before ppoll.
            // Enabled metrics require a fresh post-wait timestamp.
            // Reusing this pre-wait value would delay sampling after a long block.
            let timeout = self
                .next_metric_at
                .map(|deadline| deadline.saturating_duration_since(Instant::now()));
            let wait_ingress = self.edge.readiness == EdgeReadiness::WaitingInput;
            let wait_egress = self.edge.readiness == EdgeReadiness::WaitingOutput;
            let poll_ingress = if wait_ingress {
                Some(ingress.as_fd())
            } else {
                None
            };
            let poll_egress = if wait_egress || self.egress_is_pipe {
                Some(egress.as_fd())
            } else {
                None
            };
            let events = linux::ppoll_optional_relay(
                poll_ingress,
                wait_ingress,
                poll_egress,
                wait_egress,
                self.cancel.as_fd(),
                timeout,
            )
            .map_err(|source| Error::Reactor {
                context: "relay worker ppoll failed",
                source,
            })?;

            if events.cancelled {
                self.finish(EdgeCompletion::Cancelled);
            } else if events.egress_closed {
                // Closing ingress immediately removes the producer-facing reader, restoring ordinary SIGPIPE/EPIPE behavior.
                self.finish(EdgeCompletion::ConsumerClosed);
            } else if (wait_ingress && events.ingress_ready) || (wait_egress && events.egress_ready)
            {
                if let Err(error) = self.drive() {
                    self.fail();
                    return Err(error);
                }
            }

            // Quiet pipelines have no sampling deadline.
            // Avoid even the monotonic-clock read on their hot path while retaining a fresh post-ppoll timestamp whenever metrics are enabled.
            if !self.edge.complete() && self.next_metric_at.is_some() {
                self.sample_if_due(Instant::now());
            }
        }

        Ok(self.edge.stats_at(Instant::now()))
    }

    fn drive(&mut self) -> Result<()> {
        if self.copy_fallback {
            return self.drive_copy_fallback();
        }

        let mut calls = 0usize;
        let mut bytes = 0usize;
        while calls < MAX_SPLICES_PER_DISPATCH && bytes < MAX_BYTES_PER_DISPATCH {
            let result =
                {
                    let ingress = self.edge.ingress_read.as_ref().ok_or_else(|| {
                        Error::Invariant("relay edge missing ingress".to_string())
                    })?;
                    let egress =
                        self.edge.egress_write.as_ref().ok_or_else(|| {
                            Error::Invariant("relay edge missing egress".to_string())
                        })?;
                    linux::splice_pipe_to_pipe(
                        ingress.as_fd(),
                        egress.as_fd(),
                        SPLICE_CHUNK.min(MAX_BYTES_PER_DISPATCH - bytes),
                    )
                };
            calls += 1;

            match result {
                Ok(0) => {
                    self.finish(EdgeCompletion::ProducerEof);
                    break;
                }
                Ok(moved) => {
                    self.edge.bytes = self.edge.bytes.saturating_add(moved as u64);
                    bytes = bytes.saturating_add(moved);
                    self.stop_active_states();
                }
                Err(error)
                    if error.raw_os_error() == Some(libc::EINVAL)
                        && self.edge.kind != EdgeKind::Internal =>
                {
                    self.copy_fallback = true;
                    if self.copy_buffer.is_empty() {
                        self.copy_buffer = vec![0u8; COPY_FALLBACK_CHUNK];
                    }
                    return self.drive_copy_fallback();
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    self.handle_splice_would_block()?;
                    break;
                }
                Err(error) if error.kind() == io::ErrorKind::BrokenPipe => {
                    self.finish(EdgeCompletion::ConsumerClosed);
                    break;
                }
                Err(source) => {
                    return Err(self.relay_error(source));
                }
            }
        }
        Ok(())
    }

    fn handle_splice_would_block(&mut self) -> Result<()> {
        if !self.ingress_is_pipe {
            // Non-pipe ingress such as a Unix or TCP socket can return EAGAIN while egress is still writable.
            // Probe egress readiness directly instead of assuming output pressure.
            let egress = self
                .edge
                .egress_write
                .as_ref()
                .ok_or_else(|| Error::Invariant("relay edge missing egress".to_string()))?;
            let events = linux::ppoll_optional_relay(
                None,
                false,
                Some(egress.as_fd()),
                true,
                self.cancel.as_fd(),
                Some(Duration::ZERO),
            )
            .map_err(|source| Error::Reactor {
                context: "failed to inspect blocked egress pipe",
                source,
            })?;
            if events.cancelled {
                self.finish(EdgeCompletion::Cancelled);
                return Ok(());
            }
            if events.egress_closed {
                self.finish(EdgeCompletion::ConsumerClosed);
                return Ok(());
            }
            if !events.egress_ready {
                self.edge.readiness = EdgeReadiness::WaitingOutput;
                if let Some(metrics) = self.edge.metrics.as_mut() {
                    metrics.start_pressure(Instant::now());
                }
            } else {
                self.edge.readiness = EdgeReadiness::WaitingInput;
                if let Some(metrics) = self.edge.metrics.as_mut() {
                    metrics.stop_pressure(Instant::now());
                }
            }
            return Ok(());
        }

        let ingress = self
            .edge
            .ingress_read
            .as_ref()
            .ok_or_else(|| Error::Invariant("relay edge missing ingress".to_string()))?;
        let ingress_unread =
            linux::pipe_unread_bytes(ingress.as_fd()).map_err(|source| Error::Reactor {
                context: "failed to inspect blocked ingress pipe",
                source,
            })?;
        if ingress_unread > 0 {
            self.edge.readiness = EdgeReadiness::WaitingOutput;
            if let Some(metrics) = self.edge.metrics.as_mut() {
                metrics.start_pressure(Instant::now());
            }
        } else {
            self.edge.readiness = EdgeReadiness::WaitingInput;
            if self.metric_demand != MetricDemand::Disabled {
                let now = Instant::now();
                if let Some(metrics) = self.edge.metrics.as_mut() {
                    metrics.stop_pressure(now);
                }
                if self.metric_demand == MetricDemand::Detailed {
                    self.observe_buffers(now, Some(0));
                }
            }
        }
        Ok(())
    }

    fn drive_copy_fallback(&mut self) -> Result<()> {
        let mut calls = 0usize;
        let mut bytes = 0usize;

        while calls < MAX_SPLICES_PER_DISPATCH && bytes < MAX_BYTES_PER_DISPATCH {
            if linux::drain_eventfd(self.cancel.as_fd()).unwrap_or(false) {
                self.finish(EdgeCompletion::Cancelled);
                return Ok(());
            }

            if self.copy_offset < self.copy_len {
                if !self.egress_is_pipe {
                    let egress =
                        self.edge.egress_write.as_ref().ok_or_else(|| {
                            Error::Invariant("relay edge missing egress".to_string())
                        })?;
                    let events = linux::ppoll_optional_relay(
                        None,
                        false,
                        Some(egress.as_fd()),
                        true,
                        self.cancel.as_fd(),
                        Some(Duration::ZERO),
                    )
                    .map_err(|source| Error::Reactor {
                        context: "relay worker fallback egress ppoll failed",
                        source,
                    })?;
                    if events.cancelled {
                        self.finish(EdgeCompletion::Cancelled);
                        return Ok(());
                    }
                    if events.egress_closed {
                        self.finish(EdgeCompletion::ConsumerClosed);
                        return Ok(());
                    }
                    if !events.egress_ready {
                        self.edge.readiness = EdgeReadiness::WaitingOutput;
                        if let Some(metrics) = self.edge.metrics.as_mut() {
                            metrics.start_pressure(Instant::now());
                        }
                        return Ok(());
                    }
                }

                let write_result = {
                    let egress =
                        self.edge.egress_write.as_ref().ok_or_else(|| {
                            Error::Invariant("relay edge missing egress".to_string())
                        })?;
                    linux::write_nonblocking(
                        egress.as_fd(),
                        &self.copy_buffer[self.copy_offset..self.copy_len],
                    )
                };
                calls += 1;

                match write_result {
                    Ok(0) => {
                        self.edge.readiness = EdgeReadiness::WaitingOutput;
                        if let Some(metrics) = self.edge.metrics.as_mut() {
                            metrics.start_pressure(Instant::now());
                        }
                        return Ok(());
                    }
                    Ok(written) => {
                        self.copy_offset += written;
                        self.edge.bytes = self.edge.bytes.saturating_add(written as u64);
                        bytes = bytes.saturating_add(written);
                        self.stop_active_states();
                        if self.copy_offset == self.copy_len {
                            self.copy_offset = 0;
                            self.copy_len = 0;
                            if self.copy_ingress_eof {
                                self.finish(EdgeCompletion::ProducerEof);
                                return Ok(());
                            }
                        }
                    }
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        self.edge.readiness = EdgeReadiness::WaitingOutput;
                        if let Some(metrics) = self.edge.metrics.as_mut() {
                            metrics.start_pressure(Instant::now());
                        }
                        return Ok(());
                    }
                    Err(error) if error.kind() == io::ErrorKind::BrokenPipe => {
                        self.finish(EdgeCompletion::ConsumerClosed);
                        return Ok(());
                    }
                    Err(source) => {
                        return Err(self.relay_error(source));
                    }
                }
                continue;
            }

            if self.copy_ingress_eof {
                self.finish(EdgeCompletion::ProducerEof);
                return Ok(());
            }

            if !self.ingress_is_pipe {
                let ingress =
                    self.edge.ingress_read.as_ref().ok_or_else(|| {
                        Error::Invariant("relay edge missing ingress".to_string())
                    })?;
                let events = linux::ppoll_optional_relay(
                    Some(ingress.as_fd()),
                    true,
                    None,
                    false,
                    self.cancel.as_fd(),
                    Some(Duration::ZERO),
                )
                .map_err(|source| Error::Reactor {
                    context: "relay worker fallback ingress ppoll failed",
                    source,
                })?;
                if events.cancelled {
                    self.finish(EdgeCompletion::Cancelled);
                    return Ok(());
                }
                if !events.ingress_ready {
                    self.edge.readiness = EdgeReadiness::WaitingInput;
                    if let Some(metrics) = self.edge.metrics.as_mut() {
                        metrics.stop_pressure(Instant::now());
                    }
                    return Ok(());
                }
            }

            let read_result = {
                let ingress =
                    self.edge.ingress_read.as_ref().ok_or_else(|| {
                        Error::Invariant("relay edge missing ingress".to_string())
                    })?;
                linux::read_nonblocking(ingress.as_fd(), &mut self.copy_buffer)
            };
            calls += 1;

            match read_result {
                Ok(0) => {
                    self.copy_ingress_eof = true;
                    self.finish(EdgeCompletion::ProducerEof);
                    return Ok(());
                }
                Ok(read_bytes) => {
                    self.copy_len = read_bytes;
                    self.copy_offset = 0;
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    self.edge.readiness = EdgeReadiness::WaitingInput;
                    if let Some(metrics) = self.edge.metrics.as_mut() {
                        metrics.stop_pressure(Instant::now());
                    }
                    return Ok(());
                }
                Err(source) => {
                    return Err(self.relay_error(source));
                }
            }
        }

        self.edge.readiness = if self.copy_offset < self.copy_len {
            EdgeReadiness::WaitingOutput
        } else {
            EdgeReadiness::WaitingInput
        };
        Ok(())
    }

    fn stop_active_states(&mut self) {
        let should_stop = self
            .edge
            .metrics
            .as_ref()
            .is_some_and(|metrics| metrics.pressure.active() || metrics.starvation.active());
        if should_stop {
            let now = Instant::now();
            if let Some(metrics) = self.edge.metrics.as_mut() {
                metrics.stop_pressure(now);
                metrics.stop_starvation(now);
            }
        }
    }

    fn relay_error(&self, source: io::Error) -> Error {
        Error::Relay {
            from: format_endpoint(self.edge.from, &self.edge.from_name),
            to: format_endpoint(self.edge.to, &self.edge.to_name),
            source,
        }
    }

    fn ingress_unread(&self) -> Option<usize> {
        self.edge
            .ingress_read
            .as_ref()
            .filter(|_| self.ingress_is_pipe)
            .and_then(|fd| linux::pipe_unread_bytes(fd.as_fd()).ok())
    }

    // Reuse the ingress count from EAGAIN.
    // Egress can drain without waking us, so the periodic sample checks the same condition while waiting for input.
    fn observe_buffers(&mut self, now: Instant, ingress: Option<usize>) {
        let egress = self
            .edge
            .egress_write
            .as_ref()
            .filter(|_| self.egress_is_pipe)
            .and_then(|fd| linux::pipe_unread_bytes(fd.as_fd()).ok());
        self.edge.buffered_bytes = ingress
            .zip(egress)
            .map(|(input, output)| input.saturating_add(output));
        if let Some(metrics) = self.edge.metrics.as_mut() {
            if self.edge.readiness == EdgeReadiness::WaitingInput
                && self.edge.buffered_bytes == Some(0)
            {
                metrics.start_starvation(now);
            } else {
                metrics.stop_starvation(now);
            }
        }
    }

    fn sample_if_due(&mut self, now: Instant) {
        let Some(mut deadline) = self.next_metric_at else {
            return;
        };
        if now < deadline {
            return;
        }
        if self.metric_demand == MetricDemand::Detailed {
            self.observe_buffers(now, self.ingress_unread());
        }
        if let Some(metrics) = self.edge.metrics.as_mut() {
            metrics.sample(self.edge.bytes, now);
        }
        let interval = self.metric_interval.unwrap_or(SUMMARY_METRIC_TICK);
        while deadline <= now {
            deadline += interval;
        }
        self.next_metric_at = Some(deadline);
        self.publish();
    }

    fn finish(&mut self, reason: EdgeCompletion) {
        if self.edge.complete() {
            return;
        }
        let now = Instant::now();
        if let Some(metrics) = self.edge.metrics.as_mut() {
            metrics.finalize(self.edge.bytes, now);
        }
        self.edge.buffered_bytes = None;
        self.edge.completion = Some(reason);
        self.publish();
        // Closing ingress first preserves early-consumer SIGPIPE semantics before releasing the consumer-facing writer for EOF.
        drop(self.edge.ingress_read.take());
        drop(self.edge.egress_write.take());
        let _ = linux::notify_eventfd(self.worker_notify.as_fd());
    }

    fn fail(&mut self) {
        let now = Instant::now();
        if let Some(metrics) = self.edge.metrics.as_mut() {
            metrics.finalize(self.edge.bytes, now);
        }
        self.edge.buffered_bytes = None;
        self.edge.completion = Some(EdgeCompletion::Failed);
        self.publish();
        drop(self.edge.ingress_read.take());
        drop(self.edge.egress_write.take());
        let _ = linux::notify_eventfd(self.worker_notify.as_fd());
    }

    fn publish(&self) {
        // Observers hold this lock only long enough to copy one fixed-size value.
        // Terminal I/O and rendering happen after the guard is released.
        *self
            .snapshot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            self.edge.stats_at(Instant::now());
    }
}

fn format_endpoint(index: Option<usize>, name: &str) -> String {
    match index {
        Some(stage) => format!("stage {} (`{name}`)", stage.saturating_add(1)),
        None => name.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs::File,
        io::{Read, Write},
        thread,
    };

    use super::*;
    use crate::relay::RelayEdgeConfig;

    #[test]
    fn worker_failure_returns_a_coherent_failed_edge() -> io::Result<()> {
        // `eventfd` works with ppoll but not as a splice destination, exercising the unexpected data-plane error path without corrupting a pipe or using fault hooks.
        let invalid_egress = linux::eventfd_counter_for_test()?;
        let (ingress_read, ingress_write) = linux::pipe_cloexec()?;
        let mut producer = File::from(ingress_write);
        producer.write_all(b"data")?;
        drop(producer);

        let edge = RelayEdge::new(RelayEdgeConfig {
            kind: EdgeKind::Internal,
            from: Some(0),
            to: Some(1),
            from_name: "producer".to_string(),
            to_name: "consumer".to_string(),
            ingress_read,
            egress_write: invalid_egress,
            ingress_capacity_bytes: 4096,
            egress_capacity_bytes: 8,
            target_capacity_bytes: 4104,
            automatic_capacity: true,
            metric_demand: MetricDemand::Detailed,
            started_at: Instant::now(),
        });
        let notify = Arc::new(linux::eventfd_cancel()?);
        let outcome = RelayWorker::start(edge, MetricDemand::Detailed, Arc::clone(&notify))
            .map_err(|error| io::Error::other(error.to_string()))?
            .join();

        assert!(matches!(outcome.error, Some(Error::Relay { .. })));
        assert_eq!(outcome.stats.completion, Some(EdgeCompletion::Failed));
        assert_eq!(outcome.stats.bytes, 0);
        assert!(linux::drain_eventfd(notify.as_fd())?);
        Ok(())
    }

    #[test]
    fn non_empty_egress_suppresses_starvation() -> io::Result<()> {
        let (ingress_read, ingress_write) = linux::pipe_cloexec()?;
        let (egress_read, egress_write) = linux::pipe_cloexec()?;
        let mut producer = File::from(ingress_write);
        let mut consumer = File::from(egress_read);

        producer.write_all(&vec![b'x'; 4096])?;

        let edge = RelayEdge::new(RelayEdgeConfig {
            kind: EdgeKind::Internal,
            from: Some(0),
            to: Some(1),
            from_name: "producer".to_string(),
            to_name: "consumer".to_string(),
            ingress_read,
            egress_write,
            ingress_capacity_bytes: 65_536,
            egress_capacity_bytes: 65_536,
            target_capacity_bytes: 65_536,
            automatic_capacity: true,
            metric_demand: MetricDemand::Detailed,
            started_at: Instant::now(),
        });
        let notify = Arc::new(linux::eventfd_cancel()?);
        let worker = RelayWorker::start(edge, MetricDemand::Detailed, Arc::clone(&notify))
            .map_err(|error| io::Error::other(error.to_string()))?;

        // Wait past one 100 ms sample tick while egress still holds the spliced bytes unread.
        thread::sleep(Duration::from_millis(160));
        let stats = worker.snapshot();
        assert_eq!(stats.bytes, 4096);
        assert_eq!(stats.starvation_duration, Duration::ZERO);
        assert_eq!(stats.starvation_ratio, 0.0);

        drop(producer);
        let mut drained = Vec::new();
        consumer.read_to_end(&mut drained)?;
        assert_eq!(drained.len(), 4096);

        let outcome = worker.join();
        assert!(outcome.error.is_none());
        assert_eq!(outcome.stats.completion, Some(EdgeCompletion::ProducerEof));
        Ok(())
    }

    #[test]
    fn external_input_edge_uses_copy_fallback_when_splice_returns_einval() -> io::Result<()> {
        let dev_zero = File::open("/dev/zero")?;
        let (egress_read, egress_write) = linux::pipe_cloexec()?;
        let mut consumer = File::from(egress_read);

        let edge = RelayEdge::new(RelayEdgeConfig {
            kind: EdgeKind::Input,
            from: None,
            to: Some(0),
            from_name: "stdin".to_string(),
            to_name: "stage".to_string(),
            ingress_read: OwnedFd::from(dev_zero),
            egress_write,
            ingress_capacity_bytes: 0,
            egress_capacity_bytes: 65_536,
            target_capacity_bytes: 65_536,
            automatic_capacity: true,
            metric_demand: MetricDemand::Summary,
            started_at: Instant::now(),
        });
        let notify = Arc::new(linux::eventfd_cancel()?);
        let worker = RelayWorker::start(edge, MetricDemand::Summary, Arc::clone(&notify))
            .map_err(|error| io::Error::other(error.to_string()))?;

        let mut buf = [0u8; 16 * 1024];
        consumer.read_exact(&mut buf)?;
        drop(consumer);

        let outcome = worker.join();
        assert!(outcome.error.is_none());
        assert!(outcome.stats.bytes >= 16 * 1024);
        assert_eq!(
            outcome.stats.completion,
            Some(EdgeCompletion::ConsumerClosed)
        );
        Ok(())
    }

    #[test]
    fn completed_edge_hides_stale_live_metrics() -> io::Result<()> {
        // Whole-run totals survive completion, but the last instantaneous state must no longer appear live.
        let (ingress_read, ingress_write) = linux::pipe_cloexec()?;
        let (egress_read, egress_write) = linux::pipe_cloexec()?;
        drop(ingress_write);
        drop(egress_read);
        let mut edge = RelayEdge::new(RelayEdgeConfig {
            kind: EdgeKind::Internal,
            from: Some(0),
            to: Some(1),
            from_name: "producer".to_string(),
            to_name: "consumer".to_string(),
            ingress_read,
            egress_write,
            ingress_capacity_bytes: 4096,
            egress_capacity_bytes: 4096,
            target_capacity_bytes: 8192,
            automatic_capacity: true,
            metric_demand: MetricDemand::Detailed,
            started_at: Instant::now(),
        });
        edge.bytes = 4096;
        let metrics = edge.metrics.as_mut().expect("detailed edge metrics");
        metrics.live_bytes_per_second = 1234.0;
        metrics.rate_initialized = true;
        edge.buffered_bytes = Some(2048);
        edge.completion = Some(EdgeCompletion::ProducerEof);

        let stats = edge.stats_at(Instant::now());
        assert!(stats.live_bytes_per_second.is_none());
        assert_eq!(stats.live_pressure_ratio, 0.0);
        assert!(stats.occupancy_ratio.is_none());
        Ok(())
    }

    #[test]
    fn disabled_metrics_keep_only_authoritative_byte_totals() -> io::Result<()> {
        // Quiet mode relays without allocating or updating timing state.
        // The exact splice counter remains for internal correctness even when no output uses it.
        let (ingress_read, ingress_write) = linux::pipe_cloexec()?;
        let (egress_read, egress_write) = linux::pipe_cloexec()?;
        drop(ingress_write);
        drop(egress_read);
        let mut edge = RelayEdge::new(RelayEdgeConfig {
            kind: EdgeKind::Internal,
            from: Some(0),
            to: Some(1),
            from_name: "producer".to_string(),
            to_name: "consumer".to_string(),
            ingress_read,
            egress_write,
            ingress_capacity_bytes: 4096,
            egress_capacity_bytes: 4096,
            target_capacity_bytes: 8192,
            automatic_capacity: true,
            metric_demand: MetricDemand::Disabled,
            started_at: Instant::now(),
        });
        edge.bytes = 17;

        assert!(edge.metrics.is_none());
        let stats = edge.stats_at(Instant::now());
        assert_eq!(stats.bytes, 17);
        assert_eq!(stats.active_duration, Duration::ZERO);
        assert_eq!(stats.pressure_ratio, 0.0);
        Ok(())
    }
}

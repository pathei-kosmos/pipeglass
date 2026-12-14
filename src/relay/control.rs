//! Epoll-backed control reactor for process exits, signals, timers, worker completions, and captured child stderr.

use std::{
    io,
    os::fd::{AsFd, OwnedFd},
    sync::Arc,
    time::{Duration, Instant},
};

use crate::{Error, Result, platform::linux};

const PID_TOKEN: u64 = 0;
const STDERR_TOKEN: u64 = 1;
const WORKER_TOKEN: u64 = u64::MAX - 2;
const TIMER_TOKEN: u64 = u64::MAX - 1;
const SIGNAL_TOKEN: u64 = u64::MAX;

const STDERR_READ_CHUNK: usize = 16 * 1024;
const STDERR_TAIL_LIMIT: usize = 8 * 1024;
const MAX_STDERR_READS_PER_DISPATCH: usize = 16;
const MAX_STDERR_BYTES_PER_DISPATCH: usize = 256 * 1024;
const MAX_STDERR_READS_PER_REACTOR_TURN: usize = 32;
const MAX_STDERR_BYTES_PER_REACTOR_TURN: usize = 512 * 1024;
const FALLBACK_FINAL_STDERR_BYTES: usize = 64 * 1024;
const MAX_FINAL_STDERR_BYTES: usize = 2 * 1024 * 1024;
const IDLE_REACTOR_TICK: Duration = Duration::from_millis(250);

#[derive(Copy, Clone, Debug, Default)]
struct DispatchWork {
    calls: usize,
    bytes: usize,
}

/// Decision returned by the periodic supervisor callback.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ReactorControl {
    Continue,
    /// Close all remaining relay endpoints and return collected observations, reserved for bounded cancellation rather than normal EOF.
    Stop,
}

/// Exit source for a stage root.
///
/// Pidfds are preferred.
/// `pid` supports a non-reaping `waitid` fallback when the kernel or sandbox does not provide them.
pub struct StageExitSource {
    stage_index: usize,
    pid: u32,
    pidfd: Option<OwnedFd>,
    observation: Option<StageObservation>,
}

/// Non-reaping process result for live rendering and monotonic stage lifetime.
#[derive(Copy, Clone, Debug)]
pub struct StageObservation {
    pub stage_index: usize,
    pub exit: linux::ChildExitObservation,
    pub observed_at: Instant,
}

/// Non-blocking stderr stream owned by the supervisor for one stage.
pub struct StageStderr {
    stage_index: usize,
    read: Option<OwnedFd>,
    tail: Vec<u8>,
    // Animated stderr is forwarded once per bounded reactor dispatch rather than redrawing the terminal for every 16 KiB pipe read.
    // Capacity is reused and can never grow beyond one dispatch plus one read chunk.
    forward_buffer: Vec<u8>,
}

impl StageStderr {
    /// Adopt one stage's supervisor-owned stderr read end.
    pub fn new(stage_index: usize, read: OwnedFd) -> Self {
        Self {
            stage_index,
            read: Some(read),
            // Most successful commands never touch stderr, so delay tail allocation until the first byte arrives.
            tail: Vec::new(),
            forward_buffer: Vec::new(),
        }
    }

    fn final_drain_budget(&self) -> usize {
        // Query at teardown because a child may resize its stderr pipe after exec.
        // The cap prevents an inherited writer from extending shutdown forever, even with an unusual kernel capacity.
        self.read
            .as_ref()
            .and_then(|read| linux::pipe_size(read.as_fd()).ok())
            .unwrap_or(FALLBACK_FINAL_STDERR_BYTES)
            .min(MAX_FINAL_STDERR_BYTES)
    }

    fn append_tail(&mut self, bytes: &[u8]) {
        if bytes.len() >= STDERR_TAIL_LIMIT {
            self.tail.clear();
            self.tail
                .extend_from_slice(&bytes[bytes.len() - STDERR_TAIL_LIMIT..]);
            return;
        }

        let overflow = self
            .tail
            .len()
            .saturating_add(bytes.len())
            .saturating_sub(STDERR_TAIL_LIMIT);
        if overflow > 0 {
            self.tail.copy_within(overflow.., 0);
            self.tail.truncate(self.tail.len() - overflow);
        }
        self.tail.extend_from_slice(bytes);
    }
}

/// Bounded stderr tail returned for final failure diagnostics.
pub struct StderrTail {
    pub stage_index: usize,
    pub bytes: Vec<u8>,
}

impl StageExitSource {
    /// Build a root exit source without transferring reaping ownership.
    pub fn new(stage_index: usize, pid: u32, pidfd: Option<OwnedFd>) -> Self {
        Self {
            stage_index,
            pid,
            pidfd,
            observation: None,
        }
    }
}

/// Final control-reactor output.
pub struct ControlOutcome {
    pub stage_observations: Vec<StageObservation>,
    pub stderr_tails: Vec<StderrTail>,
}

/// Reactor failure paired with the last coherent observations.
///
/// Partial state lets orchestration terminate and reap stages while still writing a requested machine-readable report, avoiding an unserializable schema branch.
pub struct ControlRunFailure {
    /// Boxed because partial vectors already make this carrier large.
    /// Indirect context avoids inflating every `Result`.
    pub error: Box<Error>,
    pub outcome: ControlOutcome,
}

/// Epoll-backed control loop for signals, root exits, timers, worker completions, and captured stderr.
pub struct ControlReactor {
    epoll: OwnedFd,
    exit_sources: Vec<StageExitSource>,
    stderr_sources: Vec<StageStderr>,
    signal_fd: Option<OwnedFd>,
    worker_notify: Option<Arc<OwnedFd>>,
    timer_fd: OwnedFd,
    render_interval: Option<Duration>,
    last_render_at: Instant,
}

impl ControlReactor {
    /// Register supervisor-only descriptors without acquiring any data edge.
    pub fn new(
        mut exit_sources: Vec<StageExitSource>,
        mut stderr_sources: Vec<StageStderr>,
        signal_fd: Option<OwnedFd>,
        worker_notify: Option<Arc<OwnedFd>>,
        render_interval: Option<Duration>,
    ) -> Result<Self> {
        let epoll = linux::epoll_create().map_err(|source| Error::Reactor {
            context: "failed to create epoll instance",
            source,
        })?;
        // Root CPU, exit fallback, and shutdown deadlines need at most 4 Hz.
        // A faster requested renderer may shorten only this control cadence.
        let timer_interval = render_interval.map_or(IDLE_REACTOR_TICK, |interval| {
            interval.min(IDLE_REACTOR_TICK)
        });
        let timer_fd =
            linux::timerfd_monotonic_interval(timer_interval).map_err(|source| Error::Reactor {
                context: "failed to create timerfd",
                source,
            })?;
        let now = Instant::now();

        if let Some(fd) = signal_fd.as_ref() {
            linux::epoll_ctl(
                epoll.as_fd(),
                linux::EpollOperation::Add,
                fd.as_fd(),
                (libc::EPOLLIN | libc::EPOLLERR) as u32,
                SIGNAL_TOKEN,
            )
            .map_err(|source| Error::Reactor {
                context: "failed to register signalfd with epoll",
                source,
            })?;
        }

        if let Some(fd) = worker_notify.as_ref() {
            linux::epoll_ctl(
                epoll.as_fd(),
                linux::EpollOperation::Add,
                fd.as_fd(),
                (libc::EPOLLIN | libc::EPOLLERR) as u32,
                WORKER_TOKEN,
            )
            .map_err(|source| Error::Reactor {
                context: "failed to register worker notification eventfd with epoll",
                source,
            })?;
        }

        linux::epoll_ctl(
            epoll.as_fd(),
            linux::EpollOperation::Add,
            timer_fd.as_fd(),
            (libc::EPOLLIN | libc::EPOLLERR) as u32,
            TIMER_TOKEN,
        )
        .map_err(|source| Error::Reactor {
            context: "failed to register timerfd with epoll",
            source,
        })?;

        for (source_index, source) in exit_sources.iter_mut().enumerate() {
            if let Some(pidfd) = source.pidfd.as_ref() {
                linux::epoll_ctl(
                    epoll.as_fd(),
                    linux::EpollOperation::Add,
                    pidfd.as_fd(),
                    (libc::EPOLLIN | libc::EPOLLHUP | libc::EPOLLERR) as u32,
                    encode_token(source_index, PID_TOKEN),
                )
                .map_err(|source| Error::Reactor {
                    context: "failed to register pidfd with epoll",
                    source,
                })?;
            }
        }

        for (source_index, source) in stderr_sources.iter_mut().enumerate() {
            let read = source
                .read
                .as_ref()
                .ok_or_else(|| Error::Invariant("missing stage stderr pipe".to_string()))?;
            linux::set_nonblocking(read.as_fd(), true).map_err(|source| Error::Reactor {
                context: "failed to set stage stderr non-blocking",
                source,
            })?;
            linux::epoll_ctl(
                epoll.as_fd(),
                linux::EpollOperation::Add,
                read.as_fd(),
                (libc::EPOLLIN | libc::EPOLLHUP | libc::EPOLLERR) as u32,
                encode_token(source_index, STDERR_TOKEN),
            )
            .map_err(|source| Error::Reactor {
                context: "failed to register stage stderr with epoll",
                source,
            })?;
        }

        Ok(Self {
            epoll,
            exit_sources,
            stderr_sources,
            signal_fd,
            worker_notify,
            timer_fd,
            render_interval,
            last_render_at: now,
        })
    }

    /// Drive supervisor control descriptors until orchestration confirms that both the direct roots and independently owned relay workers are settled.
    pub fn run<F, T, G, H>(
        mut self,
        mut on_signal: F,
        mut on_timer: T,
        mut on_render: G,
        mut on_stderr: H,
    ) -> std::result::Result<ControlOutcome, ControlRunFailure>
    where
        F: FnMut(linux::SignalEvent),
        T: FnMut(bool) -> ReactorControl,
        G: FnMut(&[Option<StageObservation>]),
        H: FnMut(usize, &[u8]),
    {
        let run_result = (|| -> Result<()> {
            let mut events = linux::EpollEventBuffer::new();
            'reactor: loop {
                let event_count =
                    events
                        .wait(self.epoll.as_fd(), -1)
                        .map_err(|source| Error::Reactor {
                            context: "epoll wait failed",
                            source,
                        })?;

                // Signals, deadlines, worker completions, and root exits precede bounded stderr work from the same batch so diagnostics cannot starve supervision.
                let mut stop_requested = false;
                let mut policy_saw_roots_complete = false;
                let mut worker_notified = false;
                for event_index in 0..event_count {
                    let event = events.get(event_index).ok_or_else(|| {
                        Error::Invariant("epoll event buffer index overflow".to_string())
                    })?;
                    if event.token == SIGNAL_TOKEN {
                        self.drain_signals(&mut on_signal)?;
                        self.observe_fallback_exits()?;
                        continue;
                    }
                    if event.token == WORKER_TOKEN {
                        if let Some(fd) = self.worker_notify.as_ref() {
                            let _ = linux::drain_eventfd(fd.as_fd());
                        }
                        worker_notified = true;
                        continue;
                    }
                    if event.token == TIMER_TOKEN {
                        if let Some(render_due) = self.drain_timer()? {
                            // waitid fallback must run before the policy callback: it decides whether relay completion or a bounded post-root drain is now the only remaining work.
                            self.observe_fallback_exits()?;
                            let roots_complete = !self.has_live_exit_sources();
                            stop_requested |= on_timer(roots_complete) == ReactorControl::Stop;
                            policy_saw_roots_complete = roots_complete;
                            if render_due {
                                let stages = self.stage_observations();
                                on_render(&stages);
                            }
                        }
                        continue;
                    }

                    let (index, kind) = decode_token(event.token)?;
                    if kind == PID_TOKEN {
                        if index < self.exit_sources.len() {
                            self.observe_stage_exit(index)?;
                        }
                    } else if kind != STDERR_TOKEN {
                        return Err(Error::Invariant(format!(
                            "invalid control event kind {kind}"
                        )));
                    }
                }

                if !stop_requested
                    && ((!policy_saw_roots_complete && !self.has_live_exit_sources())
                        || worker_notified)
                {
                    // A final pidfd/SIGCHLD or worker completion event should not wait for the 250 ms timer tick to settle or surface failure.
                    stop_requested |=
                        on_timer(!self.has_live_exit_sources()) == ReactorControl::Stop;
                }

                if stop_requested {
                    for index in 0..self.stderr_sources.len() {
                        if self.stderr_sources[index].read.is_some() {
                            let final_drain_bytes = self.stderr_sources[index].final_drain_budget();
                            self.drain_stderr_with_budget(
                                index,
                                final_drain_bytes / STDERR_READ_CHUNK + 1,
                                final_drain_bytes,
                                &mut on_stderr,
                            )?;
                        }
                    }
                    break 'reactor;
                }

                let mut stderr_work = DispatchWork::default();
                for event_index in 0..event_count {
                    let event = events.get(event_index).ok_or_else(|| {
                        Error::Invariant("epoll event buffer index overflow".to_string())
                    })?;
                    if matches!(event.token, SIGNAL_TOKEN | TIMER_TOKEN | WORKER_TOKEN) {
                        continue;
                    }
                    let (index, kind) = decode_token(event.token)?;
                    if kind != STDERR_TOKEN
                        || stderr_work.calls >= MAX_STDERR_READS_PER_REACTOR_TURN
                        || stderr_work.bytes >= MAX_STDERR_BYTES_PER_REACTOR_TURN
                        || index >= self.stderr_sources.len()
                    {
                        continue;
                    }
                    let work = self.drain_stderr_with_budget(
                        index,
                        (MAX_STDERR_READS_PER_REACTOR_TURN - stderr_work.calls)
                            .min(MAX_STDERR_READS_PER_DISPATCH),
                        (MAX_STDERR_BYTES_PER_REACTOR_TURN - stderr_work.bytes)
                            .min(MAX_STDERR_BYTES_PER_DISPATCH),
                        &mut on_stderr,
                    )?;
                    stderr_work.calls = stderr_work.calls.saturating_add(work.calls);
                    stderr_work.bytes = stderr_work.bytes.saturating_add(work.bytes);
                }
            }
            Ok(())
        })();

        let outcome = self.into_outcome();
        match run_result {
            Ok(()) => Ok(outcome),
            Err(error) => Err(ControlRunFailure {
                error: Box::new(error),
                outcome,
            }),
        }
    }

    fn into_outcome(self) -> ControlOutcome {
        let stage_observations = self
            .exit_sources
            .iter()
            .filter_map(|source| source.observation)
            .collect();
        let stderr_tails = self
            .stderr_sources
            .into_iter()
            .map(|source| StderrTail {
                stage_index: source.stage_index,
                bytes: source.tail,
            })
            .collect();

        ControlOutcome {
            stage_observations,
            stderr_tails,
        }
    }

    fn stage_observations(&self) -> Vec<Option<StageObservation>> {
        self.exit_sources
            .iter()
            .map(|source| source.observation)
            .collect()
    }

    fn drain_signals<F>(&self, on_signal: &mut F) -> Result<()>
    where
        F: FnMut(linux::SignalEvent),
    {
        let Some(fd) = self.signal_fd.as_ref() else {
            return Ok(());
        };

        while let Some(event) =
            linux::read_signalfd(fd.as_fd()).map_err(|source| Error::Reactor {
                context: "failed to read signalfd",
                source,
            })?
        {
            on_signal(event);
        }

        Ok(())
    }

    fn has_live_exit_sources(&self) -> bool {
        self.exit_sources
            .iter()
            .any(|source| source.observation.is_none())
    }

    fn drain_stderr_with_budget<H>(
        &mut self,
        index: usize,
        max_reads: usize,
        max_bytes: usize,
        on_stderr: &mut H,
    ) -> Result<DispatchWork>
    where
        H: FnMut(usize, &[u8]),
    {
        let mut buffer = [0u8; STDERR_READ_CHUNK];
        let mut read_calls = 0usize;
        let mut forwarded_bytes = 0usize;
        self.stderr_sources[index].forward_buffer.clear();

        let result = loop {
            if read_calls >= max_reads || forwarded_bytes >= max_bytes {
                // Stderr shares control with signals, exits, and rendering.
                // A continuous writer must yield even if it refills faster than drain.
                break Ok(DispatchWork {
                    calls: read_calls,
                    bytes: forwarded_bytes,
                });
            }

            let read_result = {
                let read = self.stderr_sources[index].read.as_ref().ok_or_else(|| {
                    Error::Invariant("stage stderr source already closed".to_string())
                })?;
                linux::read_nonblocking(read.as_fd(), &mut buffer)
            };
            read_calls += 1;

            match read_result {
                Ok(0) => {
                    if let Some(read) = self.stderr_sources[index].read.take() {
                        linux::epoll_del(self.epoll.as_fd(), read.as_fd()).map_err(|source| {
                            Error::Reactor {
                                context: "failed to remove stage stderr from epoll",
                                source,
                            }
                        })?;
                    }
                    break Ok(DispatchWork {
                        calls: read_calls,
                        bytes: forwarded_bytes,
                    });
                }
                Ok(count) => {
                    let bytes = &buffer[..count];
                    forwarded_bytes = forwarded_bytes.saturating_add(count);
                    self.stderr_sources[index].append_tail(bytes);
                    self.stderr_sources[index]
                        .forward_buffer
                        .extend_from_slice(bytes);
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    break Ok(DispatchWork {
                        calls: read_calls,
                        bytes: forwarded_bytes,
                    });
                }
                Err(source) => {
                    break Err(Error::Reactor {
                        context: "failed to read stage stderr",
                        source,
                    });
                }
            }
        };

        let source = &self.stderr_sources[index];
        if !source.forward_buffer.is_empty() {
            on_stderr(source.stage_index, &source.forward_buffer);
        }
        result
    }

    fn drain_timer(&mut self) -> Result<Option<bool>> {
        let mut expired = false;
        while linux::read_timerfd(self.timer_fd.as_fd())
            .map_err(|source| Error::Reactor {
                context: "failed to read timerfd",
                source,
            })?
            .is_some()
        {
            expired = true;
        }

        if !expired {
            return Ok(None);
        }

        let now = Instant::now();
        if self
            .render_interval
            .is_some_and(|interval| now.saturating_duration_since(self.last_render_at) >= interval)
        {
            self.last_render_at = now;
            Ok(Some(true))
        } else {
            Ok(Some(false))
        }
    }

    fn observe_stage_exit(&mut self, source_index: usize) -> Result<()> {
        if self.exit_sources[source_index].observation.is_some() {
            return Ok(());
        }

        let exit =
            linux::observe_child_exit(self.exit_sources[source_index].pid).map_err(|source| {
                Error::Reactor {
                    context: "failed to inspect observed child exit",
                    source,
                }
            })?;
        if exit == linux::ChildExitObservation::Running {
            // Readiness is normally definitive, but a transient pidfd event from a platform or sandbox is not enough to invent an exit.
            return Ok(());
        }

        if let Some(pidfd) = self.exit_sources[source_index].pidfd.take() {
            linux::epoll_del(self.epoll.as_fd(), pidfd.as_fd()).map_err(|source| {
                Error::Reactor {
                    context: "failed to remove pidfd from epoll",
                    source,
                }
            })?;
        }
        self.exit_sources[source_index].observation = Some(StageObservation {
            stage_index: self.exit_sources[source_index].stage_index,
            exit,
            observed_at: Instant::now(),
        });
        Ok(())
    }

    fn observe_fallback_exits(&mut self) -> Result<()> {
        for index in 0..self.exit_sources.len() {
            if self.exit_sources[index].observation.is_some()
                || self.exit_sources[index].pidfd.is_some()
            {
                continue;
            }

            let observation =
                linux::observe_child_exit(self.exit_sources[index].pid).map_err(|source| {
                    Error::Reactor {
                        context: "failed to observe child exit through waitid",
                        source,
                    }
                })?;
            if observation != linux::ChildExitObservation::Running {
                self.observe_stage_exit(index)?;
            }
        }
        Ok(())
    }
}

fn encode_token(source_index: usize, kind: u64) -> u64 {
    ((source_index as u64) << 1) | kind
}

fn decode_token(token: u64) -> Result<(usize, u64)> {
    let source_index = usize::try_from(token >> 1)
        .map_err(|_| Error::Invariant("control event index overflow".to_string()))?;
    Ok((source_index, token & 0b1))
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use super::*;

    #[test]
    fn control_tokens_round_trip() -> Result<()> {
        // Explicit integer tokens make decoding deterministic and independent of object addresses or pointer casts.
        for index in [0usize, 1, 17, 1024] {
            assert_eq!(
                decode_token(encode_token(index, PID_TOKEN))?,
                (index, PID_TOKEN)
            );
            assert_eq!(
                decode_token(encode_token(index, STDERR_TOKEN))?,
                (index, STDERR_TOKEN)
            );
        }
        Ok(())
    }

    #[test]
    fn stderr_tail_discards_only_the_oldest_bytes() {
        // The failure tail stays bounded under endless stderr while retaining the most recent diagnostic bytes in order.
        let (read, _write) = linux::pipe_cloexec().expect("test pipe");
        let mut source = StageStderr::new(0, read);
        source.append_tail(&vec![b'a'; STDERR_TAIL_LIMIT]);
        source.append_tail(b"tail");

        assert_eq!(source.tail.len(), STDERR_TAIL_LIMIT);
        assert!(source.tail.ends_with(b"tail"));
    }

    #[test]
    fn final_stderr_budget_observes_a_post_spawn_resize() -> io::Result<()> {
        // Build the source before shrinking its pipe.
        // Construction-time capacity would be stale.
        // Teardown `F_GETPIPE_SZ` reflects the bound on resident bytes.
        let (read, write) = linux::pipe_cloexec()?;
        let source = StageStderr::new(0, read);
        let resized = linux::set_pipe_size(write.as_fd(), 4096)?;

        assert_eq!(
            source.final_drain_budget(),
            resized.min(MAX_FINAL_STDERR_BYTES)
        );
        Ok(())
    }

    #[test]
    fn reactor_observes_a_stage_exit_without_a_pidfd() -> io::Result<()> {
        // `Child` owns fork, exec, and reap.
        // The reactor only observes the direct child through its documented `waitid` fallback.
        let mut child = Command::new("sh").args(["-c", "exit 7"]).spawn()?;
        let pid = child.id();

        let source = StageExitSource::new(0, pid, None);
        let reactor = ControlReactor::new(vec![source], Vec::new(), None, None, None)
            .map_err(|error| io::Error::other(error.to_string()))?;
        let outcome = reactor
            .run(
                |_| {},
                // Production also waits for relay completion.
                // This zero-edge fixture may stop as soon as its only root is observed.
                |roots_complete| {
                    if roots_complete {
                        ReactorControl::Stop
                    } else {
                        ReactorControl::Continue
                    }
                },
                |_| {},
                |_, _| {},
            )
            .map_err(|failure| io::Error::other(failure.error.to_string()))?;

        assert_eq!(child.wait()?.code(), Some(7));
        assert_eq!(outcome.stage_observations.len(), 1);
        assert_eq!(
            outcome.stage_observations[0].exit,
            linux::ChildExitObservation::Code(7)
        );
        Ok(())
    }

    #[test]
    fn reactor_wakes_immediately_on_worker_notify() -> io::Result<()> {
        let notify = Arc::new(linux::eventfd_cancel()?);
        linux::notify_eventfd(notify.as_fd())?;

        let started = Instant::now();
        let reactor = ControlReactor::new(
            Vec::new(),
            Vec::new(),
            None,
            Some(Arc::clone(&notify)),
            None,
        )
        .map_err(|error| io::Error::other(error.to_string()))?;
        let mut notified_seen = false;
        let _outcome = reactor
            .run(
                |_| {},
                |_| {
                    notified_seen = true;
                    ReactorControl::Stop
                },
                |_| {},
                |_, _| {},
            )
            .map_err(|failure| io::Error::other(failure.error.to_string()))?;

        assert!(notified_seen);
        assert!(started.elapsed() < Duration::from_millis(100));
        Ok(())
    }
}

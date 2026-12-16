//! Pipeline orchestration.
//!
//! Each data edge has an independently scheduled splice worker.
//! A small control reactor handles signals, root exits, metrics cadence, and terminal output.

use std::{
    cell::{Cell, RefCell},
    os::fd::{AsFd, OwnedFd},
    sync::Arc,
    thread,
    time::{Duration, Instant, SystemTime},
};

use crate::{
    Error, Result,
    cgroup::StageCgroups,
    cli::{BufferSize, Cli, parse_buffer_size, parse_stages},
    metrics,
    platform::linux,
    relay::{
        ControlReactor, EdgeCompletion, EdgeKind, MetricDemand, ReactorControl, RelayEdge,
        RelayEdgeConfig, RelayStats, RelayWorker, StageExitSource, StageObservation, StageStderr,
        StderrTail,
    },
    render::{
        self, RenderEdge, RenderEdgeState, RenderExit, RenderModel, RenderOptions,
        RenderProcessState, RenderStage,
    },
    report,
    spawn::{RunningStage, StageProcessGroup, spawn_stage},
    terminal,
    trace::{PreparedTrace, TraceStage},
};

/// Completed pipeline outcome returned to `main`.
pub struct PipelineOutcome {
    pub exit_code: i32,
}

/// Exit information for one stage.
#[derive(Clone, Debug)]
pub enum StageExit {
    Code(i32),
    Signal(i32),
    Other,
}

impl StageExit {
    /// Convert process status to Pipeglass's command status, using conventional shell mapping for signals.
    pub fn policy_code(&self) -> i32 {
        match self {
            StageExit::Code(code) => *code,
            StageExit::Signal(signal) => 128 + *signal,
            StageExit::Other => 1,
        }
    }

    /// Whether the stage exited normally with status zero.
    pub fn success(&self) -> bool {
        matches!(self, StageExit::Code(0))
    }
}

/// Report-ready result for a waited stage.
#[derive(Clone, Debug)]
pub struct StageResult {
    pub index: usize,
    pub argv: Vec<String>,
    pub argv_bytes_hex: Option<Vec<String>>,
    pub display_name: String,
    pub pid: u32,
    pub cpu_time_ns: Option<u64>,
    pub max_rss_bytes: Option<u64>,
    pub voluntary_context_switches: Option<u64>,
    pub involuntary_context_switches: Option<u64>,
    pub cpu_accounting_scope: metrics::CpuAccountingScope,
    pub last_process_state: Option<metrics::ProcessState>,
    pub elapsed: Duration,
    pub exit: StageExit,
    pub stderr_tail: Option<String>,
}

const DEFAULT_RENDER_REFRESH_HZ: f64 = 10.0;
const MAX_RENDER_REFRESH_HZ: f64 = 60.0;
const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);
const POST_KILL_DRAIN_GRACE: Duration = Duration::from_millis(250);
const POST_ROOT_DRAIN_GRACE: Duration = Duration::from_millis(250);
const MIN_DISPLAY_RATE_DURATION: Duration = Duration::from_millis(100);
const TRACE_INTERVAL: Duration = Duration::from_secs(1);

/// Monotonic cancellation state.
/// One enum prevents impossible combinations such as an escalation timestamp without an original termination signal.
#[derive(Copy, Clone, Debug)]
enum ShutdownState {
    Running,
    Grace {
        signal: libc::c_int,
        started_at: Instant,
    },
    Killing {
        signal: libc::c_int,
        started_at: Instant,
        escalated_at: Instant,
    },
}

impl ShutdownState {
    fn signal(self) -> Option<libc::c_int> {
        match self {
            Self::Running => None,
            Self::Grace { signal, .. } | Self::Killing { signal, .. } => Some(signal),
        }
    }

    fn started_at(self) -> Option<Instant> {
        match self {
            Self::Running => None,
            Self::Grace { started_at, .. } | Self::Killing { started_at, .. } => Some(started_at),
        }
    }

    fn escalated(self) -> bool {
        matches!(self, Self::Killing { .. })
    }
}

/// Run a pipeline from parsed CLI options.
pub fn run(cli: &Cli) -> Result<PipelineOutcome> {
    linux::ignore_sigpipe_for_supervisor().map_err(|source| Error::Reactor {
        context: "failed to configure supervisor SIGPIPE handling",
        source,
    })?;
    let stages = parse_stages(
        &cli.command,
        &cli.separator,
        cli.observe_input || cli.observe_output,
    )?;
    let buffer_size = parse_buffer_size(&cli.buffer_size)?;
    let render_interval = render_interval(cli.refresh)?;
    let terminal_config = terminal::stderr_render_config(cli);
    // Reserve artifacts before any child exists.
    // Reject unusable destinations before a stage can have side effects.
    if let (Some(json), Some(trace)) = (&cli.json, &cli.trace) {
        crate::cli::validate_destinations(json, trace)?;
    }
    let prepared_report = prepare_requested_report(cli.json.as_deref())?;
    let mut prepared_trace = prepare_requested_trace(cli.trace.as_deref())?;
    // Only animation interposes on stderr to protect its two live lines.
    // Plain, quiet, and redirected modes inherit the real descriptor, preserving native write chunking without a userspace copy.
    let capture_stderr = terminal_config.animated;
    let metric_demand = if terminal_config.animated || cli.json.is_some() || cli.trace.is_some() {
        MetricDemand::Detailed
    } else if cli.quiet {
        MetricDemand::Disabled
    } else {
        MetricDemand::Summary
    };
    let collect_cpu = metric_demand == MetricDemand::Detailed;
    let start = Instant::now();
    let started_at = linux::format_utc_timestamp(SystemTime::now()).ok();
    let mut sigchld_disposition = linux::normalize_sigchld().map_err(|source| Error::Reactor {
        context: "failed to normalize SIGCHLD disposition",
        source,
    })?;
    let mut signal_mask = linux::block_supervisor_signals().map_err(|source| Error::Reactor {
        context: "failed to block supervisor signals",
        source,
    })?;
    let child_signal_state = linux::child_signal_state(&signal_mask, &sigchld_disposition)
        .map_err(|source| Error::Reactor {
            context: "failed to prepare child signal dispositions",
            source,
        })?;

    let stage_count = stages.len();
    let buffer_plan = resolve_buffer_plan(buffer_size)?;
    let mut pipes = create_edges(stage_count, buffer_plan)?;
    let mut external_input = if cli.observe_input {
        let external_stdin = linux::dup_stdin_cloexec().map_err(|source| Error::Reactor {
            context: "failed to duplicate external stdin descriptor",
            source,
        })?;
        let boundary = BoundaryPipe::create(buffer_plan)?;
        Some((external_stdin, boundary))
    } else {
        None
    };
    let mut external_output = if cli.observe_output {
        let external_stdout = linux::dup_stdout_cloexec().map_err(|source| Error::Reactor {
            context: "failed to duplicate external stdout descriptor",
            source,
        })?;
        let boundary = BoundaryPipe::create(buffer_plan)?;
        Some((external_stdout, boundary))
    } else {
        None
    };

    let mut cgroups = StageCgroups::try_create(stage_count).map(Arc::new);
    let mut running = RunningStages::with_capacity(stage_count);
    let supervisor_pid = std::process::id();
    let inherited_job_group = if terminal_config.stdin_is_tty {
        let pgid = linux::current_process_group().map_err(|source| Error::Reactor {
            context: "failed to inspect foreground process group",
            source,
        })?;
        Some(StageProcessGroup::InheritedJob {
            pgid,
            supervisor_pid,
            // A group led by another process may include the invoking shell or a wrapper.
            // Broad signals are safe only when Pipeglass is its leader.
            group_signal_safe: pgid == supervisor_pid,
        })
    } else {
        None
    };
    let pdeathsig = if inherited_job_group.is_none() {
        Some((supervisor_pid, libc::SIGTERM))
    } else {
        None
    };
    let mut owned_pipeline_pgid = None;

    for (index, stage) in stages.into_iter().enumerate() {
        let stdin = if index == 0 {
            external_input
                .as_mut()
                .and_then(|(_, boundary)| boundary.read.take())
        } else {
            pipes[index - 1].egress_read.take()
        };
        let stdout = if index + 1 == stage_count {
            external_output
                .as_mut()
                .and_then(|(_, boundary)| boundary.write.take())
        } else {
            pipes[index].ingress_write.take()
        };

        let stage_process_group = inherited_job_group.unwrap_or_else(|| {
            owned_pipeline_pgid.map_or(StageProcessGroup::OwnedLeader, |pgid| {
                StageProcessGroup::OwnedMember { pgid }
            })
        });
        let cgroup_procs_fd = cgroups.as_ref().and_then(|cg| cg.procs_fd(index));
        // RunningStages rolls back earlier spawns if this one fails.
        let stage = spawn_stage(
            index,
            stage,
            stdin,
            stdout,
            capture_stderr,
            stage_process_group,
            child_signal_state,
            pdeathsig,
            cgroup_procs_fd,
        )?;
        owned_pipeline_pgid.get_or_insert(stage.pgid);
        running.stages.push(stage);
    }

    if let Some(cg) = cgroups.as_mut().and_then(Arc::get_mut) {
        cg.close_procs_fds();
    }

    // The first and last children (or external relay descriptors) now own the external stream descriptions.
    // Dropping supervisor copies preserves native EPIPE and EOF timing.
    linux::detach_standard_input_output().map_err(|source| Error::Reactor {
        context: "failed to release inherited pipeline stdin/stdout",
        source,
    })?;

    let relay_edges = prepare_relays(
        &running.stages,
        pipes,
        external_input,
        external_output,
        metric_demand,
    )?;

    let signal_fd = linux::signalfd_supervisor_signals().map_err(|source| Error::Reactor {
        context: "failed to create signalfd",
        source,
    })?;
    let worker_notify = Arc::new(linux::eventfd_cancel().map_err(|source| Error::Reactor {
        context: "failed to create worker notification eventfd",
        source,
    })?);
    let process_groups = process_group_targets(&running.stages, supervisor_pid);
    let cpu_collector = RefCell::new(collect_cpu.then(|| {
        let processes = running
            .stages
            .iter()
            .map(|stage| metrics::StageProcess {
                root_pid: stage.child.id(),
            })
            .collect();
        metrics::CpuCollector::new(processes, cgroups.clone(), start)
    }));
    let exit_sources = running
        .stages
        .iter_mut()
        .map(|stage| StageExitSource::new(stage.index, stage.child.id(), stage.pidfd.take()))
        .collect::<Vec<_>>();
    let stderr_sources = running
        .stages
        .iter_mut()
        .filter_map(|stage| {
            stage
                .stderr_read
                .take()
                .map(|read| StageStderr::new(stage.index, read))
        })
        .collect::<Vec<_>>();
    let terminal_width = Cell::new(terminal_config.width);
    let live_renderer = RefCell::new(
        terminal::LiveRenderer::enter(terminal_config.animated).map_err(|source| {
            Error::Reactor {
                context: "failed to initialize live renderer",
                source,
            }
        })?,
    );
    // Track this outside the renderer because orchestration emits the final summary after restoring terminal ownership.
    // Its separator depends on the last child byte forwarded, not on whether ANSI animation happened to run.
    let child_stderr_line_open = Cell::new(false);
    // Start data-plane threads only after every child has crossed the post-fork boundary.
    // Each worker owns exactly one edge and publishes read-only snapshots to the control plane.
    let edge_workers = relay_edges
        .into_iter()
        .map(|edge| RelayWorker::start(edge, metric_demand, Arc::clone(&worker_notify)))
        .collect::<Result<Vec<_>>>()?;
    let reactor = ControlReactor::new(
        exit_sources,
        stderr_sources,
        Some(signal_fd),
        Some(Arc::clone(&worker_notify)),
        terminal_config.animated.then_some(render_interval),
    )?;
    let shutdown = Cell::new(ShutdownState::Running);
    let mut roots_completed_at = None;
    let mut next_trace_at = start + TRACE_INTERVAL;
    let mut trace_error = None;
    let mut snapshots = Vec::with_capacity(edge_workers.len());
    let mut focus_controller = render::FocusController::new();
    let mut annotation_controller = render::AnnotationController::new();
    let pipefail = !cli.no_pipefail;
    let (control_outcome, supervisor_failure) = match reactor.run(
        |event| {
            let signal = event.signal;
            if signal == libc::SIGWINCH {
                terminal_width.set(terminal::stderr_width());
                forward_supervisor_signal(event, &process_groups);
                return;
            }
            if signal == libc::SIGCONT {
                forward_supervisor_signal(event, &process_groups);
                let _ = live_renderer.borrow_mut().resume();
                return;
            }
            if signal == libc::SIGTSTP {
                if matches!(shutdown.get(), ShutdownState::Running) {
                    forward_supervisor_signal(event, &process_groups);
                    let _ = live_renderer.borrow_mut().suspend();
                    let _ = linux::stop_current_process();
                }
                return;
            }
            if !matches!(
                signal,
                libc::SIGINT | libc::SIGTERM | libc::SIGHUP | libc::SIGQUIT
            ) {
                return;
            }

            match shutdown.get() {
                ShutdownState::Running => {
                    let started_at = Instant::now();
                    shutdown.set(ShutdownState::Grace { signal, started_at });
                    forward_supervisor_signal(event, &process_groups);
                }
                ShutdownState::Grace {
                    signal: original,
                    started_at,
                } => {
                    let escalated_at = Instant::now();
                    kill_process_groups(&process_groups);
                    shutdown.set(ShutdownState::Killing {
                        signal: original,
                        started_at,
                        escalated_at,
                    });
                }
                ShutdownState::Killing { .. } => kill_process_groups(&process_groups),
            }
        },
        |roots_complete| {
            let now = Instant::now();
            if let Some(collector) = cpu_collector.borrow_mut().as_mut() {
                collector.sample_if_due(now);
            }
            snapshots.clear();
            snapshots.extend(edge_workers.iter().map(RelayWorker::snapshot));
            if let Some(trace) = prepared_trace.as_mut() {
                if now >= next_trace_at && trace_error.is_none() {
                    let collector = cpu_collector.borrow();
                    let samples = collector
                        .as_ref()
                        .map_or(&[][..], metrics::CpuCollector::samples);
                    trace_error =
                        write_live_trace(trace, now - start, &running.stages, samples, &snapshots)
                            .err();
                    while next_trace_at <= now {
                        next_trace_at += TRACE_INTERVAL;
                    }
                }
            }

            let roots_done = roots_complete.then(|| *roots_completed_at.get_or_insert(now));
            supervise_relays(
                now,
                roots_done,
                &shutdown,
                &process_groups,
                &edge_workers,
                &snapshots,
            )
        },
        |stage_observations| {
            let now = Instant::now();
            let snapshot = edge_workers
                .iter()
                .map(RelayWorker::snapshot)
                .collect::<Vec<_>>();

            let collector_guard = cpu_collector.borrow();
            let cpu_samples = collector_guard
                .as_ref()
                .map_or(&[][..], metrics::CpuCollector::samples);
            let mut model = live_render_model(
                &running.stages,
                stage_observations,
                &snapshot,
                cpu_samples,
                start.elapsed(),
                now,
                pipefail,
                shutdown.get().signal(),
            );
            model.annotation_visibility = Some(annotation_controller.update(&model));
            model.focus_edge = focus_controller.update(&model, now);
            let text = render::render_live_colored(
                &model,
                RenderOptions {
                    width: terminal_width.get(),
                    charset: terminal_config.charset,
                },
                terminal_config.color_allowed,
            );
            let _ = live_renderer.borrow_mut().draw(&text);
        },
        |_stage_index, bytes| {
            child_stderr_line_open.set(bytes.last().copied() != Some(b'\n'));
            let _ = live_renderer.borrow_mut().write_child_stderr(bytes);
        },
    ) {
        Ok(stats) => (stats, None),
        Err(failure) => {
            for worker in &edge_workers {
                worker.cancel();
            }
            (failure.outcome, Some(*failure.error))
        }
    };
    debug_assert!(control_outcome.stage_observations.len() <= stage_count);
    let (relay_stats, worker_failure) = join_relays(edge_workers, shutdown.get());
    let supervisor_failure = supervisor_failure.or(worker_failure);
    let stderr_tails = control_outcome.stderr_tails;
    let mut stage_observed_at = vec![None; stage_count];
    for observation in control_outcome.stage_observations {
        if let Some(slot) = stage_observed_at.get_mut(observation.stage_index) {
            *slot = Some(observation.observed_at);
        }
    }
    let (sampled_cpu, memory_peaks) = if let Some(mut collector) = cpu_collector.into_inner() {
        collector.sample_final(Instant::now());
        let peaks = (0..stage_count)
            .map(|index| collector.memory_peak_bytes(index))
            .collect::<Vec<_>>();
        (collector.samples().to_vec(), peaks)
    } else {
        (
            vec![metrics::StageCpuSample::default(); stage_count],
            vec![None; stage_count],
        )
    };
    if supervisor_failure.is_some() {
        // Reactor ownership has already closed relay and stderr descriptors.
        // Use the bounded startup TERM/KILL policy while retaining every root status for a complete failure report.
        terminate_stages(&mut running.stages);
    }
    let running = running.take();
    let stage_results = match wait_stages(
        running,
        &sampled_cpu,
        memory_peaks,
        stage_observed_at,
        &stderr_tails,
    ) {
        Ok(results) => results,
        Err(error) => {
            // Wait is normally infallible after pidfd readiness, yet a root reaped earlier may leave descendants in its remembered group.
            // Escalate all groups before restoring process-wide signal and terminal state.
            kill_process_groups(&process_groups);
            finish_cancelled_groups(&process_groups, Instant::now(), true);
            let _ = signal_mask.restore();
            let _ = sigchld_disposition.restore();
            let _ = live_renderer
                .into_inner()
                .finish(child_stderr_line_open.get());
            return Err(error);
        }
    };
    if let Some(started_at) = shutdown.get().started_at() {
        finish_cancelled_groups(&process_groups, started_at, shutdown.get().escalated());
    }
    let elapsed = start.elapsed();
    let exit_code = if supervisor_failure.is_some() {
        1
    } else {
        shutdown.get().signal().map_or_else(
            || select_exit_code(&stage_results, !cli.no_pipefail),
            |signal| 128 + signal,
        )
    };

    // Restore the cursor before unblocking signals or writing reports.
    let terminal_finish_failed = live_renderer
        .into_inner()
        .finish(child_stderr_line_open.get())
        .is_err();

    // On an artifact error the signal guards restore on drop.
    // Explicitly restore below on success so restoration errors remain visible.
    let report = report::ReportInput {
        started_at: started_at.as_deref(),
        elapsed,
        exit_code,
        pipefail,
        termination_signal: shutdown.get().signal(),
        supervisor_failure: supervisor_failure.as_ref(),
        stages: &stage_results,
        relays: &relay_stats,
    };
    // A trace failure must not prevent the independent JSON commit.
    let trace_result = finish_requested_trace(prepared_trace, trace_error, &report, &sampled_cpu);
    write_requested_report(prepared_report, report)?;
    trace_result?;

    if let Err(source) = signal_mask.restore() {
        return Err(Error::Reactor {
            context: "failed to restore signal mask",
            source,
        });
    }
    if let Err(source) = sigchld_disposition.restore() {
        return Err(Error::Reactor {
            context: "failed to restore SIGCHLD disposition",
            source,
        });
    }

    if let Some(error) = supervisor_failure {
        return Err(error);
    }

    if !cli.quiet {
        let model = render_model(
            &stage_results,
            &relay_stats,
            &sampled_cpu,
            elapsed,
            pipefail,
            failure_detail(&stage_results, &stderr_tails),
            shutdown.get().signal(),
        );
        let options = RenderOptions {
            width: terminal_width.get(),
            charset: terminal_config.charset,
        };
        let separate_line =
            !capture_stderr || (child_stderr_line_open.get() && terminal_finish_failed);
        print_summary(
            &model,
            options,
            cli.plain,
            terminal_config.color_allowed,
            separate_line,
        );
    }

    Ok(PipelineOutcome { exit_code })
}

fn print_summary(
    model: &RenderModel,
    options: RenderOptions,
    plain: bool,
    color: bool,
    separate_line: bool,
) {
    let mut rendered = if plain {
        render::render_plain(model, options)
    } else {
        render::render_final_colored(model, options, color)
    };
    // Inherited child stderr may end mid-line.
    // Keep our diagnostic separate without modifying the child's bytes or replacing its exit status.
    if separate_line {
        rendered.insert(0, '\n');
    }
    let _ = terminal::write_stderr_line(&rendered);
}

/// Move only the supervisor ends into workers, in stream order, after all spawns.
fn prepare_relays(
    stages: &[RunningStage],
    pipes: Vec<EdgePipes>,
    external_input: Option<(OwnedFd, BoundaryPipe)>,
    external_output: Option<(OwnedFd, BoundaryPipe)>,
    metric_demand: MetricDemand,
) -> Result<Vec<RelayEdge>> {
    let mut relay_edges = Vec::with_capacity(
        pipes.len()
            + usize::from(external_input.is_some())
            + usize::from(external_output.is_some()),
    );
    if let Some((external_stdin, mut boundary)) = external_input {
        let egress_write = boundary.write.take().ok_or_else(|| {
            Error::Invariant("external input edge missing egress write end".to_string())
        })?;
        relay_edges.push(RelayEdge::new(RelayEdgeConfig {
            kind: EdgeKind::Input,
            from: None,
            to: Some(0),
            from_name: "stdin".to_string(),
            to_name: stages[0].spec.display_name.clone(),
            ingress_read: external_stdin,
            egress_write,
            ingress_capacity_bytes: 0,
            egress_capacity_bytes: boundary.capacity_bytes,
            target_capacity_bytes: boundary.target_capacity_bytes,
            automatic_capacity: boundary.automatic_capacity,
            metric_demand,
            started_at: stages[0].started_at,
        }));
    }
    for (index, mut pipe) in pipes.into_iter().enumerate() {
        let ingress_read = pipe
            .ingress_read
            .take()
            .ok_or_else(|| Error::Invariant("relay edge missing ingress read end".to_string()))?;
        let egress_write = pipe
            .egress_write
            .take()
            .ok_or_else(|| Error::Invariant("relay edge missing egress write end".to_string()))?;
        relay_edges.push(RelayEdge::new(RelayEdgeConfig {
            kind: EdgeKind::Internal,
            from: Some(index),
            to: Some(index + 1),
            from_name: stages[index].spec.display_name.clone(),
            to_name: stages[index + 1].spec.display_name.clone(),
            ingress_read,
            egress_write,
            ingress_capacity_bytes: pipe.ingress_capacity_bytes,
            egress_capacity_bytes: pipe.egress_capacity_bytes,
            target_capacity_bytes: pipe.target_capacity_bytes,
            automatic_capacity: pipe.automatic_capacity,
            metric_demand,
            // A producer may fill ingress before later stages and the reactor finish initialization.
            // Starting the clock here keeps that real interval in short-run averages.
            started_at: stages[index].started_at,
        }));
    }
    if let Some((external_stdout, mut boundary)) = external_output {
        let last = stages.len() - 1;
        let ingress_read = boundary.read.take().ok_or_else(|| {
            Error::Invariant("external output edge missing ingress read end".to_string())
        })?;
        relay_edges.push(RelayEdge::new(RelayEdgeConfig {
            kind: EdgeKind::Output,
            from: Some(last),
            to: None,
            from_name: stages[last].spec.display_name.clone(),
            to_name: "stdout".to_string(),
            ingress_read,
            egress_write: external_stdout,
            ingress_capacity_bytes: boundary.capacity_bytes,
            egress_capacity_bytes: 0,
            target_capacity_bytes: boundary.target_capacity_bytes,
            automatic_capacity: boundary.automatic_capacity,
            metric_demand,
            started_at: stages[last].started_at,
        }));
    }

    Ok(relay_edges)
}

fn supervise_relays(
    now: Instant,
    roots_done: Option<Instant>,
    shutdown: &Cell<ShutdownState>,
    groups: &[ProcessGroupTarget],
    workers: &[RelayWorker],
    snapshots: &[RelayStats],
) -> ReactorControl {
    if let ShutdownState::Grace { signal, started_at } = shutdown.get() {
        if now.duration_since(started_at) >= SHUTDOWN_GRACE {
            kill_process_groups(groups);
            shutdown.set(ShutdownState::Killing {
                signal,
                started_at,
                escalated_at: now,
            });
        }
    }
    let kill_expired = matches!(
        shutdown.get(),
        ShutdownState::Killing { escalated_at, .. }
            if now.duration_since(escalated_at) >= POST_KILL_DRAIN_GRACE
    );
    if kill_expired
        || snapshots
            .iter()
            .any(|edge| edge.completion == Some(EdgeCompletion::Failed))
    {
        for worker in workers {
            worker.cancel();
        }
        return ReactorControl::Stop;
    }

    let Some(completed_at) = roots_done else {
        return ReactorControl::Continue;
    };
    if snapshots.iter().all(|edge| edge.completion.is_some()) {
        return ReactorControl::Stop;
    }

    // A detached descendant may keep a stage pipe open.
    // The external reader, however, can legitimately drain stdout long after the last stage exits.
    // Keep servicing signals until that worker reports EOF or a closed reader.
    if matches!(shutdown.get(), ShutdownState::Running)
        && now.duration_since(completed_at) >= POST_ROOT_DRAIN_GRACE
    {
        for (worker, edge) in workers.iter().zip(snapshots) {
            if edge.kind != EdgeKind::Output && edge.completion.is_none() {
                worker.cancel();
            }
        }
    }
    ReactorControl::Continue
}

/// Join before deciding whether cancellation actually interrupted a relay.
/// An edge can reach EOF between the reactor snapshot and its cancel request.
fn join_relays(
    workers: Vec<RelayWorker>,
    shutdown: ShutdownState,
) -> (Vec<RelayStats>, Option<Error>) {
    let mut stats = Vec::with_capacity(workers.len());
    let mut failure = None;
    for worker in workers {
        let outcome = worker.join();
        stats.push(outcome.stats);
        failure = failure.or(outcome.error);
    }
    if failure.is_none()
        && shutdown.signal().is_none()
        && stats
            .iter()
            .any(|edge| edge.completion == Some(EdgeCompletion::Cancelled))
    {
        failure = Some(Error::Reactor {
            context: "incomplete pipeline drain",
            source: std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "relay remained open after all stages exited",
            ),
        });
    }
    (stats, failure)
}

fn write_live_trace(
    trace: &mut PreparedTrace,
    elapsed: Duration,
    stages: &[RunningStage],
    samples: &[metrics::StageCpuSample],
    relays: &[RelayStats],
) -> std::io::Result<()> {
    let entries = stages
        .iter()
        .enumerate()
        .map(|(index, stage)| {
            let sample = samples.get(index).copied().unwrap_or_default();
            TraceStage {
                index,
                display_name: &stage.spec.display_name,
                cpu_time_ns: sample.cumulative_ns,
                live_cpu_percent: sample.live_percent,
                process_state: sample.process_state.map(report::process_state_name),
                running: sample.running,
            }
        })
        .collect::<Vec<_>>();
    trace.write_snapshot(elapsed, &entries, relays)
}

fn render_interval(refresh_hz: Option<f64>) -> Result<Duration> {
    let hz = refresh_hz.unwrap_or(DEFAULT_RENDER_REFRESH_HZ);
    if !hz.is_finite() || hz <= 0.0 || hz > MAX_RENDER_REFRESH_HZ {
        return Err(Error::Cli(format!(
            "pipeglass: --refresh must be a positive value up to {MAX_RENDER_REFRESH_HZ} Hz"
        )));
    }

    // `hz` can be finite while its reciprocal exceeds Duration's range.
    // The checked conversion turns that adversarial CLI input into a normal error.
    Duration::try_from_secs_f64(1.0 / hz).map_err(|_| {
        Error::Cli("pipeglass: --refresh is too small to represent as a timer interval".to_string())
    })
}

fn prepare_requested_report(
    path: Option<&std::path::Path>,
) -> Result<Option<report::PreparedReport>> {
    path.map(|path| {
        report::prepare_report(path).map_err(|source| Error::Report {
            path: path.to_path_buf(),
            source,
        })
    })
    .transpose()
}

fn write_requested_report(
    prepared: Option<report::PreparedReport>,
    input: report::ReportInput<'_>,
) -> Result<()> {
    let Some(prepared) = prepared else {
        return Ok(());
    };
    let path = prepared.destination().to_path_buf();
    prepared
        .write(input)
        .map_err(|source| Error::Report { path, source })
}

fn prepare_requested_trace(path: Option<&std::path::Path>) -> Result<Option<PreparedTrace>> {
    path.map(|path| {
        PreparedTrace::prepare(path).map_err(|source| Error::Trace {
            path: path.to_path_buf(),
            source,
        })
    })
    .transpose()
}

fn finish_requested_trace(
    prepared: Option<PreparedTrace>,
    prior_error: Option<std::io::Error>,
    report: &report::ReportInput<'_>,
    cpu_samples: &[metrics::StageCpuSample],
) -> Result<()> {
    let Some(mut trace) = prepared else {
        return Ok(());
    };
    let path = trace.destination().to_path_buf();
    if let Some(source) = prior_error {
        return Err(Error::Trace { path, source });
    }
    let trace_stages = report
        .stages
        .iter()
        .enumerate()
        .map(|(index, stage)| TraceStage {
            index: stage.index,
            display_name: &stage.display_name,
            cpu_time_ns: stage.cpu_time_ns,
            live_cpu_percent: cpu_samples.get(index).and_then(|s| s.live_percent),
            process_state: stage.last_process_state.map(report::process_state_name),
            running: false,
        })
        .collect::<Vec<_>>();
    trace
        .write_snapshot(report.elapsed, &trace_stages, report.relays)
        .and_then(|()| trace.finish())
        .map_err(|source| Error::Trace { path, source })
}

fn render_edges(
    relays: &[RelayStats],
    live: bool,
) -> (Vec<RenderEdge>, Option<RenderEdge>, Option<RenderEdge>) {
    let mut external_input_edge = None;
    let mut external_output_edge = None;
    let mut internal_edges = Vec::with_capacity(relays.len());
    for relay in relays {
        let rendered = render_edge_from_stats(relay, live);
        match relay.kind {
            EdgeKind::Input => external_input_edge = Some(rendered),
            EdgeKind::Internal => internal_edges.push(rendered),
            EdgeKind::Output => external_output_edge = Some(rendered),
        }
    }

    (internal_edges, external_input_edge, external_output_edge)
}

fn render_edge_from_stats(relay: &RelayStats, live: bool) -> RenderEdge {
    RenderEdge {
        bytes: relay.bytes,
        rate_bytes_per_second: if live {
            relay.live_bytes_per_second
        } else if relay.active_duration < MIN_DISPLAY_RATE_DURATION {
            None
        } else {
            Some(relay.bytes as f64 / relay.active_duration.as_secs_f64())
        },
        peak_bytes_per_second: relay.peak_window_bytes_per_second,
        pressure_ratio: if live {
            relay.live_pressure_ratio
        } else {
            relay.pressure_ratio
        },
        starvation_ratio: if live {
            relay.live_starvation_ratio
        } else {
            relay.starvation_ratio
        },
        occupancy_ratio: relay.occupancy_ratio,
        buffer_capacity_bytes: relay.capacity_bytes,
        buffer_target_bytes: relay.target_capacity_bytes,
        automatic_capacity: relay.automatic_capacity,
        state: render_edge_state(relay.completion),
    }
}

#[allow(clippy::too_many_arguments)]
fn live_render_model(
    stages: &[RunningStage],
    stage_observations: &[Option<StageObservation>],
    relays: &[RelayStats],
    cpu_samples: &[metrics::StageCpuSample],
    elapsed: std::time::Duration,
    now: Instant,
    pipefail: bool,
    termination_signal: Option<libc::c_int>,
) -> RenderModel {
    let (internal_edges, external_input_edge, external_output_edge) = render_edges(relays, true);
    RenderModel {
        stages: stages
            .iter()
            .enumerate()
            .map(|(index, stage)| {
                let observation = stage_observations.get(index).copied().flatten();
                RenderStage {
                    name: stage.spec.display_name.clone(),
                    exit: observation.map_or(RenderExit::Running, |observation| {
                        render_observed_exit(observation.exit)
                    }),
                    cpu_percent: cpu_samples
                        .get(index)
                        .and_then(|sample| sample.live_percent),
                    elapsed: Some(
                        observation
                            .map_or(now, |observation| observation.observed_at)
                            .saturating_duration_since(stage.started_at),
                    ),
                    process_state: cpu_samples
                        .get(index)
                        .and_then(|sample| sample.process_state)
                        .map(render_process_state),
                }
            })
            .collect(),
        edges: internal_edges,
        external_input_edge,
        external_output_edge,
        elapsed,
        live: true,
        pipefail,
        termination_signal,
        failure_detail: None,
        focus_edge: None,
        annotation_visibility: None,
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ProcessGroupTarget {
    pgid: u32,
    exclude_pid: Option<u32>,
    group_signal_safe: bool,
    root_pids: Vec<u32>,
}

fn process_group_targets(stages: &[RunningStage], supervisor_pid: u32) -> Vec<ProcessGroupTarget> {
    let mut targets: Vec<ProcessGroupTarget> = Vec::new();
    for stage in stages {
        let exclude_pid = stage.shares_supervisor_group.then_some(supervisor_pid);
        if let Some(target) = targets.iter_mut().find(|target| {
            target.pgid == stage.pgid
                && target.exclude_pid == exclude_pid
                && target.group_signal_safe == stage.group_signal_safe
        }) {
            target.root_pids.push(stage.child.id());
        } else {
            targets.push(ProcessGroupTarget {
                pgid: stage.pgid,
                exclude_pid,
                group_signal_safe: stage.group_signal_safe,
                root_pids: vec![stage.child.id()],
            });
        }
    }
    targets
}

fn signal_process_groups(
    process_groups: &[ProcessGroupTarget],
    signal: libc::c_int,
) -> std::io::Result<()> {
    let mut first_error = None;
    for target in process_groups {
        let result = if !target.group_signal_safe {
            // Never address an inherited, non-owned process group.
            // It may contain the invoking shell or sibling processes outside Pipeglass's scope.
            let mut first_root_error = None;
            for pid in &target.root_pids {
                if let Err(error) = linux::signal_process(*pid, signal) {
                    first_root_error.get_or_insert(error);
                }
            }
            first_root_error.map_or(Ok(()), Err)
        } else if target.exclude_pid.is_some() {
            linux::signal_process_group_members_except(target.pgid, target.exclude_pid, signal)
        } else {
            linux::signal_process_group(target.pgid, signal)
        };
        if let Err(error) = result {
            // Procfs can disappear after startup validation.
            // Direct root signalling keeps cancellation and rollback bounded if descendant enumeration later fails.
            for pid in &target.root_pids {
                let _ = linux::signal_process(*pid, signal);
            }
            if first_error.is_none() {
                first_error = Some(error);
            }
            continue;
        }

        // A stage may reorganize its job-control group after exec.
        // Signal the root separately only if it left the group to avoid duplicate delivery.
        for pid in &target.root_pids {
            if linux::process_group_for_pid(*pid)
                .ok()
                .flatten()
                .is_some_and(|current_pgid| current_pgid != target.pgid)
            {
                let _ = linux::signal_process(*pid, signal);
            }
        }
    }
    first_error.map_or(Ok(()), Err)
}

fn forward_supervisor_signal(event: linux::SignalEvent, process_groups: &[ProcessGroupTarget]) {
    for target in process_groups {
        // Terminal-generated signals already reach every shared foreground-group member.
        // Forwarding again could run a stage handler twice.
        if target.exclude_pid.is_some() && event.sender_pid == 0 {
            continue;
        }
        let _ = signal_process_groups(std::slice::from_ref(target), event.signal);
    }
}

fn kill_process_groups(process_groups: &[ProcessGroupTarget]) {
    let _ = signal_process_groups(process_groups, libc::SIGKILL);
    // SIGKILL has no user handler, making direct root delivery safe even if the root remains in its group.
    // This closes a `setsid` race between procfs lookup and group signalling.
    for target in process_groups {
        for pid in &target.root_pids {
            let _ = linux::signal_process(*pid, libc::SIGKILL);
        }
    }
}

fn process_groups_empty(process_groups: &[ProcessGroupTarget]) -> bool {
    process_groups.iter().all(|target| {
        if target.group_signal_safe {
            let empty = if target.exclude_pid.is_none() {
                // Owned child-only groups never contain Pipeglass.
                // Signal zero is an O(1) kernel existence check and avoids rescanning all procfs entries every 10 ms during bounded shutdown.
                linux::process_group_exists(target.pgid).map(|exists| !exists)
            } else {
                // A shared foreground group always contains the supervisor, so only explicit member enumeration can exclude it honestly.
                linux::process_group_members(target.pgid, target.exclude_pid)
                    .map(|members| members.is_empty())
            };
            empty
                // If the cleanup probe fails, allow the full grace period.
                .unwrap_or(false)
        } else {
            // Once direct roots are reaped, no owned descendant boundary remains in an inherited group.
            // Treat it as outside the supervisor's kill scope.
            true
        }
    })
}

fn finish_cancelled_groups(
    process_groups: &[ProcessGroupTarget],
    shutdown_started_at: Instant,
    already_escalated: bool,
) {
    if process_groups_empty(process_groups) {
        return;
    }

    let deadline = shutdown_started_at + SHUTDOWN_GRACE;
    if !already_escalated {
        while Instant::now() < deadline {
            if process_groups_empty(process_groups) {
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
        kill_process_groups(process_groups);
    }

    // SIGKILL delivery is asynchronous.
    // A short bounded verification avoids returning while an immediately visible descendant remains alive.
    let verification_deadline = Instant::now() + Duration::from_millis(250);
    while Instant::now() < verification_deadline && !process_groups_empty(process_groups) {
        thread::sleep(Duration::from_millis(5));
    }
}

/// Own every spawned stage until normal waiting begins.
///
/// This closes the startup hole where a `?` after the first spawn could otherwise leave an unsupervised process.
struct RunningStages {
    stages: Vec<RunningStage>,
    cleanup_on_drop: bool,
}

impl RunningStages {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            stages: Vec::with_capacity(capacity),
            cleanup_on_drop: true,
        }
    }

    fn take(&mut self) -> Vec<RunningStage> {
        self.cleanup_on_drop = false;
        std::mem::take(&mut self.stages)
    }
}

impl Drop for RunningStages {
    fn drop(&mut self) {
        if self.cleanup_on_drop {
            rollback_stages(&mut self.stages);
        }
    }
}

/// Four pipe ends for one logical edge before spawning consumes child-only ends.
struct EdgePipes {
    ingress_read: Option<OwnedFd>,
    ingress_write: Option<OwnedFd>,
    egress_read: Option<OwnedFd>,
    egress_write: Option<OwnedFd>,
    ingress_capacity_bytes: usize,
    egress_capacity_bytes: usize,
    target_capacity_bytes: usize,
    automatic_capacity: bool,
}

/// Resolved logical capacity shared by every edge in a pipeline.
#[derive(Copy, Clone)]
struct BufferPlan {
    target_total: usize,
    explicit: bool,
}

impl EdgePipes {
    fn create(plan: BufferPlan) -> Result<Self> {
        let (ingress_read, ingress_write) =
            linux::pipe_cloexec().map_err(|source| Error::CreatePipe { source })?;
        let (egress_read, egress_write) =
            linux::pipe_cloexec().map_err(|source| Error::CreatePipe { source })?;

        let default_ingress = linux::pipe_size(ingress_read.as_fd())
            .map_err(|source| Error::PipeCapacity { source })?;
        let default_egress = linux::pipe_size(egress_write.as_fd())
            .map_err(|source| Error::PipeCapacity { source })?;
        let first_half = plan.target_total / 2;
        let second_half = plan.target_total.saturating_sub(first_half);

        let ingress_capacity = resize_or_keep(
            ingress_read.as_fd(),
            default_ingress,
            first_half.max(1),
            plan.explicit,
        )?;
        let egress_capacity = resize_or_keep(
            egress_write.as_fd(),
            default_egress,
            second_half.max(1),
            plan.explicit,
        )?;
        let actual_total = ingress_capacity.saturating_add(egress_capacity);
        if plan.explicit && actual_total != plan.target_total {
            return Err(Error::BufferSizeMismatch {
                requested: plan.target_total,
                actual: actual_total,
            });
        }

        Ok(Self {
            ingress_read: Some(ingress_read),
            ingress_write: Some(ingress_write),
            egress_read: Some(egress_read),
            egress_write: Some(egress_write),
            ingress_capacity_bytes: ingress_capacity,
            egress_capacity_bytes: egress_capacity,
            target_capacity_bytes: plan.target_total,
            automatic_capacity: !plan.explicit,
        })
    }
}

/// Single pipe for an observed external boundary edge.
struct BoundaryPipe {
    read: Option<OwnedFd>,
    write: Option<OwnedFd>,
    capacity_bytes: usize,
    target_capacity_bytes: usize,
    automatic_capacity: bool,
}

impl BoundaryPipe {
    fn create(plan: BufferPlan) -> Result<Self> {
        let (read, write) = linux::pipe_cloexec().map_err(|source| Error::CreatePipe { source })?;
        let default_capacity =
            linux::pipe_size(read.as_fd()).map_err(|source| Error::PipeCapacity { source })?;
        let actual = resize_or_keep(
            read.as_fd(),
            default_capacity,
            plan.target_total.max(1),
            plan.explicit,
        )?;
        if plan.explicit && actual != plan.target_total {
            return Err(Error::BufferSizeMismatch {
                requested: plan.target_total,
                actual,
            });
        }
        Ok(Self {
            read: Some(read),
            write: Some(write),
            capacity_bytes: actual,
            target_capacity_bytes: plan.target_total,
            automatic_capacity: !plan.explicit,
        })
    }
}

fn resolve_buffer_plan(buffer_size: BufferSize) -> Result<BufferPlan> {
    match buffer_size {
        BufferSize::Auto => {
            // Measure one ordinary pipe before creating edges.
            // Reusing the target keeps quota fluctuations from assigning different policies to otherwise identical edges.
            let (ordinary_read, ordinary_write) =
                linux::pipe_cloexec().map_err(|source| Error::CreatePipe { source })?;
            let target_total = linux::pipe_size(ordinary_read.as_fd())
                .map_err(|source| Error::PipeCapacity { source })?
                .max(1);
            drop(ordinary_read);
            drop(ordinary_write);
            Ok(BufferPlan {
                target_total,
                explicit: false,
            })
        }
        BufferSize::Bytes(target_total) => Ok(BufferPlan {
            target_total,
            explicit: true,
        }),
    }
}

fn create_edges(stage_count: usize, plan: BufferPlan) -> Result<Vec<EdgePipes>> {
    (0..stage_count.saturating_sub(1))
        .map(|_| EdgePipes::create(plan))
        .collect()
}

fn resize_or_keep(
    fd: std::os::fd::BorrowedFd<'_>,
    current: usize,
    target: usize,
    explicit: bool,
) -> Result<usize> {
    match linux::set_pipe_size(fd, target) {
        Ok(actual) => Ok(actual),
        Err(_source) if !explicit => Ok(current),
        Err(source) => Err(Error::ResizePipe {
            from: current,
            to: target,
            source,
        }),
    }
}

fn terminate_stages(stages: &mut [RunningStage]) {
    // Signal every group before waiting so one stubborn stage cannot delay the rest.
    let process_groups = process_group_targets(stages, std::process::id());
    let _ = signal_process_groups(&process_groups, libc::SIGTERM);

    let deadline = Instant::now() + SHUTDOWN_GRACE;
    while Instant::now() < deadline {
        // Observe without reaping so `wait_stages` can still collect `wait4` rusage.
        let mut all_exited = true;
        for stage in stages.iter() {
            let exited = linux::observe_child_exit(stage.child.id())
                .is_ok_and(|obs| obs != linux::ChildExitObservation::Running);
            all_exited &= exited;
        }
        if all_exited && process_groups_empty(&process_groups) {
            return;
        }
        thread::sleep(Duration::from_millis(10));
    }

    // Escalate groups independently of root state because an exited root may have left a SIGTERM-ignoring descendant.
    kill_process_groups(&process_groups);
}

fn rollback_stages(stages: &mut [RunningStage]) {
    terminate_stages(stages);
    for stage in stages.iter() {
        let _ = linux::wait4_child(stage.child.id());
    }
}

fn wait_stage(
    stage: RunningStage,
    cpu_sample: metrics::StageCpuSample,
    cgroup_memory_peak: Option<u64>,
    observed_at: Option<Instant>,
    stderr_tails: &[StderrTail],
) -> Result<StageResult> {
    let reaped = match linux::wait4_child(stage.child.id()) {
        Ok(reaped) => reaped,
        Err(source) => {
            // Wait normally succeeds after observed exit.
            // If the kernel still rejects it, perform final best-effort cleanup and preserve the original error.
            let target = ProcessGroupTarget {
                pgid: stage.pgid,
                exclude_pid: stage.shares_supervisor_group.then_some(std::process::id()),
                group_signal_safe: stage.group_signal_safe,
                root_pids: vec![stage.child.id()],
            };
            kill_process_groups(std::slice::from_ref(&target));
            let _ = linux::wait4_child(stage.child.id());
            return Err(Error::WaitStage {
                index: stage.index.saturating_add(1),
                command: stage.spec.command_for_error(),
                source,
            });
        }
    };

    let rusage_cpu_ns = reaped
        .rusage
        .user_time_ns
        .saturating_add(reaped.rusage.system_time_ns);
    let cpu_time_ns = match cpu_sample.scope {
        metrics::CpuAccountingScope::CgroupV2 => {
            Some(cpu_sample.cumulative_ns.unwrap_or(0).max(rusage_cpu_ns))
        }
        metrics::CpuAccountingScope::StageRoot => Some(rusage_cpu_ns),
    };
    let max_rss_bytes = Some(
        cgroup_memory_peak.map_or(reaped.rusage.max_rss_bytes, |cg| {
            cg.max(reaped.rusage.max_rss_bytes)
        }),
    );
    let exit = stage_exit_from_observation(reaped.exit);
    let stderr_tail = if exit.success() {
        None
    } else {
        stderr_tails
            .iter()
            .find(|tail| tail.stage_index == stage.index && !tail.bytes.is_empty())
            .map(|tail| sanitize_stderr_tail(&String::from_utf8_lossy(&tail.bytes)))
            .filter(|text| !text.is_empty())
    };

    Ok(StageResult {
        index: stage.index,
        argv: crate::spawn::argv_for_report(&stage.spec.argv),
        argv_bytes_hex: crate::spawn::argv_bytes_hex_for_report(&stage.spec.argv),
        display_name: stage.spec.display_name,
        pid: stage.child.id(),
        cpu_time_ns,
        max_rss_bytes,
        voluntary_context_switches: Some(reaped.rusage.voluntary_context_switches),
        involuntary_context_switches: Some(reaped.rusage.involuntary_context_switches),
        cpu_accounting_scope: cpu_sample.scope,
        last_process_state: cpu_sample.process_state,
        elapsed: observed_at
            .unwrap_or_else(Instant::now)
            .saturating_duration_since(stage.started_at),
        exit,
        stderr_tail,
    })
}

fn wait_stages(
    stages: Vec<RunningStage>,
    cpu_samples: &[metrics::StageCpuSample],
    memory_peaks: Vec<Option<u64>>,
    observed_at: Vec<Option<Instant>>,
    stderr_tails: &[StderrTail],
) -> Result<Vec<StageResult>> {
    let mut pending = stages
        .into_iter()
        .zip(cpu_samples.iter().copied())
        .zip(memory_peaks)
        .zip(observed_at);
    let mut results = Vec::new();

    while let Some((((stage, cpu_sample), memory_peak), observed_at)) = pending.next() {
        match wait_stage(stage, cpu_sample, memory_peak, observed_at, stderr_tails) {
            Ok(result) => results.push(result),
            Err(error) => {
                let mut remaining = pending
                    .map(|(((stage, _), _), _)| stage)
                    .collect::<Vec<_>>();
                rollback_stages(&mut remaining);
                return Err(error);
            }
        }
    }
    Ok(results)
}

fn stage_exit_from_observation(exit: linux::ChildExitObservation) -> StageExit {
    match exit {
        linux::ChildExitObservation::Code(code) => StageExit::Code(code),
        linux::ChildExitObservation::Signal(signal) => StageExit::Signal(signal),
        linux::ChildExitObservation::Running | linux::ChildExitObservation::Other => {
            StageExit::Other
        }
    }
}

/// Select a shell-like pipefail status for the full pipeline.
pub fn select_exit_code(stages: &[StageResult], pipefail: bool) -> i32 {
    if !pipefail {
        return stages.last().map_or(1, |stage| stage.exit.policy_code());
    }

    stages
        .iter()
        .rev()
        .find(|stage| !stage.exit.success())
        .map_or(0, |stage| stage.exit.policy_code())
}

fn render_model(
    stages: &[StageResult],
    relays: &[RelayStats],
    cpu_samples: &[metrics::StageCpuSample],
    elapsed: std::time::Duration,
    pipefail: bool,
    failure_detail: Option<String>,
    termination_signal: Option<libc::c_int>,
) -> RenderModel {
    let (internal_edges, external_input_edge, external_output_edge) = render_edges(relays, false);
    RenderModel {
        stages: stages
            .iter()
            .enumerate()
            .map(|(index, stage)| RenderStage {
                name: stage.display_name.clone(),
                exit: render_exit(&stage.exit),
                cpu_percent: cpu_samples
                    .get(index)
                    .and_then(|sample| sample.live_percent),
                elapsed: Some(stage.elapsed),
                process_state: stage.last_process_state.map(render_process_state),
            })
            .collect(),
        edges: internal_edges,
        external_input_edge,
        external_output_edge,
        elapsed,
        live: false,
        pipefail,
        termination_signal,
        failure_detail,
        focus_edge: None,
        annotation_visibility: None,
    }
}

fn failure_detail(stages: &[StageResult], tails: &[StderrTail]) -> Option<String> {
    let failed_index = stages
        .iter()
        .rev()
        .find(|stage| !stage.exit.success())
        .map(|stage| stage.index)?;
    let tail = tails.iter().find(|tail| tail.stage_index == failed_index)?;
    let text = String::from_utf8_lossy(&tail.bytes);

    // The full diagnostic has already reached stderr, so show only the last nonempty line.
    text.lines()
        .rev()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .map(sanitize_failure_detail)
}

fn sanitize_failure_detail(line: &str) -> String {
    sanitize_stderr_text(line, false)
}

fn sanitize_stderr_tail(text: &str) -> String {
    sanitize_stderr_text(text, true)
}

fn sanitize_stderr_text(text: &str, preserve_newlines: bool) -> String {
    #[derive(Copy, Clone)]
    enum EscapeState {
        Text,
        Escape,
        Csi,
        Osc,
        OscEscape,
    }

    let mut state = EscapeState::Text;
    let mut output = String::new();
    for character in text.chars() {
        state = match state {
            EscapeState::Text if character == '\u{1b}' => EscapeState::Escape,
            EscapeState::Text => {
                if character == '\t' {
                    output.push(' ');
                } else if (preserve_newlines && character == '\n')
                    || !crate::cli::unsafe_display_control(character)
                {
                    output.push(character);
                }
                EscapeState::Text
            }
            EscapeState::Escape if character == '[' => EscapeState::Csi,
            EscapeState::Escape if character == ']' => EscapeState::Osc,
            EscapeState::Escape => EscapeState::Text,
            EscapeState::Csi if ('@'..='~').contains(&character) => EscapeState::Text,
            EscapeState::Csi => EscapeState::Csi,
            EscapeState::Osc if character == '\u{7}' => EscapeState::Text,
            EscapeState::Osc if character == '\u{1b}' => EscapeState::OscEscape,
            EscapeState::OscEscape if character == '\\' => EscapeState::Text,
            EscapeState::Osc | EscapeState::OscEscape => EscapeState::Osc,
        };
    }
    output
}

fn render_exit(exit: &StageExit) -> RenderExit {
    match exit {
        StageExit::Code(0) => RenderExit::Success,
        StageExit::Code(code) => RenderExit::Code(*code),
        StageExit::Signal(signal) => RenderExit::Signal(*signal),
        StageExit::Other => RenderExit::Other,
    }
}

fn render_observed_exit(exit: linux::ChildExitObservation) -> RenderExit {
    match exit {
        linux::ChildExitObservation::Running => RenderExit::Running,
        linux::ChildExitObservation::Code(0) => RenderExit::Success,
        linux::ChildExitObservation::Code(code) => RenderExit::Code(code),
        linux::ChildExitObservation::Signal(signal) => RenderExit::Signal(signal),
        linux::ChildExitObservation::Other => RenderExit::Other,
    }
}

fn render_edge_state(completion: Option<EdgeCompletion>) -> RenderEdgeState {
    match completion {
        None => RenderEdgeState::Open,
        Some(EdgeCompletion::ProducerEof) => RenderEdgeState::ProducerEof,
        Some(EdgeCompletion::ConsumerClosed) => RenderEdgeState::ConsumerClosed,
        Some(EdgeCompletion::Cancelled) => RenderEdgeState::Cancelled,
        Some(EdgeCompletion::Failed) => RenderEdgeState::Failed,
    }
}

fn render_process_state(state: metrics::ProcessState) -> RenderProcessState {
    match state {
        metrics::ProcessState::Running => RenderProcessState::Running,
        metrics::ProcessState::Sleeping => RenderProcessState::Sleeping,
        metrics::ProcessState::Uninterruptible => RenderProcessState::Uninterruptible,
        metrics::ProcessState::Stopped => RenderProcessState::Stopped,
        metrics::ProcessState::Zombie | metrics::ProcessState::Other(_) => {
            RenderProcessState::Other
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{os::unix::process::CommandExt, process::Command};

    use super::*;

    fn stage(index: usize, exit: StageExit) -> StageResult {
        StageResult {
            index,
            argv: vec!["cmd".to_string()],
            argv_bytes_hex: None,
            display_name: "cmd".to_string(),
            pid: 1,
            cpu_time_ns: Some(0),
            max_rss_bytes: Some(0),
            voluntary_context_switches: Some(0),
            involuntary_context_switches: Some(0),
            cpu_accounting_scope: metrics::CpuAccountingScope::StageRoot,
            last_process_state: Some(metrics::ProcessState::Running),
            elapsed: Duration::ZERO,
            exit,
            stderr_tail: None,
        }
    }

    #[test]
    fn pipefail_returns_rightmost_non_zero_status() {
        // Pipefail takes its command status from the rightmost failing stage.
        let stages = vec![stage(0, StageExit::Code(7)), stage(1, StageExit::Code(3))];
        assert_eq!(select_exit_code(&stages, true), 3);
    }

    #[test]
    fn no_pipefail_returns_final_stage_status() {
        // Without pipefail, ordinary shell behavior follows the final stage.
        let stages = vec![stage(0, StageExit::Code(7)), stage(1, StageExit::Code(0))];
        assert_eq!(select_exit_code(&stages, false), 0);
    }

    #[test]
    fn signal_exit_uses_shell_convention() {
        // Signal mapping is part of the documented command-exit contract.
        let stages = vec![
            stage(0, StageExit::Signal(13)),
            stage(1, StageExit::Code(0)),
        ];
        assert_eq!(select_exit_code(&stages, true), 141);
    }

    #[test]
    fn render_interval_defaults_to_ten_hertz() -> Result<()> {
        // The default live cadence matches the product target without requiring explicit animation tuning.
        assert_eq!(render_interval(None)?, Duration::from_millis(100));
        Ok(())
    }

    #[test]
    fn render_interval_rejects_busy_refresh_rates() {
        // Excessive redraw rates waste terminal and control-plane time without improving the independently sampled metrics.
        assert!(render_interval(Some(61.0)).is_err());
        assert!(render_interval(Some(0.0)).is_err());
        assert!(render_interval(Some(1e-300)).is_err());
    }

    #[test]
    fn failure_detail_removes_terminal_control_characters() {
        // Child stderr is forwarded byte-for-byte.
        // The separate summary sanitizes its bounded tail so cursor controls are never replayed.
        assert_eq!(
            sanitize_failure_detail("\u{1b}[2Jparse\t\u{202e}error\u{7}"),
            "parse error"
        );
    }

    #[test]
    fn stderr_tail_preserves_newlines_while_stripping_terminal_controls() {
        let input =
            "\u{1b}[31mfirst\u{1b}[0m line\r\n\u{1b}]0;title\u{7}second\t\u{202e}line\nthird\x07";
        assert_eq!(
            sanitize_stderr_tail(input),
            "first line\nsecond line\nthird"
        );
    }

    #[test]
    fn non_owned_group_signalling_targets_only_known_roots() -> std::io::Result<()> {
        // Two children share a group, but only the first is an owned stage root.
        // A group signal would also kill the unrelated wrapper in this terminal job.
        let mut root = Command::new("sleep").arg("30").process_group(0).spawn()?;
        let pgid = root.id();
        let pgid_i32 = i32::try_from(pgid).map_err(std::io::Error::other)?;
        let mut unrelated = Command::new("sleep")
            .arg("30")
            .process_group(pgid_i32)
            .spawn()?;
        let target = ProcessGroupTarget {
            pgid,
            exclude_pid: Some(std::process::id()),
            group_signal_safe: false,
            root_pids: vec![root.id()],
        };

        signal_process_groups(&[target], libc::SIGTERM)?;
        let deadline = Instant::now() + Duration::from_secs(1);
        while Instant::now() < deadline && root.try_wait()?.is_none() {
            thread::sleep(Duration::from_millis(5));
        }
        let root_exited = root.try_wait()?.is_some();
        let unrelated_exited = unrelated.try_wait()?.is_some();
        if !root_exited {
            let _ = root.kill();
        }
        if !unrelated_exited {
            let _ = unrelated.kill();
        }
        let _ = root.wait();
        let _ = unrelated.wait();

        assert!(root_exited, "known stage root did not receive SIGTERM");
        assert!(!unrelated_exited, "non-owned group member received SIGTERM");
        Ok(())
    }
}

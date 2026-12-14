//! Direct process spawning for pipeline stages.
//!
//! Stages execute their argv directly, without a shell.
//! Moving child-only pipe descriptors into `Stdio` prevents the parent from retaining a duplicate that could suppress EOF or EPIPE.

use std::{
    ffi::OsString,
    fmt::Write,
    os::{
        fd::{BorrowedFd, OwnedFd},
        unix::{ffi::OsStrExt, process::CommandExt},
    },
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use crate::{Error, Result, cli::StageSpec, platform::linux};

/// Running child and the immutable metadata used by diagnostics and reports.
pub struct RunningStage {
    pub index: usize,
    pub spec: StageSpec,
    pub started_at: Instant,
    pub child: Child,
    pub pgid: u32,
    pub shares_supervisor_group: bool,
    /// Group-wide signals are safe only for a process group created by Pipeglass or a terminal job group whose leader is Pipeglass itself.
    /// Merely sharing a tty does not prove that every group member belongs to this invocation.
    pub group_signal_safe: bool,
    pub pidfd: Option<OwnedFd>,
    pub stderr_read: Option<OwnedFd>,
}

/// Process-group placement derived from the supervisor's terminal context.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum StageProcessGroup {
    /// First stage leads the single child-only group for a non-terminal pipeline.
    OwnedLeader,
    /// Later stages join the group established by the first stage.
    OwnedMember { pgid: u32 },
    /// Terminal stages inherit Pipeglass's job-control group so tty reads retain the semantics selected by the invoking shell.
    InheritedJob {
        pgid: u32,
        supervisor_pid: u32,
        group_signal_safe: bool,
    },
}

/// Spawn a stage with optional stdin and stdout descriptors.
#[allow(clippy::too_many_arguments)]
pub fn spawn_stage(
    index: usize,
    spec: StageSpec,
    stdin: Option<OwnedFd>,
    stdout: Option<OwnedFd>,
    capture_stderr: bool,
    process_group: StageProcessGroup,
    child_signal_state: linux::ChildSignalState,
    pdeathsig: Option<(u32, libc::c_int)>,
    cgroup_procs_fd: Option<BorrowedFd<'_>>,
) -> Result<RunningStage> {
    let stderr_pipe = capture_stderr
        .then(|| {
            linux::pipe_cloexec().map_err(|source| Error::StderrPipe {
                index: index.saturating_add(1),
                command: spec.command_for_error(),
                source,
            })
        })
        .transpose()?;
    let mut command = Command::new(&spec.argv[0]);
    command.args(spec.argv.iter().skip(1));

    if let Some(fd) = stdin {
        command.stdin(Stdio::from(fd));
    }

    if let Some(fd) = stdout {
        command.stdout(Stdio::from(fd));
    }
    let stderr_read = stderr_pipe.map(|(stderr_read, stderr_write)| {
        // Moving the sole write-end owner into `Stdio` leaves no parent-side duplicate that could delay EOF after child exit.
        command.stderr(Stdio::from(stderr_write));
        stderr_read
    });

    // A pipeline is one Unix job, not one job per stage.
    // Non-terminal invocations create a child-only group led by the first stage.
    // Terminal invocations keep the group already assigned by the outer shell so background SIGTTIN/SIGTTOU behavior remains native.
    match process_group {
        StageProcessGroup::OwnedLeader => command.process_group(0),
        StageProcessGroup::OwnedMember { pgid } | StageProcessGroup::InheritedJob { pgid, .. } => {
            let pgid = i32::try_from(pgid).map_err(|_| {
                Error::Invariant("foreground process group does not fit pid_t".to_string())
            })?;
            command.process_group(pgid)
        }
    };

    // The Linux layer owns the unsafe post-fork boundary.
    // Its closure only uses async-signal-safe syscalls and restores the inherited state exactly.
    linux::configure_child_before_exec(
        &mut command,
        child_signal_state,
        pdeathsig,
        cgroup_procs_fd,
    )
    .map_err(|source| Error::SpawnStage {
        index: index.saturating_add(1),
        command: spec.command_for_error(),
        source,
    })?;

    // Sampling immediately before spawn is close enough for displayed stage duration and remains monotonic across wall-clock adjustments.
    let started_at = Instant::now();
    let mut child = command.spawn().map_err(|source| Error::SpawnStage {
        index: index.saturating_add(1),
        command: spec.command_for_error(),
        source,
    })?;
    let (pgid, shares_supervisor_group, group_signal_safe, excluded_pid) = match process_group {
        StageProcessGroup::OwnedLeader => (child.id(), false, true, None),
        StageProcessGroup::OwnedMember { pgid } => (pgid, false, true, None),
        StageProcessGroup::InheritedJob {
            pgid,
            supervisor_pid,
            group_signal_safe,
        } => (pgid, true, group_signal_safe, Some(supervisor_pid)),
    };

    let pidfd = match linux::pidfd_open(child.id()) {
        Ok(pidfd) => Some(pidfd),
        Err(source) if linux::pidfd_is_unavailable(&source) => {
            // Older kernels and some seccomp profiles reject `pidfd_open`.
            // The reactor then uses non-reaping `waitid` probes on SIGCHLD and timer events without weakening exit supervision.
            None
        }
        Err(source) => {
            // The process already exists, so an unexpected pidfd error becomes a startup failure.
            // Cleanup stays bounded in case the new program ignores SIGTERM.
            terminate_spawned_child(&mut child, pgid, excluded_pid, group_signal_safe);
            return Err(Error::PidfdOpen {
                index: index.saturating_add(1),
                command: spec.command_for_error(),
                source,
            });
        }
    };

    Ok(RunningStage {
        index,
        spec,
        started_at,
        child,
        pgid,
        shares_supervisor_group,
        group_signal_safe,
        pidfd,
        stderr_read,
    })
}

fn terminate_spawned_child(
    child: &mut Child,
    pgid: u32,
    exclude_pid: Option<u32>,
    group_signal_safe: bool,
) {
    const STARTUP_GRACE: Duration = Duration::from_secs(2);

    signal_group(
        child.id(),
        pgid,
        exclude_pid,
        group_signal_safe,
        libc::SIGTERM,
    );
    let deadline = Instant::now() + STARTUP_GRACE;
    while Instant::now() < deadline {
        let root_exited = matches!(child.try_wait(), Ok(Some(_)));
        let group_empty = if group_signal_safe {
            linux::process_group_members(pgid, exclude_pid)
                .map_or(root_exited, |members| members.is_empty())
        } else {
            // An inherited group may contain the invoking shell or wrapper.
            // Never enumerate it as though Pipeglass owned every member.
            root_exited
        };
        if root_exited && group_empty {
            return;
        }
        thread::sleep(Duration::from_millis(10));
    }

    // Startup cannot continue without a reliable exit source.
    // Escalation after the grace period bounds this fatal cleanup path.
    signal_group(
        child.id(),
        pgid,
        exclude_pid,
        group_signal_safe,
        libc::SIGKILL,
    );
    let _ = child.wait();
}

fn signal_group(
    root_pid: u32,
    pgid: u32,
    exclude_pid: Option<u32>,
    group_signal_safe: bool,
    signal: libc::c_int,
) {
    if !group_signal_safe {
        // Root-only delivery is deliberately narrower than risking an unrelated process in a group Pipeglass did not create.
        let _ = linux::signal_process(root_pid, signal);
    } else if exclude_pid.is_some() {
        let _ = linux::signal_process_group_members_except(pgid, exclude_pid, signal);
    } else {
        let _ = linux::signal_process_group(pgid, signal);
    }
}

/// Produce readable report argv after exec has consumed the original `OsString`s.
pub fn argv_for_report(argv: &[OsString]) -> Vec<String> {
    argv.iter()
        .map(|part| part.to_string_lossy().into_owned())
        .collect()
}

/// Preserve exact Linux argv bytes only when lossy UTF-8 would change them.
pub fn argv_bytes_hex_for_report(argv: &[OsString]) -> Option<Vec<String>> {
    if argv.iter().all(|part| part.to_str().is_some()) {
        return None;
    }

    Some(
        argv.iter()
            .map(|part| {
                let mut hex = String::with_capacity(part.len() * 2);
                for byte in part.as_bytes() {
                    write!(hex, "{byte:02x}").expect("writing to a String cannot fail");
                }
                hex
            })
            .collect(),
    )
}

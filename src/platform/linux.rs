//! Linux system calls and descriptor ownership.
//!
//! Validate special values such as PID zero before calling libc.
//!
//! Adopt new descriptors immediately and borrow existing ones only for the call.

use std::{
    fs::{self, OpenOptions},
    io,
    mem::MaybeUninit,
    os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd},
    os::unix::process::CommandExt,
    process::Command,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// Query terminal width in columns for a descriptor.
pub fn terminal_width(fd: BorrowedFd<'_>) -> io::Result<usize> {
    let mut size = MaybeUninit::<libc::winsize>::zeroed();

    // SAFETY: `size` is caller-owned writable `winsize` storage for the synchronous ioctl.
    // `TIOCGWINSZ` retains neither pointer nor fd, and `fd` remains borrowed from its Rust owner.
    let rc = unsafe { libc::ioctl(fd.as_raw_fd(), libc::TIOCGWINSZ, size.as_mut_ptr()) };
    if rc == -1 {
        return Err(io::Error::last_os_error());
    }

    // SAFETY: Successful `ioctl(TIOCGWINSZ)` initialized every byte of `size`, which is still owned by this stack frame.
    let size = unsafe { size.assume_init() };
    let columns = usize::from(size.ws_col);
    if columns == 0 {
        Err(io::Error::other("terminal reported zero columns"))
    } else {
        Ok(columns)
    }
}

/// Signals consumed synchronously by the supervisor.
pub const SUPERVISOR_SIGNALS: [libc::c_int; 8] = [
    libc::SIGINT,
    libc::SIGTERM,
    libc::SIGHUP,
    libc::SIGQUIT,
    libc::SIGTSTP,
    libc::SIGCONT,
    libc::SIGWINCH,
    libc::SIGCHLD,
];

fn signal_action(handler: libc::sighandler_t) -> io::Result<libc::sigaction> {
    // SAFETY: Zero initializes the scalar fields and null restorer of a Linux sigaction.
    // The handler and mask are set before the kernel reads this local value.
    let mut action = unsafe { std::mem::zeroed::<libc::sigaction>() };
    action.sa_sigaction = handler;
    // SAFETY: The mask is writable for this synchronous call and libc retains no pointer.
    if unsafe { libc::sigemptyset(&raw mut action.sa_mask) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(action)
}

/// Make supervisor writes report `EPIPE` instead of terminating Pipeglass.
///
/// Set the disposition explicitly so the relay does not depend on Rust startup behavior.
/// Direct stages reset SIGPIPE to default before exec.
pub fn ignore_sigpipe_for_supervisor() -> io::Result<()> {
    let action = signal_action(libc::SIG_IGN)?;
    // SAFETY: `action` is fully initialized and remains alive for this synchronous process-wide disposition update.
    // The kernel copies its value.
    if unsafe { libc::sigaction(libc::SIGPIPE, &raw const action, std::ptr::null_mut()) } == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

/// Guard restoring the SIGCHLD disposition inherited by Pipeglass.
///
/// A parent can exec Pipeglass with SIGCHLD ignored or `SA_NOCLDWAIT` set, causing Linux to reap stage roots automatically.
/// Use a waitable disposition until all children have been reaped.
pub struct SigchldDispositionGuard {
    previous: libc::sigaction,
    restored: bool,
}

impl SigchldDispositionGuard {
    /// Restore the exact action and flags present before Pipeglass startup.
    pub fn restore(&mut self) -> io::Result<()> {
        if self.restored {
            return Ok(());
        }

        // SAFETY: `normalize_sigchld` initialized the guard-owned `previous` action.
        // `sigaction` copies it synchronously, retains no pointer, and transfers no ownership before this stack borrow ends.
        let rc = unsafe {
            libc::sigaction(
                libc::SIGCHLD,
                &raw const self.previous,
                std::ptr::null_mut(),
            )
        };
        if rc == -1 {
            Err(io::Error::last_os_error())
        } else {
            self.restored = true;
            Ok(())
        }
    }
}

impl Drop for SigchldDispositionGuard {
    fn drop(&mut self) {
        let _ = self.restore();
    }
}

/// Make direct children waitable even after inheriting `SIGCHLD=SIG_IGN`.
pub fn normalize_sigchld() -> io::Result<SigchldDispositionGuard> {
    let action = signal_action(libc::SIG_DFL)?;
    let mut previous = MaybeUninit::<libc::sigaction>::uninit();
    // SAFETY: Both actions live on the stack until the call returns.
    // The kernel copies initialized `action`, fills `previous` and retains neither pointer.
    // This tool changes dispositions on one thread.
    let rc = unsafe { libc::sigaction(libc::SIGCHLD, &raw const action, previous.as_mut_ptr()) };
    if rc == -1 {
        Err(io::Error::last_os_error())
    } else {
        // SAFETY: Successful `sigaction` initialized the complete stack-owned `previous` value before this read.
        let previous = unsafe { previous.assume_init() };
        Ok(SigchldDispositionGuard {
            previous,
            restored: false,
        })
    }
}

/// Guard restoring the mask active before signalfd-based handling.
pub struct SignalMaskGuard {
    previous: libc::sigset_t,
    restored: bool,
}

/// Signal state installed for a directly executed stage.
///
/// The mask and inherited SIGCHLD action restore the caller's environment.
/// SIGPIPE deliberately returns to the ordinary command default before exec.
#[derive(Copy, Clone)]
pub struct ChildSignalState {
    mask: libc::sigset_t,
    sigchld: libc::sigaction,
    sigpipe: libc::sigaction,
}

impl SignalMaskGuard {
    /// Restore the old mask explicitly, keeping normal-exit errors separate from destructor best-effort cleanup.
    pub fn restore(&mut self) -> io::Result<()> {
        if self.restored {
            return Ok(());
        }

        // SAFETY: Guard construction initialized the guard-owned `previous` mask through `sigprocmask`.
        // `SIG_SETMASK` copies it synchronously into this thread, retains no pointer, and takes no Rust ownership.
        let rc = unsafe {
            libc::sigprocmask(
                libc::SIG_SETMASK,
                &raw const self.previous,
                std::ptr::null_mut(),
            )
        };
        if rc == -1 {
            Err(io::Error::last_os_error())
        } else {
            self.restored = true;
            Ok(())
        }
    }
}

impl Drop for SignalMaskGuard {
    fn drop(&mut self) {
        let _ = self.restore();
    }
}

/// Block supervisor-handled signals in this thread and retain its previous mask.
pub fn block_supervisor_signals() -> io::Result<SignalMaskGuard> {
    let set = supervisor_signal_set()?;
    let mut previous = MaybeUninit::<libc::sigset_t>::uninit();

    // SAFETY: `supervisor_signal_set` fully initialized stack-owned `set`, while `previous` is valid writable stack storage.
    // `sigprocmask` copies both during this call, affects only the calling thread, and retains no pointer.
    let rc = unsafe { libc::sigprocmask(libc::SIG_BLOCK, &raw const set, previous.as_mut_ptr()) };
    if rc == -1 {
        Err(io::Error::last_os_error())
    } else {
        // SAFETY: Successful `sigprocmask` initialized the complete stack-owned `previous` mask before this read.
        let previous = unsafe { previous.assume_init() };
        Ok(SignalMaskGuard {
            previous,
            restored: false,
        })
    }
}

/// Capture the child signal state after Pipeglass installs supervisor changes.
pub fn child_signal_state(
    mask: &SignalMaskGuard,
    sigchld: &SigchldDispositionGuard,
) -> io::Result<ChildSignalState> {
    Ok(ChildSignalState {
        mask: mask.previous,
        sigchld: sigchld.previous,
        sigpipe: signal_action(libc::SIG_DFL)?,
    })
}

/// Configure post-fork child signal state, optional cgroup v2 placement, and parent-death signal before `exec`.
///
/// Keep the owner of `cgroup_procs_fd` alive through `Command::spawn`.
pub fn configure_child_before_exec(
    command: &mut Command,
    state: ChildSignalState,
    pdeathsig: Option<(u32, libc::c_int)>,
    cgroup_procs_fd: Option<BorrowedFd<'_>>,
) -> io::Result<()> {
    let pdeathsig = match pdeathsig {
        Some((ppid, sig)) => Some((positive_pid(ppid, "parent pid")?, sig)),
        None => None,
    };
    let cgroup_procs_raw = cgroup_procs_fd.map(|fd| fd.as_raw_fd());

    // SAFETY: The post-fork closure performs no allocation, lock, formatting, or Rust destructor work.
    // It copies signal state and borrows the raw cgroup descriptor until spawn returns.
    // `child_post_fork_setup` calls only async-signal-safe syscalls before `exec`.
    unsafe {
        command.pre_exec(move || child_post_fork_setup(state, pdeathsig, cgroup_procs_raw));
    }
    Ok(())
}

fn child_post_fork_setup(
    state: ChildSignalState,
    pdeathsig: Option<(libc::pid_t, libc::c_int)>,
    cgroup_procs_fd: Option<libc::c_int>,
) -> io::Result<()> {
    restore_child_signal_state(state)?;

    if let Some(fd) = cgroup_procs_fd {
        // SAFETY: The child inherits a writable close-on-exec fd for `cgroup.procs`.
        // The parent owns the file until spawn returns.
        // `"0\n"` is static immutable storage for this async-signal-safe `write`.
        // Errors are ignored so optional cgroup placement never prevents stage execution.
        let _ = unsafe { libc::write(fd, b"0\n".as_ptr().cast(), 2) };
    }

    if let Some((expected_ppid, sig)) = pdeathsig {
        // SAFETY: This scalar-only request affects the calling child and retains no pointers.
        if unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, sig as libc::c_ulong, 0, 0, 0) } == -1 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `getppid` takes no pointers or descriptors.
        // Check for parent exit between fork and the signal request.
        if unsafe { libc::getppid() } != expected_ppid {
            // SAFETY: `sig` was supplied by the caller for immediate child termination when the parent vanished before `PR_SET_PDEATHSIG`.
            let _ = unsafe { libc::raise(sig) };
            return Err(io::Error::from_raw_os_error(libc::EPIPE));
        }
    }

    Ok(())
}

fn restore_child_signal_state(state: ChildSignalState) -> io::Result<()> {
    // SAFETY: `state.sigpipe` is a fully initialized action copied into the child-owned pre-exec closure.
    // `sigaction` reads it synchronously and keeps no pointer.
    // An ignored SIGPIPE would otherwise survive exec.
    let sigpipe = unsafe {
        libc::sigaction(
            libc::SIGPIPE,
            &raw const state.sigpipe,
            std::ptr::null_mut(),
        )
    };
    if sigpipe == -1 {
        return Err(io::Error::last_os_error());
    }

    // SAFETY: Parent `sigaction` initialized `state.sigchld`, now copied and owned by the child closure.
    // The call reads the action synchronously and retains no pointer.
    // Ignored SIGCHLD survives exec, so restore the original disposition here.
    let disposition = unsafe {
        libc::sigaction(
            libc::SIGCHLD,
            &raw const state.sigchld,
            std::ptr::null_mut(),
        )
    };
    if disposition == -1 {
        return Err(io::Error::last_os_error());
    }

    // SAFETY: `state.mask` is the initialized, child-closure-owned mask captured before signalfd blocking.
    // `SIG_SETMASK` copies it into the calling child thread and retains no pointer.
    // Restoring it preserves masks intentionally supplied by the invoking process.
    let rc = unsafe {
        libc::sigprocmask(
            libc::SIG_SETMASK,
            &raw const state.mask,
            std::ptr::null_mut(),
        )
    };
    if rc == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn positive_pid(pid: u32, kind: &'static str) -> io::Result<libc::pid_t> {
    if pid == 0 {
        // `kill(2)` gives zero process-group semantics.
        // Reject it as part of the safe wrapper's contract so a single-process call cannot signal unrelated group members.
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{kind} must be greater than zero"),
        ));
    }
    libc::pid_t::try_from(pid)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "pid does not fit pid_t"))
}

fn supervisor_signal_set() -> io::Result<libc::sigset_t> {
    let mut set = MaybeUninit::<libc::sigset_t>::uninit();

    // SAFETY: `set` is valid writable stack storage for `sigemptyset`.
    // The call initializes it synchronously, retains no pointer, and no Rust reference is formed while the value is uninitialized.
    let rc = unsafe { libc::sigemptyset(set.as_mut_ptr()) };
    if rc == -1 {
        return Err(io::Error::last_os_error());
    }

    // SAFETY: Successful `sigemptyset` initialized the complete stack-owned set before this read.
    let mut set = unsafe { set.assume_init() };
    for signal in SUPERVISOR_SIGNALS {
        // SAFETY: `set` remains initialized, writable, and stack-owned for each synchronous `sigaddset`.
        // `libc` retains no pointer or ownership.
        let rc = unsafe { libc::sigaddset(&raw mut set, signal) };
        if rc == -1 {
            return Err(io::Error::last_os_error());
        }
    }

    Ok(set)
}

/// Create a close-on-exec pipe with owned read and write descriptors.
pub fn pipe_cloexec() -> io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0; 2];

    // SAFETY: `fds` holds two writable integers for this call.
    // On success `pipe2` fills both slots with fresh descriptors and retains no pointer.
    // Each is immediately adopted by exactly one `OwnedFd`.
    let rc = unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) };
    if rc == -1 {
        return Err(io::Error::last_os_error());
    }

    // SAFETY: Successful `pipe2` returned a live read descriptor with no existing Rust owner.
    // This `OwnedFd` becomes its sole owner.
    let read = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    // SAFETY: The successful `pipe2` write descriptor likewise has no Rust owner.
    // This `OwnedFd` adopts it exactly once.
    let write = unsafe { OwnedFd::from_raw_fd(fds[1]) };

    Ok((read, write))
}

/// Duplicate standard input into a close-on-exec descriptor `>= 3`.
pub fn dup_stdin_cloexec() -> io::Result<OwnedFd> {
    dup_cloexec(libc::STDIN_FILENO)
}

/// Duplicate standard output into a close-on-exec descriptor `>= 3`.
pub fn dup_stdout_cloexec() -> io::Result<OwnedFd> {
    dup_cloexec(libc::STDOUT_FILENO)
}

fn dup_cloexec(std_fd: libc::c_int) -> io::Result<OwnedFd> {
    // SAFETY: `F_DUPFD_CLOEXEC` takes scalar arguments and returns a new descriptor above stderr.
    // No pointer is passed, and ownership is adopted below.
    let fd = unsafe { libc::fcntl(std_fd, libc::F_DUPFD_CLOEXEC, 3) };
    if fd == -1 {
        Err(io::Error::last_os_error())
    } else {
        // SAFETY: Successful `fcntl(F_DUPFD_CLOEXEC)` returned a live descriptor with no existing Rust owner.
        // This `OwnedFd` becomes its sole owner.
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    }
}

/// Return whether `fd` refers to a pipe or FIFO (`S_IFIFO`).
pub fn is_pipe_fd(fd: BorrowedFd<'_>) -> io::Result<bool> {
    let mut stat = MaybeUninit::<libc::stat>::uninit();

    // SAFETY: Stack-owned `stat` is writable for the synchronous `fstat` call.
    // Borrowed `fd` remains caller-owned, and libc retains neither pointer nor descriptor.
    let rc = unsafe { libc::fstat(fd.as_raw_fd(), stat.as_mut_ptr()) };
    if rc == -1 {
        return Err(io::Error::last_os_error());
    }

    // SAFETY: Successful `fstat` initialized every byte of stack-owned `stat`.
    let stat = unsafe { stat.assume_init() };
    Ok((stat.st_mode & libc::S_IFMT) == libc::S_IFIFO)
}

/// Replace supervisor stdin and stdout with `/dev/null` after stage inheritance.
///
/// Leaving fd 0/1 unused would retain an upstream reader or downstream writer and delay EPIPE/EOF.
/// Keep the standard slots occupied so later opens cannot reuse them.
pub fn detach_standard_input_output() -> io::Result<()> {
    replace_standard_fd_with_dev_null(libc::STDIN_FILENO, false)?;
    replace_standard_fd_with_dev_null(libc::STDOUT_FILENO, true)?;
    Ok(())
}

fn replace_standard_fd_with_dev_null(target: libc::c_int, write: bool) -> io::Result<()> {
    let mut options = OpenOptions::new();
    options.read(!write).write(write);
    let null = options.open("/dev/null")?;
    if null.as_raw_fd() == target {
        // If both numbers match, dropping the source file would close the replacement.
        return Err(io::Error::other(
            "standard descriptor was unexpectedly closed before detachment",
        ));
    }

    loop {
        // SAFETY: Caller-owned `null` stays live and borrowed through synchronous `dup2`.
        // The call replaces only the selected process-wide standard slot, retains no pointer, and does not take ownership of the source fd.
        if unsafe { libc::dup2(null.as_raw_fd(), target) } != -1 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

/// Return a pipe descriptor's kernel capacity in bytes.
pub fn pipe_size(fd: BorrowedFd<'_>) -> io::Result<usize> {
    // SAFETY: `fd` is live and borrowed for the scalar-only synchronous `fcntl`.
    // `F_GETPIPE_SZ` retains nothing and leaves descriptor ownership with Rust.
    let rc = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETPIPE_SZ) };
    if rc == -1 {
        Err(io::Error::last_os_error())
    } else {
        usize::try_from(rc).map_err(|_| io::Error::other("kernel returned negative pipe capacity"))
    }
}

/// Set pipe capacity and return the actual kernel-selected value.
pub fn set_pipe_size(fd: BorrowedFd<'_>, size: usize) -> io::Result<usize> {
    let requested = libc::c_int::try_from(size)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "pipe size is too large"))?;

    // SAFETY: Caller-owned `fd` remains live for this scalar-only `fcntl`.
    // `F_SETPIPE_SZ` retains no resource and does not transfer descriptor ownership.
    let rc = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETPIPE_SZ, requested) };
    if rc == -1 {
        Err(io::Error::last_os_error())
    } else {
        usize::try_from(rc).map_err(|_| io::Error::other("kernel returned negative pipe capacity"))
    }
}

/// Toggle non-blocking mode without changing other descriptor flags.
pub fn set_nonblocking(fd: BorrowedFd<'_>, enabled: bool) -> io::Result<()> {
    // SAFETY: Borrowed `fd` stays live during scalar-only `F_GETFL`.
    // The call retains nothing and cannot take descriptor ownership.
    let current = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFL) };
    if current == -1 {
        return Err(io::Error::last_os_error());
    }

    let next = if enabled {
        current | libc::O_NONBLOCK
    } else {
        current & !libc::O_NONBLOCK
    };

    // SAFETY: Borrowed `fd` is live for synchronous `F_SETFL`.
    // `libc` receives only scalar flags, retains no resource, and leaves ownership with the caller.
    let rc = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFL, next) };
    if rc == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

/// Return unread bytes currently queued at a pipe endpoint.
pub fn pipe_unread_bytes(fd: BorrowedFd<'_>) -> io::Result<usize> {
    let mut bytes: libc::c_int = 0;

    // SAFETY: Stack-owned `bytes` is writable for the synchronous ioctl.
    // Borrowed `fd` stays live, `FIONREAD` writes one integer, retains no pointer, and transfers no descriptor ownership.
    let rc = unsafe { libc::ioctl(fd.as_raw_fd(), libc::FIONREAD, &mut bytes) };
    if rc == -1 {
        Err(io::Error::last_os_error())
    } else {
        usize::try_from(bytes).map_err(|_| io::Error::other("negative unread pipe byte count"))
    }
}

/// Read bytes from a non-blocking supervisor-owned descriptor.
pub fn read_nonblocking(fd: BorrowedFd<'_>, buffer: &mut [u8]) -> io::Result<usize> {
    if buffer.is_empty() {
        return Ok(0);
    }

    loop {
        // SAFETY: `buffer` is writable for its advertised non-zero length and lives through the synchronous read.
        // Borrowed `fd` stays caller-owned.
        // `libc` retains neither pointer nor descriptor.
        let rc = unsafe { libc::read(fd.as_raw_fd(), buffer.as_mut_ptr().cast(), buffer.len()) };
        if rc == -1 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                // EINTR consumes no bytes, so retry rather than turning an unrelated unblocked signal into relay failure.
                continue;
            }
            return Err(error);
        }
        return usize::try_from(rc)
            .map_err(|_| io::Error::other("read returned a negative length"));
    }
}

/// Write bytes to a supervisor-owned descriptor, retrying `EINTR`.
///
/// Used only as a fallback for external non-pipe endpoints when `splice` returns `EINVAL`.
pub fn write_nonblocking(fd: BorrowedFd<'_>, buffer: &[u8]) -> io::Result<usize> {
    if buffer.is_empty() {
        return Ok(0);
    }

    loop {
        // SAFETY: `buffer` is readable for its advertised non-zero length and lives through the synchronous write.
        // Borrowed `fd` stays caller-owned.
        // `libc` retains neither pointer nor descriptor.
        let rc = unsafe { libc::write(fd.as_raw_fd(), buffer.as_ptr().cast(), buffer.len()) };
        if rc == -1 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error);
        }
        return usize::try_from(rc)
            .map_err(|_| io::Error::other("write returned a negative length"));
    }
}

/// Move bytes between a pipe and another pipe or file without copying stream data to userspace.
pub fn splice_pipe_to_pipe(
    input: BorrowedFd<'_>,
    output: BorrowedFd<'_>,
    max_len: usize,
) -> io::Result<usize> {
    if max_len == 0 {
        // The reactor treats successful zero as producer EOF.
        // Reject a zero request before a caller mistake can truncate a live edge.
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "splice length must be greater than zero",
        ));
    }

    loop {
        // SAFETY: Both pipe descriptors stay live, borrowed, and Rust-owned for this synchronous call.
        // Pipe-to-pipe splice requires the null offsets.
        // It moves at most `max_len` bytes and retains no pointer or descriptor.
        let rc = unsafe {
            libc::splice(
                input.as_raw_fd(),
                std::ptr::null_mut(),
                output.as_raw_fd(),
                std::ptr::null_mut(),
                max_len,
                // Endpoints already carry O_NONBLOCK.
                // The per-call flag also makes the no-blocking contract explicit after readiness races.
                libc::SPLICE_F_MOVE | libc::SPLICE_F_NONBLOCK,
            )
        };

        if rc == -1 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error);
        }
        return usize::try_from(rc)
            .map_err(|_| io::Error::other("splice returned a negative length"));
    }
}

/// One readiness event returned by epoll.
#[derive(Copy, Clone, Debug)]
pub struct EpollEvent {
    pub token: u64,
}

/// `epoll_ctl` operations requiring an initialized event payload.
///
/// Deletion takes a null event pointer and has its own wrapper.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum EpollOperation {
    Add,
}

impl EpollOperation {
    fn as_raw(self) -> libc::c_int {
        match self {
            Self::Add => libc::EPOLL_CTL_ADD,
        }
    }
}

/// Create an epoll instance for the supervisor control reactor.
pub fn epoll_create() -> io::Result<OwnedFd> {
    // SAFETY: `epoll_create1` takes scalar flags and, on success, returns a fresh process-owned descriptor.
    // No pointer is involved and ownership is adopted immediately below.
    let fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
    if fd == -1 {
        Err(io::Error::last_os_error())
    } else {
        // SAFETY: Successful `epoll_create1` returned a live descriptor with no existing Rust owner.
        // This `OwnedFd` adopts it exactly once.
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    }
}

/// Readiness returned by one blocking relay-worker wait.
#[derive(Copy, Clone, Debug, Default)]
pub struct RelayPollEvents {
    pub ingress_ready: bool,
    pub egress_ready: bool,
    pub egress_closed: bool,
    pub cancelled: bool,
}

/// Create the cancellation counter shared by a relay worker and its supervisor.
pub fn eventfd_cancel() -> io::Result<OwnedFd> {
    // SAFETY: `eventfd` receives scalar flags, retains no pointer, and returns a fresh process-owned descriptor adopted exactly once below.
    let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
    if fd == -1 {
        Err(io::Error::last_os_error())
    } else {
        // SAFETY: The successful call returned a live descriptor with no existing Rust owner.
        // This `OwnedFd` assumes that sole ownership.
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    }
}

/// Wake a relay worker blocked in `ppoll`.
pub fn notify_eventfd(fd: BorrowedFd<'_>) -> io::Result<()> {
    let value = 1u64.to_ne_bytes();
    loop {
        // SAFETY: `value` is initialized immutable storage for the synchronous write, `fd` remains borrowed, and the kernel retains neither pointer nor ownership.
        // Eventfd accepts exactly one native-endian u64.
        let written = unsafe {
            libc::write(
                fd.as_raw_fd(),
                value.as_ptr().cast::<libc::c_void>(),
                value.len(),
            )
        };
        if written == value.len() as isize {
            return Ok(());
        }
        if written == -1 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            // A saturated non-blocking counter is already readable, which is the only property cancellation needs.
            if error.kind() == io::ErrorKind::WouldBlock {
                return Ok(());
            }
            return Err(error);
        }
        return Err(io::Error::other("short eventfd cancellation write"));
    }
}

/// Drain an 8-byte counter from a non-blocking `eventfd`, returning `true` if signalled.
pub fn drain_eventfd(fd: BorrowedFd<'_>) -> io::Result<bool> {
    let mut value = 0u64;
    let size = std::mem::size_of::<u64>();

    let rc = loop {
        // SAFETY: Stack-owned `value` is writable for the eight-byte counter through the synchronous read.
        // Borrowed `fd` stays caller-owned, and libc retains neither pointer nor descriptor.
        let rc = unsafe { libc::read(fd.as_raw_fd(), (&raw mut value).cast(), size) };
        if rc != -1 {
            break rc;
        }
        let error = io::Error::last_os_error();
        match error.kind() {
            io::ErrorKind::Interrupted => {}
            io::ErrorKind::WouldBlock => return Ok(false),
            _ => return Err(error),
        }
    };
    if rc == 0 {
        Ok(false)
    } else if usize::try_from(rc).ok() == Some(size) {
        Ok(true)
    } else {
        Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "short read from eventfd",
        ))
    }
}

/// Block one relay worker on optional ingress/egress descriptors and a cancellation eventfd.
///
/// Disable the ingress slot while blocked on output so a producer hangup cannot spin the worker.
/// The egress slot keeps `egress` registered with `events = 0` when present so `POLLHUP`/`POLLERR` still reports consumer close.
pub fn ppoll_optional_relay(
    ingress: Option<BorrowedFd<'_>>,
    wait_ingress: bool,
    egress: Option<BorrowedFd<'_>>,
    wait_egress: bool,
    cancel: BorrowedFd<'_>,
    timeout: Option<Duration>,
) -> io::Result<RelayPollEvents> {
    let ingress_fd = match (ingress, wait_ingress) {
        (Some(fd), true) => fd.as_raw_fd(),
        _ => -1,
    };
    let egress_fd = egress.map_or(-1, |fd| fd.as_raw_fd());
    let mut fds = [
        libc::pollfd {
            fd: ingress_fd,
            events: if ingress_fd >= 0 { libc::POLLIN } else { 0 },
            revents: 0,
        },
        libc::pollfd {
            fd: egress_fd,
            events: if egress_fd >= 0 && wait_egress {
                libc::POLLOUT
            } else {
                0
            },
            revents: 0,
        },
        libc::pollfd {
            fd: cancel.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    let timeout_storage = timeout.map(|duration| libc::timespec {
        tv_sec: duration.as_secs().min(libc::time_t::MAX as u64) as libc::time_t,
        tv_nsec: duration.subsec_nanos().into(),
    });
    let timeout_ptr = timeout_storage
        .as_ref()
        .map_or(std::ptr::null(), std::ptr::from_ref);

    loop {
        // SAFETY: `fds` is writable storage for three initialized entries and remains live for the synchronous call.
        // `timeout_ptr` is null or points to live immutable stack storage.
        // The null signal mask preserves the blocked supervisor-signal mask inherited by this worker.
        // No pointer is retained.
        let ready = unsafe {
            libc::ppoll(
                fds.as_mut_ptr(),
                fds.len() as libc::nfds_t,
                timeout_ptr,
                std::ptr::null(),
            )
        };
        if ready >= 0 {
            let invalid = fds
                .iter()
                .any(|fd| fd.fd >= 0 && (fd.revents & libc::POLLNVAL != 0));
            if invalid {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "ppoll observed an invalid relay descriptor",
                ));
            }
            return Ok(RelayPollEvents {
                ingress_ready: fds[0].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR) != 0,
                egress_ready: fds[1].revents & libc::POLLOUT != 0,
                egress_closed: fds[1].revents & (libc::POLLHUP | libc::POLLERR) != 0,
                cancelled: fds[2].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR) != 0,
            });
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

/// Create an epoll-compatible counter for data-plane fault tests.
#[cfg(test)]
pub fn eventfd_counter_for_test() -> io::Result<OwnedFd> {
    // SAFETY: `eventfd` receives scalar arguments only and returns a fresh process-owned descriptor on success.
    // It retains nothing, and the result is validated before assigning one Rust owner.
    let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
    if fd == -1 {
        Err(io::Error::last_os_error())
    } else {
        // SAFETY: Successful `eventfd` returned a live descriptor not exposed to any owner.
        // This `OwnedFd` becomes its sole Rust owner.
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    }
}

/// Create a non-blocking signalfd for already-blocked supervisor signals.
pub fn signalfd_supervisor_signals() -> io::Result<OwnedFd> {
    let set = supervisor_signal_set()?;

    // SAFETY: Stack-owned `set` is fully initialized and borrowed for this synchronous call only.
    // `signalfd` retains no pointer and returns a fresh descriptor whose ownership is adopted immediately on success.
    let fd = unsafe { libc::signalfd(-1, &raw const set, libc::SFD_CLOEXEC | libc::SFD_NONBLOCK) };
    if fd == -1 {
        Err(io::Error::last_os_error())
    } else {
        // SAFETY: Successful `signalfd` returned a live descriptor with no Rust owner.
        // This `OwnedFd` adopts it exactly once.
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    }
}

/// One signal delivered through signalfd.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct SignalEvent {
    pub signal: libc::c_int,
    /// Zero denotes a kernel- or terminal-generated Linux signal.
    pub sender_pid: u32,
}

/// Drain one pending signal event if available.
pub fn read_signalfd(fd: BorrowedFd<'_>) -> io::Result<Option<SignalEvent>> {
    let mut info = MaybeUninit::<libc::signalfd_siginfo>::uninit();
    let size = std::mem::size_of::<libc::signalfd_siginfo>();

    let rc = loop {
        // SAFETY: Stack-owned `info` has writable space for one full signalfd record through the synchronous read.
        // Borrowed `fd` stays caller-owned.
        // `libc` retains neither pointer nor descriptor.
        let rc = unsafe { libc::read(fd.as_raw_fd(), info.as_mut_ptr().cast(), size) };
        if rc != -1 {
            break rc;
        }
        let error = io::Error::last_os_error();
        match error.kind() {
            io::ErrorKind::Interrupted => {}
            io::ErrorKind::WouldBlock => return Ok(None),
            _ => return Err(error),
        }
        // EINTR initializes no record, leaving the same uninitialized storage valid for retry.
    };
    if rc == 0 {
        Ok(None)
    } else if usize::try_from(rc).ok() == Some(size) {
        // SAFETY: The exact full-record byte count proves every byte of stack-owned `info` was initialized before this read.
        let info = unsafe { info.assume_init() };
        Ok(Some(SignalEvent {
            signal: info.ssi_signo as libc::c_int,
            sender_pid: info.ssi_pid,
        }))
    } else {
        Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "short read from signalfd",
        ))
    }
}

/// Create and arm a non-blocking `CLOCK_MONOTONIC` timerfd.
pub fn timerfd_monotonic_interval(interval: Duration) -> io::Result<OwnedFd> {
    if interval.is_zero() {
        // timerfd interprets zero as disarm.
        // Reject it so an interval constructor cannot return a timer that never wakes the reactor.
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "timerfd interval must be greater than zero",
        ));
    }

    // SAFETY: `timerfd_create` receives scalar values and returns a fresh process-owned descriptor on success.
    // No pointer is involved, and one `OwnedFd` adopts ownership immediately below.
    let fd = unsafe {
        libc::timerfd_create(
            libc::CLOCK_MONOTONIC,
            libc::TFD_CLOEXEC | libc::TFD_NONBLOCK,
        )
    };
    if fd == -1 {
        return Err(io::Error::last_os_error());
    }

    // SAFETY: Successful `timerfd_create` returned a live descriptor with no Rust owner.
    // This `OwnedFd` adopts it exactly once.
    let fd = unsafe { OwnedFd::from_raw_fd(fd) };
    arm_timerfd(fd.as_fd(), interval)?;
    Ok(fd)
}

fn arm_timerfd(fd: BorrowedFd<'_>, interval: Duration) -> io::Result<()> {
    let spec = libc::itimerspec {
        it_interval: duration_to_timespec(interval)?,
        it_value: duration_to_timespec(interval)?,
    };

    // SAFETY: Stack-owned `spec` is fully initialized and live for synchronous `timerfd_settime`.
    // Borrowed timerfd remains caller-owned, and libc retains neither the pointer nor descriptor.
    let rc =
        unsafe { libc::timerfd_settime(fd.as_raw_fd(), 0, &raw const spec, std::ptr::null_mut()) };
    if rc == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn duration_to_timespec(duration: Duration) -> io::Result<libc::timespec> {
    let seconds = libc::time_t::try_from(duration.as_secs())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "duration seconds overflow"))?;
    let nanos = libc::c_long::from(duration.subsec_nanos());
    Ok(libc::timespec {
        tv_sec: seconds,
        tv_nsec: nanos,
    })
}

/// Drain one timerfd counter if available.
pub fn read_timerfd(fd: BorrowedFd<'_>) -> io::Result<Option<u64>> {
    let mut expirations = 0u64;
    let size = std::mem::size_of::<u64>();

    let rc = loop {
        // SAFETY: Stack-owned `expirations` is writable for the eight-byte counter through the synchronous read.
        // Borrowed `fd` stays caller-owned, and libc retains neither pointer nor descriptor.
        let rc = unsafe { libc::read(fd.as_raw_fd(), (&raw mut expirations).cast(), size) };
        if rc != -1 {
            break rc;
        }
        let error = io::Error::last_os_error();
        match error.kind() {
            io::ErrorKind::Interrupted => {}
            io::ErrorKind::WouldBlock => return Ok(None),
            _ => return Err(error),
        }
    };
    if rc == 0 {
        Ok(None)
    } else if usize::try_from(rc).ok() == Some(size) {
        Ok(Some(expirations))
    } else {
        Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "short read from timerfd",
        ))
    }
}

/// Open a race-resistant pidfd for a stage root.
pub fn pidfd_open(pid: u32) -> io::Result<OwnedFd> {
    let pid = positive_pid(pid, "pid")?;

    // SAFETY: `pidfd_open` receives validated scalar pid and flags only.
    // On success it returns a fresh process-owned descriptor.
    // No pointers or Rust ownership cross the syscall boundary.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0u32) };
    if fd == -1 {
        Err(io::Error::last_os_error())
    } else {
        let fd = i32::try_from(fd)
            .map_err(|_| io::Error::other("pidfd descriptor did not fit RawFd"))?;
        // SAFETY: The successful syscall returned a live descriptor with no Rust owner.
        // This `OwnedFd` adopts it and will close it exactly once.
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    }
}

/// Whether a pidfd failure permits the documented SIGCHLD fallback.
pub fn pidfd_is_unavailable(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(libc::ENOSYS | libc::EINVAL | libc::EPERM | libc::EACCES)
    )
}

/// Direct-child exit information observed without reaping.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ChildExitObservation {
    Running,
    Code(i32),
    Signal(i32),
    Other,
}

/// Observe direct-child exit without reaping.
///
/// `WNOWAIT` keeps the zombie available for its owning `Child` to collect exact status and `/proc` metrics during normal teardown.
pub fn observe_child_exit(pid: u32) -> io::Result<ChildExitObservation> {
    let pid = positive_pid(pid, "pid")?;
    let mut info = std::mem::MaybeUninit::<libc::siginfo_t>::zeroed();

    loop {
        // SAFETY: `info` is writable on the stack throughout this call for a validated child PID.
        // The kernel retains no pointer and `WNOWAIT` leaves reaping to the owner.
        let rc = unsafe {
            libc::waitid(
                libc::P_PID,
                pid as libc::id_t,
                info.as_mut_ptr(),
                libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
            )
        };
        if rc != -1 {
            break;
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }

    // SAFETY: Successful `waitid` initializes `siginfo_t`.
    // POSIX specifies zero `si_pid` when WNOHANG finds nothing, and the pre-zeroed stack storage also makes that result deterministic on older kernels.
    let info = unsafe { info.assume_init() };
    // SAFETY: `waitid` initialized the local `siginfo_t` above.
    // With `WEXITED`, a nonzero child PID makes the exit fields valid to read through libc.
    if unsafe { info.si_pid() } == 0 {
        return Ok(ChildExitObservation::Running);
    }
    // SAFETY: The same fully initialized, stack-owned WEXITED `siginfo_t` invariant used for `si_pid` applies to `si_status`.
    let status = unsafe { info.si_status() };
    match info.si_code {
        libc::CLD_EXITED => Ok(ChildExitObservation::Code(status)),
        libc::CLD_KILLED | libc::CLD_DUMPED => Ok(ChildExitObservation::Signal(status)),
        _ => Ok(ChildExitObservation::Other),
    }
}

/// Kernel resource usage collected when reaping a direct stage root via `wait4`.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub struct ChildRusage {
    pub user_time_ns: u64,
    pub system_time_ns: u64,
    pub max_rss_bytes: u64,
    pub voluntary_context_switches: u64,
    pub involuntary_context_switches: u64,
}

/// Direct child exit status paired with kernel `rusage` from `wait4`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ReapedChild {
    pub exit: ChildExitObservation,
    pub rusage: ChildRusage,
}

/// Reap a direct child process and collect its kernel `rusage`.
pub fn wait4_child(pid: u32) -> io::Result<ReapedChild> {
    let pid = positive_pid(pid, "pid")?;
    let mut status: libc::c_int = 0;
    let mut rusage = MaybeUninit::<libc::rusage>::zeroed();

    loop {
        // SAFETY: `pid` is validated positive.
        // `status` and `rusage` are writable stack-owned storage for the synchronous `wait4` call, which retains neither pointer.
        let rc = unsafe { libc::wait4(pid, &raw mut status, 0, rusage.as_mut_ptr()) };
        if rc != -1 {
            break;
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }

    // SAFETY: Successful `wait4` initialized stack-owned `rusage`.
    let rusage = unsafe { rusage.assume_init() };
    let exit = if libc::WIFEXITED(status) {
        ChildExitObservation::Code(libc::WEXITSTATUS(status))
    } else if libc::WIFSIGNALED(status) {
        ChildExitObservation::Signal(libc::WTERMSIG(status))
    } else {
        ChildExitObservation::Other
    };

    Ok(ReapedChild {
        exit,
        rusage: ChildRusage {
            user_time_ns: timeval_to_ns(rusage.ru_utime),
            system_time_ns: timeval_to_ns(rusage.ru_stime),
            max_rss_bytes: (rusage.ru_maxrss.max(0) as u64).saturating_mul(1024),
            voluntary_context_switches: rusage.ru_nvcsw.max(0) as u64,
            involuntary_context_switches: rusage.ru_nivcsw.max(0) as u64,
        },
    })
}

fn timeval_to_ns(tv: libc::timeval) -> u64 {
    let secs = tv.tv_sec.max(0) as u64;
    let usecs = tv.tv_usec.max(0) as u64;
    secs.saturating_mul(1_000_000_000)
        .saturating_add(usecs.saturating_mul(1_000))
}

/// Register or modify a descriptor in the epoll set.
pub fn epoll_ctl(
    epoll: BorrowedFd<'_>,
    operation: EpollOperation,
    fd: BorrowedFd<'_>,
    events: u32,
    token: u64,
) -> io::Result<()> {
    let mut event = libc::epoll_event { events, u64: token };

    // SAFETY: Stack-owned `event` is initialized for ADD/MOD and live throughout synchronous `epoll_ctl`.
    // Both descriptors remain borrowed from their Rust owners, and the kernel retains no pointer or descriptor ownership.
    let rc = unsafe {
        libc::epoll_ctl(
            epoll.as_raw_fd(),
            operation.as_raw(),
            fd.as_raw_fd(),
            &raw mut event,
        )
    };
    if rc == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

/// Remove a descriptor from epoll, ignoring ENOENT for idempotent close paths.
pub fn epoll_del(epoll: BorrowedFd<'_>, fd: BorrowedFd<'_>) -> io::Result<()> {
    // SAFETY: Linux ignores the event pointer for DEL, making null valid.
    // Both live descriptors are borrowed for the synchronous call and remain caller-owned.
    let rc = unsafe {
        libc::epoll_ctl(
            epoll.as_raw_fd(),
            libc::EPOLL_CTL_DEL,
            fd.as_raw_fd(),
            std::ptr::null_mut(),
        )
    };
    if rc == -1 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ENOENT) {
            Ok(())
        } else {
            Err(error)
        }
    } else {
        Ok(())
    }
}

/// Fixed-capacity epoll event buffer with no heap allocation.
pub struct EpollEventBuffer {
    raw: [libc::epoll_event; 64],
    decoded: [EpollEvent; 64],
}

impl EpollEventBuffer {
    /// Create an empty reusable event buffer.
    pub fn new() -> Self {
        Self {
            raw: [libc::epoll_event { events: 0, u64: 0 }; 64],
            decoded: [EpollEvent { token: 0 }; 64],
        }
    }

    /// Wait for readiness and return the decoded event count.
    pub fn wait(&mut self, epoll: BorrowedFd<'_>, timeout_ms: i32) -> io::Result<usize> {
        loop {
            // SAFETY: Stack-owned `raw` is writable for the advertised array length throughout synchronous `epoll_wait`.
            // The kernel initializes no more than that count, retains no pointer, and borrows the epoll fd.
            let count = unsafe {
                libc::epoll_wait(
                    epoll.as_raw_fd(),
                    self.raw.as_mut_ptr(),
                    self.raw.len() as libc::c_int,
                    timeout_ms,
                )
            };

            if count == -1 {
                let error = io::Error::last_os_error();
                if error.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(error);
            }

            let count =
                usize::try_from(count).map_err(|_| io::Error::other("negative epoll count"))?;
            for (target, event) in self.decoded[..count].iter_mut().zip(&self.raw[..count]) {
                *target = EpollEvent { token: event.u64 };
            }
            return Ok(count);
        }
    }

    /// Return one event decoded by the latest successful wait.
    pub fn get(&self, index: usize) -> Option<EpollEvent> {
        self.decoded.get(index).copied()
    }
}

impl Default for EpollEventBuffer {
    fn default() -> Self {
        Self::new()
    }
}

/// Signal a process group, treating missing tasks as already gone for bounded rollback.
pub fn signal_process_group(pgid: u32, signal: libc::c_int) -> io::Result<()> {
    let pgid = positive_pid(pgid, "process group")?;

    // SAFETY: Negating the validated positive PGID selects the intended group.
    // The call takes only scalars and retains no resources.
    // ESRCH means the group has exited.
    let rc = unsafe { libc::kill(-pgid, signal) };
    if rc == -1 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ESRCH) {
            Ok(())
        } else {
            Err(error)
        }
    } else {
        Ok(())
    }
}

/// Check whether a process group still has at least one member.
///
/// This O(1) kernel query replaces repeated `/proc` enumeration for groups that do not contain the supervisor.
/// Permission denial still proves existence.
pub fn process_group_exists(pgid: u32) -> io::Result<bool> {
    let pgid = positive_pid(pgid, "process group")?;

    // SAFETY: `positive_pid` validated the PGID before negation.
    // Signal zero does not deliver a signal.
    // It asks the kernel to check group existence and permission, while borrowing no memory and retaining no resource.
    if unsafe { libc::kill(-pgid, 0) } == 0 {
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    match error.raw_os_error() {
        Some(libc::ESRCH) => Ok(false),
        Some(libc::EPERM) => Ok(true),
        _ => Err(error),
    }
}

/// Return Pipeglass's current process group.
pub fn current_process_group() -> io::Result<u32> {
    // SAFETY: `getpgrp` takes no arguments or pointers, retains no resource, and returns the calling process's positive group identifier synchronously.
    let pgid = unsafe { libc::getpgrp() };
    u32::try_from(pgid).map_err(|_| io::Error::other("invalid current process group"))
}

/// Return a live process's current group, or `None` after exit.
///
/// A stage root may call `setpgid` or `setsid` after spawn, so cancellation looks up current membership instead of treating the pre-exec group as permanent.
pub fn process_group_for_pid(pid: u32) -> io::Result<Option<u32>> {
    match fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(stat) => proc_stat_process_group(&stat).map(Some),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn proc_stat_process_group(stat: &str) -> io::Result<u32> {
    // `comm` is parenthesized but may itself contain spaces or parentheses.
    // Field positions become reliable only after the final closing parenthesis.
    let close = stat
        .rfind(')')
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid procfs stat"))?;
    stat[close + 1..]
        .split_whitespace()
        .nth(2)
        .and_then(|field| field.parse::<u32>().ok())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing procfs process group"))
}

/// Signal one process, ignoring a race with an already-exited task.
pub fn signal_process(pid: u32, signal: libc::c_int) -> io::Result<()> {
    let pid = positive_pid(pid, "pid")?;
    // SAFETY: `positive_pid` rejects zero and overflow before scalar-only `kill`.
    // The call names exactly one process, borrows no memory, retains no resource, and transfers no process ownership.
    let rc = unsafe { libc::kill(pid, signal) };
    if rc == -1 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ESRCH) {
            Ok(())
        } else {
            Err(error)
        }
    } else {
        Ok(())
    }
}

/// Enumerate visible group members, optionally excluding the supervisor from a shared foreground terminal group.
pub fn process_group_members(pgid: u32, exclude_pid: Option<u32>) -> io::Result<Vec<u32>> {
    let mut members = Vec::new();
    for entry in fs::read_dir("/proc")? {
        let Ok(entry) = entry else {
            continue;
        };
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        if exclude_pid == Some(pid) {
            continue;
        }
        let Ok(stat) = fs::read_to_string(entry.path().join("stat")) else {
            continue;
        };
        let Ok(group) = proc_stat_process_group(&stat) else {
            continue;
        };
        if group == pgid {
            members.push(pid);
        }
    }
    Ok(members)
}

/// Signal each visible group member except an optional supervisor.
///
/// This path is only for a foreground group shared with Pipeglass, where `killpg` with SIGKILL would kill the supervisor before cursor restoration or report commit.
/// `signal_process` handles ESRCH races.
pub fn signal_process_group_members_except(
    pgid: u32,
    exclude_pid: Option<u32>,
    signal: libc::c_int,
) -> io::Result<()> {
    let mut first_error = None;
    for pid in process_group_members(pgid, exclude_pid)? {
        if let Err(error) = signal_process(pid, signal) {
            if first_error.is_none() {
                first_error = Some(error);
            }
        }
    }
    first_error.map_or(Ok(()), Err)
}

/// Stop the supervisor after preparing child groups and terminal state.
pub fn stop_current_process() -> io::Result<()> {
    // SAFETY: Scalar-only `raise` targets this process, borrows no memory, retains no resource, and transfers no ownership.
    // SIGSTOP cannot be blocked, so this thread resumes only after a later SIGCONT.
    let rc = unsafe { libc::raise(libc::SIGSTOP) };
    if rc == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

/// Return the kernel clock frequency used by `/proc/<pid>/stat` CPU fields.
pub fn clock_ticks_per_second() -> io::Result<u64> {
    // SAFETY: `sysconf` receives one constant scalar, borrows no memory, retains no resource, and `_SC_CLK_TCK` remains stable for the running system.
    let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    if ticks <= 0 {
        // An indeterminate `sysconf` result can leave errno unchanged.
        // Report an invalid clock rate directly.
        Err(io::Error::other(
            "sysconf returned a non-positive clock tick frequency",
        ))
    } else {
        u64::try_from(ticks).map_err(|_| io::Error::other("clock ticks overflowed u64"))
    }
}

/// Format a wall-clock instant as an RFC 3339 UTC report timestamp.
///
/// Wall time stays isolated from interval metrics and appears only as metadata for correlating reports with external systems.
pub fn format_utc_timestamp(time: SystemTime) -> io::Result<String> {
    let since_epoch = time.duration_since(UNIX_EPOCH).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "report start time precedes the Unix epoch",
        )
    })?;
    let seconds = libc::time_t::try_from(since_epoch.as_secs())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "wall-clock time overflow"))?;
    let mut broken_down = MaybeUninit::<libc::tm>::uninit();

    // SAFETY: Stack-owned `seconds` and writable `broken_down` live throughout synchronous `gmtime_r`.
    // The call writes one caller-owned `tm`, uses no shared static result, retains no pointer, and its return is checked before reading.
    let result = unsafe { libc::gmtime_r(&raw const seconds, broken_down.as_mut_ptr()) };
    if result.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: non-null `gmtime_r` returned the address of stack-owned `broken_down` after fully initializing it.
    // No pointer survives the call.
    let broken_down = unsafe { broken_down.assume_init() };
    Ok(format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:09}Z",
        broken_down.tm_year + 1900,
        broken_down.tm_mon + 1,
        broken_down.tm_mday,
        broken_down.tm_hour,
        broken_down.tm_min,
        broken_down.tm_sec,
        since_epoch.subsec_nanos(),
    ))
}

#[cfg(test)]
mod tests {
    use std::{fs::File, io::Write, process::Command, thread, time::Instant};

    use super::*;

    #[test]
    fn fionread_observes_bytes_from_both_pipe_endpoints() -> io::Result<()> {
        // Occupancy sampling cannot keep an extra read descriptor because that observer alone would suppress producer EPIPE.
        let (read, write) = pipe_cloexec()?;
        let mut write = File::from(write);
        write.write_all(b"pipeglass")?;

        assert_eq!(pipe_unread_bytes(read.as_fd())?, 9);
        assert_eq!(pipe_unread_bytes(write.as_fd())?, 9);
        Ok(())
    }

    #[test]
    fn zero_length_splice_cannot_be_misreported_as_eof() -> io::Result<()> {
        // Relay code treats zero-byte splice success as EOF, so the wrapper rejects a zero budget before bookkeeping can silently truncate a live stream.
        let (input, _input_write) = pipe_cloexec()?;
        let (_output_read, output) = pipe_cloexec()?;
        assert_eq!(
            splice_pipe_to_pipe(input.as_fd(), output.as_fd(), 0)
                .expect_err("zero-length splice must be rejected")
                .kind(),
            io::ErrorKind::InvalidInput
        );
        Ok(())
    }

    #[test]
    fn formats_report_wall_time_as_rfc3339_utc() -> io::Result<()> {
        // A fixed instant keeps report metadata independent of machine timezone and the monotonic clocks used for metrics.
        let instant = UNIX_EPOCH + Duration::new(1_609_459_200, 123_456_789);
        assert_eq!(
            format_utc_timestamp(instant)?,
            "2021-01-01T00:00:00.123456789Z"
        );
        Ok(())
    }

    #[test]
    fn waitid_fallback_observes_exit_without_reaping_the_child() -> io::Result<()> {
        // The standard library owns fork, exec, and reap.
        // The test needs a real direct child without a bespoke unsafe lifecycle.
        let mut child = Command::new("sh").args(["-c", "exit 7"]).spawn()?;
        let pid = child.id();

        let deadline = Instant::now() + Duration::from_secs(2);
        let observed = loop {
            match observe_child_exit(pid) {
                Ok(observed)
                    if observed != ChildExitObservation::Running || Instant::now() >= deadline =>
                {
                    break Ok(observed);
                }
                Ok(_) => {}
                Err(error) => break Err(error),
            }
            thread::sleep(Duration::from_millis(5));
        };

        let status = child.wait()?;
        assert_eq!(status.code(), Some(7));
        assert_eq!(observed?, ChildExitObservation::Code(7));
        Ok(())
    }

    #[test]
    fn process_signal_wrappers_reject_zero_identifiers() {
        // `kill(0, ...)` targets the entire calling group, so safe wrappers reject that sentinel before libc.
        assert_eq!(
            signal_process(0, libc::SIGTERM)
                .expect_err("PID zero must be rejected")
                .kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            signal_process_group(0, libc::SIGTERM)
                .expect_err("process-group zero must be rejected")
                .kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            process_group_exists(0)
                .expect_err("process-group zero must be rejected")
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn current_process_group_exists() -> io::Result<()> {
        // The test process itself is a live member, making this a deterministic signal-zero check without creating or mutating another process group.
        assert!(process_group_exists(current_process_group()?)?);
        Ok(())
    }

    #[test]
    fn zero_interval_cannot_construct_a_silently_disarmed_timer() {
        // Zero disarms timerfd, contradicting the interval constructor contract and potentially stalling the reactor forever.
        assert_eq!(
            timerfd_monotonic_interval(Duration::ZERO)
                .expect_err("zero interval must be rejected")
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn ppoll_relay_ignores_closed_ingress_hup_when_not_waiting_for_ingress() -> io::Result<()> {
        let (ingress_read, ingress_write) = pipe_cloexec()?;
        drop(ingress_write);
        let (_egress_read, egress_write) = pipe_cloexec()?;
        let cancel = eventfd_cancel()?;

        let timeout = Duration::from_millis(25);
        let started = Instant::now();
        let events = ppoll_optional_relay(
            Some(ingress_read.as_fd()),
            false,
            Some(egress_write.as_fd()),
            false,
            cancel.as_fd(),
            Some(timeout),
        )?;
        let elapsed = started.elapsed();

        assert!(!events.ingress_ready);
        assert!(!events.egress_closed);
        assert!(!events.cancelled);
        assert!(
            elapsed >= Duration::from_millis(15),
            "ppoll returned prematurely in {elapsed:?}"
        );
        Ok(())
    }

    #[test]
    fn drain_eventfd_consumes_signalled_counter() -> io::Result<()> {
        let fd = eventfd_cancel()?;
        assert!(!drain_eventfd(fd.as_fd())?);
        notify_eventfd(fd.as_fd())?;
        assert!(drain_eventfd(fd.as_fd())?);
        assert!(!drain_eventfd(fd.as_fd())?);
        Ok(())
    }

    #[test]
    fn is_pipe_fd_distinguishes_pipes_from_other_descriptors() -> io::Result<()> {
        let (read, write) = pipe_cloexec()?;
        let eventfd = eventfd_cancel()?;
        let dev_null = File::open("/dev/null")?;

        assert!(is_pipe_fd(read.as_fd())?);
        assert!(is_pipe_fd(write.as_fd())?);
        assert!(!is_pipe_fd(eventfd.as_fd())?);
        assert!(!is_pipe_fd(dev_null.as_fd())?);
        Ok(())
    }

    #[test]
    fn wait4_child_reaps_exit_status_and_rusage() -> io::Result<()> {
        let child = Command::new("sh").args(["-c", "exit 5"]).spawn()?;
        let pid = child.id();

        let reaped = wait4_child(pid)?;
        assert_eq!(reaped.exit, ChildExitObservation::Code(5));
        assert!(reaped.rusage.max_rss_bytes > 0);
        Ok(())
    }
}

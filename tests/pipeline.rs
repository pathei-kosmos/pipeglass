//! Integration tests for the Pipeglass binary.
//!
//! The suite uses real Unix processes and the actual splice relay rather than a mocked data path.

#![deny(unsafe_op_in_unsafe_fn)]
#![warn(clippy::undocumented_unsafe_blocks)]

use std::{
    ffi::OsString,
    fs,
    io::{Read, Write},
    mem::MaybeUninit,
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::{ffi::OsStringExt, net::UnixStream, process::CommandExt},
    },
    path::PathBuf,
    process::{Child, Command, ExitStatus, Output, Stdio},
    sync::OnceLock,
    thread,
    time::{Duration, Instant},
};

const PROCESS_TIMEOUT: Duration = Duration::from_secs(8);

fn pipeglass_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_pipeglass"))
}

fn temp_path(name: &str) -> PathBuf {
    // The test-process ID keeps paths distinct across parallel Cargo workers without adding a tempfile dependency.
    std::env::temp_dir().join(format!("pipeglass-{name}-{}", std::process::id()))
}

fn deterministic_bytes(len: usize) -> Vec<u8> {
    // Zero and high-bit bytes make accidental text treatment observable.
    (0..len)
        .map(|index| ((index * 37 + 11) % 256) as u8)
        .collect()
}

fn run_pipeglass(args: &[&str]) -> std::io::Result<Output> {
    let mut command = Command::new(pipeglass_bin());
    command.args(args);
    output_with_timeout(&mut command, PROCESS_TIMEOUT)
}

fn output_with_timeout(command: &mut Command, timeout: Duration) -> std::io::Result<Output> {
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = command.spawn()?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| std::io::Error::other("test child stdout was not piped"))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| std::io::Error::other("test child stderr was not piped"))?;
    // Concurrent readers prevent verbose failures from filling capture pipes and manufacturing an unrelated timeout.
    let stdout_reader = thread::spawn(move || read_capped(stdout, 64 * 1024 * 1024));
    let stderr_reader = thread::spawn(move || read_capped(stderr, 64 * 1024 * 1024));

    let Some(status) = wait_with_timeout(&mut child, timeout)? else {
        terminate_timed_out_process(&mut child)?;
        let _ = stdout_reader.join();
        let _ = stderr_reader.join();
        return Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!("process exceeded {} seconds", timeout.as_secs_f64()),
        ));
    };
    let stdout = stdout_reader
        .join()
        .map_err(|_| std::io::Error::other("stdout reader thread panicked"))?;
    let stderr = stderr_reader
        .join()
        .map_err(|_| std::io::Error::other("stderr reader thread panicked"))?;
    let stdout = stdout?;
    let stderr = stderr?;
    Ok(Output {
        status,
        stdout,
        stderr,
    })
}

fn finish_child_with_captured_stderr(
    mut child: Child,
    timeout: Duration,
) -> std::io::Result<(ExitStatus, Vec<u8>)> {
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| std::io::Error::other("test child stderr was not piped"))?;
    let reader = thread::spawn(move || read_capped(stderr, 1024 * 1024));
    let Some(status) = wait_with_timeout(&mut child, timeout)? else {
        terminate_timed_out_process(&mut child)?;
        // Termination closes the capture pipe.
        // Join its reader on failure so a timeout cannot leave a detached test thread.
        let _ = reader.join();
        return Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "process did not finish while capturing stderr",
        ));
    };
    let stderr = reader
        .join()
        .map_err(|_| std::io::Error::other("stderr reader thread panicked"))??;
    Ok((status, stderr))
}

fn read_capped(mut reader: impl Read, limit: usize) -> std::io::Result<Vec<u8>> {
    let mut captured = Vec::new();
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let count = reader.read(&mut chunk)?;
        if count == 0 {
            break;
        }
        let retained = count.min(limit.saturating_sub(captured.len()));
        captured.extend_from_slice(&chunk[..retained]);
        // Drain bytes beyond the diagnostic cap to preserve process progress while bounding memory use in a failing test.
    }
    Ok(captured)
}

fn terminate_timed_out_process(child: &mut Child) -> std::io::Result<()> {
    let pid = child.id();
    // Give the supervisor time to stop the job and reap its children.
    let _ = send_child_signal(child, libc::SIGTERM);
    if wait_with_timeout(child, Duration::from_secs(3))?.is_some() {
        return Ok(());
    }

    let children = fs::read_to_string(format!("/proc/{pid}/task/{pid}/children"))
        .unwrap_or_default()
        .split_whitespace()
        .filter_map(|value| value.parse::<libc::pid_t>().ok())
        .collect::<Vec<_>>();
    for stage_pid in children {
        // Only the group leader's PID matches the job's process group ID.
        let _ = send_process_group_signal(stage_pid, libc::SIGKILL);
    }
    let _ = child.kill();
    let _ = child.wait()?;
    Ok(())
}

fn stream_fixture() -> std::io::Result<&'static PathBuf> {
    static FIXTURE: OnceLock<Result<PathBuf, String>> = OnceLock::new();
    let compiled = FIXTURE.get_or_init(|| {
        // Test binaries and their compiler artifacts stay outside the checkout.
        // The process ID prevents parallel Cargo invocations from colliding.
        let output =
            std::env::temp_dir().join(format!("pipeglass-stream-fixture-{}", std::process::id()));
        let source = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("fixtures")
            .join("stream-fixture")
            .join("main.rs");
        let mut command = Command::new("rustc");
        command
            .arg("--edition=2024")
            .arg("-O")
            .arg(source)
            .arg("-o")
            .arg(&output);
        let result = output_with_timeout(&mut command, Duration::from_secs(20))
            .map_err(|error| error.to_string())?;
        if !result.status.success() {
            return Err(String::from_utf8_lossy(&result.stderr).into_owned());
        }
        Ok(output)
    });

    compiled
        .as_ref()
        .map_err(|message| std::io::Error::other(message.clone()))
}

fn wait_with_timeout(child: &mut Child, timeout: Duration) -> std::io::Result<Option<ExitStatus>> {
    let deadline = Instant::now() + timeout;

    while Instant::now() < deadline {
        if let Some(status) = child.try_wait()? {
            return Ok(Some(status));
        }
        thread::sleep(Duration::from_millis(20));
    }

    Ok(None)
}

fn send_process_signal(pid: libc::pid_t, signal: libc::c_int) -> std::io::Result<()> {
    if pid <= 0 {
        // Zero and negative PIDs address process groups.
        // Rejecting them here keeps cleanup mistakes from signalling unrelated Cargo test-runner processes.
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "test process PID must be positive",
        ));
    }
    // SAFETY: validated positive PID names exactly one process and cannot trigger group semantics.
    // `kill` receives scalars only, retains no resource, and transfers no ownership.
    // The caller controls the test signal.
    if unsafe { libc::kill(pid, signal) } == -1 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn send_child_signal(child: &Child, signal: libc::c_int) -> std::io::Result<()> {
    let pid = libc::pid_t::try_from(child.id()).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "child PID does not fit pid_t",
        )
    })?;
    send_process_signal(pid, signal)
}

fn send_process_group_signal(pgid: libc::pid_t, signal: libc::c_int) -> std::io::Result<()> {
    if pgid <= 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "test process-group ID must be positive",
        ));
    }
    // SAFETY: The validated positive test-stage PGID remains representable when negated and intentionally selects that group.
    // `kill` borrows no memory, retains no resource, and transfers no process ownership.
    if unsafe { libc::kill(-pgid, signal) } == -1 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn process_exists(pid: libc::pid_t) -> std::io::Result<bool> {
    if pid <= 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "test process PID must be positive",
        ));
    }
    // SAFETY: signal zero only probes existence and permission, while the validated positive PID cannot acquire group semantics.
    // The scalar-only call retains no resource and transfers no ownership.
    if unsafe { libc::kill(pid, 0) } == 0 {
        return Ok(true);
    }
    let error = std::io::Error::last_os_error();
    match error.raw_os_error() {
        Some(libc::ESRCH) => Ok(false),
        // Permission denial still proves that a process occupies the PID.
        Some(libc::EPERM) => Ok(true),
        _ => Err(error),
    }
}

fn process_cpu_ticks(pid: u32) -> std::io::Result<u64> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat"))?;
    let close = stat.rfind(')').ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "missing command terminator in process stat",
        )
    })?;
    let fields = stat[close + 1..].split_whitespace().collect::<Vec<_>>();
    // Fields 14 and 15 become indexes 11 and 12 after the parenthesized command.
    // Splitting after the final `)` handles names with spaces or parentheses, matching the production parser.
    let user = fields
        .get(11)
        .and_then(|field| field.parse::<u64>().ok())
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "missing utime"))?;
    let system = fields
        .get(12)
        .and_then(|field| field.parse::<u64>().ok())
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "missing stime"))?;
    Ok(user.saturating_add(system))
}

fn clock_ticks_per_second() -> std::io::Result<u64> {
    // SAFETY: `sysconf` receives one constant scalar, borrows no memory, retains no resource, and transfers no ownership.
    // A positive result is the kernel frequency used by the `/proc/<pid>/stat` counters above.
    let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    if ticks <= 0 {
        // POSIX allows -1 without setting errno for indeterminate values, so a semantic error is more accurate than an unrelated stale errno.
        return Err(std::io::Error::other(
            "sysconf returned a non-positive clock tick frequency",
        ));
    }
    u64::try_from(ticks).map_err(|_| std::io::Error::other("clock ticks overflowed u64"))
}

fn open_pseudo_terminal() -> std::io::Result<(fs::File, fs::File)> {
    let mut master = -1;
    let mut slave = -1;
    // `termp` is optional input, not output.
    // Null requests normal defaults.
    // Callers query the resulting state through `tcgetattr` before test-specific changes.
    // SAFETY: The two stack slots remain writable until `openpty` returns.
    // On success it gives us two distinct descriptors and retains no pointers.
    let rc = unsafe {
        libc::openpty(
            &raw mut master,
            &raw mut slave,
            std::ptr::null_mut(),
            std::ptr::null(),
            std::ptr::null(),
        )
    };
    if rc == -1 {
        return Err(std::io::Error::last_os_error());
    }

    // SAFETY: Successful `openpty` returned a fresh master with no Rust owner.
    // Immediate `OwnedFd` adoption gives it one owner before any fallible `fcntl`.
    let master = unsafe { OwnedFd::from_raw_fd(master) };
    // SAFETY: The fresh slave likewise has no Rust owner.
    // This `OwnedFd` adopts it exactly once, ensuring later errors close both PTY ends.
    let slave = unsafe { OwnedFd::from_raw_fd(slave) };
    set_close_on_exec(&master)?;
    set_close_on_exec(&slave)?;
    Ok((fs::File::from(master), fs::File::from(slave)))
}

fn set_close_on_exec(fd: &OwnedFd) -> std::io::Result<()> {
    // SAFETY: `fcntl(F_GETFD)` borrows the live descriptor for one synchronous scalar call, retains nothing, and leaves ownership with `OwnedFd`.
    let current = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFD) };
    if current == -1 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `F_SETFD` receives the borrowed live fd and scalar flags only, retains no resource, and leaves the sole ownership with `OwnedFd`.
    if unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, current | libc::FD_CLOEXEC) } == -1 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn terminal_attributes(terminal: &fs::File) -> std::io::Result<libc::termios> {
    let mut state = MaybeUninit::<libc::termios>::uninit();
    // SAFETY: Stack-owned `state` has writable space for one `termios`, and `File` keeps the borrowed tty fd live throughout synchronous `tcgetattr`.
    // `libc` retains neither pointer nor descriptor.
    if unsafe { libc::tcgetattr(terminal.as_raw_fd(), state.as_mut_ptr()) } == -1 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: Successful `tcgetattr` initialized the complete stack-owned `termios` value before this read.
    Ok(unsafe { state.assume_init() })
}

fn set_terminal_attributes(terminal: &fs::File, state: &libc::termios) -> std::io::Result<()> {
    // SAFETY: The borrowed tty fd and initialized stack-owned `termios` remain live for synchronous `tcsetattr`.
    // `libc` retains neither argument and takes no descriptor ownership.
    if unsafe { libc::tcsetattr(terminal.as_raw_fd(), libc::TCSANOW, state) } == -1 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn attach_controlling_terminal_before_exec(command: &mut Command) {
    // SAFETY: After fork the closure makes only async-signal-safe session and tty syscalls over scalar standard fds.
    // It allocates nothing, takes no lock, performs no formatting, and touches no inherited Rust-owned resource before exec.
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(std::io::Error::last_os_error());
            }
            if libc::ioctl(libc::STDIN_FILENO, libc::TIOCSCTTY, 0) == -1 {
                return Err(std::io::Error::last_os_error());
            }
            let foreground_group = libc::getpgrp();
            if foreground_group <= 0 {
                return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
            }
            if libc::tcsetpgrp(libc::STDIN_FILENO, foreground_group) == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

fn read_pty_until(
    master: &mut fs::File,
    needle: &[u8],
    timeout: Duration,
) -> std::io::Result<Vec<u8>> {
    let deadline = Instant::now() + timeout;
    let mut captured = Vec::new();
    let mut chunk = [0u8; 4096];

    while Instant::now() < deadline {
        if needle.is_empty() || captured.windows(needle.len()).any(|bytes| bytes == needle) {
            break;
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        // Round upward so a sub-millisecond remainder still gets one poll attempt, while keeping libc's millisecond argument representable.
        let partial_millisecond = remaining.subsec_nanos() % 1_000_000 != 0;
        let timeout_ms = remaining
            .as_millis()
            .saturating_add(u128::from(partial_millisecond))
            .clamp(1, i32::MAX as u128) as libc::c_int;
        let mut readiness = libc::pollfd {
            fd: master.as_raw_fd(),
            events: libc::POLLIN | libc::POLLHUP,
            revents: 0,
        };
        // SAFETY: Stack-owned `readiness` is writable for one `pollfd`, and `File` keeps the borrowed descriptor live through this bounded synchronous call.
        // `libc` retains neither pointer nor ownership.
        let ready = unsafe { libc::poll(&raw mut readiness, 1, timeout_ms) };
        if ready == -1 {
            let error = std::io::Error::last_os_error();
            if error.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error);
        }
        if ready == 0 {
            break;
        }

        match master.read(&mut chunk) {
            Ok(0) => break,
            Ok(count) => {
                let retained = count.min((1024 * 1024usize).saturating_sub(captured.len()));
                captured.extend_from_slice(&chunk[..retained]);
            }
            // Linux PTY masters report EIO after the last slave closes.
            // It is EOF for this capture, not a test failure.
            Err(error) if error.raw_os_error() == Some(libc::EIO) => break,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }

    Ok(captured)
}

fn sorted_json_keys(value: &serde_json::Value) -> serde_json::Value {
    // Sorting isolates the schema contract from serde emission order, so the golden changes only when fields are added or removed.
    let mut keys = value
        .as_object()
        .map(|object| object.keys().cloned().collect::<Vec<_>>())
        .unwrap_or_default();
    keys.sort_unstable();
    serde_json::Value::Array(keys.into_iter().map(serde_json::Value::String).collect())
}

fn read_pid_file(path: &std::path::Path, timeout: Duration) -> std::io::Result<libc::pid_t> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(contents) = fs::read_to_string(path) {
            if let Ok(pid) = contents.trim().parse::<libc::pid_t>() {
                return Ok(pid);
            }
        }
        thread::sleep(Duration::from_millis(10));
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        format!("did not receive fixture pid in {}", path.display()),
    ))
}

fn process_state(pid: libc::pid_t) -> std::io::Result<Option<char>> {
    let stat = match fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(stat) => stat,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    // `comm` may contain spaces or closing parentheses.
    // Linux places task state after the final `)`, matching production parsing.
    Ok(stat
        .rsplit_once(')')
        .and_then(|(_, fields)| fields.split_whitespace().next())
        .and_then(|state| state.chars().next()))
}

fn process_is_live(pid: libc::pid_t) -> std::io::Result<bool> {
    // A killed orphan may briefly remain a zombie until its new parent reaps it.
    // It executes no code and is not a surviving workload.
    Ok(process_state(pid)?.is_some_and(|state| state != 'Z'))
}

#[test]
fn two_stage_cat_cat_preserves_binary_stdout() -> std::io::Result<()> {
    // `cat ::: cat` makes stdout exactly the relayed stream.
    // Byte equality proves Pipeglass neither inspects nor changes its contents.
    let input_path = temp_path("binary-input");
    let input = deterministic_bytes(256 * 1024);
    fs::write(&input_path, &input)?;

    let output = run_pipeglass(&[
        "--quiet",
        "--",
        "cat",
        input_path.to_str().unwrap_or_default(),
        ":::",
        "cat",
    ])?;

    let _ = fs::remove_file(&input_path);

    assert!(output.status.success());
    assert_eq!(output.stdout, input);
    assert!(output.stderr.is_empty());
    Ok(())
}

#[test]
fn three_stage_cat_pipeline_preserves_binary_stdout() -> std::io::Result<()> {
    // Three stages require two concurrent edges, exposing any sequential blocking relay once pipe buffers fill.
    let input_path = temp_path("three-stage-input");
    let input = deterministic_bytes(384 * 1024);
    fs::write(&input_path, &input)?;

    let output = run_pipeglass(&[
        "--quiet",
        "--",
        "cat",
        input_path.to_str().unwrap_or_default(),
        ":::",
        "cat",
        ":::",
        "cat",
    ])?;

    let _ = fs::remove_file(&input_path);

    assert!(output.status.success());
    assert_eq!(output.stdout, input);
    assert!(output.stderr.is_empty());
    Ok(())
}

#[test]
fn json_report_contains_exact_edge_bytes() -> std::io::Result<()> {
    // The report counter comes from successful splice calls and must equal the exact stdout byte count.
    let input_path = temp_path("json-input");
    let report_path = temp_path("report.json");
    let input = deterministic_bytes(8192);
    fs::write(&input_path, &input)?;
    let _ = fs::remove_file(&report_path);

    let output = run_pipeglass(&[
        "--quiet",
        "--json",
        report_path.to_str().unwrap_or_default(),
        "--",
        "cat",
        input_path.to_str().unwrap_or_default(),
        ":::",
        "cat",
    ])?;

    assert!(output.status.success());
    assert_eq!(output.stdout, input);

    let report_text = fs::read_to_string(&report_path)?;
    let report: serde_json::Value =
        serde_json::from_str(&report_text).map_err(std::io::Error::other)?;

    let _ = fs::remove_file(&input_path);
    let _ = fs::remove_file(&report_path);

    assert_eq!(report["schema_version"], 2);
    assert_eq!(report["edges"][0]["kind"], "internal");
    assert_eq!(report["edges"][0]["bytes"], input.len() as u64);
    assert!(report["edges"][0]["active_duration_ns"].is_number());
    // A sub-second run has no complete peak window, so null avoids extrapolating a tiny scheduling interval into a misleading rate.
    assert!(report["edges"][0]["peak_window_bytes_per_second"].is_null());
    assert_eq!(report["stages"].as_array().map(Vec::len), Some(2));
    assert!(report["stages"][0]["observed_cpu_time_ns"].is_number());
    assert!(report["stages"][1]["observed_cpu_time_ns"].is_number());
    assert!(
        report["stages"][0]["max_rss_bytes"]
            .as_u64()
            .is_some_and(|v| v > 0)
    );
    assert!(matches!(
        report["stages"][0]["cpu_accounting_scope"].as_str(),
        Some("stage_root" | "cgroup_v2")
    ));
    assert_eq!(report["edges"][0]["final_state"], "producer_eof");
    assert!(report["edges"][0]["pressure_ratio"].is_number());
    assert!(report["edges"][0]["starvation_ratio"].is_number());
    assert!(report["edges"][0]["buffer_capacity_bytes"].is_number());
    assert_eq!(report["edges"][0]["buffer_mode"], "auto");
    assert_eq!(
        report["edges"][0]["buffer_degraded"].as_bool(),
        Some(
            report["edges"][0]["buffer_capacity_bytes"]
                != report["edges"][0]["buffer_target_bytes"]
        )
    );
    assert!(report["termination"].is_null());
    assert!(report["supervisor_failure"].is_null());
    assert!(
        report["started_at"]
            .as_str()
            .is_some_and(|timestamp| timestamp.ends_with('Z') && timestamp.contains('T'))
    );
    assert_eq!(report["pipeglass_version"], env!("CARGO_PKG_VERSION"));
    let schema: serde_json::Value =
        serde_json::from_str(include_str!("golden/report-schema-v2.json"))
            .map_err(std::io::Error::other)?;
    assert_eq!(sorted_json_keys(&report), schema["top_level"]);
    assert_eq!(
        sorted_json_keys(&report["stages"][0]),
        schema["stage_required"]
    );
    assert_eq!(
        sorted_json_keys(&report["stages"][0]["exit"]),
        schema["exit"]
    );
    assert_eq!(sorted_json_keys(&report["edges"][0]), schema["edge"]);
    Ok(())
}

#[test]
fn slow_consumer_reports_pressure_ratio() -> std::io::Result<()> {
    // The delayed consumer fills the downstream pipe while upstream bytes remain queued, exactly matching Pipeglass's pressure definition.
    let report_path = temp_path("pressure-report.json");
    let _ = fs::remove_file(&report_path);

    let output = run_pipeglass(&[
        "--quiet",
        "--json",
        report_path.to_str().unwrap_or_default(),
        "--",
        "yes",
        ":::",
        "sh",
        "-c",
        "sleep 0.2; dd bs=1 count=65536 of=/dev/null 2>/dev/null",
    ])?;

    assert!(!output.status.success());

    let report_text = fs::read_to_string(&report_path)?;
    let report: serde_json::Value =
        serde_json::from_str(&report_text).map_err(std::io::Error::other)?;

    let _ = fs::remove_file(&report_path);

    let pressure = report["edges"][0]["pressure_ratio"]
        .as_f64()
        .unwrap_or_default();
    assert!(pressure > 0.0 && pressure <= 1.0);
    Ok(())
}

#[test]
fn blocked_consumer_does_not_make_the_reactor_spin() -> std::io::Result<()> {
    // Full ingress stays level-trigger readable during the consumer stall.
    // The worker must switch its wait to POLLOUT or burn a core on queued ingress without moving bytes.
    let fixture = stream_fixture()?.to_string_lossy().into_owned();
    let mut child = Command::new(pipeglass_bin())
        .args([
            "--quiet",
            "--",
            &fixture,
            "produce",
            "--bytes",
            "8M",
            ":::",
            &fixture,
            "consume",
            "--read-chunk",
            "65536",
            "--initial-delay-ms",
            "800",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;

    thread::sleep(Duration::from_millis(150));
    let measured = (|| {
        let first = process_cpu_ticks(child.id())?;
        let interval = Duration::from_millis(300);
        thread::sleep(interval);
        let second = process_cpu_ticks(child.id())?;
        Ok::<_, std::io::Error>((second.saturating_sub(first), interval))
    })();
    let (consumed_ticks, interval) = match measured {
        Ok(measured) => measured,
        Err(error) => {
            terminate_timed_out_process(&mut child)?;
            return Err(error);
        }
    };

    let ticks_per_second = clock_ticks_per_second()?;
    // A 25% ceiling absorbs shared-runner scheduling and startup spillover while remaining well below the former one-core spin.
    let allowed_ticks = (ticks_per_second as f64 * interval.as_secs_f64() * 0.25).ceil() as u64 + 2;
    let status = wait_with_timeout(&mut child, Duration::from_secs(3))?;
    if status.is_none() {
        terminate_timed_out_process(&mut child)?;
    }

    assert_eq!(status.map(|status| status.success()), Some(true));
    assert!(
        consumed_ticks <= allowed_ticks,
        "blocked reactor consumed {consumed_ticks} ticks; allowed {allowed_ticks}"
    );
    Ok(())
}

#[test]
fn blocked_consumer_close_remains_a_normal_edge_completion() -> std::io::Result<()> {
    // The delayed consumer fills both internal pipes before closing unread.
    // An early consumer close must still reach a producer blocked on a full pipe.
    let fixture = stream_fixture()?.to_string_lossy().into_owned();
    let output = run_pipeglass(&[
        "--quiet",
        "--",
        &fixture,
        "produce",
        "--bytes",
        "8M",
        ":::",
        &fixture,
        "close-input",
        "--after-bytes",
        "0",
        "--initial-delay-ms",
        "300",
    ])?;

    assert_eq!(output.status.code(), Some(1));
    assert!(output.stderr.is_empty());
    Ok(())
}

#[test]
fn json_report_contains_multiple_edges() -> std::io::Result<()> {
    // Identical cat stages give every link the same byte count, making the multi-edge report assertion deterministic.
    let input_path = temp_path("json-multi-input");
    let report_path = temp_path("report-multi.json");
    let input = deterministic_bytes(4096);
    fs::write(&input_path, &input)?;
    let _ = fs::remove_file(&report_path);

    let output = run_pipeglass(&[
        "--quiet",
        "--json",
        report_path.to_str().unwrap_or_default(),
        "--",
        "cat",
        input_path.to_str().unwrap_or_default(),
        ":::",
        "cat",
        ":::",
        "cat",
    ])?;

    assert!(output.status.success());
    assert_eq!(output.stdout, input);

    let report_text = fs::read_to_string(&report_path)?;
    let report: serde_json::Value =
        serde_json::from_str(&report_text).map_err(std::io::Error::other)?;

    let _ = fs::remove_file(&input_path);
    let _ = fs::remove_file(&report_path);

    assert_eq!(report["edges"].as_array().map(Vec::len), Some(2));
    assert_eq!(report["edges"][0]["from"], 0);
    assert_eq!(report["edges"][0]["to"], 1);
    assert_eq!(report["edges"][0]["bytes"], input.len() as u64);
    assert_eq!(report["edges"][1]["from"], 1);
    assert_eq!(report["edges"][1]["to"], 2);
    assert_eq!(report["edges"][1]["bytes"], input.len() as u64);
    Ok(())
}

#[test]
fn peak_rate_uses_a_complete_one_second_window() -> std::io::Result<()> {
    // Keeping the producer alive beyond one metric window distinguishes a real peak sample from the intentional sub-second null.
    let report_path = temp_path("peak-window-report.json");
    let _ = fs::remove_file(&report_path);
    let output = run_pipeglass(&[
        "--quiet",
        "--json",
        report_path.to_str().unwrap_or_default(),
        "--",
        "sh",
        "-c",
        "dd if=/dev/zero bs=4096 count=128 2>/dev/null; sleep 1.1; dd if=/dev/zero bs=4096 count=128 2>/dev/null",
        ":::",
        "cat",
    ])?;

    assert!(output.status.success());
    let report: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&report_path)?).map_err(std::io::Error::other)?;
    let _ = fs::remove_file(&report_path);

    assert!(
        report["edges"][0]["peak_window_bytes_per_second"]
            .as_f64()
            .is_some_and(|rate| rate > 0.0)
    );
    Ok(())
}

#[test]
fn default_status_uses_pipefail() -> std::io::Result<()> {
    // The producer fails while the last stage succeeds, so pipefail still returns the producer's non-zero status.
    let output = run_pipeglass(&["--quiet", "--", "false", ":::", "true"])?;
    assert_eq!(output.status.code(), Some(1));
    Ok(())
}

#[test]
fn pipefail_returns_rightmost_non_zero_stage() -> std::io::Result<()> {
    // Explicit shell stages remain valid while Pipeglass itself still splits only on :::
    let output = run_pipeglass(&[
        "--quiet", "--", "sh", "-c", "exit 7", ":::", "true", ":::", "sh", "-c", "exit 3",
    ])?;
    assert_eq!(output.status.code(), Some(3));
    Ok(())
}

#[test]
fn duplicate_stage_names_are_disambiguated_in_failure_diagnostics() -> std::io::Result<()> {
    // Repeated executable names are normal in shell stages.
    // Final diagnostics use stable stage indexes without adding noise to the graph.
    let output = run_pipeglass(&[
        "--plain", "--", "sh", "-c", "exit 2", ":::", "sh", "-c", "exit 3",
    ])?;
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert_eq!(output.status.code(), Some(3));
    assert!(stderr.contains("stage 2 (`sh`) exited with status 3"));
    Ok(())
}

#[test]
fn early_consumer_close_propagates_to_producer() -> std::io::Result<()> {
    // `head` closes stdin after enough bytes.
    // Pipeglass must stop consuming `yes` rather than drain and discard an infinite producer.
    let output = run_pipeglass(&["--quiet", "--", "yes", ":::", "head", "-c", "1024"])?;

    assert_eq!(output.stdout.len(), 1024);
    assert!(!output.status.success());
    Ok(())
}

#[test]
fn supervisor_releases_external_stdin_and_stdout_endpoints() -> std::io::Result<()> {
    // Edge stages close external descriptors but remain alive.
    // Hidden supervisor copies must not delay upstream BrokenPipe or downstream EOF until root exit.
    let mut child = Command::new(pipeglass_bin())
        .args([
            "--quiet",
            "--",
            "sh",
            "-c",
            "exec 0<&-; exec 1>&-; sleep 30",
            ":::",
            "cat",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    thread::sleep(Duration::from_millis(250));

    let mut upstream = child
        .stdin
        .take()
        .ok_or_else(|| std::io::Error::other("missing upstream pipe"))?;
    let upstream_error = upstream
        .write_all(b"x")
        .err()
        .and_then(|error| error.raw_os_error());
    assert_eq!(upstream_error, Some(libc::EPIPE));

    let mut downstream = child
        .stdout
        .take()
        .ok_or_else(|| std::io::Error::other("missing downstream pipe"))?;
    let mut byte = [0u8; 1];
    assert_eq!(downstream.read(&mut byte)?, 0, "downstream EOF was delayed");

    // Normal signalfd shutdown cleans the intentionally sleeping stage group.
    send_child_signal(&child, libc::SIGINT)?;
    let status = wait_with_timeout(&mut child, Duration::from_secs(4))?
        .ok_or_else(|| std::io::Error::other("endpoint test cleanup timed out"))?;
    assert_eq!(status.code(), Some(130));
    Ok(())
}

#[test]
fn stages_restore_the_inherited_signal_mask_and_sigchld_disposition() -> std::io::Result<()> {
    // Pipeglass makes roots waitable and blocks signalfd signals temporarily.
    // Directly execed stages must inherit neither supervisor-only change.
    let action = MaybeUninit::<libc::sigaction>::zeroed();
    // SAFETY: Zero is valid intermediate `sigaction` storage.
    // Handler, mask, and flags are fully initialized below before any child-side syscall reads it, and no reference escapes during initialization.
    let mut action = unsafe { action.assume_init() };
    action.sa_sigaction = libc::SIG_IGN;
    // SAFETY: `sa_mask` is writable storage inside stack-owned `action` for the synchronous call.
    // `sigemptyset` retains no pointer or ownership.
    if unsafe { libc::sigemptyset(&raw mut action.sa_mask) } == -1 {
        return Err(std::io::Error::last_os_error());
    }
    let mut mask = MaybeUninit::<libc::sigset_t>::uninit();
    // SAFETY: Stack-owned `mask` is writable for synchronous `sigemptyset`, which initializes it completely before `sigaddset` and child-side SIG_SETMASK.
    // `libc` retains no pointer.
    if unsafe { libc::sigemptyset(mask.as_mut_ptr()) } == -1 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: Successful `sigemptyset` initialized the complete stack-owned mask before this read.
    let mut mask = unsafe { mask.assume_init() };
    // SAFETY: Initialized stack-owned `mask` remains writable for synchronous `sigaddset`.
    // SIGTERM is valid, and libc retains no pointer or ownership.
    if unsafe { libc::sigaddset(&raw mut mask, libc::SIGTERM) } == -1 {
        return Err(std::io::Error::last_os_error());
    }
    let mut command = Command::new(pipeglass_bin());
    command
        .arg("--quiet")
        .arg("--")
        // GNU `cat` opens this path immediately after exec, before a language runtime or shell could normalize the mask.
        // `/proc/self` names the stage configured directly by Pipeglass.
        .arg("cat")
        .arg("/proc/self/status")
        .arg(":::")
        .arg("cat")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    // SAFETY: The post-fork closure owns a copied, fully initialized `sigaction` and makes only the async-signal-safe synchronous `sigaction` call.
    // It does not allocate or lock, and libc retains no pointer before exec.
    unsafe {
        command.pre_exec(move || {
            if libc::sigaction(libc::SIGCHLD, &raw const action, std::ptr::null_mut()) == -1 {
                return Err(std::io::Error::last_os_error());
            }
            if libc::sigprocmask(libc::SIG_SETMASK, &raw const mask, std::ptr::null_mut()) == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let output = output_with_timeout(&mut command, PROCESS_TIMEOUT)?;
    assert!(output.status.success());
    let state = String::from_utf8(output.stdout).map_err(std::io::Error::other)?;
    let mask_value = |name: &str| -> std::io::Result<u64> {
        let value = state
            .lines()
            .find_map(|line| line.strip_prefix(name).map(str::trim))
            .ok_or_else(|| std::io::Error::other(format!("missing fixture field {name}")))?;
        u64::from_str_radix(value, 16).map_err(std::io::Error::other)
    };
    let blocked = mask_value("SigBlk:")?;
    let ignored = mask_value("SigIgn:")?;
    assert_ne!(
        blocked & (1u64 << (libc::SIGTERM - 1)),
        0,
        "stage signal state was {state:?}"
    );
    assert_ne!(
        ignored & (1u64 << (libc::SIGCHLD - 1)),
        0,
        "stage signal state was {state:?}"
    );
    assert_eq!(
        ignored & (1u64 << (libc::SIGPIPE - 1)),
        0,
        "stage inherited the Rust supervisor's ignored SIGPIPE: {state:?}"
    );
    Ok(())
}

#[test]
fn sigint_to_supervisor_terminates_pipeline_job() -> std::io::Result<()> {
    // Non-terminal children receive this signal only through the supervisor.
    let mut child = Command::new(pipeglass_bin())
        .args([
            "--quiet",
            "--refresh",
            "0.1",
            "--",
            "sh",
            "-c",
            "while :; do sleep 1; done",
            ":::",
            "cat",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;

    thread::sleep(Duration::from_millis(200));

    // The signal targets only Pipeglass, which must forward it to stage groups.
    send_child_signal(&child, libc::SIGINT)?;

    let status = wait_with_timeout(&mut child, Duration::from_secs(3))?;
    if status.is_none() {
        let _ = child.kill();
        let _ = child.wait();
    }

    let status = status.expect("pipeglass did not exit after SIGINT");
    assert!(!status.success());
    Ok(())
}

#[test]
fn terminal_ctrl_c_terminates_the_foreground_supervisor() -> std::io::Result<()> {
    // Direct SIGINT misses the terminal path: the tty driver translates Ctrl-C and targets the foreground process group.
    // A dedicated PTY reproduces that job- control boundary independently of the test runner.
    let (master, slave) = open_pseudo_terminal()?;
    // Query live slave attributes and change only controls used by this scenario.
    // `openpty`'s termios argument is input, so it remains null.
    let mut terminal_state = terminal_attributes(&slave)?;
    terminal_state.c_lflag |= libc::ISIG;
    terminal_state.c_cc[libc::VINTR] = 3;
    set_terminal_attributes(&slave, &terminal_state)?;

    let child_stdin = slave.try_clone()?;
    let child_stderr = slave.try_clone()?;
    let mut command = Command::new(pipeglass_bin());
    command
        .env("TERM", "xterm-256color")
        .args([
            "--refresh",
            "1",
            "--",
            "sh",
            "-c",
            "while :; do dd if=/dev/zero bs=1M count=1 status=none; sleep 0.08; done",
            ":::",
            "gzip",
            "-1",
        ])
        .stdin(Stdio::from(child_stdin))
        .stdout(Stdio::null())
        .stderr(Stdio::from(child_stderr));

    attach_controlling_terminal_before_exec(&mut command);

    let mut child = command.spawn()?;
    // Reusable `Command` retains configured `Stdio` after spawn.
    // Dropping it keeps the harness from holding the slave open and faking a descriptor leak.
    drop(command);
    drop(slave);

    let mut master = Some(master);
    let mut terminal_output = read_pty_until(
        master
            .as_mut()
            .expect("the pseudo-terminal master is still owned"),
        b"\x1b[?25l",
        Duration::from_secs(5),
    )?;
    if !terminal_output
        .windows(6)
        .any(|bytes| bytes == b"\x1b[?25l")
    {
        // Close the controlling terminal before returning so failed PTY startup cannot leak this pipeline into later tests.
        drop(master.take());
        if wait_with_timeout(&mut child, Duration::from_secs(1))?.is_none() {
            terminate_timed_out_process(&mut child)?;
        }
        return Err(std::io::Error::other(format!(
            "animated rendering did not become active; terminal output: {:?}",
            String::from_utf8_lossy(&terminal_output)
        )));
    }

    // Writing VINTR asks the tty driver to signal the foreground group, explicitly exercising semantics different from `kill(pid)`.
    if let Some(terminal) = master.as_mut() {
        terminal.write_all(&[3])?;
        terminal.flush()?;
    }

    let status = wait_with_timeout(&mut child, Duration::from_secs(2))?;
    if status.is_none() {
        // Closing the controlling terminal gives a stuck supervisor one bounded cleanup chance before the test kills its child.
        drop(master.take());
        if wait_with_timeout(&mut child, Duration::from_secs(1))?.is_none() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    let status = status.expect("terminal Ctrl-C did not terminate Pipeglass promptly");
    assert_eq!(status.code(), Some(130));

    let master = master
        .as_mut()
        .expect("the pseudo-terminal remains open after a prompt exit");
    let mut terminal_poll = libc::pollfd {
        fd: master.as_raw_fd(),
        events: libc::POLLHUP,
        revents: 0,
    };
    // SAFETY: Stack-owned `terminal_poll` is writable for one `pollfd`, and `master` keeps its fd live and borrowed throughout synchronous bounded poll.
    // `libc` retains neither pointer nor descriptor ownership.
    let poll_result = unsafe { libc::poll(&raw mut terminal_poll, 1, 500) };
    if poll_result == -1 {
        return Err(std::io::Error::last_os_error());
    }
    assert_ne!(
        terminal_poll.revents & libc::POLLHUP,
        0,
        "a stage kept the controlling terminal open after Ctrl-C"
    );

    // SAFETY: `master` owns a live fd borrowed for scalar-only synchronous `F_GETFL`.
    // `libc` retains nothing and leaves ownership with `master`.
    let current_flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    if current_flags == -1 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: The borrowed fd remains owned by `master`.
    // Scalar-only `F_SETFL` retains nothing.
    // Preserving flags while adding O_NONBLOCK bounds diagnostic drain even if a faulty child still holds the slave open.
    if unsafe {
        libc::fcntl(
            master.as_raw_fd(),
            libc::F_SETFL,
            current_flags | libc::O_NONBLOCK,
        )
    } == -1
    {
        return Err(std::io::Error::last_os_error());
    }

    match master.read_to_end(&mut terminal_output) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
        // Linux PTY masters report EIO rather than zero bytes after the final slave closes.
        // That is normal EOF for this drain.
        Err(error) if error.raw_os_error() == Some(libc::EIO) => {}
        Err(error) => return Err(error),
    }
    // Ctrl-C correctness includes cursor restoration.
    // A hidden cursor makes an exited command appear stuck.
    assert!(
        terminal_output
            .windows(6)
            .any(|bytes| bytes == b"\x1b[?25l")
    );
    assert!(
        terminal_output
            .windows(6)
            .any(|bytes| bytes == b"\x1b[?25h")
    );
    Ok(())
}

#[test]
fn foreground_stage_can_read_and_forward_terminal_input() -> std::io::Result<()> {
    // A background process group would get SIGTTIN when reading the terminal.
    let (mut master, slave) = open_pseudo_terminal()?;
    // Disabled echo ensures observed bytes come from the supervised pipeline, not the terminal line discipline.
    let mut terminal_state = terminal_attributes(&slave)?;
    terminal_state.c_lflag |= libc::ISIG | libc::ICANON;
    terminal_state.c_lflag &= !libc::ECHO;
    terminal_state.c_cc[libc::VEOF] = 4;
    set_terminal_attributes(&slave, &terminal_state)?;

    let child_stdin = slave.try_clone()?;
    let child_stdout = slave.try_clone()?;
    let mut command = Command::new(pipeglass_bin());
    command
        .env("TERM", "xterm-256color")
        .args(["--quiet", "--", "cat", ":::", "cat"])
        .stdin(Stdio::from(child_stdin))
        .stdout(Stdio::from(child_stdout))
        .stderr(Stdio::null());
    attach_controlling_terminal_before_exec(&mut command);
    let mut child = command.spawn()?;
    drop(command);
    drop(slave);

    master.write_all(b"terminal-probe\n")?;
    master.flush()?;
    let output = read_pty_until(&mut master, b"terminal-probe", Duration::from_secs(2))?;
    assert!(
        output
            .windows(b"terminal-probe".len())
            .any(|bytes| bytes == b"terminal-probe"),
        "foreground input was not relayed: {:?}",
        String::from_utf8_lossy(&output)
    );
    master.write_all(&[4])?;
    master.flush()?;
    let status = wait_with_timeout(&mut child, Duration::from_secs(3))?;
    if status.is_none() {
        let _ = child.kill();
        let _ = child.wait();
    }
    assert!(status.is_some_and(|status| status.success()));
    Ok(())
}

#[test]
fn sigint_after_edges_complete_still_terminates_waited_stage() -> std::io::Result<()> {
    // `true` closes the edge while the last stage runs without stdin.
    // Pidfds keep the reactor alive for signalfd forwarding instead of blocking in `Child::wait`.
    let mut child = Command::new(pipeglass_bin())
        .args(["--quiet", "--", "true", ":::", "sh", "-c", "sleep 30"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;

    thread::sleep(Duration::from_millis(200));

    send_child_signal(&child, libc::SIGINT)?;

    let status = wait_with_timeout(&mut child, Duration::from_secs(3))?;
    if status.is_none() {
        let _ = child.kill();
        let _ = child.wait();
    }

    let status = status.expect("pipeglass did not forward SIGINT while waiting for pidfd");
    assert!(!status.success());
    Ok(())
}

#[test]
fn sigquit_is_supervised_and_leaves_no_stage_root() -> std::io::Result<()> {
    // Ctrl-\ is a normal terminal termination request.
    // Default disposition would kill only Pipeglass because stages usually occupy separate groups.
    let mut child = Command::new(pipeglass_bin())
        .args(["--quiet", "--", "sleep", "30", ":::", "cat"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    thread::sleep(Duration::from_millis(200));
    let stage_pids = fs::read_to_string(format!("/proc/{0}/task/{0}/children", child.id()))?
        .split_whitespace()
        .filter_map(|value| value.parse::<libc::pid_t>().ok())
        .collect::<Vec<_>>();

    send_child_signal(&child, libc::SIGQUIT)?;
    let status = wait_with_timeout(&mut child, Duration::from_secs(4))?
        .ok_or_else(|| std::io::Error::other("SIGQUIT cleanup timed out"))?;
    assert_eq!(status.code(), Some(128 + libc::SIGQUIT));

    for stage_pid in stage_pids {
        let alive = process_exists(stage_pid)?;
        if alive {
            // Failure cleanup targets only the recorded direct-child group.
            let _ = send_process_group_signal(stage_pid, libc::SIGKILL);
        }
        assert!(!alive, "stage {stage_pid} survived supervised SIGQUIT");
    }
    Ok(())
}

#[test]
fn suspend_and_resume_are_forwarded_to_pipeline_job() -> std::io::Result<()> {
    // Direct signals exercise Pipeglass forwarding.
    // A real terminal targets the foreground group, where the same callback releases and later reclaims the renderer's two lines around suspension.
    let mut child = Command::new(pipeglass_bin())
        .args(["--quiet", "--", "sleep", "30", ":::", "cat"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    thread::sleep(Duration::from_millis(200));
    let stage_pids = fs::read_to_string(format!("/proc/{0}/task/{0}/children", child.id()))?
        .split_whitespace()
        .filter_map(|value| value.parse::<libc::pid_t>().ok())
        .collect::<Vec<_>>();
    if stage_pids.len() != 2 {
        terminate_timed_out_process(&mut child)?;
        panic!("expected two stage roots, observed {stage_pids:?}");
    }

    // Pipeglass must forward the request before stopping itself with SIGSTOP.
    send_child_signal(&child, libc::SIGTSTP)?;
    let stopped_deadline = Instant::now() + Duration::from_secs(2);
    let mut supervisor_stopped = false;
    while Instant::now() < stopped_deadline {
        let mut raw_status = 0;
        // SAFETY: Scalar PID identifies exactly the locally owned `Child`.
        // The local status slot lives through `waitpid`, which retains no pointer.
        // WUNTRACED observes the stop without reaping the child.
        let observed = unsafe {
            libc::waitpid(
                child.id() as libc::pid_t,
                &raw mut raw_status,
                libc::WUNTRACED | libc::WNOHANG,
            )
        };
        if observed == -1 {
            return Err(std::io::Error::last_os_error());
        }
        if observed > 0 && libc::WIFSTOPPED(raw_status) {
            supervisor_stopped = true;
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    if !supervisor_stopped {
        // SIGCONT permits cleanup if stopping raced with final observation.
        let _ = send_child_signal(&child, libc::SIGCONT);
        terminate_timed_out_process(&mut child)?;
        panic!("Pipeglass did not enter a stopped state after SIGTSTP");
    }
    let stage_stop_deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < stage_stop_deadline
        && !stage_pids
            .iter()
            .all(|pid| process_state(*pid).is_ok_and(|state| state == Some('T')))
    {
        thread::sleep(Duration::from_millis(10));
    }
    let stages_stopped = stage_pids
        .iter()
        .all(|pid| process_state(*pid).is_ok_and(|state| state == Some('T')));

    // Resuming Pipeglass must forward SIGCONT across the pipeline job boundary.
    send_child_signal(&child, libc::SIGCONT)?;
    let resumed_deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < resumed_deadline
        && stage_pids
            .iter()
            .any(|pid| process_state(*pid).is_ok_and(|state| state == Some('T')))
    {
        thread::sleep(Duration::from_millis(10));
    }
    let stages_resumed = stage_pids
        .iter()
        .all(|pid| process_state(*pid).is_ok_and(|state| state != Some('T')));

    // Cancellation confirms resume left later signal handling attached.
    send_child_signal(&child, libc::SIGINT)?;
    let status = wait_with_timeout(&mut child, Duration::from_secs(4))?;
    if status.is_none() {
        terminate_timed_out_process(&mut child)?;
    }
    assert!(stages_stopped, "SIGTSTP was not forwarded to every stage");
    assert!(stages_resumed, "SIGCONT did not resume every stage");
    assert_eq!(status.and_then(|status| status.code()), Some(130));
    Ok(())
}

#[test]
fn graceful_stage_handlers_do_not_turn_interrupt_into_success_summary() -> std::io::Result<()> {
    // Both roots translate SIGINT to status 0.
    // The supervisor cancellation cause still controls its own exit and final message.
    let handler = "trap 'exit 0' INT; while :; do sleep 0.05; done";
    let report_path = temp_path("interrupt-report.json");
    let _ = fs::remove_file(&report_path);
    let child = Command::new(pipeglass_bin())
        .args(["--plain", "--json"])
        .arg(&report_path)
        .args(["--", "sh", "-c", handler, ":::", "sh", "-c", handler])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;
    thread::sleep(Duration::from_millis(250));
    send_child_signal(&child, libc::SIGINT)?;
    let output = finish_child_with_captured_stderr(child, Duration::from_secs(4))?;

    assert_eq!(output.0.code(), Some(130));
    let summary = String::from_utf8_lossy(&output.1);
    assert!(summary.contains("interrupted by SIGINT"));
    assert!(!summary.contains("exited successfully"));
    let report: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&report_path)?).map_err(std::io::Error::other)?;
    let _ = fs::remove_file(&report_path);
    assert_eq!(report["termination"]["kind"], "signal");
    assert_eq!(report["termination"]["name"], "SIGINT");
    assert_eq!(report["termination"]["value"], libc::SIGINT);
    let schema: serde_json::Value =
        serde_json::from_str(include_str!("golden/report-schema-v2.json"))
            .map_err(std::io::Error::other)?;
    assert_eq!(
        sorted_json_keys(&report["termination"]),
        schema["termination"]
    );
    Ok(())
}

#[test]
fn ignored_interrupt_escalates_after_shutdown_grace() -> std::io::Result<()> {
    // A stage may trap the forwarded signal.
    // The monotonic shutdown timer escalates independently of a slow render cadence while reporting the original interrupt.
    let mut child = Command::new(pipeglass_bin())
        .args([
            "--quiet",
            "--",
            "sh",
            "-c",
            "trap '' INT TERM; while :; do sleep 1; done",
            ":::",
            "cat",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;

    thread::sleep(Duration::from_millis(300));
    let started = Instant::now();

    // Pipeglass owns group forwarding and escalation for this request.
    send_child_signal(&child, libc::SIGINT)?;

    let status = wait_with_timeout(&mut child, Duration::from_secs(4))?;
    if status.is_none() {
        let _ = child.kill();
        let _ = child.wait();
    }
    let status = status.expect("pipeglass did not escalate ignored SIGINT");
    assert_eq!(status.code(), Some(130));
    assert!(started.elapsed() >= Duration::from_secs(2));
    Ok(())
}

#[test]
fn second_termination_signal_escalates_without_waiting_for_grace() -> std::io::Result<()> {
    // Repeated cancellation requests immediate escalation rather than restarting or waiting out the normal two-second TERM grace.
    let mut child = Command::new(pipeglass_bin())
        .args([
            "--quiet",
            "--",
            "sh",
            "-c",
            "trap '' INT TERM; while :; do sleep 1; done",
            ":::",
            "cat",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    thread::sleep(Duration::from_millis(250));
    let started = Instant::now();

    // Both signals target the supervisor.
    // `signalfd` owns forwarding and escalation.
    send_child_signal(&child, libc::SIGINT)?;
    thread::sleep(Duration::from_millis(100));
    send_child_signal(&child, libc::SIGTERM)?;
    let status = wait_with_timeout(&mut child, Duration::from_secs(2))?;
    if status.is_none() {
        terminate_timed_out_process(&mut child)?;
    }

    assert_eq!(status.and_then(|status| status.code()), Some(130));
    assert!(started.elapsed() < Duration::from_secs(2));
    Ok(())
}

#[test]
fn cancellation_tracks_a_stage_root_that_changes_process_group() -> std::io::Result<()> {
    // The second root starts a new session, so its original group can no longer reach it.
    // Cancellation must inspect procfs and signal the moved root directly.
    let fixture = stream_fixture()?.to_string_lossy().into_owned();
    let ready_path = temp_path("moved-group-ready");
    let _ = fs::remove_file(&ready_path);
    let mut command = Command::new(pipeglass_bin());
    command
        .env("TERM", "xterm-256color")
        .args([
            "--quiet",
            "--",
            &fixture,
            "hold-open",
            "--sleep-ms",
            "30000",
            ":::",
            &fixture,
            "move-group",
            "--ready-file",
        ])
        .arg(&ready_path)
        .args(["--sleep-ms", "30000"])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut child = command.spawn()?;
    let moved_root = read_pid_file(&ready_path, Duration::from_secs(2))?;
    assert!(process_is_live(moved_root)?);
    let started = Instant::now();

    // Pipeglass must find the moved root without signalling the test runner.
    send_child_signal(&child, libc::SIGINT)?;
    let status = wait_with_timeout(&mut child, Duration::from_secs(2))?;
    if status.is_none() {
        terminate_timed_out_process(&mut child)?;
    }
    let root_alive = process_is_live(moved_root)?;
    if root_alive {
        let _ = send_process_signal(moved_root, libc::SIGKILL);
    }
    let _ = fs::remove_file(&ready_path);

    assert_eq!(status.and_then(|status| status.code()), Some(130));
    assert!(
        !root_alive,
        "stage root survived after changing process group"
    );
    assert!(started.elapsed() < Duration::from_secs(2));
    Ok(())
}

#[test]
fn cancellation_has_a_hard_bound_for_detached_pipe_holders() -> std::io::Result<()> {
    // Both roots exit after moving descendants into separate sessions.
    // One keeps the producer writer and another the consumer reader, leaving no readiness or remembered group for SIGKILL.
    // The post-kill drain deadline must close the edge.
    let fixture = stream_fixture()?.to_string_lossy().into_owned();
    let producer_pid_path = temp_path("escaped-producer-pid");
    let consumer_pid_path = temp_path("escaped-consumer-pid");
    let report_path = temp_path("escaped-holder-report.json");
    for path in [&producer_pid_path, &consumer_pid_path, &report_path] {
        let _ = fs::remove_file(path);
    }
    let mut child = Command::new(pipeglass_bin());
    child
        .args(["--quiet", "--json"])
        .arg(&report_path)
        .args(["--", &fixture, "escape-group", "--pid-file"])
        .arg(&producer_pid_path)
        .args([
            "--retain-stdin",
            "0",
            "--sleep-ms",
            "30000",
            ":::",
            &fixture,
            "escape-group",
            "--pid-file",
        ])
        .arg(&consumer_pid_path)
        .args(["--retain-stdin", "1", "--sleep-ms", "30000"])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut child = child.spawn()?;
    let producer = read_pid_file(&producer_pid_path, Duration::from_secs(2))?;
    let consumer = read_pid_file(&consumer_pid_path, Duration::from_secs(2))?;
    let started = Instant::now();

    // Detached fixture PIDs are cleaned after Pipeglass's result is observed.
    send_child_signal(&child, libc::SIGINT)?;
    let status = wait_with_timeout(&mut child, Duration::from_secs(4))?;
    if status.is_none() {
        terminate_timed_out_process(&mut child)?;
    }
    let elapsed = started.elapsed();
    let report = fs::read_to_string(&report_path)
        .ok()
        .and_then(|text| serde_json::from_str::<serde_json::Value>(&text).ok());
    for pid in [producer, consumer] {
        // Detached holders may outlive Pipeglass, never the test.
        let _ = send_process_signal(pid, libc::SIGKILL);
    }
    for path in [&producer_pid_path, &consumer_pid_path, &report_path] {
        let _ = fs::remove_file(path);
    }

    assert_eq!(status.and_then(|status| status.code()), Some(130));
    assert!(elapsed >= Duration::from_secs(2));
    assert!(elapsed < Duration::from_secs(4));
    assert_eq!(
        report
            .as_ref()
            .and_then(|report| report["edges"][0]["final_state"].as_str()),
        Some("cancelled")
    );
    Ok(())
}

#[test]
fn cancellation_kills_a_descendant_after_its_stage_root_exits() -> std::io::Result<()> {
    // The first root exits after creating a signal-ignoring group child.
    // Cleanup must remember that PGID and escalate the orphan rather than equating root exit with complete stage exit.
    let pid_path = temp_path("orphan-descendant-pid");
    let _ = fs::remove_file(&pid_path);
    let script = format!(
        "(trap '' INT TERM HUP QUIT; exec sleep 30) </dev/null >/dev/null 2>&1 & echo $! > '{}'; exit 0",
        pid_path.display()
    );
    let mut child = Command::new(pipeglass_bin())
        .args(["--quiet", "--", "sh", "-c", &script, ":::", "sleep", "30"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    let descendant = read_pid_file(&pid_path, Duration::from_secs(2))?;
    assert!(process_is_live(descendant)?);

    // The supervisor must signal both the live root and remembered old group.
    send_child_signal(&child, libc::SIGINT)?;
    let status = wait_with_timeout(&mut child, Duration::from_secs(4))?;
    if status.is_none() {
        terminate_timed_out_process(&mut child)?;
    }
    let descendant_alive = process_is_live(descendant)?;
    if descendant_alive {
        // Failure cleanup prevents the 30-second fixture from leaking.
        let _ = send_process_signal(descendant, libc::SIGKILL);
    }
    let _ = fs::remove_file(&pid_path);

    assert_eq!(status.and_then(|status| status.code()), Some(130));
    assert!(!descendant_alive, "orphan descendant survived cancellation");
    Ok(())
}

#[test]
fn no_pipefail_uses_final_stage_status() -> std::io::Result<()> {
    // With --no-pipefail, the same pipeline follows the last stage status.
    let output = run_pipeglass(&["--quiet", "--no-pipefail", "--", "false", ":::", "true"])?;
    assert_eq!(output.status.code(), Some(0));
    Ok(())
}

#[test]
fn non_tty_summary_contains_no_ansi_escape_sequences() -> std::io::Result<()> {
    // Captured stderr is non-terminal, requiring plain final output without cursor movement or color escapes.
    let input_path = temp_path("ansi-input");
    fs::write(&input_path, b"abc")?;

    let output = run_pipeglass(&[
        "--",
        "cat",
        input_path.to_str().unwrap_or_default(),
        ":::",
        "cat",
    ])?;

    let _ = fs::remove_file(&input_path);

    assert!(output.status.success());
    assert_eq!(output.stdout, b"abc");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("cat ━") || stderr.contains("cat -"));
    assert!(stderr.contains('✓') || stderr.contains("ok "));
    assert!(!stderr.contains('\u{1b}'));
    Ok(())
}

#[test]
fn quiet_mode_forwards_child_stderr_byte_for_byte() -> std::io::Result<()> {
    // Quiet suppresses Pipeglass status, never child stderr.
    // Octal escapes exercise non-text bytes without supervisor-side stream inspection.
    let output = run_pipeglass(&[
        "--quiet",
        "--",
        "sh",
        "-c",
        "printf '\\001err\\377' >&2; printf ok",
        ":::",
        "cat",
    ])?;

    assert!(output.status.success());
    assert_eq!(output.stdout, b"ok");
    assert_eq!(output.stderr, [1, b'e', b'r', b'r', 255]);
    Ok(())
}

#[test]
fn non_tty_summary_starts_after_a_partial_child_stderr_line() -> std::io::Result<()> {
    // A synthesized Pipeglass status needs its own boundary after an unterminated child line in captured logs.
    let output = run_pipeglass(&[
        "--plain",
        "--",
        "sh",
        "-c",
        "printf partial-diagnostic >&2; printf ok",
        ":::",
        "cat",
    ])?;

    assert!(output.status.success());
    assert_eq!(output.stdout, b"ok");
    assert!(
        output.stderr.starts_with(b"partial-diagnostic\n"),
        "captured stderr was {:?}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        !output
            .stderr
            .windows(b"partial-diagnostic\xe2\x9c\x93".len())
            .any(|window| window == b"partial-diagnostic\xe2\x9c\x93")
    );
    Ok(())
}

#[test]
fn requested_json_report_failure_is_fatal_even_when_quiet() -> std::io::Result<()> {
    // A requested machine-readable artifact is part of command success, and quiet mode still exposes fatal supervisor diagnostics.
    // The marker also proves path preparation fails before a side-effecting first stage runs.
    let marker = temp_path("report-preflight-marker");
    let _ = fs::remove_file(&marker);
    let script = format!("printf ran > '{}'", marker.display());
    let mut command = Command::new(pipeglass_bin());
    command.args([
        "--quiet",
        "--json",
        "/proc/pipeglass-report.json",
        "--",
        "sh",
        "-c",
    ]);
    command.arg(script).args([":::", "true"]);
    let output = output_with_timeout(&mut command, PROCESS_TIMEOUT)?;

    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("pipeglass-report.json"));
    assert!(
        !marker.exists(),
        "a stage ran before report preflight failed"
    );
    Ok(())
}

#[test]
fn explicit_buffer_size_rejects_kernel_rounding() -> std::io::Result<()> {
    // Linux rounds tiny pipe requests to at least one page per physical pipe.
    // Explicit mode reports that mismatch instead of silently changing buffering.
    let output = run_pipeglass(&["--quiet", "--buffer-size", "1", "--", "true", ":::", "true"])?;

    assert_eq!(output.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("Linux rounded the ingress/egress pipes to")
    );
    Ok(())
}

#[test]
fn semantic_cli_validation_uses_usage_exit_status() -> std::io::Result<()> {
    // Both syntax and validation errors must return status 2.
    let output = run_pipeglass(&["--quiet", "--refresh", "0", "--", "true", ":::", "true"])?;

    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("--refresh"));
    Ok(())
}

#[test]
fn startup_failure_terminates_stubborn_earlier_stage() -> std::io::Result<()> {
    // The first stage ignores TERM, so startup rollback must escalate after the second executable fails instead of hanging.
    let started = Instant::now();
    let output = run_pipeglass(&[
        "--quiet",
        "--",
        "sh",
        "-c",
        "trap '' TERM; sleep 30",
        ":::",
        "/definitely/missing/pipeglass-command",
    ])?;

    assert!(!output.status.success());
    assert!(started.elapsed() < Duration::from_secs(4));
    Ok(())
}

#[test]
fn json_report_preserves_non_utf8_argv_bytes() -> std::io::Result<()> {
    // Exec uses the original `OsString`.
    // Readable JSON argv remains ergonomic while `argv_bytes_hex` preserves exact Linux bytes when needed.
    let report_path = temp_path("non-utf8-report.json");
    let _ = fs::remove_file(&report_path);
    let invalid = OsString::from_vec(vec![b'a', 0xff]);
    let mut command = Command::new(pipeglass_bin());
    command
        .arg("--quiet")
        .arg("--json")
        .arg(&report_path)
        .arg("--")
        .arg("sh")
        .arg("-c")
        .arg("exit 0")
        .arg(invalid)
        .arg(":::")
        .arg("true");
    let output = output_with_timeout(&mut command, PROCESS_TIMEOUT)?;

    assert!(output.status.success());
    let report: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&report_path)?).map_err(std::io::Error::other)?;
    let _ = fs::remove_file(&report_path);

    assert_eq!(report["stages"][0]["argv_bytes_hex"][3], "61ff");
    assert!(report["stages"][1].get("argv_bytes_hex").is_none());
    let schema: serde_json::Value =
        serde_json::from_str(include_str!("golden/report-schema-v2.json"))
            .map_err(std::io::Error::other)?;
    let mut expected_stage_keys = schema["stage_required"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    expected_stage_keys.push(serde_json::Value::String("argv_bytes_hex".to_string()));
    expected_stage_keys.sort_by(|left, right| left.as_str().cmp(&right.as_str()));
    assert_eq!(
        sorted_json_keys(&report["stages"][0]),
        serde_json::Value::Array(expected_stage_keys)
    );
    Ok(())
}

#[test]
fn no_color_keeps_live_cursor_control_and_forwards_stderr() -> std::io::Result<()> {
    let (mut master, slave) = open_pseudo_terminal()?;
    let mut command = Command::new(pipeglass_bin());
    command
        .env("TERM", "xterm")
        .env("LANG", "C.UTF-8")
        .args([
            "--no-color",
            "--",
            "sh",
            "-c",
            "sleep 0.15; printf child-error >&2; sleep 0.15; printf data",
            ":::",
            "cat",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::from(slave));
    let mut child = command.spawn()?;
    drop(command);
    let status = wait_with_timeout(&mut child, Duration::from_secs(3))?;
    if status.is_none() {
        terminate_timed_out_process(&mut child)?;
    }
    let status = status.expect("Pipeglass did not finish the bounded PTY scenario");

    let mut captured = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        match master.read(&mut chunk) {
            Ok(0) => break,
            Ok(count) => captured.extend_from_slice(&chunk[..count]),
            // Linux PTY masters commonly report EIO after final slave close.
            // It is EOF for this capture.
            Err(error) if error.raw_os_error() == Some(libc::EIO) => break,
            Err(error) => return Err(error),
        }
    }

    assert!(status.success());
    assert!(
        captured
            .windows(b"child-error".len())
            .any(|window| window == b"child-error")
    );
    assert!(
        captured
            .windows(b"child-error\r\n".len())
            .any(|window| window == b"child-error\r\n")
    );
    assert!(captured.windows(6).any(|window| window == b"\x1b[?25l"));
    assert!(!captured.windows(5).any(|window| window == b"\x1b[33m"));
    // Disabling color removes alert and rate styling while independent ANSI cursor control remains active for stable redraws.
    assert!(!captured.windows(5).any(|window| window == b"\x1b[36m"));
    Ok(())
}

#[test]
fn eight_stage_pipeline_relays_every_independent_edge() -> std::io::Result<()> {
    // Check all seven edges for lost bytes under concurrent load.
    let fixture = stream_fixture()?.to_string_lossy().into_owned();
    let report_path = temp_path("eight-stage-report.json");
    let _ = fs::remove_file(&report_path);
    let mut command = Command::new(pipeglass_bin());
    command.args(["--quiet", "--json"]).arg(&report_path).args([
        "--", &fixture, "produce", "--bytes", "1M", "--chunk", "4093",
    ]);
    for read_chunk in ["769", "773", "787", "797", "809", "811"] {
        command.args([
            ":::",
            &fixture,
            "transform",
            "--read-chunk",
            read_chunk,
            "--write-ratio",
            "1",
        ]);
    }
    command.args([":::", &fixture, "consume", "--read-chunk", "821"]);
    let output = output_with_timeout(&mut command, PROCESS_TIMEOUT)?;
    let report: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&report_path)?).map_err(std::io::Error::other)?;
    let _ = fs::remove_file(&report_path);

    assert!(output.status.success());
    let edges = report["edges"]
        .as_array()
        .ok_or_else(|| std::io::Error::other("report edges are not an array"))?;
    assert_eq!(edges.len(), 7);
    assert!(edges.iter().all(|edge| edge["bytes"] == 1_048_576));
    Ok(())
}

#[test]
fn deterministic_fixture_reports_volume_changing_edges() -> std::io::Result<()> {
    // The transformer emits one byte for every four it reads.
    let fixture = stream_fixture()?.to_string_lossy().into_owned();
    let report_path = temp_path("transform-report.json");
    let _ = fs::remove_file(&report_path);
    let output = run_pipeglass(&[
        "--quiet",
        "--json",
        report_path.to_str().unwrap_or_default(),
        "--",
        &fixture,
        "produce",
        "--bytes",
        "1M",
        "--chunk",
        "4093",
        ":::",
        &fixture,
        "transform",
        "--read-chunk",
        "777",
        "--write-ratio",
        "0.25",
        ":::",
        &fixture,
        "consume",
    ])?;

    assert!(output.status.success());
    assert!(output.stdout.is_empty());
    let report: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&report_path)?).map_err(std::io::Error::other)?;
    let _ = fs::remove_file(&report_path);
    assert_eq!(report["edges"][0]["bytes"], 1_048_576);
    assert_eq!(report["edges"][1]["bytes"], 262_144);
    Ok(())
}

#[test]
fn deterministic_slow_producer_reports_starvation() -> std::io::Result<()> {
    // Two 200 ms pauses each span a full 100 ms sample after the consumer drains its pipe.
    // Shorter gaps can fall entirely between observations.
    let fixture = stream_fixture()?.to_string_lossy().into_owned();
    let report_path = temp_path("starvation-report.json");
    let _ = fs::remove_file(&report_path);
    let output = run_pipeglass(&[
        "--quiet",
        "--json",
        report_path.to_str().unwrap_or_default(),
        "--",
        &fixture,
        "produce",
        "--bytes",
        "8K",
        "--chunk",
        "4096",
        "--delay-ms",
        "200",
        ":::",
        &fixture,
        "consume",
    ])?;

    assert!(output.status.success());
    let report: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&report_path)?).map_err(std::io::Error::other)?;
    let _ = fs::remove_file(&report_path);
    assert!(
        report["edges"][0]["starvation_ratio"]
            .as_f64()
            .is_some_and(|ratio| ratio > 0.1 && ratio <= 1.0)
    );
    Ok(())
}

#[test]
fn idle_consumer_close_reaches_producer_before_its_first_write() -> std::io::Result<()> {
    // The consumer exits during producer idle time.
    // The first write should fail with BrokenPipe once the consumer is gone.
    let fixture = stream_fixture()?.to_string_lossy().into_owned();
    let output = run_pipeglass(&[
        "--quiet",
        "--",
        &fixture,
        "produce",
        "--bytes",
        "4096",
        "--initial-delay-ms",
        "150",
        ":::",
        &fixture,
        "close-input",
        "--after-bytes",
        "0",
    ])?;

    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    Ok(())
}

#[test]
fn json_records_each_stage_observed_duration() -> std::io::Result<()> {
    // The producer fails immediately while the consumer stays alive, making a shared pipeline duration visibly wrong.
    let fixture = stream_fixture()?.to_string_lossy().into_owned();
    let report_path = temp_path("stage-duration-report.json");
    let _ = fs::remove_file(&report_path);
    let output = run_pipeglass(&[
        "--quiet",
        "--json",
        report_path.to_str().unwrap_or_default(),
        "--",
        &fixture,
        "fail",
        "--after-bytes",
        "0",
        "--exit-code",
        "42",
        ":::",
        &fixture,
        "consume",
        "--initial-delay-ms",
        "300",
    ])?;

    assert_eq!(output.status.code(), Some(42));
    let report: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&report_path)?).map_err(std::io::Error::other)?;
    let _ = fs::remove_file(&report_path);
    let failed_ns = report["stages"][0]["elapsed_ns"]
        .as_u64()
        .unwrap_or_default();
    let consumer_ns = report["stages"][1]["elapsed_ns"]
        .as_u64()
        .unwrap_or_default();
    assert!(consumer_ns >= 250_000_000);
    assert!(consumer_ns.saturating_sub(failed_ns) >= 50_000_000);
    Ok(())
}

#[test]
fn closed_stderr_does_not_replace_pipeline_status_with_panic() -> std::io::Result<()> {
    // A log collector may disappear before final output.
    // Pipeglass keeps successful pipeline status instead of returning Rust panic status 101.
    let (reader, writer) = UnixStream::pair()?;
    drop(reader);
    let writer: OwnedFd = writer.into();
    let mut command = Command::new(pipeglass_bin());
    command
        .env("TERM", "xterm-256color")
        .args(["--", "true", ":::", "true"])
        .stdout(Stdio::null())
        .stderr(Stdio::from(writer));
    let mut child = command.spawn()?;
    let status = wait_with_timeout(&mut child, Duration::from_secs(3))?;
    if status.is_none() {
        terminate_timed_out_process(&mut child)?;
    }

    assert!(status.is_some_and(|status| status.success()));
    Ok(())
}

#[test]
fn quiet_mode_does_not_wait_for_descendant_inherited_stderr() -> std::io::Result<()> {
    // Inherited stderr must not keep the supervisor waiting on a descendant.
    let pid_path = temp_path("background-pid");
    let _ = fs::remove_file(&pid_path);
    let script = format!(
        "sleep 5 </dev/null >/dev/null & echo $! > '{}'",
        pid_path.display()
    );
    let mut child = Command::new(pipeglass_bin())
        .args(["--quiet", "--", "sh", "-c", &script, ":::", "cat"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    let status = wait_with_timeout(&mut child, Duration::from_secs(2))?;
    if status.is_none() {
        terminate_timed_out_process(&mut child)?;
    }

    if let Ok(pid) = fs::read_to_string(&pid_path) {
        if let Ok(pid) = pid.trim().parse::<libc::pid_t>() {
            // The dedicated fixture PID may not outlive this test.
            let _ = send_process_signal(pid, libc::SIGKILL);
        }
    }
    let _ = fs::remove_file(&pid_path);
    assert!(status.is_some_and(|status| status.success()));
    Ok(())
}

#[test]
fn exited_producer_with_stalled_consumer_does_not_spin() -> std::io::Result<()> {
    // A closed ingress stays readable while egress is full.
    // The worker must sleep on output readiness until the consumer resumes.
    let fixture = stream_fixture()?.to_string_lossy().into_owned();
    let child = Command::new(pipeglass_bin())
        .args([
            "--quiet",
            "--",
            &fixture,
            "produce",
            "--bytes",
            "49152",
            ":::",
            &fixture,
            "consume",
            "--initial-delay-ms",
            "600",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    let pid = child.id() as libc::pid_t;
    let mut status: libc::c_int = 0;
    let mut rusage = MaybeUninit::<libc::rusage>::zeroed();
    loop {
        // SAFETY: `pid` identifies the locally spawned `Child`.
        // `status` and `rusage` are writable stack storage for synchronous `wait4`.
        let rc = unsafe { libc::wait4(pid, &raw mut status, 0, rusage.as_mut_ptr()) };
        if rc != -1 {
            break;
        }
        let err = std::io::Error::last_os_error();
        if err.kind() != std::io::ErrorKind::Interrupted {
            return Err(err);
        }
    }
    // SAFETY: Successful `wait4` initialized `rusage`.
    let rusage = unsafe { rusage.assume_init() };
    assert!(libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0);
    let cpu_us = (rusage.ru_utime.tv_sec.max(0) as u64) * 1_000_000
        + (rusage.ru_utime.tv_usec.max(0) as u64)
        + (rusage.ru_stime.tv_sec.max(0) as u64) * 1_000_000
        + (rusage.ru_stime.tv_usec.max(0) as u64);
    assert!(
        cpu_us < 100_000,
        "pipeglass supervisor consumed {cpu_us} us of CPU during 600 ms stall"
    );
    Ok(())
}

#[test]
fn pdeathsig_terminates_stage_when_supervisor_is_sigkilled() -> std::io::Result<()> {
    let mut child = Command::new(pipeglass_bin())
        .args(["--quiet", "--", "sleep", "30", ":::", "sleep", "30"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    thread::sleep(Duration::from_millis(200));
    let stage_pids = fs::read_to_string(format!("/proc/{0}/task/{0}/children", child.id()))?
        .split_whitespace()
        .filter_map(|value| value.parse::<libc::pid_t>().ok())
        .collect::<Vec<_>>();
    assert_eq!(stage_pids.len(), 2);

    send_child_signal(&child, libc::SIGKILL)?;
    let _ = child.wait()?;

    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline
        && stage_pids
            .iter()
            .any(|pid| process_is_live(*pid).unwrap_or(false))
    {
        thread::sleep(Duration::from_millis(10));
    }
    for pid in stage_pids {
        let alive = process_is_live(pid)?;
        if alive {
            let _ = send_process_signal(pid, libc::SIGKILL);
        }
        assert!(
            !alive,
            "stage {pid} survived supervisor SIGKILL despite PR_SET_PDEATHSIG"
        );
    }
    Ok(())
}

#[test]
fn custom_separator_allows_literal_triple_colon_arguments() -> std::io::Result<()> {
    let output = run_pipeglass(&[
        "--quiet",
        "--separator",
        "//",
        "--",
        "printf",
        "%s",
        ":::",
        "//",
        "cat",
    ])?;

    assert!(output.status.success());
    assert_eq!(output.stdout, b":::");
    Ok(())
}

#[test]
fn observe_input_and_output_support_single_stage_pipeline() -> std::io::Result<()> {
    let report_path = temp_path("observe-io-report.json");
    let _ = fs::remove_file(&report_path);
    let mut command = Command::new(pipeglass_bin());
    command
        .args([
            "--quiet",
            "--observe-input",
            "--observe-output",
            "--json",
            report_path.to_str().unwrap_or_default(),
            "--",
            "cat",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn()?;
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| std::io::Error::other("missing stdin pipe"))?;
    // Fill the external pipe and leave one byte in the relay after cat exits.
    let stdout = child.stdout.as_ref().expect("piped stdout");
    // SAFETY: F_GETPIPE_SZ only queries this child's borrowed stdout descriptor during the call.
    // It takes no pointer and leaves ownership with the child.
    let capacity = unsafe { libc::fcntl(stdout.as_raw_fd(), libc::F_GETPIPE_SZ) };
    assert!(capacity > 0);
    let payload = deterministic_bytes(capacity as usize + 1);
    let payload_clone = payload.clone();
    let writer = thread::spawn(move || stdin.write_all(&payload_clone));
    // Let the post-root cleanup deadline expire before accepting more output.
    thread::sleep(Duration::from_millis(800));
    let output = child.wait_with_output()?;
    writer
        .join()
        .map_err(|_| std::io::Error::other("stdin writer thread panicked"))??;

    assert!(output.status.success());
    assert_eq!(output.stdout.len(), payload.len());
    assert_eq!(output.stdout, payload);

    let report: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&report_path)?).map_err(std::io::Error::other)?;
    let _ = fs::remove_file(&report_path);
    assert_eq!(report["stages"].as_array().map(Vec::len), Some(1));
    assert_eq!(report["edges"].as_array().map(Vec::len), Some(2));
    assert_eq!(report["edges"][0]["kind"], "input");
    assert!(report["edges"][0]["from"].is_null());
    assert_eq!(report["edges"][0]["to"], 0);
    assert_eq!(report["edges"][0]["bytes"], payload.len() as u64);
    assert_eq!(report["edges"][1]["kind"], "output");
    assert_eq!(report["edges"][1]["from"], 0);
    assert!(report["edges"][1]["to"].is_null());
    assert_eq!(report["edges"][1]["bytes"], payload.len() as u64);
    Ok(())
}

#[test]
fn trace_writes_valid_ndjson_snapshots() -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let trace_path = temp_path("flow-trace.ndjson");
    let _ = fs::remove_file(&trace_path);

    let output = run_pipeglass(&[
        "--quiet",
        "--trace",
        trace_path.to_str().unwrap_or_default(),
        "--",
        "sh",
        "-c",
        "printf hello; sleep 0.2",
        ":::",
        "cat",
    ])?;

    assert!(output.status.success());
    assert_eq!(output.stdout, b"hello");
    assert_eq!(fs::metadata(&trace_path)?.permissions().mode() & 0o077, 0);

    let text = fs::read_to_string(&trace_path)?;
    let _ = fs::remove_file(&trace_path);
    let lines = text.lines().collect::<Vec<_>>();
    assert!(!lines.is_empty());

    let mut previous_elapsed = 0u128;
    for line in lines {
        let entry: serde_json::Value = serde_json::from_str(line).map_err(std::io::Error::other)?;
        assert_eq!(entry["schema_version"], 1);
        let elapsed = entry["elapsed_ns"]
            .as_u64()
            .map(u128::from)
            .ok_or_else(|| std::io::Error::other("missing elapsed_ns"))?;
        assert!(elapsed >= previous_elapsed);
        previous_elapsed = elapsed;
    }
    Ok(())
}

#[test]
fn no_pipefail_with_upstream_failure_renders_success_summary() -> std::io::Result<()> {
    let output = run_pipeglass(&[
        "--plain",
        "--no-pipefail",
        "--",
        "sh",
        "-c",
        "exit 7",
        ":::",
        "true",
    ])?;

    assert_eq!(output.status.code(), Some(0));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains('✓') || stderr.contains("ok "));
    assert!(!stderr.contains('✗'));
    assert!(!stderr.contains("fail "));
    Ok(())
}

#[test]
fn wait4_rusage_records_microsecond_cpu_and_max_rss() -> std::io::Result<()> {
    let report_path = temp_path("rusage-report.json");
    let _ = fs::remove_file(&report_path);

    let output = run_pipeglass(&[
        "--quiet",
        "--json",
        report_path.to_str().unwrap_or_default(),
        "--",
        "printf",
        "hello",
        ":::",
        "cat",
    ])?;

    assert!(output.status.success());
    let report: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&report_path)?).map_err(std::io::Error::other)?;
    let _ = fs::remove_file(&report_path);

    for stage_idx in [0, 1] {
        let stage = &report["stages"][stage_idx];
        assert!(stage["observed_cpu_time_ns"].is_number());
        assert!(stage["max_rss_bytes"].as_u64().is_some_and(|rss| rss > 0));
        assert!(stage["voluntary_context_switches"].is_number());
        assert!(stage["involuntary_context_switches"].is_number());
    }
    Ok(())
}

#[test]
fn observe_input_regular_file_reports_bytes_and_pressure() -> std::io::Result<()> {
    let fixture = stream_fixture()?.to_string_lossy().into_owned();
    let input_path = temp_path("observe-file-input.bin");
    let report_path = temp_path("observe-file-report.json");
    let _ = fs::remove_file(&report_path);
    let payload = deterministic_bytes(128 * 1024);
    fs::write(&input_path, &payload)?;

    let input_file = fs::File::open(&input_path)?;
    let mut command = Command::new(pipeglass_bin());
    command
        .args([
            "--quiet",
            "--observe-input",
            "--json",
            report_path.to_str().unwrap_or_default(),
            "--",
            &fixture,
            "consume",
            "--initial-delay-ms",
            "200",
        ])
        .stdin(Stdio::from(input_file))
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let output = command.output()?;
    let _ = fs::remove_file(&input_path);

    assert!(output.status.success());
    let report: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&report_path)?).map_err(std::io::Error::other)?;
    let _ = fs::remove_file(&report_path);

    assert_eq!(report["edges"].as_array().map(Vec::len), Some(1));
    assert_eq!(report["edges"][0]["kind"], "input");
    assert_eq!(report["edges"][0]["bytes"], payload.len() as u64);
    assert!(
        report["edges"][0]["pressure_ratio"]
            .as_f64()
            .is_some_and(|ratio| ratio > 0.0)
    );
    Ok(())
}

#[test]
fn observe_input_unix_socket_does_not_spin_while_idle() -> std::io::Result<()> {
    let report_path = temp_path("observe-unix-socket-report.json");
    let _ = fs::remove_file(&report_path);
    let (reader, mut writer) = UnixStream::pair()?;
    let reader: OwnedFd = reader.into();

    let mut child = Command::new(pipeglass_bin())
        .args([
            "--quiet",
            "--observe-input",
            "--json",
            report_path.to_str().unwrap_or_default(),
            "--",
            "cat",
        ])
        .stdin(Stdio::from(reader))
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let pid = child.id() as libc::pid_t;
    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| std::io::Error::other("missing stdout pipe"))?;

    writer.write_all(b"hello ")?;
    writer.flush()?;
    thread::sleep(Duration::from_millis(400));
    writer.write_all(b"world")?;
    writer.flush()?;
    drop(writer);

    let mut captured = Vec::new();
    stdout.read_to_end(&mut captured)?;

    let mut status: libc::c_int = 0;
    let mut rusage = MaybeUninit::<libc::rusage>::zeroed();
    loop {
        // SAFETY: `pid` identifies the locally spawned `Child`.
        // `status` and `rusage` are writable stack storage for synchronous `wait4`.
        let rc = unsafe { libc::wait4(pid, &raw mut status, 0, rusage.as_mut_ptr()) };
        if rc != -1 {
            break;
        }
        let err = std::io::Error::last_os_error();
        if err.kind() != std::io::ErrorKind::Interrupted {
            return Err(err);
        }
    }
    // SAFETY: Successful `wait4` initialized `rusage`.
    let rusage = unsafe { rusage.assume_init() };
    assert!(libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0);
    assert_eq!(captured, b"hello world");

    let cpu_us = (rusage.ru_utime.tv_sec.max(0) as u64) * 1_000_000
        + (rusage.ru_utime.tv_usec.max(0) as u64)
        + (rusage.ru_stime.tv_sec.max(0) as u64) * 1_000_000
        + (rusage.ru_stime.tv_usec.max(0) as u64);
    assert!(
        cpu_us < 100_000,
        "pipeglass supervisor consumed {cpu_us} us of CPU while Unix socket was idle"
    );

    let report: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&report_path)?).map_err(std::io::Error::other)?;
    let _ = fs::remove_file(&report_path);

    assert_eq!(report["edges"].as_array().map(Vec::len), Some(1));
    assert_eq!(report["edges"][0]["kind"], "input");
    assert_eq!(report["edges"][0]["bytes"], b"hello world".len() as u64);
    assert_eq!(report["edges"][0]["pressure_ratio"].as_f64(), Some(0.0));
    Ok(())
}

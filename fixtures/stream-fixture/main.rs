//! Deterministic process fixture for Pipeglass integration tests and benchmarks.
//!
//! Keeping this binary standard-library-only lets the main crate's stable `rustc` compile it directly.
//! Apart from generating a repeatable byte pattern, it does not parse or interpret pipeline contents.

#![deny(unsafe_code)]
#![deny(unsafe_op_in_unsafe_fn)]
#![warn(clippy::undocumented_unsafe_blocks)]

use std::{
    env, fs,
    io::{self, Read, Write},
    path::Path,
    process::{Command, ExitCode, Stdio},
    thread,
    time::{Duration, Instant},
};

const DEFAULT_CHUNK: usize = 64 * 1024;

/// Small process-control boundary used only by lifecycle fixtures.
#[allow(unsafe_code)]
mod process_control {
    use std::{io, os::unix::process::CommandExt, process::Command};

    unsafe extern "C" {
        fn setsid() -> i32;
    }

    /// Start the command in a new session immediately before exec.
    pub fn start_new_session_before_exec(command: &mut Command) {
        // SAFETY: The post-fork closure makes one async-signal-safe scalar syscall and creates no Rust references, allocations, locks, or child-owned resources.
        // `Command` owns the closure until exec.
        unsafe {
            command.pre_exec(|| {
                if setsid() == -1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }

    /// Move the running fixture into a new session and process group.
    pub fn start_new_session() -> io::Result<()> {
        // SAFETY: The fixture is not a process group leader here.
        // This scalar call creates a session for the caller and retains no pointers.
        if unsafe { setsid() } == -1 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            // Fixture diagnostics stay simple because tests need deterministic behavior, not a second command-line framework.
            let _ = writeln!(io::stderr().lock(), "stream-fixture: {error}");
            ExitCode::from(2)
        }
    }
}

fn run() -> io::Result<u8> {
    let mut args = env::args();
    let executable = args
        .next()
        .ok_or_else(|| invalid("missing executable argv"))?;
    let mut rest = args.collect::<Vec<_>>();
    let implied_command = Path::new(&executable)
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| match name {
            // Demo symlinks provide useful stage names without three wrapper programs or a separate behavior path.
            "generate" => Some("produce"),
            "transform" => Some("transform"),
            "consume" => Some("consume"),
            _ => None,
        });
    let command = implied_command.map(str::to_owned).unwrap_or_else(|| {
        if rest.is_empty() {
            String::new()
        } else {
            rest.remove(0)
        }
    });
    if command.is_empty() {
        return Err(invalid("missing subcommand"));
    }

    match command.as_str() {
        "produce" => produce(&rest),
        "transform" => transform(&rest),
        "consume" => consume(&rest),
        "fail" => fail(&rest),
        "stderr" => stderr_stream(&rest),
        "close-input" => close_input(&rest),
        "escape-group" => escape_group(&rest),
        "hold-open" => hold_open(&rest),
        "move-group" => move_group(&rest),
        _ => Err(invalid(format!("unknown subcommand `{command}`"))),
    }
}

fn escape_group(args: &[String]) -> io::Result<u8> {
    validate_options(args, &["--pid-file", "--sleep-ms", "--retain-stdin"])?;
    let pid_file = required_option(args, "--pid-file")?;
    let sleep_ms = option_usize(args, "--sleep-ms", Some(30_000))?;
    let retain_stdin = option_usize(args, "--retain-stdin", Some(0))?;
    if retain_stdin > 1 {
        return Err(invalid("--retain-stdin must be 0 or 1"));
    }
    let executable = env::current_exe()?;
    let mut command = Command::new(executable);
    command
        .args(["hold-open", "--sleep-ms", &sleep_ms.to_string()])
        // Inherited stdout models a detached descendant keeping the pipeline writer open after its stage root exits.
        .stdout(Stdio::inherit())
        .stderr(Stdio::null());
    if retain_stdin == 0 {
        command.stdin(Stdio::null());
    } else {
        // The final-stage variant keeps its relay read end, leaving neither half of the logical edge ready after both direct roots exit.
        command.stdin(Stdio::inherit());
    }
    process_control::start_new_session_before_exec(&mut command);
    let child = command.spawn()?;
    fs::write(pid_file, child.id().to_string())?;
    // Dropping `Child` leaves reaping to the subreaper or init after this short-lived root exits.
    // The integration test owns descendant cleanup.
    drop(child);
    Ok(0)
}

fn hold_open(args: &[String]) -> io::Result<u8> {
    validate_options(args, &["--sleep-ms"])?;
    let sleep_ms = option_usize(args, "--sleep-ms", Some(30_000))?;
    thread::sleep(Duration::from_millis(sleep_ms as u64));
    Ok(0)
}

fn move_group(args: &[String]) -> io::Result<u8> {
    validate_options(args, &["--ready-file", "--sleep-ms"])?;
    let ready_file = required_option(args, "--ready-file")?;
    let sleep_ms = option_usize(args, "--sleep-ms", Some(30_000))?;
    process_control::start_new_session()?;
    fs::write(ready_file, std::process::id().to_string())?;
    thread::sleep(Duration::from_millis(sleep_ms as u64));
    Ok(0)
}

fn produce(args: &[String]) -> io::Result<u8> {
    validate_options(
        args,
        &["--bytes", "--chunk", "--delay-ms", "--initial-delay-ms"],
    )?;
    let bytes = option_usize(args, "--bytes", None)?;
    let chunk = option_usize(args, "--chunk", Some(DEFAULT_CHUNK))?.max(1);
    let delay = option_duration(args, "--delay-ms")?;
    let initial_delay = option_named_duration(args, "--initial-delay-ms")?;
    let mut stdout = io::stdout().lock();
    let mut buffer = vec![0u8; chunk.min(bytes.max(1))];
    let mut written = 0usize;

    // A separate startup delay lets lifecycle tests close downstream before the first write, making the idle-EPIPE race deterministic.
    sleep_if_requested(initial_delay);
    while written < bytes {
        let count = buffer.len().min(bytes - written);
        for (offset, byte) in buffer[..count].iter_mut().enumerate() {
            // Position-derived bytes make the stream independent of chunk size while naturally covering zero and high-bit values.
            *byte = ((written + offset).wrapping_mul(37).wrapping_add(11) % 256) as u8;
        }
        if let Err(error) = stdout.write_all(&buffer[..count]) {
            if error.kind() == io::ErrorKind::BrokenPipe {
                return Ok(1);
            }
            return Err(error);
        }
        written += count;
        sleep_if_requested(delay);
    }
    stdout.flush()?;
    Ok(0)
}

fn transform(args: &[String]) -> io::Result<u8> {
    validate_options(args, &["--read-chunk", "--write-ratio", "--delay-ms"])?;
    let chunk = option_usize(args, "--read-chunk", Some(DEFAULT_CHUNK))?.max(1);
    let ratio = option_f64(args, "--write-ratio", Some(1.0))?;
    if !ratio.is_finite() || ratio < 0.0 || ratio > 16.0 {
        return Err(invalid("--write-ratio must be between 0 and 16"));
    }
    let delay = option_duration(args, "--delay-ms")?;
    let mut stdin = io::stdin().lock();
    let mut stdout = io::stdout().lock();
    let mut input = vec![0u8; chunk];
    let mut output = Vec::with_capacity(((chunk as f64 * ratio).ceil() as usize).max(1));
    let mut credit = 0.0f64;

    loop {
        let count = stdin.read(&mut input)?;
        if count == 0 {
            break;
        }
        output.clear();
        for byte in &input[..count] {
            credit += ratio;
            while credit >= 1.0 {
                // A reversible xor distinguishes transformed output without introducing a text-encoding dependency.
                output.push(*byte ^ 0xa5);
                credit -= 1.0;
            }
        }
        if let Err(error) = stdout.write_all(&output) {
            if error.kind() == io::ErrorKind::BrokenPipe {
                return Ok(1);
            }
            return Err(error);
        }
        sleep_if_requested(delay);
    }
    stdout.flush()?;
    Ok(0)
}

fn consume(args: &[String]) -> io::Result<u8> {
    validate_options(
        args,
        &[
            "--read-chunk",
            "--delay-ms",
            "--initial-delay-ms",
            "--rate-bytes-per-second",
        ],
    )?;
    let chunk = option_usize(args, "--read-chunk", Some(DEFAULT_CHUNK))?.max(1);
    let delay = option_duration(args, "--delay-ms")?;
    let initial_delay = option_named_duration(args, "--initial-delay-ms")?;
    let rate = option_value(args, "--rate-bytes-per-second")?
        .map(parse_size)
        .transpose()?;
    if rate == Some(0) {
        return Err(invalid("--rate-bytes-per-second must be greater than zero"));
    }
    let mut stdin = io::stdin().lock();
    let mut buffer = vec![0u8; chunk];
    let started_at = Instant::now();
    let mut consumed = 0usize;

    sleep_if_requested(initial_delay);
    loop {
        let count = stdin.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        consumed = consumed.saturating_add(count);
        sleep_if_requested(delay);
        if let Some(rate) = rate {
            // Pace cumulative volume, not individual reads, so relay-induced changes in kernel read and wakeup boundaries do not shift the requested downstream rate.
            let expected = Duration::from_secs_f64(consumed as f64 / rate as f64);
            sleep_if_requested(expected.saturating_sub(started_at.elapsed()));
        }
    }
    Ok(0)
}

fn fail(args: &[String]) -> io::Result<u8> {
    validate_options(args, &["--after-bytes", "--exit-code"])?;
    let after = option_usize(args, "--after-bytes", Some(0))?;
    let code = option_usize(args, "--exit-code", Some(42))?;
    let code = u8::try_from(code).map_err(|_| invalid("--exit-code must fit in 0..=255"))?;
    let mut stdin = io::stdin().lock();
    let mut buffer = [0u8; DEFAULT_CHUNK];
    let mut consumed = 0usize;

    while consumed < after {
        let wanted = buffer.len().min(after - consumed);
        let count = stdin.read(&mut buffer[..wanted])?;
        if count == 0 {
            break;
        }
        consumed += count;
    }
    writeln!(
        io::stderr().lock(),
        "fixture failure after {consumed} bytes"
    )?;
    Ok(code)
}

fn stderr_stream(args: &[String]) -> io::Result<u8> {
    validate_options(args, &["--lines", "--bytes", "--chunk", "--interval-ms"])?;
    let lines_option = option_value(args, "--lines")?;
    let bytes_option = option_value(args, "--bytes")?;
    if lines_option.is_some() && bytes_option.is_some() {
        return Err(invalid("--lines and --bytes are mutually exclusive"));
    }
    if bytes_option.is_none() && option_value(args, "--chunk")?.is_some() {
        return Err(invalid("--chunk requires --bytes"));
    }
    let delay = option_duration(args, "--interval-ms")?;
    let mut stderr = io::stderr().lock();

    if let Some(bytes) = bytes_option {
        let bytes = parse_size(bytes)?;
        let chunk = option_usize(args, "--chunk", Some(DEFAULT_CHUNK))?.max(1);
        let buffer = vec![b'e'; chunk.min(bytes.max(1))];
        let mut written = 0usize;
        while written < bytes {
            let count = buffer.len().min(bytes - written);
            stderr.write_all(&buffer[..count])?;
            written += count;
            sleep_if_requested(delay);
        }
        stderr.flush()?;
    } else {
        let lines = lines_option.map(parse_size).transpose()?.unwrap_or(100);
        for index in 0..lines {
            writeln!(stderr, "fixture stderr {index:06}")?;
            stderr.flush()?;
            sleep_if_requested(delay);
        }
    }
    drop(stderr);
    io::copy(&mut io::stdin().lock(), &mut io::stdout().lock())?;
    Ok(0)
}

fn close_input(args: &[String]) -> io::Result<u8> {
    validate_options(args, &["--after-bytes", "--initial-delay-ms"])?;
    let after = option_usize(args, "--after-bytes", Some(4096))?;
    let initial_delay = option_named_duration(args, "--initial-delay-ms")?;
    let mut stdin = io::stdin().lock();
    let mut buffer = [0u8; DEFAULT_CHUNK];
    let mut consumed = 0usize;

    // Delaying the first read lets lifecycle tests close a consumer after the relay has entered its downstream-blocked readiness state.
    sleep_if_requested(initial_delay);
    while consumed < after {
        let wanted = buffer.len().min(after - consumed);
        let count = stdin.read(&mut buffer[..wanted])?;
        if count == 0 {
            break;
        }
        consumed += count;
    }
    Ok(0)
}

fn option_usize(args: &[String], name: &str, default: Option<usize>) -> io::Result<usize> {
    option_value(args, name)?
        .map(|value| parse_size(value))
        .transpose()?
        .or(default)
        .ok_or_else(|| invalid(format!("missing required {name}")))
}

fn option_f64(args: &[String], name: &str, default: Option<f64>) -> io::Result<f64> {
    option_value(args, name)?
        .map(|value| {
            value
                .parse::<f64>()
                .map_err(|_| invalid(format!("invalid {name} value `{value}`")))
        })
        .transpose()?
        .or(default)
        .ok_or_else(|| invalid(format!("missing required {name}")))
}

fn option_duration(args: &[String], name: &str) -> io::Result<Duration> {
    option_named_duration(args, name)
}

fn option_named_duration(args: &[String], name: &str) -> io::Result<Duration> {
    Ok(Duration::from_millis(
        option_usize(args, name, Some(0))? as u64
    ))
}

fn required_option<'a>(args: &'a [String], name: &str) -> io::Result<&'a str> {
    option_value(args, name)?.ok_or_else(|| invalid(format!("missing required {name}")))
}

fn option_value<'a>(args: &'a [String], name: &str) -> io::Result<Option<&'a str>> {
    let mut found = None;
    let mut index = 0usize;
    while index < args.len() {
        if args[index] == name {
            let value = args
                .get(index + 1)
                .ok_or_else(|| invalid(format!("{name} requires a value")))?;
            found = Some(value.as_str());
        }
        index += 2;
    }
    Ok(found)
}

fn validate_options(args: &[String], allowed: &[&str]) -> io::Result<()> {
    if args.len() % 2 != 0 {
        return Err(invalid("every option requires a value"));
    }
    for pair in args.chunks_exact(2) {
        if !allowed.contains(&pair[0].as_str()) {
            return Err(invalid(format!("unknown option `{}`", pair[0])));
        }
    }
    Ok(())
}

fn parse_size(value: &str) -> io::Result<usize> {
    let (number, multiplier) = match value.as_bytes().last().copied() {
        Some(b'K' | b'k') => (&value[..value.len() - 1], 1024usize),
        Some(b'M' | b'm') => (&value[..value.len() - 1], 1024usize * 1024),
        Some(b'G' | b'g') => (&value[..value.len() - 1], 1024usize * 1024 * 1024),
        _ => (value, 1usize),
    };
    number
        .parse::<usize>()
        .ok()
        .and_then(|number| number.checked_mul(multiplier))
        .ok_or_else(|| invalid(format!("invalid byte size `{value}`")))
}

fn sleep_if_requested(delay: Duration) {
    if !delay.is_zero() {
        thread::sleep(delay);
    }
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

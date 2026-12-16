//! Terminal capability decisions.
//!
//! TTY detection, width, color, and charset policy live here so live and final rendering cannot drift apart.
//! Avoid drawing over pipeline output on a shared terminal.

use std::{env, ffi::OsStr, io, io::IsTerminal, io::Write, os::fd::AsFd};

use crate::{cli::Cli, platform::linux, render::Charset};

const DEFAULT_TERMINAL_WIDTH: usize = 100;
const MAX_TERMINAL_WIDTH: usize = 4096;

/// Terminal-facing render settings.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct TerminalRenderConfig {
    pub width: usize,
    pub charset: Charset,
    pub stdin_is_tty: bool,
    pub stdout_is_tty: bool,
    pub stderr_is_tty: bool,
    pub color_allowed: bool,
    pub animated: bool,
}

/// Best-effort terminal restoration guard for live rendering.
pub struct TerminalGuard {
    active: bool,
    restored: bool,
}

impl TerminalGuard {
    /// Hide the cursor while ANSI live rendering owns the terminal.
    pub fn enter(active: bool) -> io::Result<Self> {
        let mut guard = Self {
            active,
            // Nothing is hidden yet, so `activate` can handle both initial entry and the SIGCONT path from the same state.
            restored: true,
        };
        guard.activate()?;
        Ok(guard)
    }

    /// Hide the cursor on initial entry or after a SIGTSTP/SIGCONT cycle.
    pub fn activate(&mut self) -> io::Result<()> {
        if !self.active || !self.restored {
            return Ok(());
        }

        let mut stderr = io::stderr().lock();
        if let Err(error) = stderr.write_all(b"\x1b[?25l").and_then(|()| stderr.flush()) {
            // The hide bytes may have reached the terminal before flush failed.
            // Mark the guard dirty before attempting restoration.
            self.restored = false;
            drop(stderr);
            let _ = self.restore();
            return Err(error);
        }
        self.restored = false;
        Ok(())
    }

    /// Restore terminal state explicitly and surface normal-exit write failures while `Drop` retains the best-effort fallback.
    pub fn restore(&mut self) -> io::Result<()> {
        if !self.active || self.restored {
            return Ok(());
        }

        let mut stderr = io::stderr().lock();
        stderr.write_all(b"\x1b[?25h")?;
        stderr.flush()?;
        self.restored = true;
        Ok(())
    }
}

/// Write one Pipeglass-owned line without panicking if stderr has disappeared.
///
/// A closed downstream log collector must not replace pipeline exit semantics with Rust's panic status.
pub fn write_stderr_line(text: &str) -> io::Result<()> {
    let mut stderr = io::stderr().lock();
    stderr.write_all(text.as_bytes())?;
    stderr.write_all(b"\n")?;
    stderr.flush()
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = self.restore();
    }
}

/// Minimal two-line ANSI live renderer.
pub struct LiveRenderer {
    guard: TerminalGuard,
    drawn_lines: usize,
    configured_active: bool,
    active: bool,
    last_text: String,
    // One bounded scratch frame combines cursor control, one child-stderr chunk, and redraw bytes into a single terminal write.
    // It never accumulates across callbacks, so a blocked sink cannot create an unbounded queue.
    output_buffer: Vec<u8>,
    stderr_line_open: bool,
    output_failed: bool,
}

impl LiveRenderer {
    /// Enter live mode and hide the cursor only when animation is active.
    pub fn enter(active: bool) -> io::Result<Self> {
        Ok(Self {
            guard: TerminalGuard::enter(active)?,
            drawn_lines: 0,
            configured_active: active,
            active,
            last_text: String::new(),
            output_buffer: Vec::with_capacity(16 * 1024),
            stderr_line_open: false,
            output_failed: false,
        })
    }

    /// Yield terminal ownership before the supervisor stops for job control.
    pub fn suspend(&mut self) -> io::Result<()> {
        if !self.active {
            return Ok(());
        }

        let mut first_error = None;
        if !self.output_failed && self.drawn_lines > 0 {
            self.output_buffer.clear();
            clear_owned_lines(&mut self.output_buffer, self.drawn_lines)?;
            let mut stderr = io::stderr().lock();
            if let Err(error) = stderr
                .write_all(&self.output_buffer)
                .and_then(|()| stderr.flush())
            {
                self.output_failed = true;
                first_error = Some(error);
            }
        }
        self.drawn_lines = 0;
        self.active = false;
        if let Err(error) = self.guard.restore() {
            if first_error.is_none() {
                first_error = Some(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Reacquire the compact live area after SIGCONT.
    pub fn resume(&mut self) -> io::Result<()> {
        if !self.configured_active || self.active {
            return Ok(());
        }

        self.guard.activate()?;
        self.active = true;
        if !self.output_failed && !self.stderr_line_open && !self.last_text.is_empty() {
            self.output_buffer.clear();
            write_redraw(&mut self.output_buffer, 0, &self.last_text)?;
            let mut stderr = io::stderr().lock();
            if let Err(error) = stderr
                .write_all(&self.output_buffer)
                .and_then(|()| stderr.flush())
            {
                self.output_failed = true;
                return Err(error);
            }
            self.drawn_lines = self.last_text.lines().count().max(1);
        }
        Ok(())
    }

    /// Replace the owned live area when its rendered text changes.
    pub fn draw(&mut self, text: &str) -> io::Result<()> {
        let changed = self.last_text != text;
        self.last_text.clear();
        self.last_text.push_str(text);

        if !self.active || self.stderr_line_open || self.output_failed {
            return Ok(());
        }
        if !changed && self.drawn_lines > 0 {
            // Refresh deadlines keep metrics timely.
            // An unchanged model does not need another clear-and-repaint cycle.
            return Ok(());
        }

        self.output_buffer.clear();
        write_redraw(&mut self.output_buffer, self.drawn_lines, text)?;
        let mut stderr = io::stderr().lock();
        if let Err(error) = stderr
            .write_all(&self.output_buffer)
            .and_then(|()| stderr.flush())
        {
            // Losing the terminal cannot abort or stall the pipeline.
            // Disable later visualization writes and leave child stderr best-effort.
            self.output_failed = true;
            return Err(error);
        }
        self.drawn_lines = text.lines().count().max(1);
        Ok(())
    }

    /// Forward child stderr byte-for-byte while temporarily yielding the live area.
    ///
    /// An incomplete line suspends redraw until a newline arrives, so Pipeglass never inserts bytes into the child's stream.
    pub fn write_child_stderr(&mut self, bytes: &[u8]) -> io::Result<()> {
        if bytes.is_empty() {
            return Ok(());
        }

        let clear_live_area = self.active && !self.output_failed && self.drawn_lines > 0;
        let next_line_open = bytes.last().copied() != Some(b'\n');
        let redraw =
            self.active && !self.output_failed && !next_line_open && !self.last_text.is_empty();
        self.output_buffer.clear();
        if clear_live_area {
            clear_owned_lines(&mut self.output_buffer, self.drawn_lines)?;
        }
        self.output_buffer.extend_from_slice(bytes);
        if redraw {
            write_redraw(&mut self.output_buffer, 0, &self.last_text)?;
        }

        // The scratch frame is bounded by one reactor read plus the two-line live model.
        // A slow terminal can block this control thread, but never a relay worker and never an unbounded producer queue.
        let mut stderr = io::stderr().lock();
        let result = stderr
            .write_all(&self.output_buffer)
            .and_then(|()| stderr.flush());

        if let Err(error) = result {
            // The bounded child pipe still needs draining after its external sink vanishes.
            // Later redraws stay disabled, while raw forwarding remains best-effort in case the terminal error was transient.
            self.output_failed = true;
            self.drawn_lines = 0;
            return Err(error);
        }
        self.stderr_line_open = next_line_open;
        self.drawn_lines = if redraw {
            self.last_text.lines().count().max(1)
        } else if clear_live_area {
            0
        } else {
            self.drawn_lines
        };
        Ok(())
    }

    /// Erase the live area before restoring terminal state.
    ///
    /// The caller writes a fresh final snapshot next.
    /// Retaining the last animated frame would duplicate the graph in scrollback.
    ///
    /// `separate_diagnostic` records an unterminated child stderr line.
    /// Its newline is an explicit boundary before the Pipeglass summary, never part of the forwarded child byte stream.
    pub fn finish(mut self, separate_diagnostic: bool) -> io::Result<()> {
        let clear_live_area = self.active && !self.output_failed && self.drawn_lines > 0;
        let mut first_error = None;
        if clear_live_area || separate_diagnostic {
            self.output_buffer.clear();
            finish_live_output(
                &mut self.output_buffer,
                self.drawn_lines,
                clear_live_area,
                separate_diagnostic,
            )?;
            let mut stderr = io::stderr().lock();
            if let Err(error) = stderr
                .write_all(&self.output_buffer)
                .and_then(|()| stderr.flush())
            {
                self.output_failed = true;
                first_error = Some(error);
            } else if clear_live_area {
                self.drawn_lines = 0;
            }
        }
        // Cursor restoration remains mandatory even if stderr vanished midway through erasing the live area.
        if let Err(error) = self.guard.restore() {
            if first_error.is_none() {
                first_error = Some(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

fn finish_live_output(
    writer: &mut impl Write,
    drawn_lines: usize,
    clear_live_area: bool,
    separate_diagnostic: bool,
) -> io::Result<()> {
    if clear_live_area {
        clear_owned_lines(writer, drawn_lines)?;
    }
    if separate_diagnostic {
        writer.write_all(b"\n")?;
    }
    Ok(())
}

fn write_redraw(writer: &mut impl Write, previous_lines: usize, text: &str) -> io::Result<()> {
    if previous_lines > 1 {
        write!(writer, "\r\x1b[{}A", previous_lines - 1)?;
    } else if previous_lines == 1 {
        writer.write_all(b"\r")?;
    }

    let mut new_lines = 0usize;
    for (index, line) in text.lines().enumerate() {
        if index > 0 {
            writer.write_all(b"\n\r")?;
        }
        writer.write_all(b"\x1b[2K")?;
        writer.write_all(line.as_bytes())?;
        new_lines += 1;
    }

    if previous_lines > new_lines {
        let extra = previous_lines - new_lines;
        for _ in 0..extra {
            writer.write_all(b"\x1b[1B\r\x1b[2K")?;
        }
        write!(writer, "\r\x1b[{extra}A")?;
    }

    Ok(())
}

fn clear_owned_lines(writer: &mut impl Write, lines: usize) -> io::Result<()> {
    if lines == 0 {
        return Ok(());
    }
    if lines > 1 {
        write!(writer, "\r\x1b[{}A", lines - 1)?;
    } else {
        writer.write_all(b"\r")?;
    }

    for index in 0..lines {
        writer.write_all(b"\x1b[2K")?;
        if index + 1 < lines {
            writer.write_all(b"\x1b[1B\r")?;
        }
    }
    if lines > 1 {
        write!(writer, "\r\x1b[{}A", lines - 1)?;
    } else {
        writer.write_all(b"\r")?;
    }
    Ok(())
}

/// Build render settings for stderr.
pub fn stderr_render_config(cli: &Cli) -> TerminalRenderConfig {
    render_config(
        cli,
        [
            io::stdin().is_terminal(),
            io::stdout().is_terminal(),
            io::stderr().is_terminal(),
        ],
        stderr_width(),
        env::var("TERM").is_ok_and(|term| term == "dumb"),
        env::var_os("NO_COLOR").as_deref(),
        locale_supports_unicode(),
    )
}

fn render_config(
    cli: &Cli,
    [stdin_is_tty, stdout_is_tty, stderr_is_tty]: [bool; 3],
    width: usize,
    term_is_dumb: bool,
    no_color: Option<&OsStr>,
    unicode: bool,
) -> TerminalRenderConfig {
    let control_allowed = stderr_is_tty && !cli.plain && !term_is_dumb;
    let color_allowed = control_allowed && !cli.no_color && !no_color_value_disables(no_color);
    let animated = control_allowed && !cli.quiet && (!stdout_is_tty || cli.live);
    let charset = if unicode && !term_is_dumb {
        Charset::Unicode
    } else {
        Charset::Ascii
    };

    TerminalRenderConfig {
        width,
        charset,
        stdin_is_tty,
        stdout_is_tty,
        stderr_is_tty,
        color_allowed,
        animated,
    }
}

fn no_color_value_disables(value: Option<&OsStr>) -> bool {
    // The published NO_COLOR convention explicitly excludes an empty value.
    value.is_some_and(|value| !value.is_empty())
}

/// Read the current stderr width after startup or SIGWINCH.
pub fn stderr_width() -> usize {
    let stderr = io::stderr();
    normalize_width(
        linux::terminal_width(stderr.as_fd())
            .ok()
            .or_else(width_from_columns),
    )
}

fn normalize_width(width: Option<usize>) -> usize {
    // Honor narrow terminals but bound allocations based on COLUMNS.
    width
        .filter(|width| *width > 0)
        .map_or(DEFAULT_TERMINAL_WIDTH, |width| {
            width.min(MAX_TERMINAL_WIDTH)
        })
}

fn locale_supports_unicode() -> bool {
    let locale = ["LC_ALL", "LC_CTYPE", "LANG"]
        .into_iter()
        .find_map(|name| env::var(name).ok().filter(|value| !value.is_empty()));
    let Some(locale) = locale else {
        return true;
    };
    let normalized = locale.to_ascii_lowercase();
    normalized.contains("utf-8") || normalized.contains("utf8")
}

fn width_from_columns() -> Option<usize> {
    env::var("COLUMNS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cli(flags: &[&str]) -> Cli {
        use clap::Parser;
        Cli::parse_from(["pipeglass"].into_iter().chain(flags.iter().copied()))
    }

    #[test]
    fn no_color_keeps_cursor_control_without_forcing_ascii() {
        let config = render_config(
            &cli(&["--no-color"]),
            [false, false, true],
            80,
            false,
            None,
            true,
        );

        assert!(config.stderr_is_tty);
        assert!(!config.color_allowed);
        assert!(config.animated);
        assert_eq!(config.charset, Charset::Unicode);
        assert_eq!(config.width, 80);
    }

    #[test]
    fn no_color_environment_keeps_animation() {
        let config = render_config(
            &cli(&[]),
            [false, false, true],
            80,
            false,
            Some(OsStr::new("1")),
            true,
        );

        assert!(config.stderr_is_tty);
        assert!(!config.color_allowed);
        assert!(config.animated);
    }

    #[test]
    fn only_a_nonempty_no_color_value_disables_color() {
        // Keep the test process environment untouched because unit tests run in parallel.
        // The pure policy helper is the behavior under test.
        assert!(!no_color_value_disables(None));
        assert!(!no_color_value_disables(Some(OsStr::new(""))));
        assert!(no_color_value_disables(Some(OsStr::new("1"))));
    }

    #[test]
    fn dumb_terminal_uses_ascii_and_disables_ansi() {
        let config = render_config(&cli(&[]), [false, false, true], 80, true, None, true);

        assert!(config.stderr_is_tty);
        assert!(!config.color_allowed);
        assert_eq!(config.charset, Charset::Ascii);
    }

    #[test]
    fn plain_mode_disables_animation() {
        let config = render_config(
            &cli(&["--plain"]),
            [false, false, true],
            80,
            false,
            None,
            true,
        );

        assert!(!config.animated);
        assert!(config.stderr_is_tty);
        assert!(!config.color_allowed);
    }

    #[test]
    fn quiet_mode_disables_animation() {
        for flags in [&["--quiet"][..], &["--quiet", "--live"][..]] {
            let config = render_config(&cli(flags), [false, false, true], 80, false, None, true);

            assert!(!config.animated);
            assert!(config.stderr_is_tty);
        }
    }

    #[test]
    fn stdout_terminal_disables_animation_but_not_color_capability() {
        let config = render_config(&cli(&[]), [false, true, true], 80, false, None, true);

        assert!(config.stderr_is_tty);
        assert!(config.color_allowed);
        assert!(!config.animated);
    }

    #[test]
    fn live_flag_enables_animation_when_stdout_is_tty() {
        let config = render_config(
            &cli(&["--live"]),
            [false, true, true],
            80,
            false,
            None,
            true,
        );

        assert!(config.stderr_is_tty);
        assert!(config.color_allowed);
        assert!(config.animated);
    }

    #[test]
    fn redraw_clears_owned_lines() -> io::Result<()> {
        let mut output = Vec::new();
        write_redraw(&mut output, 2, "a\nb")?;
        let text = String::from_utf8(output).expect("valid ansi bytes");

        assert!(text.starts_with("\r\x1b[1A"));
        assert!(text.contains("\x1b[2Ka\n\r\x1b[2Kb"));
        Ok(())
    }

    #[test]
    fn redraw_clears_stale_lines_when_frame_shrinks() -> io::Result<()> {
        let mut output = Vec::new();
        write_redraw(&mut output, 2, "single")?;
        let text = String::from_utf8(output).expect("valid ansi bytes");

        assert_eq!(text, "\r\x1b[1A\x1b[2Ksingle\x1b[1B\r\x1b[2K\r\x1b[1A");
        Ok(())
    }

    #[test]
    fn finish_erases_live_frame_instead_of_preserving_a_duplicate() -> io::Result<()> {
        // Completion replaces the volatile frame with the final snapshot.
        // Only an unterminated child stderr line needs a separating newline.
        let mut output = Vec::new();
        finish_live_output(&mut output, 2, true, false)?;
        let text = String::from_utf8(output).expect("valid ansi bytes");

        assert_eq!(text.matches("\x1b[2K").count(), 2);
        assert!(!text.contains('\n'));
        Ok(())
    }

    #[test]
    fn finish_separates_an_unterminated_child_diagnostic() -> io::Result<()> {
        // This newline separates the next Pipeglass diagnostic even when no live frame currently occupies the terminal.
        let mut output = Vec::new();
        finish_live_output(&mut output, 0, false, true)?;

        assert_eq!(output, b"\n");
        Ok(())
    }

    #[test]
    fn terminal_width_preserves_narrow_values_and_caps_untrusted_columns() {
        // Narrow widths exercise real truncation.
        // Hostile COLUMNS values remain bounded before sizing a one-line status allocation.
        assert_eq!(normalize_width(Some(12)), 12);
        assert_eq!(normalize_width(Some(usize::MAX)), MAX_TERMINAL_WIDTH);
        assert_eq!(normalize_width(Some(0)), DEFAULT_TERMINAL_WIDTH);
    }
}

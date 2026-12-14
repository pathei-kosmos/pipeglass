//! Command-line parsing and stage splitting.
//!
//! Pipeglass never parses shell syntax.
//! Everything after `--` stays argv data.
//! Only the selected separator splits stages.

use std::{
    ffi::{OsStr, OsString},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

use clap::Parser;

use crate::{Error, Result};

/// Parsed top-level options.
#[derive(Debug, Parser)]
#[command(
    version,
    about = "Observe data flow through a Unix pipeline",
    override_usage = "pipeglass [OPTIONS] -- STAGE ::: STAGE [::: STAGE...]"
)]
pub struct Cli {
    /// Disable animation and print only the final Pipeglass summary.
    #[arg(long)]
    pub plain: bool,

    /// Suppress Pipeglass status output while retaining fatal diagnostics.
    #[arg(long)]
    pub quiet: bool,

    /// Force animated rendering even when stdout is attached to a terminal.
    #[arg(long)]
    pub live: bool,

    /// Write a machine-readable execution report.
    #[arg(long, value_name = "PATH")]
    pub json: Option<PathBuf>,

    /// Write 1 Hz NDJSON flow trace snapshots.
    #[arg(long, value_name = "PATH")]
    pub trace: Option<PathBuf>,

    /// Override the live rendering frequency in hertz.
    #[arg(long, value_name = "HZ")]
    pub refresh: Option<f64>,

    /// Total logical-edge buffer target, such as auto, 64K, or 1M.
    #[arg(long, default_value = "auto", value_name = "N")]
    pub buffer_size: String,

    /// Override the token separating pipeline stages.
    #[arg(long, default_value = ":::", value_name = "TOKEN")]
    pub separator: String,

    /// Instrument external stdin as an observed edge.
    #[arg(long)]
    pub observe_input: bool,

    /// Instrument external stdout as an observed edge.
    #[arg(long)]
    pub observe_output: bool,

    /// Disable semantic ANSI colors without disabling live redraw.
    #[arg(long)]
    pub no_color: bool,

    /// Return the last stage status instead of pipefail-style status.
    #[arg(long)]
    pub no_pipefail: bool,

    /// Command argv tokens separated by :::
    #[arg(
        value_name = "STAGE",
        trailing_var_arg = true,
        allow_hyphen_values = true,
        num_args = 1..
    )]
    pub command: Vec<OsString>,
}

/// Check before opening the trace: it is truncated in place, while the JSON report replaces its destination at commit time.
pub fn validate_destinations(json: &Path, trace: &Path) -> Result<()> {
    fn parent(path: &Path) -> &Path {
        path.parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."))
    }

    fn identity(path: &Path) -> Result<Option<(u64, u64)>> {
        match path.metadata() {
            Ok(meta) => Ok(Some((meta.dev(), meta.ino()))),
            // A dangling symlink could create the other destination when opened.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && !path.is_symlink() => Ok(None),
            Err(e) => Err(Error::Cli(format!(
                "pipeglass: cannot check --json and --trace destination `{}`: {e}",
                path.display()
            ))),
        }
    }

    // Parent identity covers relative paths and symlinked directories even when neither final component exists yet.
    let conflict = json == trace
        || match (identity(json)?, identity(trace)?) {
            (Some(a), Some(b)) => a == b,
            (None, None) if json.file_name() == trace.file_name() => {
                matches!((identity(parent(json))?, identity(parent(trace))?), (Some(a), Some(b)) if a == b)
            }
            _ => false,
        };
    if conflict {
        return Err(Error::Cli(
            "pipeglass: --json and --trace must refer to different files".into(),
        ));
    }
    Ok(())
}

/// One pipeline stage executed directly from argv.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StageSpec {
    pub argv: Vec<OsString>,
    pub display_name: String,
}

impl StageSpec {
    /// Compact command text for user-facing diagnostics.
    pub fn command_for_error(&self) -> String {
        self.argv
            .iter()
            .map(|part| diagnostic_component(part))
            .collect::<Vec<_>>()
            .join(" ")
    }
}

/// Buffer target selected by the user.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum BufferSize {
    Auto,
    Bytes(usize),
}

/// Split the command tail into non-empty stages on `separator`.
pub fn parse_stages(
    tokens: &[OsString],
    separator: &str,
    allow_single_stage: bool,
) -> Result<Vec<StageSpec>> {
    if separator.is_empty() {
        return Err(Error::Cli(
            "pipeglass: --separator must not be empty".to_string(),
        ));
    }

    let mut stages = Vec::new();
    for argv in tokens.split(|arg| arg == separator) {
        let Some(program) = argv.first() else {
            return Err(Error::Cli(format!(
                "pipeglass: empty pipeline stage. Use STAGE {separator} STAGE"
            )));
        };
        stages.push(StageSpec {
            display_name: display_name(program),
            argv: argv.to_vec(),
        });
    }
    if !allow_single_stage && stages.len() < 2 {
        return Err(Error::Cli(format!(
            "pipeglass: expected at least two stages separated by {separator}, got {}",
            stages.len()
        )));
    }
    Ok(stages)
}

/// Parse `auto`, raw bytes, or the binary K/M/G suffixes accepted for pipe capacity.
pub fn parse_buffer_size(input: &str) -> Result<BufferSize> {
    let trimmed = input.trim();
    if trimmed.eq_ignore_ascii_case("auto") {
        return Ok(BufferSize::Auto);
    }

    let (number, multiplier) = match trimmed.as_bytes().last().copied() {
        Some(b'k' | b'K') => (&trimmed[..trimmed.len() - 1], 1024usize),
        Some(b'm' | b'M') => (&trimmed[..trimmed.len() - 1], 1024usize * 1024),
        Some(b'g' | b'G') => (&trimmed[..trimmed.len() - 1], 1024usize * 1024 * 1024),
        _ => (trimmed, 1usize),
    };

    let value = number.parse::<usize>().map_err(|_| {
        Error::Cli(format!(
            "pipeglass: invalid --buffer-size `{input}`. Use auto, bytes, 64K, 1M, or 4M"
        ))
    })?;

    let bytes = value.checked_mul(multiplier).ok_or_else(|| {
        Error::Cli(format!(
            "pipeglass: --buffer-size `{input}` is too large for this platform"
        ))
    })?;

    if bytes == 0 {
        return Err(Error::Cli(
            "pipeglass: --buffer-size must be greater than zero".to_string(),
        ));
    }

    Ok(BufferSize::Bytes(bytes))
}

/// Derive the display name from the executable basename without adding suffixes.
pub fn display_name(program: &OsStr) -> String {
    let path = Path::new(program);

    let basename = path
        .file_name()
        .filter(|name| !name.is_empty())
        .unwrap_or(program);
    basename
        .to_string_lossy()
        .chars()
        .map(|character| {
            // Executable names are untrusted terminal text.
            // Replacing controls blocks cursor-sequence and bidi injection through a crafted path.
            if unsafe_display_control(character) {
                '\u{fffd}'
            } else {
                character
            }
        })
        .collect()
}

/// Escape terminal controls in diagnostics derived from paths or arguments.
pub(crate) fn sanitize_diagnostic(message: &str) -> String {
    let mut output = String::with_capacity(message.len());
    for character in message.chars() {
        if unsafe_display_control(character) {
            output.extend(character.escape_default());
        } else {
            output.push(character);
        }
    }
    output
}

fn diagnostic_component(component: &OsStr) -> String {
    let output = sanitize_diagnostic(&component.to_string_lossy());
    let unquoted = !output.is_empty()
        && output.chars().all(|character| {
            character.is_alphanumeric()
                || matches!(
                    character,
                    '@' | '%' | '_' | '+' | '=' | ':' | ',' | '.' | '/' | '-'
                )
        });
    if unquoted {
        output
    } else {
        // This quoting is only for diagnostics, never shell reconstruction.
        // The familiar POSIX single-quote escape makes argv boundaries, whitespace, and metacharacters unambiguous.
        format!("'{}'", output.replace('\'', "'\\''"))
    }
}

pub(crate) fn unsafe_display_control(character: char) -> bool {
    character.is_control()
        || matches!(
            character,
            '\u{061c}'
                | '\u{200e}'
                | '\u{200f}'
                | '\u{202a}'..='\u{202e}'
                | '\u{2066}'..='\u{2069}'
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn os(value: &str) -> OsString {
        OsString::from(value)
    }

    #[test]
    fn splits_two_stages_without_shell_parsing() -> Result<()> {
        // Shell quoting has already disappeared at this point.
        // Only ::: carries structure for Pipeglass.
        let stages = parse_stages(
            &[os("cat"), os("a file"), os(":::"), os("wc"), os("-c")],
            ":::",
            false,
        )?;

        assert_eq!(stages[0].argv, vec![os("cat"), os("a file")]);
        assert_eq!(stages[1].argv, vec![os("wc"), os("-c")]);
        Ok(())
    }

    #[test]
    fn rejects_empty_stages() {
        // Rejecting empty stages before spawning keeps descriptor ownership unambiguous.
        let error = parse_stages(&[os("cat"), os(":::"), os(":::")], ":::", false)
            .err()
            .map(|error| error.to_string())
            .unwrap_or_default();

        assert!(error.contains("empty pipeline stage"));
    }

    #[test]
    fn parses_more_than_two_stages() -> Result<()> {
        // More stages still use the same explicit separator, with no shell pipeline parsing.
        let stages = parse_stages(
            &[os("cat"), os(":::"), os("wc"), os(":::"), os("cat")],
            ":::",
            false,
        )?;

        assert_eq!(stages.len(), 3);
        assert_eq!(stages[1].display_name, "wc");
        Ok(())
    }

    #[test]
    fn custom_separator_and_single_stage_observation() -> Result<()> {
        let stages = parse_stages(&[os("printf"), os(":::"), os("//"), os("cat")], "//", false)?;
        assert_eq!(stages.len(), 2);
        assert_eq!(stages[0].argv, vec![os("printf"), os(":::")]);

        let single = parse_stages(&[os("cat")], ":::", true)?;
        assert_eq!(single.len(), 1);

        assert!(parse_stages(&[os("cat")], "", false).is_err());
        assert!(parse_stages(&[os("cat")], ":::", false).is_err());
        Ok(())
    }

    #[test]
    fn parses_human_buffer_sizes() -> Result<()> {
        // Capacity syntax is deterministic and independent of the host kernel.
        assert_eq!(parse_buffer_size("auto")?, BufferSize::Auto);
        assert_eq!(parse_buffer_size("64K")?, BufferSize::Bytes(65_536));
        assert_eq!(parse_buffer_size("1M")?, BufferSize::Bytes(1_048_576));
        Ok(())
    }

    #[test]
    fn derives_basename_display_name() {
        // Basename extraction keeps absolute argv[0] diagnostics compact.
        assert_eq!(display_name(OsStr::new("/usr/bin/jq")), "jq");
        assert_eq!(display_name(OsStr::new("gzip")), "gzip");
    }

    #[test]
    fn sanitizes_terminal_controls_in_names_and_diagnostics() {
        // Child argv stays byte-exact for exec and reports, while Pipeglass-owned text cannot replay escapes or direction overrides.
        let program = OsStr::new("/tmp/bad\u{1b}[2J\u{202e}name");
        let stage = StageSpec {
            argv: vec![program.into(), os("line\narg")],
            display_name: display_name(program),
        };

        assert_eq!(stage.display_name, "bad�[2J�name");
        assert_eq!(
            stage.command_for_error(),
            "'/tmp/bad\\u{1b}[2J\\u{202e}name' 'line\\narg'"
        );
    }

    #[test]
    fn diagnostic_command_preserves_argument_boundaries() {
        // Diagnostic text is never executed, but whitespace and empty arguments still need to be distinguishable during spawn-failure analysis.
        let stage = StageSpec {
            argv: vec![os("missing"), os("two words"), os("")],
            display_name: "missing".to_string(),
        };

        assert_eq!(stage.command_for_error(), "missing 'two words' ''");
    }
}

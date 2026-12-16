//! Deterministic formatting, Unicode display-width truncation, and charset glyphs.

use std::time::Duration;

use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

/// Glyph set for the compact pipeline line.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum Charset {
    Unicode,
    Ascii,
}

impl Charset {
    pub(crate) fn bar(self) -> &'static str {
        match self {
            Charset::Unicode => "━",
            Charset::Ascii => "-",
        }
    }

    pub(crate) fn arrow(self) -> &'static str {
        match self {
            Charset::Unicode => "━▶",
            Charset::Ascii => "->",
        }
    }

    pub(crate) fn success(self) -> &'static str {
        match self {
            Charset::Unicode => "✓",
            Charset::Ascii => "ok",
        }
    }

    pub(crate) fn failure(self) -> &'static str {
        match self {
            Charset::Unicode => "✗",
            Charset::Ascii => "fail",
        }
    }

    pub(crate) fn ellipsis(self) -> &'static str {
        match self {
            Charset::Unicode => "…",
            Charset::Ascii => "...",
        }
    }

    pub(crate) fn sep(self) -> &'static str {
        match self {
            Charset::Unicode => " · ",
            Charset::Ascii => " | ",
        }
    }
}

/// Compact decimal byte formatter used by summaries and tests.
pub fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 7] = ["B", "kB", "MB", "GB", "TB", "PB", "EB"];
    if bytes < 1000 {
        format!("{bytes} B")
    } else {
        format_scaled_decimal(bytes as f64, &UNITS)
    }
}

/// Compact decimal rate formatter with at most three significant digits.
pub fn format_rate(bytes_per_second: f64) -> String {
    const UNITS: [&str; 7] = ["B/s", "kB/s", "MB/s", "GB/s", "TB/s", "PB/s", "EB/s"];
    let value = if bytes_per_second.is_finite() {
        bytes_per_second.max(0.0)
    } else {
        0.0
    };
    format_scaled_decimal(value, &UNITS)
}

fn format_scaled_decimal(mut value: f64, units: &[&str]) -> String {
    let mut unit = 0;
    while value >= 1000.0 && unit + 1 < units.len() {
        value /= 1000.0;
        unit += 1;
    }

    loop {
        // Rounding can promote 999.9 kB to 1.00 MB.
        let initial_decimals = if value < 10.0 {
            2
        } else if value < 100.0 {
            1
        } else {
            0
        };
        let factor = 10f64.powi(initial_decimals);
        let rounded = (value * factor).round() / factor;
        if rounded >= 1000.0 && unit + 1 < units.len() {
            value = rounded / 1000.0;
            unit += 1;
            continue;
        }

        // Choose precision again after rounding so 9.999 displays as 10.0.
        return if rounded < 10.0 {
            format!("{rounded:.2} {}", units[unit])
        } else if rounded < 100.0 {
            format!("{rounded:.1} {}", units[unit])
        } else {
            format!("{rounded:.0} {}", units[unit])
        };
    }
}

/// Compact duration formatter whose precision decreases as values grow.
pub fn format_duration(duration: Duration) -> String {
    if duration.as_secs() == 0 {
        return match duration.as_millis() {
            0 => "<1 ms".into(),
            ms => format!("{ms} ms"),
        };
    }
    let seconds = duration.as_secs_f64();
    if seconds < 9.995 {
        format!("{seconds:.2}s")
    } else if seconds < 99.95 {
        format!("{seconds:.1}s")
    } else {
        format!("{seconds:.0}s")
    }
}

pub(crate) fn signal_name(signal: i32) -> String {
    match signal {
        libc::SIGINT => "SIGINT".to_string(),
        libc::SIGTERM => "SIGTERM".to_string(),
        libc::SIGHUP => "SIGHUP".to_string(),
        libc::SIGQUIT => "SIGQUIT".to_string(),
        libc::SIGPIPE => "SIGPIPE".to_string(),
        libc::SIGKILL => "SIGKILL".to_string(),
        libc::SIGABRT => "SIGABRT".to_string(),
        libc::SIGSEGV => "SIGSEGV".to_string(),
        libc::SIGBUS => "SIGBUS".to_string(),
        libc::SIGFPE => "SIGFPE".to_string(),
        libc::SIGILL => "SIGILL".to_string(),
        value => format!("signal {value}"),
    }
}

pub(crate) fn truncate_display(input: &str, max_width: usize, charset: Charset) -> String {
    if display_width(input) <= max_width {
        return input.to_string();
    }

    if max_width == 0 {
        return String::new();
    }

    let ellipsis = charset.ellipsis();
    let ellipsis_width = display_width(ellipsis);
    if max_width <= ellipsis_width {
        let mut out = String::new();
        let mut width = 0usize;
        for ch in ellipsis.chars() {
            let cw = ch.width().unwrap_or(0);
            if width + cw > max_width {
                break;
            }
            out.push(ch);
            width += cw;
        }
        return out;
    }

    let mut output = String::new();
    let target = max_width - ellipsis_width;
    let mut width = 0usize;

    for character in input.chars() {
        let character_width = character.width().unwrap_or(0);
        if width + character_width > target {
            break;
        }
        output.push(character);
        width += character_width;
    }

    output.push_str(ellipsis);
    output
}

pub(crate) fn display_width(input: &str) -> usize {
    UnicodeWidthStr::width(input)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_duration_promotes_precision_at_rounding_boundaries() {
        assert_eq!(format_duration(Duration::from_millis(9_994)), "9.99s");
        assert_eq!(format_duration(Duration::from_millis(9_996)), "10.0s");
        assert_eq!(format_duration(Duration::from_millis(99_940)), "99.9s");
        assert_eq!(format_duration(Duration::from_millis(99_960)), "100s");
    }
}

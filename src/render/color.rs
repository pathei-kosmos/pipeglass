//! Semantic ANSI styling applied over fixed-geometry layout output.

use std::ops::Range;

use super::{
    RenderModel,
    layout::{PipelineLayout, pipeline_failed},
};

pub(super) const RATE_COLOR: &str = "\x1b[36m";
const PRESSURE_COLOR: &str = "\x1b[33m";
const FAILURE_COLOR: &str = "\x1b[31m";
const DIM_COLOR: &str = "\x1b[2m";

/// Apply semantic ANSI styling to graph spans without altering any display cell.
pub(super) fn colorize_graph(pipeline: &PipelineLayout, enabled: bool) -> String {
    if !enabled {
        return pipeline.text.clone();
    }

    let mut styled: Vec<(Range<usize>, &'static str)> = Vec::with_capacity(
        pipeline.stage_spans.len() + pipeline.rate_spans.len() + pipeline.connector_spans.len() * 2,
    );

    for span in &pipeline.stage_spans {
        if span.failed {
            styled.push((span.range.clone(), FAILURE_COLOR));
        }
    }

    for span in &pipeline.connector_spans {
        let style = if span.failed {
            Some(FAILURE_COLOR)
        } else if span.pressured {
            Some(PRESSURE_COLOR)
        } else if span.closed {
            Some(DIM_COLOR)
        } else {
            None
        };
        if let Some(style) = style {
            styled.push((span.left_bar.clone(), style));
            styled.push((span.right_arrow.clone(), style));
        }
    }

    for span in &pipeline.rate_spans {
        let style = if !span.measured {
            DIM_COLOR
        } else if span.failed {
            FAILURE_COLOR
        } else if span.pressured {
            PRESSURE_COLOR
        } else if span.closed {
            DIM_COLOR
        } else {
            RATE_COLOR
        };
        styled.push((span.range.clone(), style));
    }

    styled.sort_by_key(|(range, _)| range.start);

    let mut output = String::with_capacity(pipeline.text.len() + styled.len() * 9);
    let mut cursor = 0usize;
    for (range, style) in styled {
        // Defensive checks keep malformed layout metadata from slicing inside UTF-8 or overlapping earlier styled segments.
        if range.is_empty()
            || range.start < cursor
            || range.end > pipeline.text.len()
            || !pipeline.text.is_char_boundary(range.start)
            || !pipeline.text.is_char_boundary(range.end)
        {
            continue;
        }
        output.push_str(&pipeline.text[cursor..range.start]);
        output.push_str(style);
        output.push_str(&pipeline.text[range.clone()]);
        output.push_str("\x1b[0m");
        cursor = range.end;
    }
    output.push_str(&pipeline.text[cursor..]);
    output
}

/// Apply restrained semantic color after layout fixes display geometry.
///
/// Colors the status icon/keyword and percentage label keywords while keeping numerical values high-contrast.
/// Failure summaries skip metric styling so command names cannot be mistaken for annotations.
pub fn colorize(rendered: &str, model: &RenderModel, enabled: bool) -> String {
    if !enabled {
        return rendered.to_string();
    }

    let mut lines = rendered.lines().map(str::to_string).collect::<Vec<_>>();
    if model.live {
        if let Some(line) = lines.get_mut(1) {
            *line = style_percentage_label(line, "pressure", "\x1b[33m");
            *line = style_percentage_label(line, "starved", "\x1b[33m");
            *line = style_percentage_label(line, "buffer", "\x1b[2m");
            *line = style_percentage_label(line, "CPU", "\x1b[1m");
            if model.termination_signal.is_some() {
                *line = line.replacen("interrupting", "\x1b[31minterrupting\x1b[0m", 1);
            }
        }
    } else if model.termination_signal.is_some() || pipeline_failed(model) {
        if let Some(line) = lines.get_mut(0) {
            if line.starts_with('✗') {
                *line = line.replacen('✗', "\x1b[31m✗\x1b[0m", 1);
            } else if line.starts_with("fail ") {
                *line = line.replacen("fail", "\x1b[31mfail\x1b[0m", 1);
            }
            if model.termination_signal.is_some() {
                *line = line.replacen("interrupted", "\x1b[31minterrupted\x1b[0m", 1);
            }
        }
    } else {
        // A successful final status has no stage names, and pressure is its only optional semantic percentage.
        if let Some(line) = lines.last_mut() {
            if line.starts_with('✓') {
                *line = line.replacen('✓', "\x1b[32m✓\x1b[0m", 1);
            } else if line.starts_with("ok ") {
                *line = line.replacen("ok", "\x1b[32mok\x1b[0m", 1);
            }
            *line = style_percentage_label(line, "pressure", "\x1b[33m");
        }
    }
    lines.join("\n")
}

fn style_percentage_label(line: &str, label: &str, style: &str) -> String {
    let needle = format!("{label} ");
    let mut output = String::with_capacity(line.len());
    let mut cursor = 0usize;

    while let Some(relative) = line[cursor..].find(&needle) {
        let start = cursor + relative;
        let value_start = start + needle.len();
        let value = &line[value_start..];
        let numeric_len = value
            .bytes()
            .take_while(|byte| byte.is_ascii_digit() || *byte == b'.')
            .count();
        let valid_percentage = numeric_len > 0 && value.as_bytes().get(numeric_len) == Some(&b'%');

        output.push_str(&line[cursor..start]);
        if valid_percentage {
            output.push_str(style);
            output.push_str(label);
            output.push_str("\x1b[0m");
        } else {
            output.push_str(label);
        }
        cursor = start + label.len();
    }
    output.push_str(&line[cursor..]);
    output
}

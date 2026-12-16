//! Plain-text pipeline graph layout, viewport focusing, and annotation placement.

use std::ops::Range;

use unicode_width::UnicodeWidthChar;

use super::{
    Charset, RenderEdge, RenderEdgeState, RenderExit, RenderModel, RenderOptions,
    RenderProcessState,
    color::{colorize, colorize_graph},
    format::{
        display_width, format_bytes, format_duration, format_rate, signal_name, truncate_display,
    },
};

// Every `format_rate` result fits nine display columns.
// Bars absorb spare width so each rate keeps a single space on either side.
pub(super) const RATE_FIELD_WIDTH: usize = 9;

#[derive(Clone, Debug)]
pub(super) struct RateSpan {
    pub(super) range: Range<usize>,
    pub(super) measured: bool,
    pub(super) pressured: bool,
    pub(super) closed: bool,
    pub(super) failed: bool,
}

#[derive(Clone, Debug)]
pub(super) struct ConnectorSpan {
    pub(super) left_bar: Range<usize>,
    pub(super) right_arrow: Range<usize>,
    pub(super) pressured: bool,
    pub(super) closed: bool,
    pub(super) failed: bool,
}

#[derive(Clone, Debug)]
pub(super) struct StageSpan {
    pub(super) range: Range<usize>,
    pub(super) failed: bool,
}

pub(super) struct PipelineLayout {
    pub(super) text: String,
    pub(super) stage_offsets: Vec<Option<usize>>,
    pub(super) edge_offsets: Vec<Option<usize>>,
    pub(super) external_input_offset: Option<usize>,
    pub(super) external_output_offset: Option<usize>,
    pub(super) rate_spans: Vec<RateSpan>,
    pub(super) connector_spans: Vec<ConnectorSpan>,
    pub(super) stage_spans: Vec<StageSpan>,
}

impl PipelineLayout {
    fn empty(model: &RenderModel) -> Self {
        Self {
            text: String::new(),
            stage_offsets: vec![None; model.stages.len()],
            edge_offsets: vec![None; model.edges.len()],
            external_input_offset: None,
            external_output_offset: None,
            rate_spans: Vec::new(),
            connector_spans: Vec::new(),
            stage_spans: Vec::new(),
        }
    }

    fn truncated(mut self, width: usize, charset: Charset) -> Self {
        let original_width = display_width(&self.text);
        let retained_width = if original_width > width {
            width.saturating_sub(display_width(charset.ellipsis()))
        } else {
            width
        };
        let mut retained_bytes = 0usize;
        let mut seen_width = 0usize;
        for ch in self.text.chars() {
            let cw = ch.width().unwrap_or(0);
            if seen_width + cw > retained_width {
                break;
            }
            seen_width += cw;
            retained_bytes += ch.len_utf8();
        }

        self.rate_spans
            .retain(|span| span.range.end <= retained_bytes);
        self.connector_spans.retain(|span| {
            span.left_bar.end <= retained_bytes && span.right_arrow.end <= retained_bytes
        });
        self.stage_spans
            .retain(|span| span.range.end <= retained_bytes);

        self.text = truncate_display(&self.text, width, charset);
        for offset in self
            .stage_offsets
            .iter_mut()
            .chain(&mut self.edge_offsets)
            .chain(std::iter::once(&mut self.external_input_offset))
            .chain(std::iter::once(&mut self.external_output_offset))
        {
            if offset.is_some_and(|value| value >= width) {
                *offset = None;
            }
        }
        self
    }

    fn anchor_offset(&self, anchor: AnnotationAnchor) -> Option<usize> {
        match anchor {
            AnnotationAnchor::Left => Some(0),
            AnnotationAnchor::ExternalInput => self.external_input_offset,
            AnnotationAnchor::ExternalOutput => self.external_output_offset,
            AnnotationAnchor::Stage(index) => self.stage_offsets.get(index).copied().flatten(),
            AnnotationAnchor::Edge(index) => self.edge_offsets.get(index).copied().flatten(),
        }
    }
}

pub(super) fn pipeline_failed(model: &RenderModel) -> bool {
    if model.termination_signal.is_some() {
        return true;
    }
    if model.pipefail {
        model.stages.iter().any(|stage| !stage.exit.success())
    } else {
        model
            .stages
            .last()
            .is_some_and(|stage| !stage.exit.success())
    }
}

pub(super) fn render_final_with_color(
    model: &RenderModel,
    options: RenderOptions,
    color_enabled: bool,
) -> String {
    if model.termination_signal.is_some() || pipeline_failed(model) {
        let mut lines = vec![render_status_line(model, options, false)];
        if model.termination_signal.is_none() {
            if let Some(detail) = model
                .failure_detail
                .as_deref()
                .filter(|_| options.width > 2)
            {
                lines.push(format!(
                    "  {}",
                    truncate_display(
                        detail.trim_end_matches(['\r', '\n']),
                        options.width.saturating_sub(2),
                        options.charset,
                    )
                ));
            }
        }
        if total_relayed_bytes(model) > 0 && options.width >= 24 {
            let pipeline = render_pipeline_layout(model, options);
            if !pipeline.text.is_empty() {
                lines.push(colorize_graph(&pipeline, color_enabled));
            }
        }
        return colorize(&lines.join("\n"), model, color_enabled);
    }

    let pipeline = render_pipeline_layout(model, options);
    let lines = [
        colorize_graph(&pipeline, color_enabled),
        render_status_line(model, options, false),
    ];
    colorize(&lines.join("\n"), model, color_enabled)
}

pub(super) fn render_live_with_color(
    model: &RenderModel,
    options: RenderOptions,
    color_enabled: bool,
) -> String {
    let pipeline = render_pipeline_layout(model, options);
    let lines = [
        colorize_graph(&pipeline, color_enabled),
        render_live_status_line(model, &pipeline, options.charset, options.width),
    ];
    colorize(&lines.join("\n"), model, color_enabled)
}

pub(super) fn render_pipeline_layout(
    model: &RenderModel,
    options: RenderOptions,
) -> PipelineLayout {
    if model.stages.is_empty() {
        return PipelineLayout::empty(model);
    }

    let total_edges = model.edges.len()
        + usize::from(model.external_input_edge.is_some())
        + usize::from(model.external_output_edge.is_some());

    let mut stage_name_width = 14usize;
    for _ in 0..6 {
        let line = pipeline_line_with_stage_width(model, options.charset, stage_name_width, 1);
        if display_width(&line.text) <= options.width {
            let edge_count = total_edges.max(1);
            let spare = options.width.saturating_sub(display_width(&line.text));
            let bar_width = 1 + (spare / edge_count).min(6);
            return pipeline_line_with_stage_width(
                model,
                options.charset,
                stage_name_width,
                bar_width,
            );
        }
        stage_name_width = stage_name_width.saturating_sub(2);
    }

    let focused = (model.stages.len() > 2)
        .then(|| focused_pipeline_line(model, options))
        .flatten();
    if let Some(line) = focused {
        return line;
    }

    let line = pipeline_line_with_stage_width(model, options.charset, stage_name_width, 1);
    line.truncated(options.width, options.charset)
}

fn focused_pipeline_line(model: &RenderModel, options: RenderOptions) -> Option<PipelineLayout> {
    let focus_edge = focus_edge(model)?;
    let max_window = model.stages.len();

    // Preserve recognizable names before adding surrounding stages.
    // Two useful labels beat four indistinguishable fragments.
    for stage_name_width in (4..=12).rev().step_by(2) {
        for window_len in (2..=max_window).rev() {
            let start = focused_window_start(model.stages.len(), focus_edge, window_len);
            let line = pipeline_window_line(
                model,
                options.charset,
                start,
                start + window_len,
                stage_name_width,
                1,
            );
            if display_width(&line.text) <= options.width {
                let edge_count = window_len.saturating_sub(1).max(1);
                let spare = options.width.saturating_sub(display_width(&line.text));
                let bar_width = 1 + (spare / edge_count).min(6);
                return Some(pipeline_window_line(
                    model,
                    options.charset,
                    start,
                    start + window_len,
                    stage_name_width,
                    bar_width,
                ));
            }
        }
    }

    None
}

fn focus_edge(model: &RenderModel) -> Option<usize> {
    if model.edges.is_empty() {
        return None;
    }

    model.focus_edge.or_else(|| preferred_focus_edge(model))
}

pub(super) fn preferred_focus_edge(model: &RenderModel) -> Option<usize> {
    if model.edges.is_empty() {
        return None;
    }

    // Evidence priority is failure, pressure, CPU, starvation, draining, occupancy, then activity.
    // Byte-rate differences alone imply no bottleneck.
    if let Some((stage_index, _)) = model
        .stages
        .iter()
        .enumerate()
        .find(|(_, stage)| !matches!(stage.exit, RenderExit::Running | RenderExit::Success))
    {
        return Some(stage_index.min(model.edges.len() - 1));
    }
    if let Some((stage_index, _)) = model.stages.iter().enumerate().find(|(_, stage)| {
        matches!(
            stage.process_state,
            Some(RenderProcessState::Stopped | RenderProcessState::Uninterruptible)
        )
    }) {
        return Some(stage_index.min(model.edges.len() - 1));
    }
    if let Some((index, _)) = model
        .edges
        .iter()
        .enumerate()
        .filter(|(_, edge)| edge.pressure_ratio >= 0.05)
        .max_by(|left, right| left.1.pressure_ratio.total_cmp(&right.1.pressure_ratio))
    {
        return Some(index);
    }
    if let Some((stage_index, _)) = model
        .stages
        .iter()
        .enumerate()
        .filter_map(|(index, stage)| stage.cpu_percent.map(|cpu| (index, cpu)))
        .filter(|(_, cpu)| *cpu >= 80.0)
        .max_by(|left, right| left.1.total_cmp(&right.1))
    {
        return Some(stage_index.min(model.edges.len() - 1));
    }
    if let Some((index, _)) = model
        .edges
        .iter()
        .enumerate()
        .filter(|(_, edge)| edge.starvation_ratio >= 0.2)
        .max_by(|left, right| left.1.starvation_ratio.total_cmp(&right.1.starvation_ratio))
    {
        return Some(index);
    }
    if let Some((index, _)) = model
        .edges
        .iter()
        .enumerate()
        .find(|(_, edge)| edge.state == RenderEdgeState::ProducerEof)
    {
        return Some(index);
    }
    if let Some((index, _)) = model
        .edges
        .iter()
        .enumerate()
        .filter_map(|(index, edge)| edge.occupancy_ratio.map(|ratio| (index, ratio)))
        .filter(|(_, ratio)| *ratio >= 0.8)
        .max_by(|left, right| left.1.total_cmp(&right.1))
    {
        return Some(index);
    }

    model
        .edges
        .iter()
        .enumerate()
        .filter_map(|(index, edge)| edge.rate_bytes_per_second.map(|rate| (index, rate)))
        .max_by(|left, right| left.1.total_cmp(&right.1))
        .map(|(index, _)| index)
        .or(Some(0))
}

fn focused_window_start(stage_count: usize, focus_edge: usize, window_len: usize) -> usize {
    debug_assert!(window_len >= 2);
    debug_assert!(stage_count >= window_len);

    let centered = focus_edge.saturating_sub((window_len - 2) / 2);
    centered.min(stage_count - window_len)
}

fn pipeline_window_line(
    model: &RenderModel,
    charset: Charset,
    start: usize,
    end: usize,
    stage_name_width: usize,
    bar_width: usize,
) -> PipelineLayout {
    debug_assert!(start < end);
    debug_assert!(end <= model.stages.len());

    let mut output = String::new();
    let mut stage_offsets = vec![None; model.stages.len()];
    let mut edge_offsets = vec![None; model.edges.len()];
    let mut rate_spans = Vec::new();
    let mut connector_spans = Vec::new();
    let mut stage_spans = Vec::new();

    if start > 0 {
        output.push_str(charset.ellipsis());
        output.push(' ');
        output.push_str(charset.arrow());
        output.push(' ');
    }

    for index in start..end {
        if index > start {
            output.push(' ');
        }

        stage_offsets[index] = Some(display_width(&output));
        let stage_start = output.len();
        output.push_str(&truncate_display(
            &model.stages[index].name,
            stage_name_width,
            charset,
        ));
        let stage_end = output.len();
        stage_spans.push(StageSpan {
            range: stage_start..stage_end,
            failed: model.live
                && !matches!(
                    model.stages[index].exit,
                    RenderExit::Running | RenderExit::Success
                ),
        });

        let edge = (index + 1 < end).then(|| model.edges.get(index)).flatten();
        if let Some(edge) = edge {
            let placement = push_edge_connector(&mut output, charset, bar_width, edge, model.live);
            edge_offsets[index] = Some(placement.annotation_offset);
            rate_spans.push(placement.rate_span);
            connector_spans.push(placement.connector_span);
        }
    }

    if end < model.stages.len() {
        output.push(' ');
        output.push_str(charset.arrow());
        output.push(' ');
        output.push_str(charset.ellipsis());
    }

    PipelineLayout {
        text: output,
        stage_offsets,
        edge_offsets,
        external_input_offset: None,
        external_output_offset: None,
        rate_spans,
        connector_spans,
        stage_spans,
    }
}

fn pipeline_line_with_stage_width(
    model: &RenderModel,
    charset: Charset,
    stage_name_width: usize,
    bar_width: usize,
) -> PipelineLayout {
    let mut output = String::new();
    let mut stage_offsets = vec![None; model.stages.len()];
    let mut edge_offsets = vec![None; model.edges.len()];
    let mut external_input_offset = None;
    let mut external_output_offset = None;
    let mut rate_spans = Vec::new();
    let mut connector_spans = Vec::new();
    let mut stage_spans = Vec::new();

    if let Some(edge) = model.external_input_edge.as_ref() {
        output.push_str(&truncate_display("stdin", stage_name_width, charset));
        let placement = push_edge_connector(&mut output, charset, bar_width, edge, model.live);
        external_input_offset = Some(placement.annotation_offset);
        rate_spans.push(placement.rate_span);
        connector_spans.push(placement.connector_span);
        output.push(' ');
    }

    for (index, stage) in model.stages.iter().enumerate() {
        if index > 0 {
            output.push(' ');
        }

        stage_offsets[index] = Some(display_width(&output));
        let stage_start = output.len();
        output.push_str(&truncate_display(&stage.name, stage_name_width, charset));
        let stage_end = output.len();
        stage_spans.push(StageSpan {
            range: stage_start..stage_end,
            failed: model.live && !matches!(stage.exit, RenderExit::Running | RenderExit::Success),
        });

        if let Some(edge) = model.edges.get(index) {
            let placement = push_edge_connector(&mut output, charset, bar_width, edge, model.live);
            edge_offsets[index] = Some(placement.annotation_offset);
            rate_spans.push(placement.rate_span);
            connector_spans.push(placement.connector_span);
        }
    }

    if let Some(edge) = model.external_output_edge.as_ref() {
        let placement = push_edge_connector(&mut output, charset, bar_width, edge, model.live);
        external_output_offset = Some(placement.annotation_offset);
        rate_spans.push(placement.rate_span);
        connector_spans.push(placement.connector_span);
        output.push(' ');
        output.push_str(&truncate_display("stdout", stage_name_width, charset));
    }

    PipelineLayout {
        text: output,
        stage_offsets,
        edge_offsets,
        external_input_offset,
        external_output_offset,
        rate_spans,
        connector_spans,
        stage_spans,
    }
}

fn all_edges(model: &RenderModel) -> impl Iterator<Item = &RenderEdge> {
    model
        .external_input_edge
        .iter()
        .chain(model.edges.iter())
        .chain(model.external_output_edge.iter())
}

pub(super) fn render_status_line(
    model: &RenderModel,
    options: RenderOptions,
    plain: bool,
) -> String {
    let RenderOptions { width, charset } = options;
    let sep = charset.sep();
    let edge_count = model.edges.len()
        + usize::from(model.external_input_edge.is_some())
        + usize::from(model.external_output_edge.is_some());
    let total_bytes = total_relayed_bytes(model);
    let peak = all_edges(model)
        .filter_map(|edge| edge.peak_bytes_per_second)
        .reduce(f64::max);
    let relayed = relayed_description(total_bytes, edge_count);
    let buffer_adjustment = buffer_adjustment(model);

    if let Some(signal) = model.termination_signal {
        let adjustment = buffer_adjustment
            .as_deref()
            .map_or(String::new(), |value| format!("{sep}{value}"));
        return truncate_display(
            &format!(
                "{} interrupted by {} after {}{sep}{}{}",
                charset.failure(),
                signal_name(signal),
                format_duration(model.elapsed),
                relayed,
                adjustment
            ),
            width,
            charset,
        );
    }

    if pipeline_failed(model) {
        let failing = if model.pipefail {
            model
                .stages
                .iter()
                .enumerate()
                .rev()
                .find(|(_, stage)| !stage.exit.success())
        } else {
            model
                .stages
                .len()
                .checked_sub(1)
                .and_then(|last| model.stages.get(last).map(|stage| (last, stage)))
                .filter(|(_, stage)| !stage.exit.success())
        };
        if let Some((index, stage)) = failing {
            let mut message = format!(
                "{} {} {} after {}",
                charset.failure(),
                stage_diagnostic_label(model, index),
                stage.exit.outcome_phrase(),
                format_duration(stage.elapsed.unwrap_or(model.elapsed)),
            );
            if !plain {
                message.push_str(sep);
                message.push_str(&relayed);
                if let Some(adjustment) = buffer_adjustment {
                    message.push_str(sep);
                    message.push_str(&adjustment);
                }
            }
            return truncate_display(&message, width, charset);
        }
    }

    let pressure = max_pressure(model);
    let mut full_parts = vec![
        format!("{} {}", charset.success(), relayed),
        format_duration(model.elapsed),
    ];
    if let Some(adjustment) = buffer_adjustment.as_ref() {
        full_parts.push(adjustment.clone());
    }
    if let Some(peak) = peak {
        full_parts.push(format!("peak {}", format_rate(peak)));
    }
    if pressure >= 0.005 {
        full_parts.push(format!("pressure {:.0}%", pressure * 100.0));
    }
    if let Some((index, stage)) = (!model.pipefail)
        .then(|| {
            model
                .stages
                .iter()
                .enumerate()
                .rev()
                .find(|(_, stage)| !stage.exit.success())
        })
        .flatten()
    {
        full_parts.push(format!(
            "upstream {} {}",
            stage_diagnostic_label(model, index),
            stage.exit.outcome_phrase()
        ));
    } else if plain {
        let count = model.stages.len();
        full_parts.push(format!(
            "{count} {}",
            if count == 1 { "stage" } else { "stages" }
        ));
    } else {
        full_parts.push(format!(
            "all {} stages exited successfully",
            model.stages.len()
        ));
    }
    let full = full_parts.join(sep);
    if display_width(&full) <= width {
        return full;
    }

    let mut compact_parts = vec![
        format!(
            "{} {} relayed",
            charset.success(),
            format_bytes(total_bytes)
        ),
        format_duration(model.elapsed),
    ];
    if buffer_adjustment.is_some() {
        compact_parts.push("auto buffer adjusted".to_string());
    }
    if let Some(peak) = peak {
        compact_parts.push(format!("peak {}", format_rate(peak)));
    }
    if pressure >= 0.005 {
        compact_parts.push(format!("pressure {:.0}%", pressure * 100.0));
    }
    let compact = compact_parts.join(sep);
    if display_width(&compact) <= width {
        return compact;
    }

    let mut essential = vec![
        format!("{} {}", charset.success(), format_bytes(total_bytes)),
        format_duration(model.elapsed),
    ];
    if buffer_adjustment.is_some() {
        essential.push("buffer adjusted".to_string());
    }
    if pressure >= 0.005 {
        essential.push(format!("pressure {:.0}%", pressure * 100.0));
    }
    let essential = essential.join(sep);
    if display_width(&essential) <= width {
        essential
    } else {
        truncate_display(
            &format!(
                "{} {}{sep}{}",
                charset.success(),
                format_bytes(total_bytes),
                format_duration(model.elapsed)
            ),
            width,
            charset,
        )
    }
}

fn buffer_adjustment(model: &RenderModel) -> Option<String> {
    let degraded = all_edges(model)
        .filter(|edge| {
            edge.automatic_capacity && edge.buffer_capacity_bytes != edge.buffer_target_bytes
        })
        .collect::<Vec<_>>();
    let first = degraded.first()?;
    if degraded.iter().all(|edge| {
        edge.buffer_capacity_bytes == first.buffer_capacity_bytes
            && edge.buffer_target_bytes == first.buffer_target_bytes
    }) {
        Some(format!(
            "auto buffer {} (target {})",
            format_bytes(first.buffer_capacity_bytes as u64),
            format_bytes(first.buffer_target_bytes as u64)
        ))
    } else {
        Some(format!("auto buffer adjusted on {} edges", degraded.len()))
    }
}

pub(super) fn render_live_status_line(
    model: &RenderModel,
    pipeline: &PipelineLayout,
    charset: Charset,
    width: usize,
) -> String {
    let edge_count = model.edges.len()
        + usize::from(model.external_input_edge.is_some())
        + usize::from(model.external_output_edge.is_some());
    let total_bytes = total_relayed_bytes(model);
    let mut annotations = Vec::new();

    if let Some(signal) = model.termination_signal {
        annotations.push(Annotation {
            anchor: AnnotationAnchor::Left,
            text: format!("interrupting {}", signal_name(signal)),
            priority: 0,
            sort_metric: f64::INFINITY,
        });
    }

    for (index, stage) in model.stages.iter().enumerate() {
        if !matches!(stage.exit, RenderExit::Running | RenderExit::Success) {
            annotations.push(Annotation {
                anchor: AnnotationAnchor::Stage(index),
                text: format!(
                    "{} {}",
                    stage_diagnostic_label(model, index),
                    stage.exit.outcome_phrase()
                ),
                priority: 0,
                sort_metric: 1.0,
            });
        }
    }

    for (index, stage) in model.stages.iter().enumerate() {
        let label = match stage.process_state {
            Some(RenderProcessState::Stopped) => Some("stopped"),
            Some(RenderProcessState::Uninterruptible) => Some("uninterruptible"),
            _ => None,
        };
        if let Some(state) = label {
            annotations.push(Annotation {
                anchor: AnnotationAnchor::Stage(index),
                text: state.to_string(),
                priority: 1,
                sort_metric: 1.0,
            });
        }
    }

    // Pressure annotations (priority 2).
    if let Some(visible) = model.annotation_visibility.as_ref() {
        for (index, edge) in model.edges.iter().enumerate() {
            if visible.pressure_edges.get(index).copied().unwrap_or(false) {
                annotations.push(Annotation {
                    anchor: AnnotationAnchor::Edge(index),
                    text: format!("pressure {:.0}%", edge.pressure_ratio * 100.0),
                    priority: 2,
                    sort_metric: edge.pressure_ratio,
                });
            }
        }
    } else if let Some((index, edge)) = model
        .edges
        .iter()
        .enumerate()
        .max_by(|left, right| left.1.pressure_ratio.total_cmp(&right.1.pressure_ratio))
        .filter(|(_, edge)| edge.pressure_ratio >= 0.05)
    {
        annotations.push(Annotation {
            anchor: AnnotationAnchor::Edge(index),
            text: format!("pressure {:.0}%", edge.pressure_ratio * 100.0),
            priority: 2,
            sort_metric: edge.pressure_ratio,
        });
    }

    // CPU annotations (priority 3).
    if let Some(visible) = model.annotation_visibility.as_ref() {
        for (index, stage) in model.stages.iter().enumerate() {
            if visible.cpu_stages.get(index).copied().unwrap_or(false) {
                if let Some(cpu) = stage.cpu_percent {
                    annotations.push(Annotation {
                        anchor: AnnotationAnchor::Stage(index),
                        text: format!("CPU {cpu:.0}%"),
                        priority: 3,
                        sort_metric: cpu,
                    });
                }
            }
        }
    } else if let Some((index, cpu)) = model
        .stages
        .iter()
        .enumerate()
        .filter_map(|(index, stage)| stage.cpu_percent.map(|cpu| (index, cpu)))
        .max_by(|left, right| left.1.total_cmp(&right.1))
        .filter(|(_, cpu)| *cpu >= 80.0)
    {
        annotations.push(Annotation {
            anchor: AnnotationAnchor::Stage(index),
            text: format!("CPU {cpu:.0}%"),
            priority: 3,
            sort_metric: cpu,
        });
    }

    // Starvation annotations (priority 4).
    if let Some(visible) = model.annotation_visibility.as_ref() {
        for (index, edge) in model.edges.iter().enumerate() {
            if visible
                .starvation_edges
                .get(index)
                .copied()
                .unwrap_or(false)
            {
                annotations.push(Annotation {
                    anchor: AnnotationAnchor::Edge(index),
                    text: format!("starved {:.0}%", edge.starvation_ratio * 100.0),
                    priority: 4,
                    sort_metric: edge.starvation_ratio,
                });
            }
        }
    } else if let Some((index, edge)) = model
        .edges
        .iter()
        .enumerate()
        .max_by(|left, right| left.1.starvation_ratio.total_cmp(&right.1.starvation_ratio))
        .filter(|(_, edge)| edge.starvation_ratio >= 0.2)
    {
        annotations.push(Annotation {
            anchor: AnnotationAnchor::Edge(index),
            text: format!("starved {:.0}%", edge.starvation_ratio * 100.0),
            priority: 4,
            sort_metric: edge.starvation_ratio,
        });
    }

    // Draining annotations (priority 5).
    if let Some(edge) = model.external_input_edge.as_ref() {
        if edge.state == RenderEdgeState::ProducerEof
            && model
                .stages
                .first()
                .is_some_and(|stage| stage.exit == RenderExit::Running)
        {
            annotations.push(Annotation {
                anchor: AnnotationAnchor::ExternalInput,
                text: "draining".to_string(),
                priority: 5,
                sort_metric: 1.0,
            });
        }
    }
    for (index, edge) in model.edges.iter().enumerate() {
        if edge.state == RenderEdgeState::ProducerEof
            && model
                .stages
                .get(index + 1)
                .is_some_and(|stage| stage.exit == RenderExit::Running)
        {
            annotations.push(Annotation {
                anchor: AnnotationAnchor::Edge(index),
                text: "draining".to_string(),
                priority: 5,
                sort_metric: 1.0,
            });
        }
    }

    // Buffer occupancy annotations (priority 6).
    if let Some(visible) = model.annotation_visibility.as_ref() {
        for (index, edge) in model.edges.iter().enumerate() {
            if visible.occupancy_edges.get(index).copied().unwrap_or(false) {
                if let Some(ratio) = edge.occupancy_ratio {
                    annotations.push(Annotation {
                        anchor: AnnotationAnchor::Edge(index),
                        text: format!("buffer {:.0}%", ratio * 100.0),
                        priority: 6,
                        sort_metric: ratio,
                    });
                }
            }
        }
    } else if let Some((index, ratio)) = model
        .edges
        .iter()
        .enumerate()
        .filter_map(|(index, edge)| edge.occupancy_ratio.map(|ratio| (index, ratio)))
        .max_by(|left, right| left.1.total_cmp(&right.1))
        .filter(|(_, ratio)| *ratio >= 0.8)
    {
        annotations.push(Annotation {
            anchor: AnnotationAnchor::Edge(index),
            text: format!("buffer {:.0}%", ratio * 100.0),
            priority: 6,
            sort_metric: ratio,
        });
    }
    push_external_annotations(model, &mut annotations);

    if let Some(line) = place_annotations(pipeline, charset, width, annotations) {
        return line;
    }

    truncate_display(
        &[
            relayed_description(total_bytes, edge_count),
            format_duration(model.elapsed),
        ]
        .join(charset.sep()),
        width,
        charset,
    )
}

fn push_external_annotations(model: &RenderModel, annotations: &mut Vec<Annotation>) {
    let visibility = model.annotation_visibility.as_ref();
    for (anchor, edge, visible) in [
        (
            AnnotationAnchor::ExternalInput,
            model.external_input_edge.as_ref(),
            visibility.map(|v| v.external_input),
        ),
        (
            AnnotationAnchor::ExternalOutput,
            model.external_output_edge.as_ref(),
            visibility.map(|v| v.external_output),
        ),
    ] {
        let Some(edge) = edge else { continue };
        for (label, ratio, threshold, priority, shown) in [
            (
                "pressure",
                Some(edge.pressure_ratio),
                0.05,
                2,
                visible.map(|v| v.pressure),
            ),
            (
                "starved",
                Some(edge.starvation_ratio),
                0.20,
                4,
                visible.map(|v| v.starvation),
            ),
            (
                "buffer",
                edge.occupancy_ratio,
                0.80,
                6,
                visible.map(|v| v.occupancy),
            ),
        ] {
            let Some(ratio) = ratio else { continue };
            if shown.unwrap_or(ratio >= threshold) {
                annotations.push(Annotation {
                    anchor,
                    text: format!("{label} {:.0}%", ratio * 100.0),
                    priority,
                    sort_metric: ratio,
                });
            }
        }
    }
}

fn stage_diagnostic_label(model: &RenderModel, index: usize) -> String {
    let Some(stage) = model.stages.get(index) else {
        return format!("stage {}", index.saturating_add(1));
    };
    let duplicate = model
        .stages
        .iter()
        .filter(|candidate| candidate.name == stage.name)
        .take(2)
        .count()
        > 1;
    if duplicate {
        format!("stage {} (`{}`)", index.saturating_add(1), stage.name)
    } else {
        stage.name.clone()
    }
}

#[derive(Copy, Clone)]
enum AnnotationAnchor {
    Left,
    ExternalInput,
    ExternalOutput,
    Stage(usize),
    Edge(usize),
}

struct Annotation {
    anchor: AnnotationAnchor,
    text: String,
    priority: u8,
    sort_metric: f64,
}

fn place_annotations(
    pipeline: &PipelineLayout,
    charset: Charset,
    width: usize,
    mut candidates: Vec<Annotation>,
) -> Option<String> {
    candidates.sort_by(|left, right| {
        left.priority
            .cmp(&right.priority)
            .then_with(|| right.sort_metric.total_cmp(&left.sort_metric))
    });
    let mut placements: Vec<(usize, String)> = Vec::new();

    for candidate in candidates {
        let Some(anchor) = pipeline.anchor_offset(candidate.anchor) else {
            continue;
        };
        let text = truncate_display(&candidate.text, width, charset);
        let text_width = display_width(&text);
        let start = anchor.min(width.saturating_sub(text_width));
        let end = start.saturating_add(text_width);
        let overlaps = placements.iter().any(|(placed_start, placed_text)| {
            let placed_end = placed_start.saturating_add(display_width(placed_text));
            start < placed_end.saturating_add(2) && end.saturating_add(2) > *placed_start
        });
        if !overlaps {
            placements.push((start, text));
        }
    }

    if placements.is_empty() {
        return None;
    }
    placements.sort_by_key(|(start, _)| *start);
    let mut output = String::new();
    let mut cursor = 0usize;
    for (start, text) in placements {
        output.push_str(&" ".repeat(start.saturating_sub(cursor)));
        output.push_str(&text);
        cursor = start.saturating_add(display_width(&text));
    }
    Some(output)
}

fn max_pressure(model: &RenderModel) -> f64 {
    all_edges(model)
        .map(|edge| edge.pressure_ratio)
        .reduce(f64::max)
        .unwrap_or(0.0)
}

fn relayed_description(total_bytes: u64, edge_count: usize) -> String {
    if edge_count == 1 {
        format!("{} relayed", format_bytes(total_bytes))
    } else {
        format!(
            "{} relayed across {} edges",
            format_bytes(total_bytes),
            edge_count
        )
    }
}

pub(super) fn total_relayed_bytes(model: &RenderModel) -> u64 {
    // This aggregate describes relay work, not unique bytes.
    // Saturate rather than wrapping the total on long runs.
    all_edges(model)
        .map(|edge| edge.bytes)
        .fold(0u64, u64::saturating_add)
}

pub(super) struct ConnectorPlacement {
    pub(super) annotation_offset: usize,
    pub(super) rate_span: RateSpan,
    pub(super) connector_span: ConnectorSpan,
}

pub(super) fn push_edge_connector(
    output: &mut String,
    charset: Charset,
    bar_width: usize,
    edge: &RenderEdge,
    live: bool,
) -> ConnectorPlacement {
    let measured = edge.rate_bytes_per_second.is_some();
    let rate = edge
        .rate_bytes_per_second
        .map_or_else(|| "-".to_owned(), format_rate);
    let rate_width = display_width(&rate);
    debug_assert!(rate_width <= RATE_FIELD_WIDTH);
    // `arrow()` includes the final bar glyph before its tip.
    // Fold spare fixed-field width into that line and split around the value, preserving connector geometry without adding a second separator beside short rates.
    let total_bar_width = bar_width
        .saturating_add(1)
        .saturating_add(RATE_FIELD_WIDTH.saturating_sub(rate_width));
    let left_bar_width = total_bar_width.div_ceil(2);
    let right_bar_width = total_bar_width
        .saturating_sub(left_bar_width)
        .saturating_sub(1);
    // Keep the old connector position as annotation anchor.
    // On expanded connectors it lands near the centered rate and keeps pressure clear of neighboring CPU labels.
    let annotation_offset = display_width(output)
        .saturating_add(1)
        .saturating_add(bar_width)
        .saturating_add(1);

    output.push(' ');
    let left_start = output.len();
    output.push_str(&charset.bar().repeat(left_bar_width));
    let left_end = output.len();
    output.push(' ');
    let rate_start = output.len();
    output.push_str(&rate);
    let rate_end = output.len();
    output.push(' ');
    let right_start = output.len();
    output.push_str(&charset.bar().repeat(right_bar_width));
    output.push_str(charset.arrow());
    let right_end = output.len();

    let pressured = edge.pressure_ratio >= 0.05;
    let failed = edge.state == RenderEdgeState::Failed;
    let closed = live
        && matches!(
            edge.state,
            RenderEdgeState::ProducerEof
                | RenderEdgeState::ConsumerClosed
                | RenderEdgeState::Cancelled
        );

    ConnectorPlacement {
        annotation_offset,
        rate_span: RateSpan {
            range: rate_start..rate_end,
            measured,
            pressured,
            closed,
            failed,
        },
        connector_span: ConnectorSpan {
            left_bar: left_start..left_end,
            right_arrow: right_start..right_end,
            pressured,
            closed,
            failed,
        },
    }
}

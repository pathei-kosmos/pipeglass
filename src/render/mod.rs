//! Deterministic compact rendering.
//!
//! Terminal writes happen elsewhere.
//! Compute cell positions before applying ANSI styles.

mod color;
mod format;
mod hysteresis;
mod layout;

use std::time::Duration;

#[cfg(test)]
pub use color::colorize;
pub use format::Charset;
#[cfg(test)]
pub use format::{format_bytes, format_rate};
pub use hysteresis::{AnnotationController, AnnotationVisibility, FocusController};
use layout::{render_final_with_color, render_live_with_color};

/// One stage in the render model.
#[derive(Clone, Debug, PartialEq)]
pub struct RenderStage {
    pub name: String,
    pub exit: RenderExit,
    pub cpu_percent: Option<f64>,
    /// Monotonic lifetime observed so far or finalized at process exit.
    pub elapsed: Option<Duration>,
    pub process_state: Option<RenderProcessState>,
}

/// Coarse process state that never invents a reason for sleeping.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum RenderProcessState {
    Running,
    Sleeping,
    Uninterruptible,
    Stopped,
    Other,
}

/// Compact stage exit used by summaries.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RenderExit {
    Running,
    Success,
    Code(i32),
    Signal(i32),
    Other,
}

impl RenderExit {
    pub(crate) fn success(&self) -> bool {
        matches!(self, RenderExit::Success)
    }

    pub(crate) fn outcome_phrase(&self) -> String {
        match self {
            RenderExit::Running => "is still running".to_string(),
            RenderExit::Success => "exited successfully".to_string(),
            RenderExit::Code(code) => format!("exited with status {code}"),
            RenderExit::Signal(signal) => {
                format!("was terminated by {}", format::signal_name(*signal))
            }
            RenderExit::Other => "ended with an unknown status".to_string(),
        }
    }
}

/// One logical pipeline edge in the render model.
#[derive(Copy, Clone, Debug, PartialEq)]
pub struct RenderEdge {
    pub bytes: u64,
    /// Caller-selected rate: smoothed for live output or whole-edge for final output.
    ///
    /// `None` hides a statistically meaningless rate for a new or very short edge while preserving its exact byte count.
    pub rate_bytes_per_second: Option<f64>,
    pub peak_bytes_per_second: Option<f64>,
    pub pressure_ratio: f64,
    pub starvation_ratio: f64,
    pub occupancy_ratio: Option<f64>,
    /// Requested and actual logical capacities let human output disclose automatic kernel fallback without requiring JSON.
    pub buffer_capacity_bytes: usize,
    pub buffer_target_bytes: usize,
    pub automatic_capacity: bool,
    pub state: RenderEdgeState,
}

/// Relay lifecycle exposed to layout without descriptor ownership.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum RenderEdgeState {
    Open,
    ProducerEof,
    ConsumerClosed,
    Cancelled,
    Failed,
}

/// Render model independent of process and descriptor ownership.
#[derive(Clone, Debug, PartialEq)]
pub struct RenderModel {
    pub stages: Vec<RenderStage>,
    pub edges: Vec<RenderEdge>,
    pub external_input_edge: Option<RenderEdge>,
    pub external_output_edge: Option<RenderEdge>,
    pub elapsed: Duration,
    pub live: bool,
    pub pipefail: bool,
    /// Supervisor cancellation kept distinct from stage exit codes.
    pub termination_signal: Option<i32>,
    pub failure_detail: Option<String>,
    pub focus_edge: Option<usize>,
    /// Stateful Schmitt-trigger selection supplied by the live controller.
    pub annotation_visibility: Option<AnnotationVisibility>,
}

/// Layout options for deterministic tests and non-animated summaries.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct RenderOptions {
    pub width: usize,
    pub charset: Charset,
}

/// Render only the status line, without laying out a graph or emitting styles.
pub fn render_plain(model: &RenderModel, options: RenderOptions) -> String {
    layout::render_status_line(model, options, true)
}

/// Render a compact final pipeline summary.
#[cfg(test)]
pub fn render_final(model: &RenderModel, options: RenderOptions) -> String {
    render_final_with_color(model, options, false)
}

/// Render the final summary with optional semantic terminal color.
pub fn render_final_colored(
    model: &RenderModel,
    options: RenderOptions,
    color_enabled: bool,
) -> String {
    render_final_with_color(model, options, color_enabled)
}

/// Render a compact live snapshot without claiming final exits.
#[cfg(test)]
pub fn render_live(model: &RenderModel, options: RenderOptions) -> String {
    render_live_with_color(model, options, false)
}

/// Render a live snapshot with optional semantic terminal color.
pub fn render_live_colored(
    model: &RenderModel,
    options: RenderOptions,
    color_enabled: bool,
) -> String {
    render_live_with_color(model, options, color_enabled)
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::{
        color::RATE_COLOR,
        format::display_width,
        layout::{
            RATE_FIELD_WIDTH, push_edge_connector, render_live_status_line, render_pipeline_layout,
            total_relayed_bytes,
        },
        *,
    };

    fn model() -> RenderModel {
        RenderModel {
            stages: vec![
                RenderStage {
                    name: "cat".to_string(),
                    exit: RenderExit::Success,
                    cpu_percent: Some(12.0),
                    elapsed: Some(Duration::from_millis(1500)),
                    process_state: Some(RenderProcessState::Running),
                },
                RenderStage {
                    name: "jq".to_string(),
                    exit: RenderExit::Success,
                    cpu_percent: Some(96.0),
                    elapsed: Some(Duration::from_millis(1500)),
                    process_state: Some(RenderProcessState::Running),
                },
                RenderStage {
                    name: "gzip".to_string(),
                    exit: RenderExit::Success,
                    cpu_percent: Some(30.0),
                    elapsed: Some(Duration::from_millis(1500)),
                    process_state: Some(RenderProcessState::Running),
                },
            ],
            edges: vec![
                RenderEdge {
                    bytes: 840_000,
                    rate_bytes_per_second: Some(840_000.0),
                    peak_bytes_per_second: Some(910_000.0),
                    pressure_ratio: 0.0,
                    starvation_ratio: 0.0,
                    occupancy_ratio: Some(0.1),
                    buffer_capacity_bytes: 65_536,
                    buffer_target_bytes: 65_536,
                    automatic_capacity: true,
                    state: RenderEdgeState::ProducerEof,
                },
                RenderEdge {
                    bytes: 92_000,
                    rate_bytes_per_second: Some(92_000.0),
                    peak_bytes_per_second: Some(120_000.0),
                    pressure_ratio: 0.42,
                    starvation_ratio: 0.0,
                    occupancy_ratio: Some(0.8),
                    buffer_capacity_bytes: 65_536,
                    buffer_target_bytes: 65_536,
                    automatic_capacity: true,
                    state: RenderEdgeState::ProducerEof,
                },
            ],
            external_input_edge: None,
            external_output_edge: None,
            elapsed: Duration::from_millis(1500),
            live: false,
            pipefail: true,
            termination_signal: None,
            failure_detail: None,
            focus_edge: None,
            annotation_visibility: None,
        }
    }

    fn stage(name: &str) -> RenderStage {
        RenderStage {
            name: name.to_string(),
            exit: RenderExit::Success,
            cpu_percent: None,
            elapsed: Some(Duration::from_secs(2)),
            process_state: Some(RenderProcessState::Running),
        }
    }

    fn edge(rate: f64, pressure_ratio: Option<f64>) -> RenderEdge {
        RenderEdge {
            bytes: rate as u64,
            rate_bytes_per_second: Some(rate),
            peak_bytes_per_second: Some(rate),
            pressure_ratio: pressure_ratio.unwrap_or(0.0),
            starvation_ratio: 0.0,
            occupancy_ratio: None,
            buffer_capacity_bytes: 65_536,
            buffer_target_bytes: 65_536,
            automatic_capacity: true,
            state: RenderEdgeState::ProducerEof,
        }
    }

    fn eight_stage_model() -> RenderModel {
        RenderModel {
            stages: vec![
                stage("find"),
                stage("xargs"),
                stage("decode"),
                stage("transform"),
                stage("encode"),
                stage("sort"),
                stage("uniq"),
                stage("gzip"),
            ],
            edges: vec![
                edge(920_000.0, None),
                edge(810_000.0, None),
                edge(184_000_000.0, None),
                edge(42_000_000.0, Some(0.91)),
                edge(40_000_000.0, None),
                edge(39_000_000.0, None),
                edge(15_000_000.0, None),
            ],
            external_input_edge: None,
            external_output_edge: None,
            elapsed: Duration::from_secs(3),
            live: false,
            pipefail: true,
            termination_signal: None,
            failure_detail: None,
            focus_edge: None,
            annotation_visibility: None,
        }
    }

    fn two_stage_model() -> RenderModel {
        RenderModel {
            stages: vec![stage("generate"), stage("consume")],
            edges: vec![edge(3.0, None)],
            external_input_edge: None,
            external_output_edge: None,
            elapsed: Duration::from_secs(2),
            live: false,
            pipefail: true,
            termination_signal: None,
            failure_detail: None,
            focus_edge: None,
            annotation_visibility: None,
        }
    }

    fn four_stage_model() -> RenderModel {
        RenderModel {
            stages: vec![
                stage("very-long-generator-command"),
                stage("parse"),
                stage("transform"),
                stage("very-long-encoder-command"),
            ],
            edges: vec![
                edge(3.0, None),
                edge(92_000_000.0, None),
                edge(8_420_000_000.0, Some(0.84)),
            ],
            external_input_edge: None,
            external_output_edge: None,
            elapsed: Duration::from_secs(2),
            live: false,
            pipefail: true,
            termination_signal: None,
            failure_detail: None,
            focus_edge: None,
            annotation_visibility: None,
        }
    }

    fn assert_render_fits(rendered: &str, width: usize) {
        // Layout asserts display cells rather than bytes, covering Unicode bars, arrows, and ellipses under one invariant.
        for line in rendered.lines() {
            assert!(
                display_width(line) <= width,
                "{line:?} exceeds {width} columns"
            );
        }
    }

    #[test]
    fn renders_unicode_pipeline_and_status() {
        let rendered = render_final(
            &model(),
            RenderOptions {
                width: 100,
                charset: Charset::Unicode,
            },
        );

        assert!(rendered.contains("cat ━"));
        assert!(rendered.contains("━▶ jq"));
        assert!(rendered.contains("pressure 42%"));
        assert!(rendered.contains("✓"));
    }

    #[test]
    fn final_status_discloses_an_automatic_buffer_fallback() {
        // Report an automatic capacity adjustment even without JSON.
        let mut model = model();
        model.edges[0].buffer_capacity_bytes = 8192;
        model.edges[0].buffer_target_bytes = 65_536;
        let rendered = render_final(
            &model,
            RenderOptions {
                width: 240,
                charset: Charset::Unicode,
            },
        );

        assert!(rendered.contains("auto buffer 8.19 kB (target 65.5 kB)"));
    }

    #[test]
    fn renders_ascii_without_unicode_glyphs() {
        let rendered = render_final(
            &model(),
            RenderOptions {
                width: 100,
                charset: Charset::Ascii,
            },
        );

        assert!(rendered.is_ascii());
        assert!(rendered.contains("cat -"));
        assert!(rendered.contains("-> jq"));
        assert!(rendered.contains("ok "));
        assert!(!rendered.contains('━'));
    }

    #[test]
    fn truncates_long_names_to_requested_width() {
        let mut model = model();
        model.stages[0].name = "very-long-command-name".to_string();
        let rendered = render_final(
            &model,
            RenderOptions {
                width: 48,
                charset: Charset::Unicode,
            },
        );
        let first_line = rendered.lines().next().unwrap_or_default();

        assert!(display_width(first_line) <= 48);
        assert!(first_line.contains('…'));
    }

    #[test]
    fn renders_required_widths_without_overflow() {
        // Product-specified widths exercise full and focused layouts.
        // Goldens keep that visual contract deliberate.
        let cases = [
            (48, include_str!("../../tests/golden/render-48.txt")),
            (64, include_str!("../../tests/golden/render-64.txt")),
            (80, include_str!("../../tests/golden/render-80.txt")),
            (100, include_str!("../../tests/golden/render-100.txt")),
            (140, include_str!("../../tests/golden/render-140.txt")),
        ];
        for (width, expected) in cases {
            let rendered = render_final(
                &eight_stage_model(),
                RenderOptions {
                    width,
                    charset: Charset::Unicode,
                },
            );
            assert_render_fits(&rendered, width);
            assert_eq!(rendered, expected.trim_end());
        }
    }

    #[test]
    fn live_layouts_match_required_width_goldens() {
        // Live goldens cover two-line geometry separately from final summaries, especially focused-viewport annotation anchors.
        let cases = [
            (48, include_str!("../../tests/golden/render-live-48.txt")),
            (64, include_str!("../../tests/golden/render-live-64.txt")),
            (80, include_str!("../../tests/golden/render-live-80.txt")),
            (100, include_str!("../../tests/golden/render-live-100.txt")),
            (140, include_str!("../../tests/golden/render-live-140.txt")),
        ];
        for (width, expected) in cases {
            let rendered = render_live(
                &eight_stage_model(),
                RenderOptions {
                    width,
                    charset: Charset::Unicode,
                },
            );
            assert_render_fits(&rendered, width);
            assert_eq!(rendered, expected.trim_end());
        }
    }

    #[test]
    fn two_and_four_stage_layouts_fit_required_widths() {
        // Small and huge rates with long names exercise the same deterministic width contract as long-pipeline goldens.
        for model in [two_stage_model(), four_stage_model()] {
            for width in [12, 48, 64, 80, 100, 140] {
                let rendered = render_final(
                    &model,
                    RenderOptions {
                        width,
                        charset: Charset::Unicode,
                    },
                );
                assert_render_fits(&rendered, width);
            }
        }
    }

    #[test]
    fn narrow_long_pipeline_focuses_observed_pressure() {
        let rendered = render_final(
            &eight_stage_model(),
            RenderOptions {
                width: 48,
                charset: Charset::Unicode,
            },
        );
        let first_line = rendered.lines().next().unwrap_or_default();

        // Pressure is direct relay evidence, so narrow layout keeps that edge and elides unrelated outer stages.
        assert!(first_line.contains("transform"));
        assert!(first_line.contains("encode"));
        assert!(first_line.starts_with('…'));
        assert!(first_line.ends_with('…'));
        assert_render_fits(&rendered, 48);
    }

    #[test]
    fn ascii_focused_layout_uses_ascii_connectors() {
        let rendered = render_final(
            &eight_stage_model(),
            RenderOptions {
                width: 48,
                charset: Charset::Ascii,
            },
        );
        let first_line = rendered.lines().next().unwrap_or_default();

        // TERM=dumb retains compact focus while replacing Unicode box drawing for readable plain-terminal logs.
        assert!(rendered.is_ascii());
        assert!(first_line.contains("->"));
        assert!(first_line.starts_with("..."));
        assert!(first_line.ends_with("..."));
        assert!(!first_line.contains('━'));
        assert_render_fits(&rendered, 48);
    }

    #[test]
    fn long_executable_names_still_fit_medium_width() {
        let mut model = eight_stage_model();
        model.stages[3].name = "very-long-transform-command".to_string();
        model.stages[4].name = "very-long-encode-command".to_string();
        let rendered = render_final(
            &model,
            RenderOptions {
                width: 64,
                charset: Charset::Unicode,
            },
        );
        let first_line = rendered.lines().next().unwrap_or_default();

        // Long names truncate on character boundaries while the pressure window remains visible, without blind byte slicing.
        assert!(first_line.contains('…'));
        assert!(first_line.contains("very-long"));
        assert_render_fits(&rendered, 64);
    }

    #[test]
    fn renders_failure_status_and_postmortem_graph() {
        let mut model = model();
        model.stages[1].exit = RenderExit::Code(4);
        let rendered = render_final(
            &model,
            RenderOptions {
                width: 100,
                charset: Charset::Unicode,
            },
        );

        assert!(rendered.contains("✗ jq exited with status 4"));
        assert!(rendered.contains("cat ━"));
    }

    #[test]
    fn no_pipefail_upstream_failure_renders_success_summary() {
        let mut model = two_stage_model();
        model.pipefail = false;
        model.stages[0].exit = RenderExit::Code(7);
        model.stages[1].exit = RenderExit::Success;
        let rendered = render_final(
            &model,
            RenderOptions {
                width: 140,
                charset: Charset::Unicode,
            },
        );

        assert!(rendered.contains("✓"));
        assert!(rendered.contains("upstream generate exited with status 7"));
        assert!(!rendered.contains('✗'));
    }

    #[test]
    fn failure_detail_does_not_overflow_a_one_column_terminal() {
        // One column cannot hold the two-space diagnostic indent, so omit the optional line rather than break the hard width contract.
        let mut model = model();
        model.stages[1].exit = RenderExit::Code(4);
        model.failure_detail = Some("parse error".to_string());
        let rendered = render_final(
            &model,
            RenderOptions {
                width: 1,
                charset: Charset::Unicode,
            },
        );

        assert_render_fits(&rendered, 1);
        assert_eq!(rendered.lines().count(), 1);
    }

    #[test]
    fn live_status_does_not_claim_success() {
        let rendered = render_live(
            &model(),
            RenderOptions {
                width: 100,
                charset: Charset::Unicode,
            },
        );

        assert!(!rendered.contains("exited successfully"));
        assert_eq!(rendered.lines().count(), 2);
    }

    #[test]
    fn live_status_places_multiple_non_overlapping_annotations() {
        // Context space is scarce, but independent pressure and CPU evidence can coexist when their structured anchors leave enough room.
        let rendered = render_live(
            &model(),
            RenderOptions {
                width: 140,
                charset: Charset::Unicode,
            },
        );
        let status = rendered.lines().nth(1).unwrap_or_default();

        assert!(status.contains("pressure 42%"));
        assert!(status.contains("CPU 96%"));
        assert_render_fits(&rendered, 140);
    }

    #[test]
    fn live_status_emits_multiple_edges_with_visibility_controller() {
        let mut model = four_stage_model();
        model.live = true;
        model.stages[0].name = "cat".to_string();
        model.stages[3].name = "gzip".to_string();
        model.edges[0].pressure_ratio = 0.55;
        model.edges[2].pressure_ratio = 0.42;
        model.stages[0].cpu_percent = Some(85.0);
        model.stages[2].cpu_percent = Some(96.0);
        let mut controller = AnnotationController::new();
        model.annotation_visibility = Some(controller.update(&model));

        let rendered = render_live(
            &model,
            RenderOptions {
                width: 140,
                charset: Charset::Unicode,
            },
        );
        let status = rendered.lines().nth(1).unwrap_or_default();
        assert!(status.contains("pressure 55%"));
        assert!(status.contains("pressure 42%"));
        assert!(status.contains("CPU 85%"));
        assert!(status.contains("CPU 96%"));
        assert_render_fits(&rendered, 140);
    }

    #[test]
    fn external_boundary_edges_render_stdin_and_stdout_nodes() {
        let mut model = two_stage_model();
        model.stages.truncate(1);
        model.edges.clear();
        model.external_input_edge = Some(edge(12_300.0, None));
        model.external_output_edge = Some(edge(45_600.0, Some(0.4)));

        let rendered = render_final(
            &model,
            RenderOptions {
                width: 120,
                charset: Charset::Unicode,
            },
        );
        assert!(rendered.contains("stdin ━"));
        assert!(rendered.contains("━▶ generate ━"));
        assert!(rendered.contains("━▶ stdout"));
        assert!(rendered.contains("pressure 40%"));
    }

    #[test]
    fn evidence_free_live_status_still_fits_a_tiny_terminal() {
        // Before the first metric sample there may be no annotation candidate.
        // The compact byte/time fallback keeps the same width contract on genuinely narrow terminals.
        let mut model = two_stage_model();
        for stage in &mut model.stages {
            stage.exit = RenderExit::Running;
        }
        model.edges[0].state = RenderEdgeState::Open;
        model.edges[0].peak_bytes_per_second = None;
        let rendered = render_live(
            &model,
            RenderOptions {
                width: 12,
                charset: Charset::Unicode,
            },
        );

        assert_render_fits(&rendered, 12);
    }

    #[test]
    fn keeps_rate_field_width_stable() {
        let short = format_rate(92_000.0);
        let long = format_rate(1_420_000_000.0);
        assert_eq!(
            short.len() + RATE_FIELD_WIDTH.saturating_sub(short.len()),
            long.len() + RATE_FIELD_WIDTH.saturating_sub(long.len())
        );
    }

    #[test]
    fn formats_sub_byte_rates_without_rounding_them_to_zero() {
        // Sparse streams can average below one byte per second.
        // Two decimals distinguish them from an idle observation.
        assert_eq!(format_rate(0.25), "0.25 B/s");
        assert_eq!(format_rate(9.99), "9.99 B/s");
        assert_eq!(format_rate(f64::INFINITY), "0.00 B/s");
    }

    #[test]
    fn rounded_rates_promote_units_and_keep_three_significant_digits() {
        // Unit boundaries cannot widen the fixed field to `1000`, which would break both precision and geometry contracts.
        assert_eq!(format_rate(999.9), "1.00 kB/s");
        assert_eq!(format_rate(99.99), "100 B/s");
        assert_eq!(format_bytes(999_999), "1.00 MB");
    }

    #[test]
    fn formats_counter_extremes_without_an_unbounded_gigabyte_field() {
        // Saturating counters may reach u64::MAX in a long run.
        // EB units keep that defensive endpoint compact and deterministic.
        assert_eq!(format_bytes(u64::MAX), "18.4 EB");
        let mut extreme = model();
        extreme.edges[0].bytes = u64::MAX;
        extreme.edges[1].bytes = 1;
        assert_eq!(total_relayed_bytes(&extreme), u64::MAX);
    }

    #[test]
    fn centers_rate_with_single_space_separators() {
        // Field reserve becomes bar length, never extra space beside the rate.
        // The common nine-column form stays exactly symmetric.
        let mut connector = String::new();
        push_edge_connector(
            &mut connector,
            Charset::Unicode,
            1,
            &edge(42_000_000.0, None),
            false,
        );
        assert_eq!(connector, " ━ 42.0 MB/s ━▶");
    }

    #[test]
    fn unknown_and_measured_rates_keep_identical_connector_geometry() {
        // A dash marks a missing short-run observation, with fixed field width keeping stage positions stable once data arrives.
        let mut unknown = String::new();
        let mut measured = String::new();
        let mut unmeasured_edge = edge(12_300.0, None);
        unmeasured_edge.rate_bytes_per_second = None;
        push_edge_connector(&mut unknown, Charset::Unicode, 3, &unmeasured_edge, false);
        push_edge_connector(
            &mut measured,
            Charset::Unicode,
            3,
            &edge(12_300.0, None),
            false,
        );

        assert_eq!(display_width(&unknown), display_width(&measured));
        assert!(unknown.contains(" - "));
        assert!(measured.contains("12.3 kB/s"));
    }

    #[test]
    fn structured_anchors_disambiguate_repeated_stage_names() {
        // Repeated names must keep distinct annotation anchors.
        let mut model = model();
        for stage in &mut model.stages {
            stage.name = "cat".to_string();
            stage.cpu_percent = None;
            stage.exit = RenderExit::Running;
        }
        for edge in &mut model.edges {
            edge.pressure_ratio = 0.0;
            edge.starvation_ratio = 0.0;
            edge.occupancy_ratio = None;
            edge.state = RenderEdgeState::Open;
        }
        model.stages[2].cpu_percent = Some(99.0);
        model.live = true;
        let layout = render_pipeline_layout(
            &model,
            RenderOptions {
                width: 140,
                charset: Charset::Unicode,
            },
        );
        let status = render_live_status_line(&model, &layout, Charset::Unicode, 140);

        assert_eq!(
            status.find("CPU"),
            Some(layout.stage_offsets[2].unwrap_or_default())
        );
        assert!(status.contains("CPU 99%"));
    }

    #[test]
    fn focus_changes_only_after_hysteresis_delay() {
        // Small metric crossings cannot make a long-pipeline viewport jump between consecutive frames.
        let started = Instant::now();
        let mut model = eight_stage_model();
        let mut focus = FocusController::new();
        assert_eq!(focus.update(&model, started), Some(3));

        model.edges[3].pressure_ratio = 0.0;
        model.edges[6].pressure_ratio = 0.95;
        assert_eq!(
            focus.update(&model, started + Duration::from_millis(500)),
            Some(3)
        );
        assert_eq!(
            focus.update(&model, started + Duration::from_millis(1_300)),
            Some(6)
        );
    }

    #[test]
    fn annotation_thresholds_use_per_edge_hysteresis() {
        // Pressure appears at 5%, survives small fluctuations, and disappears only below the 3% release threshold independently per edge.
        let mut model = model();
        model.edges[0].pressure_ratio = 0.06;
        model.edges[1].pressure_ratio = 0.0;
        let mut controller = AnnotationController::new();
        assert_eq!(controller.update(&model).pressure_edges, vec![true, false]);

        model.edges[0].pressure_ratio = 0.04;
        model.edges[1].pressure_ratio = 0.12;
        assert_eq!(controller.update(&model).pressure_edges, vec![true, true]);

        model.edges[0].pressure_ratio = 0.02;
        model.edges[1].pressure_ratio = 0.04;
        assert_eq!(controller.update(&model).pressure_edges, vec![false, true]);
    }

    #[test]
    fn failure_focus_bypasses_normal_viewport_delay() {
        // Stage failure bypasses layout hysteresis because hiding it for 750 ms would conceal the most important state.
        let started = Instant::now();
        let mut model = eight_stage_model();
        let mut focus = FocusController::new();
        assert_eq!(focus.update(&model, started), Some(3));

        model.stages[7].exit = RenderExit::Code(9);
        assert_eq!(
            focus.update(&model, started + Duration::from_millis(1)),
            Some(6)
        );
    }

    #[test]
    fn cancellation_has_a_distinct_failure_summary() {
        // A stage handler may exit zero after a signal.
        // Final rendering still preserves the supervisor-level cancellation cause.
        let mut model = model();
        model.termination_signal = Some(libc::SIGINT);
        let rendered = render_final(
            &model,
            RenderOptions {
                width: 100,
                charset: Charset::Unicode,
            },
        );

        assert!(rendered.starts_with("✗ interrupted by SIGINT"));
        assert!(!rendered.contains("exited successfully"));
    }

    #[test]
    fn semantic_color_is_added_only_when_enabled() {
        let rendered = render_final(
            &model(),
            RenderOptions {
                width: 140,
                charset: Charset::Unicode,
            },
        );

        assert!(!colorize(&rendered, &model(), false).contains('\u{1b}'));
        assert!(colorize(&rendered, &model(), true).contains('\u{1b}'));
    }

    #[test]
    fn colored_renderer_distinguishes_rates_without_styling_commands() {
        // The command intentionally matches its edge metric.
        // Layout metadata must select the rate without text-based replacement.
        let mut model = two_stage_model();
        model.stages[0].name = "3.00 B/s".to_string();
        let options = RenderOptions {
            width: 100,
            charset: Charset::Unicode,
        };
        let colored = render_final_colored(&model, options, true);
        let graph = colored.lines().next().unwrap_or_default();

        assert!(graph.starts_with("3.00 B/s "));
        assert!(graph.contains("\x1b[36m3.00 B/s\x1b[0m"));
        assert_eq!(graph.matches(RATE_COLOR).count(), 1);
        assert_eq!(
            render_final_colored(&model, options, false),
            render_final(&model, options)
        );
    }

    #[test]
    fn semantic_color_never_styles_executable_names_by_text_match() {
        // An executable named like a metric must keep its normal color.
        let mut model = two_stage_model();
        model.stages[0].name = "CPU".to_string();
        let rendered = render_final(
            &model,
            RenderOptions {
                width: 100,
                charset: Charset::Unicode,
            },
        );
        let colored = colorize(&rendered, &model, true);
        let graph = colored.lines().next().unwrap_or_default();
        let summary = colored.lines().nth(1).unwrap_or_default();

        assert!(graph.contains("CPU"));
        assert!(!graph.contains('\u{1b}'));
        assert!(summary.contains("\x1b[32m✓\x1b[0m"));
    }

    #[test]
    fn failure_summary_does_not_style_a_metric_named_executable() {
        // Failure summaries place an executable on the semantic line, unlike the normal graph, so metric styling stays disabled there.
        let mut model = two_stage_model();
        model.stages[0].name = "CPU".to_string();
        model.stages[0].exit = RenderExit::Code(2);
        let rendered = render_final(
            &model,
            RenderOptions {
                width: 100,
                charset: Charset::Unicode,
            },
        );
        let colored = colorize(&rendered, &model, true);

        assert!(colored.contains("\x1b[31m✗\x1b[0m CPU exited"));
        assert!(!colored.contains("\x1b[1mCPU\x1b[0m"));
    }

    #[test]
    fn graph_lines_never_style_a_stage_named_fail_or_ok() {
        let mut live_model = two_stage_model();
        live_model.live = true;
        live_model.stages[0].name = "fail".to_string();
        live_model.stages[0].exit = RenderExit::Running;
        live_model.stages[1].name = "ok".to_string();
        live_model.stages[1].exit = RenderExit::Running;
        let live_ascii = render_live_colored(
            &live_model,
            RenderOptions {
                width: 100,
                charset: Charset::Ascii,
            },
            true,
        );
        let live_graph = live_ascii.lines().next().unwrap_or_default();
        assert!(!live_graph.contains("\x1b[31mfail\x1b[0m"));
        assert!(!live_graph.contains("\x1b[32mok\x1b[0m"));

        let mut failed_model = two_stage_model();
        failed_model.stages[0].name = "fail".to_string();
        failed_model.stages[1].exit = RenderExit::Code(3);
        let final_ascii = render_final_colored(
            &failed_model,
            RenderOptions {
                width: 100,
                charset: Charset::Ascii,
            },
            true,
        );
        let summary_line = final_ascii.lines().next().unwrap_or_default();
        let graph_line = final_ascii.lines().last().unwrap_or_default();
        assert!(summary_line.starts_with("\x1b[31mfail\x1b[0m "));
        assert!(graph_line.starts_with("fail "));
        assert!(!graph_line.contains("\x1b[31mfail\x1b[0m"));
    }
}

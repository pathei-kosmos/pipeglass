//! Per-item annotation Schmitt hysteresis and stable focus selection.

use std::time::{Duration, Instant};

use super::{RenderExit, RenderModel, RenderProcessState, layout::preferred_focus_edge};

/// Metric targets above their appearance threshold and retained until they cross the lower disappearance threshold.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct AnnotationVisibility {
    pub pressure_edges: Vec<bool>,
    pub cpu_stages: Vec<bool>,
    pub starvation_edges: Vec<bool>,
    pub occupancy_edges: Vec<bool>,
}

/// Prevent contextual labels from flickering around thresholds.
pub struct AnnotationController {
    visible: AnnotationVisibility,
}

impl AnnotationController {
    /// Start with no visible contextual annotation.
    pub fn new() -> Self {
        Self {
            visible: AnnotationVisibility::default(),
        }
    }

    /// Apply independent per-edge and per-stage Schmitt hysteresis to the latest model.
    pub fn update(&mut self, model: &RenderModel) -> AnnotationVisibility {
        self.visible.pressure_edges.resize(model.edges.len(), false);
        self.visible
            .starvation_edges
            .resize(model.edges.len(), false);
        self.visible
            .occupancy_edges
            .resize(model.edges.len(), false);
        self.visible.cpu_stages.resize(model.stages.len(), false);

        for (index, edge) in model.edges.iter().enumerate() {
            self.visible.pressure_edges[index] = schmitt(
                self.visible.pressure_edges[index],
                Some(edge.pressure_ratio),
                0.05,
                0.03,
            );
            self.visible.starvation_edges[index] = schmitt(
                self.visible.starvation_edges[index],
                Some(edge.starvation_ratio),
                0.20,
                0.15,
            );
            self.visible.occupancy_edges[index] = schmitt(
                self.visible.occupancy_edges[index],
                edge.occupancy_ratio,
                0.80,
                0.70,
            );
        }

        for (index, stage) in model.stages.iter().enumerate() {
            self.visible.cpu_stages[index] = schmitt(
                self.visible.cpu_stages[index],
                stage.cpu_percent,
                80.0,
                70.0,
            );
        }

        self.visible.clone()
    }
}

impl Default for AnnotationController {
    fn default() -> Self {
        Self::new()
    }
}

fn schmitt(currently_visible: bool, value: Option<f64>, enter: f64, leave: f64) -> bool {
    match value {
        Some(metric) if currently_visible => metric >= leave,
        Some(metric) => metric >= enter,
        None => false,
    }
}

/// Stable viewport selector for long pipelines.
pub struct FocusController {
    current: Option<usize>,
    candidate: Option<(usize, Instant)>,
}

impl FocusController {
    pub fn new() -> Self {
        Self {
            current: None,
            candidate: None,
        }
    }

    /// Change focus only after a new target stays preferable for 750 ms.
    pub fn update(&mut self, model: &RenderModel, now: Instant) -> Option<usize> {
        let desired = preferred_focus_edge(model).unwrap_or(0);
        let urgent = model.termination_signal.is_some()
            || model.stages.iter().any(|stage| {
                !matches!(stage.exit, RenderExit::Running | RenderExit::Success)
                    || matches!(
                        stage.process_state,
                        Some(RenderProcessState::Stopped | RenderProcessState::Uninterruptible)
                    )
            });
        if urgent {
            self.current = Some(desired);
            self.candidate = None;
            return self.current;
        }
        if self.current.is_none() {
            self.current = Some(desired);
            return self.current;
        }
        if self.current == Some(desired) {
            self.candidate = None;
            return self.current;
        }

        match self.candidate {
            Some((candidate, since)) if candidate == desired => {
                if now.saturating_duration_since(since) >= Duration::from_millis(750) {
                    self.current = Some(desired);
                    self.candidate = None;
                }
            }
            _ => self.candidate = Some((desired, now)),
        }
        self.current
    }
}

impl Default for FocusController {
    fn default() -> Self {
        Self::new()
    }
}

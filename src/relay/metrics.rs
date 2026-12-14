//! Time-based edge metrics, exponential rate smoothing, and rolling state windows.

use std::time::{Duration, Instant};

pub(super) const METRIC_WINDOW: Duration = Duration::from_secs(1);
pub(super) const RATE_HALF_LIFE: Duration = Duration::from_millis(600);
// Ten-hertz sampling needs eleven entries for a full second.
// Sixteen keeps the ring power-of-two sized without retaining history the renderer never reads.
const LIVE_WINDOW_SAMPLES: usize = 16;

/// Time-based metrics for one edge.
pub(in crate::relay) struct EdgeMetrics {
    pub(super) started_at: Instant,
    pub(super) last_rate_at: Instant,
    pub(super) last_rate_bytes: u64,
    pub(super) live_bytes_per_second: f64,
    pub(super) rate_initialized: bool,
    pub(super) peak_window_started_at: Instant,
    pub(super) peak_window_bytes: u64,
    pub(super) peak_window_bytes_per_second: Option<f64>,
    pub(super) pressure: TimedState,
    pub(super) starvation: TimedState,
    pub(super) live_window: Option<RollingStateWindow>,
    pub(super) finalized_at: Option<Instant>,
}

impl EdgeMetrics {
    pub(super) fn new(now: Instant, detailed: bool) -> Self {
        Self {
            started_at: now,
            last_rate_at: now,
            last_rate_bytes: 0,
            live_bytes_per_second: 0.0,
            rate_initialized: false,
            peak_window_started_at: now,
            peak_window_bytes: 0,
            peak_window_bytes_per_second: None,
            pressure: TimedState::default(),
            starvation: TimedState::default(),
            live_window: detailed.then(|| RollingStateWindow::new(now)),
            finalized_at: None,
        }
    }

    pub(super) fn sample(&mut self, bytes_total: u64, now: Instant) {
        let elapsed = now.saturating_duration_since(self.last_rate_at);
        if elapsed.is_zero() {
            return;
        }

        if self.live_window.is_some() {
            let delta = bytes_total.saturating_sub(self.last_rate_bytes);
            let instant_rate = delta as f64 / elapsed.as_secs_f64();
            if !self.rate_initialized && delta > 0 {
                // Seed from the first real observation.
                // An artificial zero would bias short steady pipelines downward.
                self.live_bytes_per_second = instant_rate;
                self.rate_initialized = true;
            } else if self.rate_initialized {
                let alpha = 1.0
                    - (-std::f64::consts::LN_2 * elapsed.as_secs_f64()
                        / RATE_HALF_LIFE.as_secs_f64())
                    .exp();
                self.live_bytes_per_second += alpha * (instant_rate - self.live_bytes_per_second);
            }
            self.last_rate_at = now;
            self.last_rate_bytes = bytes_total;
        }

        let peak_elapsed = now.saturating_duration_since(self.peak_window_started_at);
        if peak_elapsed >= METRIC_WINDOW {
            let peak_delta = bytes_total.saturating_sub(self.peak_window_bytes);
            let rate = peak_delta as f64 / peak_elapsed.as_secs_f64();
            self.peak_window_bytes_per_second = Some(
                self.peak_window_bytes_per_second
                    .map_or(rate, |previous| previous.max(rate)),
            );
            self.peak_window_started_at = now;
            self.peak_window_bytes = bytes_total;
        }

        let pressure_total = self.pressure.total_at(now);
        let starvation_total = self.starvation.total_at(now);
        if let Some(window) = self.live_window.as_mut() {
            // Cumulative deltas place transitions in their actual interval.
            // Sampling a boolean now would project its state over the whole tick.
            window.push(now, pressure_total, starvation_total);
        }
    }

    pub(super) fn start_pressure(&mut self, now: Instant) {
        self.starvation.stop(now);
        self.pressure.start(now);
    }

    pub(super) fn stop_pressure(&mut self, now: Instant) {
        self.pressure.stop(now);
    }

    pub(super) fn start_starvation(&mut self, now: Instant) {
        self.pressure.stop(now);
        self.starvation.start(now);
    }

    pub(super) fn stop_starvation(&mut self, now: Instant) {
        self.starvation.stop(now);
    }

    pub(super) fn finalize(&mut self, bytes_total: u64, now: Instant) {
        if self.finalized_at.is_some() {
            return;
        }

        self.sample(bytes_total, now);
        self.stop_pressure(now);
        self.stop_starvation(now);
        self.finalized_at = Some(now);
    }

    pub(super) fn active_duration_at(&self, now: Instant) -> Duration {
        let ended_at = self.finalized_at.unwrap_or(now);
        ended_at.saturating_duration_since(self.started_at)
    }

    pub(super) fn pressure_duration_at(&self, now: Instant) -> Duration {
        let ended_at = self.finalized_at.unwrap_or(now);
        self.pressure.total_at(ended_at)
    }

    pub(super) fn starvation_duration_at(&self, now: Instant) -> Duration {
        let ended_at = self.finalized_at.unwrap_or(now);
        self.starvation.total_at(ended_at)
    }

    pub(super) fn ratio_at(&self, state: &TimedState, now: Instant) -> f64 {
        let ended_at = self.finalized_at.unwrap_or(now);
        let active = self.active_duration_at(now);
        if active.is_zero() {
            0.0
        } else {
            (state.total_at(ended_at).as_secs_f64() / active.as_secs_f64()).clamp(0.0, 1.0)
        }
    }
}

/// Exact cumulative duration of a boolean observation state.
#[derive(Default)]
pub(in crate::relay) struct TimedState {
    started_at: Option<Instant>,
    total: Duration,
}

impl TimedState {
    pub(super) fn active(&self) -> bool {
        self.started_at.is_some()
    }

    pub(super) fn start(&mut self, now: Instant) {
        self.started_at.get_or_insert(now);
    }

    pub(super) fn stop(&mut self, now: Instant) {
        if let Some(started_at) = self.started_at.take() {
            self.total = self
                .total
                .saturating_add(now.saturating_duration_since(started_at));
        }
    }

    pub(super) fn total_at(&self, now: Instant) -> Duration {
        self.started_at.map_or(self.total, |started_at| {
            self.total
                .saturating_add(now.saturating_duration_since(started_at))
        })
    }
}

/// Fixed-size, allocation-free approximation of the last second of states.
pub(in crate::relay) struct RollingStateWindow {
    samples: [StateSample; LIVE_WINDOW_SAMPLES],
    next: usize,
    len: usize,
    last_sample_at: Instant,
    last_pressure_total: Duration,
    last_starvation_total: Duration,
}

#[derive(Copy, Clone)]
struct StateSample {
    duration: Duration,
    pressure: Duration,
    starvation: Duration,
}

impl RollingStateWindow {
    fn new(now: Instant) -> Self {
        Self {
            samples: [StateSample {
                duration: Duration::ZERO,
                pressure: Duration::ZERO,
                starvation: Duration::ZERO,
            }; LIVE_WINDOW_SAMPLES],
            next: 0,
            len: 0,
            last_sample_at: now,
            last_pressure_total: Duration::ZERO,
            last_starvation_total: Duration::ZERO,
        }
    }

    fn push(&mut self, now: Instant, pressure_total: Duration, starvation_total: Duration) {
        let duration = now.saturating_duration_since(self.last_sample_at);
        self.last_sample_at = now;
        let pressure = pressure_total.saturating_sub(self.last_pressure_total);
        let starvation = starvation_total.saturating_sub(self.last_starvation_total);
        self.last_pressure_total = pressure_total;
        self.last_starvation_total = starvation_total;
        if duration.is_zero() {
            return;
        }

        self.samples[self.next] = StateSample {
            duration,
            // Clamp defensively so clock or state invariant failures cannot expose ratios above one.
            pressure: pressure.min(duration),
            starvation: starvation.min(duration),
        };
        self.next = (self.next + 1) % LIVE_WINDOW_SAMPLES;
        self.len = (self.len + 1).min(LIVE_WINDOW_SAMPLES);
    }

    pub(super) fn ratios(&self) -> (f64, f64) {
        let mut remaining = METRIC_WINDOW;
        let mut observed = Duration::ZERO;
        let mut pressure = Duration::ZERO;
        let mut starvation = Duration::ZERO;

        for offset in 0..self.len {
            if remaining.is_zero() {
                break;
            }
            let index = (self.next + LIVE_WINDOW_SAMPLES - 1 - offset) % LIVE_WINDOW_SAMPLES;
            let sample = self.samples[index];
            let included = sample.duration.min(remaining);
            observed = observed.saturating_add(included);
            pressure = pressure.saturating_add(proportional_duration(
                sample.pressure,
                included,
                sample.duration,
            ));
            starvation = starvation.saturating_add(proportional_duration(
                sample.starvation,
                included,
                sample.duration,
            ));
            remaining = remaining.saturating_sub(included);
        }

        if observed.is_zero() {
            (0.0, 0.0)
        } else {
            (
                pressure.as_secs_f64() / observed.as_secs_f64(),
                starvation.as_secs_f64() / observed.as_secs_f64(),
            )
        }
    }
}

fn proportional_duration(value: Duration, included: Duration, whole: Duration) -> Duration {
    if included == whole || whole.is_zero() {
        return value.min(included);
    }

    // Only the oldest sample can be partial.
    // Proportional trimming is the closest bounded estimate once an internal transition timestamp has been discarded.
    Duration::from_secs_f64(value.as_secs_f64() * (included.as_secs_f64() / whole.as_secs_f64()))
        .min(included)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peak_requires_a_complete_metric_window() {
        // A short microburst is not extrapolated into a misleading per-second peak.
        let started = Instant::now();
        let mut metrics = EdgeMetrics::new(started, true);
        metrics.sample(500, started + Duration::from_millis(500));
        assert!(metrics.peak_window_bytes_per_second.is_none());

        metrics.sample(1_000, started + Duration::from_secs(1));
        assert_eq!(metrics.peak_window_bytes_per_second, Some(1_000.0));
    }

    #[test]
    fn first_live_rate_is_not_biased_from_zero() {
        // A short steady run displays its first measured rate directly, without EMA bias from an artificial zero baseline.
        let started = Instant::now();
        let mut metrics = EdgeMetrics::new(started, true);
        metrics.sample(10_000, started + Duration::from_millis(100));

        assert!((metrics.live_bytes_per_second - 100_000.0).abs() < 0.001);
    }

    #[test]
    fn zero_byte_samples_do_not_invent_an_observed_live_rate() {
        // Before a successful splice delta, zero means "not observed yet" rather than an authoritative graphable 0 B/s.
        let started = Instant::now();
        let mut metrics = EdgeMetrics::new(started, true);
        metrics.sample(0, started + Duration::from_millis(100));

        assert!(!metrics.rate_initialized);
    }

    #[test]
    fn summary_metrics_skip_live_ema_and_recent_state_storage() {
        // Final-only output consumes completed peak windows and whole-run states, never a live EMA or rolling annotation window.
        let started = Instant::now();
        let mut metrics = EdgeMetrics::new(started, false);
        metrics.sample(1_000, started + Duration::from_secs(1));

        assert!(metrics.live_window.is_none());
        assert!(!metrics.rate_initialized);
        assert_eq!(metrics.peak_window_bytes_per_second, Some(1_000.0));
    }

    #[test]
    fn timed_pressure_and_starvation_use_monotonic_intervals() {
        // An injected `Instant` makes state accounting deterministic without real sleeps or scheduler-sensitive thresholds.
        let started = Instant::now();
        let mut metrics = EdgeMetrics::new(started, true);
        metrics.start_pressure(started + Duration::from_millis(100));
        metrics.stop_pressure(started + Duration::from_millis(400));
        metrics.start_starvation(started + Duration::from_millis(500));
        metrics.finalize(0, started + Duration::from_secs(1));

        let ended = started + Duration::from_secs(1);
        assert!((metrics.ratio_at(&metrics.pressure, ended) - 0.3).abs() < 0.001);
        assert!((metrics.ratio_at(&metrics.starvation, ended) - 0.5).abs() < 0.001);
        assert_eq!(
            metrics.pressure_duration_at(ended),
            Duration::from_millis(300)
        );
        assert_eq!(
            metrics.starvation_duration_at(ended),
            Duration::from_millis(500)
        );
    }

    #[test]
    fn live_window_assigns_state_time_to_the_actual_interval() {
        // Pressure begins near tick end, so its live ratio is ten percent rather than the full tick implied by final-state sampling.
        let started = Instant::now();
        let mut metrics = EdgeMetrics::new(started, true);
        metrics.start_pressure(started + Duration::from_millis(90));
        metrics.sample(0, started + Duration::from_millis(100));

        let (pressure, starvation) = metrics
            .live_window
            .as_ref()
            .expect("detailed metrics retain a live window")
            .ratios();
        assert!((pressure - 0.1).abs() < 0.001);
        assert_eq!(starvation, 0.0);
    }
}

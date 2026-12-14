//! Process metrics collection.
//!
//! Read CPU time from a confirmed cgroup or the direct stage root in `/proc`.
//! Keep roots unreaped until the final sample so their PIDs cannot be reused.

use std::{
    fmt::{self, Write as _},
    fs,
    io::{self, Read},
    sync::Arc,
    time::{Duration, Instant},
};

use crate::{cgroup::StageCgroups, platform::linux};

const CPU_SAMPLE_INTERVAL: Duration = Duration::from_millis(250);
const CPU_SMOOTHING_HALF_LIFE: Duration = Duration::from_millis(750);

/// CPU time accumulated by one process in kernel clock ticks.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ProcCpuTicks {
    pub user: u64,
    pub system: u64,
}

/// Parsed `/proc/<pid>/stat` fields needed for root CPU and diagnostics.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ProcStat {
    pub cpu: ProcCpuTicks,
    pub state: ProcessState,
}

/// Coarse Linux task state that makes no claim about a blocking syscall or the reason a task sleeps.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ProcessState {
    Running,
    Sleeping,
    Uninterruptible,
    Stopped,
    Zombie,
    Other(char),
}

impl ProcCpuTicks {
    fn total(self) -> u64 {
        self.user.saturating_add(self.system)
    }
}

/// Strict parser errors used in tests while runtime CPU metrics remain optional.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProcStatParseError {
    message: String,
}

impl ProcStatParseError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for ProcStatParseError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for ProcStatParseError {}

/// Root process whose CPU belongs unambiguously to one supervised stage.
#[derive(Copy, Clone, Debug)]
pub struct StageProcess {
    pub root_pid: u32,
}

/// Origin of CPU accounting observations for a pipeline stage.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub enum CpuAccountingScope {
    #[default]
    StageRoot,
    CgroupV2,
}

/// Live and cumulative CPU observation for one pipeline stage.
#[derive(Copy, Clone, Debug)]
pub struct StageCpuSample {
    pub cumulative_ns: Option<u64>,
    pub live_percent: Option<f64>,
    pub process_state: Option<ProcessState>,
    pub scope: CpuAccountingScope,
    pub running: bool,
}

impl Default for StageCpuSample {
    fn default() -> Self {
        Self {
            cumulative_ns: None,
            live_percent: None,
            process_state: None,
            scope: CpuAccountingScope::StageRoot,
            running: true,
        }
    }
}

/// Low-frequency CPU sampler shared by all stages.
///
/// Each sample reads either the stage's cgroup v2 `cpu.stat` (when delegated) or the direct stage root in `/proc`.
/// 100% means one fully occupied core, and a multithreaded stage may legitimately exceed it.
pub struct CpuCollector {
    stages: Vec<StageProcess>,
    cgroups: Option<Arc<StageCgroups>>,
    states: Vec<CpuState>,
    samples: Vec<StageCpuSample>,
    ticks_per_second: Option<u64>,
    next_sample_at: Instant,
    stat_path: String,
    stat_buffer: String,
}

impl CpuCollector {
    /// Build one collector and cache the system clock-tick frequency.
    pub fn new(
        stages: Vec<StageProcess>,
        cgroups: Option<Arc<StageCgroups>>,
        now: Instant,
    ) -> Self {
        Self {
            states: vec![CpuState::new_spawned(now); stages.len()],
            samples: vec![StageCpuSample::default(); stages.len()],
            stages,
            cgroups,
            // `_SC_CLK_TCK` is system-wide and stable for this process lifetime, so one query replaces a libc `sysconf` call at 4 Hz.
            ticks_per_second: linux::clock_ticks_per_second().ok(),
            next_sample_at: now + CPU_SAMPLE_INTERVAL,
            stat_path: String::with_capacity(32),
            stat_buffer: String::with_capacity(512),
        }
    }

    /// Sample at the CPU cadence when its monotonic deadline has elapsed.
    pub fn sample_if_due(&mut self, now: Instant) {
        if now < self.next_sample_at {
            return;
        }
        self.sample(now);
        self.next_sample_at = now + CPU_SAMPLE_INTERVAL;
    }

    /// Force a final root observation while direct-child zombies remain visible.
    pub fn sample_final(&mut self, now: Instant) {
        self.sample(now);
    }

    fn sample(&mut self, now: Instant) {
        for (stage_index, ((stage, state), sample)) in self
            .stages
            .iter()
            .zip(&mut self.states)
            .zip(&mut self.samples)
            .enumerate()
        {
            let parsed =
                read_proc_stat(stage.root_pid, &mut self.stat_path, &mut self.stat_buffer).ok();
            let cgroup_cpu_ns = self.cgroups.as_ref().and_then(|cgroups| {
                if cgroups.confirm_stage_pid(stage_index, stage.root_pid) {
                    cgroups.read_cpu_ns(stage_index)
                } else {
                    None
                }
            });

            let (cumulative_ns, scope) = if let Some(ns) = cgroup_cpu_ns {
                (Some(ns), CpuAccountingScope::CgroupV2)
            } else if let (Some(parsed), Some(ticks_per_second)) = (parsed, self.ticks_per_second) {
                (
                    ticks_to_nanoseconds(parsed.cpu.total(), ticks_per_second).ok(),
                    CpuAccountingScope::StageRoot,
                )
            } else {
                // Keep the previous timestamp on a missed sample so the next delta spans the whole interval.
                (None, CpuAccountingScope::StageRoot)
            };

            let Some(cumulative_ns) = cumulative_ns else {
                if parsed.is_none() {
                    state.mark_exited();
                    *sample = state.sample();
                }
                continue;
            };
            state.observe(cumulative_ns, parsed.map(|stat| stat.state), scope, now);
            *sample = state.sample();
        }
    }

    /// Borrow the most recent per-stage samples without allocation.
    pub fn samples(&self) -> &[StageCpuSample] {
        // The cache changes only at the independent 4 Hz cadence, letting a faster renderer borrow it without cloning the vector.
        &self.samples
    }

    /// Query peak cgroup v2 memory usage in bytes for `stage_index`, if available.
    pub fn memory_peak_bytes(&self, stage_index: usize) -> Option<u64> {
        self.cgroups
            .as_ref()
            .and_then(|cgroups| cgroups.read_memory_peak_bytes(stage_index))
    }
}

#[derive(Copy, Clone)]
struct CpuState {
    last_at: Instant,
    cumulative_ns: Option<u64>,
    live_percent: Option<f64>,
    last_active_state: Option<ProcessState>,
    scope: CpuAccountingScope,
    running: bool,
}

impl CpuState {
    #[cfg(test)]
    fn new(now: Instant) -> Self {
        Self {
            last_at: now,
            cumulative_ns: None,
            live_percent: None,
            last_active_state: None,
            scope: CpuAccountingScope::StageRoot,
            running: true,
        }
    }

    fn new_spawned(now: Instant) -> Self {
        Self {
            last_at: now,
            cumulative_ns: Some(0),
            live_percent: None,
            last_active_state: None,
            scope: CpuAccountingScope::StageRoot,
            running: true,
        }
    }

    fn mark_exited(&mut self) {
        self.running = false;
    }

    fn observe(
        &mut self,
        cumulative_ns: u64,
        process_state: Option<ProcessState>,
        scope: CpuAccountingScope,
        now: Instant,
    ) {
        let elapsed = now.saturating_duration_since(self.last_at);
        if let Some(previous_ns) = self.cumulative_ns {
            if !elapsed.is_zero() {
                let delta_ns = cumulative_ns.saturating_sub(previous_ns);
                let instant_percent = delta_ns as f64 / elapsed.as_nanos().max(1) as f64 * 100.0;
                let alpha = 1.0
                    - (-std::f64::consts::LN_2 * elapsed.as_secs_f64()
                        / CPU_SMOOTHING_HALF_LIFE.as_secs_f64())
                    .exp();
                let previous = self.live_percent.unwrap_or(instant_percent);
                self.live_percent = Some(previous + alpha * (instant_percent - previous));
            }
        }
        self.last_at = now;
        self.scope = scope;
        // Preserve the last active state instead of replacing useful information with the zombie used only for final reaping.
        match process_state {
            Some(ProcessState::Zombie) | None => {
                if process_state == Some(ProcessState::Zombie) {
                    self.running = false;
                }
                if let Some(ps) = process_state {
                    if self.last_active_state.is_none() {
                        self.last_active_state = Some(ps);
                    }
                }
            }
            Some(ps) => {
                self.running = true;
                self.last_active_state = Some(ps);
            }
        }
        self.cumulative_ns = Some(
            self.cumulative_ns
                .map_or(cumulative_ns, |previous| previous.max(cumulative_ns)),
        );
    }

    fn sample(&self) -> StageCpuSample {
        StageCpuSample {
            cumulative_ns: self.cumulative_ns,
            live_percent: self.live_percent,
            process_state: self.last_active_state,
            scope: self.scope,
            running: self.running,
        }
    }
}

fn read_proc_stat(pid: u32, path: &mut String, buffer: &mut String) -> io::Result<ProcStat> {
    path.clear();
    // Reusing path and contents avoids two allocations per task.
    write!(path, "/proc/{pid}/stat").map_err(io::Error::other)?;
    buffer.clear();
    fs::File::open(path)?.read_to_string(buffer)?;
    parse_proc_stat(buffer).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

/// Parse process state and CPU fields 14 and 15 from `/proc/<pid>/stat`.
pub fn parse_proc_stat(stat: &str) -> Result<ProcStat, ProcStatParseError> {
    let mut fields = fields_after_comm(stat)?.split_whitespace();
    let state = parse_process_state(next_field(&mut fields, "state")?)?;
    // Skip the parent PID and process group to reach the CPU fields.
    next_field(&mut fields, "ppid")?;
    next_field(&mut fields, "pgrp")?;
    // `utime` sits eight fields after pgrp.
    // Advancing the iterator directly avoids a vector allocation for every task on every sample.
    let user = parse_tick(fields.nth(8), "utime")?;
    let system = parse_tick(fields.next(), "stime")?;

    Ok(ProcStat {
        cpu: ProcCpuTicks { user, system },
        state,
    })
}

fn parse_process_state(field: &str) -> Result<ProcessState, ProcStatParseError> {
    let mut characters = field.chars();
    let state = characters
        .next()
        .ok_or_else(|| ProcStatParseError::new("empty state field"))?;
    if characters.next().is_some() {
        return Err(ProcStatParseError::new("invalid state field"));
    }
    Ok(match state {
        'R' => ProcessState::Running,
        'S' | 'I' => ProcessState::Sleeping,
        'D' => ProcessState::Uninterruptible,
        'T' | 't' => ProcessState::Stopped,
        'Z' => ProcessState::Zombie,
        other => ProcessState::Other(other),
    })
}

/// Parse fields 14 and 15 (`utime`, `stime`) from `/proc/<pid>/stat`.
#[cfg(test)]
pub fn parse_proc_stat_cpu_ticks(stat: &str) -> Result<ProcCpuTicks, ProcStatParseError> {
    Ok(parse_proc_stat(stat)?.cpu)
}

fn fields_after_comm(stat: &str) -> Result<&str, ProcStatParseError> {
    let open: usize = stat
        .find('(')
        .ok_or_else(|| ProcStatParseError::new("missing opening command parenthesis"))?;
    let close: usize = stat
        .rfind(')')
        .ok_or_else(|| ProcStatParseError::new("missing closing command parenthesis"))?;

    if close <= open {
        return Err(ProcStatParseError::new(
            "closing command parenthesis precedes opening parenthesis",
        ));
    }

    // `comm` is parenthesized and may itself contain spaces or parentheses.
    // Start field parsing after the final `)` or whitespace splitting would shift every later value.
    // `get` keeps the malformed-input boundary explicit.
    stat.get(close + 1..)
        .ok_or_else(|| ProcStatParseError::new("invalid command field boundary"))
}

fn next_field<'a>(
    fields: &mut impl Iterator<Item = &'a str>,
    name: &str,
) -> Result<&'a str, ProcStatParseError> {
    fields
        .next()
        .ok_or_else(|| ProcStatParseError::new(format!("missing {name} field")))
}

fn parse_tick(field: Option<&str>, name: &str) -> Result<u64, ProcStatParseError> {
    field
        .ok_or_else(|| ProcStatParseError::new(format!("missing {name} field")))?
        .parse::<u64>()
        .map_err(|_| ProcStatParseError::new(format!("invalid {name} field")))
}

fn ticks_to_nanoseconds(ticks: u64, ticks_per_second: u64) -> io::Result<u64> {
    if ticks_per_second == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "clock tick frequency is zero",
        ));
    }

    let nanos = (u128::from(ticks) * 1_000_000_000u128) / u128::from(ticks_per_second);
    Ok(nanos.min(u128::from(u64::MAX)) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_cpu_ticks_with_spaces_and_parentheses_in_command() {
        // A command name may contain spaces and closing parentheses.
        // Only the last closing parenthesis ends the field.
        let stat = "123 (worker ) pool) S 1 2 3 4 5 6 7 8 9 10 42 58 15 16 17 18 19 20 777";
        let ticks = parse_proc_stat_cpu_ticks(stat).expect("valid stat line");

        assert_eq!(
            ticks,
            ProcCpuTicks {
                user: 42,
                system: 58
            }
        );
    }

    #[test]
    fn parses_process_state_and_cpu_from_stat() {
        // State and CPU positions remain correct after the specially parsed parenthesized comm field and the intervening procfs fields.
        let stat = "123 (cmd) S 1 456 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 888";
        let parsed = parse_proc_stat(stat).expect("valid stat line");

        assert_eq!(parsed.state, ProcessState::Sleeping);
        assert_eq!(
            parsed.cpu,
            ProcCpuTicks {
                user: 11,
                system: 12
            }
        );
    }

    #[test]
    fn rejects_missing_cpu_fields() {
        // A truncated stat line must not silently turn into zero CPU time.
        let error = parse_proc_stat_cpu_ticks("123 (cmd) S 1 2")
            .err()
            .map(|error| error.to_string())
            .unwrap_or_default();

        assert!(error.contains("missing utime"));
    }

    #[test]
    fn converts_ticks_to_nanoseconds() -> io::Result<()> {
        // Integer conversion keeps report values deterministic.
        assert_eq!(ticks_to_nanoseconds(150, 100)?, 1_500_000_000);
        Ok(())
    }

    #[test]
    fn cpu_percentage_represents_one_fully_used_core() {
        // Half a CPU-second over one wall second equals 50% of one core.
        let started = Instant::now();
        let mut state = CpuState::new(started);
        state.observe(
            0,
            Some(ProcessState::Running),
            CpuAccountingScope::StageRoot,
            started,
        );
        state.observe(
            500_000_000,
            Some(ProcessState::Running),
            CpuAccountingScope::StageRoot,
            started + Duration::from_secs(1),
        );

        let percent = state.sample().live_percent.unwrap_or_default();
        assert!((percent - 50.0).abs() < 0.001);
    }

    #[test]
    fn missed_sample_uses_the_whole_elapsed_denominator() {
        // No observation is applied at t=2s.
        // The next 100 ms of CPU therefore spans two seconds and must not be reported as a one-second spike.
        let started = Instant::now();
        let mut state = CpuState::new(started);
        state.observe(
            0,
            Some(ProcessState::Running),
            CpuAccountingScope::StageRoot,
            started,
        );
        state.observe(
            100_000_000,
            Some(ProcessState::Running),
            CpuAccountingScope::StageRoot,
            started + Duration::from_secs(1),
        );
        state.observe(
            200_000_000,
            Some(ProcessState::Running),
            CpuAccountingScope::StageRoot,
            started + Duration::from_secs(3),
        );
        let live = state.live_percent.unwrap_or_default();
        assert!(live < 7.0, "recovered live CPU was {live:.3}%");
    }

    #[test]
    fn zombie_does_not_replace_the_last_active_state() {
        // Final sampling observes a zombie after an earlier running state.
        // The report retains the last state that described useful execution.
        let started = Instant::now();
        let mut state = CpuState::new(started);
        state.observe(
            10,
            Some(ProcessState::Running),
            CpuAccountingScope::StageRoot,
            started,
        );
        state.observe(
            10,
            Some(ProcessState::Zombie),
            CpuAccountingScope::StageRoot,
            started + Duration::from_secs(1),
        );
        assert_eq!(state.sample().process_state, Some(ProcessState::Running));
    }

    #[test]
    fn spawned_cpu_state_reports_live_percent_on_first_sample() {
        let started = Instant::now();
        let mut state = CpuState::new_spawned(started);
        state.observe(
            125_000_000,
            Some(ProcessState::Running),
            CpuAccountingScope::CgroupV2,
            started + Duration::from_millis(250),
        );
        let sample = state.sample();
        assert_eq!(sample.scope, CpuAccountingScope::CgroupV2);
        let percent = sample.live_percent.expect("first sample live percent");
        assert!((percent - 50.0).abs() < 0.001);
    }

    #[test]
    fn fresh_collector_marks_spawned_stages_running_before_first_tick() {
        let started = Instant::now();
        let collector = CpuCollector::new(vec![StageProcess { root_pid: 1 }], None, started);
        assert!(collector.samples()[0].running);
    }
}

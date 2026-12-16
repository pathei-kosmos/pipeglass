//! Best-effort cgroup v2 stage accounting.
//!
//! A delegated subtree lets us count descendants without scanning all of `/proc`.

use std::{
    fs::{self, File, OpenOptions},
    os::fd::{AsFd, BorrowedFd},
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
};

static NEXT_CGROUP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Temporary per-stage cgroup v2 hierarchy owned for a single pipeline run.
pub struct StageCgroups {
    run_name: String,
    run_dir: PathBuf,
    stage_dirs: Vec<PathBuf>,
    procs_files: Vec<Option<File>>,
    confirmed: Vec<AtomicBool>,
}

impl StageCgroups {
    /// Attempt to create per-stage cgroups under the current unified cgroup v2 path.
    ///
    /// Returns `None` when cgroup v2 is unavailable, read-only, or lacks delegation.
    pub fn try_create(stage_count: usize) -> Option<Self> {
        if stage_count == 0 {
            return None;
        }

        let proc_cgroup = fs::read_to_string("/proc/self/cgroup").ok()?;
        let rel_path = parse_self_cgroup_v2_path(&proc_cgroup)?;
        let base = if rel_path == "/" {
            PathBuf::from("/sys/fs/cgroup")
        } else {
            Path::new("/sys/fs/cgroup").join(rel_path.trim_start_matches('/'))
        };

        let seq = NEXT_CGROUP_SEQ.fetch_add(1, Ordering::Relaxed);
        let run_name = format!("pipeglass-{}-{seq}", std::process::id());
        let run_dir = base.join(&run_name);
        fs::create_dir(&run_dir).ok()?;

        enable_subtree_controllers(&run_dir.join("cgroup.subtree_control"));

        let mut stage_dirs = Vec::with_capacity(stage_count);
        let mut procs_files = Vec::with_capacity(stage_count);

        for index in 0..stage_count {
            let stage_dir = run_dir.join(format!("stage-{index}"));
            if fs::create_dir(&stage_dir).is_err() {
                cleanup_dirs(&stage_dirs, &run_dir);
                return None;
            }
            stage_dirs.push(stage_dir.clone());

            let Ok(file) = OpenOptions::new()
                .write(true)
                .open(stage_dir.join("cgroup.procs"))
            else {
                cleanup_dirs(&stage_dirs, &run_dir);
                return None;
            };
            procs_files.push(Some(file));
        }

        Some(Self {
            run_name,
            run_dir,
            stage_dirs,
            procs_files,
            confirmed: (0..stage_count).map(|_| AtomicBool::new(false)).collect(),
        })
    }

    /// Verify that `pid` (or its usage) actually landed in `stage-<i>`.
    ///
    /// Without delegated write permission or under cgroup v2 no-internal-processes constraints, `cpu.stat` still exists with `usage_usec 0`.
    /// Requiring real membership prevents reporting `0% CPU` instead of falling back to `/proc`.
    pub fn confirm_stage_pid(&self, stage_index: usize, pid: u32) -> bool {
        let Some(flag) = self.confirmed.get(stage_index) else {
            return false;
        };
        if flag.load(Ordering::Relaxed) {
            return true;
        }
        let Some(stage_dir) = self.stage_dirs.get(stage_index) else {
            return false;
        };

        let in_proc_cgroup =
            fs::read_to_string(format!("/proc/{pid}/cgroup")).is_ok_and(|contents| {
                proc_cgroup_matches_stage(&contents, &self.run_name, stage_index)
            });
        let in_procs_file = !in_proc_cgroup
            && fs::read_to_string(stage_dir.join("cgroup.procs"))
                .is_ok_and(|contents| procs_contains_pid(&contents, pid));
        let has_nonzero_usage = !in_proc_cgroup
            && !in_procs_file
            && fs::read_to_string(stage_dir.join("cpu.stat"))
                .ok()
                .and_then(|contents| parse_cgroup_cpu_stat_usec(&contents))
                .is_some_and(|usec| usec > 0);

        if in_proc_cgroup || in_procs_file || has_nonzero_usage {
            flag.store(true, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    /// Borrow the writable `cgroup.procs` descriptor for `stage_index` prior to spawn.
    pub fn procs_fd(&self, stage_index: usize) -> Option<BorrowedFd<'_>> {
        self.procs_files
            .get(stage_index)?
            .as_ref()
            .map(|file| file.as_fd())
    }

    /// Close all `cgroup.procs` file handles once every stage has spawned.
    pub fn close_procs_fds(&mut self) {
        for slot in &mut self.procs_files {
            *slot = None;
        }
    }

    /// Read cumulative CPU usage in nanoseconds from `stage-<i>/cpu.stat`.
    pub fn read_cpu_ns(&self, stage_index: usize) -> Option<u64> {
        if !self
            .confirmed
            .get(stage_index)
            .is_some_and(|flag| flag.load(Ordering::Relaxed))
        {
            return None;
        }
        let stage_dir = self.stage_dirs.get(stage_index)?;
        let contents = fs::read_to_string(stage_dir.join("cpu.stat")).ok()?;
        let usec = parse_cgroup_cpu_stat_usec(&contents)?;
        Some(usec.saturating_mul(1_000))
    }

    /// Read peak memory usage in bytes from `memory.peak` (falling back to `memory.current`).
    pub fn read_memory_peak_bytes(&self, stage_index: usize) -> Option<u64> {
        if !self
            .confirmed
            .get(stage_index)
            .is_some_and(|flag| flag.load(Ordering::Relaxed))
        {
            return None;
        }
        let stage_dir = self.stage_dirs.get(stage_index)?;
        if let Ok(contents) = fs::read_to_string(stage_dir.join("memory.peak")) {
            if let Some(bytes) = parse_cgroup_memory_bytes(&contents) {
                return Some(bytes);
            }
        }
        let contents = fs::read_to_string(stage_dir.join("memory.current")).ok()?;
        parse_cgroup_memory_bytes(&contents)
    }
}

impl Drop for StageCgroups {
    fn drop(&mut self) {
        self.close_procs_fds();
        cleanup_dirs(&self.stage_dirs, &self.run_dir);
    }
}

fn enable_subtree_controllers(subtree_control: &Path) {
    if fs::write(subtree_control, "+cpu +memory").is_err() {
        let _ = fs::write(subtree_control, "+cpu");
        let _ = fs::write(subtree_control, "+memory");
    }
}

fn cleanup_dirs(stage_dirs: &[PathBuf], run_dir: &Path) {
    for dir in stage_dirs {
        let _ = fs::remove_dir(dir);
    }
    let _ = fs::remove_dir(run_dir);
}

/// Extract the unified cgroup v2 relative path (`0::<rel_path>`) from `/proc/self/cgroup`.
pub fn parse_self_cgroup_v2_path(contents: &str) -> Option<&str> {
    contents
        .lines()
        .filter_map(|line| line.strip_prefix("0::"))
        .map(str::trim)
        .find(|path| path.starts_with('/'))
}

/// Parse `usage_usec <N>` from a cgroup v2 `cpu.stat` file.
pub fn parse_cgroup_cpu_stat_usec(contents: &str) -> Option<u64> {
    contents.lines().find_map(|line| {
        let mut fields = line.split_whitespace();
        match fields.next()? {
            "usage_usec" => fields.next()?.parse().ok(),
            _ => None,
        }
    })
}

/// Parse a byte counter from cgroup v2 `memory.peak` or `memory.current`.
pub fn parse_cgroup_memory_bytes(contents: &str) -> Option<u64> {
    contents.trim().parse::<u64>().ok()
}

/// Check whether `/proc/<pid>/cgroup` places the task inside `.../<run_name>/stage-<index>`.
pub fn proc_cgroup_matches_stage(contents: &str, run_name: &str, stage_index: usize) -> bool {
    let Some(path) = parse_self_cgroup_v2_path(contents) else {
        return false;
    };
    let expected = format!("/{run_name}/stage-{stage_index}");
    path.ends_with(&expected)
}

/// Check whether `cgroup.procs` lists `pid` on its own line.
pub fn procs_contains_pid(contents: &str, pid: u32) -> bool {
    contents
        .lines()
        .any(|line| line.trim().parse::<u32>().ok() == Some(pid))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_unified_cgroup_v2_path() {
        let mixed = "12:memory:/legacy\n0::/user.slice/user-1000.slice/session-1.scope\n";
        assert_eq!(
            parse_self_cgroup_v2_path(mixed),
            Some("/user.slice/user-1000.slice/session-1.scope")
        );
        assert_eq!(parse_self_cgroup_v2_path("0::/\n"), Some("/"));
        assert_eq!(parse_self_cgroup_v2_path("1:cpu:/legacy\n"), None);
        assert_eq!(parse_self_cgroup_v2_path("0::\n"), None);
    }

    #[test]
    fn parses_cgroup_cpu_stat_usage_usec() {
        let stat = "usage_usec 482910\nuser_usec 300000\nsystem_usec 182910\nnr_periods 0\n";
        assert_eq!(parse_cgroup_cpu_stat_usec(stat), Some(482_910));
        assert_eq!(parse_cgroup_cpu_stat_usec("user_usec 10\n"), None);
    }

    #[test]
    fn parses_cgroup_memory_bytes_values() {
        assert_eq!(parse_cgroup_memory_bytes("1048576\n"), Some(1_048_576));
        assert_eq!(parse_cgroup_memory_bytes(" 4096 "), Some(4096));
        assert_eq!(parse_cgroup_memory_bytes("max\n"), None);
        assert_eq!(parse_cgroup_memory_bytes(""), None);
    }

    #[test]
    fn matches_proc_cgroup_stage_suffix() {
        let cgroup = "0::/user.slice/pipeglass-123-0/stage-2\n";
        assert!(proc_cgroup_matches_stage(cgroup, "pipeglass-123-0", 2));
        assert!(!proc_cgroup_matches_stage(cgroup, "pipeglass-123-0", 1));
        assert!(!proc_cgroup_matches_stage(cgroup, "pipeglass-999-0", 2));
        assert!(!proc_cgroup_matches_stage(
            "0::/user.slice/pipeglass-123-0\n",
            "pipeglass-123-0",
            0
        ));
    }

    #[test]
    fn detects_pid_in_cgroup_procs() {
        let procs = "1001\n1002\n";
        assert!(procs_contains_pid(procs, 1001));
        assert!(procs_contains_pid(procs, 1002));
        assert!(!procs_contains_pid(procs, 100));
        assert!(!procs_contains_pid("", 1001));
    }
}

# Metrics

Pipeglass reports only states it can observe at its relay or through Linux process accounting. All intervals and rate calculations use monotonic time.

## Sampling cadence

Detailed edge metrics use a 100 ms tick. CPU and root process state use a separate 250 ms interval. Rendering defaults to 10 Hz and can run at up to 60 Hz without changing either sampling interval.

Animation, `--json` and `--trace` request detailed metrics. Otherwise, a final summary tracks whole-run pressure and one-second peak windows without live rates, occupancy or starvation probes. With `--quiet` alone, workers skip metric ticks and the supervisor skips CPU sampling. All modes count bytes.

## Bytes

Each edge counts bytes accepted by successful `splice(2)` calls. If an external endpoint requires the copy fallback, only successful writes advance its counter.

Success means the kernel accepted those bytes at the destination. A consumer that exits early may leave some of those bytes unread.

The compact final summary may show aggregate relay work across all edges. A byte that traverses three instrumented edges contributes three times to that total. The per-edge JSON counters remain authoritative. Stages such as filters and compressors may legitimately make adjacent counters very different.

## Throughput

### Live

At each 100 ms metric tick, Pipeglass computes:

```text
instant_rate = byte_delta / monotonic_time_delta
```

The first nonzero observation sets the initial rate. Later samples enter an exponential moving average with a 600 ms half-life:

```text
alpha = 1 - exp(-ln(2) * delta_time / 0.6s)
ema = ema + alpha * (instant_rate - ema)
```

This reacts quickly while avoiding a label that jumps on every scheduler burst. Before the first non-zero delta and after an edge completes, the live rate is unavailable.

### Average

```text
average_bytes_per_second = edge_bytes / edge_active_duration
```

The interval starts when the producer can write and ends when the edge closes. JSON retains this exact whole-edge average. The graph hides averages for intervals under 100 ms because scheduling delays can dominate short runs. The exact byte counter remains.

### Peak

Peak throughput uses completed observation windows of at least one second:

```text
window_rate = window_byte_delta / actual_window_duration
peak = max(completed window_rate)
```

A delayed timer may make a window slightly longer than one second. Its actual monotonic duration remains the denominator. The last partial window is never extrapolated. Runs without one complete window store `null` and omit peak from the compact summary.

### Formatting

Rates use decimal units and at most three significant digits: `0.25 B/s`, `842 B/s`, `18.2 kB/s`, `92.0 MB/s`, `1.42 GB/s`. The layout reserves a stable rate field, so changes in magnitude do not move later process names every frame. A hyphen marks a missing rate sample. A measured zero appears as a number.

## Buffer occupancy

`FIONREAD` samples queued bytes from the supervisor-owned ingress read end and egress write end. A dedicated Linux test verifies observation from both endpoint types without retaining an extra read descriptor that would suppress `EPIPE`.

```text
occupancy = (ingress_queued + egress_queued)
            / (actual_ingress_capacity + actual_egress_capacity)
```

Capacities come from `F_GETPIPE_SZ` after all resize attempts. Detailed workers sample at startup, at input waits and on metric ticks. Once an edge closes, its pipe descriptors are gone and live occupancy is cleared. Preserving the last sample would falsely describe a current buffer Pipeglass can no longer inspect. The final JSON schema therefore reports capacity, not a stale occupancy field.

## Pressure

Pressure begins only when all of these observations coincide:

- unread ingress data exists.
- a relay attempt cannot write to the egress pipe (`EAGAIN`).
- the edge worker waits for egress `POLLOUT` until forward progress resumes.

It ends on progress, terminal edge transition, or a later observation that no longer supports the state.

```text
pressure_ratio = pressured_duration / edge_active_duration
```

The JSON ratio covers the full active edge lifetime. The live annotation uses a fixed 16-sample ring (enough for the 10 Hz cadence plus scheduler delay) and integrates at most the most recent monotonic second. Each sample stores deltas of the cumulative timed states, so a transition is assigned to its actual interval rather than projected backward from the boolean state at the tick boundary. Pressure is a time ratio, not the instantaneous buffer fill percentage.

## Starvation

Starvation is sampled on pipe-backed edges when:

- no ingress bytes are available (`FIONREAD == 0`).
- no egress bytes are queued (`FIONREAD == 0`).
- producer EOF has not been observed.
- the edge remains active and is not pressured.

```text
starvation_ratio = observed_starved_duration / edge_active_duration
```

The worker checks both pipes at startup, when it starts waiting for input, and every 100 ms. Draining the egress pipe alone does not wake the worker. A short gap between bursts can therefore go unobserved, and a longer gap may only be counted from the next sample. Progress, pressure or completion ends the interval immediately.

The JSON ratio covers the full edge lifetime and the live ratio uses the same recent rolling window as pressure. Empty pipes alone cannot tell us whether the consumer blocked in `read(2)` or why the producer had no data.

## CPU and memory

The live CPU counter comes from `cpu.stat` (`usage_usec`) when Pipeglass can confirm and read a delegated cgroup v2 for the stage. It includes descendants that remain in that cgroup. Otherwise Pipeglass uses `utime + stime` from the direct stage root's `/proc/<pid>/stat`. Process state always describes the root.

CPU accounting starts at zero when the stage starts, so the first sample can show a percentage. The parser reads CPU fields after the final `)` in `/proc/<pid>/stat` because command names can contain spaces and parentheses. A missing or malformed entry leaves that sample unavailable.

```text
cpu_percent = stage_cpu_delta / monotonic_delta * 100
```

`100%` means one fully occupied CPU core. Multithreaded stages may exceed 100%. Live CPU uses a 750 ms half-life EMA. JSON records unsmoothed cumulative nanoseconds. The last sampling source determines `cpu_accounting_scope`:

- `stage_root` uses the final `wait4(2)` CPU total. Linux can include CPU time of children the root waited for, even when live samples covered only the root.
- `cgroup_v2` uses the larger of the last cgroup total and the `wait4` total. The two overlap and are never added together.

Context switches come from `wait4`. For `max_rss_bytes`, Pipeglass takes the larger of `ru_maxrss` converted to bytes and the available cgroup memory reading (`memory.peak`, falling back to `memory.current`). Cgroup memory includes more than process RSS, and a current reading alone cannot establish a historical peak.

## Process state and stage duration

Zombies do not replace the last active state. This state can identify a stopped or uninterruptible stage, but it deliberately does not claim a specific syscall or wait reason. JSON stores one of `running`, `sleeping`, `uninterruptible`, `stopped`, `zombie`, or `other` when a sample exists.

Each stage’s `elapsed_ns` measures the time from successful spawn to the first observation of its exit. If the reactor misses the exit, Pipeglass uses the final wait time.

## Edge terminal state

See [worker readiness](architecture.md#worker-readiness) for the final states and what triggers them.

## Annotation semantics

The renderer shows failures first, followed by stopped or uninterruptible processes, pressure, high CPU, starvation, draining and occupancy. Structured layout offsets anchor labels to the exact model item even when stage names repeat or are truncated.

Internal connections and stages use separate thresholds to show and hide labels.

| Signal | Enter | Leave |
| --- | ---: | ---: |
| pressure | 5% | 3% |
| stage CPU | 80% | 70% |
| starvation | 20% | 15% |
| occupancy | 80% | 70% |

These thresholds control label visibility, not the exact JSON ratios. Narrow viewport focus has an additional 750 ms delay before moving. Pipeglass never infers a bottleneck from the smallest output rate or assumes adjacent byte rates should match.

Connector bar lengths do not encode throughput, pressure, or occupancy. They absorb fixed rate-field width and responsive layout space so stage positions do not jump as formatted values change.

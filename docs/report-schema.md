# JSON report schema v2 and NDJSON trace

`--json PATH` writes one UTF-8 JSON object after execution. Pipeglass creates a temporary file before spawning stages and renames it atomically in the same directory on completion. The file uses mode `0600` or stricter because arguments can contain secrets. Incompatible changes increment `schema_version`.

All `*_ns` fields are integer nanoseconds. Byte counters and capacities are non-negative integers. Rates are JSON numbers in bytes per second. Ratios are numbers in the inclusive range `0.0..=1.0`. JavaScript consumers should account for the usual loss of integer precision above `2^53 - 1`.

## Top-level object

| Field | Type | Meaning |
| --- | --- | --- |
| `schema_version` | integer | Always `2` for this schema. |
| `pipeglass_version` | string | Pipeglass package version that wrote the report. |
| `started_at` | string or null | Optional UTC timestamp in RFC 3339 format for correlation. |
| `elapsed_ns` | integer | Whole supervisor execution duration from a monotonic clock. |
| `exit_code` | integer | Status selected by pipefail or `--no-pipefail`, or by supervisor cancellation/failure. |
| `pipefail` | boolean | Whether rightmost-failing-stage policy was active. |
| `termination` | object or null | Supervisor cancellation cause, distinct from individual stage exits. |
| `supervisor_failure` | object or null | Internal failure retained with coherent partial observations. |
| `stages` | array | One stage object per argv stage, in stable index order. |
| `edges` | array | One edge object per observed edge (`input`, `internal`, `output`), in flow order. |

`termination`, when present, contains `kind: "signal"`, integer `value`, and `name`, one of `SIGINT`, `SIGTERM`, `SIGHUP`, `SIGQUIT`, or `unknown`. `supervisor_failure` contains a coarse `kind` (`relay`, `reactor`, `invariant`, or `supervisor`) and a contextual human-readable `message`. Automation should branch on `kind`, not parse the message.

## Stage object

| Field | Type | Meaning |
| --- | --- | --- |
| `index` | integer | Zero-based stable stage index. |
| `argv` | array of strings | Readable arguments with replacement characters for invalid UTF-8. |
| `argv_bytes_hex` | array of strings, omitted when unnecessary | Exact bytes for every argv element when any element is not valid UTF-8. |
| `display_name` | string | Sanitized executable basename used by the renderer. |
| `pid` | integer | Direct root PID assigned to the stage. |
| `exit` | object | `kind` is `code`, `signal` or `other`. The `value` is an integer or `null`. |
| `observed_cpu_time_ns` | integer or null | CPU nanoseconds from `wait4` or the higher cgroup total. |
| `max_rss_bytes` | integer or null | Larger of `wait4` RSS in bytes and the available [cgroup memory reading](metrics.md#cpu-and-memory). |
| `voluntary_context_switches` | integer or null | Voluntary context switches from `wait4` `rusage`. |
| `involuntary_context_switches` | integer or null | Involuntary context switches from `wait4` `rusage`. |
| `cpu_accounting_scope` | string | `"cgroup_v2"` when delegated cgroup accounting was used, else `"stage_root"`. |
| `elapsed_ns` | integer | Root lifetime from successful spawn to observed exit or final wait. |
| `last_process_state` | string or null | `running`, `sleeping`, `uninterruptible`, `stopped`, `zombie`, or `other`. |
| `stderr_tail` | string, omitted when absent | Sanitized bounded stderr tail retained for failed stages when stderr was captured. |

## Edge object

| Field | Type | Meaning |
| --- | --- | --- |
| `kind` | string | `"internal"`, `"input"` (`--observe-input`), or `"output"` (`--observe-output`). |
| `from` / `to` | integer or null | Zero-based stage indexes (`null` for external `stdin`/`stdout`). |
| `bytes` | integer | Exact bytes transferred across the edge. |
| `active_duration_ns` | integer | Monotonic active lifetime of the edge. |
| `average_bytes_per_second` | number | Exact bytes divided by monotonic active edge duration. |
| `peak_window_bytes_per_second` | number or null | Highest rate over a completed window, or `null` before one full second. |
| `pressure_ratio` | number | Whole-edge downstream-blocked time ratio. |
| `pressure_duration_ns` | integer | Total monotonic duration spent downstream-blocked with pending input. |
| `starvation_ratio` | number | Whole-edge observed-no-input time ratio. |
| `starvation_duration_ns` | integer | Total monotonic duration with both pipes empty while active. |
| `final_state` | string | `producer_eof`, `consumer_closed`, `cancelled`, `failed`, or `open` in a coherent partial snapshot. |
| `buffer_mode` | string | `auto` or `explicit`. |
| `buffer_target_bytes` | integer | Requested total logical capacity. |
| `buffer_capacity_bytes` | integer | Sum of actual ingress and egress capacities. |
| `ingress_capacity_bytes` | integer | Actual capacity of the ingress pipe (`0` for external `input` boundary). |
| `egress_capacity_bytes` | integer | Actual capacity of the egress pipe (`0` for external `output` boundary). |
| `buffer_degraded` | boolean | Whether actual and target capacities differ. |

See [a complete example](../tests/golden/report-v2.json) for field names and values.

## NDJSON flow trace v1 (`--trace PATH`)

`--trace PATH` opens the file with mode `0600` before spawning stages and writes one compact JSON line per 1 Hz snapshot plus a final snapshot on completion. Each line contains `schema_version` (`1`), `elapsed_ns`, `stages` (`index`, `display_name`, `cpu_time_ns`, `live_cpu_percent`, `process_state`, `running`), and `edges` (`kind`, `from`, `to`, `bytes`, `live_bytes_per_second`, `pressure_ratio`, `starvation_ratio`, `occupancy_ratio`, `state`).

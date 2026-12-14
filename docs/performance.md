# Performance

Each observed connection adds a kernel pipe and a scheduling step. The cost depends on write size, stage count and how quickly downstream processes read.

## Reference measurements

These figures come from a Linux release build of Pipeglass 0.1.0 compiled with Rust 1.97.1 in August 2026. The benchmark used one warmup, seven measured runs per case and no CPU pinning. Pipeglass ran with `--quiet` and automatic buffering. The bulk cases used 256 MiB of deterministic input. GNU `time` reported elapsed time in 10 ms increments.

| Workload | Native median (range) | Pipeglass median (range) |
| --- | ---: | ---: |
| 64 KiB writes, 1 logical edge | 0.07 s (0.07 to 0.08) | 0.09 s (0.08 to 0.09) |
| 64 KiB writes, 3 logical edges | 0.07 s (0.07 to 0.08) | 0.10 s (0.10 to 0.11) |
| 64 KiB writes, 7 logical edges | 0.09 s (0.08 to 0.09) | 0.17 s (0.17 to 0.18) |
| 1 KiB writes, 1 logical edge | 0.20 s (0.20 to 0.21) | 0.21 s (0.20 to 0.21) |
| CPU transform, output ratio 0.25 | 0.95 s (0.94 to 0.95) | 0.96 s (0.96 to 0.97) |
| 8 MiB, consumer paced at 64 MiB/s | 0.12 s (0.12 to 0.12) | 0.12 s (0.12 to 0.12) |
| 8 MiB, consumer initially stalled 500 ms | 0.50 s (0.50 to 0.50) | 0.50 s (0.50 to 0.50) |

The pass-through cases spend most of their time moving bytes. With seven connections, voluntary context switches rose from about 9,000 to 14,000 per native run to about 90,000 to 91,000 under Pipeglass. The default pipe held 64 KiB on this system. Splitting it into two 32 KiB pipes required more wakeups for 64 KiB writes.

The CPU transform emitted one byte per four input bytes. Its median elapsed time rose by one timer increment. The paced and stalled consumers showed no measurable elapsed difference at this resolution. The stalled case checks that a blocked worker sleeps even if ingress stays readable.

The 1 KiB write case measured 0.21 s in both plain and quiet modes. Maximum reported RSS was about 3.2 to 3.7 MiB across the measured command groups. This figure includes the commands under supervision.

## Reproduce the measurements

Run from the repository root with Rust, Bash and GNU `/usr/bin/time` available.

```bash
PIPEGLASS_BENCH_MIB=256 scripts/bench.sh
```

| Variable | Default | Purpose |
| --- | --- | --- |
| `PIPEGLASS_BENCH_MIB` | `1024` | Bulk input size in MiB |
| `PIPEGLASS_BENCH_RUNS` | `7` | Measured runs per case |
| `PIPEGLASS_BENCH_WARMUPS` | `1` | Unmeasured runs per case |
| `PIPEGLASS_BENCH_BUFFER_SIZE` | unset | Add a run with an explicit buffer target |
| `PIPEGLASS_BENCH_CPU` | unset | Pin both variants to one CPU with `taskset` |

The script builds the release binary and fixture, prints the commands and records elapsed time, CPU time, RSS and context switches. It also compares redirected stderr and, when `script` is available, animation at 5, 10 and 30 Hz. Run both variants under similar load and compare the ranges as well as the medians.

Larger buffers can reduce wakeups but change how much data can queue before a writer blocks. An explicit size must match the capacity the kernel grants. Try the same workload with and without the override before choosing a value.

```bash
PIPEGLASS_BENCH_BUFFER_SIZE=64K scripts/bench.sh
```

See [Architecture](architecture.md) for worker budgets, readiness changes and stderr limits. CI exercises the blocked-worker behavior without setting a speed target for shared runners.

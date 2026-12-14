#!/usr/bin/env bash
#
# Compare native pipelines with Pipeglass using the same input and stage commands.

set -euo pipefail

bench_mib="${PIPEGLASS_BENCH_MIB:-1024}"
bench_runs="${PIPEGLASS_BENCH_RUNS:-7}"
bench_warmups="${PIPEGLASS_BENCH_WARMUPS:-1}"
explicit_buffer="${PIPEGLASS_BENCH_BUFFER_SIZE:-}"
bench_cpu="${PIPEGLASS_BENCH_CPU:-}"

if [[ ! "$bench_mib" =~ ^[1-9][0-9]*$ ]] \
    || [[ ! "$bench_runs" =~ ^[1-9][0-9]*$ ]] \
    || [[ ! "$bench_warmups" =~ ^[0-9]+$ ]]; then
    echo "PIPEGLASS_BENCH_MIB/RUNS must be positive integers and WARMUPS non-negative" >&2
    exit 2
fi
if ((bench_mib > 16384)); then
    echo "PIPEGLASS_BENCH_MIB is unreasonably large (maximum: 16384)" >&2
    exit 2
fi
if [[ -n "$explicit_buffer" && ! "$explicit_buffer" =~ ^([1-9][0-9]*[KkMmGg]?|auto)$ ]]; then
    echo "PIPEGLASS_BENCH_BUFFER_SIZE must be auto, bytes, or a K/M/G size" >&2
    exit 2
fi
if [[ -n "$bench_cpu" && ! "$bench_cpu" =~ ^[0-9]+$ ]]; then
    echo "PIPEGLASS_BENCH_CPU must be one non-negative CPU index" >&2
    exit 2
fi
if [[ -n "$bench_cpu" ]] && ! command -v taskset >/dev/null 2>&1; then
    echo "taskset is required when PIPEGLASS_BENCH_CPU is set" >&2
    exit 2
fi
if [[ ! -x /usr/bin/time ]]; then
    echo "GNU /usr/bin/time is required" >&2
    exit 2
fi

cargo build --locked --release
mkdir -p target/release
rustc --edition=2024 -O -D warnings fixtures/stream-fixture/main.rs \
    -o target/release/pipeglass-stream-fixture

pipeglass_path="target/release/pipeglass"
fixture_path="target/release/pipeglass-stream-fixture"
printf -v pipeglass_q '%q' "$pipeglass_path"
printf -v fixture_q '%q' "$fixture_path"

# All result files live below one `mktemp` directory.
# The trap removes that exact path and never touches a caller-supplied directory or broad glob.
benchmark_tmp="$(mktemp -d)"
trap 'rm -rf -- "$benchmark_tmp"' EXIT
case_labels=()
case_files=()
case_count=0

bench_bytes=$((bench_mib * 1024 * 1024))
slow_mib="$bench_mib"
if ((slow_mib > 8)); then
    slow_mib=8
fi
slow_bytes=$((slow_mib * 1024 * 1024))
stderr_mib="$bench_mib"
if ((stderr_mib > 64)); then
    stderr_mib=64
fi
stderr_bytes=$((stderr_mib * 1024 * 1024))

run_case() {
    local label="$1"
    local command_text="$2"
    local result_file="${benchmark_tmp}/case-${case_count}.tsv"
    local iteration

    echo "case: ${label}"
    local runner=(sh -c "$command_text")
    if [[ -n "$bench_cpu" ]]; then
        # Pinning the wrapper shell covers every descendant in both variants without rewriting either measured pipeline.
        runner=(taskset -c "$bench_cpu" sh -c "$command_text")
    fi

    printf 'command:'
    printf ' %q' "${runner[@]}"
    printf '\n'
    for ((iteration = 1; iteration <= bench_warmups; iteration++)); do
        # Warmups run the identical command but stay outside the statistical sample.
        "${runner[@]}"
    done
    for ((iteration = 1; iteration <= bench_runs; iteration++)); do
        /usr/bin/time -o "$result_file" -a -f '%e\t%U\t%S\t%M\t%c\t%w' \
            "${runner[@]}"
    done

    while IFS=$'\t' read -r elapsed user system rss involuntary voluntary; do
        printf 'raw\t%s\telapsed=%s user=%s sys=%s rss_kib=%s involuntary=%s voluntary=%s\n' \
            "$label" "$elapsed" "$user" "$system" "$rss" "$involuntary" "$voluntary"
    done < "$result_file"
    case_labels+=("$label")
    case_files+=("$result_file")
    case_count=$((case_count + 1))
}

run_edge_pair() {
    local edge_count="$1"
    local source_command="${fixture_q} produce --bytes ${bench_bytes} --chunk 65536"
    local native_command="$source_command"
    local pipeglass_command="${source_command} | ${pipeglass_q} --quiet -- cat"
    local stage

    # N logical edges require N+1 fixed pass-through stages.
    # Keeping the fixture outside both variants makes its deterministic generation cost identical.
    for ((stage = 0; stage <= edge_count; stage++)); do
        native_command+=" | cat"
        if ((stage > 0)); then
            pipeglass_command+=" ::: cat"
        fi
    done
    native_command+=" >/dev/null"
    pipeglass_command+=" >/dev/null"

    run_case "native fast edges=${edge_count}" "$native_command"
    run_case "pipeglass fast edges=${edge_count}" "$pipeglass_command"
}

echo "Pipeglass benchmark environment"
echo "  date_utc: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "  kernel: $(uname -sm)"
if [[ -r /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor ]]; then
    echo "  governor: $(< /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor)"
fi
echo "  rustc: $(rustc --version)"
echo "  cargo: $(cargo --version)"
echo "  pipeglass: $($pipeglass_path --version)"
echo "  data_mib: ${bench_mib}"
echo "  measured_runs: ${bench_runs}"
echo "  warmups: ${bench_warmups}"
echo "  pinned_cpu: ${bench_cpu:-none}"
echo "  timing_columns: elapsed_s user_s system_s max_rss_kib involuntary_cs voluntary_cs"

run_edge_pair 1
run_edge_pair 3
run_edge_pair 7

# Small writes expose wakeup and syscall overhead rather than bulk throughput.
small_source="${fixture_q} produce --bytes ${bench_bytes} --chunk 1024"
run_case "native chunks=1KiB edges=1" \
    "${small_source} | cat | cat >/dev/null"
run_case "pipeglass chunks=1KiB edges=1" \
    "${small_source} | ${pipeglass_q} --quiet -- cat ::: cat >/dev/null"

# A filter can change byte counts without losing data.
run_case "native transform ratio=0.25" \
    "${fixture_q} produce --bytes ${bench_bytes} | ${fixture_q} transform --write-ratio 0.25 | ${fixture_q} consume"
run_case "pipeglass transform ratio=0.25" \
    "${pipeglass_q} --quiet -- ${fixture_q} produce --bytes ${bench_bytes} ::: ${fixture_q} transform --write-ratio 0.25 ::: ${fixture_q} consume"

# Pace by total bytes so different read sizes do not change the target rate.
run_case "native paced consumer rate=64MiB/s" \
    "${fixture_q} produce --bytes ${slow_bytes} | ${fixture_q} consume --read-chunk 65536 --rate-bytes-per-second 64M"
run_case "pipeglass paced consumer rate=64MiB/s" \
    "${pipeglass_q} --quiet -- ${fixture_q} produce --bytes ${slow_bytes} ::: ${fixture_q} consume --read-chunk 65536 --rate-bytes-per-second 64M"

# A stalled consumer should leave the worker asleep until output is writable.
run_case "native consumer initially stalled" \
    "${fixture_q} produce --bytes ${slow_bytes} | ${fixture_q} consume --initial-delay-ms 500"
run_case "pipeglass consumer initially stalled" \
    "${pipeglass_q} --quiet -- ${fixture_q} produce --bytes ${slow_bytes} ::: ${fixture_q} consume --initial-delay-ms 500"

# Quiet and plain share the data plane but take different diagnostic paths.
run_case "pipeglass mode=plain" \
    "${small_source} | ${pipeglass_q} --plain -- cat ::: cat >/dev/null 2>/dev/null"

# Redirected plain stderr is inherited directly.
# This catches any accidental return of the userspace proxy and its per-chunk wakeup overhead.
run_case "native stderr=${stderr_mib}MiB" \
    "${fixture_q} stderr --bytes ${stderr_bytes} --chunk 65536 2>/dev/null | cat >/dev/null"
run_case "pipeglass plain stderr=${stderr_mib}MiB" \
    "${pipeglass_q} --plain -- ${fixture_q} stderr --bytes ${stderr_bytes} --chunk 65536 ::: cat >/dev/null 2>/dev/null"

if [[ -n "$explicit_buffer" ]]; then
    printf -v explicit_buffer_q '%q' "$explicit_buffer"
    run_case "pipeglass buffer=${explicit_buffer}" \
        "${small_source} | ${pipeglass_q} --quiet --buffer-size ${explicit_buffer_q} -- cat ::: cat >/dev/null"
fi

# util-linux `script` provides the PTY needed to measure the real animated path.
# Pipeline stdout is redirected inside the PTY, otherwise Pipeglass correctly chooses final-only rendering.
if command -v script >/dev/null 2>&1; then
    for refresh_hz in 5 10 30; do
        animated_command="${pipeglass_q} --refresh ${refresh_hz} -- ${fixture_q} produce --bytes ${slow_bytes} --chunk 16384 --delay-ms 1 ::: ${fixture_q} consume >/dev/null"
        printf -v animated_command_q '%q' "$animated_command"
        run_case "pipeglass animated refresh=${refresh_hz}Hz" \
            "script -qefc ${animated_command_q} /dev/null >/dev/null 2>/dev/null"
    done
else
    echo "note: util-linux script not found. Animated refresh cases skipped"
fi

echo
echo "Elapsed-time summary (seconds, lower is better)"
printf '%-38s %9s %9s %9s %9s\n' "case" "median" "min" "max" "mean"
for ((index = 0; index < ${#case_labels[@]}; index++)); do
    sort -n -k1,1 "${case_files[index]}" | awk -F '\t' -v label="${case_labels[index]}" '
        { values[NR] = $1; sum += $1 }
        END {
            if (NR % 2 == 1) median = values[(NR + 1) / 2]
            else median = (values[NR / 2] + values[NR / 2 + 1]) / 2
            printf "%-38s %9.3f %9.3f %9.3f %9.3f\n", label, median, values[1], values[NR], sum / NR
        }
    '
done

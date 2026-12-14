<h1 align="center">
  <img src="./docs/assets/pipeglass_logo.png#gh-light-mode-only" alt="Pipeglass" width="340">
  <img src="./docs/assets/pipeglass_dark.png#gh-dark-mode-only" alt="Pipeglass" width="340">
</h1>

<p align="center"><strong>See data flow through Unix pipelines in real time.</strong></p>

<p align="center"><code>Linux</code> · <code>splice(2)</code> · <code>epoll(7)</code> · <code>Rust 2024</code></p>

Watch throughput, backpressure and CPU usage on stderr while your data flows through stdout.

![Pipeglass showing throughput, upstream pressure and downstream starvation as data flows from seq through gzip to wc](./docs/assets/pipeglass_demo.gif)

```bash
pipeglass -- cat huge.json ::: jq -c '.items[]' ::: sort ::: gzip -1 > items.json.gz
```

## 📦 Install

Build from a local checkout on Linux with Rust 1.85 or newer.

```bash
cargo install --locked --path .
```

## ⚡ Use it

Separate commands with `:::`. Your shell handles quoting and redirection. Pipeglass passes the arguments directly to each program.

```bash
pipeglass -- cat access.log ::: grep ' 500 ' ::: sort ::: uniq -c
pipeglass -- terraform show -json plan.tfplan ::: jq '.resource_changes[]'
pipeglass -- find src -type f -print0 ::: xargs -0 -r cat ::: gzip -1 > source.gz
```

Use an explicit shell for functions, expansions or compound commands.

```bash
pipeglass -- sh -c 'cat "$SOURCE"' ::: jq '.items[]' ::: gzip > items.gz
```

## 📐 Reading the graph

```text
seq ━━━━ 38.5 MB/s ━━━━▶ gzip ━━━━ 10.4 MB/s ━━━━▶ wc
            pressure 94%              starved 22%
```

Here, `gzip` compresses the stream, so the two rates differ. The bars keep stage names aligned as the numbers change.

| Label | Meaning |
| --- | --- |
| Rate | Bytes per second on one connection, smoothed with a 600 ms half-life |
| Pressure | Time the relay had data ready but could not write downstream |
| Starved | Time the relay observed both pipes empty while waiting for input |
| CPU | One busy core is 100%. Multithreaded stages can exceed it |
| Buffer | Queued bytes as a fraction of actual pipe capacity |
| Peak | Highest rate over a completed window of at least one second |

A byte counts when the downstream pipe accepts it. If the same byte crosses three connections, it contributes three bytes to the total relayed. A starvation label describes what the relay observed, not how long a process spent in `read(2)`. See [Metrics](docs/metrics.md) for sampling limits and formulas.

## 🧭 Command line

```text
pipeglass [OPTIONS] -- STAGE ::: STAGE [::: STAGE...]
```

| Option | Behavior |
| --- | --- |
| `--plain` | Print one status line without a graph or ANSI sequences |
| `--quiet` | Suppress Pipeglass output, but not child stderr or fatal errors |
| `--live` | Force animated rendering even when stdout is attached to a terminal |
| `--json <PATH>` | Write a versioned execution report |
| `--trace <PATH>` | Write 1 Hz NDJSON flow trace snapshots (and a final snapshot) |
| `--refresh <HZ>` | Set live refresh above 0 and up to 60 Hz. Defaults to 10 Hz |
| `--buffer-size <N>` | Set edge capacity in bytes, binary units (`K`, `M`, `G`) or `auto` |
| `--separator <TOKEN>` | Override the stage separator token (default `:::`) |
| `--observe-input` | Instrument external stdin as an observed edge |
| `--observe-output` | Instrument external stdout as an observed edge |
| `--no-color` | Disable color without disabling live redraw |
| `--no-pipefail` | Return the final stage status instead of pipefail-style status |

Use `-h` or `--help` for help and `-V` or `--version` for the version.

## 🖥️ Terminal and exit status

By default, the graph animates when stderr is a terminal and stdout is redirected. Use `--live` to allow animation with terminal stdout. Redirected stderr and `TERM=dumb` disable terminal controls. A nonempty `NO_COLOR` disables color. Pipeglass forwards child stderr unchanged.

The default exit status is the rightmost nonzero stage status, or zero if all stages succeed. A signal maps to 128 plus its number. An early reader exit can cause an upstream `SIGPIPE`, for example with `yes ::: head`. Use `--no-pipefail` to follow the last stage instead.

## 🧾 Reports

```bash
pipeglass --json run.json --trace flow.ndjson -- cat input.bin ::: sha256sum
```

The [JSON report](docs/report-schema.md) records each stage and connection, including exact byte counts, timing, exit status and resource usage. The trace records snapshots once per second and at completion. Use separate files for these outputs. Reports can contain sensitive arguments and child diagnostics.

## 📊 Performance and limits

Pipeglass uses `splice(2)` between kernel pipes, with one worker per connection. Each connection adds a scheduling step. The default buffer target is the capacity of one ordinary pipe split across the pair. An explicit size must match the total the kernel grants.

In the [reference benchmark](docs/performance.md), a CPU-heavy transform took 0.96 s with Pipeglass and 0.95 s without it. Seven pass-through connections took 0.17 s and 0.09 s respectively. The difference depends on how much work each stage does.

- Internal transfers stay in the kernel. External observation can fall back to bounded copying when an endpoint rejects `splice`.
- With `--observe-output`, a slow reader or an inherited open writer can delay completion after the last stage exits.
- A blocked terminal can delay supervision while independent workers continue transferring data.
- Live CPU includes descendants in a confirmed delegated cgroup. Otherwise it covers the direct process via `/proc`. Final `wait4` totals can include children it waited for.
- Cleanup covers direct children and members of the owned job group. A descendant that detaches can escape that boundary.

## 🧪 Development

See [Contributing](CONTRIBUTING.md) for local checks and [Architecture](docs/architecture.md) for process and descriptor ownership.

Pipeglass 0.1.0 is a Linux pre-release under the [MIT license](LICENSE).

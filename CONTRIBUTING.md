# Contributing to Pipeglass

Bug reports and focused changes are welcome. Open an issue before proposing a large feature or adding a dependency.

## Bug reports

Include the Pipeglass version, Linux kernel version, a minimal command and the expected and actual results. For display issues, include the terminal width and whether stdout or stderr was redirected.

Use sample data. Check commands, reports and terminal recordings for private paths, credentials and child diagnostics before sharing them.

## Pull requests

1. Fork the repository and create a branch for one change.
2. Keep the relay small and preserve Unix pipe behavior. Explain any tradeoff that affects buffering, CPU use or signal handling.
3. Comment on ownership and timing decisions that are hard to infer from the code.
4. Run the checks below on Linux.
5. Extend an existing test when it covers the same behavior. For changes to data integrity, EOF, cancellation or terminal cleanup, include a regression test or a reproducible integration check.
6. Describe the problem, your change and how you verified it.

## Local checks

Pipeglass supports Rust 1.85 and newer. Use the latest stable toolchain for formatting and Clippy.

```bash
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
```

For performance changes, compare the same workload before and after the change using [the benchmark protocol](docs/performance.md).

Run `scripts/record-demo.sh` to preview a live pipeline. Pass an output path to save an asciinema cast.

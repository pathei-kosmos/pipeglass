#!/usr/bin/env bash
#
# Run the demo in a terminal or save it as an asciinema cast.

set -euo pipefail

if (($# > 1)); then
    echo "usage: scripts/record-demo.sh [OUTPUT.cast]" >&2
    exit 2
fi

cargo build --locked --release
mkdir -p target/release
rustc --edition=2024 -O -D warnings fixtures/stream-fixture/main.rs \
    -o target/release/pipeglass-stream-fixture

# The fixture selects its role by basename. Keep local paths out of the recording.
demo_dir="$(mktemp -d)"
trap 'rm -rf -- "$demo_dir"' EXIT
for stage in generate transform consume; do
    ln -s "$PWD/target/release/pipeglass-stream-fixture" "$demo_dir/$stage"
done
export PATH="$demo_dir:$PATH"
demo_command="target/release/pipeglass -- generate --bytes 32M --chunk 32768 --delay-ms 1 ::: transform --write-ratio 0.5 --delay-ms 1 ::: consume --read-chunk 32768 --initial-delay-ms 150 --delay-ms 1 >/dev/null"

if (($# == 0)); then
    sh -c "$demo_command"
    exit 0
fi

output_path="$1"
if [[ -e "$output_path" ]]; then
    echo "refusing to overwrite existing recording: $output_path" >&2
    exit 2
fi
if ! command -v asciinema >/dev/null 2>&1; then
    echo "asciinema is required when OUTPUT.cast is provided" >&2
    exit 2
fi

asciinema rec -c "$demo_command" "$output_path"

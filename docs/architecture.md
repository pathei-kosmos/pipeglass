# Architecture

Pipeglass runs as one Linux executable. The supervisor owns the signal mask, the pipeline's standard streams and any terminal lines it draws. A control loop handles processes and diagnostics while one worker per connection moves data.

## Launch and ownership

The CLI splits OS arguments at the exact separator token, which defaults to `:::`. Arguments stay in their original byte representation through exec. The supervisor validates output destinations and prepares any reports before starting commands.

The supervisor creates the pipes with `O_CLOEXEC` and starts every child before creating worker threads. Only the endpoints needed for a stage move into its standard streams. The supervisor releases its copies of inherited stdin and stdout so they cannot delay EOF or suppress `EPIPE`.

```text
producer stdout  ->  ingress pipe  ->  splice  ->  egress pipe  ->  consumer stdin
                        read end       worker       write end
```

An internal worker owns the ingress read end and the egress write end. Only those ends use nonblocking mode. Each child retains ordinary blocking pipe semantics. The Linux module adopts newly created descriptors as `OwnedFd` and takes borrowed descriptors for synchronous calls.

With `--observe-input` or `--observe-output`, a single pipe connects the stage to a worker that also owns a duplicate of the external descriptor. One stage is enough in this mode. If an external endpoint rejects `splice` with `EINVAL`, the worker uses a fixed 64 KiB buffer and retries partial writes. The worker counts only bytes accepted by the destination.

## Capacity

An ordinary shell uses one pipe per connection. Pipeglass queries a temporary pipe with `F_GETPIPE_SZ` to determine the default total capacity. It splits that target across each internal pair and assigns the full target to each external boundary pipe.

Linux can round a resize request or reject it. After `F_SETPIPE_SZ`, Pipeglass checks the actual capacity. Automatic sizing accepts a different total and reports the adjustment. Explicit sizing fails before spawn if the total differs from the request. Even with matching capacity, an extra relay changes scheduling and when a writer blocks.

## Worker readiness

Each worker waits in level-triggered `ppoll` with a cancellation eventfd. It watches ingress for input and keeps a pipe destination registered for closure even when no write is pending. That lets a reader close before the producer's first write.

On input readiness the worker calls `splice` until it reaches EOF, an error, 32 calls or 8 MiB. The dispatch limit gives cancellation and sampling a chance to run during sustained traffic. Linux schedules workers independently.

On `EAGAIN`, the worker checks the ingress pipe with `FIONREAD`. If data remains, it waits for output space with `POLLOUT` and omits ingress from the poll set. A closed producer can leave `POLLHUP` continuously ready, so polling ingress during backpressure would spin. When ingress is empty the worker waits for input again. The [metrics guide](metrics.md) explains how these transitions contribute to pressure and starvation.

| Final state | Trigger and cleanup |
| --- | --- |
| `producer_eof` | All remaining input has drained. Closing the egress writer delivers EOF. |
| `consumer_closed` | The destination closed or returned `EPIPE`. Closing ingress first restores upstream `SIGPIPE` or `EPIPE`. |
| `cancelled` | A shutdown request, another failure or an expired drain deadline stopped the relay. |
| `failed` | A relay operation failed unexpectedly. The supervisor cancels the other workers and cleans up the job. |

Workers publish fixed-size snapshots and notify the reactor on completion. Joining each worker yields its final counters in pipeline order. An unexpected cancellation makes supervision fail even if all stages returned zero.

## Process groups and signals

With terminal stdin, stages retain the job group assigned by the shell so foreground reads work. Otherwise the first stage leads a separate group and later stages join it. If the supervisor shares a group led by another process, it targets known roots to avoid signalling unrelated processes.

The supervisor ignores `SIGPIPE` and makes children waitable even if the caller ignored `SIGCHLD`. It blocks handled signals before spawning. The child hook restores the inherited mask and `SIGCHLD` disposition and resets `SIGPIPE` to its default. When cgroup delegation is available, the hook attempts to place each root in its stage cgroup.

For a separate job group the hook requests `PR_SET_PDEATHSIG` with `SIGTERM`. It checks the parent PID after registration to catch an exit between fork and registration. A child may block, handle or ignore that signal.

The reactor uses `epoll` to watch pidfds, `signalfd`, a monotonic `timerfd`, worker notifications and captured stderr. If pidfds are unavailable, `SIGCHLD` and timer events trigger non-reaping `waitid` checks. Roots remain unreaped through the final CPU sample to prevent PID reuse. The supervisor collects status and resource usage with `wait4`.

- `SIGWINCH` updates the terminal width.
- `SIGTSTP` releases the display before stopping the supervisor. `SIGCONT` resumes rendering.
- `SIGINT`, `SIGTERM`, `SIGHUP` and `SIGQUIT` start shutdown. A second request or a two-second timeout escalates to `SIGKILL`.
- After escalation, a 250 ms deadline bounds the wait for unresolved relays. The original termination signal determines the exit status.

On normal completion the reactor waits for roots and workers separately. Internal and input relays get a 250 ms grace period after all roots exit in case a detached process kept a descriptor open. The output relay waits for EOF or reader closure while the reactor continues servicing signals. An inherited output writer can keep this wait open. The supervisor cannot guarantee cleanup of descendants that leave its group.

A startup guard terminates and reaps any stages started before a later launch failure. Descriptor owners close their endpoints on drop.

## Terminal and stderr

The renderer computes cell positions before applying ANSI styles. Stage and edge offsets anchor annotations even when executable names repeat. A stable viewport keeps the relevant connections visible on narrow terminals. The display owns at most two lines and never uses an alternate screen.

Only animation requires intercepting each child's stderr. On other runs children inherit stderr directly. In animated mode the reactor clears the graph, writes child bytes unchanged and redraws after a complete line. A partial line suspends the redraw. Writes to `/dev/tty` bypass this mechanism.

A dispatch reads at most 16 chunks or 256 KiB from one stage. A reactor turn handles at most 32 chunks or 512 KiB across all stages. The supervisor retains up to 8 KiB per stage for failure details. At shutdown it drains up to the current pipe capacity per stage, capped at 2 MiB. A blocked terminal can delay control events without blocking unrelated relay workers.

The terminal guard restores the cursor explicitly while termination signals remain blocked and attempts restoration on drop. With inherited stderr, a leading newline separates the final diagnostic from a possible partial child line. Explicit `--plain` prints only the status line. The renderer escapes or removes terminal controls from generated diagnostics.

## Reports and exit status

Pipeglass checks for aliases between the JSON and trace destinations before starting stages. It restricts regular trace files to their owner before truncating them. A temporary JSON file in the destination directory is synced and renamed atomically. A failure before rename removes the temporary file.

The [report schema](report-schema.md) describes JSON v2 and NDJSON trace v1. A relay failure can still produce a report with partial counters and a structured supervisor error. A failed report or trace write makes the command fail.

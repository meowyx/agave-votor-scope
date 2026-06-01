# Notes

Background that would otherwise clutter the source. The README is the overview;
this is the reasoning behind the numbers and the design decisions.

## Votor budget

The budget the harness measures against, from Alpenglow v1.1 (Section 2,
Definition 17, Table 10). The paper uses two delay symbols, and conflating them
gives the wrong timeout:

- `delta` (lowercase) = the actual network message delay, "about 80 ms". One
  voting round = one delta. Drives common-case finalization. delta << Delta.
- `Delta` (uppercase) = the conservative worst-case bound, "Delta ~ 400 ms", used
  to size timeouts. The block time `Delta_block` is also 400 ms (Table 10), so
  Delta and Delta_block coincide numerically but are different quantities.

Constants, in `src/votor.rs`:

| const | value | meaning |
|---|---|---|
| DELTA_MS | 80 | one round = one network delay; the per-batch yardstick |
| DELTA_BOUND_MS | 400 | conservative network bound, for timeouts |
| DELTA_BLOCK_MS | 400 | block time / per-slot production budget (Table 10) |
| DELTA_TIMEOUT_MS | 3 * Delta = 1200 | 1 Delta to observe certs + 2 Delta for Rotor (Def 17) |
| TIMEOUT_FIRST_SLOT_MS | Delta_timeout + Delta_block = 1600 | first-slot skip deadline |
| FINALIZE_FAST_MS | 80 | one round at >= 80% stake |
| FINALIZE_SLOW_MS | 160 | two rounds at >= 60% stake |

The trap: `Delta_timeout` is `3 * Delta` (the 400 ms bound), not `3 * delta` (the
80 ms delay). Block production (banking_stage's job) is judged against `Delta_block`
(400 ms); the smaller per-batch yardstick is one round (80 ms).

## The three jitter signatures (Part B lab)

Each mode reproduces one cause of task jitter so its tokio-console signature can be
learned against the clean baseline.

- **cpu** (oversubscribe with hog tasks): a batch is runnable but waits for a free
  thread. Console: pipeline workers show high *scheduled* (ready, waiting) and low
  *busy* (poll), while the cpu-hog-* tasks take the busy time. Metric:
  scheduling-delay tail blows up, execute flat.
- **io** (a blocking call inside async): a worker calls `std::thread::sleep`
  instead of `tokio::time::sleep`, blocking its whole runtime thread. Console: one
  task with an abnormally long single *busy* poll, co-located tasks starved.
  Metric: execute-time tail jumps on stalled batches.
- **alloc** (allocator pressure): a worker allocates and frees a large buffer per
  batch. Console: *busy* spikes that aren't logic, correlated with allocation size.
  Metric: execute-time rises with size-dependent tail spikes.

## Design decisions

- **Why a Tokio model for the lab.** tokio-console only sees Tokio tasks. The real
  banking_stage runs its workers on OS threads + crossbeam, invisible to the
  console. The lab swaps that for Tokio tasks + mpsc so the console can observe it;
  the topology (producer -> scheduler -> N workers -> collector) mirrors
  banking_stage.
- **"Execution" is real CPU work, not sleep.** A sleep looks idle to the runtime;
  real hashing shows as busy/poll time, which is what we study. `hash_rounds` sizes
  it; `black_box` keeps the optimizer from eliding it.
- **Shutdown is channel-close propagation.** The producer stops after `duration`
  and drops its sender; that closes the scheduler input, which drops the worker
  senders, which ends the workers, which closes the collector. No flags, no shared
  shutdown state.

## The Agave exposure (per-phase harness)

The `Consumer`/`Committer` modules and the `execute_and_commit_timings` field are
private, and no feature flag exposes them, so reading `LeaderExecuteAndCommitTimings`
from an outside crate needs four visibility-only lines in the Agave checkout:

```
mod committer;                  ->  pub mod committer;
mod consumer;                   ->  pub mod consumer;
mod leader_slot_timing_metrics; ->  pub mod leader_slot_timing_metrics;
pub(crate) execute_and_commit_timings  ->  pub execute_and_commit_timings
```

No logic, no new dependencies. Revert with `git -C ../agave checkout
core/src/banking_stage.rs core/src/banking_stage/consumer.rs`, after which the
per-phase test stops compiling, which is the intended boundary. The send-to-commit
harness needs none of this.

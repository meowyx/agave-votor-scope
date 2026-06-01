# agave-votor-scope

I pulled Votor's per-round timing budget out of the Alpenglow paper and built a
harness that measures Agave's real `banking_stage` against it, then used
tokio-console to see what task jitter actually looks like.

It comes in two parts. Why it is split is a deliberate design decision, covered
under [My approach](#my-approach).

## The problem

Extract the timing budget Votor actually requires from the paper, build something
that measures the real `banking_stage` against it, and diagnose where the jitter
comes from (CPU scheduling, I/O stalls, allocator pauses) using tokio-console,
without falling back to printf.

## What you need to know first

- **banking_stage**: where a leader actually builds a block. It takes in
  transactions and produces entries, on the TPU side of the validator.
- **Consumer**: the inner part of banking_stage that does the per-batch work (load
  and execute through the SVM, record to PoH, then commit). The per-phase numbers
  come straight out of here.
- **Votor**: Alpenglow's voting engine. What matters here is that a block has to be
  produced fast enough for Votor to vote on it within the slot, which is what the
  budget below pins down.

## The Votor budget

From Alpenglow v1.1 (Section 2, Definition 17, Table 10). The thing that trips
people up, and tripped me on the first pass, is that the paper uses two different
delay symbols:

- **delta** (lowercase): the actual network delay, "about 80 ms". One voting round
  is one delta.
- **Delta** (uppercase): the conservative worst-case bound, "Delta ~ 400 ms", used
  to size timeouts.

They are different quantities, and the timeout is built on the big one:

| symbol | value | meaning |
|---|---|---|
| delta | ~80 ms | one round (network delay); the per-batch yardstick |
| Delta | ~400 ms | worst-case bound, used for timeouts |
| Delta_block | 400 ms | block time, the per-slot production budget |
| Delta_timeout | 3 * Delta = 1200 ms | skip-vote timeout |
| Timeout(first slot) | 1600 ms | Delta_timeout + Delta_block |

The trap: `Delta_timeout` is `3 * Delta` (the 400 ms bound), not `3 * delta` (the
80 ms delay). I had it as `3 * delta` at first, which gives a far too small
timeout. Block production is judged against `Delta_block` (400 ms); the smaller
per-batch yardstick is one round (80 ms). The constants live in `src/votor.rs` and
the harness prints them at startup.

## My approach

The brief asks for two things that cannot live in the same program: use
tokio-console, and observe the real `banking_stage`. tokio-console only sees Tokio
async tasks, but the real `banking_stage` runs its workers on OS threads with
crossbeam channels, so if you point the console at it you see nothing useful. So I
split the work:

**Part A: the real banking_stage** (`banking-jitter/`). Wall-clock timing of the
actual Agave code. Two harnesses:
- `measure_banking_stage_slot_timing`: a full `BankingStage` (4 workers), 10
  single-transfer batches, timing each send to committed-entry.
- `measure_banking_stage_phase_timing`: the real `Consumer`/`Committer` directly,
  reading Agave's own `LeaderExecuteAndCommitTimings` per batch to split the time
  into load_execute / freeze_lock / record / commit.

**Part B: a tokio-console lab** (`src/`). A small Tokio pipeline shaped like
banking_stage (producer to scheduler to workers to collector) where the console
actually works. I inject CPU / I/O / allocator jitter one at a time and learn each
one's signature. It is a model, so the numbers are illustrative, but it is the only
place tokio-console can do the cause-diagnosis the brief wants.


## Running it

Part A needs an Agave checkout next to this repo (at `../agave`):
```bash
cd banking-jitter
cargo test -- --nocapture
```

Part B has no special setup:
```bash
cargo run -- --jitter cpu     # or io, alloc, or nothing for the baseline
# attach tokio-console in a second terminal (start the run first)
```

## Results

### Part A, send to commit
```
[iter 0] send to commit: 10 ms   (cold start)
[iter 1] send to commit:  1 ms
 ...
[iter 9] send to commit:  1 ms

min 1  mean 2  max 10  jitter 9 ms   (all pass vs Delta_block 400 ms)
```

### Part A, per-phase (microseconds)
One run; the cold-start magnitude moves run to run, the shape does not:
```
  phase          min    mean     max  jitter
  load_execute      30     53    231    201
  freeze_lock        0      0      0      0
  record             7     11     48     41
  commit             9     12     19     10

  steady-state total (iters 1+): 52 us = 0.013% of Delta_block (400 ms)
```

### Part B, tokio-console signatures
One 60s run per mode (~30k batches), default settings:

| mode | sched delay p99 | execute p50 | execute tail (p999/max) | reading |
|---|---|---|---|---|
| none | 0.06 ms | 2.78 ms | 3.2 / 7.5 ms | baseline |
| cpu | 6.1 ms | 2.94 ms | 3.1 / 4.2 ms | scheduling delay up, work flat: ready but not running |
| io | 15.5 ms | 2.91 ms | 15.6 / 18.1 ms | both tails jump: a blocking call freezes a thread |
| alloc | 0.05 ms (max 10.2) | 3.45 ms | 4.8 / 10.7 ms | execute median up: real busy work |

## What I found

- The real stage only stalls once, on the very first transaction. iter 0 pays a
  one-time warm-up (first program load, cold caches, the allocator growing for the
  first time); from iter 1 it holds at ~1-2 ms.

- The per-phase split shows which phase that lands in: almost all of it is
  **load_execute** (231 us on iter 0 against ~30 us once warm), the SVM running the
  transaction, with a small bump in record. freeze_lock is 0 and commit stays flat.
  So the warm-up is execution, not record or commit. Worth flagging: in my numbers
  commit does **not** spike, which is exactly the kind of thing the per-phase view
  is there to settle.

- Once warm, the Consumer's phases sum to about **52 us**, roughly 0.01% of the
  400 ms budget. End to end through the full stage it is ~1-2 ms warm and ~10 ms on
  the cold first transaction, but the per-phase split shows almost none of that
  10 ms is execution (~0.3 ms cold); the rest is pipeline and the test's 1 ms
  polling. Either way it sits far inside Votor's deadline.

- Part B covers the other half of the question, not how much but what kind. Each
  cause has a distinct tokio-console shape: CPU contention is scheduling delay with
  flat execute (ready, no free thread); the blocking I/O call is one long busy poll
  that stalls its neighbours; allocator churn is execute time rising with buffer
  size. That is the read you would actually run on a live stall.

## Limitations

- One transfer at a time, so there is no real batching and no account-conflict
  scheduling, which is exactly where contention would show up under load.
- The per-phase harness runs a single `Consumer` by itself, not the multi-worker
  scheduler the real banking_stage runs.
- That harness only builds with the four Agave visibility lines applied; against a
  clean Agave it will not compile, which is the intended line: it is the one part
  reaching into internals.
- Part B is a Tokio model rather than OS threads, so its absolute times are not
  meaningful on their own. The shapes are the point.

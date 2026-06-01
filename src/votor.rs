//! Votor per-round timing budget: the yardstick every latency is measured
//! against. Derivation and sources in docs/notes.md.

/// One voting round = one network delay ("about 80 ms"). Per-batch yardstick.
pub const DELTA_MS: u64 = 80;

/// Conservative worst-case network bound, used to size timeouts (~400 ms).
pub const DELTA_BOUND_MS: u64 = 400;

/// Block time / per-slot production budget (Table 10), what banking_stage is
/// judged against.
pub const DELTA_BLOCK_MS: u64 = 400;

/// 3*Delta (Definition 17): 1 Delta to observe certs + 2 Delta for Rotor. Note
/// this is 3*Delta (the 400 ms bound), not 3*delta (the 80 ms delay).
pub const DELTA_TIMEOUT_MS: u64 = 3 * DELTA_BOUND_MS;

/// First-slot skip deadline: Delta_timeout + Delta_block.
pub const TIMEOUT_FIRST_SLOT_MS: u64 = DELTA_TIMEOUT_MS + DELTA_BLOCK_MS;

/// Fast finalization: one round at >= 80% stake.
pub const FINALIZE_FAST_MS: u64 = DELTA_MS;

/// Slow finalization: two rounds at >= 60% stake.
pub const FINALIZE_SLOW_MS: u64 = 2 * DELTA_MS;

/// The budget formatted for the run banner.
pub fn budget_banner() -> String {
    format!(
        "Votor budget from Alpenglow v1.1 Section 2 (delta = {DELTA_MS} ms, Delta = {DELTA_BOUND_MS} ms):\n  \
         round (delta)             = {DELTA_MS} ms    <- per-batch yardstick (one network delay)\n  \
         finalize fast (1 round)   = {FINALIZE_FAST_MS} ms    (>= 80% stake)\n  \
         finalize slow (2 rounds)  = {FINALIZE_SLOW_MS} ms   (>= 60% stake)\n  \
         block time (Delta_block)  = {DELTA_BLOCK_MS} ms   <- block-production budget per slot\n  \
         Delta_timeout = 3*Delta   = {DELTA_TIMEOUT_MS} ms  (1D observe certs + 2D Rotor)\n  \
         Timeout(first slot)       = {TIMEOUT_FIRST_SLOT_MS} ms  (Delta_timeout + 1*Delta_block; skip deadline)"
    )
}

//! Synthetic workload: the transactions the pipeline pushes, and the simulated
//! per-batch execute cost (real hashing standing in for SVM execution). See
//! docs/notes.md for why real work and not sleep.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::time::Instant;

/// Mirrors banking_stage's `TARGET_NUM_TRANSACTIONS_PER_BATCH`.
pub const TARGET_NUM_TRANSACTIONS_PER_BATCH: usize = 64;

#[derive(Clone)]
pub struct Transaction {
    pub payload: [u8; 32],
}

/// A batch, stamped with the moment it entered the pipeline (the start of its
/// end-to-end latency clock).
pub struct Batch {
    pub txs: Vec<Transaction>,
    pub created_at: Instant,
}

/// Build a batch of `size` deterministic transactions (no RNG, so runs repeat).
pub fn generate_batch(batch_id: u64, size: usize) -> Batch {
    let mut txs = Vec::with_capacity(size);
    for i in 0..size {
        let mut payload = [0u8; 32];
        let seed = batch_id.wrapping_mul(1_000_003).wrapping_add(i as u64);
        payload[..8].copy_from_slice(&seed.to_le_bytes());
        txs.push(Transaction { payload });
    }
    Batch {
        txs,
        created_at: Instant::now(),
    }
}

/// "Execute" a batch: hash every transaction `rounds` times, the stand-in for SVM
/// execution cost. Returns a checksum so the work can't be optimized away.
pub fn execute_batch(batch: &Batch, rounds: u32) -> u64 {
    let mut total: u64 = 0;
    for tx in &batch.txs {
        total = total.wrapping_add(execute_tx(&tx.payload, rounds));
    }
    std::hint::black_box(total)
}

fn execute_tx(payload: &[u8; 32], rounds: u32) -> u64 {
    let mut acc: u64 = 0xcbf2_9ce4_8422_2325;
    for _ in 0..rounds {
        let mut hasher = DefaultHasher::new();
        payload.hash(&mut hasher);
        // chain on acc so each round depends on the last
        acc.hash(&mut hasher);
        acc = acc.wrapping_add(hasher.finish());
    }
    acc
}

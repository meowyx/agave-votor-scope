//! Jitter injectors: each mode reproduces one cause of task jitter (CPU
//! scheduling, I/O stall, allocator pressure). Signatures in docs/notes.md.

use clap::ValueEnum;
use tokio::task::{Builder, JoinHandle};

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum JitterMode {
    /// No jitter: the clean baseline.
    None,
    /// Oversubscribe the runtime with busy hog tasks.
    Cpu,
    /// A blocking `std::thread::sleep` inside the async worker.
    Io,
    /// Churn a large buffer per batch.
    Alloc,
}

/// Allocate, fill, and drop a large buffer: a full malloc/memset/free cycle. The
/// fill forces real pages rather than a lazy reservation.
pub fn alloc_churn(bytes: usize) {
    if bytes == 0 {
        return;
    }
    let buf = vec![0xa5u8; bytes];
    std::hint::black_box(buf.as_ptr());
}

/// Spawn `n` CPU hog tasks that contend for runtime threads with the pipeline.
/// `n` should exceed the core count to oversubscribe. Abort the handles when done.
pub fn spawn_cpu_hogs(n: usize) -> Vec<JoinHandle<()>> {
    (0..n)
        .map(|i| {
            Builder::new()
                .name(&format!("cpu-hog-{i}"))
                .spawn(hog())
                .expect("spawn cpu hog")
        })
        .collect()
}

async fn hog() {
    // ~1 ms of serially-dependent work per burst, then yield: contention, not
    // total starvation (a non-yielding hog would stall the timer driver).
    const HOG_BURST: u64 = 1_000_000;
    let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
    loop {
        for _ in 0..HOG_BURST {
            x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        }
        std::hint::black_box(x);
        tokio::task::yield_now().await;
    }
}

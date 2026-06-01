//! The pipeline: producer -> scheduler -> N workers -> collector, over Tokio
//! tasks + mpsc channels so tokio-console can observe it (the real banking_stage
//! uses OS threads + crossbeam, which the console can't see). Tasks are named for
//! the console. Shutdown is channel-close propagation: the producer stops after
//! `duration` and drops its sender, and each stage ends as its input closes. See
//! docs/notes.md.

use crate::jitter::{self, JitterMode};
use crate::metrics::Summary;
use crate::workload::{self, Batch};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::task::Builder;

/// Run configuration, built from the CLI.
pub struct Config {
    pub workers: usize,
    pub batch_size: usize,
    pub batch_interval: Duration,
    pub duration: Duration,
    pub hash_rounds: u32,
    pub jitter: JitterMode,
    pub hogs: usize,
    pub io_stall: Duration,
    pub alloc_bytes: usize,
}

/// The slice of config a worker needs, copied into each worker task.
#[derive(Clone, Copy)]
struct WorkerCfg {
    hash_rounds: u32,
    jitter: JitterMode,
    io_stall: Duration,
    alloc_bytes: usize,
}

/// A batch handed to a worker, stamped when the scheduler dispatched it. The gap
/// to when the worker starts is the scheduling delay.
struct Dispatched {
    batch: Batch,
    enqueued_at: Instant,
}

/// What a worker reports back per batch: four timestamps, four phases.
struct Finished {
    created_at: Instant,
    enqueued_at: Instant,
    started_at: Instant,
    finished_at: Instant,
}

/// Build the pipeline, run it for `cfg.duration`, and return the summary once
/// every batch has drained.
pub async fn run(cfg: Config) -> Summary {
    // Inject jitter before the pipeline starts so it contends from the first
    // batch. Cpu spawns oversubscribing hog tasks; Io/Alloc act inside the worker.
    let injectors = match cfg.jitter {
        JitterMode::Cpu => jitter::spawn_cpu_hogs(cfg.hogs),
        JitterMode::None | JitterMode::Io | JitterMode::Alloc => Vec::new(),
    };

    // collector first: it owns the receiving end of the finished channel.
    let (fin_tx, fin_rx) = mpsc::channel::<Finished>(4096);
    let collector = Builder::new()
        .name("collector")
        .spawn(collect(fin_rx))
        .expect("spawn collector");

    let wcfg = WorkerCfg {
        hash_rounds: cfg.hash_rounds,
        jitter: cfg.jitter,
        io_stall: cfg.io_stall,
        alloc_bytes: cfg.alloc_bytes,
    };

    // one channel per worker; the scheduler round-robins across them.
    let mut worker_handles = Vec::with_capacity(cfg.workers);
    let mut worker_txs = Vec::with_capacity(cfg.workers);
    for i in 0..cfg.workers {
        let (w_tx, w_rx) = mpsc::channel::<Dispatched>(256);
        worker_txs.push(w_tx);
        let fin_tx = fin_tx.clone();
        let handle = Builder::new()
            .name(&format!("worker-{i}"))
            .spawn(worker(w_rx, fin_tx, wcfg))
            .expect("spawn worker");
        worker_handles.push(handle);
    }
    // Drop our finished-sender so the collector closes once the workers finish.
    drop(fin_tx);

    let (sch_tx, sch_rx) = mpsc::channel::<Batch>(1024);
    let scheduler = Builder::new()
        .name("scheduler")
        .spawn(schedule(sch_rx, worker_txs))
        .expect("spawn scheduler");

    let producer = Builder::new()
        .name("producer")
        .spawn(produce(
            sch_tx,
            cfg.batch_size,
            cfg.batch_interval,
            cfg.duration,
        ))
        .expect("spawn producer");

    // Join in shutdown order; each await completing closes the next stage's input.
    producer.await.expect("producer panicked");
    scheduler.await.expect("scheduler panicked");
    for handle in worker_handles {
        handle.await.expect("worker panicked");
    }
    let summary = collector.await.expect("collector panicked");

    for handle in &injectors {
        handle.abort();
    }
    summary
}

/// Emit one batch per tick until `duration` elapses, then return. Models steady
/// network ingress.
async fn produce(tx: mpsc::Sender<Batch>, batch_size: usize, interval: Duration, duration: Duration) {
    let mut ticker = tokio::time::interval(interval);
    let deadline = tokio::time::Instant::now() + duration;
    let mut id = 0u64;
    loop {
        let tick = ticker.tick().await;
        if tick >= deadline {
            break;
        }
        let batch = workload::generate_batch(id, batch_size);
        if tx.send(batch).await.is_err() {
            break; // scheduler gone
        }
        id += 1;
    }
}

/// Round-robin batches across worker channels. Real banking_stage is
/// account-conflict-aware here; we keep it simple (the jitter we study is
/// runtime-level).
async fn schedule(mut rx: mpsc::Receiver<Batch>, worker_txs: Vec<mpsc::Sender<Dispatched>>) {
    let n = worker_txs.len();
    let mut next = 0usize;
    while let Some(batch) = rx.recv().await {
        let dispatched = Dispatched {
            batch,
            enqueued_at: Instant::now(),
        };
        if worker_txs[next].send(dispatched).await.is_err() {
            break; // worker gone
        }
        next = (next + 1) % n;
    }
}

/// Execute a batch plus any in-worker jitter (Io/Alloc), then report timings. The
/// jitter lands between started_at and finished_at, so it shows in execute time.
async fn worker(mut rx: mpsc::Receiver<Dispatched>, fin_tx: mpsc::Sender<Finished>, wcfg: WorkerCfg) {
    const IO_STALL_EVERY: u64 = 8;
    let mut count: u64 = 0;

    while let Some(dispatched) = rx.recv().await {
        let started_at = Instant::now();
        let _checksum = workload::execute_batch(&dispatched.batch, wcfg.hash_rounds);

        match wcfg.jitter {
            JitterMode::Io => {
                // blocking sleep on the async worker, on purpose: it blocks the
                // whole runtime thread (the right call is tokio::time::sleep).
                if count % IO_STALL_EVERY == 0 {
                    std::thread::sleep(wcfg.io_stall);
                }
            }
            JitterMode::Alloc => jitter::alloc_churn(wcfg.alloc_bytes),
            JitterMode::None | JitterMode::Cpu => {}
        }

        let finished_at = Instant::now();
        let finished = Finished {
            created_at: dispatched.batch.created_at,
            enqueued_at: dispatched.enqueued_at,
            started_at,
            finished_at,
        };
        if fin_tx.send(finished).await.is_err() {
            break; // collector gone
        }
        count += 1;
    }
}

/// Drain finished reports into the summary until every worker has gone.
async fn collect(mut rx: mpsc::Receiver<Finished>) -> Summary {
    let mut summary = Summary::new();
    while let Some(f) = rx.recv().await {
        let e2e = f.finished_at.duration_since(f.created_at);
        let sched = f.started_at.duration_since(f.enqueued_at);
        let exec = f.finished_at.duration_since(f.started_at);
        summary.record(e2e, sched, exec);
    }
    summary
}

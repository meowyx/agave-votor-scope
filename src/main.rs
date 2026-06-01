//! agave-votor-scope: a Tokio harness modeled on Agave's banking_stage, used to
//! study task jitter (CPU scheduling vs I/O stall vs allocator pause) under
//! Votor's per-round timing budget, observed through tokio-console.

mod jitter;
mod metrics;
mod pipeline;
mod votor;
mod workload;

use clap::Parser;
use jitter::JitterMode;
use std::time::Duration;

#[derive(Parser)]
#[command(name = "agave-votor-scope", about = "Tokio banking_stage jitter harness")]
struct Args {
    /// Number of worker tasks (mirrors banking_stage DEFAULT_NUM_WORKERS).
    #[arg(long, default_value_t = 4)]
    workers: usize,

    /// Transactions per batch (mirrors TARGET_NUM_TRANSACTIONS_PER_BATCH).
    #[arg(long, default_value_t = workload::TARGET_NUM_TRANSACTIONS_PER_BATCH)]
    batch_size: usize,

    /// Producer cadence in ms. Kept under capacity so jitter shows as a per-batch
    /// tail, not runaway queueing.
    #[arg(long, default_value_t = 2)]
    batch_interval_ms: u64,

    /// How long the producer runs, in seconds.
    #[arg(long, default_value_t = 10)]
    duration_secs: u64,

    /// Simulated execute cost: hash rounds per transaction.
    #[arg(long, default_value_t = 200)]
    hash_rounds: u32,

    /// Which jitter to inject (none = baseline).
    #[arg(long, value_enum, default_value = "none")]
    jitter: JitterMode,

    /// CPU hog tasks for `--jitter cpu`.
    #[arg(long, default_value_t = 8)]
    hogs: usize,

    /// Tokio runtime worker threads. Kept small (default 4) so `--jitter cpu`
    /// oversubscribes regardless of host core count.
    #[arg(long, default_value_t = 4)]
    runtime_threads: usize,

    /// Blocking-sleep duration in ms for `--jitter io` (fires every 8th batch).
    #[arg(long, default_value_t = 10)]
    io_stall_ms: u64,

    /// Buffer size in MB churned per batch for `--jitter alloc`.
    #[arg(long, default_value_t = 64)]
    alloc_mb: usize,
}

fn main() {
    let args = Args::parse();

    // Must run before any task is spawned so the console sees them all.
    console_subscriber::init();

    // Pin the worker-thread count so `--jitter cpu` oversubscribes predictably.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(args.runtime_threads)
        .enable_all()
        .build()
        .expect("build tokio runtime");

    runtime.block_on(run_harness(args));
}

async fn run_harness(args: Args) {
    let cfg = pipeline::Config {
        workers: args.workers,
        batch_size: args.batch_size,
        batch_interval: Duration::from_millis(args.batch_interval_ms),
        duration: Duration::from_secs(args.duration_secs),
        hash_rounds: args.hash_rounds,
        jitter: args.jitter,
        hogs: args.hogs,
        io_stall: Duration::from_millis(args.io_stall_ms),
        alloc_bytes: args.alloc_mb * 1024 * 1024,
    };

    let mode = match args.jitter {
        JitterMode::None => "none (baseline)".to_string(),
        JitterMode::Cpu => format!("cpu scheduling ({} hogs)", args.hogs),
        JitterMode::Io => format!("i/o stall ({}ms blocking sleep, every 8th batch)", args.io_stall_ms),
        JitterMode::Alloc => format!("allocator churn ({} MB per batch)", args.alloc_mb),
    };
    println!("agave-votor-scope: run with jitter = {mode}");
    println!(
        "runtime_threads={} workers={} batch_size={} interval={}ms duration={}s hash_rounds={}",
        args.runtime_threads,
        args.workers,
        args.batch_size,
        args.batch_interval_ms,
        args.duration_secs,
        args.hash_rounds
    );
    println!("Attach `tokio-console` in another terminal to watch the tasks.");
    println!();
    println!("{}", votor::budget_banner());
    println!();

    let summary = pipeline::run(cfg).await;
    summary.print();
}

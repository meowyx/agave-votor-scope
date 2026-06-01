//! Latency recording and the end-of-run summary: three HDR histograms (end-to-end,
//! scheduling delay, execute time), all in microseconds. HDR gives cheap, accurate
//! tail percentiles, which is where jitter lives.

use crate::votor;
use hdrhistogram::Histogram;
use std::time::Duration;

pub struct Summary {
    e2e: Histogram<u64>,
    sched: Histogram<u64>,
    exec: Histogram<u64>,
}

impl Summary {
    pub fn new() -> Self {
        // 3 significant figures; these auto-resize, so outliers are fine.
        Self {
            e2e: Histogram::new(3).expect("histogram"),
            sched: Histogram::new(3).expect("histogram"),
            exec: Histogram::new(3).expect("histogram"),
        }
    }

    pub fn record(&mut self, e2e: Duration, sched: Duration, exec: Duration) {
        let _ = self.e2e.record(e2e.as_micros() as u64);
        let _ = self.sched.record(sched.as_micros() as u64);
        let _ = self.exec.record(exec.as_micros() as u64);
    }

    pub fn print(&self) {
        let n = self.e2e.len();
        if n == 0 {
            println!("no batches recorded.");
            return;
        }

        println!("=== baseline results ({n} batches) ===");
        println!();
        println!("end-to-end latency  (batch created -> finished):");
        Self::line(&self.e2e);
        println!();
        println!("scheduling delay    (ready in queue -> started running):");
        Self::line(&self.sched);
        println!();
        println!("execute time        (CPU work per batch):");
        Self::line(&self.exec);
        println!();

        let p99_ms = Self::ms(self.e2e.value_at_quantile(0.99));
        let max_ms = Self::ms(self.e2e.max());
        let delta = votor::DELTA_MS as f64;
        let block = votor::DELTA_BLOCK_MS as f64;

        println!(
            "Votor budget: round (delta) = {delta:.0} ms, slot (Delta_block) = {block:.0} ms"
        );
        println!("  p99 {p99_ms:.2} ms = {:.1}% of a round", 100.0 * p99_ms / delta);
        println!("  max {max_ms:.2} ms = {:.1}% of a round", 100.0 * max_ms / delta);

        if max_ms < delta {
            println!("baseline OK: worst batch is inside one Votor round.");
        } else if max_ms < block {
            println!("baseline WARN: worst batch exceeds a round but is under the slot budget.");
        } else {
            println!("baseline FAIL: worst batch exceeds the slot budget (Delta_block).");
        }
    }

    fn line(h: &Histogram<u64>) {
        println!(
            "  p50 {:.3}  p99 {:.3}  p999 {:.3}  max {:.3}  mean {:.3}  (ms)",
            Self::ms(h.value_at_quantile(0.50)),
            Self::ms(h.value_at_quantile(0.99)),
            Self::ms(h.value_at_quantile(0.999)),
            Self::ms(h.max()),
            h.mean() / 1000.0,
        );
    }

    fn ms(us: u64) -> f64 {
        us as f64 / 1000.0
    }
}

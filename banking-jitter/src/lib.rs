//! banking-jitter (Part A): drive the real Agave banking_stage and time it against
//! the Votor budget. Two harnesses:
//!
//!   - measure_banking_stage_slot_timing: a full BankingStage; send-to-commit
//!     latency for 10 single-transfer batches.
//!   - measure_banking_stage_phase_timing: the real Consumer/Committer directly,
//!     reading LeaderExecuteAndCommitTimings (load_execute / freeze_lock / record /
//!     commit) per batch to localize where the cold start lands.
//!
//! Both follow Agave's own tests (test_banking_stage_entries_only_central_scheduler,
//! execute_transactions_for_test). The per-phase harness needs four visibility
//! lines opened in the agave checkout; see the README and docs/notes.md.
//!
//! Run: cargo test -p banking-jitter -- --nocapture

#[cfg(test)]
mod tests {
    use {
        agave_banking_stage_ingress_types::BankingPacketBatch,
        crossbeam_channel::unbounded,
        solana_core::{
            banking_stage::{
                BankingStage, transaction_scheduler::scheduler_controller::SchedulerConfig,
            },
            banking_trace::{BankingTracer, Channels},
            validator::{BlockProductionMethod, SchedulerPacing},
        },
        solana_entry::entry_or_marker::EntryOrMarker,
        solana_ledger::{
            blockstore::Blockstore,
            genesis_utils::{
                GenesisConfigInfo, bootstrap_validator_stake_lamports,
                create_genesis_config_with_leader,
            },
            get_tmp_ledger_path_auto_delete,
        },
        solana_perf::packet::to_packet_batches,
        solana_poh::poh_recorder::create_test_recorder,
        solana_runtime::bank::Bank,
        solana_system_transaction as system_transaction,
        std::{
            num::NonZeroUsize,
            sync::{Arc, atomic::Ordering},
            thread::sleep,
            time::{Duration, Instant},
        },
        tokio::sync::mpsc,
    };

    // Votor budget (Alpenglow v1.1 Section 2): banking_stage is judged against
    // Delta_block. Full derivation in docs/notes.md.
    const VOTOR_DELTA_MS: u64 = 80;
    const VOTOR_DELTA_BLOCK_MS: u64 = 400;
    const VOTOR_TIMEOUT_FIRST_SLOT_MS: u64 = 3 * VOTOR_DELTA_BLOCK_MS + VOTOR_DELTA_BLOCK_MS; // 1600

    const N_ITERATIONS: usize = 10;

    // Agave's pub(crate) test helper, reimplemented: stretch the slot
    // (ticks_per_slot * 1024) so it doesn't end across N sends.
    fn create_slow_genesis_config(lamports: u64) -> GenesisConfigInfo {
        let validator_pubkey = solana_pubkey::new_rand();
        let mut info = create_genesis_config_with_leader(
            lamports,
            &validator_pubkey,
            bootstrap_validator_stake_lamports(),
        );
        info.genesis_config.ticks_per_slot *= 1024;
        info
    }

    fn stats(vals: &[u64]) -> (u64, u64, u64) {
        let min = *vals.iter().min().unwrap_or(&0);
        let max = *vals.iter().max().unwrap_or(&0);
        let mean = if vals.is_empty() {
            0
        } else {
            vals.iter().sum::<u64>() / vals.len() as u64
        };
        (min, mean, max)
    }

    /// Push N single-transfer batches through a real BankingStage and time each
    /// send -> committed-entry, then report min/mean/max/jitter vs the Votor budget.
    #[test]
    fn measure_banking_stage_slot_timing() {
        agave_logger::setup();

        // genesis + bank
        let GenesisConfigInfo {
            genesis_config,
            mint_keypair,
            ..
        } = create_slow_genesis_config(1_000_000_000);
        let (bank, bank_forks) = Bank::new_with_bank_forks_for_tests(&genesis_config);
        let start_hash = bank.last_blockhash();

        // banking tracer channels
        let banking_tracer = BankingTracer::new_disabled();
        let Channels {
            non_vote_sender,
            non_vote_receiver,
            tpu_vote_sender,
            tpu_vote_receiver,
            gossip_vote_sender,
            gossip_vote_receiver,
        } = banking_tracer.create_channels();

        // blockstore + PoH recorder/service (yields the entry receiver)
        let ledger_path = get_tmp_ledger_path_auto_delete!();
        let blockstore = Arc::new(Blockstore::open(ledger_path.path()).expect("open blockstore"));
        let (exit, poh_recorder, _poh_controller, transaction_recorder, poh_service, entry_receiver) =
            create_test_recorder(bank, blockstore, None, None);

        let (replay_vote_sender, _replay_vote_receiver) = unbounded();

        // the real BankingStage (4 workers, pacing disabled)
        let banking_stage = BankingStage::new_num_threads(
            BlockProductionMethod::CentralSchedulerGreedy,
            poh_recorder.clone(),
            transaction_recorder,
            non_vote_receiver,
            tpu_vote_receiver,
            gossip_vote_receiver,
            mpsc::channel(1).1, // banking-control receiver, unused
            NonZeroUsize::new(4).unwrap(),
            SchedulerConfig {
                scheduler_pacing: SchedulerPacing::Disabled,
            },
            None,
            replay_vote_sender,
            None,
            bank_forks,
            None,
            Arc::default(),
        );

        // send a transfer, poll the entry receiver until it commits
        let mut latencies_ms: Vec<u64> = Vec::with_capacity(N_ITERATIONS);
        for i in 0..N_ITERATIONS {
            // distinct recipient so each tx has a distinct signature (else dedup)
            let to = solana_pubkey::new_rand();
            let tx = system_transaction::transfer(&mint_keypair, &to, 1, start_hash);
            let packet_batches = to_packet_batches(&[tx], 1);

            let t0 = Instant::now();
            non_vote_sender
                .send(BankingPacketBatch::new(packet_batches))
                .unwrap();

            let elapsed_ms = loop {
                if let Ok((_bank, (EntryOrMarker::Entry(entry), _))) = entry_receiver.try_recv() {
                    if !entry.transactions.is_empty() {
                        break t0.elapsed().as_millis() as u64;
                    }
                }
                sleep(Duration::from_millis(1));
            };

            eprintln!("[iter {i:>2}] send to commit: {elapsed_ms:>4} ms");
            latencies_ms.push(elapsed_ms);
        }

        // teardown (close inputs, join, stop PoH)
        drop(non_vote_sender);
        drop(tpu_vote_sender);
        drop(gossip_vote_sender);
        banking_stage.join().unwrap();
        exit.store(true, Ordering::Relaxed);
        poh_service.join().unwrap();
        drop(poh_recorder);
        for (_bank, (eom, _)) in entry_receiver.iter() {
            let _ = eom.unwrap_entry();
        }

        let (min, mean, max) = stats(&latencies_ms);
        let jitter = max - min;
        println!("\nBanking Jitter Report ({N_ITERATIONS} runs)\n");
        println!("send to committed entry (ms):");
        println!("  min {min}  mean {mean}  max {max}  jitter {jitter}\n");
        println!("Votor budget (Alpenglow v1.1 Section 2):");
        println!("  one round (delta)        = {VOTOR_DELTA_MS} ms");
        println!("  block time (Delta_block) = {VOTOR_DELTA_BLOCK_MS} ms  <- banking-stage budget");
        println!("  Timeout(first slot)      = {VOTOR_TIMEOUT_FIRST_SLOT_MS} ms  (consensus deadline)");
        println!(
            "  mean vs Delta_block: {}",
            if mean <= VOTOR_DELTA_BLOCK_MS {
                "PASS"
            } else {
                "OVER"
            }
        );
        println!(
            "  max  vs Delta_block: {}",
            if max <= VOTOR_DELTA_BLOCK_MS {
                "PASS"
            } else {
                "OVER"
            }
        );

        assert_eq!(latencies_ms.len(), N_ITERATIONS);
        assert!(latencies_ms.iter().all(|&ms| ms > 0));
    }

    /// Push N single-transfer batches through the real Consumer/Committer and read
    /// Agave's LeaderExecuteAndCommitTimings per batch (load_execute / freeze_lock /
    /// record / commit), localizing where the per-slot time goes. Mirrors Agave's
    /// `execute_transactions_for_test`; needs the four agave visibility lines (see
    /// README).
    #[test]
    fn measure_banking_stage_phase_timing() {
        use solana_core::banking_stage::{committer::Committer, consumer::Consumer};
        use solana_poh::{
            record_channels::record_channels, transaction_recorder::TransactionRecorder,
        };
        use solana_runtime_transaction::runtime_transaction::RuntimeTransaction;

        agave_logger::setup();

        // genesis + bank (as above)
        let GenesisConfigInfo {
            genesis_config,
            mint_keypair,
            ..
        } = create_slow_genesis_config(1_000_000_000);
        let (bank, _bank_forks) = Bank::new_with_bank_forks_for_tests(&genesis_config);
        let start_hash = bank.last_blockhash();

        // record channel + recorder + consumer. record_channels(false) + restart
        // accepts records without a live PoH service, so the call commits in place.
        let (record_sender, mut record_receiver) = record_channels(false);
        let recorder = TransactionRecorder::new(record_sender);
        record_receiver.restart(bank.bank_id());
        let (replay_vote_sender, _replay_vote_receiver) = unbounded();
        let committer = Committer::new(None, replay_vote_sender, None);
        let consumer = Consumer::new(committer, recorder, None);

        // per-phase timing for each single-transfer batch
        let mut load_execute = Vec::with_capacity(N_ITERATIONS);
        let mut freeze_lock = Vec::with_capacity(N_ITERATIONS);
        let mut record = Vec::with_capacity(N_ITERATIONS);
        let mut commit = Vec::with_capacity(N_ITERATIONS);

        for i in 0..N_ITERATIONS {
            // distinct recipient per tx
            let to = solana_pubkey::new_rand();
            let tx = system_transaction::transfer(&mint_keypair, &to, 1, start_hash);
            let sanitized = vec![RuntimeTransaction::from_transaction_for_tests(tx)];

            let out = consumer.process_and_record_transactions(&bank, &sanitized);
            let exec = out.execute_and_commit_transactions_output;
            assert!(
                exec.commit_transactions_result.is_ok(),
                "iter {i}: transaction did not commit; phase timings would be meaningless"
            );
            let t = exec.execute_and_commit_timings;

            eprintln!(
                "[iter {i:>2}]  load_execute={:>6}us  freeze_lock={:>4}us  record={:>4}us  commit={:>5}us",
                t.load_execute_us, t.freeze_lock_us, t.record_us, t.commit_us
            );
            load_execute.push(t.load_execute_us);
            freeze_lock.push(t.freeze_lock_us);
            record.push(t.record_us);
            commit.push(t.commit_us);
        }

        println!("\nPer-phase banking timing ({N_ITERATIONS} runs), microseconds:\n");
        println!("  phase          min    mean     max  jitter");
        for (name, vals) in [
            ("load_execute", &load_execute),
            ("freeze_lock", &freeze_lock),
            ("record", &record),
            ("commit", &commit),
        ] {
            let (min, mean, max) = stats(vals);
            println!("  {name:<13} {min:>6} {mean:>6} {max:>6} {:>6}", max - min);
        }

        // steady-state total skips iter 0 (cold start)
        let steady_total_us: u64 = (1..N_ITERATIONS)
            .map(|i| load_execute[i] + freeze_lock[i] + record[i] + commit[i])
            .sum::<u64>()
            / (N_ITERATIONS as u64 - 1);
        let budget_us = VOTOR_DELTA_BLOCK_MS * 1000;
        println!(
            "\n  steady-state total (iters 1+): {steady_total_us} us = {:.3}% of Delta_block ({VOTOR_DELTA_BLOCK_MS} ms)",
            steady_total_us as f64 * 100.0 / budget_us as f64,
        );

        assert_eq!(load_execute.len(), N_ITERATIONS);
    }
}

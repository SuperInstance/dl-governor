//! A narrated, offline run of the governor's policy.
//!
//! Run with: `cargo run --example basic_queue`
//!
//! No network: a stub `Fetcher` "downloads" by writing known bytes,
//! so what you are watching is the *policy* — ordering, hash gate,
//! ledger, stop rule — which is the product. Swap the stub for
//! `Governor::new` and the same queue runs over real HTTP(S).
//!
//! The story: three jobs are queued out of order. The governor runs
//! them smallest-first. The middle job's bytes do not match its
//! expected sha256, so it is quarantined (not deleted, not retried)
//! and the queue stops before the largest job — exactly what the
//! fleet's bash governor does on a bad model-weight download.

use dl_governor::{sha256_hex_bytes, Fetcher, FetchReport, Governor, Job, Policy};
use std::path::Path;

struct StubFetcher;
impl Fetcher for StubFetcher {
    fn fetch(&mut self, job: &Job, dest: &Path) -> Result<FetchReport, String> {
        // Honest jobs serve exactly their declared size in `p` bytes;
        // the "corrupt" job serves the right length in `t` bytes,
        // which will fail its hash gate.
        let n = job.expected_size.unwrap_or(0) as usize;
        let data = vec![if job.id == "corrupt" { b't' } else { b'p' }; n];
        std::fs::write(dest, &data).map_err(|e| e.to_string())?;
        Ok(FetchReport { start_bytes: 0, end_bytes: data.len() as u64, discarded_bytes: 0 })
    }
}

fn main() -> std::io::Result<()> {
    let dir = std::env::temp_dir().join("dl-governor-example");
    let _ = std::fs::remove_dir_all(&dir);
    let state = dir.join("state");
    let policy = Policy { backoff: std::time::Duration::ZERO, ..Policy::default() };
    let mut gov = Governor::with_fetcher(state.clone(), policy, StubFetcher);

    let good_hash = |n: usize| sha256_hex_bytes(&vec![b'p'; n]);
    gov.add_job(
        Job::new("largest", "http://example.invalid/big", dir.join("big.bin"))
            .expected_size(300)
            .sha256(good_hash(300)),
    );
    gov.add_job(
        Job::new("corrupt", "http://example.invalid/mid", dir.join("mid.bin"))
            .expected_size(200)
            .sha256(good_hash(200)),
    );
    gov.add_job(
        Job::new("smallest", "http://example.invalid/small", dir.join("small.bin"))
            .expected_size(100)
            .sha256(good_hash(100)),
    );

    let report = gov.run_all()?;
    for (id, outcome) in &report.outcomes {
        println!("{id}: {outcome:?}");
    }
    println!("stopped at: {:?}", report.stopped_at);
    println!("\n--- waste-ledger.jsonl ---");
    print!("{}", std::fs::read_to_string(state.join("waste-ledger.jsonl"))?);
    println!("--- STATUS.md ---");
    print!("{}", std::fs::read_to_string(state.join("STATUS.md"))?);
    Ok(())
}

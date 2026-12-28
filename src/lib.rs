//! dl-governor — the *download* governor. (Not `constraint-governor`,
//! which allocates constrained resources, and not `escrow-governor`,
//! which rebalances escrowed rights: this one governs downloads.)
//!
//! The policy of the fleet's download governor, as a Rust library:
//!
//! * **Serial queue, one download at a time, smallest-to-largest.**
//!   Parallel downloads on a shared pipe don't share speed, they share
//!   time-to-usable: everything arrives late. Each job here races
//!   start-to-finish and becomes usable the moment it lands; the
//!   biggest jobs go last. Jobs of unknown size go after all sized
//!   jobs.
//! * **Hash-gate before DONE.** A job counts as done only when the
//!   file's sha256 matches the expected hash (when one is supplied).
//!   A mismatch is quarantined under a `.bad-*` name — never deleted,
//!   never retried silently — and stops the queue.
//! * **Waste ledger.** Every attempt appends a JSON line recording
//!   bytes at start, bytes at end, and bytes kept, plus the running
//!   total of wasted (downloaded-then-discarded) bytes.
//! * **Attempts cap, then STOP.** A job gets `max_attempts_per_day`
//!   attempts per day (default 3, persisted across runs). Past the
//!   cap the queue stops and `STATUS.md` in the state directory says
//!   why. It never just tries "one more time".
//! * **Courtesy rate cap.** Transfers are throttled to
//!   `courtesy_rate_bps` (default ≈ 2.6 MB/s, the bash governor's
//!   `2600k` on a ~26 Mb/s house pipe) — never the whole pipe.
//!
//! Non-goals (binding): no parallel fetch, no resume across hosts,
//! no auth flows. Plain HTTP(S) + hash gate + ledger + stop rule.
//!
//! # Example
//!
//! ```
//! use dl_governor::{Fetcher, FetchReport, Governor, Job, Policy};
//! use std::path::Path;
//!
//! // A stand-in transport (tests and offline runs); real code uses
//! // Governor::new, which fetches over HTTP(S) via ureq.
//! struct Stub;
//! impl Fetcher for Stub {
//!     fn fetch(&mut self, job: &Job, dest: &Path) -> Result<FetchReport, String> {
//!         std::fs::write(dest, b"payload").map_err(|e| e.to_string())?;
//!         Ok(FetchReport { start_bytes: 0, end_bytes: 7, discarded_bytes: 0 })
//!     }
//! }
//!
//! let dir = std::env::temp_dir().join(format!("dl-governor-doctest-{}", std::process::id()));
//! let mut gov = Governor::with_fetcher(dir.clone(), Policy::default(), Stub);
//! // sha256 of "payload"
//! let job = Job::new("demo", "http://127.0.0.1/payload", dir.join("out.bin"))
//!     .sha256("239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5");
//! assert!(gov.run_job(&job).unwrap().is_done());
//! ```

use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};

/// One queued download.
#[derive(Debug, Clone)]
pub struct Job {
    /// Stable id; used in the ledger, the status file, and the
    /// per-day attempt counter file name.
    pub id: String,
    /// Plain HTTP(S) URL. No auth flows (non-goal).
    pub url: String,
    /// Where the finished file lands.
    pub dest: PathBuf,
    /// Expected total size in bytes, if known. Drives the
    /// smallest-first ordering (unknown = last) and the
    /// complete-bytes check.
    pub expected_size: Option<u64>,
    /// Expected sha256, lowercase hex, if the job is hash-gated.
    pub sha256: Option<String>,
}

impl Job {
    pub fn new(id: impl Into<String>, url: impl Into<String>, dest: PathBuf) -> Self {
        Job { id: id.into(), url: url.into(), dest, expected_size: None, sha256: None }
    }
    pub fn expected_size(mut self, n: u64) -> Self {
        self.expected_size = Some(n);
        self
    }
    pub fn sha256(mut self, hex: impl Into<String>) -> Self {
        self.sha256 = Some(hex.into().to_lowercase());
        self
    }
}

/// The policy knobs. Defaults are the fleet's: 3 attempts/day,
/// ≈2.6 MB/s courtesy cap, 300 s backoff between attempts.
#[derive(Debug, Clone)]
pub struct Policy {
    pub max_attempts_per_day: u32,
    pub courtesy_rate_bps: u64,
    pub backoff: Duration,
}

impl Default for Policy {
    fn default() -> Self {
        Policy {
            max_attempts_per_day: 3,
            courtesy_rate_bps: 2_600_000,
            backoff: Duration::from_secs(300),
        }
    }
}

/// What one fetch attempt did, in bytes.
#[derive(Debug, Clone, Copy)]
pub struct FetchReport {
    /// Bytes already at the destination when the attempt started.
    pub start_bytes: u64,
    /// Bytes at the destination when the attempt ended.
    pub end_bytes: u64,
    /// Bytes downloaded in earlier attempts that this attempt threw
    /// away (e.g. the server ignored a Range resume and restarted).
    pub discarded_bytes: u64,
}

/// The transport seam. The policy is the product; the transport is
/// replaceable. Implement this to fetch from somewhere else, or to
/// test without a network.
pub trait Fetcher {
    /// Download `job.url` to `dest`, resuming from bytes already at
    /// `dest` when the source allows it (same host only). On error,
    /// leave whatever partial bytes landed in place — partials are
    /// never deleted by the governor.
    fn fetch(&mut self, job: &Job, dest: &Path) -> Result<FetchReport, String>;
}

/// The default transport: plain HTTP(S) via ureq, Range resume
/// against the same host, throttled to the courtesy rate.
pub struct HttpFetcher {
    rate_bps: u64,
}

impl HttpFetcher {
    pub fn new(rate_bps: u64) -> Self {
        HttpFetcher { rate_bps }
    }
}

struct Throttle {
    rate_bps: u64,
    start: Instant,
    written: u64,
}

impl Throttle {
    fn new(rate_bps: u64) -> Self {
        Throttle { rate_bps, start: Instant::now(), written: 0 }
    }
    fn account(&mut self, n: u64) {
        if self.rate_bps == 0 {
            return;
        }
        self.written += n;
        let due = Duration::from_secs_f64(self.written as f64 / self.rate_bps as f64);
        let elapsed = self.start.elapsed();
        if due > elapsed {
            std::thread::sleep(due - elapsed);
        }
    }
}

impl Fetcher for HttpFetcher {
    fn fetch(&mut self, job: &Job, dest: &Path) -> Result<FetchReport, String> {
        let start_bytes = file_size(dest);
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
        let mut req = ureq::get(&job.url);
        if start_bytes > 0 {
            req = req.set("Range", &format!("bytes={start_bytes}-"));
        }
        let resp = req.call().map_err(|e| e.to_string())?;
        let status = resp.status();
        let (mut file, mut discarded) = match (status, start_bytes) {
            (206, n) if n > 0 => (
                OpenOptions::new().append(true).open(dest).map_err(|e| e.to_string())?,
                0,
            ),
            (200, _) => (
                OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(dest)
                    .map_err(|e| e.to_string())?,
                start_bytes, // a restart discards the earlier partial
            ),
            _ => return Err(format!("unexpected HTTP status {status}")),
        };
        let mut reader = resp.into_reader();
        let mut throttle = Throttle::new(self.rate_bps);
        let mut buf = [0u8; 64 * 1024];
        loop {
            let n = reader.read(&mut buf).map_err(|e| e.to_string())?;
            if n == 0 {
                break;
            }
            file.write_all(&buf[..n]).map_err(|e| e.to_string())?;
            throttle.account(n as u64);
        }
        file.flush().map_err(|e| e.to_string())?;
        if discarded > 0 && status == 200 {
            // bytes were re-downloaded from zero; the old partial is waste
        } else {
            discarded = 0;
        }
        Ok(FetchReport { start_bytes, end_bytes: file_size(dest), discarded_bytes: discarded })
    }
}

/// How a job ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobOutcome {
    Done,
    /// The queue stops. The string is the reason, and it is also
    /// written to STATUS.md.
    Blocked(String),
}

impl JobOutcome {
    pub fn is_done(&self) -> bool {
        matches!(self, JobOutcome::Done)
    }
}

/// The result of running a whole queue.
#[derive(Debug, Clone)]
pub struct RunReport {
    /// (job id, outcome) in execution order. Stops at the first
    /// `Blocked`; jobs after it do not appear.
    pub outcomes: Vec<(String, JobOutcome)>,
    /// The job that stopped the queue, if any.
    pub stopped_at: Option<String>,
}

/// The governor: a serial queue plus the state directory holding
/// `waste-ledger.jsonl`, `STATUS.md`, `waste-total`, and the per-day
/// attempt counters — the same artefacts the bash governor keeps.
pub struct Governor<F: Fetcher = HttpFetcher> {
    state_dir: PathBuf,
    policy: Policy,
    fetcher: F,
    queue: Vec<Job>,
}

impl Governor<HttpFetcher> {
    pub fn new(state_dir: PathBuf, policy: Policy) -> Self {
        let fetcher = HttpFetcher::new(policy.courtesy_rate_bps);
        Governor::with_fetcher(state_dir, policy, fetcher)
    }
}

impl<F: Fetcher> Governor<F> {
    pub fn with_fetcher(state_dir: PathBuf, policy: Policy, fetcher: F) -> Self {
        Governor { state_dir, policy, fetcher, queue: Vec::new() }
    }

    pub fn add_job(&mut self, job: Job) {
        self.queue.push(job);
    }

    /// The execution order for `jobs`: smallest expected size first,
    /// unknown sizes last, stable for ties. This ordering *is* the
    /// doctrine — parallel downloads share time-to-usable, so each
    /// job races alone and the biggest go last.
    pub fn plan(jobs: &[Job]) -> Vec<Job> {
        let mut ordered: Vec<Job> = jobs.to_vec();
        ordered.sort_by_key(|j| j.expected_size.unwrap_or(u64::MAX));
        ordered
    }

    /// Run the queue serially, smallest-first. Stops at the first
    /// blocked job, like the bash governor's `|| return 2`.
    pub fn run_all(&mut self) -> std::io::Result<RunReport> {
        let jobs = Self::plan(&self.queue.clone());
        let mut report = RunReport { outcomes: Vec::new(), stopped_at: None };
        for job in &jobs {
            let outcome = self.run_job(job)?;
            let blocked = matches!(outcome, JobOutcome::Blocked(_));
            report.outcomes.push((job.id.clone(), outcome));
            if blocked {
                report.stopped_at = Some(job.id.clone());
                break;
            }
        }
        if report.stopped_at.is_none() {
            self.write_status("queue complete", &jobs, None)?;
        }
        Ok(report)
    }

    /// Run one job under the policy: attempt-cap check, fetch,
    /// ledger, hash gate. Retries a failed attempt (after
    /// `policy.backoff`) until the daily cap; the attempt that would
    /// exceed the cap is refused without fetching.
    pub fn run_job(&mut self, job: &Job) -> std::io::Result<JobOutcome> {
        fs::create_dir_all(&self.state_dir)?;
        loop {
            let used = self.attempts_today(&job.id)?;
            if used >= self.policy.max_attempts_per_day {
                let reason = format!(
                    "attempt budget {}/day exhausted — queue stopped",
                    self.policy.max_attempts_per_day
                );
                self.write_status(
                    &format!("BLOCKED on {}", job.id),
                    std::slice::from_ref(job),
                    Some(&reason),
                )?;
                return Ok(JobOutcome::Blocked(reason));
            }
            let attempt = used + 1;
            self.set_attempts(&job.id, attempt)?;
            let start = file_size(&job.dest);
            match self.fetcher.fetch(job, &job.dest) {
                Ok(rep) => {
                    if rep.discarded_bytes > 0 {
                        self.add_waste(rep.discarded_bytes)?;
                    }
                    let complete = job.expected_size.map_or(true, |t| rep.end_bytes >= t);
                    if !complete {
                        self.ledger(job, attempt, rep.start_bytes, rep.end_bytes, "stalled-or-failed")?;
                        self.backoff();
                        continue;
                    }
                    if let Some(want) = &job.sha256 {
                        let got = sha256_hex(&job.dest)?;
                        if got != *want {
                            let size = file_size(&job.dest);
                            self.add_waste(size)?;
                            let quarantine =
                                PathBuf::from(format!("{}.bad-{}", job.dest.display(), unix_secs()));
                            fs::rename(&job.dest, &quarantine)?;
                            self.ledger(job, attempt, 0, 0, "sha-mismatch-quarantined")?;
                            let reason = format!(
                                "sha256 MISMATCH — file quarantined as {}, NOT retried",
                                quarantine.display()
                            );
                            self.write_status(
                                &format!("BLOCKED on {}", job.id),
                                std::slice::from_ref(job),
                                Some(&reason),
                            )?;
                            return Ok(JobOutcome::Blocked(reason));
                        }
                    }
                    let _ = start;
                    self.ledger(job, attempt, rep.start_bytes, rep.end_bytes, "done")?;
                    self.write_status(&job.id, std::slice::from_ref(job), None)?;
                    return Ok(JobOutcome::Done);
                }
                Err(_e) => {
                    let end = file_size(&job.dest);
                    self.ledger(job, attempt, start, end, "stalled-or-failed")?;
                    self.backoff();
                    continue;
                }
            }
        }
    }

    fn backoff(&self) {
        if !self.policy.backoff.is_zero() {
            std::thread::sleep(self.policy.backoff);
        }
    }

    fn attempts_path(&self, job_id: &str) -> PathBuf {
        self.state_dir.join(format!("attempts-{job_id}-{}", today()))
    }

    fn attempts_today(&self, job_id: &str) -> std::io::Result<u32> {
        match fs::read_to_string(self.attempts_path(job_id)) {
            Ok(s) => Ok(s.trim().parse().unwrap_or(0)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(0),
            Err(e) => Err(e),
        }
    }

    fn set_attempts(&self, job_id: &str, n: u32) -> std::io::Result<()> {
        fs::write(self.attempts_path(job_id), n.to_string())
    }

    fn add_waste(&self, bytes: u64) -> std::io::Result<()> {
        let path = self.state_dir.join("waste-total");
        let cur: u64 = fs::read_to_string(&path)
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(0);
        fs::write(path, (cur + bytes).to_string())
    }

    /// Total wasted bytes (downloaded, then discarded — including
    /// quarantined files), as recorded in the state directory.
    pub fn waste_total(&self) -> u64 {
        fs::read_to_string(self.state_dir.join("waste-total"))
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(0)
    }

    fn ledger(&self, job: &Job, attempt: u32, start: u64, end: u64, result: &str) -> std::io::Result<()> {
        let kept = end as i64 - start as i64;
        let line = format!(
            "{{\"ts\":{},\"job\":\"{}\",\"attempt\":{},\"start_bytes\":{},\"end_bytes\":{},\"kept_delta\":{},\"result\":\"{}\"}}\n",
            unix_secs(),
            job.id.replace('\\', "\\\\").replace('"', "\\\""),
            attempt,
            start,
            end,
            kept,
            result
        );
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.state_dir.join("waste-ledger.jsonl"))?;
        f.write_all(line.as_bytes())
    }

    fn write_status(&self, current: &str, jobs: &[Job], stop_reason: Option<&str>) -> std::io::Result<()> {
        let mut out = String::new();
        out.push_str("# Download Governor — status\n\n");
        out.push_str(&format!("Now running: **{current}**\n\n"));
        if let Some(r) = stop_reason {
            out.push_str(&format!("**STOPPED: {r}**\n\n"));
        }
        out.push_str("| Job | Total bytes | Attempts today |\n|-----|-------------|------------------|\n");
        for j in jobs {
            let total = j.expected_size.map(|n| n.to_string()).unwrap_or_else(|| "-".into());
            out.push_str(&format!("| {} | {} | {} |\n", j.id, total, self.attempts_today(&j.id)?));
        }
        out.push_str(&format!(
            "\n**Wasted so far: {} bytes** — see waste-ledger.jsonl per attempt.\n",
            self.waste_total()
        ));
        fs::write(self.state_dir.join("STATUS.md"), out)
    }
}

fn file_size(p: &Path) -> u64 {
    fs::metadata(p).map(|m| m.len()).unwrap_or(0)
}

fn unix_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

/// sha256 of a file, lowercase hex.
pub fn sha256_hex(path: &Path) -> std::io::Result<String> {
    let mut f = fs::File::open(path)?;
    let mut h = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(h.finalize().iter().map(|b| format!("{b:02x}")).collect())
}

/// sha256 of an in-memory byte string, lowercase hex.
pub fn sha256_hex_bytes(data: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(data);
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

/// Today's date (UTC) as `YYYY-MM-DD` — the per-day attempt counter
/// key, same shape as the bash governor's `attempts-<job>-<date>`.
pub fn today() -> String {
    let days = (unix_secs() / 86_400) as i64;
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}")
}

/// Howard Hinnant's civil-from-days algorithm.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_fips_vectors() {
        assert_eq!(
            sha256_hex_bytes(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex_bytes(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn civil_dates() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        // 2026-12-28 is day 20815 since the epoch.
        assert_eq!(civil_from_days(20_815), (2026, 12, 28));
    }
}

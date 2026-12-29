//! The five pre-registered policy tests (docs/PREREG.md): live fleet
//! behaviour of the bash download governor, as tests. Fixture: a tiny
//! HTTP server on 127.0.0.1 serving fixed bytes with Range support,
//! or an in-process Fetcher double. No external network.

use dl_governor::{sha256_hex_bytes, Fetcher, FetchReport, Governor, Job, Policy};
use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};

fn tmpdir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("dl-gov-test-{}-{}", std::process::id(), tag));
    let _ = fs::remove_dir_all(&d);
    fs::create_dir_all(&d).unwrap();
    d
}

fn fast_policy() -> Policy {
    Policy { max_attempts_per_day: 3, courtesy_rate_bps: 0, backoff: std::time::Duration::ZERO }
}

/// Serve `body` over HTTP on 127.0.0.1, honouring `Range: bytes=N-`.
/// Returns the URL. The server thread lives for the test process.
fn serve(body: &'static [u8]) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = match stream {
                Ok(s) => s,
                Err(_) => continue,
            };
            let mut req = Vec::new();
            let mut chunk = [0u8; 1024];
            loop {
                let n = stream.read(&mut chunk).unwrap_or(0);
                if n == 0 {
                    break;
                }
                req.extend_from_slice(&chunk[..n]);
                if req.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let text = String::from_utf8_lossy(&req).to_lowercase();
            let range_start = text
                .lines()
                .find(|l| l.starts_with("range:"))
                .and_then(|l| l.split('=').nth(1))
                .and_then(|r| r.trim_end_matches('-').trim().parse::<usize>().ok());
            let (status, payload) = match range_start {
                Some(n) if n > 0 && n < body.len() => ("206 Partial Content", &body[n..]),
                _ => ("200 OK", body),
            };
            let head = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                payload.len()
            );
            let _ = stream.write_all(head.as_bytes());
            let _ = stream.write_all(payload);
            let _ = stream.flush();
        }
    });
    format!("http://127.0.0.1:{port}/file.bin")
}

const BODY: &[u8] = b"the quick brown fox jumps over the lazy dog, repeatedly, at length";

#[test]
fn done_only_on_sha256_match() {
    let dir = tmpdir("done");
    let state = dir.join("state");
    let dest = dir.join("file.bin");
    let url = serve(BODY);
    let mut gov = Governor::new(state.clone(), fast_policy());
    let job = Job::new("j1", url, dest.clone())
        .expected_size(BODY.len() as u64)
        .sha256(sha256_hex_bytes(BODY));
    let outcome = gov.run_job(&job).unwrap();
    assert!(outcome.is_done(), "expected Done, got {outcome:?}");
    assert_eq!(fs::read(&dest).unwrap(), BODY);
    // No quarantine file may exist.
    let bad: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().contains(".bad-"))
        .collect();
    assert!(bad.is_empty(), "unexpected quarantine files: {bad:?}");
}

#[test]
fn mismatch_quarantined_partials_preserved() {
    let dir = tmpdir("mismatch");
    let state = dir.join("state");
    let dest = dir.join("file.bin");
    let url = serve(BODY);
    let mut gov = Governor::new(state.clone(), fast_policy());
    let wrong = sha256_hex_bytes(b"not the body");
    let job = Job::new("j1", url, dest.clone()).expected_size(BODY.len() as u64).sha256(wrong);
    let outcome = gov.run_job(&job).unwrap();
    match &outcome {
        dl_governor::JobOutcome::Blocked(reason) => {
            assert!(reason.contains("MISMATCH"), "reason must name the mismatch: {reason}")
        }
        other => panic!("expected Blocked, got {other:?}"),
    }
    assert!(!dest.exists(), "mismatched file must not stay at the destination");
    let bad: Vec<PathBuf> = fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.file_name().unwrap().to_string_lossy().contains(".bad-"))
        .collect();
    assert_eq!(bad.len(), 1, "exactly one quarantine file expected: {bad:?}");
    assert_eq!(fs::read(&bad[0]).unwrap(), BODY, "quarantined bytes must be preserved intact");
    let ledger = fs::read_to_string(state.join("waste-ledger.jsonl")).unwrap();
    assert!(ledger.contains("sha-mismatch-quarantined"), "ledger: {ledger}");
    assert_eq!(gov.waste_total(), BODY.len() as u64, "quarantined bytes count as waste");
}

#[test]
fn ledger_records_bytes_start_end_kept() {
    let dir = tmpdir("ledger");
    let state = dir.join("state");
    let dest = dir.join("file.bin");
    let url = serve(BODY);
    let mut gov = Governor::new(state.clone(), fast_policy());
    let job = Job::new("j1", url, dest).expected_size(BODY.len() as u64).sha256(sha256_hex_bytes(BODY));
    assert!(gov.run_job(&job).unwrap().is_done());
    let ledger = fs::read_to_string(state.join("waste-ledger.jsonl")).unwrap();
    let line = ledger.lines().next().expect("one ledger line");
    assert!(line.contains("\"start_bytes\":0"), "ledger line: {line}");
    assert!(
        line.contains(&format!("\"end_bytes\":{}", BODY.len())),
        "ledger line: {line}"
    );
    assert!(
        line.contains(&format!("\"kept_delta\":{}", BODY.len())),
        "ledger line: {line}"
    );
    assert!(line.contains("\"result\":\"done\""), "ledger line: {line}");
}

struct AlwaysFail {
    calls: usize,
}
impl Fetcher for AlwaysFail {
    fn fetch(&mut self, _job: &Job, _dest: &Path) -> Result<FetchReport, String> {
        self.calls += 1;
        Err("simulated network failure".into())
    }
}

#[test]
fn fourth_attempt_refused_and_status_says_why() {
    let dir = tmpdir("attempts");
    let state = dir.join("state");
    let dest = dir.join("file.bin");
    let mut gov = Governor::with_fetcher(state.clone(), fast_policy(), AlwaysFail { calls: 0 });
    let job = Job::new("j1", "http://127.0.0.1/unreachable", dest);
    let first = gov.run_job(&job).unwrap();
    assert!(matches!(first, dl_governor::JobOutcome::Blocked(_)), "got {first:?}");
    // The second run the same day must be refused WITHOUT a 4th fetch.
    let second = gov.run_job(&job).unwrap();
    match &second {
        dl_governor::JobOutcome::Blocked(reason) => {
            assert!(reason.contains("attempt budget"), "reason: {reason}")
        }
        other => panic!("expected Blocked, got {other:?}"),
    }
    let status = fs::read_to_string(state.join("STATUS.md")).unwrap();
    assert!(status.contains("attempt budget"), "STATUS must say why it stopped:\n{status}");
    let ledger = fs::read_to_string(state.join("waste-ledger.jsonl")).unwrap();
    assert_eq!(ledger.lines().count(), 3, "exactly 3 attempts may be ledgered: {ledger}");
}

struct Recorder {
    order: Vec<String>,
}
impl Fetcher for Recorder {
    fn fetch(&mut self, job: &Job, dest: &Path) -> Result<FetchReport, String> {
        self.order.push(job.id.clone());
        let data = vec![b'x'; job.expected_size.unwrap_or(10) as usize];
        fs::write(dest, &data).unwrap();
        Ok(FetchReport { start_bytes: 0, end_bytes: data.len() as u64, discarded_bytes: 0 })
    }
}

#[test]
fn smallest_first_ordering_from_mixed_queue() {
    let dir = tmpdir("order");
    let state = dir.join("state");
    let mk = |id: &str, size: Option<u64>| {
        let mut j = Job::new(id, "http://127.0.0.1/x", dir.join(format!("{id}.bin")));
        if let Some(n) = size {
            j = j.expected_size(n);
        }
        j
    };
    let jobs = vec![mk("big", Some(300)), mk("unknown", None), mk("small", Some(100)), mk("mid", Some(200))];
    let planned_jobs = Governor::<Recorder>::plan(&jobs);
    let planned: Vec<&str> = planned_jobs.iter().map(|j| j.id.as_str()).collect();
    assert_eq!(planned, ["small", "mid", "big", "unknown"]);

    let mut gov = Governor::with_fetcher(state, fast_policy(), Recorder { order: Vec::new() });
    for j in &jobs {
        gov.add_job(j.clone());
    }
    let report = gov.run_all().unwrap();
    assert!(report.stopped_at.is_none(), "queue should complete: {:?}", report.outcomes);
    let ran: Vec<&str> = report.outcomes.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(ran, ["small", "mid", "big", "unknown"], "execution must be smallest-first, serial");
}

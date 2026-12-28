# AGENTS.md — using `dl-governor` without a tutor

Written for an AI agent (or a human's agent) picking up this crate
cold. Everything here is backed by a test or an example that runs in
CI; if this file and the code ever disagree, the code and its tests
win — file the disagreement as a documentation bug.

## What this crate is for

Use it when you download files — especially large ones over a shared
or capped connection — and you need the *policy* enforced, not just
the bytes moved: one at a time, smallest first, verified by sha256
before anything counts as done, every attempt accounted in a ledger,
and a hard daily attempt cap after which the queue stops and says
why.

Do not use it for parallel or segmented downloading (that is the
opposite policy — see `hf-transfer`), for authenticated downloads
(no auth flows, by design), or for resumable transfers across
mirrors (resume is same-URL only).

## Decision tree

**Which constructor?**

| Your situation | Use |
|---|---|
| Real downloads over HTTP(S) | `Governor::new(state_dir, Policy::default())` |
| Tests, offline runs, a non-HTTP source | `Governor::with_fetcher(state_dir, policy, your_fetcher)` — implement the `Fetcher` trait |
| You only need the ordering | `Governor::plan(&jobs)` — pure function, smallest-first, unknown sizes last |

**Which job fields matter?**

| Field | Effect |
|---|---|
| `expected_size` | Ordering (smallest first) + the complete-bytes check; `None` sorts last and skips the size check |
| `sha256` | The hash gate: DONE requires a match; a mismatch quarantines and stops the queue. `None` = no gate (the bash original behaves the same when a job has no hash) |
| `id` | Ledger rows, STATUS rows, and the attempt-counter file name. Keep it filename-safe and stable across days — the daily cap is keyed by it |

## Recipes (copyable)

### 1. A governed queue

See `examples/basic_queue.rs` (runs offline). Skeleton with the real
transport:

```rust
use dl_governor::{Governor, Job, Policy};
use std::path::PathBuf;

let mut gov = Governor::new(PathBuf::from("state"), Policy::default());
gov.add_job(Job::new("a", "https://example.com/a.bin", PathBuf::from("a.bin"))
    .expected_size(100).sha256("<hex>"));
let report = gov.run_all().unwrap();
if let Some(id) = &report.stopped_at {
    // Read state/STATUS.md for the reason; do not just re-run.
    eprintln!("queue stopped at {id}");
}
```

### 2. Reading the ledger

`state/waste-ledger.jsonl`, one JSON object per attempt:
`ts, job, attempt, start_bytes, end_bytes, kept_delta, result`
(`done` / `stalled-or-failed` / `sha-mismatch-quarantined`).
`state/waste-total` is the running count of wasted bytes.

## Failure modes and remedies

| Symptom | Cause | Remedy |
|---|---|---|
| `Blocked("attempt budget … exhausted")` | The job used all its attempts today (default 3); counters persist in `attempts-<job>-<date>` | This is the policy working. Wait for tomorrow, fix the underlying failure first, or raise `Policy::max_attempts_per_day` deliberately — never delete the counter file to sneak a retry |
| `Blocked("sha256 MISMATCH …")` | Downloaded bytes ≠ expected hash; file quarantined as `<dest>.bad-<unixtime>` | Inspect the quarantined file yourself; fix the expected hash or the source. The governor will not retry it |
| Job retries until the cap, then blocks | The fetch keeps failing or arriving short (`stalled-or-failed` ledger rows) | Read the ledger's byte counts: `end_bytes` stuck below `expected_size` means the source is truncating |
| Queue runs a big job before a small one | The big job's `expected_size` is `None` (unknown sorts last) — or the small one's is wrong | Set honest expected sizes; ordering is only as good as the sizes |
| Downloads slower than the link | The courtesy cap (default ≈2.6 MB/s) is doing its job | Raise `Policy::courtesy_rate_bps` if the pipe is yours alone; `0` disables the cap |

## Invariants you can rely on

- A job is `Done` only after the size check and (when a hash is
  supplied) the sha256 match. There is no other path to `Done`.
- The governor never deletes a partial or a mismatched file.
  Mismatches are renamed to `.bad-*`; partials stay at the
  destination for a same-URL resume.
- Attempt counters are per job id per UTC day and survive process
  restarts; the cap cannot be reset by restarting the program.
- `run_all` stops at the first `Blocked` job and reports it in
  `stopped_at`; later jobs are not attempted.
- Ordering is stable and total: by `expected_size` ascending,
  unknown sizes last, insertion order breaking ties.

## Where the bodies are buried

`docs/PREREG.md` — the five policy tests as pre-registered, so you
can tell a bug from a documented limit. The bash original
(`governor.sh`, fleet download-governor) is the doctrine source; its
docker-pull and aria2 job types and its WAN-latency yielding were
deliberately not ported (see README, "Not ported").

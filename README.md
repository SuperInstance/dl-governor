# dl-governor

**This is the *download* governor** — the fleet's third "governor": not
`constraint-governor` (allocating constrained resources against
certificates) and not `escrow-governor` (rebalancing escrowed rights),
but the governor that decides how files get downloaded over a shared
pipe, and when to stop trying.

The policy of the fleet's download governor (a bash service that has
pulled multi-GB model weights over a capped home connection since
2026-10) as a Rust library:

- **Serial queue, one download at a time, smallest-to-largest.**
  Parallel downloads on a shared pipe don't share speed, they share
  time-to-usable — everything arrives late and fragile. Each job
  races start-to-finish alone and is usable the moment it lands; the
  biggest jobs go last. Unknown-size jobs go after all sized jobs.
- **Hash-gate before DONE.** A job is DONE only when its sha256
  matches the expected hash (when one is supplied). A mismatch is
  quarantined under a `.bad-*` name — never deleted, never silently
  retried — and stops the queue.
- **Waste ledger.** Every attempt appends a JSON line to
  `waste-ledger.jsonl`: bytes at start, bytes at end, bytes kept,
  result. Wasted bytes (downloaded, then discarded — including
  quarantines) accumulate in `waste-total`.
- **Attempts cap, then STOP.** 3 attempts per job per day by
  default, persisted across runs in `attempts-<job>-<date>` files.
  Past the cap, the next attempt is refused without fetching, the
  queue stops, and `STATUS.md` says why. Never "just one more time".
- **Courtesy rate cap.** Transfers throttle to ≈2.6 MB/s by default
  (the bash governor's `2600k` on a ~26 Mb/s pipe) — never the whole
  pipe, so other devices always have room.

## Non-goals (binding)

- **No parallel fetch.** Serial is the policy, not a limitation.
- **No resume across hosts.** Range resume is attempted against the
  same URL only; a redirect to another host starts that host fresh.
- **No auth flows.** No tokens, no signed-URL refreshing, no login
  walls. Plain HTTP(S) + hash gate + ledger + stop rule, only.

## Usage

```rust
use dl_governor::{Governor, Job, Policy};
use std::path::PathBuf;

let mut gov = Governor::new(PathBuf::from("governor-state"), Policy::default());
gov.add_job(
    Job::new("model-weights", "https://example.com/model.gguf", PathBuf::from("model.gguf"))
        .expected_size(5_155_564_768)
        .sha256("4923ec14f06b968b74d663e5949867d2d9c3bf13a20b8be1a9f9af39989b2bb0"),
);
let report = gov.run_all().unwrap();
assert!(report.stopped_at.is_none());
```

The transport is a seam (`Fetcher` trait); the default fetches over
HTTP(S) via `ureq`. The policy is the product.

## What is tested

`docs/PREREG.md` names the five policy tests in advance; they are
`tests/policy.rs`, run against a local HTTP fixture (no external
downloads): DONE only on sha256 match; mismatch quarantined as
`.bad-*` with bytes preserved; the ledger's start/end/kept fields;
the 4th attempt in a day refused with the reason in `STATUS.md`;
smallest-first ordering from a mixed queue.

## Not ported from the bash original

The bash governor also runs docker-pull jobs and aria2 manifest jobs,
and yields to human traffic when WAN latency spikes (a companion
pipe-guardian). Those are fleet operations, not download policy;
this crate does not claim them. The courtesy cap here is the static
floor of politeness, as in the original.

## Licence

MIT.

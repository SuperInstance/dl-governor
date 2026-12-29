# PREREG — dl-governor 0.1.0 (written before implementation)

The policy under test is the fleet download governor's, as run by the
bash original (`governor.sh`, Thor `~/download-governor/`). The five
tests below are the live fleet behaviours, named in advance. A test
that cannot fail is not a test; each states its failure shape.

## The five policy tests (tests/policy.rs)

1. **DONE only on sha256 match** (`done_only_on_sha256_match`)
   Serve known bytes over a local HTTP fixture with the correct
   expected sha256. The job must end `Done`, the destination must
   hold exactly the served bytes, and no `.bad-*` file may exist.
   Fails if: DONE is reached without the hash gate, or the bytes on
   disk differ from the bytes served.

2. **Mismatch quarantined, partials preserved**
   (`mismatch_quarantined_partials_preserved`)
   Serve bytes whose sha256 does not match the expected value. The
   job must end `Blocked` with a reason naming the mismatch; the
   destination must be gone; exactly one `<dest>.bad-*` file must
   exist holding the served bytes intact (nothing deleted); the
   ledger must carry a `sha-mismatch-quarantined` entry; the wasted
   byte total must include the quarantined file's size.
   Fails if: the file is deleted, retried silently, or left at the
   destination as if usable.

3. **Ledger records bytes start/end/kept per attempt**
   (`ledger_records_bytes_start_end_kept`)
   One successful job. The ledger's JSON line for attempt 1 must
   carry `start_bytes = 0`, `end_bytes = <served length>`,
   `kept_delta = end - start`, and result `done`.
   Fails if: any of the three byte fields is absent or inconsistent.

4. **The 4th attempt in a day is refused and STATUS says why**
   (`fourth_attempt_refused_and_status_says_why`)
   A fetcher that always fails. With the default cap of 3: the first
   `run_job` consumes exactly 3 attempts (3 ledger lines, 3 fetcher
   calls) and ends `Blocked`; a second `run_job` the same day is
   refused *without* a 4th fetcher call, and `STATUS.md` in the state
   directory names the attempt budget as the reason.
   Fails if: a 4th fetch happens, or the stop reason is absent from
   STATUS.

5. **Smallest-first ordering from a mixed queue**
   (`smallest_first_ordering_from_mixed_queue`)
   Queue jobs of sizes [300, unknown, 100, 200] in that order. The
   execution order must be [100, 200, 300, unknown-last], and
   `run_all` must run them strictly serially in that order (a
   recording fetcher observes the order).
   Fails if: any job runs out of size order, or the unknown-size job
   runs anywhere but last.

## Supporting unit tests

- sha256 hex of the empty string and of `abc` match the published
  FIPS 180-4 vectors.
- The civil-date conversion used for the per-day attempt counter
  maps known Unix-day numbers to known dates (1970-01-01, 2026-12-28).

## Fixture rule

Tests use a local HTTP fixture (a `std::net::TcpListener` server on
127.0.0.1 serving fixed bytes, with Range support) or an in-process
`Fetcher` test double. No test touches the external network.

## Claim audit rule

The README may claim only what these tests (or a doc-test) exercise.
Anything else the bash original does that this crate does not —
docker-pull jobs, aria2 manifest jobs, WAN-latency yielding — is
listed as not-ported in the README, not implied.

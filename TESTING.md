# DART testing and experiment evidence

This file describes what the current test tools verify, what the saved runs
show, and what the tests found. The server and worker reliability code is
present; older Phase 1 statements that it is still awaiting a merge no longer
describe this checkout.

## 1. Unit and state-machine tests (Windows or Linux)

```bash
python -m unittest discover -s tests -v      # on Windows without "python": py -3 -m unittest ...
```

119 tests, no network or extra packages needed (about 3-7 s). The server and
worker tests drive the real `Coordinator` and `Worker` classes with a fake
socket and a fake clock (`tests/support.py`), so timeouts are tested exactly
and without waiting.

| File | Tests | What it covers |
| --- | ---: | --- |
| `test_protocol.py` | 27 | 16-byte header, field offsets, message codes and sizes, CRC32 coverage, pack/unpack round trips, every drop reason, payload helpers, task ranges, deterministic solving |
| `test_server.py` | 23 | JOIN and worker IDs, pool limit, accepted result + ACK, duplicate result ACKed but counted once, conflicting duplicate, unauthorized worker/attempt, unknown task, wrong nonce/range/flag, unknown or spoofed address, framing errors, task timeout and reassignment to another worker, stale attempt (not ACKed until committed, then ACKed as duplicate), dead-worker detection and recovery, heartbeats keeping a worker alive, a full 1,000-task run with summary file |
| `test_worker.py` | 25 | JOIN retry with doubling timeout, JOIN give-up after 20 tries, dispatches that arrive before JOIN_ACK, foreign senders, result retransmission on lost ACK (0.3/0.6/1.2/2.0 s, max 5 sends, then give up), ACK stops retransmission, delayed ACK inside the RTO, RFC 6298 RTO and Karn's rule, RTO bounds, cache reuse after redispatch (no second solve), bad dispatches, idle-time measurement, idle-timeout exit, waiting before the first task, connection-error exit |
| `test_fragmentation.py` | 20 | `--fragment-bytes 8` dispatch split (8 + 8 + 1); worker reassembly in order, out of order, missing, repeated, mixed attempts, bad index, inconsistent count, forged repeated fragment (worker solves the wrong range, server rejects the result); server result reassembly in order, out of order, missing (expires), repeated, inconsistent bytes, inconsistent count, oversized, bad index, wrong value; an in-memory end-to-end run of all 1,000 tasks with 8-byte fragments |
| `test_check_tools.py` | 24 | `check_run.py` and `summarize_results.py` on correct and deliberately broken fake run folders (see section 3) |

## 2. Local baseline (Windows or Linux)

```bash
python run_baseline.py                   # five runs, 60 s timeout per run
python run_baseline.py --runs 1 --timeout 30
```

This launches one server and four workers and writes
`baseline_results/<timestamp>_<id>/`. It checks that all 1,000 Task_IDs occur
once in the server's accepted results, dispatches, and result ACKs, and that
all four workers contribute. It does not inject loss/delay, inspect pcap, or
prove every computed value is correct.

## 3. Network experiments (Linux or WSL2)

Install `python3`, `iproute2` (`tc`), and `tcpdump`. The runner needs permission
to manage the test interface. Use an isolated test environment because it
changes the interface's queue discipline. By default `IFACE=lo`; `tcpdump` is
optional for the runner, but required for pcap evidence.

```bash
chmod +x scripts/*.sh
scripts/run_experiments.sh                       # four required scenarios x five runs
scripts/run_experiments.sh --sweep               # loss 0/5/10/15/20% x five runs
scripts/run_experiments.sh --all
scripts/run_experiments.sh --runs 1 baseline     # quick smoke run
scripts/run_experiments.sh --timeout 180 --pcap-runs 2 loss10
```

| Scenario | Injection | Acceptance check |
| --- | --- | --- |
| `baseline` | none | 1,000 distinct accepted tasks; no duplicate accepted results |
| `crash` | hard-kill worker 1 near 50% completion | remaining workers finish all 1,000 tasks; timed-out work is reassigned |
| `loss10` | 10% loss on the test interface | all tasks finish, result retries occur, and no Task_ID is accepted twice |
| `delay150` | 150 ms on server-outbound packets | all tasks finish without endless result retry |
| `loss0/5/10/15/20` | loss-rate sweep | collect comparable completion and reassignment measurements |

`scripts/netem_apply.sh` and `scripts/netem_clear.sh` apply and remove the
network conditions. The runner clears its qdisc during cleanup and captures
`capture.pcap` for the first two runs per scenario by default. Each run folder
contains process logs, CSV packet/state logs, `netem.txt`, `metrics.json`, and
`crash.txt` for crash runs. To inspect a capture in Wireshark, filter on
`udp.port == 9000`.

```bash
scripts/netem_apply.sh loss10
scripts/netem_clear.sh
python3 scripts/check_run.py results/<run_dir> --scenario loss10 --seed 1
python3 scripts/summarize_results.py results/summary_<timestamp>.csv
```

`check_run.py` reads the server's `server_packets.csv` and each worker's CSV
(falling back to the text logs), skipping the `worker_*_summary.csv` totals
files. A run PASSes only if:

* every Task_ID 0..999 was accepted exactly once;
* the expected number of workers (`--workers`, default 4) registered, left a
  log, and had at least one accepted result;
* no result was sent more than `RESULT_MAX_TRIES` (5) times;
* `baseline` / `loss0`: no reassignment, no duplicate result, and exactly 1,000
  executions (no duplicate execution);
* `crash`: the worker named in `crash.txt` had a task reassigned to a different
  worker, and that other worker's result completed it;
* `lossN`: lost packets were recovered (result retransmissions or reassignments
  recorded), with duplicates dropped and still exactly once;
* `delayN`: no worker gave up on a result (no endless or failed retry);
* the run did not time out.

Its reassignment, duplicate and completion counts match each run's own
`server_summary.csv` in all 40 saved runs. A PASS does not prove every
computation is correct; the server checks each nonce's hash and range itself.
The seed is recorded and passed as `DART_SEED`; the task computation itself is
deterministic, while `netem` packet drops are not seeded by these scripts.

```bash
python3 scripts/recheck_results.py               # re-check every saved run folder
python3 scripts/audit_pcap.py                    # decode and check every saved capture.pcap
```

## 4. Saved results in this repository

`results/summary_20261226_011014.csv` and its `_stats.csv` record 40 passing
runs: five each for `baseline`, `crash`, `loss10`, `delay150`, and loss at 0%,
5%, 15%, and 20% (the 10% run is shared between main scenarios and sweep).
Each of these eight scenarios has two nonempty pcap files in its run folders.
Selected medians from the saved statistics:

| Scenario | Completion time (ms) | Reassigned tasks | Duplicate results dropped |
| --- | ---: | ---: | ---: |
| baseline | 397 | 0 | 0 |
| crash | 727 | 1 | 0 |
| loss10 | 21,180 | 126 | 160 |
| delay150 | 38,024 | 0 | 0 |

These runs were made on WSL2 (Ubuntu 22.04.5, kernel 6.6.87.2-microsoft-standard-WSL2,
Python 3.10.12, loopback `lo`). The `run_dir` column in that original summary
contains absolute paths from the machine that generated it (`/root/dart/...`).

`results/summary_recheck.csv` (and `_stats.csv`) is the same 40 runs re-checked
with the stricter `check_run.py` above, with relative `run_dir` paths: 40/40
PASS. Each run's `metrics.json` was rewritten by that re-check.

`results/pcap_audit.md` (and `.csv`) is the audit of all 16 captures: every one
of the 58,845 datagrams decodes as a valid DART packet, all 1,000 tasks appear
in each capture, and each scenario shows its mechanism:

| Scenario | What the captures show |
| --- | --- |
| baseline, loss0 | every task dispatched once, answered once, ACKed once; result -> ACK median 0.12 ms |
| crash | the killed worker's heartbeats stop; its task is re-sent with attempt 2 to another worker, which answers it |
| loss5-20 | 54-255 results resent per capture (same task and attempt); 50-290 tasks re-dispatched |
| delay150 | result -> ACK median 150.3 ms (server packets delayed), dispatch -> result 1.5 ms (worker side not delayed) |

## 5. Testing work completed

| Work item | Done |
| --- | --- |
| Server state tests | `tests/test_server.py`, 23 tests (section 1) |
| Worker state tests | `tests/test_worker.py`, 25 tests (section 1) |
| Fragmentation tests | `tests/test_fragmentation.py`, 20 tests on both reassembly paths, including an end-to-end run with `--fragment-bytes 8` |
| End-to-end fault tests | `check_run.py` scenario checks (section 3); all 40 saved runs pass them (`results/summary_recheck.csv`) |
| Test-tool validation | `tests/test_check_tools.py`, 24 tests with passing and broken fixtures; `worker_*_summary.csv` is excluded and the worker count is checked |
| Evidence audit | `scripts/audit_pcap.py` and `results/pcap_audit.md`: 16/16 captures pass, with example retry and reassignment packet sequences. The scenarios were run on WSL2 (section 4); rerun `scripts/run_experiments.sh --all` if the submission machine differs |
| Cross-platform smoke test | Table below |

### Cross-platform results (26 December 2026)

| Platform | Python | Unit tests | `run_baseline.py --runs 3` |
| --- | --- | --- | --- |
| Windows 11 (10.0.26300), native | 3.13.7 (`py -3`) | 119/119 OK (7.3 s) | 3/3 PASS, median 0.896 s |
| WSL2 Ubuntu 22.04.5 | 3.10.12 | 119/119 OK (3.3 s) | 3/3 PASS, median 0.395 s |
| Linux (kernel 6.18) | 3.13.18 | 119/119 OK (3.1 s) | 3/3 PASS, median 0.786 s |

Commands: `python -m unittest discover -s tests` and
`python run_baseline.py --runs 3 --timeout 60` (on that Windows machine `python`
is not on PATH, so `py -3` was used). The network scenarios need Linux or WSL2
for `tc netem`.

## 6. Findings for the server and worker owners

The tests pass; these are behaviours they exposed that are worth a look.

1. **Late correct results are discarded, which slows the loss runs.** When a
   result arrives after its 500 ms task deadline, the task has already been
   requeued, so the server drops it as `stale_attempt` without an ACK, even
   though the nonce is correct. The requeued task is then held back for a
   *different* worker and can wait a long time. Example (loss10 seed 1, task 57):
   requeued at 20.58 s, worker 2's correct result arrived 0.30 s later and was
   dropped four times, and the task was only reassigned at 36.41 s. Median stale
   results per run: 7 (loss5), 47 (loss10), 104 (loss15), 208 (loss20). This
   explains much of the 9.7-54 s median completion time under loss versus 0.4 s
   baseline. Accepting a verified result from the previous attempt while the
   task is still unfinished would avoid it; that is a design decision for the
   server owners.
2. **Duplicate executions under loss are expected.** Executions exceed 1,000 in
   loss runs (median 1,076 at 20%) because reassigned tasks are solved again on
   the new worker; results are still accepted exactly once.
3. **`found=0` is accepted without proof.** The server checks a reported nonce,
   but a "not found" answer is taken on trust (checking it means searching the
   whole range again).
4. **Worker fragment reassembly keeps the last copy of a repeated fragment and
   never expires incomplete sets.** A forged repeated fragment made the worker
   solve the wrong range; the server rejected that result (tested), so
   correctness holds, but incomplete fragment sets stay in memory.

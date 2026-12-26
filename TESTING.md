# DART testing and experiment evidence

This file describes what the current test tools verify, what the saved runs
show, and the remaining testing work. The server and worker reliability code
is present; older Phase 1 statements that it is still awaiting a merge no
longer describe this checkout.

## 1. Protocol unit tests (Windows or Linux)

```bash
python -m unittest discover -s tests -v
```

`tests/test_protocol.py` currently has 27 tests. They check the 16-byte header,
field offsets, message codes and sizes, CRC32 coverage, pack/unpack round trips,
invalid packet rejection, payload helpers, task ranges, and deterministic task
solving. They do not directly test `server.py` or `worker.py` state transitions.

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

`check_run.py` checks one accepted result for each Task_ID 0..999 from server
logs, derives completion time and retry/reassignment metrics, and returns FAIL
for missing/repeated accepted results or a runner timeout. The summary script
prints and saves min/median/max values. A `PASS` here means **exactly one
accepted result per task**; it does not by itself prove exactly one physical
execution, correct computation, or independently validate the pcap content.
The seed is recorded and passed as `DART_SEED`; the task computation itself is
deterministic, while `netem` packet drops are not seeded by these scripts.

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

These are committed measurements from the existing run, not newly reproduced
results. The `run_dir` column in the committed summary contains absolute paths
from the machine that generated it (`/root/dart/...`); use the relative folders
under this checkout to inspect the files.

## 5. Remaining testing work to assign

| Work item | Concrete completion check |
| --- | --- |
| Server state tests | Add automated tests for worker liveness timeout, task timeout and reassignment, stale attempts, duplicate-result ACK without double count, and invalid/unauthorized result rejection. |
| Worker state tests | Test JOIN retry, result ACK loss and retransmission/backoff limit, cache reuse after redispatch, delayed ACK, and idle/shutdown behavior. |
| Fragmentation tests | Run with `server.py --fragment-bytes 8` and test out-of-order, missing, repeated, and inconsistent fragments through both reassembly paths. |
| End-to-end fault tests | Automate assertions beyond completion: crash timing and actual reassignment to another worker; loss-induced retransmission and duplicate suppression; delayed ACK without an infinite retry loop. |
| Test-tool validation | Add tests for `check_run.py` and `summarize_results.py` using passing and deliberately broken log fixtures. Make `check_run.py` exclude `worker_*_summary.csv` from worker packet logs and verify the expected number of workers. |
| Evidence audit | Check the committed pcap files contain the expected traffic, document representative retry/reassignment packets, and rerun the Linux/WSL2 scenarios on the submission environment. |
| Cross-platform smoke test | Run the local baseline on Windows and Linux and record the commands, Python versions, and outcome. The impaired-network suite requires Linux/WSL2. |

The mandatory scenario runs and raw evidence already exist. The table above
identifies coverage and verification still missing from the automated testing
workflow; it does not assert that the saved scenario runs failed.

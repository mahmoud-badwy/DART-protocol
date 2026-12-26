# DART Protocol

DART (Distributed Assignment and Reliable Tasks) is a Python implementation of
the CSE361 Project 2 / RJDAP scenario. A UDP coordinator assigns 1,000
independent hash-search tasks to four workers and accepts one result per logical
task. The current code includes the Phase 2 reliability mechanisms and Linux
experiment automation.

## Repository and video

- [GitHub repository](https://github.com/mahmoud-badwy/DART-protocol)
- [Project explanation video](https://drive.google.com/file/d/1Svv0bWmrG8HI6pwu7JPz3XJiA_O7oda4/view?usp=drive_link) — the project team has confirmed that this link works.

## Requirements

- Python 3.8 or newer; the protocol, server, worker, and unit tests use only the standard library.
- Four terminals for a manual run, or `run_baseline.py` for an automated local run on Windows or Linux.
- Linux or WSL2, `tc` (iproute2), `tcpdump`, and permission to configure the test interface for the impaired-network experiments. `tcpdump` is optional to run the script, but required to produce the requested pcap evidence.

The implementation defaults to `127.0.0.1:9000`. Set `--host` and `--port` on
both server and workers to use a different endpoint. `config.py` holds the
shared task count, packet limit, and timing constants.

## Protocol and reliability

The wire format is a 16-byte big-endian header followed by at most 496 bytes of
payload, keeping each application datagram at or below 512 bytes. The header
contains version and message type, flags, Task_ID, Worker_ID, Attempt_Num,
fragment index/count, payload length, and CRC32. The six message types are
`WORKER_JOIN`, `JOIN_ACK`, `HEARTBEAT`, `TASK_DISPATCH`, `TASK_RESULT`, and
`ACK_RESULT`. Invalid framing, version, type, length, or checksum is dropped.

Each worker searches its assigned range for the first decimal integer whose
SHA-256 hexadecimal digest starts with three zeroes. The server registers
workers, dispatches one outstanding task per worker, verifies received results,
and commits each Task_ID once. A 500 ms task timeout or a 1 s worker liveness
timeout returns unfinished work to the queue with a new attempt number. The
worker retries joining, retains unacknowledged results, retransmits them with
bounded backoff, and caches computed results for repeat assignments. The server
acknowledges valid duplicate results without counting them twice. Heartbeats
run every 200 ms. Fragmentation and reassembly are implemented, though normal
task and result payloads fit in one packet; `server.py --fragment-bytes 8` can
exercise fragmented dispatches.

This is an in-memory coordinator. It is designed to recover from lost packets
and worker failure while the server remains alive; it does not persist task
state across a server restart. The default host limits manual runs to the local
machine unless changed with the CLI options.

## Run locally

From the repository root, start the coordinator:

```bash
python server.py
```

In four other terminals, start one worker in each:

```bash
python worker.py
```

The server begins dispatching after all four workers join. It writes
`server.log`, `server_packets.csv`, `server_summary.csv`, and
`server_workers.csv` to its output directory. Workers write process-specific
`.log`, `.csv`, and `_summary.csv` files. Use `--out DIR` to choose an output
directory for either program; the experiment runner does this automatically.
The server remains available for a short drain period after completion to
acknowledge late result retries.

For a cross-platform local baseline runner (five runs by default):

```bash
python run_baseline.py
python run_baseline.py --runs 1 --timeout 30
```

Its output is under `baseline_results/`. This runner checks the normal local
exchange; use the Linux experiment runner below for crash, loss, and delay.

## Tests and experiments

Run the protocol unit tests on Windows or Linux:

```bash
python -m unittest discover -s tests -v
```

On Linux or WSL2, install the experiment tools and run from the repository
root:

```bash
sudo apt update && sudo apt install -y python3 iproute2 tcpdump
chmod +x scripts/*.sh
scripts/run_experiments.sh               # baseline, crash, loss10, delay150; five runs each
scripts/run_experiments.sh --sweep       # loss0/5/10/15/20; five runs each
scripts/run_experiments.sh --all         # main scenarios plus sweep
```

The script applies and clears `netem` on `lo` by default, so run it on a test
machine or isolated WSL2 instance. Change the interface with `IFACE=...` if
needed. It uses `sudo` for `tc` and `tcpdump`, captures packets for the first
two runs of each scenario by default, and writes logs and `metrics.json` under
`results/<scenario>_<timestamp>_seed<n>/`. It also writes
`results/summary_<timestamp>.csv` and a matching `_stats.csv` with
min/median/max. See [TESTING.md](TESTING.md) for commands, acceptance checks,
evidence already committed, and remaining test coverage.

## Current evidence and remaining deliverables

The committed `results/summary_20261226_011014.csv` records five passing runs
each for baseline, crash, 10% loss, and 150 ms server-outbound delay, plus five
passing runs each at 0%, 5%, 10%, 15%, and 20% loss. The corresponding run
folders contain two pcap captures per scenario. These are saved results, not a
claim that the experiments were rerun on this computer.

`DART_Phase_1_Project_Proposal.docx` and
`DART_Mini_RFC_Phase_1_New.docx` are Phase 1 documents. The Mini-RFC needs to
be updated for the implemented reliability rules and final submission. Plots,
the technical report, and presentation slides are not yet in this repository.

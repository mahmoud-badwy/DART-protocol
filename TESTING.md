# DART testing (Phase 2)

## 1. Unit tests (any OS)

```bash
python -m unittest discover -s tests -v
```

`tests/test_protocol.py` covers the 16-byte header layout and offsets, the
CRC32 checksum, a pack → unpack round trip for all six message types, every
drop reason (`too_short`, `bad_version`, `bad_type`, `bad_length`,
`bad_checksum`), oversized payloads, packet sizes, and the task logic
(`task_range`, `solve`).

## 2. Experiments (Linux or WSL2 only)

netem and tcpdump only work on Linux. On Windows, use WSL2 (Ubuntu):

```bash
sudo apt update && sudo apt install -y python3 iproute2 tcpdump
sudo modprobe sch_netem        # if tc says "qdisc kind is unknown"
chmod +x scripts/*.sh
```

Run the experiments from the project root:

```bash
scripts/run_experiments.sh                      # baseline, crash, loss10, delay150 × 5 runs
scripts/run_experiments.sh --sweep              # loss 0/5/10/15/20 % × 5 runs (for the graph)
scripts/run_experiments.sh --all                # everything
scripts/run_experiments.sh --runs 1 baseline    # quick check
```

| Scenario | What the script does | Pass condition |
|---|---|---|
| `baseline` | no netem | 1000 tasks, each accepted once |
| `crash` | `kill -9` worker 1 when ~50% of tasks are done | server reassigns its work, 1000 tasks done |
| `lossN` | `tc ... netem loss N%` on `lo` | 1000 tasks, no task counted twice |
| `delayN` | N ms delay on packets **from** port 9000 only | 1000 tasks, workers don't retransmit forever |

Each run gets its own folder, `results/<scenario>_<timestamp>_seed<n>/`,
containing:

- `server/` and `worker_1..4/` (each process runs there, so its logs land there)
- `capture.pcap` for runs 1 and 2 (open in Wireshark with filter `udp.port == 9000`)
- `netem.txt` (the exact `tc qdisc` state used), `crash.txt` for crash runs
- `metrics.json` (all metrics and any problems found)

Each run adds one row to `results/summary_<timestamp>.csv`:
`scenario, run, seed, total_completion_time_ms, reassigned_task_count,
duplicate_results_dropped, worker_idle_time_ms, tasks_done, ...`, and the
script finishes by printing min / median / max per scenario
(`summary_<timestamp>_stats.csv`).

A run that does not finish within `--timeout` seconds (default 120) is
stopped and marked FAIL. netem is always cleared afterwards, including on
Ctrl+C. To clear it by hand, run `scripts/netem_clear.sh`.

## 3. Other tools

```bash
scripts/netem_apply.sh loss10      # apply one scenario's netem by hand
scripts/netem_clear.sh             # remove it
python3 scripts/check_run.py results/<run_dir> --scenario loss10 --seed 1
python3 scripts/summarize_results.py results/summary_<timestamp>.csv
```

## Notes for server.py / worker.py

`check_run.py` reads either of these log formats:

- the current text logs: `server.log` lines `SEND | TASK_DISPATCH | ... task=N`,
  `RECV | TASK_RESULT | ... task=N`, `RESULT | task=N | worker=W` for each
  **accepted** result, and `COMPLETE | ... elapsed_seconds=X`
- the guide's CSV format: `server.csv` / `worker_*.csv` with
  `ts_us,node,event,msg_type,task_id,worker_id,attempt,bytes,note`, where
  `STATE` rows have note `DONE` / `REASSIGN` and duplicate results are
  `RECV TASK_RESULT` rows with note `duplicate`

If you change the log format, keep one of these, or tell me before you merge.
Every run's seed is passed to each process as the `DART_SEED` environment
variable.

Until the Phase 2 server and worker code is merged, only `baseline` passes.
`crash` stops at 999/1000 because the task held by the killed worker is never
reassigned, and the loss and delay runs stall on the first lost packet.

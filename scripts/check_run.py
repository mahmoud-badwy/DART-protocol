"""Check one DART test run: exactly-once completion, metrics and scenario-specific faults.

Usage:
    python3 scripts/check_run.py RUN_DIR --scenario loss10 --run 1 --seed 1 \
        [--workers 4] [--summary results/summary.csv] [--note timeout]

Reads the logs that server.py and worker.py write inside RUN_DIR (any subfolder):
  * CSV logs (preferred): server_packets.csv (or server.csv) and worker_*.csv,
        ts_us,node,event,msg_type,task_id,worker_id,attempt,bytes,note
    worker_*_summary.csv files are per-worker totals, not packet logs, and are skipped.
  * text logs (fallback): server.log and worker_<pid>.log

Checks for every run:
  * every Task_ID 0..NUM_TASKS-1 was accepted exactly once
  * the expected number of workers registered, and each one contributed results
  * no result was sent more than RESULT_MAX_TRIES times
Extra checks by scenario name:
  * baseline / loss0: no reassignment, no duplicate result, no duplicate execution
  * crash:   the killed worker (crash.txt) had work reassigned to another worker,
             and that worker's accepted result completed the task
  * lossN:   lost packets were recovered by result retransmission, and every
             duplicate result was dropped (still exactly once)
  * delayN:  every result was acknowledged without giving up (no endless retry)

Writes RUN_DIR/metrics.json and, with --summary, appends one CSV row.
Exit code 0 = PASS, 1 = FAIL.
"""
import argparse
import csv
import json
import os
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import config  # noqa: E402

SUMMARY_FIELDS = [
    "scenario", "run", "seed", "total_completion_time_ms",
    "reassigned_task_count", "duplicate_results_dropped",
    "worker_idle_time_ms", "tasks_done", "worker_compute_time_ms",
    "retransmissions", "executions", "cache_hits", "give_ups", "max_result_tries",
    "workers_seen", "dropped_packets", "exactly_once", "status", "note", "run_dir",
]

TEXT_LINE = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3}) \| (.*)$")
TEXT_PACKET = re.compile(r"^(SEND|RECV) \| (\w+) \|.*?\bworker=(\d+)\b.*?\btask=(\d+)\b"
                         r"(?:.*?\battempt=(\d+))?")
TEXT_RESULT = re.compile(r"^RESULT \| task=(\d+) \| worker=(\d+)")
TEXT_REASSIGN = re.compile(r"^REASSIGN \| task=(\d+) \| from_worker=(\d+) \| to_worker=(\d+) \| attempt=(\d+)")
TEXT_DUP = re.compile(r"^DUPLICATE_RESULT \| task=(\d+)")
TEXT_DROP = re.compile(r"^(?:RECV/)?DROP\b")
TEXT_COMPLETE = re.compile(r"^COMPLETE \|.*elapsed_seconds=([\d.]+)")
TEXT_REGISTERED = re.compile(r"^REGISTERED \| worker=(\d+)")
TEXT_WSTATE = re.compile(r"^(TASK_DONE|TASK_CACHED|RETRANSMIT|GIVE_UP)\b(.*)$")
KILLED = re.compile(r"kill -9 (worker_\d+)")


def ev(ts, event, msg="", task=None, worker=None, attempt=None, note=""):
    return dict(ts=ts, event=event, msg=msg, task=task, worker=worker, attempt=attempt, note=note)


def as_int(value):
    value = (value or "").strip()
    return int(value) if value.isdigit() else None


def read_text_log(path):
    """Text log -> events in the same shape as the CSV rows."""
    events = []
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        m = TEXT_LINE.match(line)
        if not m:
            continue
        ts = datetime.strptime(m[1], "%Y-%m-%d %H:%M:%S,%f").timestamp() * 1000.0
        body = m[2]
        if (p := TEXT_PACKET.match(body)):
            events.append(ev(ts, p[1], p[2], int(p[4]), int(p[3]),
                             int(p[5]) if p[5] else None))
        elif (r := TEXT_RESULT.match(body)):
            events.append(ev(ts, "STATE", task=int(r[1]), worker=int(r[2]), note="RESULT"))
        elif (r := TEXT_REASSIGN.match(body)):
            events.append(ev(ts, "STATE", task=int(r[1]), worker=int(r[3]), attempt=int(r[4]),
                             note=f"REASSIGN;from={r[2]}"))
        elif (r := TEXT_DUP.match(body)):
            events.append(ev(ts, "STATE", task=int(r[1]), note="DUPLICATE_RESULT"))
        elif (r := TEXT_REGISTERED.match(body)):
            events.append(ev(ts, "STATE", worker=int(r[1]), note="REGISTERED"))
        elif (r := TEXT_WSTATE.match(body)):
            events.append(ev(ts, "STATE", note=r[1] + r[2].replace(" | ", ";")))
        elif TEXT_DROP.match(body):
            events.append(ev(ts, "DROP", note=body))
        elif (c := TEXT_COMPLETE.match(body)):
            events.append(ev(ts, "COMPLETE", note=c[1]))
    return events


def read_csv_log(path):
    events = []
    with path.open(newline="", encoding="utf-8", errors="replace") as handle:
        for row in csv.DictReader(handle):
            ts = as_int(row.get("ts_us"))
            if ts is None:
                continue
            note = (row.get("note") or "").strip()
            event = (row.get("event") or "").upper()
            if event == "STATE" and note.upper() == "DONE":   # the guide's CSV wording
                note = "RESULT"
            if event == "STATE" and note == "COMPLETE":
                event = "COMPLETE"
                note = ""
            events.append(ev(ts / 1000.0, event, row.get("msg_type") or "", as_int(row.get("task_id")),
                             as_int(row.get("worker_id")), as_int(row.get("attempt")), note))
    return events


def is_worker_log(name):
    return (re.fullmatch(r"worker_\w+\.(csv|log)", name) is not None
            and not name.endswith("_summary.csv"))


def find_logs(run_dir):
    files = sorted(p for p in run_dir.rglob("*") if p.is_file())
    server = ([p for p in files if p.name in ("server_packets.csv", "server.csv")]
              or [p for p in files if p.name == "server.log"])
    workers = defaultdict(list)                  # folder -> its worker logs
    for p in files:
        if is_worker_log(p.name):
            workers[p.parent].append(p)
    # one log per worker process: prefer its CSV
    chosen = []
    for folder, logs in sorted(workers.items()):
        by_stem = defaultdict(list)
        for p in logs:
            by_stem[p.stem].append(p)
        for stem, variants in sorted(by_stem.items()):
            chosen.append(next((p for p in variants if p.suffix == ".csv"), variants[0]))
    return (server[0] if server else None), chosen


def load(path):
    return read_csv_log(path) if path.suffix == ".csv" else read_text_log(path)


def server_metrics(events):
    accepted = [e for e in events if e["event"] == "STATE" and e["note"].upper().startswith("RESULT")]
    dispatches = [e for e in events if e["event"] == "SEND" and e["msg"] == "TASK_DISPATCH"]
    results_in = [e for e in events if e["event"] == "RECV" and e["msg"] == "TASK_RESULT"]
    reassigns = [e for e in events if e["event"] == "STATE" and e["note"].upper().startswith("REASSIGN")]
    dups = [e for e in events if e["event"] == "STATE" and e["note"].upper() == "DUPLICATE_RESULT"]
    dups += [e for e in events if e["event"] == "RECV" and e["msg"] == "TASK_RESULT"
             and "dup" in e["note"].lower()]
    join_acks = {e["worker"] for e in events if e["event"] == "SEND" and e["msg"] == "JOIN_ACK"}

    done_ids = [e["task"] for e in accepted]
    expected = set(range(config.NUM_TASKS))
    counts = Counter(done_ids)

    # who was each (task, attempt) sent to; who completed each task
    sent_to = {}
    for e in dispatches:
        if e["attempt"] is not None:
            sent_to.setdefault((e["task"], e["attempt"]), e["worker"])
    moves = []
    for e in reassigns:
        old = None
        if "from=" in e["note"]:
            old = int(e["note"].split("from=")[1].split(";")[0])
        elif e["attempt"] is not None:
            old = sent_to.get((e["task"], e["attempt"] - 1))
        moves.append(dict(task=e["task"], from_worker=old, to_worker=e["worker"]))
    completed_by = {e["task"]: e["worker"] for e in accepted}

    completion = None
    if accepted and dispatches:
        completion = max(e["ts"] for e in accepted) - min(e["ts"] for e in dispatches)
    complete = [e for e in events if e["event"] == "COMPLETE" and e["note"]]
    if complete:                       # the text log has the server's own monotonic timing
        completion = float(complete[-1]["note"]) * 1000.0

    if not reassigns and dispatches and all(e["attempt"] is None for e in dispatches):
        reassigned = len(dispatches) - len({e["task"] for e in dispatches})
    else:
        reassigned = len({m["task"] for m in moves if m["from_worker"] != m["to_worker"]})
    return dict(
        tasks_done=len(counts),
        repeated_task_ids=sorted(t for t, n in counts.items() if n > 1)[:20],
        missing_task_ids=sorted(expected - set(counts))[:20],
        missing_count=len(expected - set(counts)),
        exactly_once=set(counts) == expected and all(n == 1 for n in counts.values()),
        total_completion_time_ms=round(completion, 1) if completion is not None else "",
        reassigned_task_count=reassigned,
        reassign_events=len(reassigns),
        duplicate_results_dropped=len(dups) if dups else max(0, len(results_in) - len(accepted)),
        dropped_packets=sum(1 for e in events if e["event"] == "DROP"),
        workers_registered=sorted(w for w in join_acks if w),
        accepted_per_worker=dict(sorted(Counter(e["worker"] for e in accepted if e["worker"]).items())),
        moves=moves,
        completed_by=completed_by,
    )


def note_value(note, key):
    m = re.search(rf"\b{key}=([\d.]+)", note)
    return float(m[1]) if m else None


def worker_metrics(events):
    """Compute/idle: from the worker's TASK_DONE notes when present, else from packet timestamps."""
    states = [e for e in events if e["event"] == "STATE"]
    done = [e for e in states if e["note"].startswith("TASK_DONE")]
    cached = [e for e in states if e["note"].startswith("TASK_CACHED")]
    retrans = [e for e in states if e["note"].startswith("RETRANSMIT")]
    give_ups = [e for e in states if e["note"].startswith("GIVE_UP")]
    my_id = next((e["worker"] for e in states if e["note"] == "REGISTERED"), None)
    tries = [note_value(e["note"], "try") for e in retrans]
    tries = [int(t) for t in tries if t is not None]

    if done and note_value(done[0]["note"], "compute_ms") is not None:
        compute = sum(note_value(e["note"], "compute_ms") or 0 for e in done)
        idle = sum(note_value(e["note"], "idle_ms") or 0 for e in done + cached)
    else:
        compute = idle = 0.0
        waiting_since, open_task = None, {}
        for e in sorted(events, key=lambda e: e["ts"]):
            if e["event"] == "RECV" and e["msg"] == "TASK_DISPATCH":
                if waiting_since is not None:
                    idle += e["ts"] - waiting_since
                    waiting_since = None
                open_task[e["task"]] = e["ts"]
            elif e["event"] == "SEND" and e["msg"] == "TASK_RESULT" and e["task"] in open_task:
                compute += e["ts"] - open_task.pop(e["task"])
                waiting_since = e["ts"]
    sent_results = sum(1 for e in events if e["event"] == "SEND" and e["msg"] == "TASK_RESULT")
    received = sum(1 for e in events if e["event"] == "RECV" and e["msg"] == "TASK_DISPATCH")
    return dict(worker_id=my_id, compute_ms=compute, idle_ms=idle,
                executions=len(done), cache_hits=len(cached),
                retransmissions=len(retrans) if retrans or done else max(0, sent_results - received),
                give_ups=len(give_ups), max_result_tries=max(tries, default=1 if sent_results else 0))


def killed_worker_folder(run_dir):
    crash = run_dir / "crash.txt"
    if crash.exists():
        m = KILLED.search(crash.read_text(encoding="utf-8", errors="replace"))
        if m:
            return m[1]
    return None


def scenario_checks(scenario, metrics, killed_id):
    """Return a list of problems for the scenario-specific expectations."""
    problems = []
    loss = re.fullmatch(r"loss(\d+)", scenario or "")
    delay = re.fullmatch(r"delay(\d+)", scenario or "")
    calm = scenario == "baseline" or (loss is not None and int(loss[1]) == 0)

    if calm:
        if metrics["reassigned_task_count"]:
            problems.append(f"{metrics['reassigned_task_count']} tasks reassigned without faults")
        if metrics["duplicate_results_dropped"]:
            problems.append(f"{metrics['duplicate_results_dropped']} duplicate results without faults")
        if metrics["executions"] and metrics["executions"] != config.NUM_TASKS:
            problems.append(f"{metrics['executions']} executions for {config.NUM_TASKS} tasks")

    if scenario == "crash":
        if killed_id is None:
            problems.append("crash run but the killed worker is unknown (crash.txt / its log)")
        else:
            moved = [m for m in metrics["moves"]
                     if m["from_worker"] == killed_id and m["to_worker"] not in (None, killed_id)]
            rescued = [m for m in moved
                       if metrics["completed_by"].get(m["task"]) not in (None, killed_id)]
            metrics["tasks_moved_from_killed_worker"] = sorted({m["task"] for m in moved})
            if not moved:
                problems.append(f"no task of killed worker {killed_id} was reassigned to another worker")
            elif not rescued:
                problems.append(f"tasks of killed worker {killed_id} were not completed by another worker")

    if loss is not None and int(loss[1]) > 0:
        if metrics["retransmissions"] == 0 and metrics["reassign_events"] == 0:
            problems.append("packet loss but no retransmission or reassignment was recorded")

    if delay is not None and metrics["give_ups"]:
        problems.append(f"{metrics['give_ups']} results given up under delay (retry did not converge)")

    if metrics["max_result_tries"] > config.RESULT_MAX_TRIES:
        problems.append(f"a result was sent {metrics['max_result_tries']} times "
                        f"(limit {config.RESULT_MAX_TRIES})")
    return problems


def display_path(path):
    try:
        return os.path.relpath(path)
    except ValueError:              # different drive on Windows
        return str(path)


def check(run_dir, scenario="", run="", seed="", note="", expected_workers=4):
    run_dir = Path(run_dir)
    server_log, worker_logs = find_logs(run_dir)
    problems = []
    if server_log is None:
        problems.append("no server log found")
        metrics = dict(tasks_done=0, exactly_once=False, missing_count=config.NUM_TASKS,
                       total_completion_time_ms="", reassigned_task_count="", reassign_events=0,
                       duplicate_results_dropped="", dropped_packets="", workers_registered=[],
                       accepted_per_worker={}, moves=[], completed_by={}, repeated_task_ids=[])
    else:
        metrics = server_metrics(load(server_log))

    workers = {p.parent.name + "/" + p.name: worker_metrics(load(p)) for p in worker_logs}
    totals = lambda key: sum(w[key] for w in workers.values())  # noqa: E731
    metrics.update(
        worker_idle_time_ms=round(totals("idle_ms"), 1),
        worker_compute_time_ms=round(totals("compute_ms"), 1),
        retransmissions=totals("retransmissions"),
        executions=totals("executions"),
        cache_hits=totals("cache_hits"),
        give_ups=totals("give_ups"),
        max_result_tries=max((w["max_result_tries"] for w in workers.values()), default=0),
        workers_seen=len(workers),
        workers={k: {m: (round(v, 1) if isinstance(v, float) else v) for m, v in w.items()}
                 for k, w in workers.items()},
    )

    killed_folder = killed_worker_folder(run_dir)
    killed_id = next((w["worker_id"] for k, w in workers.items()
                      if killed_folder and k.split("/")[0] == killed_folder), None)
    metrics["killed_worker"] = killed_id

    if metrics.get("repeated_task_ids"):
        problems.append(f"task IDs accepted more than once: {metrics['repeated_task_ids']}")
    if metrics.get("missing_count"):
        problems.append(f"{metrics['missing_count']} of {config.NUM_TASKS} tasks not done")
    if server_log is not None:
        if len(metrics["workers_registered"]) != expected_workers:
            problems.append(f"{len(metrics['workers_registered'])} workers registered, "
                            f"expected {expected_workers}")
        idle_workers = [w for w in metrics["workers_registered"]
                        if not metrics["accepted_per_worker"].get(w)]
        if idle_workers:
            problems.append(f"workers with no accepted result: {idle_workers}")
    if worker_logs and len(worker_logs) != expected_workers:
        problems.append(f"{len(worker_logs)} worker logs found, expected {expected_workers}")
    problems += scenario_checks(scenario, metrics, killed_id)
    if note:
        problems.append(note)

    status = "PASS" if metrics["exactly_once"] and not problems else "FAIL"
    metrics.update(scenario=scenario, run=run, seed=seed, status=status,
                   note="; ".join(problems), server_log=display_path(server_log) if server_log else "",
                   run_dir=display_path(run_dir))
    for key in ("moves", "completed_by"):
        metrics.pop(key, None)
    return metrics


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("run_dir", type=Path)
    parser.add_argument("--scenario", default="")
    parser.add_argument("--run", default="")
    parser.add_argument("--seed", default="")
    parser.add_argument("--workers", type=int, default=4, help="expected number of workers")
    parser.add_argument("--summary", type=Path)
    parser.add_argument("--note", default="", help="extra problem to record, e.g. timeout")
    args = parser.parse_args()

    metrics = check(args.run_dir, args.scenario, args.run, args.seed, args.note, args.workers)
    (args.run_dir / "metrics.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")

    if args.summary:
        new = not args.summary.exists()
        args.summary.parent.mkdir(parents=True, exist_ok=True)
        with args.summary.open("a", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=SUMMARY_FIELDS, extrasaction="ignore")
            if new:
                writer.writeheader()
            writer.writerow(metrics)

    print(f"{metrics['status']} | {args.scenario or args.run_dir.name} seed={args.seed} | "
          f"tasks={metrics['tasks_done']}/{config.NUM_TASKS} | "
          f"time_ms={metrics['total_completion_time_ms']} | "
          f"reassigned={metrics['reassigned_task_count']} | "
          f"duplicates={metrics['duplicate_results_dropped']} | "
          f"retransmissions={metrics['retransmissions']} | "
          f"idle_ms={metrics['worker_idle_time_ms']}"
          + (f" | {metrics['note']}" if metrics["note"] else ""))
    return 0 if metrics["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())

"""Check one DART test run and compute its metrics.

Usage:
    python3 scripts/check_run.py RUN_DIR --scenario loss10 --run 1 --seed 1 \
        [--summary results/summary.csv] [--note timeout]

Reads the logs that server.py and worker.py write inside RUN_DIR (in any
subfolder). Two log formats are understood:
  * the guide's CSV format (server.csv, worker_*.csv):
        ts_us,node,event,msg_type,task_id,worker_id,attempt,bytes,note
  * the current text logs (server.log, worker_<pid>.log):
        2026-12-19 17:07:39,123 | SEND | TASK_DISPATCH | ... | task=57 | ...

Checks: every Task_ID 0..NUM_TASKS-1 was accepted exactly once.
Writes RUN_DIR/metrics.json and, with --summary, appends one CSV row.
Exit code 0 = PASS, 1 = FAIL.
"""
import argparse
import csv
import json
import re
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import config  # noqa: E402

SUMMARY_FIELDS = [
    "scenario", "run", "seed", "total_completion_time_ms",
    "reassigned_task_count", "duplicate_results_dropped",
    "worker_idle_time_ms", "tasks_done", "worker_compute_time_ms",
    "retransmissions", "dropped_packets", "exactly_once", "status", "note", "run_dir",
]

TEXT_LINE = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3}) \| (.*)$")
TEXT_PACKET = re.compile(r"^(SEND|RECV) \| (\w+) \|.*?\btask=(\d+)")
TEXT_RESULT = re.compile(r"^RESULT \| task=(\d+) \| worker=(\d+)")
TEXT_DROP = re.compile(r"^(?:RECV/)?DROP\b")
TEXT_COMPLETE = re.compile(r"^COMPLETE \|.*elapsed_seconds=([\d.]+)")


def text_ts_ms(stamp):
    return datetime.strptime(stamp, "%Y-%m-%d %H:%M:%S,%f").timestamp() * 1000.0


def read_text_log(path):
    """-> list of event dicts with ts (ms), event, msg, task, note."""
    events = []
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        m = TEXT_LINE.match(line)
        if not m:
            continue
        ts, body = text_ts_ms(m[1]), m[2]
        if (p := TEXT_PACKET.match(body)):
            events.append(dict(ts=ts, event=p[1], msg=p[2], task=int(p[3]), note=""))
        elif (r := TEXT_RESULT.match(body)):
            events.append(dict(ts=ts, event="STATE", msg="", task=int(r[1]), note="DONE"))
        elif TEXT_DROP.match(body):
            events.append(dict(ts=ts, event="DROP", msg="", task=None, note=body))
        elif (c := TEXT_COMPLETE.match(body)):
            events.append(dict(ts=ts, event="COMPLETE", msg="", task=None, note=c[1]))
    return events


def read_csv_log(path):
    events = []
    with path.open(newline="", encoding="utf-8", errors="replace") as handle:
        for row in csv.DictReader(handle):
            try:
                ts = int(row["ts_us"]) / 1000.0
            except (KeyError, TypeError, ValueError):
                continue
            task = row.get("task_id") or ""
            events.append(dict(ts=ts, event=(row.get("event") or "").upper(),
                               msg=row.get("msg_type") or "",
                               task=int(task) if task.isdigit() else None,
                               note=(row.get("note") or "").strip()))
    return events


def find_logs(run_dir):
    files = [p for p in run_dir.rglob("*") if p.is_file()]
    server = ([p for p in files if p.name == "server.csv"]
              or [p for p in files if p.name == "server.log"])
    workers = ([p for p in files if re.fullmatch(r"worker_\w+\.csv", p.name)]
               or [p for p in files if re.fullmatch(r"worker_\w+\.log", p.name)])
    return (server[0] if server else None), sorted(workers)


def load(path):
    return read_csv_log(path) if path.suffix == ".csv" else read_text_log(path)


def server_metrics(events):
    done = [e for e in events if e["event"] == "STATE" and e["note"].upper() == "DONE"]
    dispatches = [e for e in events if e["event"] == "SEND" and e["msg"] == "TASK_DISPATCH"]
    results_in = [e for e in events if e["event"] == "RECV" and e["msg"] == "TASK_RESULT"]
    reassign_rows = [e for e in events if e["event"] == "STATE"
                     and e["note"].upper().startswith("REASSIGN")]
    dup_rows = [e for e in events if e["event"] == "RECV" and e["msg"] == "TASK_RESULT"
                and "dup" in e["note"].lower()]

    done_ids = [e["task"] for e in done]
    expected = set(range(config.NUM_TASKS))
    exactly_once = len(done_ids) == len(expected) and set(done_ids) == expected

    if done and dispatches:
        completion = max(e["ts"] for e in done) - min(e["ts"] for e in dispatches)
    else:
        completion = None
    complete = [e for e in events if e["event"] == "COMPLETE"]
    if complete:  # the server's own monotonic measurement is more precise
        completion = float(complete[-1]["note"]) * 1000.0

    reassigned = (len(reassign_rows) if reassign_rows
                  else len(dispatches) - len({e["task"] for e in dispatches}))
    duplicates = len(dup_rows) if dup_rows else max(0, len(results_in) - len(done))
    return dict(
        tasks_done=len(set(done_ids)),
        repeated_task_ids=sorted({t for t in done_ids if done_ids.count(t) > 1})[:20],
        missing_task_ids=sorted(expected - set(done_ids))[:20],
        missing_count=len(expected - set(done_ids)),
        exactly_once=exactly_once,
        total_completion_time_ms=round(completion, 1) if completion is not None else "",
        reassigned_task_count=reassigned,
        duplicate_results_dropped=duplicates,
        dropped_packets=sum(1 for e in events if e["event"] == "DROP"),
    )


def worker_metrics(events):
    """Compute = dispatch received -> result sent. Idle = result sent -> next dispatch."""
    compute = idle = 0.0
    sent_results = received_dispatches = 0
    waiting_since = None          # time the worker last became idle
    open_task = {}                # task -> time dispatch received
    for e in sorted(events, key=lambda e: e["ts"]):
        if e["event"] == "RECV" and e["msg"] == "TASK_DISPATCH":
            received_dispatches += 1
            if waiting_since is not None:
                idle += e["ts"] - waiting_since
                waiting_since = None
            open_task[e["task"]] = e["ts"]
        elif e["event"] == "SEND" and e["msg"] == "TASK_RESULT":
            sent_results += 1
            if e["task"] in open_task:
                compute += e["ts"] - open_task.pop(e["task"])
                waiting_since = e["ts"]
    return dict(compute_ms=compute, idle_ms=idle,
                retransmissions=max(0, sent_results - received_dispatches))


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("run_dir", type=Path)
    parser.add_argument("--scenario", default="")
    parser.add_argument("--run", default="")
    parser.add_argument("--seed", default="")
    parser.add_argument("--summary", type=Path)
    parser.add_argument("--note", default="", help="extra note, e.g. timeout")
    args = parser.parse_args()

    server_log, worker_logs = find_logs(args.run_dir)
    problems = []
    if server_log is None:
        problems.append("no server log found")
        metrics = dict(tasks_done=0, exactly_once=False, missing_count=config.NUM_TASKS,
                       total_completion_time_ms="", reassigned_task_count="",
                       duplicate_results_dropped="", dropped_packets="")
    else:
        metrics = server_metrics(load(server_log))

    workers = {p.name: worker_metrics(load(p)) for p in worker_logs}
    metrics["workers"] = {k: {m: round(v, 1) for m, v in w.items()} for k, w in workers.items()}
    metrics["worker_idle_time_ms"] = round(sum(w["idle_ms"] for w in workers.values()), 1)
    metrics["worker_compute_time_ms"] = round(sum(w["compute_ms"] for w in workers.values()), 1)
    metrics["retransmissions"] = sum(w["retransmissions"] for w in workers.values())

    if metrics.get("repeated_task_ids"):
        problems.append(f"task IDs accepted more than once: {metrics['repeated_task_ids']}")
    if metrics.get("missing_count"):
        problems.append(f"{metrics['missing_count']} of {config.NUM_TASKS} tasks not done")
    if args.note:
        problems.append(args.note)
    status = "PASS" if metrics["exactly_once"] and not args.note else "FAIL"
    metrics.update(scenario=args.scenario, run=args.run, seed=args.seed,
                   status=status, note="; ".join(problems),
                   server_log=str(server_log) if server_log else "",
                   run_dir=str(args.run_dir))

    (args.run_dir / "metrics.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")

    if args.summary:
        new = not args.summary.exists()
        args.summary.parent.mkdir(parents=True, exist_ok=True)
        with args.summary.open("a", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=SUMMARY_FIELDS, extrasaction="ignore")
            if new:
                writer.writeheader()
            writer.writerow(metrics)

    print(f"{status} | {args.scenario or args.run_dir.name} seed={args.seed} | "
          f"tasks={metrics['tasks_done']}/{config.NUM_TASKS} | "
          f"time_ms={metrics['total_completion_time_ms']} | "
          f"reassigned={metrics['reassigned_task_count']} | "
          f"duplicates={metrics['duplicate_results_dropped']} | "
          f"idle_ms={metrics['worker_idle_time_ms']}"
          + (f" | {metrics['note']}" if metrics["note"] else ""))
    return 0 if status == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())

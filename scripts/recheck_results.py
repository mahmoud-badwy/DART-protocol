"""Re-check every saved run folder with the current check_run.py (no network needed).

Usage: python3 scripts/recheck_results.py [results] [--out results/summary_recheck.csv]

For each results/<scenario>_<timestamp>_seed<n>/ folder this rewrites its metrics.json,
writes one summary row per run (run_dir relative to the project), prints the
min / median / max per scenario, and exits 1 if any run fails.
"""
import argparse
import csv
import json
import os
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import check_run          # noqa: E402
import summarize_results  # noqa: E402

RUN_NAME = re.compile(r"^(?P<scenario>[a-z]+\d*)_\d{8}_\d{6}_seed(?P<seed>\d+)$")


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("results", nargs="?", default="results", type=Path)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()
    out = args.out or args.results / "summary_recheck.csv"

    runs = sorted(p for p in args.results.iterdir() if p.is_dir() and RUN_NAME.match(p.name))
    if not runs:
        print(f"no run folders in {args.results}")
        return 1
    rows, failed = [], 0
    for run_dir in runs:
        m = RUN_NAME.match(run_dir.name)
        metrics = check_run.check(run_dir, m["scenario"], m["seed"], m["seed"],
                                  expected_workers=args.workers)
        metrics["run_dir"] = Path(os.path.relpath(run_dir)).as_posix()
        metrics["server_log"] = Path(metrics["server_log"]).as_posix() if metrics["server_log"] else ""
        (run_dir / "metrics.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
        rows.append(metrics)
        failed += metrics["status"] != "PASS"
        print(f"{metrics['status']} | {run_dir.name}" + (f" | {metrics['note']}" if metrics["note"] else ""))

    with out.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=check_run.SUMMARY_FIELDS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    sys.argv = ["summarize_results.py", str(out)]
    summarize_results.main()
    print(f"\n{len(rows)} runs, {failed} failed -> {out}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

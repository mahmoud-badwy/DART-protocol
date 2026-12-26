"""Print min / median / max of each metric per scenario from a summary CSV.

Usage: python3 scripts/summarize_results.py [results/summary.csv]
Also writes <summary>_stats.csv next to the input, for the report and graphs.
"""
import csv
import statistics
import sys
from collections import defaultdict
from pathlib import Path

METRICS = ["total_completion_time_ms", "reassigned_task_count",
           "duplicate_results_dropped", "worker_idle_time_ms",
           "worker_compute_time_ms", "retransmissions", "executions", "cache_hits",
           "give_ups", "max_result_tries", "tasks_done"]


def main():
    path = Path(sys.argv[1] if len(sys.argv) > 1 else "results/summary.csv")
    with path.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    groups = defaultdict(list)
    for row in rows:
        groups[row["scenario"]].append(row)

    out_rows = []
    for scenario, items in groups.items():
        passed = sum(r["status"] == "PASS" for r in items)
        print(f"\n{scenario}: {len(items)} runs, {passed} PASS")
        for metric in METRICS:
            values = [float(r[metric]) for r in items if r.get(metric) not in ("", None)]
            if not values:
                continue
            lo, med, hi = min(values), statistics.median(values), max(values)
            print(f"  {metric:28s} min={lo:<10g} median={med:<10g} max={hi:g}")
            out_rows.append(dict(scenario=scenario, metric=metric, runs=len(values),
                                 passed=passed, min=lo, median=med, max=hi))

    stats = path.with_name(path.stem + "_stats.csv")
    with stats.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=["scenario", "metric", "runs",
                                                    "passed", "min", "median", "max"])
        writer.writeheader()
        writer.writerows(out_rows)
    print(f"\nwrote {stats}")


if __name__ == "__main__":
    main()

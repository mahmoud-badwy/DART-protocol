#!/usr/bin/env python3
"""Create reproducible DART report figures from the verified experiment CSV.

Usage from the project root:
    python -m pip install matplotlib
    python scripts/plot_results.py
    python scripts/plot_results.py --input results/summary_recheck.csv
"""
import argparse
import csv
import math
from collections import defaultdict
from pathlib import Path
from statistics import median

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import MaxNLocator

ROOT = Path(__file__).resolve().parents[1]
MAIN = ["baseline", "crash", "loss10", "delay150"]
SWEEP = ["loss0", "loss5", "loss10", "loss15", "loss20"]
LABELS = ["Baseline", "Worker crash", "10% packet loss", "150 ms delay"]
COLORS = ["#376F91", "#C78337", "#B65258", "#7768A6"]
INK = "#243D4A"
TEAL = "#147B84"
MUTED = "#5A6D76"
GRID = "#DCE5E8"
METRICS = (
    ("total_completion_time_ms", "completion time", "Seconds", 1000, 3),
    ("reassigned_task_count", "reassigned tasks", "Tasks", 1, 1),
    ("duplicate_results_dropped", "duplicate results dropped", "Results", 1, 1),
    ("worker_idle_time_ms", "recorded worker idle time", "Seconds (sum across workers)", 1000, 3),
)

plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 11, "text.color": INK,
    "axes.labelcolor": INK, "axes.edgecolor": GRID, "xtick.color": MUTED,
    "ytick.color": INK, "figure.facecolor": "white", "savefig.facecolor": "white",
    "axes.facecolor": "white", "axes.titleweight": "bold",
})


def read_runs(path):
    groups = defaultdict(list)
    with path.open(newline="", encoding="utf-8-sig") as file:
        reader = csv.DictReader(file)
        required = {"scenario", "run", "status", "tasks_done", "exactly_once"}
        required.update(m[0] for m in METRICS)
        if not required.issubset(reader.fieldnames or []):
            raise ValueError("CSV is missing required columns.")
        seen = set()
        for row in reader:
            scenario = row["scenario"]
            if scenario not in set(MAIN + SWEEP):
                continue
            run_id = (scenario, row["run"])
            if run_id in seen:
                raise ValueError(f"Duplicate run identifier: {run_id}")
            seen.add(run_id)
            if row["status"].upper() != "PASS" or int(row["tasks_done"]) != 1000 or row["exactly_once"].lower() != "true":
                raise ValueError(f"Unexpected failed or incomplete run: {run_id}; investigate before plotting.")
            values = {key: float(row[key]) for key, *_ in METRICS}
            if any(not math.isfinite(x) or x < 0 for x in values.values()):
                raise ValueError(f"Invalid metric for {run_id}")
            groups[scenario].append(values)
    for scenario in set(MAIN + SWEEP):
        if len(groups[scenario]) < 5:
            raise ValueError(f"{scenario}: fewer than 5 runs.")
    return groups


def stats(groups, scenarios, key, divisor):
    all_values = [[r[key] / divisor for r in groups[s]] for s in scenarios]
    return [(min(a), median(a), max(a)) for a in all_values]


def fmt(value, places):
    if value == int(value):
        return f"{int(value):,}"
    return f"{value:,.{places}f}".rstrip("0").rstrip(".")


def title(fig, a, b):
    fig.text(0.075, 0.93, a, fontsize=19, weight="bold", color=INK)
    fig.text(0.075, 0.865, b, fontsize=11, color=MUTED)


def footer(fig, source, extra=""):
    fig.text(0.075, 0.038, f"Source: {source}  |  DART v1.0", fontsize=8.3, color=MUTED)
    if extra:
        fig.text(0.075, 0.085, extra, fontsize=9, color=MUTED)


def clean_axis(ax):
    for spine in ("top", "right", "left"):
        ax.spines[spine].set_visible(False)
    ax.tick_params(axis="both", length=0)
    ax.set_axisbelow(True)


def save(fig, out, name):
    fig.savefig(out / f"{name}.png", dpi=240)
    fig.savefig(out / f"{name}.svg")
    plt.close(fig)


def scenario_plot(groups, metric, output, source, name, heading, extra=""):
    key, _, unit, divisor, precision = metric
    values = stats(groups, MAIN, key, divisor)
    fig, ax = plt.subplots(figsize=(10.6, 4.9))
    fig.subplots_adjust(left=0.245, right=0.69, top=0.77, bottom=0.22)
    n = [len(groups[s]) for s in MAIN]
    title(fig, heading, f"Four required scenarios  |  {'Five runs each' if all(i == 5 for i in n) else 'Runs: ' + ', '.join(map(str, n))}  |  Median and min-max")
    y = range(len(MAIN))
    for i, (lo, med, hi) in enumerate(values):
        ax.barh(i, med, color=COLORS[i], height=.42, alpha=.88, zorder=2)
        ax.errorbar(med, i, xerr=[[med-lo], [hi-med]], color=INK, capsize=6,
                    linewidth=1.5, marker="o", markersize=5, zorder=3)
    peak = max(x[2] for x in values)
    ax.set_xlim(-peak*.045 if peak else -.05, peak*1.10 if peak else 1)
    ax.xaxis.set_major_locator(MaxNLocator(nbins=5, integer=divisor == 1))
    ax.set_yticks(list(y), LABELS)
    ax.invert_yaxis()
    ax.set_xlabel(unit, labelpad=7)
    ax.grid(axis="x", color=GRID, linewidth=.9)
    clean_axis(ax)
    # Values remain visible even when low or zero relative to the largest scenario.
    ax.text(1.06, 1.035, "Min / median / max", transform=ax.transAxes, fontsize=9.5,
            color=MUTED, weight="bold", ha="left")
    for i, (lo, med, hi) in enumerate(values):
        ax.text(1.06, i, f"{fmt(lo,precision)} / {fmt(med,precision)} / {fmt(hi,precision)}",
                transform=ax.get_yaxis_transform(), ha="left", va="center", fontsize=10.2, color=INK)
    footer(fig, source, extra)
    save(fig, output, name)


def sweep_plot(groups, metric, output, source, name, heading, extra=""):
    key, _, unit, divisor, precision = metric
    values = stats(groups, SWEEP, key, divisor)
    x = [0, 5, 10, 15, 20]
    lo, med, hi = zip(*values)
    fig, ax = plt.subplots(figsize=(10.6, 4.9))
    fig.subplots_adjust(left=.11, right=.94, top=.76, bottom=.23)
    n = [len(groups[s]) for s in SWEEP]
    title(fig, heading, f"Loss-rate sweep  |  {'Five runs at each loss rate' if all(i == 5 for i in n) else 'Runs: ' + ', '.join(map(str, n))}")
    ax.fill_between(x, lo, hi, alpha=.15, color=TEAL, label="Min-max range")
    ax.errorbar(x, med, yerr=[[b-a for a,b in zip(lo,med)], [c-b for b,c in zip(med,hi)]],
                fmt="o-", color=TEAL, linewidth=2.1, markersize=7, capsize=5, label="Median", zorder=3)
    peak = max(hi)
    for xi, mi, high in zip(x, med, hi):
        ax.annotate(fmt(mi, precision), (xi, high), xytext=(0, 7), textcoords="offset points",
                    ha="center", color=INK, weight="bold", fontsize=10)
    ax.set_xlim(-1.2, 21.2)
    ax.set_ylim(-peak*.04 if peak else -.05, peak*1.24 if peak else 1)
    ax.set_xticks(x, [f"{i}%" for i in x])
    ax.set_xlabel("Configured packet loss", labelpad=6)
    ax.set_ylabel(unit)
    ax.yaxis.set_major_locator(MaxNLocator(nbins=6, integer=divisor == 1))
    ax.grid(axis="y", color=GRID, linewidth=.9)
    clean_axis(ax)
    ax.legend(loc="upper left", frameon=False, fontsize=10)
    footer(fig, source, extra)
    save(fig, output, name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "results" / "summary_recheck.csv")
    parser.add_argument("--out", type=Path, default=ROOT / "results" / "graphs")
    args = parser.parse_args()
    groups = read_runs(args.input)
    args.out.mkdir(parents=True, exist_ok=True)
    source = args.input.name
    scenario_plot(groups, METRICS[0], args.out, source, "01_completion_time_by_scenario",
                  "Completion time by scenario", "Elapsed time from job start to final task commit; excludes ACK drain.")
    sweep_plot(groups, METRICS[0], args.out, source, "02_completion_time_by_loss",
               "Completion time vs. packet loss", "The 10% loss runs are shared with the required scenarios.")
    scenario_plot(groups, METRICS[1], args.out, source, "03_reassigned_tasks_by_scenario",
                  "Reassigned tasks by scenario", "Distinct tasks reassigned to another worker; not total retry dispatches.")
    sweep_plot(groups, METRICS[1], args.out, source, "04_reassigned_tasks_by_loss",
               "Reassigned tasks vs. packet loss", "Distinct tasks reassigned to another worker; not total retry dispatches.")
    scenario_plot(groups, METRICS[2], args.out, source, "05_duplicate_results_by_scenario",
                  "Duplicate results dropped by scenario", "Valid duplicate results acknowledged but not committed again.")
    scenario_plot(groups, METRICS[3], args.out, source, "06_worker_idle_time_by_scenario",
                  "Recorded worker idle time by scenario", "Sum of measured result-to-next-dispatch intervals, not per-worker mean or full lifetime.")
    print(f"Created six PNG and six SVG charts in {args.out}")


if __name__ == "__main__":
    main()

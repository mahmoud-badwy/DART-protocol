# DART experiment graphs

These six figures use the verified results in `results/summary_recheck.csv` (40 distinct runs, five runs per scenario). The 10% loss runs are shared by the four required scenarios and the loss-rate sweep, not counted twice.

| Figure | Metric |
|---|---|
| 01 | Total completion time in the four required scenarios |
| 02 | Total completion time vs. 0%, 5%, 10%, 15% and 20% packet loss |
| 03 | Distinct reassigned task count in the four required scenarios |
| 04 | Distinct reassigned task count vs. packet loss |
| 05 | Duplicate results dropped in the four required scenarios |
| 06 | Recorded worker idle time summed across workers in the four required scenarios |

Each chart includes the median and minimum-maximum range (not confidence intervals or standard deviation). Time measurements are converted from milliseconds to seconds. The completion time excludes the final ACK drain period. Worker idle time is the sum of recorded intervals between sending a result and receiving the next valid dispatch; it is not the mean per worker, nor complete process lifetime idle time. The loss percentages are the configured netem rates, not estimates of observed packet loss. Run labels are not proof that the kernel's netem random generator was seeded.

For GitHub / Word / slides, use the PNGs (240 dpi; 2544 x 1176 pixels). SVG files retain vector quality for scaling. The data and source files in the repository are unchanged.

## Reproduce

From the repository root:

```bash
python -m pip install matplotlib
python scripts/plot_results.py
```

Optional alternative input/output:

```bash
python scripts/plot_results.py --input results/summary_recheck.csv --out results/graphs
```

The script reads the rechecked CSV rather than the older summary, verifies that the required scenario groups contain at least five complete passing runs with exactly-once results, then calculates statistics using the raw rows.

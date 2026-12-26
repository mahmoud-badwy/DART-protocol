#!/usr/bin/env bash
# DART Phase 2 experiment runner (Linux / WSL2).
#
# Runs each scenario N times (seeds 1..N) with 1 server + 4 workers, applies
# netem, captures pcap for the first runs, checks exactly-once completion and
# writes one summary row per run.
#
# Usage:
#   scripts/run_experiments.sh                      # baseline crash loss10 delay150, 5 runs each
#   scripts/run_experiments.sh --sweep              # loss0 loss5 loss10 loss15 loss20, 5 runs each
#   scripts/run_experiments.sh --all                # both of the above
#   scripts/run_experiments.sh --runs 1 baseline crash
#
# Options:
#   --runs N        runs per scenario (default 5, seeds 1..N)
#   --timeout S     seconds before a run is stopped and marked FAIL (default 120)
#   --pcap-runs N   capture pcap for runs 1..N (default 2; 0 = never)
#   --sweep         add the packet-loss sweep scenarios
#   --all           main scenarios + sweep
#
# Scenario names: baseline, crash, lossN (N% loss), delayN (N ms on server->worker).
# Output: results/<scenario>_<timestamp>_seed<n>/ and results/summary_<timestamp>.csv
# Needs: python3, iproute2 (tc), tcpdump, and sudo rights for tc/tcpdump.
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(dirname "$HERE")"
cd "$ROOT"

RUNS=5
TIMEOUT=120
PCAP_RUNS=2
WORKERS=4
IFACE="${IFACE:-lo}"
RESULTS="${RESULTS:-$ROOT/results}"
MAIN_SCENARIOS="baseline crash loss10 delay150"
SWEEP_SCENARIOS="loss0 loss5 loss10 loss15 loss20"
SCENARIOS=""

while [ $# -gt 0 ]; do
  case "$1" in
    --runs)      RUNS="$2"; shift 2 ;;
    --timeout)   TIMEOUT="$2"; shift 2 ;;
    --pcap-runs) PCAP_RUNS="$2"; shift 2 ;;
    --sweep)     SCENARIOS="$SCENARIOS $SWEEP_SCENARIOS"; shift ;;
    --all)       SCENARIOS="$SCENARIOS $MAIN_SCENARIOS $SWEEP_SCENARIOS"; shift ;;
    -h|--help)   sed -n '2,24p' "$0"; exit 0 ;;
    -*)          echo "unknown option: $1" >&2; exit 2 ;;
    *)           SCENARIOS="$SCENARIOS $1"; shift ;;
  esac
done
[ -n "${SCENARIOS// /}" ] || SCENARIOS="$MAIN_SCENARIOS"
# Drop repeated names (e.g. loss10 in both lists), keep order.
SCENARIOS="$(echo $SCENARIOS | tr ' ' '\n' | awk '!seen[$0]++' | tr '\n' ' ')"

PORT="$(python3 -c 'import config; print(config.SERVER_PORT)')"
NUM_TASKS="$(python3 -c 'import config; print(config.NUM_TASKS)')"
SUDO=""
[ "$(id -u)" -eq 0 ] || SUDO="sudo"

HAVE_TCPDUMP=1
command -v tcpdump >/dev/null || { HAVE_TCPDUMP=0; echo "warning: tcpdump not found, no pcap will be captured"; }
command -v tc >/dev/null || { echo "error: tc not found (install iproute2)"; exit 1; }
if [ -n "$SUDO" ]; then sudo -v || { echo "error: sudo is needed for tc/tcpdump"; exit 1; }; fi

mkdir -p "$RESULTS"
STAMP="$(date +%Y%m%d_%H%M%S)"
SUMMARY="$RESULTS/summary_${STAMP}.csv"

SERVER_PID=""; WORKER_PIDS=""; TCPDUMP_PID=""

cleanup_run() {
  for pid in $WORKER_PIDS $SERVER_PID; do kill "$pid" 2>/dev/null || true; done
  sleep 0.3
  for pid in $WORKER_PIDS $SERVER_PID; do kill -9 "$pid" 2>/dev/null || true; done
  for pid in $WORKER_PIDS $SERVER_PID; do wait "$pid" 2>/dev/null || true; done
  if [ -n "$TCPDUMP_PID" ]; then
    sleep 0.5                                  # let the last packets be written
    $SUDO kill -INT "$TCPDUMP_PID" 2>/dev/null || true
    wait "$TCPDUMP_PID" 2>/dev/null || true
  fi
  SERVER_PID=""; WORKER_PIDS=""; TCPDUMP_PID=""
  "$HERE/netem_clear.sh"
}
trap 'echo; echo "interrupted, cleaning up"; cleanup_run; exit 130' INT TERM
trap 'cleanup_run' EXIT

count_results() {  # accepted results so far, from the server's text log
  local n
  n="$(grep -c '| RESULT |' "$1/server/console.log" 2>/dev/null || true)"
  echo "${n:-0}"
}

run_one() {
  local sc="$1" run="$2" seed="$2"
  local dir="$RESULTS/${sc}_$(date +%Y%m%d_%H%M%S)_seed${seed}"
  local note=""
  mkdir -p "$dir/server"
  for i in $(seq 1 "$WORKERS"); do mkdir -p "$dir/worker_$i"; done

  "$HERE/netem_apply.sh" "$sc" > "$dir/netem.txt" 2>&1 || {
    echo "FAIL | $sc seed=$seed | netem_apply failed, see $dir/netem.txt"
    cat "$dir/netem.txt"; return 1; }

  if [ "$HAVE_TCPDUMP" -eq 1 ] && [ "$run" -le "$PCAP_RUNS" ]; then
    $SUDO tcpdump -i "$IFACE" -U -w "$dir/capture.pcap" udp port "$PORT" \
      > "$dir/tcpdump.txt" 2>&1 &
    TCPDUMP_PID=$!
    sleep 1
  fi

  # Each process runs in its own folder so its logs land there.
  (cd "$dir/server" && DART_SEED="$seed" exec python3 -u "$ROOT/server.py" > console.log 2>&1) &
  SERVER_PID=$!
  local waited=0
  until grep -q 'LISTEN' "$dir/server/console.log" 2>/dev/null; do
    sleep 0.1; waited=$((waited + 1))
    if ! kill -0 "$SERVER_PID" 2>/dev/null || [ "$waited" -gt 100 ]; then
      note="server did not start"; break
    fi
  done

  if [ -z "$note" ]; then
    for i in $(seq 1 "$WORKERS"); do
      (cd "$dir/worker_$i" && DART_SEED="$seed" exec python3 -u "$ROOT/worker.py" > console.log 2>&1) &
      WORKER_PIDS="$WORKER_PIDS $!"
    done

    local start=$SECONDS
    if [ "$sc" = "crash" ]; then
      # Kill worker 1 once about half the tasks are done (or after 5 s at most).
      local victim; victim="$(echo $WORKER_PIDS | cut -d' ' -f1)"
      while kill -0 "$SERVER_PID" 2>/dev/null \
            && [ "$(count_results "$dir")" -lt $((NUM_TASKS / 2)) ] \
            && [ $((SECONDS - start)) -lt 5 ]; do
        sleep 0.02
      done
      if kill -9 "$victim" 2>/dev/null; then
        { wait "$victim"; } 2>/dev/null
        echo "$(date '+%F %T') kill -9 worker_1 (pid $victim) after $(count_results "$dir") results" \
          > "$dir/crash.txt"
      fi
    fi

    while kill -0 "$SERVER_PID" 2>/dev/null; do
      if [ $((SECONDS - start)) -ge "$TIMEOUT" ]; then
        note="timeout after ${TIMEOUT}s"; break
      fi
      sleep 0.1
    done
  fi

  cleanup_run
  python3 "$HERE/check_run.py" "$dir" --scenario "$sc" --run "$run" --seed "$seed" \
    --workers "$WORKERS" --summary "$SUMMARY" ${note:+--note "$note"}
}

echo "DART experiments | scenarios: $SCENARIOS| runs: $RUNS | timeout: ${TIMEOUT}s | iface: $IFACE"
FAILS=0
for sc in $SCENARIOS; do
  for run in $(seq 1 "$RUNS"); do
    run_one "$sc" "$run" || FAILS=$((FAILS + 1))
  done
done

echo
python3 "$HERE/summarize_results.py" "$SUMMARY"
echo
echo "summary: $SUMMARY"
echo "failed runs: $FAILS"
[ "$FAILS" -eq 0 ]

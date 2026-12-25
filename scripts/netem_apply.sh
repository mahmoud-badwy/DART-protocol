#!/usr/bin/env bash
# Apply the network conditions for one DART test scenario (Linux / WSL2 only).
#
# Usage: scripts/netem_apply.sh <scenario>
#   baseline | crash   no netem (crash is handled by run_experiments.sh)
#   lossN              drop N% of packets in both directions, e.g. loss10
#   delayN             delay only packets leaving the server (source port
#                      SERVER_PORT) by N ms, e.g. delay150
#
# Environment: IFACE (default lo), SERVER_PORT (default from config.py).
set -euo pipefail

SC="${1:?usage: netem_apply.sh <baseline|crash|lossN|delayN>}"
IFACE="${IFACE:-lo}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(dirname "$HERE")"
PORT="${SERVER_PORT:-$(cd "$ROOT" && python3 -c 'import config; print(config.SERVER_PORT)')}"

SUDO=""
[ "$(id -u)" -eq 0 ] || SUDO="sudo"

# Always start from a clean interface.
"$HERE/netem_clear.sh"

case "$SC" in
  baseline|crash)
    echo "netem: none ($SC)"
    ;;
  loss[0-9]*)
    PCT="${SC#loss}"
    if [ "$PCT" -eq 0 ]; then
      echo "netem: none (0% loss)"
    else
      $SUDO tc qdisc add dev "$IFACE" root netem loss "${PCT}%"
      echo "netem: loss ${PCT}% on $IFACE"
    fi
    ;;
  delay[0-9]*)
    MS="${SC#delay}"
    $SUDO tc qdisc add dev "$IFACE" root handle 1: prio
    $SUDO tc qdisc add dev "$IFACE" parent 1:3 handle 30: netem delay "${MS}ms"
    $SUDO tc filter add dev "$IFACE" protocol ip parent 1:0 prio 1 \
      u32 match ip sport "$PORT" 0xffff flowid 1:3
    echo "netem: delay ${MS}ms on packets from port $PORT on $IFACE"
    ;;
  *)
    echo "unknown scenario: $SC" >&2
    exit 2
    ;;
esac

$SUDO tc qdisc show dev "$IFACE"

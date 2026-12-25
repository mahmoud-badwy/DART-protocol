#!/usr/bin/env bash
# Remove any netem / qdisc rules from the test interface (Linux / WSL2 only).
# Safe to run when nothing is applied.
#
# Usage: scripts/netem_clear.sh        Environment: IFACE (default lo)
set -uo pipefail

IFACE="${IFACE:-lo}"
SUDO=""
[ "$(id -u)" -eq 0 ] || SUDO="sudo"

$SUDO tc qdisc del dev "$IFACE" root 2>/dev/null || true

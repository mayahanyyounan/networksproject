#!/usr/bin/env bash
# run_experiments.sh - runs every RJDAP scenario, then the analysis.
# Usage: sudo ./run_experiments.sh          (needs root for netem + tcpdump; run inside WSL2/Linux)
# Override repeat counts with env vars, e.g.:  sudo RUNS=5 SWEEP_RUNS=3 FRAG_RUNS=1 ./run_experiments.sh
set -u
cd "$(dirname "$0")"

RUNS=${RUNS:-5}              # repeats for the four required scenarios
SWEEP_RUNS=${SWEEP_RUNS:-3}  # repeats per loss level in the sweep
FRAG_RUNS=${FRAG_RUNS:-1}    # repeats for the fragmentation feature test
PY=${PY:-python3}

if [ "$(id -u)" -ne 0 ]; then
    echo "Please run with sudo (netem and tcpdump need root)." >&2
    exit 1
fi
command -v tcpdump >/dev/null || echo "WARNING: tcpdump not found - no pcaps will be saved (sudo apt install tcpdump)"

# always start and finish with a clean loopback qdisc
tc qdisc del dev lo root 2>/dev/null || true

mkdir -p results
{
    echo "date: $(date -Is)"
    echo "kernel: $(uname -a)"
    echo "python: $($PY --version 2>&1)"
    echo "tc: $(tc -V 2>&1)"
    echo "RUNS=$RUNS SWEEP_RUNS=$SWEEP_RUNS FRAG_RUNS=$FRAG_RUNS"
} > results/environment.txt

FAILED=0
run() {
    echo
    echo "################ $* ################"
    "$@" || { echo "!!! FAILED: $*"; FAILED=$((FAILED+1)); }
    tc qdisc del dev lo root 2>/dev/null || true
}

run $PY baseline_test.py "$RUNS"
run $PY worker_crash_test.py "$RUNS"
run $PY loss_test.py "$RUNS"
run $PY test_delayed_ack.py "$RUNS"
run $PY test_fragmentation.py "$FRAG_RUNS"
run $PY test_loss_sweep.py "$SWEEP_RUNS"

echo
echo "################ analysis ################"
$PY analyze.py

echo
echo "pcaps saved per scenario (need >= 2 each):"
find results -name capture.pcap | sed -E 's#results/(.*)_[0-9]{8}_[0-9]{6}_run[0-9]+/capture.pcap#\1#' | sort | uniq -c

echo
echo "Scenarios failed: $FAILED"
exit $FAILED

#!/usr/bin/env bash
set -euo pipefail

# Heavy JMH run with sensible defaults and a soft timeout guard.
# Expected wall time: ~80-120s on typical laptops.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

# JMH_RESULT_FILE is an internal preflight override (use a space-free path
# because sbt parses this command string). CI retains /tmp/jmh.json.
SBTCMD=(
  sbt -Dsbt.log.noformat=true \
  "jmh/jmh:run -i 5 -wi 5 -r 2s -w 2s -f1 -t1 -rf json -rff ${JMH_RESULT_FILE:-/tmp/jmh.json} \
  io.toonformat.toon4s.jmh.EncodeDecodeBench.decode_tabular \
  io.toonformat.toon4s.jmh.EncodeDecodeBench.decode_list \
  io.toonformat.toon4s.jmh.EncodeDecodeBench.decode_nested \
  io.toonformat.toon4s.jmh.EncodeDecodeBench.encode_object"
)

# Soft timeout guard (~150s). Use Bash's builtin read on a private FIFO.
# Opening the FIFO read/write before starting the guard makes cancellation
# signal-free: even a guard that has not started reading yet receives the
# newline. No forked sleep can outlive the guard and retain pipes or locks.
TIMER_DIR=$(mktemp -d)
TIMER_OPEN=
GUARD=
cleanup_guard() {
  if [[ -n "$TIMER_OPEN" ]]; then
    # One byte cannot fill the FIFO, and our read end prevents SIGPIPE even
    # if the guard has already timed out.
    printf '\n' >&8
    if [[ -n "$GUARD" ]]; then wait "$GUARD" 2>/dev/null || true; fi
    exec 8>&-
  fi
  rm -rf -- "$TIMER_DIR"
}
trap cleanup_guard EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
mkfifo "$TIMER_DIR/wait"
# Reserve fd 8 within this helper; do not pass the timer FIFO to sbt.
exec 8<> "$TIMER_DIR/wait"
TIMER_OPEN=1
(
  if ! IFS= read -r -t 150 -u 8 _; then
    echo "[jmh-heavy] Soft timeout reached; if still running, consider reducing benches or forks." >&2
  fi
) & GUARD=$!

"${SBTCMD[@]}" 8>&- || RC=$?
exit ${RC:-0}

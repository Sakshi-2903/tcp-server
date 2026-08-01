#!/usr/bin/env bash
# run_ladder.sh -- benchmark ladder against an already-running server.
#
# Usage:  ./run_ladder.sh naive_server
#         LADDER="4000 6000" ./run_ladder.sh naive_server
#
# v2 fix: the server is now POLLED once per second for the whole run and the
# MAXIMUM thread count / RSS is reported. The old single mid-run sample fired
# while the connect phase was still in progress at high connection counts,
# producing thread counts far below the real value.

set -u

SERVER_NAME="${1:-naive_server}"
DURATION=10
WARMUP=3
THREADS=4
PAYLOAD=64
REPEATS="${REPEATS:-3}"
read -r -a LADDER <<< "${LADDER:-100 500 1000 2000 4000 6000}"

LOG="ladder_${SERVER_NAME}_$(date +%Y%m%d_%H%M%S).log"

PID="$(pgrep -x "$SERVER_NAME" | head -1)"
if [ -z "$PID" ]; then
  echo "ERROR: no process named '$SERVER_NAME' running."
  echo "Start it first:  ./build/$SERVER_NAME 9000 > server.log 2>&1"
  exit 1
fi

{
  echo "==============================================="
  echo "ladder: $SERVER_NAME (pid $PID)   $(date)"
  echo "kernel: $(uname -r)  nproc: $(nproc)"
  echo "ulimit -n: $(ulimit -n)   ulimit -s: $(ulimit -s)"
  echo "warmup ${WARMUP}s, measure ${DURATION}s, ${THREADS} client threads,"
  echo "${PAYLOAD}B payload, ${REPEATS} repeats, rungs: ${LADDER[*]}"
  echo "==============================================="
} | tee "$LOG"

for C in "${LADDER[@]}"; do
  for R in $(seq 1 "$REPEATS"); do
    echo "" | tee -a "$LOG"
    echo "### conns=$C  repeat=$R/$REPEATS ###" | tee -a "$LOG"

    SAMPLE=$(mktemp)
    FLAG=$(mktemp)

    # Poll for the whole run, keep the peak. This is the fix -- a single
    # sample can land during the connect phase and badly undercount.
    ( MAXT=0; MAXR=0; MAXV=0
      while [ -e "$FLAG" ]; do
        if [ -r "/proc/$PID/status" ]; then
          T=$(awk '/^Threads:/{print $2}' "/proc/$PID/status")
          RS=$(awk '/^VmRSS:/{print $2}'  "/proc/$PID/status")
          VS=$(awk '/^VmSize:/{print $2}' "/proc/$PID/status")
          [ -n "${T:-}"  ] && [ "$T"  -gt "$MAXT" ] && MAXT=$T
          [ -n "${RS:-}" ] && [ "$RS" -gt "$MAXR" ] && MAXR=$RS
          [ -n "${VS:-}" ] && [ "$VS" -gt "$MAXV" ] && MAXV=$VS
        fi
        sleep 1
      done
      printf 'peak threads=%s  peak VmRSS=%s kB (%.1f MB)  peak VmSize=%s kB (%.2f GB)' \
        "$MAXT" "$MAXR" "$(echo "$MAXR" | awk '{print $1/1024}')" \
        "$MAXV" "$(echo "$MAXV" | awk '{print $1/1048576}')" > "$SAMPLE"
    ) &
    SAMPLER=$!

    ./build/bench_client -c "$C" -t "$THREADS" -d "$DURATION" \
                         -w "$WARMUP" -s "$PAYLOAD" 2>&1 | tee -a "$LOG"

    rm -f "$FLAG"          # tells the sampler to stop
    wait $SAMPLER 2>/dev/null
    echo "server peak             : $(cat "$SAMPLE")" | tee -a "$LOG"
    rm -f "$SAMPLE"

    sleep 6
  done
done

echo "" | tee -a "$LOG"
echo "done -> $LOG" | tee -a "$LOG"
echo ""
echo "Summary:"
grep -E '^### |^throughput|^latency p50|^latency p99|^connect phase|^server peak' "$LOG"
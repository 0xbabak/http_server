#!/usr/bin/env bash
# Benchmark cserve with 1,000 concurrent keep-alive clients.
#
#   ./bench/run_bench.sh                 # defaults below
#   SERVER_THREADS=4 CONNS=1000 DURATION=15 ./bench/run_bench.sh
#
# Uses wrk if it is installed (for an independent measurement) and the
# bundled bin/loadgen otherwise or in addition.
set -euo pipefail
cd "$(dirname "$0")/.."

PORT=${PORT:-18080}
NCPU=$(nproc)
SERVER_THREADS=${SERVER_THREADS:-$(( NCPU / 2 > 0 ? NCPU / 2 : 1 ))}
CLIENT_THREADS=${CLIENT_THREADS:-$(( NCPU - SERVER_THREADS > 0 ? NCPU - SERVER_THREADS : 1 ))}
CONNS=${CONNS:-1000}
DURATION=${DURATION:-10}
URLPATH=${URLPATH:-/}

make -s all

ulimit -n "$(ulimit -Hn)" 2>/dev/null || true

./bin/cserve -p "$PORT" -b 127.0.0.1 -t "$SERVER_THREADS" -T 30 &
SERVER_PID=$!
trap 'kill -TERM $SERVER_PID 2>/dev/null || true; wait $SERVER_PID 2>/dev/null || true' EXIT
sleep 0.5

echo "== cserve: $SERVER_THREADS worker threads | client: $CLIENT_THREADS threads, $CONNS connections, ${DURATION}s =="
echo

# Short warm-up so the first second isn't spent in connection setup.
./bin/loadgen -q -c "$CONNS" -t "$CLIENT_THREADS" -d 2 "http://127.0.0.1:$PORT$URLPATH" > /dev/null || true

./bin/loadgen -c "$CONNS" -t "$CLIENT_THREADS" -d "$DURATION" "http://127.0.0.1:$PORT$URLPATH"

if command -v wrk > /dev/null; then
    echo
    echo "== wrk =="
    wrk -t "$CLIENT_THREADS" -c "$CONNS" -d "${DURATION}s" --latency "http://127.0.0.1:$PORT$URLPATH"
fi
echo

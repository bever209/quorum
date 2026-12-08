#!/usr/bin/env bash
# Run a local 5-node cluster with durable storage.
#   scripts/cluster.sh start | stop | kill <n> | restart <n> | status
set -euo pipefail
cd "$(dirname "$0")/.."
N=${N:-5}
BIN=./bin
DATA=${DATA:-./data}
PEERS=$(for i in $(seq 1 $N); do printf "n$i=127.0.0.1:$((7000+i)),"; done | sed 's/,$//')
export QUORUM_PEERS=$PEERS

start_node() {
  local i=$1
  mkdir -p "$DATA/n$i" logs
  $BIN/quorumd --id "n$i" --peers "$PEERS" --http "127.0.0.1:$((8000+i))" --data "$DATA/n$i" -v \
    >"logs/n$i.log" 2>&1 &
  echo $! >"logs/n$i.pid"
}

case "${1:-}" in
  start)
    go build -o $BIN/ ./cmd/...
    for i in $(seq 1 $N); do start_node "$i"; done
    echo "started $N nodes; peers: $PEERS"
    echo "status: $BIN/quorumctl status   (QUORUM_PEERS is exported by this script; set it in your shell too)"
    ;;
  stop)
    for f in logs/n*.pid; do kill "$(cat "$f")" 2>/dev/null || true; rm -f "$f"; done
    ;;
  kill)   # SIGKILL: no graceful shutdown, like a power loss
    kill -9 "$(cat "logs/n$2.pid")" && rm -f "logs/n$2.pid"
    ;;
  restart)
    start_node "$2"
    ;;
  status)
    $BIN/quorumctl status
    ;;
  *)
    echo "usage: $0 start|stop|kill <n>|restart <n>|status"; exit 2;;
esac

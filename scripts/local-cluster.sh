#!/usr/bin/env bash
# Starts a real 3-process cluster talking over HTTP on localhost.
#   ./scripts/local-cluster.sh        then e.g.
#   curl -X PUT localhost:9001/kv/city -d Antalya
#   curl localhost:9003/kv/city       (followers forward to the leader)
set -euo pipefail
cd "$(dirname "$0")/.."
go build -o raftkv ./cmd/raftkv
P="n1=http://localhost:9001,n2=http://localhost:9002,n3=http://localhost:9003"
peers() { echo "$P" | tr ',' '\n' | grep -v "^$1=" | paste -sd, -; }
trap 'kill 0' EXIT
for i in 1 2 3; do
  ./raftkv node -id n$i -addr :900$i -peers "$(peers n$i)" -data ./data -v &
done
wait

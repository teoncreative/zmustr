#!/usr/bin/env bash
# Runs every test against a Redis and a Postgres started just for them. Needs
# redis-server or valkey-server, and Postgres. Extra arguments go to cargo test.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'kill $(jobs -p) 2>/dev/null; wait 2>/dev/null; rm -rf "$work"' EXIT
# below the range outgoing connections take theirs from
port=$((10000 + RANDOM % 20000))
server=$(command -v redis-server || command -v valkey-server)
"$server" --port $port --bind 127.0.0.1 --databases 64 --save "" --dir "$work" > "$work/redis.log" &
initdb -D "$work/pg" -U zmustr --auth trust ${PGSHARE:+-L "$PGSHARE"} > "$work/initdb.log"
postgres -D "$work/pg" -p $((port + 1)) -k "$work" -c listen_addresses=127.0.0.1 -c fsync=off > "$work/pg.log" 2>&1 &
for _ in $(seq 100); do
    (exec 3<> /dev/tcp/127.0.0.1/$((port + 1))) 2> /dev/null && break
    sleep .1
done
sleep .5
export ZMUSTR_TEST_REDIS="redis://127.0.0.1:$port"
export ZMUSTR_TEST_DATABASE="postgres://zmustr@127.0.0.1:$((port + 1))/postgres"
cargo test "$@"

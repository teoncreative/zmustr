#!/usr/bin/env bash
# Runs real instances behind haproxy, with the shipped configuration, and sends
# simulated players at them. Arguments: instances, then options for the bots.
# KILL_AFTER=seconds kills one instance the hard way in between, KILL_WITH=TERM
# asks it to stop instead.
set -euo pipefail
cd "$(dirname "$0")/.."
instances=$1
shift
work=$(mktemp -d)
trap 'kill -9 $(jobs -p) 2>/dev/null; wait 2>/dev/null; rm -rf "$work"' EXIT
# below the range outgoing connections take theirs from
port=$((10000 + RANDOM % 20000))
server=$(command -v redis-server || command -v valkey-server)
"$server" --port $port --bind 127.0.0.1 --save "" --dir "$work" > "$work/redis.log" &
mkdir "$work/games"
cat > "$work/games/load.json" <<'G'
{"queues": {"squad": {"players": [4, 4]}, "pairs": {"players": [2, 2], "same": ["pair"]}}}
G
export ZMUSTR_REDIS="redis://127.0.0.1:$port" ZMUSTR_LOG=${ZMUSTR_LOG:-warn}
ZMUSTR_KEYS=$(target/release/zmustr keygen)
ZMUSTR_RELAY_KEYS=$(target/release/zmustr keygen)
export ZMUSTR_KEYS ZMUSTR_RELAY_KEYS
servers=""
first=""
for i in $(seq "$instances"); do
    cat > "$work/$i.toml" <<C
listen = "127.0.0.1:$((port + 10 * i))"
internal_listen = "127.0.0.1:$((port + 10 * i + 1))"
games = "$work/games"
trusted_proxies = ["127.0.0.1/32"]
[[relays]]
id = "one"
address = "203.0.113.1:5002"
[tuning]
login_per_minute = 1000000
C
    target/release/zmustr serve --config "$work/$i.toml" > "$work/$i.log" 2>&1 &
    first=${first:-$!}
    servers+="    server instance$i 127.0.0.1:$((port + 10 * i))"$'\n'
done
# plain HTTP on one port, no Docker, and all players may share one address
sed -e "s/bind :80$/bind 127.0.0.1:$((port + 1))/" -e '/bind :443/d' -e '/redirect scheme/d' \
    -e '/^    user /d' -e '/^    group /d' -e '/http-request deny/d' \
    -e '/^resolvers/,/^$/d' -e '/server-template/d' deploy/haproxy.cfg > "$work/haproxy.cfg"
printf '%s' "$servers" >> "$work/haproxy.cfg"
haproxy -c -f "$work/haproxy.cfg" > /dev/null
haproxy -f "$work/haproxy.cfg" > "$work/haproxy.log" 2>&1 &
ready=0
until [[ $ready -ge 5 ]]; do
    sleep .3
    curl -sf "http://127.0.0.1:$((port + 1))/readyz" > /dev/null && ready=$((ready + 1)) || ready=0
done
if [[ -n ${KILL_AFTER:-} ]]; then
    (sleep "$KILL_AFTER" && kill -"${KILL_WITH:-KILL}" "$first" && echo "stopped one instance" >&2) &
fi
target/release/examples/bots --url "http://127.0.0.1:$((port + 1))" "$@"
for i in $(seq "$instances"); do
    printf 'instance %s: ' "$i"
    curl -s "http://127.0.0.1:$((port + 10 * i + 1))/metrics" 2> /dev/null |
        awk '/^zmustr_matches_total/ {n += $NF} END {printf "%d matches started\n", n}' || echo gone
done
grep -hoE " (4|5)[0-9]{2} .* [A-Zs][A-Za-z-]{3} " "$work/haproxy.log" | awk '{print "haproxy:", $1, $NF}' | sort | uniq -c || true
grep -hE "ERROR|Error|panicked|Caused" "$work"/*.log | cut -c1-200 | sort | uniq -c | sort -rn | head -5 || true

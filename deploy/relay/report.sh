#!/bin/sh
# Tells the service every 5 seconds that this relay runs and how busy it is. The
# relay writes a new load file every 2 seconds, so no file means no relay.
set -u
load=${LOAD_FILE:-/run/relay/load}
while sleep 5; do
    if ! mv "$load" "$load.read" 2> /dev/null; then
        echo "the relay is not running" >&2
        continue
    fi
    # the password goes through the standard input, where ps does not show it
    curl -fsS -m 4 -K - "$SERVICE/v1/relays" << CURL || true
header = "Authorization: Bearer $ZMUSTR_RELAY_PASSWORD"
json = "{\"id\": \"$RELAY_ID\", \"address\": \"$RELAY_ADDRESS\", \"region\": \"${RELAY_REGION:-}\", \"load\": $(cat "$load.read")}"
CURL
done

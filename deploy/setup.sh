#!/usr/bin/env bash
# Makes the secrets on the machine they are for. Safe to run again, it keeps what
# is there. Pass a domain to get a certificate for testing.
set -euo pipefail
cd "$(dirname "$0")"
umask 077
secret() { head -c 32 /dev/urandom | base64 | tr -d '\n'; }
if [[ ! -e .env ]]; then
    cat > .env <<ENV
ZMUSTR_KEYS=1:$(secret)
ZMUSTR_RELAY_KEYS=1:$(secret)
ZMUSTR_RELAY_PASSWORD=$(secret | tr -d '/+=')
POSTGRES_PASSWORD=$(secret | tr -d '/+=')
# ZMUSTR_STEAM_KEY_<GAME>=
ENV
    echo "wrote .env, keep it out of version control"
fi
mkdir -p certs games
if ! compgen -G "certs/*.pem" > /dev/null; then
    name=${1:-localhost}
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 90 \
        -subj "/CN=$name" -addext "subjectAltName=DNS:$name" \
        -keyout certs/key.tmp -out certs/cert.tmp 2> /dev/null
    cat certs/cert.tmp certs/key.tmp > certs/site.pem
    rm certs/cert.tmp certs/key.tmp
    echo "made a self signed certificate for $name. Replace certs/site.pem before players come"
fi

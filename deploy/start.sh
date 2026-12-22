#!/usr/bin/env bash
# Starts the server, or updates it after something here changed.
# With --behind-proxy another web server on this machine does HTTPS. Needed once.
set -euo pipefail
cd "$(dirname "$0")"

fail() {
    echo "$*" >&2
    exit 1
}
docker compose version > /dev/null 2>&1 ||
    fail "Docker with its compose plugin is missing, see https://docs.docker.com/engine/install"
docker info > /dev/null 2>&1 || fail "Docker does not answer. Is it running, and may this user use it?"
command -v git > /dev/null || fail "git is missing, Docker needs it to fetch the relay"

if [[ ! -e secrets.env ]]; then
    secret() { head -c 32 /dev/urandom | base64 | tr -d '\n'; }
    (
        umask 077
        cat > secrets.env << S
# Made on this machine. Keep it: other keys log everybody out, and the database
# does not open with another password.
ZMUSTR_KEYS=1:$(secret)
ZMUSTR_RELAY_KEYS=1:$(secret)
ZMUSTR_RELAY_PASSWORD=$(secret | tr -d '/+=')
POSTGRES_PASSWORD=$(secret | tr -d '/+=')
# ZMUSTR_STEAM_KEY_<GAME>=
S
    )
    echo "Made secrets.env"
fi
# what is only true for this machine, never part of an export
touch local.env
setting() { cat settings.env local.env | sed -n "s/^$1=//p" | tail -1 | tr -d '\r'; }
domain=$(setting DOMAIN)
[[ -n $domain ]] || fail "Set DOMAIN in settings.env"
case "${1:-}" in
    "") ;;
    --behind-proxy)
        [[ -n $(setting SITE) ]] || cat >> local.env << 'S'
# Another web server does HTTPS and passes the domain on to HTTP_PORT
SITE=:80
HTTP_PORT=127.0.0.1:8090
HTTPS_PORT=127.0.0.1:8493
TRUSTED_PROXIES=private_ranges
S
        ;;
    *) fail "Usage: bash start.sh [--behind-proxy]" ;;
esac
taken() { (exec 3<> "/dev/tcp/127.0.0.1/$1") 2> /dev/null; }
if [[ -z $(setting SITE)$(setting HTTPS_PORT) ]] && [[ -z $(docker compose ps -q caddy 2> /dev/null) ]] &&
    { taken 80 || taken 443; }; then
    fail "Another web server already uses port 80 or 443. To run behind it: bash start.sh --behind-proxy"
fi
(
    umask 077
    {
        echo "# start.sh writes this, change local.env or secrets.env"
        echo "SITE=$domain"
        echo "RELAY_HOST=$domain"
        # the last one counts
        cat settings.env local.env | tr -d '\r'
        cat secrets.env
    } > .env
)
# the containers do not run as this user
chmod -R go+rX games
chmod go+r service.toml Caddyfile

echo "Building. The first time takes several minutes."
docker compose up --detach --build --remove-orphans

if [[ -n $(setting SITE) ]]; then
    url=http://$(setting HTTP_PORT)
else
    url=https://$domain
fi
echo "Waiting for $url"
for _ in $(seq 45); do
    if curl -fsS --max-time 5 "$url/readyz" > /dev/null 2>&1; then
        echo "The service is up."
        if [[ -n $(setting SITE) ]] && ! curl -fsS --max-time 5 "https://$domain/readyz" > /dev/null 2>&1; then
            echo "https://$domain does not lead here yet. For Caddy, add this to its Caddyfile and reload it:"
            printf '\n%s {\n\treverse_proxy %s\n}\n\n' "$domain" "$(setting HTTP_PORT)"
        fi
        docker compose logs relay 2> /dev/null | grep -q "server up" ||
            echo "The relay is not, see: docker compose logs relay"
        exit 0
    fi
    sleep 2
done
docker compose ps
fail "No answer from $url yet. Does the domain point here, and are the ports open?
See: docker compose logs caddy zmustr"

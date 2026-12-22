# Matchmaking server

Everything a game needs to connect its players: the matchmaking service, a relay for players who cannot reach each other directly, and a web server that gets its own certificate.

## Before the first start

* A Linux machine with [Docker](https://docs.docker.com/engine/install), git and curl. The first start compiles the service, which needs about 2 GB of memory and several minutes.
* The domain in `settings.env` points at the machine.
* Open ports: **80 and 443 TCP** for the service, **5002 UDP** for the relay.

Copy the folder there, for example:

```bash
rsync -a matchmaking-server/ USER@SERVER:matchmaking-server/
```

## Start

```bash
cd matchmaking-server
bash start.sh
```

It ends with "The service is up." once `https://DOMAIN` answers.

To update, copy a newer export over the old one and run it again. That keeps `secrets.env`, `local.env` and the data. A changed file in `games` counts as soon as it is copied, without a restart.

## Special cases

Settings for one machine go into a file `local.env` next to `settings.env`. Run `start.sh` again after changing it.

**Cloudflare in front of the domain:** its proxy does not carry UDP. Set the domain to "DNS only", or tell players the machine's own address for the relay:

```
RELAY_HOST=203.0.113.10
```

**Another web server already has port 80 and 443:** let it handle HTTPS.

```bash
bash start.sh --behind-proxy
```

That listens on `127.0.0.1:8090` only and prints what to add to a Caddyfile. Other web servers have to pass on WebSockets and `X-Forwarded-For`. If yours runs in Docker, it cannot reach `127.0.0.1`: change `HTTP_PORT` in `local.env` to `172.17.0.1:8090`.

## Look after it

```bash
docker compose ps                                       # what runs
docker compose logs -f zmustr relay                     # what happens
docker compose exec zmustr zmustr check /etc/zmustr/games   # mistakes in the game files
docker compose exec zmustr zmustr ban GAME PLAYER       # and unban
docker compose down                                     # stop, keeps the data
```

`secrets.env` is made on the first start and belongs into a backup.

## If players cannot connect

* `curl https://DOMAIN/readyz` has to answer without an error. If not, `docker compose logs caddy` says what is wrong with the certificate, mostly a domain that points elsewhere or a closed port 80.
* The game goes online, but matches end with `connection_failed`: the relay is not reachable. Check port 5002 UDP in the firewall, also the one of the hosting company.
* `docker compose logs relay` counts what it carried every minute.

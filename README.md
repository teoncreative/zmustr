# zmustr

Finds players for games that play peer to peer, introduces them to each other and hands out relays for the pairs that cannot connect directly. The game traffic never passes through it.

One deployment serves any number of games. It scales by starting more instances.

```
game --- HTTPS and WebSocket ---> Caddy ---> zmustr x N ---> Redis, Postgres
game --- UDP ---> relays, one public address each
game <== peer to peer, direct or through a relay ==> game
```

## Run it

[deploy](deploy) is a server that needs nothing but Docker, a domain and three open ports. It runs the service, a relay, and Caddy, which gets the certificate:

```bash
cd deploy
nano settings.env                               # the domain
bash start.sh
```

[deploy/README.md](deploy/README.md) has the details, and [deploy/relay](deploy/relay) is for relays on other machines.

Without Docker, `zmustr serve` needs `ZMUSTR_KEYS` (from `zmustr keygen`) and a Redis. Postgres is optional and keeps bans and match history. Without a relay, players whose routers do not let them connect directly cannot play together.

## Add a game

Add a file to `games/`. Its name is the game's id. Running instances pick it up within seconds, and one with a mistake keeps its last good version.

```json
{ "queues": { "duo": { "players": [2, 2] } } }
```

That is a complete game: everything else has a default. `zmustr check games/` explains mistakes, and `game.schema.json` lets an editor complete and check the file. Games share nothing, not even player ids.

| Queue setting | Meaning |
| --- | --- |
| `players` | Fewest and most in a match |
| `start_below_max_after` | Seconds until a match may start without being full, 15 |
| `same` | Attributes everybody has to agree on, like a map |
| `widen` | Stop insisting on one of them: `[{"after": 30, "drop": "map"}]` |
| `near` | Numbers that have to be close: `{"rating": {"within": 50, "grow": 5, "at_most": 400}}`, growing per second |
| `teams` | Teams of equal size. A party stays in one |
| `topology` | `star` connects everybody to a host, `mesh` everybody to everybody |
| `timeout` | Seconds until a search gives up, 300 |
| `history` | Keep finished matches in the database |

`lobbies`, `relay` and `auth` are described in the schema. Steam logins need `"auth": {"steam": {"app_id": 480}}` and the publisher key in `ZMUSTR_STEAM_KEY_<GAME>`.

Settings of the service itself are in [service.toml](deploy/service.toml), secrets only in the environment.

## How it scales

Instances keep nothing but open sockets, everything else is in Redis. Every queue belongs to one instance at a time, by hashing, and moves within five seconds if that one dies. Players of a lost instance connect to another one and keep their place.

* **One queue** is matched by one instance, so more instances mean more players and more queues, not a faster single queue. Splitting a queue by region or map gives it more owners.
* **Redis** is the shared limit. All keys of a game carry the same hash tag, so a cluster can spread games over nodes.
* **Relays** are separate machines, as many as there are regions. See [PROTOCOL.md](PROTOCOL.md#relays).

Measured on one 32 core machine with bots, haproxy, Valkey and the instances all on it: 10,000 players arriving within 6 seconds were all matched, median wait 0.15 s, with one instance as with four. After `kill -9` on one of three instances during 1,000 open searches, all 2,000 players were matched.

## Work on it

```bash
tests/run.sh                                    # needs redis-server or valkey-server, and Postgres
cargo build --release --bins --examples
tests/cluster.sh 3 --players 5000               # real instances behind Caddy
KILL_AFTER=8 tests/cluster.sh 3 --queue pairs --pairs --players 2000 --second-half-after 14
```

`matcher.rs` holds the matching rules and knows nothing else, `store.rs` every change to Redis, `flow.rs` what players can do. Metrics are on `internal_listen` at `/metrics`.

Not built yet: skill updates from match results, matching by measured latency, and an admin API.

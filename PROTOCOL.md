# Protocol

Version 1. JSON over HTTPS for logging in, then JSON text frames over one WebSocket. Unknown fields can be ignored in both directions.

## Log in

`POST /v1/auth/challenge` with `{"game": "gridfall"}` returns `{"challenge": "..."}`, good for one minute and one login.

`POST /v1/auth/login` returns `{"token", "player", "expires"}`. The token is good for a day and for any number of connections.

```json
{ "game": "gridfall", "provider": "device", "challenge": "...", "public_key": "...", "signature": "..." }
{ "game": "gridfall", "provider": "steam", "ticket": "hex" }
```

* **device:** an Ed25519 key pair the game makes on its first start and keeps. The signature is over the bytes `zmustr login\n` followed by the challenge. Key (32 bytes) and signature (64 bytes) are raw, in URL safe base64 without padding. Whoever loses the key is a new player.
* **steam:** a ticket from `ISteamUser::GetAuthTicketForWebApi("zmustr")`. No challenge needed.

Errors come with a status and `{"code": "..."}`. A game that is not known is a 404.

## Connect

`GET /v1/connect` as a WebSocket. The first message has to be `hello`, within 5 seconds:

```json
{ "type": "hello", "token": "...", "protocol": 1, "build": "0.2.0" }
```

Only players with the same `build` meet. The answer is `welcome`, with the player's id, the `reflectors` to gather against, and whatever the player was in the middle of: `searching`, `lobby` and `match`. That makes a reconnect simple: connect, say hello, look at `welcome`. A lost connection keeps search and lobby for 30 seconds.

Any request may carry an `id`, a number. Its answer, `{"type": "ok", "id"}` or `{"type": "error", "id", "code"}`, has the same one. Everything else is an event.

## Requests

| `type` | Fields | |
| --- | --- | --- |
| `gathered` | `candidates`, `nat`, `region` | What `Agent::Gather` found. Before the first search, and again when the network changes |
| `find` | `queue`, `attributes`, `data` | Searches alone, or for the whole lobby if its owner asks |
| `cancel` | | Ends the search for the whole party |
| `create_lobby` | `attributes`, `data`, `max_players` | |
| `join_lobby` | `code`, `data` | Case does not matter |
| `leave_lobby` | | |
| `set_lobby` | `attributes` | Owner |
| `set_data` | `data` | The player's own |
| `kick` | `player` | Owner |
| `start_lobby` | | Owner. Goes straight into a match |
| `report` | `match`, `peer`, `path` | `direct`, `relayed` or `failed`, once per peer |
| `rejoin` | `match`, `peers` | Fresh offers after a reconnect. Send `gathered` first. `peers` names the ones that are missing, so that connections that work are left alone; without it everybody gets one. A place is kept for two minutes without a connection (`rejoin_window_s`), and given up when the player returns and nobody else is left in the match. Then `welcome` has no `match` |
| `leave_match` | | For good. Needed before the next search |
| `finish_match` | `match`, `result` | Host. Ends it for everybody |
| `ping` | | Answered with `pong` |

`attributes` are up to 16 texts, numbers or booleans. `data` is up to 2 KB of text the service only passes on, for a hero or a name. Candidates are `{"kind": "host" or "reflexive", "address": "1.2.3.4:5"}`, at most 16. `nat` is `unknown`, `endpoint_independent` or `address_dependent`, like znet's `NatType`.

A client may send 5 messages a second and 30 at once, up to 16 KB each.

## Events

| `type` | Fields | |
| --- | --- | --- |
| `searching` | `ticket`, `queue` | Also for the rest of the party |
| `search_ended` | `reason` | |
| `lobby` | the whole lobby | After every change |
| `lobby_ended` | `reason` | Only for whoever is out |
| `matched` | see below | |
| `offers` | `match`, `offers` | Somebody came back. Punch again |
| `match_ended` | `match`, `reason` | |
| `closed` | `reason` | The same player connected elsewhere. Do not reconnect |
| `reconnect` | `after_ms` | This instance stops. Connect again after the delay |

After `match_ended` with `connection_failed` everybody already is searching again.

```json
{
  "type": "matched", "match": "...", "queue": "coop", "host": "<player>", "seed": 1234567,
  "attributes": { "map": 2 },
  "players": [{ "player": "...", "team": 0, "data": "..." }],
  "offers": [{
    "peer": "<player>", "punch_id": "9f2c41d07be3a856", "initiator": true,
    "nat": "endpoint_independent",
    "candidates": [{ "kind": "reflexive", "address": "198.51.100.7:4000" }],
    "relay": { "address": "203.0.113.1:5002", "token": "..." }
  }]
}
```

An offer is a `p2p::PunchOffer`: `punch_id` is its 64 bits as hex, `initiator` goes into `is_initiator`, and `relay` becomes the relayed candidate. In a star only the host gets more than one. `seed` is the same for everybody.

## Relays

A relay is a UDP server that forwards between two peers, and answers address probes on the same port: znet's `traversal-server`. [deploy/relay](deploy/relay) runs one and reports it. It never asks the service about a pairing: both share a key, and the service signs what a peer may do.

**Token**, 51 bytes, numbers big endian, sent by a peer when it binds:

| Offset | Size | |
| --- | --- | --- |
| 0 | 1 | Version, 1 |
| 1 | 1 | Key id |
| 2 | 16 | Pairing. Both sides have the same |
| 18 | 8 | First 8 bytes of the SHA-256 of the relay's id |
| 26 | 4 | Unix seconds until which it may be used to bind |
| 30 | 4 | Limit of the pairing in kbit/s, 0 for none |
| 34 | 1 | Side, 0 or 1 |
| 35 | 16 | First 16 bytes of the HMAC-SHA256 over bytes 0 to 34 |

A relay checks version, key, signature, its own id and the time, in constant time where it matters. It creates the pairing with the first valid bind and gives each side one place. A side stays with the first address that bound it, so a copied token takes nothing away. A peer with a new address sends `rejoin` for fresh offers. Expiry only counts for binding, not for a pairing in use. The limit covers both directions together, headers included.

[tests/relay_token.hex](tests/relay_token.hex) is the token for key 3 (32 bytes of 7), pairing `0123456789abcdef` as text, relay `eu-1`, expiry 1800000000, limit 128, side 1.

**Reporting:** `POST /v1/relays` every 5 seconds, with `Authorization: Bearer <ZMUSTR_RELAY_PASSWORD>`. A relay silent for 20 seconds is not handed out anymore.

```json
{ "id": "eu-1", "address": "203.0.113.1:5002", "region": "eu", "load": 12 }
```

Clocks of service and relay should agree to a few seconds. Two relays on different addresses are the least worth running: with one, peers cannot tell what kind of NAT they are behind.

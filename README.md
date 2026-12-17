# Windlet.Gateway

The gateway carries a renter's requests to the port of their running job, down an outbound connection the job's node keeps
open. No port opens on a machine, it works behind NAT, and a renter never learns a machine's address. It is what makes a
job on Windlet reachable while it runs (amarcode-studios/Windlet.Ui#104).

It runs on the cluster at `*.run.synion.io`, and the API names it (`Gateway:Url`) and serves its two queries; a node with
`WINDLET_JOB_NETWORK` on holds a tunnel to it, and offers ports while it does. Its wildcard certificate is issued and renewed
by hand, validated by a DNS record (amarcode-studios/Windlet.Ui#152), as DotQuant.Iac's `upcloud/windlet/gateway/base/run-synion-tls-sealed-secret.yaml` says.

How Windlet is built and shipped is [`Windlet.Api/SDLC.md`](https://git.dotquant.io/amarcode-studios/Windlet.Api/src/branch/main/SDLC.md).
What kind of component this is, and what it may do, is
[`Windlet.Api/ARCHITECTURE.md`](https://git.dotquant.io/amarcode-studios/Windlet.Api/src/branch/main/ARCHITECTURE.md).

What an order has carried, both directions counted, is a log line every five minutes for each order that moved
(`an order's traffic`, with `order` and `bytes`): telemetry, never an event, so a price can be set from real figures. The
line is told once more when the gateway is stopped. A restart starts each order's count again, in the line and in the limit
alike. A change to the limit reaches what is open as a key's does, within twice `KEY_BOUND_S`.

## What happens to a request

1. A renter calls `https://<order>.<domain>/...` with the account's key, as `X-Api-Key` or `Authorization: Bearer`, or with an
   order token the API's `issue-order-token` gave for this order, sent the same way: a short-lived credential a server holds in
   place of the account's key, which reaches that one order alone.
2. The gateway takes the order from the one label under its domain. Any other name is served nothing, and the platform is
   not asked.
3. It asks the platform whether this key may reach this order and which node runs it (`get-gateway-route`), sending the
   key's SHA-256 and never the key. An order token, `wot_` then a payload and a signature joined by a dot, is the one thing sent
   whole, in the `X-Order-Token` header and never in the address, since the platform checks its signature; anything else is hashed as a key, a token never reads as a key,
   nor a key as a token. A token's yes is remembered by the token's SHA-256 like a key's, and it is refused once it expires or
   its order ends; what it has open is asked about again when the token's seconds left run out (a second at least), counted from when the platform said them, so it is cut within about a second of the token's expiry whatever the bound. A yes is remembered for `WINDLET_GATEWAY_KEY_BOUND_S`, a token's for no longer than it still lasts (`get-gateway-route`'s `token_seconds_left`), and a request already running is
   asked about again as often, so a revoked key or an ended order is refused within that time, and what it has open is cut
   within twice that. A no is never remembered. While the platform does not answer nothing new gets through, and what is
   already open carries on, so a short outage of the API cuts nobody off. A key the gateway has not seen waits on its own
   questions, so a flood of made-up keys cannot stop a known caller, a known node or the checks on what is open. An order that does not exist and one of another
   account read the same, so a stranger learns nothing about which orders exist.
4. It opens a stream on the node's tunnel and carries the request. Nothing that identifies the caller goes down it: the key
   headers and every header that carries a caller's address (`Forwarded`, `Via`, `X-Forwarded-*`, `X-Real-IP` and the like, as
   `NEVER_PASSED` in `src/relay.rs` lists) are removed, since a consumer host can read whatever reaches their machine.
5. The answer comes back as it is written, so tokens stream. A `Set-Cookie` that names a `Domain` and any `Clear-Site-Data`
   are dropped, on an upgrade's head too. This does not stop a page's own script from setting a cookie for the parent domain:
   what makes that harmless is that only the order's own account can open the page. An upgrade (a notebook's WebSocket) is
   carried both ways as bytes.

| Answer | Why |
|---|---|
| 401 | No key, told how to send one |
| 404 | Nothing here that this key or token may reach; a token is told to wait for the endpoint, then ask issue-order-token for a new one |
| 429 | The order has carried what `get-gateway-route` says (`relay_gib`, the platform's `jobs.relay_gib_per_order`; `WINDLET_GATEWAY_RELAY_GIB` when it says none), or holds `WINDLET_GATEWAY_STREAMS_PER_ORDER` requests at once, in words |
| 502 | The machine is not connected, the job does not answer on its port, or the request was cut, in words |
| 503 | The platform did not answer, as many questions as may are already waiting on it, or an upgrade found no connection free. Nothing is let through |
| 504 | The job had not begun to answer within `WINDLET_GATEWAY_ANSWER_S` of the whole request reaching it |

An answer or an upgrade that passes the order's traffic is cut there, not at its end, and one where nothing has moved for
`WINDLET_GATEWAY_IDLE_S` is cut too. The count is the running gateway's own,
so a restart starts every order's count again; it is kept for eight days after an order last carried anything, longer than an
order can run.

## The tunnel, for the node

- The node sends `GET /` to `tunnel.<domain>` with its key as `X-Api-Key`, `Connection: upgrade` and
  `Upgrade: windlet-tunnel` (Windlet.Node) or `Upgrade: windlet-node-member-tunnel` (windlet-node member), answered with the same name. The gateway asks the platform whose key it is (`get-gateway-node`), remembering a yes for the same bound as a renter's,
  and answers `101`, or 401.
- The connection then carries [yamux](https://github.com/hashicorp/yamux/blob/master/spec.md), the gateway as its client and
  the node as its server. A node keeps one tunnel: a new one closes the old. The gateway asks again whose key it is every
  `WINDLET_GATEWAY_KEY_BOUND_S`, and ends a tunnel whose key is no longer that node's.
- Each stream the gateway opens starts with one line, the order's id and `\n`. Everything after it is the caller's HTTP/1.1,
  which the node copies to and from that order's port without reading it. A node refuses an order it is not running.
- The node connects again by itself when a tunnel ends.

## Settings

Settings come from the environment. It refuses to start without the ones it cannot guess, or on a bound of 0, a time longer than a year or a count too large to hold, by name.

| Setting | Default | What it does |
|---|---|---|
| `WINDLET_GATEWAY_DOMAIN` | none | The domain orders are addressed under, as `run.synion.io` |
| `WINDLET_URL` | none | The platform's API |
| `WINDLET_PLATFORM_KEY` | none | The platform's own credential, for the two queries above |
| `WINDLET_GATEWAY_LISTEN` | `0.0.0.0:8080` | Where it listens. TLS ends at the cluster's ingress in front of it |
| `WINDLET_GATEWAY_KEY_BOUND_S` | `30` | How long a yes from the platform is remembered |
| `WINDLET_GATEWAY_RELAY_GIB` | `100` | How much one order may carry, both directions counted, when the platform's route names no limit |
| `WINDLET_GATEWAY_HEADER_S` | `30` | How long a connection may take to send a request's head |
| `WINDLET_GATEWAY_ANSWER_S` | `300` | How long a job may take to begin to answer, from the whole request having reached it |
| `WINDLET_GATEWAY_IDLE_S` | `3600` | How long an open answer or upgrade may move nothing before it is cut. Never shorter than `WINDLET_GATEWAY_ANSWER_S` |
| `WINDLET_GATEWAY_CONNECTIONS` | `10000` | Connections open at once, tunnels and upgrades included, at least 2. Past it, the next waits to be accepted and an upgrade is refused |
| `WINDLET_GATEWAY_STREAMS_PER_ORDER` | `256` | Requests one order may carry at once, so one order cannot fill its node's tunnel |
| `WINDLET_GATEWAY_PLATFORM_ASKS` | `64` | Questions waiting on the platform at once, this many for keys already known and this many for the rest, so a flood of made-up keys does not reach the API |

## Run it

```bash
scripts/gate.sh
```

The tests run on a fake of the platform and a fake node and job on loopback, never on a running API or a machine.

## How it ships

A push to `main` runs the gate on git.dotquant.io. `C:/code/deploy-local/deploy-local.py` runs the workflow here: the gate, then
`git.dotquant.io/amarcode-studios/windlet-gateway:<sha>` from the [`Dockerfile`](Dockerfile), then the DotQuant.Iac pull request
that moves `upcloud/windlet/gateway/base/deployment.yaml` to it. `Windlet.Api/testbed/deploy-prod.sh gateway` runs it when that
pull request is not there yet, merges it and waits for the rollout. One replica, since a node's tunnel is held in
the memory of the gateway it reached.

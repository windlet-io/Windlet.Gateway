# Windlet.Gateway

The gateway carries a renter's requests to the port of their running job, down an outbound connection the job's node keeps
open. No port opens on a machine, it works behind NAT, and a renter never learns a machine's address. It is what makes a
job on Windlet reachable while it runs (behavioralstate/spec#211).

How Windlet is built and shipped is [`Windlet.Api/SDLC.md`](https://github.com/Amarcode-Studios/Windlet.Api/blob/main/SDLC.md).
What kind of component this is, and what it may do, is
[`Windlet.Api/ARCHITECTURE.md`](https://github.com/Amarcode-Studios/Windlet.Api/blob/main/ARCHITECTURE.md).

## What happens to a request

1. A renter calls `https://<order>.<domain>/...` with the account's key, as `X-Api-Key` or `Authorization: Bearer`.
2. The gateway takes the order from the one label under its domain. Any other name is served nothing, and the platform is
   not asked.
3. It asks the platform whether this key may reach this order and which node runs it (`get-gateway-route`), sending the
   key's SHA-256 and never the key. A yes is remembered for `WINDLET_GATEWAY_KEY_BOUND_S`, so a revoked key or an ended order
   stops within that time. A no is never remembered. An order that does not exist and one of another account read the same,
   so a stranger learns nothing about which orders exist.
4. It opens a stream on the node's tunnel and carries the request. Nothing that identifies the caller goes down it:
   `Authorization`, `X-Api-Key`, `Forwarded`, `X-Forwarded-*` and `X-Real-IP` are removed, since a consumer host can read
   whatever reaches their machine.
5. The answer comes back as it is written, so tokens stream. A `Set-Cookie` that names a `Domain` is dropped: a job's cookies
   stay on its own name. An upgrade (a notebook's WebSocket) is carried both ways as bytes.

| Answer | Why |
|---|---|
| 401 | No key, told how to send one |
| 404 | Nothing here that this key may reach |
| 429 | The order has carried `WINDLET_GATEWAY_RELAY_GIB`, told to order again |
| 502 | The machine is not connected, or the job does not answer on its port, in words |
| 503 | The platform did not answer. Nothing is let through |

## The tunnel, for the node

- The node sends `GET /` to `tunnel.<domain>` with its key as `X-Api-Key`, `Connection: upgrade` and
  `Upgrade: windlet-tunnel`. The gateway asks the platform whose key it is (`get-gateway-node`) and answers `101`, or 401.
- The connection then carries [yamux](https://github.com/hashicorp/yamux/blob/master/spec.md), the gateway as its client and
  the node as its server. A node keeps one tunnel, and a new one replaces the old.
- Each stream the gateway opens starts with one line, the order's id and `\n`. Everything after it is the caller's HTTP/1.1,
  which the node copies to and from that order's port without reading it. A node refuses an order it is not running.
- The node connects again by itself when a tunnel ends.

## Settings

Settings come from the environment. It refuses to start without the ones it cannot guess, by name.

| Setting | Default | What it does |
|---|---|---|
| `WINDLET_GATEWAY_DOMAIN` | none | The domain orders are addressed under, as `run.synion.io` |
| `WINDLET_URL` | none | The platform's API |
| `WINDLET_PLATFORM_KEY` | none | The platform's own credential, for the two queries above |
| `WINDLET_GATEWAY_LISTEN` | `0.0.0.0:8080` | Where it listens. TLS ends at the cluster's ingress in front of it |
| `WINDLET_GATEWAY_KEY_BOUND_S` | `30` | How long a yes from the platform is remembered |
| `WINDLET_GATEWAY_RELAY_GIB` | `100` | How much one order may carry, both directions counted |

## Run it

```bash
scripts/gate.sh
```

The tests run on a fake of the platform and a fake node and job on loopback, never on a running API or a machine.

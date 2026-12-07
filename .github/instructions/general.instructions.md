# Windlet.Gateway: the rules every change is held to

Windlet.Gateway carries a renter's requests to the port of their running job, down the outbound connection the job's node
keeps open. How a change gets from a requirement to production is the workspace's lifecycle,
[`Windlet.Api/SDLC.md`](https://git.dotquant.io/amarcode-studios/Windlet.Api/src/branch/main/SDLC.md); these are this repository's own
rules, and what its reviewer reads with it.

## Design rules

- The gateway is the relay kind in `Windlet.Api/ARCHITECTURE.md`. It reads two queries, `get-gateway-route` and
  `get-gateway-node`, with the platform's credential, and it sends no command, appends no event, writes no read model and
  consumes no queue. What it counts is telemetry.
- It fails shut: a platform that does not answer lets nothing new through. A yes is remembered for a stated bound, a no is
  never remembered, and whatever is open is asked about again and cut when the answer is no.
- Everything is bounded, with its setting named in the README: a request's head, a job's first answer, what is open and idle,
  connections, requests per order, traffic per order, and questions to the platform. A key not yet known has its own questions,
  so nobody without a key can hold up a known caller, a node or a check on what is open. A bound on traffic cuts what is open,
  not only what comes next.
- A key leaves the gateway only as its SHA-256. The one exception is an order token, `wot_` then a payload and a signature
  joined by a dot (`platform::is_order_token`): it leaves whole, in `get-gateway-route`'s `X-Order-Token` header and never in an address, to the platform alone, which
  checks its signature; what is remembered of it is its SHA-256. A renter's key, an order token, a node's key, a caller's address,
  a machine's address and what a request or an answer holds never reach a log.
- Nothing that identifies the caller reaches a job: a consumer host can read what reaches their machine. A new header that
  carries an identity joins `NEVER_PASSED` in `src/relay.rs`, with a test.
- A job's answer cannot reach past its own name: a `Set-Cookie` naming a `Domain` and any `Clear-Site-Data` are dropped, on
  an upgrade's head too.
- An order that does not exist and one of another account answer the same, word for word.
- A refusal is in words and says what to do, and it never names a machine, a provider or an address.
- Settings come from the environment. It refuses to start without one it cannot guess, naming it.
- The platform is reached through the `Platform` trait alone; the tests use a fake of it, a fake node and a fake job on
  loopback, never a running API or a machine.
- These instructions and the README state the current rule, not its history; the history is in git.

## Build

- Tests first where one applies.
- `scripts/gate.sh` runs `cargo fmt --all --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test` and a release
  build, and ends in `GATE GREEN` or `GATE RED`; nothing else is a pass. CI (`.github/workflows/ci.yml`) runs the same script.
- No code comments of any kind: the README, this instructions file and the tests' names carry the explanation.

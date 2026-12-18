# Serving coordination

Sleeping a model backend frees more memory than anything else breadram does, and
it is the only action that can break a client. This document describes the part
that makes it safe: request leases, the drain/sleep/wake lifecycle, and the rules
that decide when automatic unload is allowed at all.

Everything here is in `breadram-core`, in `serving`. The module performs no I/O:
it decides what is allowed and reports why, and the caller (a provider adapter, or
a local gateway) performs the provider call and reports the result back. Because
the module owns no clock and no socket, every race below is exercised in tests
against a clock the test advances by hand.

## Request leases

A lease records that a request is in flight. It records nothing about the
request: a client label, a request kind, whether the response is streamed, an
optional idempotency key, and monotonic timestamps. There is nowhere to put a
prompt, a completion, a response body, or a credential, so "never log prompts or
completions" is a property of the types rather than a convention to audit.

| Behaviour | Why it matters |
|---|---|
| A retry with the same idempotency key while the request is in flight **joins** it | A client that retries a long request must not keep a backend awake by accident |
| A retry after the request finished is **replayed**, not dispatched | The work is already done; dispatching it again would double the load |
| A cancelled or disconnected request **releases** its lease and is not remembered as finished | A client that disappears mid-stream must not leave the backend permanently busy, and a retry must actually run |
| Queued requests hold a lease | A queued request will run, so sleeping now would mean waking immediately |
| A stream holds its lease for its whole duration | Idleness is never inferred from a quiet socket |

The tracker is bounded: at most `RETRY_MEMORY` finished keys are remembered, so a
busy gateway does not grow without bound. An evicted key is treated as a new
request, which is the safe direction.

Idleness is reported as `ActivityEvidence`: `Active` while anything is in flight,
and `Idle { since_ms }` from the moment the last lease ended. The policy minimum
still applies on top, so a momentary gap between two requests of the same
conversation is not enough. This is the same evidence type the planner already
consumes, so a workload with a live lease is never released even when its
processes are quiet and its cgroup looks idle.

## The lifecycle

One backend at a time moves through:

- `awake`: serving. Requests are admitted.
- `draining`: asked to stop, waiting for in-flight work to end. Requests are
  refused with a retry hint, unless the operator chose
  `abort_drain_on_arrival`, in which case the arrival cancels the drain and the
  backend goes back to serving.
- `sleeping`: the provider confirmed the sleep. Requests are refused with a wake
  demand.
- `waking`: a wake is in progress. Nothing is admitted, whatever the health.
- `unverified`: not known to be serving and not known to be asleep. This is what a
  restart against an unresponsive provider looks like. A health check is required
  before serving, and no request is forwarded on a guess.
- `unsupported`: unload is not provable for this backend. See below.
- `failed`: waking failed too many times. Clients get an actionable error until
  an operator resets it or a fresh reconcile clears it.

Three rules are structural rather than procedural:

**Sleeping is a transition, not a side effect.** The state machine never sleeps by
itself. `begin_drain` returns the decision, `drain_outcome` says when the provider
call may be made, and `sleep_confirmed` records the result. A drain that cannot
finish inside `drain_timeout_ms` is abandoned and the backend stays awake and
serving, because holding a backend in limbo is worse than not sleeping it.

**Nothing is admitted without a verified wake.** Only `WakeHealth::Healthy`
returns a backend to `awake`. An unhealthy wake or a timeout spends an attempt and
returns the backend to a state a later demand can wake from, with the attempt
counted, so the retry budget is spent rather than reset. After
`max_wake_attempts` the backend is `failed`, and the error a client sees names the
reason and the attempt count.

**A zero-length idle minimum or attempt budget is clamped, not accepted.** A zero
idle minimum would let a backend sleep between two requests of the same
conversation, and a zero attempt budget would make waking fail before it was
tried.

## When automatic unload is unsupported

Provable idleness is the precondition for sleeping. Two answers make it
unprovable:

- `TrackingCompleteness::Unknown`: it is not known whether every request reaches
  the backend through breadram.
- `TrackingCompleteness::Bypassable { provider_proves_idle: false }`: clients can
  reach the backend directly, and the provider cannot prove it has no work in
  flight.

For both, the backend starts `unsupported` and automatic unload is refused with a
reason, and the refusal is reportable on its own through `unsupported_reason()` so
a diagnostic bundle can explain it before anything is attempted. An operator can
override it explicitly with `ServingPolicy::allow_untracked_unload`. A
`Bypassable { provider_proves_idle: true }` backend is drainable without an
override, because the provider proves what breadram cannot observe.

## Restarts

A restart loses the in-flight requests: their clients see a closed connection and
retry, and a retry carries the same idempotency key. `reconcile` therefore clears
the leases rather than reporting a backend that looks busy forever, and sets the
state from what the provider reports:

| Provider reports | Resulting state |
|---|---|
| Sleeping | `sleeping`, so a request demands a wake |
| Serving | `awake` |
| Nothing | `unverified`, so health is checked before serving |

## Gateway core

The request-path core is `breadram-core/src/serving/gateway.rs`. It performs no
I/O: given a request's metadata and the backends, [`Gateway::route`] decides
whether to forward the request (holding a lease for its whole duration), whether
to trigger a wake and tell the client to retry, or whether to refuse. The caller
owns the socket, the provider commands, and the clock.

Routing:

| Backend state | Outcome |
|---|---|
| `awake` | `Forward` with the admission: `Started`, `Joined`, or `Replayed` |
| `sleeping` | `WakeThenRetry`: the wake is begun on the request path, and the client is told when to retry |
| `waking`, `draining`, `unverified` | `Retry` with the policy's retry hint, nothing dispatched |
| `unsupported`, `failed`, unknown workload | `Refused` with an actionable reason |

A stream holds its lease until it finishes; a client disconnect releases every
lease of that client; a retry that carries the same idempotency key joins the
running request rather than counting twice, and a retry after it finished is
recognized as `Replayed`. A backend whose idleness cannot be proven (`Unknown`
tracking, no operator override) is `Unsupported`, so routing refuses rather than
serving through a path that could be slept from under it.

Nothing in the core stores a body: an outcome carries only a client label, a
request kind, whether the response is streamed, and an idempotency key, so a
gateway built on it cannot log a prompt or a completion.

An inbound request is classified from headers only (`classify`): the client label,
the idempotency key, and whether the client asked for a stream. No body is read.
An outcome maps to a `Disposition`: proxy the request (streaming when the client
asked), retry with the hint (reported as 503 with `Retry-After` in seconds), or
refuse.

When the monitor confirms an idle unload, it tells the gateway, which marks the
backend asleep provided nothing is in flight. An unload that races a live lease
loses: the request finishes, and the backend stays awake until the next pass.
Once the backend is asleep, the next arrival wakes it on the request path, which
is the whole loop: idle, unload, sleep, wake, serve.

The gateway also implements the policy's `ActivitySource`: each backend's leases
are its activity evidence, so a workload with a live lease is never released and
an unknown workload is unknown, never idle. The daemon publishes the scopes
that currently hold a lease into the monitor pass, where a lease counts as
active on its own, ahead of whatever the provider last answered. That is how a
request in flight stops an unload without the planner ever learning that a
gateway exists.

The wake side is performed; the sleep side is still provider work. The gateway
wakes and serves, and the drain/sleep lifecycle the adapters drive through
`SleepDecision` and `DrainOutcome` remains theirs: the gateway only ever
answers arrivals, it never decides to sleep a backend.

A backend starts awake, which is the safe assumption when nothing is known,
but a provider that is already asleep at startup would then never be woken.
Before the listener opens, and only then, the server asks each route that has
a wake spec for its listing and reconciles: `loaded` means serving, any other
reported status means asleep, and a provider that cannot be read is
unverified, which a later request can still wake. Reconcile drops every lease,
so it never runs once requests are in flight.

## Verified against a real server

llama-server 0.5.0-dev (build 11146) in router mode on loopback, Qwen3 8B
Q4_K_M from the local Ollama store, context capped at 4096 with one slot so
the load stays near 6GB of shared device memory rather than the 30GB a default
context costs:

- The model starts `unloaded`. breadramd with `wake_model = "qwen3-8b"`
  reconciles that before listening, so the first request to the gateway
  answers 503 with `Retry-After` and the reason "the wake was begun on the
  request path", instead of being forwarded into a miss.
- The gateway then calls `POST /models/load` itself. The next request answers
  200 and the listing reports the same model id as `loaded`.
- `POST /models/unload` returns the device memory: about 6.3GB in use while
  loaded, about 0.4GB after. The operator's own server on port 8080 was not
  touched.

## Socket server

The socket server is `breadram-core/src/serving/server.rs`. It serves the
routing core over loopback TCP with one request per connection: it parses each
head for routing metadata only, admits every request through a lease before
dispatch, and relays heads and bodies byte for byte in both directions. Streams
relay until either side closes; a client that disconnects releases its leases
at once, including while waiting on a slow backend. Refusals are 503 with
`Retry-After` in seconds for retryable backends, 502 for backends that cannot
serve, 404 for unrouted paths, and 400/413 for unusable heads and bodies.

Two deliberate boundaries: every `Forward` outcome is proxied, so a joined or
replayed request duplicates backend work that response sharing would avoid (the
core still counts it once); and a wake with no configured wake spec holds the
wake timeout without performing a provider call, which is the honest behavior
for a backend whose provider API is unknown.

## Request-path wake

A `WakeThenRetry` outcome begins the wake in the lifecycle and spawns the
provider call, so the client is answered immediately and the serving state is
resolved in the background. A route with a `wake_model` performs a provider
wake: by default (`wake_protocol = "router"`) it `POST`s the load path with
that model id, then polls the listing path until the exact model id carries
the `loaded` status, never a substring match across entries. With
`wake_protocol = "vllm"` it drives the shared ordered level 2 sequence:
`POST /wake_up?tags=weights`, `POST /collective_rpc` with
`{"method":"reload_weights"}`, `POST /wake_up?tags=kv_cache`, then polls
`GET /is_sleeping` until it reports false. A failure at any step aborts and
names the step. The lifecycle's own `wake_timeout_ms` bounds the whole thing; a
wake that times out returns the backend to a state a later request can wake
from, and once `max_wake_attempts` is spent the backend is failed and arrivals
are refused with the reason rather than retried forever.

Routing wakes from a confirmed sleep **and** from an unverified backend. The
second case matters: a failed wake leaves the backend unverified, and without
it a single failed attempt would strand the backend in a state no request
could move.

## Operator configuration

An operator points clients at the gateway through the configuration file, not
through code. The daemon serves it for as long as it runs:

```toml
[gateway]
enabled = true
listen = "127.0.0.1:8090"

[[gateway.routes]]
path_prefix = "/v1"
workload_scope = "unit:llama.service"
backend_addr = "127.0.0.1:8080"
wake_model = "qwen3-8b"
```

Routes match by longest request-target prefix. The listen address and every
backend address must be loopback socket addresses, so a gateway never exposes
a model backend beyond the host by configuration; anything else is rejected at
load. A route's `tracking` is `complete` by default and may be `bypassable` or
`unknown`, which degrades through the core rather than silently. Pointing an
OpenAI-compatible client at the listen address produces the same bytes as
pointing it at the backend directly, for both plain and streamed responses.

`wake_model` opts the route into a request-path wake against that model id,
using the router's `POST /models/load` and `/models` listing by default;
`wake_load_path` and `wake_health_path` override those for another shape.
`wake_protocol` selects the wake sequence and defaults to `router`; set
`wake_protocol = "vllm"` for the ordered vLLM wake and `is_sleeping`
verification, which ignores the router path overrides. Without `wake_model`
arrivals at a sleeping backend still get the retry hint and the wake timeout
still applies, but no provider call is made.

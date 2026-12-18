# llama.cpp adapter (RAM-13)

This build observes configured servers. Its low-level adapter implements the
documented `POST /models/unload` API with exact model-id/status confirmation,
and its activity signal is slot polling for loaded router models. Daemon policy
unloads a loaded router model only after `GET /slots?model=<id>` reports no
processing slot for every loaded model continuously for the policy idle window,
and no gateway lease is active. Loading is left to the router's own
demand-driven behaviour or to an explicit `POST /models/load`, both verified
below against a real server.

The slot signal is a polling proxy, not a provider request-completion stream.
A request that starts and ends between two polls is not observed, and `/slots`
is not on the documented idle-timer exemption list, so polling it may reset the
native sleep timer on builds that implement one. The adapter reports those
limits in diagnostics and never claims a missing slot reading is idle.

## Observation surface

Discovery sends `GET /health`, `GET /models`, and `GET /props`. These are on the
upstream README's idle-timer exemption list: they do not reset the native sleep
timer or reload a sleeping model on builds implementing that contract.
`/v1/models` is deliberately not probed because it is not listed as exempt.
Once a router listing reports a loaded model, a second probe phase in the same
poll cycle sends `GET /slots?model=<url-encoded model id>` for that model so
activity can be measured. Slot probes are never issued from the previous
cycle's model state or before the fresh listing is recorded: a model the fresh
listing reports unloaded, loading, unloading, failed, unknown, or absent is
treated as not loaded and receives no slot probe. The router route requires the
`model` query parameter: on build 8642541 `GET /slots` without it answers 400
`model name is missing from the request`, and
`GET /slots?model=<unknown>` answers 400 `model '<id>' not found`. The slot
answer is an array of slots with boolean `is_processing`; on the installed
build 12110 it is `[{"id":0,"n_ctx":2048,"speculative":false,
"is_processing":false}]`. The 8642541 library exposes the same
`is_processing` field.

A parseable `/models` response supplies router IDs and statuses. If that surface
returns 404, 405, or 501, a properties response with a nonempty `model_path` and
an explicit `is_sleeping` supplies single-model inventory. Each refresh replaces
the previous observation. Failed, unauthorized, malformed, missing, or props-only
answers cannot make old router inventory current. Mode is re-evaluated per pass.

Loaded residency alone is not activity: a loaded router model without a fresh
slot reading reports unknown. Loading and downloading report active. A
processing slot reports active and records the adapter's monotonic last-activity
timestamp. All loaded router models with fresh slot readings showing zero
processing start the idle clock at the first such poll; any later processing
poll, missing or failed slot reading, unknown status, failed load, or gateway
activity resets it. A complete current list containing only unloaded or sleeping
models reports idle; an explicit single-model sleep state also reports idle.
Failed load and failed observation never prove idle. Every adapter poll is a
timestamped observation; there is no background sampling between monitor ticks.

## Administration

The router documents `POST /models/load` and `POST /models/unload`. When
automation is enabled, the low-level adapter can construct the documented
unload operation for one loaded router model, and daemon policy and the
executor require confirmed idleness before sending it. A successful daemon
unload marks that model locally unloaded and clears its slot reading and idle
clock, so later ticks do not slot-probe it until a fresh `/models` listing shows
it loaded again by request or external load. Because the router answers before
the child exits asynchronously, confirmation polls `GET /models` (bounded to
2 seconds) until the exact model id reports the `unloaded` status; it never
uses slot probes for confirmation. If an operation is exercised directly in
adapter conformance tests, its effect is confirmed by the structured predicate:
the exact model id must carry the `unloaded` status in the same `/models`
entry, so a sibling model with a shared substring cannot cross-confirm it. The
old body-substring confirmation is not used for this. Loading is left to the
router's own demand-driven behaviour or to an explicit load call. An unloaded
status is a logical state, not a measurement of physical memory reclaimed.

Single-model deployments document automatic `--sleep-idle-seconds`, not an
immediate manual sleep API. This adapter observes native sleep without changing
launch arguments. Native wake-on-request is left untouched. No `/tools` endpoint
is used.

Host RAM and VRAM remain independently unknown in adapter inventory. Model file
size is not RSS or cgroup usage, especially with mmap and shared page cache:
the verified deployment below held 5.2GB of weights at 60MB of host RSS with
the remainder in iGPU shared memory. The adapter reports what the server API
gives it, which for router models is neither figure, so unknown stays unknown
rather than becoming a fabricated zero.

## Configuration

```toml
[[providers]]
name = "llama"
kind = "llama_cpp"
url = "http://127.0.0.1:8080"
scope = "unit:llama.service"
```

Generic permitted Linux controls remain available without a provider. Registry
diagnostics describe the slot-polling idle proxy when automation enables the
UnloadModel capability. Runtime diagnostics report when slot polling is
unavailable (for example a router without `/slots`), when a processing slot is
active, and the proxy's limits when it proves idle; the limitation text is
present only while the signal is missing or limited, not as a permanent claim
that automatic unload is unavailable. Generic controls remain available.

## Verified against a real server

Host `llama-server` at `/usr/bin/llama-server`, version 0.5.0-dev (build
11146, commit 7fe450e193), run in router mode on loopback with a single model:
Qwen3 8B Q4_K_M (5.2GB weights, sourced from the local Ollama blob store).
Hermes has an integrated AMD GPU, and this build offloads there, so the relief
below is almost entirely shared device memory rather than host RSS.

- Probes: `GET /health` answers `{"status":"ok"}`; `GET /models` lists the
  router id with a nested `status.value` field; `GET /props` reports the router
  role. Loaded router models additionally get `GET /slots?model=<id>` for slot
  activity; route presence was checked on build 8642541 (`/slots` requires the
  `model` query parameter) and the slot array shape on build 12110.
- Inference: `POST /v1/chat/completions` completes against the model (a
  reasoning model: substantive output arrives on the reasoning channel). Status
  becomes `loaded`.
- Unload: `POST /models/unload` with `{"model":"qwen3-8b"}` answers
  `{"success":true}`; the same `/models` entry flips to `unloaded`; the model
  subprocess is reaped. This is the exact request shape and confirmation
  predicate the adapter drives.
- Memory, measured independently of the adapter: host RSS of the model process
  60MB before unload against 9.8GB of mapped address space; integrated GPU
  shared memory 9.2GB in use with the model loaded against 0.5GB without it,
  about 8.7GB reclaimed per unload cycle. A second load settled near 30.3GB
  with full default context allocation (4 slots at 23k context in fp16 cache
  account for roughly 13GB of that before fragmentation), so context sizing,
  not weight size, dominates device cost on this build.
- Inference after relief: a completion issued at `unloaded` state reloads the
  model and succeeds, with status back to `loaded`. Native wake-on-request is
  preserved end to end.
- Load: `POST /models/load` with `{"model":"qwen3-8b"}` answers
  `{"success":true}` with status moving through `loading` to `loaded`.

The upstream README is reference material; the list above is experimental
verification on the stated build and model.

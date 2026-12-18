# Provider compatibility matrix (RAM-19)

This is the maintained record of what breadram has actually verified about
each provider kind, and what it has not. "Verified" below means one of:

- **Scripted contract**: the uniform suite in
  `crates/breadram-core/tests/provider_matrix.rs` plus the adapter's own
  unit and integration suites pass against scripted transports or the
  in-process fake provider. No real server was involved.
- **Recorded real deployment**: a run against a real server on a stated
  build, recorded in the linked doc. The figures are that run's, on that
  host, and do not transfer to other versions or backends automatically.
- **Untested blocker**: the capability is implemented against the
  documented contract but no real deployment has verified it. Until it
  does, it must not be advertised as supported. A missing runtime in
  `hardware_gate` is a reported skip of the same kind, never a pass.

Breadram's core operation needs none of these providers, no breadsearch,
no breadd, no display, and no accelerator library. Every row below degrades
to observation or to nothing when its provider is absent.

## Matrix

| Provider | Runtime / mode tested | Discovery | Activity evidence | RAM / VRAM accounting | Supported relief | Wake requirement | Permissions |
| --- | --- | --- | --- | --- | --- | --- | --- |
| None (generic) | Any Linux host with /proc (scripted contract) | Host and cgroup inventory only | Unknown unless a tracker proves idle; never idle by default | Host from cgroup or RSS estimate; device unknown | Cgroup soft limits, reclaim protection | Not applicable | User-owned cgroups only |
| Mock (contract double) | Scripted only | Configured endpoint only | As configured for the test | As configured for the test | Simulated unload and sleep | Simulated | None (test only) |
| Ollama | Scripted contract plus fake loopback end to end. No real-server run is recorded in this repo, so no Ollama version is verified here | `GET /api/ps`, `GET /api/version` on a configured endpoint | Loaded residency alone is not idle; expiry and tracking completeness decide | Host and device reported separately from the model listing (device is a host carve-out on an iGPU) | Unload an idle loaded model, confirmed by a fresh listing without it | Demand reload by the next request (cold start, stated in the operation note) | `allow_automation` on the endpoint; loopback or encrypted only |
| llama.cpp | Scripted contract, plus a recorded real deployment: llama-server 0.5.0-dev build 11146 in router mode, Qwen3 8B Q4_K_M, loopback, integrated GPU (`docs/LLAMACPP.md`) | `GET /health`, `GET /models`, `GET /props`; `GET /slots?model=<id>` only in a follow-up phase for models the fresh listing reports loaded | Slot polling: a processing slot is active, missing or failed slot reading is unknown, no processing slots across consecutive polls starts the idle window (polling proxy, requests between polls unobserved) | Unknown from the API on both sides; the recorded run measured about 8.7 GB of iGPU shared memory reclaimed per unload cycle independently of the adapter | Router unload, confirmed by exact model id in a polling `/models` read, gated on confirmed slot-observed idle; successful unload marks the model locally unloaded until a fresh listing reports it loaded again | Router demand reload or `POST /models/load`; inference after relief verified on the recorded build | `allow_automation` for the unload operation; loopback or encrypted only |
| vLLM | Tested serving matrix in `docs/VLLM.md`: 0.21.1.dev18+g8df6feb7d on Arc A380 XPU serves with TRITON_ATTN and sampler kernel disabled, but that build cannot enable sleep mode; sleep remains scripted-contract only | `GET /is_sleeping` on a configured endpoint | Request leases (direct or gateway-fed) only; `is_sleeping` is never idleness | Unknown on both sides; level 2 host/device effects are modelled in the operation note, not measured | Level 2 sleep only, with its wake granted alongside; level 1 is never offered (it offloads weights into host RAM) | Ordered restore: allocate weights, collective `reload_weights`, allocate KV cache, verify awake; serving refused until verified | Operator-started server with `VLLM_SERVER_DEV_MODE=1` and `--enable-sleep-mode` (breadram never enables either); loopback only in practice |
| Hook (operator program) | Scripted contract plus a real-process conformance suite running the example hook as a subprocess (`tests/hook_conformance.rs`) | The operator's program with the `status` verb | Whatever the hook reports, subject to the same expiry and confirmation rules as every adapter | Optional byte counts from the hook; absent counts journal as unmeasured | Release and wake through the configured program, confirmed by a later status | The hook's own `wake` verb, run on undo | The configured argv only, first entry absolute, no shell; `allow_automation` required to release |
| Breadsearch (breadmill) | Scripted contract, plus a recorded real breadmill run on the CPU backend (`docs/BREADSEARCH.md`) | Socket `status` on the configured breadmill socket | Active while queries, indexing, or a load run; fresh and quiet is idle; stale is unknown | Model size is an estimate, never RSS; the recorded run freed about 400 MB RSS on an empty index and reloaded in under 20 s on CPU | Socket `unload_model`, confirmed by a fresh status; old daemons without the verbs are observed only | Demand reload on the next query, or explicit `load_model` | A valid `breadsearch:<socket path>` endpoint; `allow_automation` to unload |
| Containers and services (grouping, not an adapter) | Scripted fixtures plus the gated integration suite (`BREADRAM_CONTAINER_TESTS=1`: one rootless container and one transient systemd user service, recorded passing for RAM-16) | Host-visible Docker/libpod scope and cgroup paths only; no runtime socket is opened | Grouping only; activity comes from the generic inventory | Inclusive `memory.current` charged once at the boundary; `memory.max` reported as the group limit; unreadable falls back to an RSS estimate, never a fabricated zero | None from grouping alone; generic controls own writes | Not applicable | Reads host /proc only; writes stay with the control executor for user units |

## Environment axes

Each axis below is covered by the matrix suite (`provider_matrix`), the
named dedicated suite, or recorded as a blocker. Nothing here is implied by
another row passing.

| Axis | Status |
| --- | --- |
| No providers installed or configured | Verified by contract: an empty registry manages generically, and an unscoped provider registers nothing and says why (`provider_matrix`) |
| One provider installed | Verified by contract per kind, automation on and off (`provider_matrix`) |
| Several providers installed | Verified by contract: scopes do not cross (exactly one owner per workload) |
| Missing breadsearch | Verified by contract: a malformed endpoint registers nothing; a socket with no daemon behind it is unknown and offers no unload |
| Absent breadd | Core operation is independent of the bus by construction; the daemon bridge degrades to no publishing and no commands when the bus is absent or incompatible (daemon suites). No core test needs a bus |
| Headless host | Verified by contract: every suite here runs without a display; discovery is HTTP or socket only |
| CPU-only operation | Verified by contract for observation, planning, and every scripted relief path. Real relief figures on CPU-only hosts are recorded only for breadmill (above) |
| Unavailable accelerator libraries | Verified by contract: unknown device memory stays unknown, never a fabricated zero or a guessed capability. Real driver-missing behaviour per vendor stack is untested |
| Transport and auth failures | Verified by contract: 401/403/404/500 and malformed answers clear the reading for Ollama, llama.cpp, and vLLM alike, and no operation survives a cleared reading |
| Provider restarts and changing models | Verified by contract: the next observation replaces the last wholesale; a vLLM backend seen asleep after service does not serve again on an awake reading alone |
| Unsupported admin endpoints | Verified by contract: a single-model llama.cpp server offers no unload; an OpenAI-compatible surface answering 404 for administration implies no administration capability |
| Model data survives a release, inference succeeds after | Ollama: verified against the fake loopback (release, reload, generate) and by the end-to-end `provider_execution` suite. llama.cpp: verified on the recorded real build. vLLM: release/sleep remains verified by scripted contract only, real sleep deployment is a blocker. Breadmill: verified on the recorded real run. Hook: verified by the real-process conformance suite |

## Release blockers

These rows gate advertising the capability beyond this repo's own record:

- vLLM sleep and wake against any real version, deployment mode, or
  accelerator backend, including measured host and device effects and a
  real multi-worker failure (RAM-14, `docs/VLLM.md`).
- Ollama against a real server build: the documented API shapes are
  scripted and fake-verified, but no version is recorded here as tested.
- llama.cpp anything beyond the one recorded build, model, and iGPU host,
  and slot-polling idle behavior on builds that expose no `/slots` endpoint or
  whose polling interval misses requests that begin and end between polls.
  The slot signal is scripted-tested; `/slots?model=<id>` route presence was
  checked read-only on build 8642541 and its response shape on build 12110.
  Fresh-listing-before-slots ordering, post-unload local suppression, and
  polling unload confirmation are scripted regression-tested; no daemon-driven
  sustained unload cycle is recorded on a real llama.cpp server yet.
- Container grouping against a live runtime on a host other than the one
  recorded for RAM-16, and any system-service write control.

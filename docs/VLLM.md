# vLLM: level 2 sleep and the ordered wake (RAM-14)

The adapter observes `GET /is_sleeping` on an explicitly configured endpoint
and, when the operator enabled automation on that endpoint, drives the
upstream sleep-mode administration endpoints. RAM-7 (action execution),
RAM-8 (the adapter contract), and RAM-11 (request leases and the serving
lifecycle) are done and on `main`, and this adapter builds on all three: the
executor gates the operation on the adapter's activity evidence, and that
evidence comes from request leases, never from the sleep state.

## Prerequisites the operator owns

The sleep-mode endpoints exist only on a server started with
`VLLM_SERVER_DEV_MODE=1` and `--enable-sleep-mode` (CUDA, ROCm, or XPU).
Breadram never sets either, never changes a running server's configuration,
and never enables a development endpoint. The endpoints must not be exposed
to users: keep the vLLM server on loopback (the executor refuses a
non-loopback plaintext endpoint) and treat dev mode as an operator decision
for that deployment only. A server without sleep mode answers the probes
with 404, and the adapter then observes nothing and offers no control.

No vLLM version or accelerator backend has been tested against a real
deployment from this host. The endpoint shapes, levels, and restore order
below follow the upstream sleep-mode documentation read for this card; a
real deployment, its measured host and device effects, and a worker failure
on real hardware remain required verification, named under Blockers.

## Sleep levels and what each costs

| Level | Weights | KV cache | Host effect | Device effect |
| --- | --- | --- | --- | --- |
| 1 | Offloaded to CPU RAM | Discarded | Rises by roughly the weights | Falls by the weights and cache |
| 2 | Discarded | Discarded | Rises only by CPU backups of non-parameter state (buffers, rope tensors, and any parameters selected with `--sleep-preserve-parameter-names`) | Falls by the weights and cache, less residual allocations (CUDA graph executables and communicator buffers stay resident by default) |

Level 1 is never offered: it moves weight bytes into host RAM, so choosing
it under host pressure would spend the resource being relieved. This
adapter drives level 2 only, and claims no memory delta for it: neither
figure is readable from the endpoints above, so the operation reports the
expected host and device deltas as unknown and the coordinator records the
effect as unmeasured rather than inventing a number. The planner likewise
refuses host-positive actions under host pressure, so level 2 sleep is a
device-relief operation reached through an explicit action, not something
host pressure alone will plan.

## Observation and activity

`GET /is_sleeping` is the only discovery probe. A 404/501 (sleep mode
disabled), a 401/403 (endpoint denied), a 5xx (a worker failure), malformed
JSON, or no answer at all clears the previous reading: stale sleep state is
never acted on, and a backend that cannot be read cannot be served into on
old evidence.

Activity never comes from that endpoint. The adapter reports:

- Active while any request lease it was fed is in flight, streamed requests
  included, or while a gateway note says a lease is held for its workload.
- Idle from the moment the last lease ended, once any tracker has been fed.
- Unknown before any lease or gateway note exists for the workload, and
  unknown never counts as idle anywhere in the policy.

Sleep is offered only when tracking exists and nothing is in flight, and
the executor re-checks confirmed idleness (the policy minimum) before
sending anything. The daemon feeds gateway lease activity to adapters that
own a routed workload, and only to routed workloads: forwarding the absence
of a gateway lease for an untracked workload would fabricate idleness.

## Sleep, wake, and the dispatch gate

Sleep is `POST /sleep?level=2`, offered only with the wake capability
granted alongside it, only on a freshly read awake backend whose leases are
idle. Its confirmation is a structured `is_sleeping` read (whitespace in the
JSON rendering must not decide the outcome), and that reading discards any
earlier restoration evidence with the weights.

The wake is the ordered level 2 restoration, run as one undo through the
executor:

1. `POST /wake_up?tags=weights` allocates weight memory on every worker.
2. `POST /collective_rpc` with `{"method":"reload_weights"}` reloads the
   weights in place, collectively.
3. `POST /wake_up?tags=kv_cache` allocates the KV cache on every worker.
4. A fresh `GET /is_sleeping` must report the backend fully awake.

All workers are one workload. A failure, a timeout, or an out-of-order step
on any rank invalidates the whole restoration and returns it to missing
weights; the sequence restarts from step 1 on the next attempt. Until step
4 verifies, `may_serve_inference` is false and no caller may dispatch
inference to the backend, and an undo whose sequence finishes without that
verification is reported as a failure, never as a restored backend. The
gateway's own lifecycle enforces the same rule for routed backends (only a
verified healthy wake returns a backend to serving); its request-path wake
is the router-shaped load call and is not yet wired to this three-step
sequence, so a vLLM backend behind the gateway needs the direct path above
until that shape lands.

## Tests

Adapter tests cover disabled sleep (404), denied endpoints (401), worker
failure (500) clearing the reading, an active stream refusing sleep until
it ends, gateway notes gating sleep the same way, sleep refused without the
wake capability, a worker failing the collective reload invalidating the
whole wake, and inference allowed only after the full ordered restore plus
a fresh awake reading. An executor test drives the real apply, confirm,
and undo path with scripted transports: level 2 sleep POST, structured
sleeping confirmation, then the three wake POSTs in order and the final
verification read.

## Blockers

- No real vLLM deployment has been run for this card: exact tested
  versions, deployment modes, and accelerator backends are unverified, as
  are the measured host and device effects of either level and a worker
  failure on real tensor-parallel hardware. Those remain release blockers
  for advertising vLLM sleep support beyond the scripted contract.
- The daemon gateway's request-path wake does not yet speak the vLLM wake
  sequence, and the host-pressure planner does not plan device-relief
  sleep. Both are named here rather than worked around in the adapter.

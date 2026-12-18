# Operating breadram (RAM-33)

breadram is standalone first: core operation needs no breadsearch, no breadd,
no BOS, no compositor, and no model provider. A fresh install runs in
`monitor` mode, observes and explains, and changes nothing until the operator
opts into `automatic`. Installation itself is in `docs/INSTALL.md`; this page
is the day-to-day operator view: first-run configuration, capabilities,
providers, idle and wake, jobs, privileges, troubleshooting, rollback, and
migration.

## First-run configuration

The installer copies `packaging/breadram.toml.example` to
`~/.config/breadram/breadram.toml` (mode 600) only when no configuration
exists, and never overwrites one on reinstall. The shipped example is inert:
`mode = "monitor"`, no protected scopes, no allowed actions, jobs disabled.

Configuration sections (`version = 1`):

| Section | What it controls |
| ------- | ---------------- |
| `[pressure]` | PSI thresholds and the available-memory fraction that define pressured and critical states |
| `[timing]` | settle, cooldown, and minimum dwell between actions |
| `[protection]` | `protected` scope keys that automatic relief must never touch |
| `[automation]` | `allowed_actions`: the action kinds automatic mode may perform |
| `[jobs]` | `enabled`: pressure-aware background job admission |
| `[history]` | journal retention bounds |
| `[[providers]]` | optional provider adapters (see below) |

Change mode and protection from the CLI when you want the change recorded in
the file: `breadram mode automatic --persist`, `breadram protect <scope>
--persist`, `breadram unprotect <scope> --persist`. Without `--persist` the
change is runtime only. `breadram rules` shows the settings in effect.

Two named profiles set a starting point: `--profile desktop` enables
automatic relief that protects interactive work, and `--profile
headless-server` suits machines with no interactive session. Both are
starting points; the configuration file is the durable record.

A configuration that fails validation is refused as a whole: the previous
valid settings stay in effect and `journalctl --user -u breadram` shows the
reason. Fix the file, then restart the service.

## Capabilities and degraded states

`breadram capabilities` reports what this host allows breadram to read and
control; `breadram status` shows mode, memory, and capabilities together.
Degraded states are reported with a reason, never silent: cgroup v1 instead
of v2, missing PSI, or a missing systemd user session (managed launch then
falls back to the caller's cgroup and prints that it did).

Optional integrations layer on top and are never required: the breadbar
pressure surface, the bos-settings memory panel, bread events, and the
breadsearch model-release adapter. With none of them installed, monitoring,
policy, host controls, jobs, and provider adapters still work.

## Provider setup

Providers are declared in `[[providers]]` entries and only act when
configured. Built-in kinds cover Ollama, llama.cpp servers and routers, vLLM,
the generic hook protocol for other runtimes, container and system-service
workloads, and the optional breadsearch release adapter. The compatibility
matrix with exact tested versions and hardware is `docs/COMPATIBILITY.md`
(RAM-19); `docs/LLAMACPP.md` records the llama.cpp evidence in detail.

Rules that apply to every provider:

- Transport is loopback `http` only. An `https` endpoint is refused with a
  reason rather than contacted in the clear.
- A provider may observe always, but it performs an action only when its
  entry allows automation.
- The daemon reads every configured endpoint once per tick before policy
  runs, so decisions are never made on a stale provider reading.

## Idle and wake behavior

Model servers are coordinated through serving leases: inference holds a lease,
and unload (drain, then sleep or release) is planned only for a backend that
reports idle with complete request tracking. The optional local inference
gateway (RAM-45, `breadram-core/src/serving/gateway.rs`) is what reports real
requests; a deployment that declares tracking complete makes a resident but
unused model releasable. With tracking unknown, a resident model reports
active and nothing is planned against it. That conservative direction is
deliberate. The full lifecycle is in `docs/SERVING-COORDINATION.md`.

Known limit: the llama.cpp adapter can unload through the router API as a
confirmed operation, and it now derives an idle signal from slot polling:
loaded router models are releasable only after fresh `GET /slots?model=<id>`
readings show no processing slot for the policy idle window and no gateway
lease is active. Polling is a proxy: a request that starts and ends between
polls is not observed, and `/slots` is not on the documented native-sleep
exemption list. Missing or failed slot readings remain unknown and refuse unload.

## Job controls

Background jobs are off until `[jobs] enabled = true`. Admission is
pressure-aware (RAM-24): `breadram jobs` lists the queue, `breadram jobs
submit` queues work, `breadram jobs cancel` removes it, and opted-in jobs
accept concurrency reduction and resume under pressure (RAM-25). The queue
contract and its limits are in `docs/JOBS.md`. Managed launches through
`breadram launch --name <scope> -- <program>` keep a program and its
descendants in their own scope; a missing daemon never blocks a launch.

## Privileges

breadram runs as a systemd user service as the operator. There is no root
daemon. Controls that need authority go through the user manager (systemd
scopes and cgroup values), never by rewriting a hierarchy directly, and only
for action kinds listed in `allowed_actions`. The IPC socket is owner-only.
The unit hardening rationale, including why two capability-dropping keys must
never be added to a user unit, is in `docs/INSTALL.md` (Hardening).

## Troubleshooting

- Daemon unavailable: `systemctl --user status breadram`, check
  `$XDG_RUNTIME_DIR/breadram.sock`, or pass `--socket`. Full list in
  `docs/INSTALL.md` (Troubleshooting).
- CLI and daemon version mismatch: upgrade both binaries together; a major
  protocol mismatch fails with an actionable error.
- Unexplained behaviour: `breadram explain` shows what policy would do right
  now without doing it, `breadram actions` shows the recorded plan and each
  action's measured effect, and `breadram diagnostics` prints a bundle shaped
  for a bug report.
- Swap, compression, and OOM questions: breadram reports the layout, the
  effective per-workload swap limit, and the kernel OOM kill count in
  diagnostics (RAM-23, `docs/SWAP-AND-OOM.md`). It changes no global swap or
  OOM setting and installs no second OOM killer.

## Rollback and migration

- Stop without removing anything: `systemctl --user stop breadram`.
- Uninstall removes the unit and keeps configuration and state, so a
  reinstall resumes where the operator left off (`docs/INSTALL.md`).
- Downgrade: install the older binaries and restart. A state file written by
  a newer build is reported and ignored, never reinterpreted; owned cgroup
  values are then left as found rather than silently cleared in monitor mode.
- Rollback of an action is built in: owned values are journalled, restored on
  restart when still owned, and left alone when another manager changed them.

## BOS and packaging

breadram is registered as a bakery product (RAM-32; `bakery.toml`,
`packaging/breadram.pkg.toml`), and the standalone Linux install in
`docs/INSTALL.md` is a supported path independent of BOS. Desktop surfaces
that already consume breadram output: breadbar pressure status (RAM-26) and
the bos-settings memory panel (RAM-27), each optional.

## What is not verified yet

Named here so no release gate is overstated (RAM-33):

- A clean BOS test install verifying automatic management, desktop controls,
  packaging, and uninstall with no breadsearch installed. BOS source package
  lists do not yet include breadram as a default-installed component; that
  inclusion is a BOS-side decision behind the standing BOS confirmation gate,
  not a breadram-repo change.
- A fresh headless standalone run of the Ollama, llama.cpp, and vLLM paths on
  a clean machine. Recorded evidence exists (RAM-19 matrix in
  `docs/COMPATIBILITY.md`, llama.cpp build 11146 run in `docs/LLAMACPP.md`,
  RAM-30 measurements in `docs/benchmarks/ram30/`); re-verification on the
  target install is still pending.

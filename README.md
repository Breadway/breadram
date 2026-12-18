# breadram

Automatic memory management for BOS and the bread ecosystem.

breadram watches Linux memory pressure and, when asked to, applies bounded and
reversible relief so a machine keeps doing useful work instead of thrashing or
letting the out of memory killer pick a victim at random.

## What the first release does

The first release is the standalone core: a daemon and a CLI that monitor host
and cgroup memory pressure, identify large workloads, decide when the machine
is under pressure, and apply authorized, reversible controls. It runs headless
with nothing else installed. Automatic per-workload relief, model server
adapters (Ollama, llama.cpp, vLLM, hooks), pressure-aware background jobs, and
the optional desktop surfaces (breadbar pressure, the bos-settings memory
panel) have landed; see `docs/OPERATOR.md` for the operator view and
`docs/ISSUE-MAP.md` for the card map.

By default it runs in `monitor` mode: it observes, explains, and records, and
does not change system state. `automatic` mode is opt in.

## Current state

M1 through M4 are implemented: telemetry, workload inventory, validated
configuration, the daemon with its versioned local IPC, pressure policy,
host controls through systemd, journalled reversible actions with restart
restore, serving coordination for model servers, managed workload scopes
with priorities and bounded budgets, pressure-aware jobs, swap and OOM
diagnostics (reported, never managed), trends, and the optional breadbar
and bos-settings surfaces. In `monitor` mode the daemon observes and
explains; in `automatic` mode it applies the permitted plan. Not yet
verified: inclusion in a default BOS install and a clean BOS test install,
which are BOS-side decisions behind the BOS confirmation gate (RAM-33).
Recorded provider evidence and its limits are in `docs/COMPATIBILITY.md`.

## Compatibility limits

- Supported and tested baseline is Linux with cgroup v2 and systemd. cgroup v1
  and missing PSI are degraded, explicitly reported states, not silent
  failures.
- No root daemon is required. Controls that need privilege go through a small
  typed helper or the owning manager, and only when the operator authorizes it.
- breadsearch, breadd, BOS, a compositor, model runtimes, and GPU libraries are
  all optional. Core management never waits on any of them.
- breadram coexists with existing OOM management and does not install a second
  out of memory killer.

## Build

```
cargo build --workspace
```

Run the daemon and client:

```
cargo run -p breadramd -- --mode monitor          # or --profile desktop
cargo run -p breadram-cli -- status
cargo run -p breadram-cli -- --json capabilities
cargo run -p breadram-cli -- watch
```

The daemon listens on `$XDG_RUNTIME_DIR/breadram.sock` unless `--socket` is
given, and the socket is owner only. `breadram` exits 0 on success, 1 when the
daemon is unavailable or returns an error, and 2 for a usage error.

## Install

```
./packaging/install.sh install
```

Installs the systemd user service with the example configuration (monitor
mode, inert until the operator opts in). See `docs/INSTALL.md` for enable,
disable, upgrade, uninstall, hardening, and headless notes.

## Layout

```
crates/breadram-core   shared contract types, no system or bread dependencies
crates/breadramd       the daemon binary
crates/breadram-cli    the breadram client binary
docs/                  project brief, architecture, issue map, handoff
packaging/             user service, example config, installer
```

## Documentation

- `docs/PROJECT.md`: the product contract.
- `docs/ARCHITECTURE.md`: the decisions the implementation honours.
- `docs/ISSUE-MAP.md`: the full card map and workflow.
- `docs/AGENT-HANDOFF.md`: starting point for the next agent.
- `docs/CLI.md`: the command line surface, its output contract, and exit codes.
- `docs/ADAPTER-CONTRACT.md`: the optional workload adapter interface.
- `docs/HOOKS.md`: the cooperative hook protocol for runtimes without an adapter.
- `docs/INSTALL.md`: installing the user service, with hardening and recovery notes.
- `docs/OPERATOR.md`: first-run configuration, capabilities, providers, idle and wake, jobs, privileges, troubleshooting, rollback, and migration.
- `docs/COMPATIBILITY.md`: the provider compatibility matrix with tested versions and hardware.
- `docs/LLAMACPP.md`: the llama.cpp server and router adapter, router unload administration, and the real-server verification.
- `docs/SERVING-COORDINATION.md`: request leases and the drain, sleep, and wake lifecycle.
- `CONTRIBUTING.md`: branch model and checks.

## License

MIT. See `LICENSE`.

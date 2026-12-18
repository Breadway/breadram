# breadram agent handoff

Read this before starting any breadram card. It says where things are, what the
rules are, and how to verify work.

## Read order

1. `docs/PROJECT.md` for the product contract (modes, capability reporting,
   privilege boundary, configuration locations, action ownership).
2. `docs/ARCHITECTURE.md` for the decisions the implementation must honour.
3. `docs/ISSUE-MAP.md` for the card list, dependencies, and workflow.
4. `CONTRIBUTING.md` for the branch model and checks.
5. `docs/OPERATOR.md` for the operator surface: first-run configuration,
   capabilities, providers, idle and wake, jobs, privileges, troubleshooting,
   rollback, and migration.

## Where the work lives

- Tracker: breadboard project `RAM` at https://breadboard.breadway.dev.
- Repository: `Breadway/breadram`, cloned under `~/Projects/Bread Ecosystem/`.
- Start point: this handoff, then `docs/ISSUE-MAP.md`. Do not start a card
  whose blockers are unverified unless a documented interface lets it stand
  alone.

## Rules

- Branches: `feature/<short-name>` or `fix/<short-name>` off `main`. One PR per
  card, referenced by its `RAM-<n>` key. Never commit to `main`.
- Move a card to `doing` when work starts, `review` when it is implemented and
  verified, and `done` only after verification.
- No AI attribution in commits or PR bodies (no `Co-Authored-By`, no
  `Generated with`).
- No em dashes in anything authored. Use a comma, colon, or full stop.
- No Go source. breadram is Rust.
- Do not invent scope. Implement the card, and nothing else.

## Verification

From a clean checkout, before claiming a card is done:

```
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo build --workspace
cargo test --workspace
```

`bash ci/check.sh` runs the same set with `--locked`. Any card that touches
system behaviour must also prove the standalone path with no optional
integration present. Tests that need hardware breadram cannot assume must be
gated and must report skips honestly.

## Current state

M1 through M4 have landed. The daemon and CLI are real: telemetry, workload
inventory, validated configuration, the versioned IPC surface, pressure
policy, host controls through systemd, the action coordinator with journalled
reversible actions and restart restore, and serving coordination with leases
and the drain, sleep, and wake lifecycle.

- Workloads and jobs: managed launch into scopes (RAM-20), protected, normal,
  and background priorities (RAM-21), bounded automatic per-workload budgets
  (RAM-22), pressure-aware job admission (RAM-24), and concurrency reduction
  with resume for opted-in jobs (RAM-25).
- Providers: Ollama, llama.cpp server and router, vLLM, the generic hook
  protocol, container and system-service workloads, bread events, and the
  optional breadsearch release adapter are implemented. The request-tracking
  gateway is RAM-45 (`breadram-core/src/serving/gateway.rs`): a deployment
  that declares tracking complete is what makes a resident but unused model
  releasable. With tracking unknown, a resident model reports active and
  nothing is planned against it. Nothing infers completeness.
- Desktop surfaces: breadbar pressure status and intervention notifications
  (RAM-26) and the bos-settings memory panel (RAM-27). Both are optional;
  core operation needs neither.
- Diagnostics: swap, compression, and OOM state is reported, never managed
  (RAM-23): layout, effective per-workload swap limit, and kernel OOM kill
  count in `diagnostics`, with constraints explained. Nothing global is ever
  changed and no second OOM killer is installed. Trends and workload growth
  diagnostics are RAM-28; efficacy, overhead, and inference-recovery
  measurements are RAM-30 under `docs/benchmarks/ram30/`.
- Delivery: user-service install with hardening and recovery (RAM-31,
  `docs/INSTALL.md`), CI and bakery packaging (RAM-32), deterministic replay
  fixtures (RAM-29), and the operator guide (RAM-33, `docs/OPERATOR.md`).

Measured evidence on record: the RAM-19 provider compatibility matrix in
`docs/COMPATIBILITY.md` (exact versions and hardware per adapter), the
llama.cpp build 11146 router run with Qwen3 8B in `docs/LLAMACPP.md`, and the
RAM-30 benchmark series in `docs/benchmarks/ram30/`.

What is not there yet, named rather than implied:

- BOS default-install inclusion and the clean BOS test install (automatic
  management, desktop controls, packaging, uninstall, no breadsearch) are
  unverified. breadram is bakery-registered and the standalone install is
  supported, but BOS package-list inclusion is a BOS-side decision behind the
  standing BOS confirmation gate. RAM-33 stays open on those gates; do not
  mark any release claim complete from this repo alone.
- A fresh headless run of the Ollama, llama.cpp, and vLLM paths on a clean
  target machine is still pending; the recorded evidence above is the current
  basis and says so.
- The llama.cpp adapter implements the documented router unload API as a
  confirmed operation and a slot-polling idle proxy: automatic unload requires
  fresh `GET /slots?model=<id>` readings with no processing slot for the idle
  window, and missing readings stay unknown. The proxy cannot see a request
  that begins and ends between polls, and `/slots` is not on the documented
  native-sleep exemption list. Single-model immediate manual sleep is not
  documented. The transport speaks loopback `http` only: `https` is
  refused with a reason rather than sent in the clear.

Read `docs/ADAPTER-CONTRACT.md` before touching an adapter, `docs/CLI.md` before
touching the command surface, `docs/SERVING-COORDINATION.md` before touching
leases or the sleep and wake lifecycle, and `docs/SWAP-AND-OOM.md` before
touching swap, compression, or OOM diagnostics.

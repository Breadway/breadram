//! The vLLM adapter: observation, level 2 sleep, and the ordered wake.
//!
//! What this adapter can honestly report and do:
//!
//! - **Observation**, from `GET /is_sleeping` on an explicitly configured
//!   endpoint. Disabled sleep (404/501), a denied endpoint (401/403), a
//!   worker failure (5xx), malformed JSON, and a missing answer all clear
//!   the previous reading, so stale sleep state can never be acted on.
//! - **Activity**, from request leases and from gateway activity notes. The
//!   provider has no endpoint here that proves it has no work in flight, so
//!   `is_sleeping` is never read as idleness: with no lease evidence the
//!   answer is unknown, a lease in flight (including a stream) is active,
//!   and idle runs from the moment the last lease ended.
//! - **Sleep**, at level 2 only, through the operation the executor drives.
//!   Level 1 offloads weights into CPU RAM, so it raises host memory and is
//!   never offered as host relief. Level 2 discards weights and KV cache
//!   and backs up only non-parameter state (plus any parameters the server
//!   was configured to preserve), so the device falls by the weights and
//!   cache less residual allocations while the host rises only by those
//!   backups. Neither figure is measured by this adapter: the operation
//!   claims no delta and says so.
//! - **Wake**, as the ordered level 2 restoration upstream documents:
//!   allocate weights (`POST /wake_up?tags=weights`), reload weights in
//!   place (`POST /collective_rpc` with `reload_weights`), allocate the KV
//!   cache (`POST /wake_up?tags=kv_cache`), then verify. All workers are
//!   one workload here: a failure on any rank at any step invalidates the
//!   whole restoration, and no step is called a success until the final
//!   reading reports the backend awake with the restore verified.
//!
//! Every URL this adapter can build is a module constant below. The sleep
//! and wake endpoints exist only on a server its operator started with
//! `VLLM_SERVER_DEV_MODE=1` and `--enable-sleep-mode`. Breadram never sets
//! either, never changes a running server's configuration, and refuses to
//! drive those endpoints on a non-loopback endpoint through the executor,
//! which ships no TLS stack. See `docs/VLLM.md`.

use std::sync::{Mutex, MutexGuard};

use serde::Deserialize;

use super::{
    AdapterCapabilities, AdapterCapability, AdapterOperation, Confirmation, OperationMethod,
    OperationRequest, ProbeOutcome, ProbeRequest, WorkloadAdapter,
};
use crate::config::{ActionKind, ProviderKind};
use crate::inventory::Workload;
use crate::policy::activity::ActivityEvidence;
use crate::serving::lease::{Admission, LeaseId, Leases, RequestMeta};

/// The sleep-state endpoint. Read-only, and the only discovery probe.
pub const IS_SLEEPING_PATH: &str = "/is_sleeping";
/// The sleep endpoint. Driven only at [`SLEEP_LEVEL`].
pub const SLEEP_PATH: &str = "/sleep";
/// The wake endpoint, driven once per restoration tag.
pub const WAKE_PATH: &str = "/wake_up";
/// The collective RPC endpoint, which reloads weights on every worker.
pub const COLLECTIVE_RPC_PATH: &str = "/collective_rpc";
/// The collective RPC method that reloads weights in place after level 2 sleep.
pub const RELOAD_WEIGHTS_METHOD: &str = "reload_weights";
/// The only sleep level this adapter drives.
///
/// Level 1 backs the weights up in CPU RAM, so choosing it under host
/// pressure would trade device bytes for host bytes at roughly parity.
/// Level 2 discards the weights instead and backs up only the remaining
/// state, which is the smaller host cost and the one that needs the
/// ordered restore below.
pub const SLEEP_LEVEL: u32 = 2;

/// One ordered request in the level 2 wake sequence.
///
/// Shared by the adapter and the gateway so both drive the same weights,
/// reload, KV cache order rather than two drifting copies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeStep {
    /// Position in the sequence, counting from one.
    pub ordinal: u8,
    /// Short name for a failure that names the step.
    pub label: &'static str,
    /// HTTP method.
    pub method: OperationMethod,
    /// Request target path plus any query.
    pub path: String,
    /// Optional JSON body.
    pub body: Option<String>,
}

/// The ordered level 2 wake requests: weights, reload, KV cache.
pub fn wake_sequence() -> [WakeStep; 3] {
    [
        WakeStep {
            ordinal: 1,
            label: "allocate weights",
            method: OperationMethod::Post,
            path: format!("{WAKE_PATH}?tags=weights"),
            body: None,
        },
        WakeStep {
            ordinal: 2,
            label: "reload weights",
            method: OperationMethod::Post,
            path: COLLECTIVE_RPC_PATH.to_string(),
            body: Some(format!("{{\"method\":{RELOAD_WEIGHTS_METHOD:?}}}")),
        },
        WakeStep {
            ordinal: 3,
            label: "allocate kv cache",
            method: OperationMethod::Post,
            path: format!("{WAKE_PATH}?tags=kv_cache"),
            body: None,
        },
    ]
}

/// One configured vLLM server, treated as one workload even when its
/// workers are distributed across ranks or nodes.
///
/// The adapter performs no I/O: it asks for probes with
/// [`WorkloadAdapter::discover`] and is handed the answers through
/// [`WorkloadAdapter::observe`]. Lease evidence arrives the same way, from
/// [`VllmAdapter::admit`] callers and from gateway activity notes, because
/// the provider itself cannot prove it is idle.
pub struct VllmAdapter {
    name: String,
    endpoint: String,
    scope: String,
    capabilities: AdapterCapabilities,
    state: Mutex<Observation>,
}

/// Everything one observation (and the lease evidence fed to it) comes to.
#[derive(Debug)]
struct Observation {
    /// What `GET /is_sleeping` last reported, when it answered readably.
    sleeping: Option<bool>,
    /// Whether the last sleep-state read succeeded.
    fresh: bool,
    /// When the last read was recorded, in monotonic milliseconds.
    observed_at_ms: Option<u64>,
    /// Why the last read could not be used, when it could not.
    last_error: Option<String>,
    /// The ordered level 2 restoration evidence.
    restore: RestoreState,
    /// Whether this backend has been seen asleep since it was last
    /// verified serving. A backend that starts awake needs no restore
    /// evidence; one that was asleep does.
    slept: bool,
    /// Requests fed directly to this adapter, by label only.
    leases: Leases,
    /// Whether any direct lease was ever admitted.
    lease_seen: bool,
    /// Whether a gateway currently holds a lease for this workload.
    external_active: bool,
    /// When gateway activity last ended, in monotonic milliseconds.
    external_idle_since_ms: Option<u64>,
    /// Whether gateway activity was ever noted for this workload.
    external_seen: bool,
}

impl Observation {
    fn empty() -> Self {
        Self {
            sleeping: None,
            fresh: false,
            observed_at_ms: None,
            last_error: None,
            restore: RestoreState::default(),
            slept: false,
            leases: Leases::new(0),
            lease_seen: false,
            external_active: false,
            external_idle_since_ms: None,
            external_seen: false,
        }
    }

    /// Whether inference may be sent to this backend.
    ///
    /// A never-slept, freshly observed awake backend may serve. A backend
    /// that has been asleep may serve only once its restoration is fully
    /// verified, and a backend whose last reading failed or reports sleep
    /// may not serve at all. An incomplete wake is therefore never a
    /// serving backend, whatever the individual step answers claimed.
    fn may_serve_inference(&self) -> bool {
        self.fresh && self.sleeping == Some(false) && (!self.slept || self.restore.may_serve())
    }

    /// Whether lease evidence proves nothing is in flight.
    ///
    /// Unknown tracking is not proof: before any lease or gateway note has
    /// been seen for this workload, nothing here may sleep.
    fn leases_idle(&self) -> bool {
        self.leases.in_flight() == 0
            && !self.external_active
            && (self.lease_seen || self.external_seen)
    }
}

impl std::fmt::Debug for VllmAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VllmAdapter")
            .field("name", &self.name)
            .field("endpoint", &self.endpoint)
            .field("scope", &self.scope)
            .field("capabilities", &self.capabilities)
            .field("state", &self.state)
            .finish()
    }
}

impl VllmAdapter {
    /// An adapter for one server, owning the workload with this scope key.
    ///
    /// Observation only until the registry grants the sleep and wake
    /// capabilities for an automation-enabled endpoint.
    pub fn new(
        name: impl Into<String>,
        endpoint: impl Into<String>,
        scope: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            endpoint: endpoint.into(),
            scope: scope.into(),
            capabilities: AdapterCapabilities::configured(&[
                AdapterCapability::Discovery,
                AdapterCapability::Activity,
            ]),
            state: Mutex::new(Observation::empty()),
        }
    }

    /// State the capability set, for example from the registry.
    pub fn with_capabilities(mut self, capabilities: AdapterCapabilities) -> Self {
        self.capabilities = capabilities;
        self
    }

    fn state(&self) -> MutexGuard<'_, Observation> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn owns_scope(&self, workload: &Workload) -> bool {
        workload.id.scope == self.scope
    }

    /// Admit a request this adapter can see, so it blocks sleep.
    ///
    /// A caller that routes inference through breadram feeds leases here
    /// (the daemon gateway feeds the same fact through activity notes).
    /// A lease holds a client label and timestamps only, never content.
    pub fn admit(&self, meta: RequestMeta, now_ms: u64) -> Admission {
        let mut state = self.state();
        state.lease_seen = true;
        state.leases.admit(meta, now_ms)
    }

    /// Release a lease because its request finished.
    pub fn finish(&self, id: LeaseId, now_ms: u64) {
        self.state().leases.finish(id, now_ms);
    }

    /// Release a lease because its client went away or it was cancelled.
    pub fn cancel(&self, id: LeaseId, now_ms: u64) {
        self.state().leases.cancel(id, now_ms);
    }

    /// Whether inference may be sent to this backend right now.
    ///
    /// This is the dispatch gate a caller consults before forwarding a
    /// request: after a level 2 sleep it stays false through every partial
    /// wake and on any worker failure, and only a verified restoration
    /// with a fresh awake reading opens it.
    pub fn may_serve_inference(&self) -> bool {
        self.state().may_serve_inference()
    }

    /// Why the last sleep-state reading could not be used, when it could not.
    pub fn last_error(&self) -> Option<String> {
        self.state().last_error.clone()
    }

    fn sleeping_url(&self) -> String {
        format!("{}{IS_SLEEPING_PATH}", self.endpoint)
    }
}

#[derive(Deserialize)]
struct Sleeping {
    is_sleeping: bool,
}

impl WorkloadAdapter for VllmAdapter {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> ProviderKind {
        ProviderKind::Vllm
    }

    fn endpoint(&self) -> &str {
        &self.endpoint
    }

    fn capabilities(&self) -> &AdapterCapabilities {
        &self.capabilities
    }

    fn owns(&self, workload: &Workload) -> bool {
        self.owns_scope(workload)
    }

    fn discover(&self) -> Vec<ProbeRequest> {
        if !self.capabilities.observes(AdapterCapability::Discovery) {
            return Vec::new();
        }
        vec![ProbeRequest::get(self.sleeping_url())]
    }

    fn observe(&self, outcomes: &[ProbeOutcome], at_ms: u64) -> Vec<String> {
        let url = self.sleeping_url();
        let mut reading: Option<bool> = None;
        let mut error: Option<String> = None;
        for outcome in outcomes {
            if outcome.request.url != url {
                continue;
            }
            match &outcome.result {
                Ok(response) if response.status == 200 => {
                    match serde_json::from_str::<Sleeping>(&response.body) {
                        Ok(parsed) => reading = Some(parsed.is_sleeping),
                        Err(err) => {
                            error = Some(format!("the sleep state could not be read: {err}"));
                        }
                    }
                }
                Ok(response) => {
                    error = Some(format!(
                        "the sleep state answered {} and could not be read",
                        response.status
                    ));
                }
                Err(err) => {
                    error = Some(format!("the provider could not be reached: {err}"));
                }
            }
        }
        let mut state = self.state();
        state.observed_at_ms = Some(at_ms);
        match reading {
            Some(sleeping) => {
                state.fresh = true;
                state.last_error = None;
                state.sleeping = Some(sleeping);
                if sleeping {
                    // Weights are gone. Any earlier restoration evidence
                    // describes weights that no longer exist.
                    if state.restore.may_serve() {
                        state.restore = RestoreState::default();
                    }
                    state.slept = true;
                } else if state.restore == RestoreState::CacheAllocated {
                    // Every component is awake on every worker and the
                    // ordered steps are on record: the final verification
                    // step is the backend reporting itself awake.
                    let _ = state.restore.record(RestoreStep::VerifyInference, true);
                }
            }
            None => {
                // A failed reading clears the previous one. Stale sleep
                // state must never be acted on, and a backend that cannot
                // be read may not be served into on stale evidence.
                state.fresh = false;
                state.sleeping = None;
                state.last_error = error;
            }
        }
        let sleeping = state.sleeping;
        let may_serve = state.may_serve_inference();
        vec![format!(
            "provider {}: vLLM sleeping={sleeping:?}; host and device memory unknown (inference may serve: {may_serve}); sleep state alone is not proof of idle requests or restored weights",
            self.name
        )]
    }

    fn activity(&self, workload: &Workload) -> ActivityEvidence {
        if !self.owns_scope(workload) || !self.capabilities.observes(AdapterCapability::Activity) {
            return ActivityEvidence::Unknown;
        }
        let state = self.state();
        // Any lease in flight, direct or through the gateway, and in
        // particular any stream, is activity. Sleep state says nothing
        // about requests, so it is not consulted here.
        if state.leases.in_flight() > 0 || state.external_active {
            return ActivityEvidence::Active;
        }
        // Idle runs from the latest moment any tracker last had work. With
        // no tracker evidence at all the answer stays unknown, and unknown
        // is never idle.
        let mut idle_since: Option<u64> = None;
        if state.lease_seen {
            idle_since = Some(state.leases.last_activity_ms());
        }
        if state.external_seen {
            let since = state.external_idle_since_ms.unwrap_or(0);
            idle_since = Some(idle_since.map_or(since, |current| current.max(since)));
        }
        match idle_since {
            Some(since_ms) => ActivityEvidence::Idle { since_ms },
            None => ActivityEvidence::Unknown,
        }
    }

    fn note_external_activity(&self, workload: &Workload, active: bool, at_ms: u64) {
        if !self.owns_scope(workload) {
            return;
        }
        let mut state = self.state();
        state.external_seen = true;
        if active {
            state.external_active = true;
        } else if state.external_active {
            state.external_active = false;
            state.external_idle_since_ms = Some(at_ms);
        } else if state.external_idle_since_ms.is_none() {
            // First note for a tracked workload with nothing in flight:
            // idle runs from now, never from before tracking existed.
            state.external_idle_since_ms = Some(at_ms);
        }
    }

    fn operation(&self, action: ActionKind, workload: &Workload) -> Option<AdapterOperation> {
        if action != ActionKind::SleepModel || !self.owns_scope(workload) {
            return None;
        }
        // Sleep needs its wake: level 2 discards the weights, so offering
        // the sleep without the verified restoration path would strand
        // the backend. Both capabilities come from configuration.
        if !self.capabilities.supports(AdapterCapability::SleepModel)
            || !self.capabilities.supports(AdapterCapability::WakeModel)
        {
            return None;
        }
        let state = self.state();
        // Only a freshly read, awake, servable backend may be put to
        // sleep, and only on lease evidence: no in-flight request of any
        // kind, streamed or queued, and tracking that exists at all.
        if !state.fresh || state.sleeping != Some(false) || !state.may_serve_inference() {
            return None;
        }
        if !state.leases_idle() {
            return None;
        }
        Some(AdapterOperation {
            kind: action,
            request: OperationRequest {
                method: OperationMethod::Post,
                url: format!("{}{SLEEP_PATH}?level={SLEEP_LEVEL}", self.endpoint),
                auth: super::probe::Auth::None,
                body: None,
            },
            // No delta is claimed. Level 2 frees device memory by the
            // weights and KV cache less whatever stays resident (CUDA
            // graphs, communicator buffers, residual allocations), and it
            // raises host memory only by the CPU backups of the remaining
            // non-parameter state and any preserved parameters. Both
            // figures are server state breadram cannot read, so the
            // honest expectation is unknown on each side separately.
            expected_host_ram_delta: 0,
            expected_device_ram_delta: 0,
            reversible: true,
            note: format!(
                "level {SLEEP_LEVEL} sleep discards the vLLM weights and KV cache on every worker: device memory falls by the weights and cache less residual allocations, host memory rises only by CPU backups of the remaining state, and waking costs the ordered restore (allocate weights, reload weights, allocate KV cache, verify) before any inference may resume; level 1 is not used, because it offloads the weights into host RAM and is not host relief"
            ),
            confirmation: Confirmation::sleeping(
                ProbeRequest::get(self.sleeping_url()),
                true,
            ),
        })
    }

    fn wake_operations(&self, workload: &Workload) -> Vec<AdapterOperation> {
        if !self.owns_scope(workload) {
            return Vec::new();
        }
        if !self.capabilities.supports(AdapterCapability::WakeModel) {
            return Vec::new();
        }
        let mut state = self.state();
        // Only a backend last read as asleep may be woken, and a wake
        // always restarts the ordered sequence: evidence from an earlier,
        // abandoned attempt describes a restoration that never finished.
        if !state.fresh || state.sleeping != Some(true) {
            return Vec::new();
        }
        state.restore = RestoreState::default();
        let steps = wake_sequence();
        let notes = [
            "wake step 1 of 3: allocate weight memory on every worker; weights are still missing, so nothing may be served yet",
            "wake step 2 of 3: reload the weights collectively on every worker; a worker that fails here invalidates the whole restoration",
            "wake step 3 of 3: allocate the KV cache on every worker; serving resumes only after the backend also reports itself fully awake",
        ];
        steps
            .into_iter()
            .enumerate()
            .map(|(index, step)| AdapterOperation {
                kind: ActionKind::SleepModel,
                request: OperationRequest {
                    method: step.method,
                    url: format!("{}{}", self.endpoint, step.path),
                    auth: super::probe::Auth::None,
                    body: step.body,
                },
                expected_host_ram_delta: 0,
                expected_device_ram_delta: 0,
                reversible: false,
                note: notes[index].to_string(),
                confirmation: Confirmation::sleeping(
                    ProbeRequest::get(self.sleeping_url()),
                    index != 2,
                ),
            })
            .collect()
    }

    fn note_wake_step(&self, index: usize, success: bool) {
        let step = match index {
            0 => RestoreStep::AllocateWeights,
            1 => RestoreStep::ReloadWeights,
            2 => RestoreStep::AllocateCache,
            _ => {
                self.state().restore = RestoreState::default();
                return;
            }
        };
        let mut state = self.state();
        // A step reported out of order, or a failed one on any worker,
        // invalidates the entire restoration: the workload is treated as
        // one, so partial evidence from other ranks counts for nothing.
        let _ = state.restore.record(step, success);
    }

    fn wake_verified(&self, workload: &Workload) -> bool {
        self.owns_scope(workload) && self.state().may_serve_inference()
    }
}

/// Ordered evidence required after discarding weights at sleep level 2.
///
/// A step recorded out of order, or a failure on any worker at any step,
/// invalidates the entire workload's restoration evidence: recovery
/// restarts from missing weights rather than resuming from a state a
/// failed rank never reached.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RestoreState {
    #[default]
    MissingWeights,
    WeightsAllocated,
    WeightsReloaded,
    CacheAllocated,
    Verified,
}

impl RestoreState {
    /// Advance only the next step; out-of-order or failed evidence invalidates all.
    pub fn record(&mut self, step: RestoreStep, success: bool) -> bool {
        let next = match (*self, step, success) {
            (Self::MissingWeights, RestoreStep::AllocateWeights, true) => Self::WeightsAllocated,
            (Self::WeightsAllocated, RestoreStep::ReloadWeights, true) => Self::WeightsReloaded,
            (Self::WeightsReloaded, RestoreStep::AllocateCache, true) => Self::CacheAllocated,
            (Self::CacheAllocated, RestoreStep::VerifyInference, true) => Self::Verified,
            _ => {
                *self = Self::MissingWeights;
                return false;
            }
        };
        *self = next;
        true
    }

    pub fn may_serve(&self) -> bool {
        *self == Self::Verified
    }
}

#[derive(Debug, Clone, Copy)]
pub enum RestoreStep {
    AllocateWeights,
    ReloadWeights,
    AllocateCache,
    VerifyInference,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::Response;
    use crate::inventory::{ControlLevel, MemoryAccounting, WorkloadId};
    use crate::serving::lease::RequestMeta;

    const SCOPE: &str = "unit:vllm.service";
    const ENDPOINT: &str = "http://127.0.0.1:8000";

    fn workload(scope: &str) -> Workload {
        Workload {
            id: WorkloadId {
                scope: scope.to_string(),
                generation: 1,
            },
            name: scope.to_string(),
            pids: vec![100],
            accounting: MemoryAccounting::Cgroup {
                current_bytes: Some(1024),
            },
            control: ControlLevel::Eligible,
            limit_bytes: None,
            ancestor_bytes: None,
            programs: Vec::new(),
        }
    }

    fn adapter() -> VllmAdapter {
        VllmAdapter::new("vllm", ENDPOINT, SCOPE).with_capabilities(
            AdapterCapabilities::configured(&[
                AdapterCapability::Discovery,
                AdapterCapability::Activity,
                AdapterCapability::SleepModel,
                AdapterCapability::WakeModel,
            ]),
        )
    }

    fn observe_sleeping(adapter: &VllmAdapter, at_ms: u64, body: &str, status: u16) {
        adapter.observe(
            &[ProbeOutcome {
                request: ProbeRequest::get(format!("{ENDPOINT}{IS_SLEEPING_PATH}")),
                result: Ok(Response::new(status, body)),
            }],
            at_ms,
        );
    }

    fn observe_awake(adapter: &VllmAdapter, at_ms: u64) {
        observe_sleeping(adapter, at_ms, r#"{"is_sleeping": false}"#, 200);
    }

    /// An awake adapter whose leases have been fed and have drained since t=0.
    fn idle_awake_adapter() -> VllmAdapter {
        let adapter = adapter();
        observe_awake(&adapter, 1_000);
        let admission = adapter.admit(RequestMeta::new("client"), 1_000);
        adapter.finish(admission.lease(), 2_000);
        adapter
    }

    #[test]
    fn incomplete_or_failed_restore_never_serves() {
        let mut state = RestoreState::default();
        assert!(!state.record(RestoreStep::VerifyInference, true));
        for step in [
            RestoreStep::AllocateWeights,
            RestoreStep::ReloadWeights,
            RestoreStep::AllocateCache,
        ] {
            assert!(state.record(step, true));
            assert!(!state.may_serve());
        }
        assert!(state.record(RestoreStep::VerifyInference, true));
        assert!(state.may_serve());
        assert!(!state.record(RestoreStep::VerifyInference, false));
        assert!(!state.may_serve());
    }

    #[test]
    fn disabled_denied_and_partial_responses_clear_sleep_observation() {
        let adapter = adapter();
        for (status, body) in [
            (200, r#"{"is_sleeping":true}"#),
            (404, "{}"),
            (401, "{}"),
            (200, "{}"),
            (500, "{}"),
        ] {
            observe_sleeping(&adapter, 100, body, status);
            let state = adapter.state();
            let expected = if status == 200 && body.contains("true") {
                Some(true)
            } else {
                None
            };
            assert_eq!(state.sleeping, expected, "status {status} body {body}");
            assert_eq!(state.fresh, expected.is_some());
        }
        // A cleared reading offers neither sleep nor wake.
        assert!(!adapter.state().fresh);
        assert!(adapter
            .operation(ActionKind::SleepModel, &workload(SCOPE))
            .is_none());
        assert!(adapter.wake_operations(&workload(SCOPE)).is_empty());
    }

    #[test]
    fn an_unobserved_or_untracked_backend_never_offers_sleep() {
        let adapter = adapter();
        // No reading and no lease evidence: unknown, and nothing offered.
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Unknown
        );
        assert!(adapter
            .operation(ActionKind::SleepModel, &workload(SCOPE))
            .is_none());
        // A reading alone is still not idleness.
        observe_awake(&adapter, 1_000);
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Unknown
        );
        assert!(adapter
            .operation(ActionKind::SleepModel, &workload(SCOPE))
            .is_none());
        assert!(adapter.may_serve_inference());
    }

    #[test]
    fn an_active_stream_refuses_sleep_until_it_ends() {
        let adapter = adapter();
        observe_awake(&adapter, 1_000);
        let admission = adapter.admit(RequestMeta::new("client").streaming(), 1_000);
        assert_eq!(adapter.activity(&workload(SCOPE)), ActivityEvidence::Active);
        assert!(
            adapter
                .operation(ActionKind::SleepModel, &workload(SCOPE))
                .is_none(),
            "a live stream holds the backend open"
        );
        adapter.finish(admission.lease(), 5_000);
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Idle { since_ms: 5_000 }
        );
        let operation = adapter
            .operation(ActionKind::SleepModel, &workload(SCOPE))
            .expect("an idle, awake, tracked backend may sleep");
        assert_eq!(
            operation.request.url,
            format!("{ENDPOINT}{SLEEP_PATH}?level={SLEEP_LEVEL}")
        );
        assert_eq!(operation.request.method, OperationMethod::Post);
        assert_eq!(SLEEP_LEVEL, 2, "level 1 offloads weights into host RAM");
        assert!(operation.confirmation.confirms(r#"{"is_sleeping": true}"#));
        assert!(!operation.confirmation.confirms(r#"{"is_sleeping": false}"#));
    }

    #[test]
    fn gateway_activity_notes_gate_sleep_the_same_way() {
        let adapter = adapter();
        observe_awake(&adapter, 1_000);
        adapter.note_external_activity(&workload(SCOPE), true, 2_000);
        assert_eq!(adapter.activity(&workload(SCOPE)), ActivityEvidence::Active);
        assert!(adapter
            .operation(ActionKind::SleepModel, &workload(SCOPE))
            .is_none());
        adapter.note_external_activity(&workload(SCOPE), false, 9_000);
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Idle { since_ms: 9_000 }
        );
        assert!(adapter
            .operation(ActionKind::SleepModel, &workload(SCOPE))
            .is_some());
    }

    #[test]
    fn sleep_without_the_wake_capability_is_never_offered() {
        let adapter = VllmAdapter::new("vllm", ENDPOINT, SCOPE).with_capabilities(
            AdapterCapabilities::configured(&[
                AdapterCapability::Discovery,
                AdapterCapability::Activity,
                AdapterCapability::SleepModel,
            ]),
        );
        observe_awake(&adapter, 1_000);
        let admission = adapter.admit(RequestMeta::new("client"), 1_000);
        adapter.finish(admission.lease(), 2_000);
        assert!(
            adapter
                .operation(ActionKind::SleepModel, &workload(SCOPE))
                .is_none(),
            "a level 2 sleep with no restore path would strand the backend"
        );
        assert!(adapter.wake_operations(&workload(SCOPE)).is_empty());
    }

    #[test]
    fn a_worker_failure_mid_restore_invalidates_the_whole_wake() {
        let adapter = idle_awake_adapter();
        observe_sleeping(&adapter, 3_000, r#"{"is_sleeping":true}"#, 200);
        assert!(!adapter.may_serve_inference());
        let steps = adapter.wake_operations(&workload(SCOPE));
        assert_eq!(steps.len(), 3);
        assert_eq!(
            steps[0].request.url,
            format!("{ENDPOINT}{WAKE_PATH}?tags=weights")
        );
        assert_eq!(
            steps[1].request.url,
            format!("{ENDPOINT}{COLLECTIVE_RPC_PATH}")
        );
        assert!(steps[1]
            .request
            .body
            .as_deref()
            .unwrap_or_default()
            .contains(RELOAD_WEIGHTS_METHOD));
        assert_eq!(
            steps[2].request.url,
            format!("{ENDPOINT}{WAKE_PATH}?tags=kv_cache")
        );
        adapter.note_wake_step(0, true);
        // One worker fails the collective reload: the whole workload's
        // restoration evidence is invalid, however far step 1 got.
        adapter.note_wake_step(1, false);
        assert_eq!(adapter.state().restore, RestoreState::MissingWeights);
        adapter.note_wake_step(2, true);
        assert_eq!(
            adapter.state().restore,
            RestoreState::MissingWeights,
            "an out-of-order step after a failure must not advance anything"
        );
        observe_awake(&adapter, 4_000);
        assert!(
            !adapter.may_serve_inference(),
            "an incomplete wake must never read as serving"
        );
        assert!(!adapter.wake_verified(&workload(SCOPE)));
        // A fresh wake restarts the ordered sequence from the top.
        observe_sleeping(&adapter, 5_000, r#"{"is_sleeping":true}"#, 200);
        assert_eq!(adapter.wake_operations(&workload(SCOPE)).len(), 3);
        adapter.note_wake_step(0, true);
        adapter.note_wake_step(1, true);
        adapter.note_wake_step(2, true);
        assert!(!adapter.may_serve_inference());
        observe_awake(&adapter, 6_000);
        assert!(adapter.may_serve_inference());
        assert!(adapter.wake_verified(&workload(SCOPE)));
    }

    #[test]
    fn inference_succeeds_only_after_the_full_ordered_restore() {
        let adapter = idle_awake_adapter();
        // Awake and never slept: serving, and sleep is offered.
        assert!(adapter.may_serve_inference());
        observe_sleeping(&adapter, 3_000, r#"{"is_sleeping":true}"#, 200);
        assert!(!adapter.may_serve_inference());
        assert!(adapter
            .operation(ActionKind::SleepModel, &workload(SCOPE))
            .is_none());
        assert_eq!(adapter.wake_operations(&workload(SCOPE)).len(), 3);
        // Steps landing out of order verify nothing.
        adapter.note_wake_step(2, true);
        assert_eq!(adapter.state().restore, RestoreState::MissingWeights);
        adapter.note_wake_step(0, true);
        adapter.note_wake_step(1, true);
        assert!(!adapter.may_serve_inference());
        adapter.note_wake_step(2, true);
        assert!(!adapter.may_serve_inference());
        // Only the backend reporting itself fully awake completes it.
        observe_awake(&adapter, 4_000);
        assert_eq!(adapter.state().restore, RestoreState::Verified);
        assert!(adapter.may_serve_inference());
        // And a later sleep discards that verification with the weights.
        observe_sleeping(&adapter, 5_000, r#"{"is_sleeping":true}"#, 200);
        assert!(!adapter.may_serve_inference());
        assert_eq!(adapter.state().restore, RestoreState::MissingWeights);
    }
}

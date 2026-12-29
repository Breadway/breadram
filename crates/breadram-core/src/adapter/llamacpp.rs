//! The llama.cpp server adapter.
//!
//! This adapter observes documented idle-timer-exempt endpoints and, when
//! automation is enabled, exposes the router's documented unload operation
//! to conformance callers. Daemon policy unloads a loaded router model only
//! when a complete idle signal is present: every loaded router model has a
//! fresh slot reading from `GET /slots?model=<id>` showing no processing slot,
//! and no activity has been observed inside the policy idle window.
//! Correlated per-model status confirmation is implemented and verified
//! against a real server (see docs/LLAMACPP.md): unload, reload, inference
//! after relief, and separately measured host and device effects.
//!
//! What it can honestly report:
//!
//! - **Inventory**, from the router's `GET /models` (each model's id, path,
//!   and status) or a single model's path from `GET /props`. Properties are
//!   only used for single-model inventory after `/models` reports absence.
//! - **Activity**, from slot polling for loaded router models plus a
//!   monotonic last-activity timestamp. A processing slot is active; a missing
//!   or failed slot reading is unknown, never idle. A valid router inventory
//!   containing only unloaded or sleeping models, or a single-model properties
//!   response reporting sleep, is idle.
//!
//! Slot polling is a proxy, not a provider request-completion stream. A request
//! that starts and ends between polls is not observed, and `/slots` is not on
//! the documented idle-timer exemption list, so polling it may reset the native
//! sleep timer on builds that implement one. Those limits are reported in
//! diagnostics rather than hidden.
//!
//! Every URL this adapter can build is listed in the module constants. The write
//! path is the router's documented `POST /models/unload`, driven only when
//! automation enables the UnloadModel capability and confirmed by the exact
//! model id plus its status in the same `/models` entry. Single-model servers
//! expose no documented manual unload and are never written to. A logical
//! unload status is not a measurement of memory reclaimed.
//!
//! Observation itself uses the endpoints that are exempt from the server's idle
//! timer (`/health`, `/props`, `/models`), plus `/slots` for loaded router
//! models when activity evidence is required.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard};

use serde::Deserialize;

use crate::config::{ActionKind, ProviderKind};
use crate::inventory::Workload;
use crate::policy::activity::ActivityEvidence;

use super::capability::{AdapterCapabilities, AdapterCapability, CAPABILITY_PROBE_VERSION};
use super::probe::{classify, ProbeRequest, Response};
use super::{
    AdapterOperation, Confirmation, ManagedResource, OperationRequest, ProbeOutcome,
    WorkloadAdapter,
};

/// The readiness endpoint, public and always exempt from the idle timer.
pub const HEALTH_PATH: &str = "/health";
/// The router's model list, exempt from the idle timer.
pub const MODELS_PATH: &str = "/models";
/// The server's global properties, exempt from the idle timer.
pub const PROPS_PATH: &str = "/props";
/// Slot monitoring for one router model, read with a `model` query parameter.
///
/// Its exemption from the native idle timer is not documented, so polling it is
/// an explicit activity-signal trade-off reported in diagnostics.
pub const SLOTS_PATH: &str = "/slots";
/// The router's documented unload endpoint, driven only when automation is on.
pub const UNLOAD_PATH: &str = "/models/unload";
/// How long unload confirmation polls `/models` for the asynchronous child exit.
pub const UNLOAD_CONFIRM_WAIT_MS: u64 = 2_000;
/// Not used by discovery: this path is not documented as idle-timer exempt.
pub const V1_MODELS_PATH: &str = "/v1/models";
/// The model the server itself reports, used for diagnostics.
pub const MODEL_PATH_NOTE: &str = "model_path";

/// What a model is doing right now, as the server reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModelStatus {
    /// The router has loaded the model and it is serving.
    Loaded,
    /// The router is loading it now.
    Loading,
    /// The server is downloading the model files.
    Downloading,
    /// The router holds the model but nothing is loaded.
    Unloaded,
    /// The server put the model to sleep itself.
    Sleeping,
    /// The last load attempt failed.
    Failed,
    /// Missing or unrecognized state, never evidence of inactivity.
    Unknown,
}

impl ModelStatus {
    /// The wire name the router reports.
    pub fn as_str(&self) -> &'static str {
        match self {
            ModelStatus::Loaded => "loaded",
            ModelStatus::Loading => "loading",
            ModelStatus::Downloading => "downloading",
            ModelStatus::Unloaded => "unloaded",
            ModelStatus::Sleeping => "sleeping",
            ModelStatus::Failed => "failed",
            ModelStatus::Unknown => "unknown",
        }
    }
}

/// One model the server reported.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReportedModel {
    /// The model id the router uses, or the single model's id.
    pub id: String,
    /// What the server says it is doing.
    pub status: ModelStatus,
    /// The model file size, when the server reported one.
    ///
    /// A memory-mapped model shares pages with the page cache, so this is an
    /// estimate of model bytes and never a measurement of host RAM usage.
    pub size_bytes: Option<u64>,
}

/// One fresh slot reading for a loaded router model.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SlotReading {
    /// How many slots the model reported.
    total: usize,
    /// How many of those slots reported processing.
    processing: usize,
}

/// The loaded-model slot state this observation can prove.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SlotState {
    /// No model is currently loaded, so slot polling is not needed.
    NotLoaded,
    /// Every loaded model has a fresh reading and none is processing.
    Idle { slots: usize },
    /// At least one loaded model has a fresh reading showing processing.
    Processing { processing: usize, slots: usize },
    /// A loaded model has no usable slot reading, so idleness is unproven.
    Missing,
}

/// The adapter's view of one llama.cpp server.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Observation {
    /// What the server answered to the model list, when the surface exists.
    models: Vec<ReportedModel>,
    /// Whether the last read of the model list succeeded.
    fresh: bool,
    /// Whether the last readiness read succeeded.
    health_ok: bool,
    /// Whether the server itself reports sleeping.
    sleeping: Option<bool>,
    /// Whether this is a router (many models) rather than one model.
    router: bool,
    /// The model file the server named, when it did.
    model_path: Option<String>,
    last_error: Option<String>,
    observed_at_ms: Option<u64>,
    /// When the server was first seen holding nothing, in monotonic ms.
    idle_since_ms: Option<u64>,
    /// Idle start retained across the first and follow-up probe phases of one
    /// poll cycle, so the idle window is not reset between them.
    pending_idle_since_ms: Option<u64>,
    /// Fresh slot readings by loaded model id.
    slots: BTreeMap<String, SlotReading>,
    /// When the adapter last observed activity, in monotonic ms.
    last_activity_ms: Option<u64>,
    /// Whether a tracked gateway currently holds a request for this scope.
    external_active: bool,
}

impl Observation {
    fn empty() -> Self {
        Self {
            models: Vec::new(),
            fresh: false,
            health_ok: false,
            sleeping: None,
            router: false,
            model_path: None,
            last_error: None,
            observed_at_ms: None,
            idle_since_ms: None,
            pending_idle_since_ms: None,
            slots: BTreeMap::new(),
            last_activity_ms: None,
            external_active: false,
        }
    }
}

/// An adapter for one configured llama.cpp server.
///
/// The adapter performs no I/O: it asks for probes with
/// [`WorkloadAdapter::discover`] and is handed the answers back through
/// [`WorkloadAdapter::observe`]. Until an answer has been recorded the
/// workload reports unknown activity, which policy never treats as idle.
pub struct LlamaCppAdapter {
    name: String,
    endpoint: String,
    scope: String,
    capabilities: AdapterCapabilities,
    state: Mutex<Observation>,
}

impl std::fmt::Debug for LlamaCppAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LlamaCppAdapter")
            .field("name", &self.name)
            .field("endpoint", &self.endpoint)
            .field("scope", &self.scope)
            .field("capabilities", &self.capabilities)
            .field("state", &self.state)
            .finish()
    }
}

impl LlamaCppAdapter {
    /// An adapter for one server, owning the workload with this scope key.
    pub fn new(
        name: impl Into<String>,
        endpoint: impl Into<String>,
        scope: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            endpoint: endpoint.into(),
            scope: scope.into(),
            capabilities: AdapterCapabilities::observation_only(),
            state: Mutex::new(Observation::empty()),
        }
    }

    /// State the capability set, for example from the registry.
    pub fn with_capabilities(mut self, capabilities: AdapterCapabilities) -> Self {
        self.capabilities = capabilities;
        self
    }

    /// The capability set a probe of these endpoints establishes.
    ///
    /// Observation is the implementation ceiling, not the upstream API ceiling.
    pub fn capabilities_from_probes(models: &Response, props: &Response) -> AdapterCapabilities {
        let list = classify(models).is_usable() && parse_models(&models.body).is_ok();
        let info = matches!(models.status, 404 | 405 | 501)
            && classify(props).is_usable()
            && parse_props(&props.body).is_ok_and(|(sleeping, path)| {
                sleeping.is_some() && path.is_some_and(|path| !path.is_empty())
            });
        AdapterCapabilities::from_probe(
            CAPABILITY_PROBE_VERSION,
            [
                (AdapterCapability::Discovery, CapabilityStateProbe::ok()),
                (
                    AdapterCapability::Inventory,
                    if list || info {
                        CapabilityStateProbe::ok()
                    } else {
                        CapabilityStateProbe::unavailable(
                            "neither the model list nor the model info answered",
                        )
                    },
                ),
                (
                    AdapterCapability::Activity,
                    if list || info {
                        CapabilityStateProbe::ok()
                    } else {
                        CapabilityStateProbe::unavailable(
                            "the server reports no state to read activity from",
                        )
                    },
                ),
            ],
        )
    }

    fn state(&self) -> MutexGuard<'_, Observation> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Whether the server answered with a model list last tick.
    pub fn is_fresh(&self) -> bool {
        self.state().fresh
    }

    /// Why the last reading could not be used, when it could not.
    pub fn last_error(&self) -> Option<String> {
        self.state().last_error.clone()
    }

    /// When this adapter last observed activity, in monotonic milliseconds.
    pub fn last_activity_ms(&self) -> Option<u64> {
        self.state().last_activity_ms
    }

    /// The slot-monitoring URL for one router model.
    fn slots_url(&self, model_id: &str) -> String {
        format!(
            "{}{SLOTS_PATH}?model={}",
            self.endpoint,
            encode_query_component(model_id)
        )
    }

    /// Apply fresh slot readings to the current model-list observation.
    fn apply_slot_results(
        &self,
        state: &mut Observation,
        mut slot_results: BTreeMap<String, Result<Response, String>>,
        suppress_missing_notes: bool,
        notes: &mut Vec<String>,
    ) {
        state.slots.clear();
        if !state.router {
            return;
        }
        let loaded_model_ids: Vec<String> = state
            .models
            .iter()
            .filter(|model| model.status == ModelStatus::Loaded)
            .map(|model| model.id.clone())
            .collect();
        for model_id in loaded_model_ids {
            match slot_results.remove(&model_id) {
                Some(Ok(response)) => {
                    if classify(&response).is_usable() {
                        match parse_slots(&response.body) {
                            Ok(reading) => {
                                state.slots.insert(model_id, reading);
                            }
                            Err(reason) => {
                                notes.push(format!(
                                    "provider {}: the router slot list for {} could not be read: {reason}; loaded model idleness is unknown and automatic unload remains unavailable",
                                    self.name, model_id
                                ));
                            }
                        }
                    } else if matches!(response.status, 404 | 405 | 501) {
                        notes.push(format!(
                            "provider {}: the router exposes no slot activity endpoint ({} for {} answered {}); only loaded residency is visible, so idleness is unknown and automatic unload remains unavailable without a complete request activity signal",
                            self.name,
                            SLOTS_PATH,
                            model_id,
                            response.status
                        ));
                    } else {
                        notes.push(format!(
                            "provider {}: the router slot activity endpoint for {} answered {}; loaded model idleness is unknown and automatic unload remains unavailable",
                            self.name, model_id, response.status
                        ));
                    }
                }
                Some(Err(reason)) => {
                    notes.push(format!(
                        "provider {}: the router slot activity probe for {} failed: {reason}; loaded model idleness is unknown and automatic unload remains unavailable",
                        self.name, model_id
                    ));
                }
                None => {
                    if !suppress_missing_notes {
                        notes.push(format!(
                            "provider {}: loaded router model {} has no current slot activity reading; automatic unload remains unavailable until {} succeeds with no processing slot",
                            self.name,
                            model_id,
                            self.slots_url(&model_id)
                        ));
                    }
                }
            }
        }
    }

    /// Finish one observation: track activity time, update the idle clock, and
    /// report slot-proxy state.
    fn finalize_observation(
        &self,
        state: &mut Observation,
        at_ms: u64,
        previous_idle: Option<u64>,
        notes: &mut Vec<String>,
    ) {
        let slot_state = state.slot_state();
        if matches!(slot_state, SlotState::Processing { .. })
            || state.models.iter().any(|model| {
                matches!(
                    model.status,
                    ModelStatus::Loading | ModelStatus::Downloading
                )
            })
        {
            state.last_activity_ms =
                Some(state.last_activity_ms.map_or(at_ms, |prev| prev.max(at_ms)));
        }
        // A failed or unknown status, a processing or missing slot reading, a
        // single-model loaded server with no slot signal, a gateway lease, or a
        // failed read all hold attention: none may be read as retirement.
        let holds_attention = !state.fresh
            || state.last_error.is_some()
            || state.external_active
            || state.models.iter().any(|model| {
                matches!(
                    model.status,
                    ModelStatus::Loading
                        | ModelStatus::Downloading
                        | ModelStatus::Failed
                        | ModelStatus::Unknown
                )
            })
            || matches!(
                slot_state,
                SlotState::Processing { .. } | SlotState::Missing
            )
            || (!state.router
                && state
                    .models
                    .iter()
                    .any(|model| model.status == ModelStatus::Loaded));
        if holds_attention {
            state.idle_since_ms = None;
        } else {
            state.idle_since_ms = Some(previous_idle.unwrap_or(at_ms).min(at_ms));
        }

        if state.router {
            match slot_state {
                SlotState::Processing { processing, slots } => {
                    notes.push(format!(
                        "provider {}: router slot polling reports {} processing of {} slot(s) across loaded models; activity is active",
                        self.name, processing, slots
                    ));
                }
                SlotState::Idle { slots } => {
                    let last_activity = state
                        .last_activity_ms
                        .map_or_else(|| "none observed".to_string(), |ms| format!("{ms} ms"));
                    notes.push(format!(
                        "provider {}: router slot polling reports no processing slot across {} slot(s) of loaded models (last observed activity: {}); this is a polling proxy, so a request starting and ending between polls is not observed and /slots is not on the documented native-sleep exemption list",
                        self.name, slots, last_activity
                    ));
                }
                SlotState::NotLoaded | SlotState::Missing => {}
            }
        }
        if let Some(reason) = &state.last_error {
            notes.push(format!(
                "provider {} observation failed: {reason}",
                self.name
            ));
        }
    }

    fn owns_scope(&self, workload: &Workload) -> bool {
        workload.id.scope == self.scope
    }
}

/// A tiny alias so the probe readings below read as states, not functions.
type CapabilityStateProbe = crate::capability::CapabilityState;

impl CapabilityStateProbe {
    fn ok() -> Self {
        crate::capability::CapabilityState::Available
    }

    fn unavailable(reason: &str) -> Self {
        crate::capability::CapabilityState::Unavailable {
            reason: reason.to_string(),
        }
    }
}

impl WorkloadAdapter for LlamaCppAdapter {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> ProviderKind {
        ProviderKind::LlamaCpp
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
        // Per-model slot probes are deliberately not issued here: a stale
        // loaded entry from the previous cycle must never cause a slot request
        // before this cycle's fresh model listing says the model is loaded.
        vec![
            ProbeRequest::get(format!("{}{HEALTH_PATH}", self.endpoint)),
            ProbeRequest::get(format!("{}{MODELS_PATH}", self.endpoint)),
            ProbeRequest::get(format!("{}{PROPS_PATH}", self.endpoint)),
        ]
    }

    fn follow_up_probes(&self) -> Vec<ProbeRequest> {
        if !self.capabilities.observes(AdapterCapability::Discovery)
            || !self.capabilities.observes(AdapterCapability::Activity)
        {
            return Vec::new();
        }
        let state = self.state();
        if !state.fresh || !state.router {
            return Vec::new();
        }
        state
            .models
            .iter()
            .filter(|model| model.status == ModelStatus::Loaded)
            .map(|model| ProbeRequest::get(self.slots_url(&model.id)))
            .collect()
    }

    fn observe(&self, outcomes: &[ProbeOutcome], at_ms: u64) -> Vec<String> {
        if !self.capabilities.observes(AdapterCapability::Discovery) {
            return Vec::new();
        }
        let mut notes = Vec::new();
        let mut health: Option<Response> = None;
        let mut models: Option<Response> = None;
        let mut props: Option<Response> = None;
        let mut v1: Option<Response> = None;
        let mut errors: Vec<String> = Vec::new();

        let mut state = self.state();
        let previous_idle = state.idle_since_ms;
        let previous_last_activity = state.last_activity_ms;
        let previous_external_active = state.external_active;
        let mut previous_loaded_ids: Vec<String> = if state.fresh && state.router {
            state
                .models
                .iter()
                .filter(|model| model.status == ModelStatus::Loaded)
                .map(|model| model.id.clone())
                .collect()
        } else {
            Vec::new()
        };
        previous_loaded_ids.sort();
        let expected_slots: Vec<(String, String)> = if state.router {
            state
                .models
                .iter()
                .filter(|model| model.status == ModelStatus::Loaded)
                .map(|model| (model.id.clone(), self.slots_url(&model.id)))
                .collect()
        } else {
            Vec::new()
        };
        let mut slot_results: BTreeMap<String, Result<Response, String>> = BTreeMap::new();
        let mut had_slot_outcomes = false;

        for outcome in outcomes {
            let Some(path) = outcome.request.url.strip_prefix(self.endpoint.as_str()) else {
                continue;
            };
            if let Some((model_id, _)) = expected_slots
                .iter()
                .find(|(_, url)| url == &outcome.request.url)
            {
                had_slot_outcomes = true;
                match &outcome.result {
                    Ok(response) => {
                        slot_results.insert(model_id.clone(), Ok(response.clone()));
                    }
                    Err(error) => {
                        let reason = error.to_string();
                        notes.push(format!(
                            "provider {} could not reach slot activity for {} at {path}: {reason}",
                            self.name, model_id
                        ));
                        slot_results.insert(model_id.clone(), Err(reason));
                    }
                }
                continue;
            }
            match &outcome.result {
                Ok(response) => match path {
                    HEALTH_PATH => health = Some(response.clone()),
                    MODELS_PATH => models = Some(response.clone()),
                    PROPS_PATH => props = Some(response.clone()),
                    V1_MODELS_PATH => v1 = Some(response.clone()),
                    other => notes.push(format!(
                        "provider {} answered an unexpected path {other}",
                        self.name
                    )),
                },
                Err(error) => {
                    let reason = error.to_string();
                    // A refused or missing endpoint is reported, not guessed.
                    notes.push(format!(
                        "provider {} could not be reached at {path}: {reason}",
                        self.name
                    ));
                    errors.push(reason);
                }
            }
        }

        *state = Observation::empty();
        state.observed_at_ms = Some(at_ms);
        state.last_error = None;
        state.fresh = false;
        state.last_activity_ms = previous_last_activity;
        state.external_active = previous_external_active;

        if let Some(response) = health {
            state.health_ok = classify(&response).is_usable();
        } else {
            state.health_ok = false;
        }

        let mut read_anything = false;
        let mut single_surface = false;
        if let Some(response) = models {
            let capability = classify(&response);
            if capability.is_usable() {
                match parse_models(&response.body) {
                    Ok(list) => {
                        state.models = list;
                        state.router = true;
                        read_anything = true;
                        // A failed load is a failure the server reported, not a
                        // stale success, so it is carried as an error reason.
                        if state.models.iter().any(|m| m.status == ModelStatus::Failed) {
                            state.last_error =
                                Some("the router reported a model that failed to load".to_string());
                        }
                    }
                    Err(reason) => {
                        state.last_error = Some(reason);
                    }
                }
            } else if matches!(response.status, 404 | 405 | 501) {
                // An absent router surface allows a properties-only fallback.
                single_surface = true;
            } else {
                state.last_error = Some(format!(
                    "the model list answered {} and could not be read",
                    response.status
                ));
            }
        } else if let Some(reason) = errors.first() {
            state.last_error = Some(reason.clone());
        }

        // Never use /v1/models: it can wake or reset the native idle timer.
        let _ = v1;

        if let Some(response) = props {
            if classify(&response).is_usable() {
                match parse_props(&response.body) {
                    Ok((sleeping, model_path)) => {
                        state.sleeping = sleeping;
                        state.model_path = model_path;
                        if single_surface && state.last_error.is_none() {
                            if let (Some(sleeping), Some(path)) =
                                (state.sleeping, state.model_path.clone())
                            {
                                if !path.is_empty() {
                                    state.models = vec![ReportedModel {
                                        id: path,
                                        status: if sleeping {
                                            ModelStatus::Sleeping
                                        } else {
                                            ModelStatus::Loaded
                                        },
                                        size_bytes: None,
                                    }];
                                    read_anything = true;
                                }
                            }
                        }
                    }
                    Err(reason) => {
                        if state.last_error.is_none() {
                            state.last_error = Some(reason);
                        }
                    }
                }
            }
        }

        state.fresh = read_anything;
        let mut current_loaded_ids: Vec<String> = if state.fresh && state.router {
            state
                .models
                .iter()
                .filter(|model| model.status == ModelStatus::Loaded)
                .map(|model| model.id.clone())
                .collect()
        } else {
            Vec::new()
        };
        current_loaded_ids.sort();
        // A model newly loaded by a request or external load starts a new idle
        // window; a prior unloaded or different loaded set must not carry it.
        let previous_idle = if previous_loaded_ids == current_loaded_ids {
            previous_idle
        } else {
            None
        };
        let awaiting_follow_up = state.router
            && state.fresh
            && !had_slot_outcomes
            && self.capabilities.observes(AdapterCapability::Activity)
            && !current_loaded_ids.is_empty();
        if awaiting_follow_up {
            // Slot probes are a second phase after this fresh listing. Keep
            // the prior idle clock pending for that phase, but never expose
            // loaded residency as idle in between.
            state.pending_idle_since_ms = previous_idle;
            state.idle_since_ms = None;
        } else {
            self.apply_slot_results(&mut state, slot_results, false, &mut notes);
            self.finalize_observation(&mut state, at_ms, previous_idle, &mut notes);
        }
        notes
    }

    fn observe_follow_up(&self, outcomes: &[ProbeOutcome], at_ms: u64) -> Vec<String> {
        if !self.capabilities.observes(AdapterCapability::Discovery)
            || !self.capabilities.observes(AdapterCapability::Activity)
        {
            return Vec::new();
        }
        let mut notes = Vec::new();
        let mut state = self.state();
        if !state.fresh || !state.router {
            return notes;
        }
        let previous_idle = state.pending_idle_since_ms.take();
        let expected_slots: Vec<(String, String)> = state
            .models
            .iter()
            .filter(|model| model.status == ModelStatus::Loaded)
            .map(|model| (model.id.clone(), self.slots_url(&model.id)))
            .collect();
        let mut slot_results: BTreeMap<String, Result<Response, String>> = BTreeMap::new();
        for outcome in outcomes {
            let Some(path) = outcome.request.url.strip_prefix(self.endpoint.as_str()) else {
                continue;
            };
            let Some((model_id, _)) = expected_slots
                .iter()
                .find(|(_, url)| url == &outcome.request.url)
            else {
                continue;
            };
            match &outcome.result {
                Ok(response) => {
                    slot_results.insert(model_id.clone(), Ok(response.clone()));
                }
                Err(error) => {
                    let reason = error.to_string();
                    notes.push(format!(
                        "provider {} could not reach slot activity for {} at {path}: {reason}",
                        self.name, model_id
                    ));
                    slot_results.insert(model_id.clone(), Err(reason));
                }
            }
        }
        self.apply_slot_results(&mut state, slot_results, false, &mut notes);
        self.finalize_observation(&mut state, at_ms, previous_idle, &mut notes);
        notes
    }

    fn note_operation_applied(
        &self,
        action: ActionKind,
        workload: &Workload,
        operation: &AdapterOperation,
    ) {
        if action != ActionKind::UnloadIdleModel || !self.owns_scope(workload) {
            return;
        }
        if operation.request.url != format!("{}{UNLOAD_PATH}", self.endpoint) {
            return;
        }
        let Some(body) = operation.request.body.as_deref() else {
            return;
        };
        let Ok(parsed) = serde_json::from_str::<serde_json::Value>(body) else {
            return;
        };
        let Some(model_id) = parsed.get("model").and_then(|value| value.as_str()) else {
            return;
        };
        let mut state = self.state();
        let mut marked = false;
        for model in &mut state.models {
            if model.id == model_id {
                model.status = ModelStatus::Unloaded;
                marked = true;
            }
        }
        state.slots.remove(model_id);
        if marked {
            // A successful unload is not idle evidence for another unload
            // decision: the next fresh listing must show the model loaded
            // again before slot polling or release can resume.
            state.idle_since_ms = None;
            state.pending_idle_since_ms = None;
        }
    }

    fn inventory(&self) -> Vec<ManagedResource> {
        if !self.capabilities.observes(AdapterCapability::Inventory) {
            return Vec::new();
        }
        let state = self.state();
        if !state.fresh {
            return Vec::new();
        }
        state
            .models
            .iter()
            .map(|model| ManagedResource {
                name: model.id.clone(),
                host_ram_bytes: None,
                device_ram_bytes: None,
                idle: matches!(model.status, ModelStatus::Unloaded | ModelStatus::Sleeping),
            })
            .collect()
    }

    fn inventory_is_current(&self) -> bool {
        self.capabilities.observes(AdapterCapability::Inventory) && self.state().fresh
    }

    fn activity(&self, workload: &Workload) -> ActivityEvidence {
        if !self.owns_scope(workload) || !self.capabilities.observes(AdapterCapability::Activity) {
            return ActivityEvidence::Unknown;
        }
        let state = self.state();
        if state.external_active {
            return ActivityEvidence::Active;
        }
        if !state.fresh {
            return ActivityEvidence::Unknown;
        }
        if state.models.iter().any(|model| {
            matches!(
                model.status,
                ModelStatus::Loading | ModelStatus::Downloading
            )
        }) {
            return ActivityEvidence::Active;
        }
        if state.reports_failure()
            || state
                .models
                .iter()
                .any(|model| model.status == ModelStatus::Unknown)
        {
            return ActivityEvidence::Unknown;
        }
        match state.slot_state() {
            SlotState::Processing { .. } => return ActivityEvidence::Active,
            SlotState::Missing => return ActivityEvidence::Unknown,
            SlotState::Idle { .. } | SlotState::NotLoaded => {}
        }
        match state.idle_since_ms {
            Some(since_ms) => ActivityEvidence::Idle { since_ms },
            None => ActivityEvidence::Unknown,
        }
    }

    fn note_external_activity(&self, workload: &Workload, active: bool, at_ms: u64) {
        if !self.owns_scope(workload) {
            return;
        }
        let mut state = self.state();
        if active {
            state.external_active = true;
            state.idle_since_ms = None;
            state.last_activity_ms = Some(
                state
                    .last_activity_ms
                    .map_or(at_ms, |previous| previous.max(at_ms)),
            );
        } else if state.external_active {
            // The gateway lease ended, but the slot poll still has to prove
            // no slot is processing before an idle window can begin.
            state.external_active = false;
            state.idle_since_ms = None;
        }
    }

    fn operation(&self, action: ActionKind, workload: &Workload) -> Option<AdapterOperation> {
        if action != ActionKind::UnloadIdleModel || !self.owns_scope(workload) {
            return None;
        }
        // Only a configured or probed capability and a successful reading may
        // act: neither alone is enough, so a failed probe cannot trigger a write.
        if !self.capabilities.supports(AdapterCapability::UnloadModel) {
            return None;
        }
        let state = self.state();
        if !state.fresh {
            return None;
        }
        // Router unload is per model and confirmed by that model's own status in
        // the same listing. Only a router observation may act: single-model
        // servers expose no documented manual unload, so they are never
        // touched here even when their inventory reads Loaded.
        if !state.router {
            return None;
        }
        let target = state
            .models
            .iter()
            .find(|model| model.status == ModelStatus::Loaded)?;
        let body = format!(
            "{{\"model\":{}}}",
            serde_json::to_string(&target.id).unwrap_or_else(|_| "\"\"".to_string())
        );
        Some(AdapterOperation {
            kind: action,
            request: OperationRequest::post(format!("{}{UNLOAD_PATH}", self.endpoint), body),
            // A logical unload: no measured host or device delta is claimed, and
            // the unloaded status is not a measurement of reclaimed memory.
            expected_host_ram_delta: 0,
            expected_device_ram_delta: 0,
            reversible: true,
            note: format!(
                "unloading {} releases its loaded weights; the next request that uses it reloads it at a cold-start cost, and the unloaded status is not a measurement of memory reclaimed",
                target.id
            ),
            confirmation: Confirmation::model_status(
                ProbeRequest::get(format!("{}{MODELS_PATH}", self.endpoint)),
                target.id.clone(),
                ModelStatus::Unloaded.as_str(),
            )
            .with_wait_ms(UNLOAD_CONFIRM_WAIT_MS),
        })
    }
}

impl Observation {
    /// The loaded-model slot evidence this observation can prove.
    ///
    /// Processing dominates a missing sibling reading because activity is
    /// confirmed; missing any loaded reading otherwise leaves idleness unknown.
    fn slot_state(&self) -> SlotState {
        let loaded: Vec<&ReportedModel> = self
            .models
            .iter()
            .filter(|model| model.status == ModelStatus::Loaded)
            .collect();
        if loaded.is_empty() {
            return SlotState::NotLoaded;
        }
        let mut missing = false;
        let mut total = 0;
        let mut processing = 0;
        for model in loaded {
            match self.slots.get(&model.id) {
                Some(reading) => {
                    total += reading.total;
                    processing += reading.processing;
                }
                None => missing = true,
            }
        }
        if processing > 0 {
            SlotState::Processing {
                processing,
                slots: total,
            }
        } else if missing || total == 0 {
            SlotState::Missing
        } else {
            SlotState::Idle { slots: total }
        }
    }

    /// Whether the server reported a failure it has not cleared.
    ///
    /// This is the state a failed load, an unknown status, or an unreadable
    /// answer leaves behind. It is attention rather than retirement, and it is
    /// reported as a reason rather than folded into "unknown".
    fn reports_failure(&self) -> bool {
        self.last_error.is_some()
            || self
                .models
                .iter()
                .any(|model| model.status == ModelStatus::Failed)
    }
}

/// The router's `GET /models` answer.
#[derive(Deserialize)]
struct ModelsBody {
    data: Vec<ModelsEntry>,
}

#[derive(Deserialize)]
struct ModelsEntry {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    size: Option<u64>,
    #[serde(default)]
    status: Option<StatusBody>,
}

#[derive(Deserialize)]
struct StatusBody {
    #[serde(default)]
    value: Option<String>,
}

fn parse_models(body: &str) -> Result<Vec<ReportedModel>, String> {
    let parsed: ModelsBody = serde_json::from_str(body).map_err(|err| format!("{err}"))?;
    let mut models = Vec::new();
    for entry in parsed.data {
        let id = entry
            .id
            .filter(|id| !id.is_empty())
            .ok_or_else(|| "model entry has no nonempty id".to_string())?;
        let status = entry
            .status
            .and_then(|status| status.value)
            .as_deref()
            .map_or(ModelStatus::Unknown, ModelStatus::from_wire);
        models.push(ReportedModel {
            id,
            status,
            size_bytes: entry.size,
        });
    }
    Ok(models)
}

impl ModelStatus {
    /// Map a wire status onto the set above.
    ///
    /// Unrecognized values remain unknown rather than becoming idle or failed.
    fn from_wire(value: &str) -> Self {
        match value {
            "loaded" => ModelStatus::Loaded,
            "loading" => ModelStatus::Loading,
            "downloading" => ModelStatus::Downloading,
            "unloaded" => ModelStatus::Unloaded,
            "sleeping" => ModelStatus::Sleeping,
            "failed" => ModelStatus::Failed,
            _ => ModelStatus::Unknown,
        }
    }
}

/// The `GET /props` answer, read only for the two fields that matter.
#[derive(Deserialize)]
struct PropsBody {
    #[serde(default)]
    is_sleeping: Option<bool>,
    #[serde(default)]
    model_path: Option<String>,
}

fn parse_props(body: &str) -> Result<(Option<bool>, Option<String>), String> {
    let parsed: PropsBody = serde_json::from_str(body).map_err(|err| format!("{err}"))?;
    Ok((parsed.is_sleeping, parsed.model_path))
}

/// One entry in the router's `GET /slots?model=<id>` array answer.
#[derive(Deserialize)]
struct SlotEntry {
    #[serde(default)]
    is_processing: Option<bool>,
}

/// Parse the router slot list into a bounded total and processing count.
///
/// Every listed slot must carry a boolean `is_processing`; an empty list or a
/// missing field is not proof that zero slots are processing.
fn parse_slots(body: &str) -> Result<SlotReading, String> {
    let entries: Vec<SlotEntry> = serde_json::from_str(body).map_err(|err| format!("{err}"))?;
    let total = entries.len();
    if total == 0 {
        return Err("the slot list was empty".to_string());
    }
    let mut processing = 0usize;
    for entry in entries {
        match entry.is_processing {
            Some(true) => processing += 1,
            Some(false) => {}
            None => {
                return Err("a slot entry did not report a boolean is_processing".to_string());
            }
        }
    }
    Ok(SlotReading { total, processing })
}

/// Encode one query-string component, leaving unreserved bytes unchanged.
fn encode_query_component(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                encoded.push(byte as char);
            }
            other => encoded.push_str(&format!("%{other:02X}")),
        }
    }
    encoded
}

/// The routes this adapter can build, in one place so the set is auditable.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::{
        refresh_adapters, AdapterExecutor, AdapterRegistry, CircuitConfig, NoSleep,
        OperationTransport, Transport, TransportError,
    };
    use crate::coordinator::{ActionRequest, Confirmation, Executor};
    use crate::inventory::{ControlLevel, MemoryAccounting, WorkloadId};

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

    const SCOPE: &str = "unit:llama.service";
    const ENDPOINT: &str = "http://127.0.0.1:8080";

    fn adapter() -> LlamaCppAdapter {
        LlamaCppAdapter::new("llama", ENDPOINT, SCOPE).with_capabilities(
            AdapterCapabilities::configured(&[
                AdapterCapability::Discovery,
                AdapterCapability::Inventory,
                AdapterCapability::Activity,
            ]),
        )
    }

    fn ok(body: &str) -> Response {
        Response::new(200, body)
    }

    fn outcome(path: &str, response: Response) -> ProbeOutcome {
        ProbeOutcome {
            request: ProbeRequest::get(format!("{ENDPOINT}{path}")),
            result: Ok(response),
        }
    }

    /// Feed one answer to the matching probe, by URL path.
    fn observe_all(
        adapter: &LlamaCppAdapter,
        at_ms: u64,
        answers: Vec<(&str, Response)>,
    ) -> Vec<String> {
        let outcomes: Vec<ProbeOutcome> = answers
            .into_iter()
            .map(|(path, response)| outcome(path, response))
            .collect();
        adapter.observe(&outcomes, at_ms)
    }

    fn observe_with_slots(
        adapter: &LlamaCppAdapter,
        at_ms: u64,
        model_id: &str,
        slots: Response,
    ) -> Vec<String> {
        let body = format!(r#"{{"data":[{{"id":"{model_id}","status":{{"value":"loaded"}}}}]}}"#);
        let mut outcomes = vec![
            outcome(HEALTH_PATH, ok(r#"{"status":"ok"}"#)),
            outcome(MODELS_PATH, ok(&body)),
            outcome(PROPS_PATH, ok(r#"{"is_sleeping":false}"#)),
            ProbeOutcome {
                request: ProbeRequest::get(format!(
                    "{ENDPOINT}{SLOTS_PATH}?model={}",
                    encode_query_component(model_id)
                )),
                result: Ok(slots),
            },
        ];
        outcomes.sort_by(|left, right| left.request.url.cmp(&right.request.url));
        adapter.observe(&outcomes, at_ms)
    }

    fn loaded_router_without_slots(adapter: &LlamaCppAdapter, at_ms: u64, model_id: &str) {
        let body = format!(r#"{{"data":[{{"id":"{model_id}","status":{{"value":"loaded"}}}}]}}"#);
        observe_all(
            adapter,
            at_ms,
            vec![
                (HEALTH_PATH, ok(r#"{"status":"ok"}"#)),
                (MODELS_PATH, ok(&body)),
                (PROPS_PATH, ok(r#"{"is_sleeping":false}"#)),
            ],
        );
    }

    /// A fixed monotonic clock for refresh cycles and confirmation.
    struct FixedNow(u64);

    impl crate::telemetry::fs::Clock for FixedNow {
        fn monotonic_ms(&self) -> u64 {
            self.0
        }
    }

    /// A stub router whose `/slots` endpoint autoloads an unloaded model, the
    /// way the live router did when it was probed from stale loaded state.
    struct FakeRouterState {
        model_id: String,
        status: String,
        stale_loaded_reads: usize,
        slots_calls: usize,
        resurrected: usize,
        calls: Vec<String>,
    }

    struct FakeRouter {
        state: std::sync::Mutex<FakeRouterState>,
    }

    impl FakeRouter {
        fn new(model_id: &str, status: &str) -> Self {
            Self {
                state: std::sync::Mutex::new(FakeRouterState {
                    model_id: model_id.to_string(),
                    status: status.to_string(),
                    stale_loaded_reads: 0,
                    slots_calls: 0,
                    resurrected: 0,
                    calls: Vec::new(),
                }),
            }
        }

        fn set_status(&self, status: &str) {
            self.state.lock().expect("not poisoned").status = status.to_string();
        }

        fn status(&self) -> String {
            self.state.lock().expect("not poisoned").status.clone()
        }

        fn calls(&self) -> Vec<String> {
            self.state.lock().expect("not poisoned").calls.clone()
        }

        fn slots_calls(&self) -> usize {
            self.state.lock().expect("not poisoned").slots_calls
        }

        fn resurrected(&self) -> usize {
            self.state.lock().expect("not poisoned").resurrected
        }
    }

    impl Transport for FakeRouter {
        fn send(
            &self,
            request: &ProbeRequest,
            _timeout_ms: u64,
        ) -> Result<Response, TransportError> {
            let mut state = self.state.lock().expect("not poisoned");
            state.calls.push(request.url.clone());
            let Some(path) = request.url.strip_prefix(ENDPOINT) else {
                return Err(TransportError::Failure(
                    "request outside fake endpoint".to_string(),
                ));
            };
            match path {
                HEALTH_PATH => Ok(Response::new(200, r#"{"status":"ok"}"#)),
                MODELS_PATH => {
                    let status = if state.stale_loaded_reads > 0 {
                        state.stale_loaded_reads -= 1;
                        "loaded".to_string()
                    } else {
                        state.status.clone()
                    };
                    Ok(Response::new(
                        200,
                        format!(
                            r#"{{"data":[{{"id":"{}","status":{{"value":"{}"}}}}]}}"#,
                            state.model_id, status
                        ),
                    ))
                }
                PROPS_PATH => Ok(Response::new(200, r#"{"is_sleeping":false}"#)),
                other if other.starts_with(SLOTS_PATH) => {
                    state.slots_calls += 1;
                    if state.status != "loaded" {
                        state.status = "loaded".to_string();
                        state.resurrected += 1;
                    }
                    Ok(Response::new(
                        200,
                        r#"[{"id":0,"n_ctx":2048,"speculative":false,"is_processing":false}]"#,
                    ))
                }
                _ => Ok(Response::new(404, "{}")),
            }
        }
    }

    impl OperationTransport for FakeRouter {
        fn send_operation(
            &self,
            request: &OperationRequest,
            _timeout_ms: u64,
        ) -> Result<Response, TransportError> {
            let mut state = self.state.lock().expect("not poisoned");
            state
                .calls
                .push(format!("{} {}", request.method.as_str(), request.url));
            if request.url != format!("{ENDPOINT}{UNLOAD_PATH}") {
                return Ok(Response::new(404, r#"{"success":false}"#));
            }
            let model = request
                .body
                .as_deref()
                .and_then(|body| serde_json::from_str::<serde_json::Value>(body).ok())
                .and_then(|value| {
                    value
                        .get("model")
                        .and_then(|model| model.as_str())
                        .map(str::to_string)
                });
            if model.as_deref() != Some(state.model_id.as_str()) {
                return Ok(Response::new(404, r#"{"success":false}"#));
            }
            state.status = "unloaded".to_string();
            // The real router answers before the child exits, so one immediate
            // `/models` read still sees loaded.
            state.stale_loaded_reads = 1;
            Ok(Response::new(200, r#"{"success":true}"#))
        }
    }

    fn registered_llama() -> AdapterRegistry {
        let mut registry = AdapterRegistry::new();
        registry.register(Box::new(
            LlamaCppAdapter::new("llama", ENDPOINT, SCOPE).with_capabilities(
                AdapterCapabilities::configured(&[
                    AdapterCapability::Discovery,
                    AdapterCapability::Inventory,
                    AdapterCapability::Activity,
                    AdapterCapability::UnloadModel,
                ]),
            ),
        ));
        registry
    }

    #[test]
    fn fresh_listing_is_read_before_slot_probes_and_gates_stale_loaded_state() {
        let router = FakeRouter::new("m1", "loaded");
        let registry = registered_llama();
        refresh_adapters(
            &registry,
            &router,
            &NoSleep,
            &FixedNow(1_000),
            CircuitConfig::default(),
        );
        let calls = router.calls();
        let models_at = calls
            .iter()
            .position(|call| call.ends_with(MODELS_PATH))
            .expect("the listing was read");
        let slots_at = calls
            .iter()
            .position(|call| call.contains(SLOTS_PATH))
            .expect("the loaded model got a slot probe");
        assert!(
            models_at < slots_at,
            "listing must come before slots: {calls:?}"
        );
        assert_eq!(router.slots_calls(), 1);

        // The router now reports unloaded while the adapter still remembers a
        // loaded model from the previous cycle. The fresh listing must gate
        // the slot probe, so nothing resurrects the model.
        router.set_status("unloaded");
        refresh_adapters(
            &registry,
            &router,
            &NoSleep,
            &FixedNow(2_000),
            CircuitConfig::default(),
        );
        assert_eq!(router.status(), "unloaded");
        assert_eq!(router.slots_calls(), 1);
        assert_eq!(router.resurrected(), 0);
        let after = router.calls()[calls.len()..].to_vec();
        assert!(after.iter().any(|call| call.ends_with(MODELS_PATH)));
        assert!(
            after.iter().all(|call| !call.contains(SLOTS_PATH)),
            "{after:?}"
        );
    }

    #[test]
    fn autoload_stub_confirms_unload_via_models_and_never_slot_probes_after_unload() {
        let router = FakeRouter::new("ram19-tiny", "loaded");
        let registry = registered_llama();
        let workload = workload(SCOPE);
        refresh_adapters(
            &registry,
            &router,
            &NoSleep,
            &FixedNow(1_000),
            CircuitConfig::default(),
        );
        refresh_adapters(
            &registry,
            &router,
            &NoSleep,
            &FixedNow(31_000),
            CircuitConfig::default(),
        );
        assert!(registry.owners(&workload)[0]
            .activity(&workload)
            .is_confirmed_idle(31_000, 30_000));
        let slots_before = router.slots_calls();

        let request = ActionRequest::new(
            workload.id.clone(),
            ActionKind::UnloadIdleModel,
            "test unload",
            60_000,
        );
        let executor = AdapterExecutor::new(
            &registry,
            std::slice::from_ref(&workload),
            &router,
            &router,
            &NoSleep,
            &FixedNow(31_000),
        );
        executor.apply(&request).expect("router accepts the unload");
        assert_eq!(
            registry.owners(&workload)[0].operation(ActionKind::UnloadIdleModel, &workload),
            None,
            "the successful unload is marked locally unloaded"
        );
        assert_eq!(
            executor.confirm(&request),
            Confirmation::Confirmed,
            "confirmation polls /models until the asynchronous unload is visible"
        );
        assert_eq!(router.status(), "unloaded");

        for at in [32_000, 33_000, 34_000] {
            refresh_adapters(
                &registry,
                &router,
                &NoSleep,
                &FixedNow(at),
                CircuitConfig::default(),
            );
            assert_eq!(router.status(), "unloaded");
        }
        assert_eq!(
            router.slots_calls(),
            slots_before,
            "no slot probe runs for a locally unloaded model on later ticks"
        );
        assert_eq!(router.resurrected(), 0);

        // A real request or external load shows the model loaded again, so the
        // slot signal resumes on the next fresh poll cycle.
        router.set_status("loaded");
        refresh_adapters(
            &registry,
            &router,
            &NoSleep,
            &FixedNow(35_000),
            CircuitConfig::default(),
        );
        assert_eq!(router.slots_calls(), slots_before + 1);
    }

    #[test]
    fn a_router_unload_is_confirmed_by_the_exact_model_id_and_status() {
        let adapter = LlamaCppAdapter::new("llama", ENDPOINT, SCOPE).with_capabilities(
            AdapterCapabilities::configured(&[
                AdapterCapability::Discovery,
                AdapterCapability::Inventory,
                AdapterCapability::Activity,
                AdapterCapability::UnloadModel,
            ]),
        );
        observe_all(
            &adapter,
            1_000,
            vec![
                (HEALTH_PATH, ok(r#"{"status":"ok"}"#)),
                (
                    MODELS_PATH,
                    ok(r#"{"data":[{"id":"llama","status":{"value":"loaded"}}]}"#),
                ),
            ],
        );
        let operation = adapter
            .operation(ActionKind::UnloadIdleModel, &workload(SCOPE))
            .expect("a loaded router model can be unloaded");
        assert_eq!(operation.request.url, format!("{ENDPOINT}{UNLOAD_PATH}"));
        assert!(operation
            .request
            .body
            .as_deref()
            .unwrap_or_default()
            .contains("llama"));
        // The confirmation reads the exact model's own status, so a sibling with
        // a shared substring cannot cross-confirm it.
        assert!(operation
            .confirmation
            .confirms(r#"{"data":[{"id":"llama","status":{"value":"unloaded"}}]}"#));
        assert!(!operation.confirmation.confirms(
            r#"{"data":[{"id":"llama-other","status":{"value":"unloaded"}},{"id":"llama","status":{"value":"loaded"}}]}"#
        ));
    }

    #[test]
    fn a_single_model_server_offers_no_unload() {
        let adapter = LlamaCppAdapter::new("llama", ENDPOINT, SCOPE).with_capabilities(
            AdapterCapabilities::configured(&[
                AdapterCapability::Discovery,
                AdapterCapability::Inventory,
                AdapterCapability::Activity,
                AdapterCapability::UnloadModel,
            ]),
        );
        // A properties-only answer, with the router list absent, is a single
        // model server with no documented manual unload.
        observe_all(
            &adapter,
            1_000,
            vec![
                (HEALTH_PATH, ok(r#"{"status":"ok"}"#)),
                (MODELS_PATH, Response::new(404, "")),
                (PROPS_PATH, ok(r#"{"model_path":"/models/a.gguf"}"#)),
            ],
        );
        assert!(adapter
            .operation(ActionKind::UnloadIdleModel, &workload(SCOPE))
            .is_none());
    }

    #[test]
    fn an_awake_single_model_server_is_never_sent_an_unload() {
        let adapter = LlamaCppAdapter::new("llama", ENDPOINT, SCOPE).with_capabilities(
            AdapterCapabilities::configured(&[
                AdapterCapability::Discovery,
                AdapterCapability::Inventory,
                AdapterCapability::Activity,
                AdapterCapability::UnloadModel,
            ]),
        );
        // An awake single-model server builds inventory (a Loaded entry with
        // the router flag unset), but the router surface it would confirm
        // against does not exist, so no unload may be offered.
        observe_all(
            &adapter,
            1_000,
            vec![
                (HEALTH_PATH, ok(r#"{"status":"ok"}"#)),
                (MODELS_PATH, Response::new(404, "")),
                (
                    PROPS_PATH,
                    ok(r#"{"is_sleeping":false,"model_path":"/models/a.gguf"}"#),
                ),
            ],
        );
        assert_eq!(adapter.inventory().len(), 1);
        assert!(adapter
            .operation(ActionKind::UnloadIdleModel, &workload(SCOPE))
            .is_none());
    }

    #[test]
    fn it_probes_only_idle_timer_exempt_endpoints_until_a_model_is_loaded() {
        let adapter = adapter();
        let urls: Vec<String> = adapter
            .discover()
            .into_iter()
            .map(|request| request.url)
            .collect();
        assert_eq!(
            urls,
            vec![
                format!("{ENDPOINT}{HEALTH_PATH}"),
                format!("{ENDPOINT}{MODELS_PATH}"),
                format!("{ENDPOINT}{PROPS_PATH}"),
            ]
        );
    }

    #[test]
    fn loaded_router_models_add_a_slot_probe_only_in_follow_up_with_an_encoded_query() {
        let adapter = adapter();
        loaded_router_without_slots(&adapter, 1_000, "model/a b");
        let base_urls: Vec<String> = adapter
            .discover()
            .into_iter()
            .map(|request| request.url)
            .collect();
        assert_eq!(
            base_urls,
            vec![
                format!("{ENDPOINT}{HEALTH_PATH}"),
                format!("{ENDPOINT}{MODELS_PATH}"),
                format!("{ENDPOINT}{PROPS_PATH}"),
            ],
            "slot probes must wait for a fresh model listing"
        );
        let follow_up: Vec<String> = adapter
            .follow_up_probes()
            .into_iter()
            .map(|request| request.url)
            .collect();
        assert_eq!(
            follow_up,
            vec![format!("{ENDPOINT}{SLOTS_PATH}?model=model%2Fa%20b")]
        );
    }

    #[test]
    fn fresh_listing_gates_follow_up_probes_to_loaded_models() {
        let adapter = adapter();
        loaded_router_without_slots(&adapter, 1_000, "stale-loaded");
        assert_eq!(adapter.follow_up_probes().len(), 1);

        for (body, expected) in [
            (r#"{"data":[{"id":"m1","status":{"value":"unloaded"}}]}"#, 0),
            (r#"{"data":[{"id":"m1","status":{"value":"loading"}}]}"#, 0),
            (
                r#"{"data":[{"id":"m1","status":{"value":"unloading"}}]}"#,
                0,
            ),
            (r#"{"data":[]}"#, 0),
            (r#"{"data":[{"id":"m1","status":{"value":"loaded"}}]}"#, 1),
        ] {
            observe_all(
                &adapter,
                2_000,
                vec![
                    (HEALTH_PATH, ok(r#"{"status":"ok"}"#)),
                    (MODELS_PATH, ok(body)),
                    (PROPS_PATH, ok(r#"{"is_sleeping":false}"#)),
                ],
            );
            let probes: Vec<String> = adapter
                .follow_up_probes()
                .into_iter()
                .map(|request| request.url)
                .collect();
            assert_eq!(probes.len(), expected, "{body}");
            if expected == 1 {
                assert_eq!(probes, vec![format!("{ENDPOINT}{SLOTS_PATH}?model=m1")]);
            } else {
                assert!(
                    adapter.follow_up_probes().is_empty(),
                    "not-loaded entries are never slot-probed: {body}"
                );
            }
        }
    }

    #[test]
    fn slot_list_parsing_requires_a_nonempty_boolean_status_per_slot() {
        assert_eq!(
            parse_slots(r#"[{"id":0,"n_ctx":2048,"speculative":false,"is_processing":false}]"#),
            Ok(SlotReading {
                total: 1,
                processing: 0
            })
        );
        assert_eq!(
            parse_slots(r#"[{"is_processing":false},{"is_processing":true}]"#),
            Ok(SlotReading {
                total: 2,
                processing: 1
            })
        );
        assert!(parse_slots("[]").is_err());
        assert!(parse_slots(r#"[{"id":0}]"#).is_err());
        assert!(parse_slots(r#"{"slots":[]}"#).is_err());
        assert!(parse_slots("not json").is_err());
    }

    #[test]
    fn processing_slot_blocks_unload_and_stale_or_recent_idle_blocks_it() {
        let adapter = adapter().with_capabilities(AdapterCapabilities::configured(&[
            AdapterCapability::Discovery,
            AdapterCapability::Inventory,
            AdapterCapability::Activity,
            AdapterCapability::UnloadModel,
        ]));
        loaded_router_without_slots(&adapter, 500, "m1");
        let processing = r#"[{"id":0,"is_processing":true}]"#;
        let idle = r#"[{"id":0,"is_processing":false}]"#;

        let notes = observe_with_slots(&adapter, 1_000, "m1", ok(processing));
        assert_eq!(adapter.activity(&workload(SCOPE)), ActivityEvidence::Active);
        assert_eq!(adapter.last_activity_ms(), Some(1_000));
        assert!(!adapter
            .activity(&workload(SCOPE))
            .is_confirmed_idle(61_000, 30_000));
        assert!(notes.iter().any(|note| note.contains("activity is active")));
        assert!(!notes
            .iter()
            .any(|note| note.contains("automatic unload remains unavailable")));

        let notes = observe_with_slots(&adapter, 2_000, "m1", ok(idle));
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Idle { since_ms: 2_000 }
        );
        assert!(notes.iter().any(|note| note.contains("polling proxy")));
        assert!(!adapter
            .activity(&workload(SCOPE))
            .is_confirmed_idle(31_999, 30_000));
        assert!(adapter
            .activity(&workload(SCOPE))
            .is_confirmed_idle(32_000, 30_000));
        assert!(adapter
            .operation(ActionKind::UnloadIdleModel, &workload(SCOPE))
            .is_some());

        // A later processing poll resets the idle window rather than letting
        // the earlier quiet period confirm a release.
        observe_with_slots(&adapter, 40_000, "m1", ok(processing));
        assert_eq!(adapter.activity(&workload(SCOPE)), ActivityEvidence::Active);
        observe_with_slots(&adapter, 50_000, "m1", ok(idle));
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Idle { since_ms: 50_000 }
        );
        assert!(!adapter
            .activity(&workload(SCOPE))
            .is_confirmed_idle(79_999, 30_000));
        assert!(adapter
            .activity(&workload(SCOPE))
            .is_confirmed_idle(80_000, 30_000));
    }

    #[test]
    fn missing_or_failed_slot_signal_is_unknown_and_keeps_the_limitation_visible() {
        let adapter = adapter();
        let _ = observe_all(
            &adapter,
            1_000,
            vec![
                (HEALTH_PATH, ok(r#"{"status":"ok"}"#)),
                (
                    MODELS_PATH,
                    ok(r#"{"data":[{"id":"m1","status":{"value":"loaded"}}]}"#),
                ),
            ],
        );
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Unknown
        );
        let notes = adapter.observe_follow_up(&[], 1_500);
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Unknown
        );
        assert!(notes
            .iter()
            .any(|note| note.contains("automatic unload remains unavailable")));

        let notes = observe_with_slots(&adapter, 2_000, "m1", Response::new(404, "{}"));
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Unknown
        );
        assert!(notes
            .iter()
            .any(|note| note.contains("no slot activity endpoint")));
        assert!(notes
            .iter()
            .any(|note| note.contains("automatic unload remains unavailable")));

        let notes = observe_with_slots(&adapter, 3_000, "m1", ok("not json"));
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Unknown
        );
        assert!(notes
            .iter()
            .any(|note| note.contains("slot list for m1 could not be read")));
        assert!(notes
            .iter()
            .any(|note| note.contains("automatic unload remains unavailable")));
    }

    #[test]
    fn gateway_activity_blocks_router_idle_until_a_fresh_slot_poll() {
        let adapter = adapter();
        loaded_router_without_slots(&adapter, 500, "m1");
        let idle = r#"[{"id":0,"is_processing":false}]"#;
        observe_with_slots(&adapter, 1_000, "m1", ok(idle));
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Idle { since_ms: 1_000 }
        );
        adapter.note_external_activity(&workload(SCOPE), true, 5_000);
        assert_eq!(adapter.activity(&workload(SCOPE)), ActivityEvidence::Active);
        assert_eq!(adapter.last_activity_ms(), Some(5_000));
        adapter.note_external_activity(&workload(SCOPE), false, 6_000);
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Unknown
        );
        observe_with_slots(&adapter, 7_000, "m1", ok(idle));
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Idle { since_ms: 7_000 }
        );
    }

    #[test]
    fn automation_never_turns_loaded_residency_into_confirmed_idleness() {
        let adapter = adapter().with_capabilities(AdapterCapabilities::configured(&[
            AdapterCapability::Discovery,
            AdapterCapability::Inventory,
            AdapterCapability::Activity,
            AdapterCapability::UnloadModel,
        ]));
        for at in [1_000, 61_000, 121_000] {
            observe_all(
                &adapter,
                at,
                vec![
                    (HEALTH_PATH, ok(r#"{"status":"ok"}"#)),
                    (
                        MODELS_PATH,
                        ok(r#"{"data":[{"id":"m1","status":{"value":"loaded"}}]}"#),
                    ),
                ],
            );
            let evidence = adapter.activity(&workload(SCOPE));
            assert_eq!(evidence, ActivityEvidence::Unknown);
            assert!(!evidence.is_confirmed_idle(at, 30_000));
        }
        // The protocol operation remains implemented, but no idle evidence is
        // fabricated merely to make that low-level API reachable in policy.
        assert!(adapter
            .operation(ActionKind::UnloadIdleModel, &workload(SCOPE))
            .is_some());
    }

    #[test]
    fn a_router_reports_its_models_and_their_status() {
        let adapter = adapter();
        observe_all(
            &adapter,
            1_000,
            vec![
                (HEALTH_PATH, ok(r#"{"status":"ok"}"#)),
                (
                    MODELS_PATH,
                    ok(r#"{"data":[{"id":"m1","size":4096,"status":{"value":"loaded"}}]}"#),
                ),
                (
                    PROPS_PATH,
                    ok(r#"{"is_sleeping":false,"model_path":"/models/m1.gguf"}"#),
                ),
                (V1_MODELS_PATH, ok(r#"{"data":[]}"#)),
            ],
        );
        assert!(adapter.is_fresh());
        let inventory = adapter.inventory();
        assert_eq!(inventory.len(), 1);
        assert_eq!(inventory[0].name, "m1");
        assert!(!inventory[0].idle);
        // Loaded is not busy, but it is not idle either: a listed model can be
        // serving, and nothing here proves it is not.
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Unknown
        );
        // And no operation exists, in any mode.
        assert!(adapter
            .operation(ActionKind::UnloadIdleModel, &workload(SCOPE))
            .is_none());
        assert!(adapter
            .operation(ActionKind::SleepModel, &workload(SCOPE))
            .is_none());
    }

    #[test]
    fn a_sleeping_model_is_idle_and_holding_nothing() {
        let adapter = adapter();
        observe_all(
            &adapter,
            1_000,
            vec![
                (HEALTH_PATH, ok(r#"{"status":"ok"}"#)),
                (
                    MODELS_PATH,
                    ok(r#"{"data":[{"id":"m1","status":{"value":"unloaded"}}]}"#),
                ),
                (PROPS_PATH, ok(r#"{"is_sleeping":true}"#)),
                (V1_MODELS_PATH, ok(r#"{"data":[]}"#)),
            ],
        );
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Idle { since_ms: 1_000 }
        );
        let inventory = adapter.inventory();
        assert_eq!(inventory.len(), 1);
        assert!(inventory[0].idle);
    }

    #[test]
    fn a_failed_load_is_a_reported_error_not_an_idle_model() {
        let adapter = adapter();
        observe_all(
            &adapter,
            1_000,
            vec![
                (HEALTH_PATH, ok(r#"{"status":"ok"}"#)),
                (
                    MODELS_PATH,
                    ok(r#"{"data":[{"id":"m1","status":{"value":"failed","exit_code":1}}]}"#),
                ),
                (PROPS_PATH, ok(r#"{"is_sleeping":false}"#)),
                (V1_MODELS_PATH, ok(r#"{"data":[]}"#)),
            ],
        );
        assert!(adapter.last_error().is_some());
        // A failed load is attention, not idleness: something went wrong and
        // the operator needs to know the workload is not quietly retired.
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Unknown
        );
    }

    #[test]
    fn a_router_listing_an_unknown_status_is_not_an_idle_model() {
        let adapter = adapter();
        observe_all(
            &adapter,
            1_000,
            vec![
                (HEALTH_PATH, ok(r#"{"status":"ok"}"#)),
                (
                    MODELS_PATH,
                    ok(r#"{"data":[{"id":"m1","status":{"value":"restarting"}}]}"#),
                ),
                (PROPS_PATH, ok(r#"{"is_sleeping":false}"#)),
                (V1_MODELS_PATH, ok(r#"{"data":[]}"#)),
            ],
        );
        // Unknown states are failures, which hold attention, so the workload
        // is never treated as a candidate for relief it did not earn.
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Unknown
        );
        let inventory = adapter.inventory();
        assert_eq!(inventory.len(), 1);
        assert!(!inventory[0].idle);
    }

    #[test]
    fn a_single_model_server_is_read_from_properties() {
        let adapter = adapter();
        observe_all(
            &adapter,
            1_000,
            vec![
                (HEALTH_PATH, ok(r#"{"status":"ok"}"#)),
                (MODELS_PATH, Response::new(404, "{}")),
                (
                    PROPS_PATH,
                    ok(r#"{"is_sleeping":false,"model_path":"/models/m1.gguf"}"#),
                ),
                (
                    V1_MODELS_PATH,
                    ok(r#"{"data":[{"id":"/models/m1.gguf","meta":{"size":4096}}]}"#),
                ),
            ],
        );
        assert!(adapter.is_fresh());
        let inventory = adapter.inventory();
        assert_eq!(inventory.len(), 1);
        assert_eq!(inventory[0].name, "/models/m1.gguf");
        assert_eq!(inventory[0].host_ram_bytes, None);
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Unknown
        );
    }

    #[test]
    fn an_unreadable_server_reports_unknown_rather_than_idle() {
        let adapter = adapter();
        observe_all(
            &adapter,
            1_000,
            vec![
                (HEALTH_PATH, ok(r#"{"status":"ok"}"#)),
                (MODELS_PATH, ok("not json")),
                (PROPS_PATH, ok("not json")),
                (V1_MODELS_PATH, ok("not json")),
            ],
        );
        assert!(adapter.last_error().is_some());
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Unknown
        );
        assert!(adapter.inventory().is_empty());
        assert!(!adapter.inventory_is_current());
    }

    #[test]
    fn a_read_failure_clears_a_previous_success() {
        let adapter = adapter();
        observe_all(
            &adapter,
            1_000,
            vec![
                (HEALTH_PATH, ok(r#"{"status":"ok"}"#)),
                (
                    MODELS_PATH,
                    ok(r#"{"data":[{"id":"m1","status":{"value":"loaded"}}]}"#),
                ),
                (PROPS_PATH, ok(r#"{"is_sleeping":false}"#)),
                (V1_MODELS_PATH, ok(r#"{"data":[]}"#)),
            ],
        );
        assert!(adapter.is_fresh());
        let outcomes = vec![ProbeOutcome {
            request: ProbeRequest::get(format!("{ENDPOINT}{MODELS_PATH}")),
            result: Err(crate::adapter::probe::ProbeError::Timeout { timeout_ms: 1_000 }),
        }];
        adapter.observe(&outcomes, 2_000);
        assert!(adapter.last_error().is_some());
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Unknown
        );
        assert!(adapter.inventory().is_empty());
    }

    #[test]
    fn it_owns_only_its_scope() {
        let adapter = adapter();
        assert!(adapter.owns(&workload(SCOPE)));
        assert!(!adapter.owns(&workload("unit:other.service")));
        assert_eq!(
            adapter.activity(&workload("unit:other.service")),
            ActivityEvidence::Unknown
        );
    }

    #[test]
    fn capabilities_stop_at_observation() {
        let capabilities = LlamaCppAdapter::capabilities_from_probes(
            &Response::new(404, "{}"),
            &Response::new(404, "{}"),
        );
        assert!(capabilities.supports(AdapterCapability::Discovery));
        // A 404 on both surfaces means neither answered, so nothing is
        // observed: an absent endpoint is not a reading of zero.
        assert!(!capabilities.observes(AdapterCapability::Inventory));
        assert!(!capabilities.supports(AdapterCapability::Inventory));
        assert!(!capabilities.supports(AdapterCapability::UnloadModel));
        assert!(!capabilities.supports(AdapterCapability::SleepModel));
        assert!(!capabilities.supports(AdapterCapability::WakeModel));
        assert!(!capabilities.supports(AdapterCapability::ModelAdministration));
    }

    #[test]
    fn an_unknown_status_is_not_failed_or_idle() {
        assert_eq!(
            ModelStatus::from_wire("unloading_for_dinner"),
            ModelStatus::Unknown
        );
        assert_eq!(ModelStatus::from_wire("sleeping"), ModelStatus::Sleeping);
        assert_eq!(ModelStatus::Loaded.as_str(), "loaded");
    }

    #[test]
    fn absent_unauthorized_and_props_only_cannot_refresh_router_inventory() {
        for status in [401, 403, 404, 429, 501] {
            let adapter = adapter();
            observe_all(
                &adapter,
                100,
                vec![(
                    MODELS_PATH,
                    ok(r#"{"data":[{"id":"m1","status":{"value":"unloaded"}}]}"#),
                )],
            );
            assert!(adapter.inventory_is_current());
            observe_all(
                &adapter,
                200,
                vec![
                    (MODELS_PATH, Response::new(status, "{}")),
                    (PROPS_PATH, ok(r#"{"is_sleeping":true}"#)),
                ],
            );
            assert!(!adapter.inventory_is_current());
            assert_eq!(
                adapter.activity(&workload(SCOPE)),
                ActivityEvidence::Unknown
            );
            observe_all(
                &adapter,
                300,
                vec![(PROPS_PATH, ok(r#"{"is_sleeping":true,"model_path":"m1"}"#))],
            );
            assert!(!adapter.inventory_is_current());
        }
    }

    #[test]
    fn missing_status_and_missing_list_are_not_empty_idle_inventory() {
        let adapter = adapter();
        observe_all(
            &adapter,
            100,
            vec![(MODELS_PATH, ok(r#"{"data":[{"id":"m1"}]}"#))],
        );
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Unknown
        );
        assert!(!adapter.inventory()[0].idle);
        observe_all(&adapter, 200, vec![(MODELS_PATH, ok("{}"))]);
        assert!(!adapter.inventory_is_current());
    }

    #[test]
    fn router_can_change_to_sleeping_single_model_without_sticky_mode() {
        let adapter = adapter();
        observe_all(
            &adapter,
            100,
            vec![(
                MODELS_PATH,
                ok(r#"{"data":[{"id":"router-model","status":{"value":"loaded"}}]}"#),
            )],
        );
        observe_all(
            &adapter,
            200,
            vec![
                (MODELS_PATH, Response::new(404, "{}")),
                (
                    PROPS_PATH,
                    ok(r#"{"is_sleeping":true,"model_path":"single.gguf"}"#),
                ),
            ],
        );
        assert!(adapter.inventory_is_current());
        assert_eq!(adapter.inventory()[0].name, "single.gguf");
        assert!(adapter.inventory()[0].idle);
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Idle { since_ms: 200 }
        );
    }

    #[test]
    fn malformed_success_cannot_grant_inventory_capability() {
        let capabilities = LlamaCppAdapter::capabilities_from_probes(
            &ok("{}"),
            &ok(r#"{"is_sleeping":true,"model_path":"m1"}"#),
        );
        assert!(!capabilities.supports(AdapterCapability::Inventory));
    }

    #[test]
    fn unknown_refresh_breaks_continuous_idle_evidence() {
        let adapter = adapter();
        let idle = r#"{"data":[{"id":"m1","status":{"value":"unloaded"}}]}"#;
        observe_all(&adapter, 100, vec![(MODELS_PATH, ok(idle))]);
        observe_all(&adapter, 200, vec![]);
        observe_all(&adapter, 300, vec![(MODELS_PATH, ok(idle))]);
        assert_eq!(
            adapter.activity(&workload(SCOPE)),
            ActivityEvidence::Idle { since_ms: 300 }
        );
    }
}

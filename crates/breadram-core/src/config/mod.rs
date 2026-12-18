//! Validated configuration.
//!
//! Configuration is a versioned TOML document. It is parsed, migrated, and
//! validated before it is ever applied, so an invalid file is rejected as a
//! whole rather than half applied. [`ConfigStore::reload`] keeps the previous
//! valid configuration when the new text is bad, and exposes the error.

pub mod credentials;
pub mod profile;
pub mod rule;

pub use credentials::{check_credential_permissions, Credentials, CREDENTIAL_FILE_MODE, REDACTED};
pub use profile::Profile;
pub use rule::{
    priority_with_source, resolve_priority, select_rule, HintDebouncer, HintState, Priority, Rule,
    RuleMatch,
};

use serde::{Deserialize, Serialize};

use crate::ManagementMode;

/// The configuration schema version this build writes and understands.
pub const CURRENT_CONFIG_VERSION: u32 = 1;

/// The smallest budget that is not obviously impossible (1 MiB).
pub const MIN_BUDGET_BYTES: u64 = 1024 * 1024;
/// Upper bound on retained history records.
pub const MAX_HISTORY_RECORDS: u32 = 1_000_000;
/// Upper bound on retained history age.
pub const MAX_HISTORY_DAYS: u32 = 365;
/// Upper bound on retained history size (1 GiB).
pub const MAX_HISTORY_BYTES: u64 = 1024 * 1024 * 1024;
/// Upper bound on queued jobs.
pub const MAX_QUEUED_JOBS: u32 = 10_000;

/// The interface settings for one provider.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderKind {
    /// A local Ollama service.
    Ollama,
    /// A llama.cpp server.
    LlamaCpp,
    /// A vLLM server.
    Vllm,
    /// The breadsearch model lifecycle.
    Breadsearch,
    /// A generic local hook adapter.
    Hook,
}

/// An action the daemon may take automatically.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionKind {
    /// A bounded cgroup soft limit.
    CgroupSoftLimit,
    /// Bounded reclaim protection.
    ReclaimProtection,
    /// Unload an idle model through a provider adapter.
    UnloadIdleModel,
    /// Sleep a vLLM backend.
    SleepModel,
    /// Reduce a cooperative job's concurrency.
    ReduceJobConcurrency,
    /// Delay a background job until resources permit.
    QueueBackgroundJob,
}

/// Pressure thresholds that move the policy between states.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PressureThresholds {
    /// `some avg10` at or above which the host is pressured.
    pub pressured_some_avg10: f64,
    /// `some avg10` at or above which the host is critical.
    pub critical_some_avg10: f64,
    /// Available memory fraction at or below which the host is critical.
    pub critical_available_fraction: f64,
}

impl Default for PressureThresholds {
    fn default() -> Self {
        Self {
            pressured_some_avg10: 5.0,
            critical_some_avg10: 25.0,
            critical_available_fraction: 0.05,
        }
    }
}

/// Dwell and cooldown timings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Timing {
    /// How long a pressure reading must hold before the state changes.
    pub settle_ms: u64,
    /// How long to wait before acting on the same target again.
    pub cooldown_ms: u64,
    /// Minimum time in a state before it may change again.
    pub min_dwell_ms: u64,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            settle_ms: 3_000,
            cooldown_ms: 30_000,
            min_dwell_ms: 10_000,
        }
    }
}

/// Workloads that must not be touched automatically.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Protection {
    /// Workload scope keys that are protected.
    pub protected: Vec<String>,
}

/// A bounded memory budget for one workload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Budget {
    /// The workload scope key.
    pub scope: String,
    /// The budget in bytes.
    pub max_bytes: u64,
}

/// The smallest hook timeout that is not obviously a typo (100 ms).
pub const MIN_HOOK_TIMEOUT_MS: u64 = 100;
/// The largest hook timeout before a stuck hook holds a monitor pass open
/// for too long (30 s).
pub const MAX_HOOK_TIMEOUT_MS: u64 = 30_000;
/// The default hook timeout (5 s, matching provider operations).
pub const DEFAULT_HOOK_TIMEOUT_MS: u64 = 5_000;
/// The smallest hook output cap that can hold a status document (4 KiB).
pub const MIN_HOOK_OUTPUT_BYTES: usize = 4 * 1024;
/// The largest hook output cap (1 MiB, matching the probe client).
pub const MAX_HOOK_OUTPUT_BYTES: usize = 1024 * 1024;
/// The default hook output cap (64 KiB).
pub const DEFAULT_HOOK_OUTPUT_BYTES: usize = 64 * 1024;
/// The most arguments a hook command may carry (program plus 15).
pub const MAX_HOOK_ARGS: usize = 16;
/// The longest a single hook argument may be (4 KiB).
pub const MAX_HOOK_ARG_LEN: usize = 4 * 1024;

/// How a cooperative hook is invoked.
///
/// A hook is an explicitly configured program plus its arguments, run with no
/// shell, a cleared environment, a deadline, and a cap on how much output is
/// read. The program reports a workload's busy state and carries out release
/// and wake operations on request. Hook output is parsed as data and never
/// executed: nothing a hook prints can change the command that runs it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookSpec {
    /// The program and its arguments. The first entry is an absolute path to
    /// the executable; the remaining entries are passed verbatim.
    pub command: Vec<String>,
    /// How long one hook invocation may run, in milliseconds.
    pub timeout_ms: u64,
    /// How many output bytes are read before the invocation is refused.
    pub max_output_bytes: usize,
}

impl HookSpec {
    /// A spec with the default bounds around an explicit command.
    pub fn with_command(command: Vec<String>) -> Self {
        Self {
            command,
            timeout_ms: DEFAULT_HOOK_TIMEOUT_MS,
            max_output_bytes: DEFAULT_HOOK_OUTPUT_BYTES,
        }
    }
}

/// A configured provider endpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderEndpoint {
    /// A unique name.
    pub name: String,
    /// Which provider this is.
    pub kind: ProviderKind,
    /// The endpoint URL.
    pub url: String,
    /// The workload scope key this endpoint owns, for example
    /// `unit:ollama.service`.
    ///
    /// An endpoint that names no scope is not attached to a workload, so it can
    /// contribute nothing: activity evidence has to belong to a workload the
    /// inventory also sees, or policy would be reasoning about two different
    /// things. Stated rather than guessed, because a URL does not imply which
    /// unit or container serves it.
    #[serde(default)]
    pub scope: Option<String>,
    /// The name of a credential in the separate credential file.
    #[serde(default)]
    pub credential_ref: Option<String>,
    /// Whether automatic actions may target this endpoint.
    ///
    /// Off by default. Observation of the endpoint, and the activity evidence it
    /// provides, do not depend on this; only a write does.
    #[serde(default)]
    pub allow_automation: bool,
    /// Whether this endpoint runs on an integrated GPU.
    ///
    /// On an iGPU the "device" memory a model reports is a carve-out of host
    /// RAM, so it is attributed to host memory rather than to dedicated device
    /// memory. Off by default, which treats the endpoint as a discrete GPU or
    /// CPU: the two figures stay separate.
    #[serde(default)]
    pub igpu: bool,
    /// The hook program and its arguments, for `hook` providers only.
    ///
    /// This is the only thing breadram ever executes for a hook: the command
    /// comes from this file, never from an inference endpoint or from
    /// discovered process metadata. Any other provider kind with a command
    /// configured is rejected.
    #[serde(default)]
    pub command: Vec<String>,
    /// How long one hook invocation may run, in milliseconds.
    ///
    /// Defaults to 5 s when unset. Only read for `hook` providers.
    #[serde(default)]
    pub hook_timeout_ms: Option<u64>,
    /// How many hook output bytes are read before the invocation is refused.
    ///
    /// Defaults to 64 KiB when unset. Only read for `hook` providers.
    #[serde(default)]
    pub hook_max_output_bytes: Option<usize>,
}

/// Which actions automation may take.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Automation {
    /// The allowed actions. Empty means automation does nothing.
    pub allowed_actions: Vec<ActionKind>,
}

/// Background job admission settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct JobPolicy {
    /// Whether job admission is enabled.
    pub enabled: bool,
    /// The maximum number of queued jobs.
    pub max_queued: u32,
    /// The default per job memory estimate in bytes.
    pub default_estimate_bytes: u64,
    /// The conservative total admission budget in bytes. The queue admits
    /// against this configured total, not MemAvailable, so admitted
    /// allocations are not subtracted twice from free memory.
    pub total_budget_bytes: u64,
    /// Whether the monitor loop launches the queue head by itself in automatic
    /// mode. Off by default: launching stays explicit unless an operator opts
    /// in. Inert without `enabled`.
    pub auto_launch: bool,
}

impl Default for JobPolicy {
    fn default() -> Self {
        Self {
            enabled: false,
            max_queued: 32,
            default_estimate_bytes: 2 * 1024 * 1024 * 1024,
            total_budget_bytes: 8 * 1024 * 1024 * 1024,
            auto_launch: false,
        }
    }
}

/// How completely a gateway backend's requests are tracked, in configuration.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GatewayTracking {
    /// Every request reaches the backend through the gateway.
    #[default]
    Complete,
    /// Clients can bypass the gateway and the provider cannot prove idleness.
    Bypassable,
    /// Nothing proves idleness; automatic unload must not be attempted.
    Unknown,
}

/// Which wake sequence a gateway route drives when `wake_model` opts it in.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GatewayWakeProtocol {
    /// Router-shaped load call and model listing verification.
    #[default]
    Router,
    /// The ordered vLLM level 2 wake and `is_sleeping` verification.
    Vllm,
}

/// One gateway route: a request-target prefix served by one backend.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GatewayRoute {
    /// The request-target prefix this route serves, for example `/v1`.
    /// The longest matching prefix wins.
    pub path_prefix: String,
    /// The workload scope the backend serves, for example `unit:llama.service`.
    pub workload_scope: String,
    /// Where the backend listens, as an IP socket address such as
    /// `127.0.0.1:8080`. Loopback only.
    pub backend_addr: String,
    /// How completely requests are tracked. Complete by default.
    #[serde(default)]
    pub tracking: GatewayTracking,
    /// The model id to load when a request arrives at a sleeping backend.
    /// Absent means no provider wake is performed: arrivals still get the
    /// retry hint and the wake timeout still applies.
    #[serde(default)]
    pub wake_model: Option<String>,
    /// The load path the wake calls. Defaults to `/models/load`.
    #[serde(default)]
    pub wake_load_path: Option<String>,
    /// The listing path the wake verifies against. Defaults to `/models`.
    #[serde(default)]
    pub wake_health_path: Option<String>,
    /// Which wake protocol to drive when `wake_model` is set. Defaults to
    /// the router-shaped wake so existing configurations keep their meaning.
    #[serde(default)]
    pub wake_protocol: GatewayWakeProtocol,
}

/// The optional local inference gateway.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct GatewayPolicy {
    /// Whether the daemon serves the gateway.
    pub enabled: bool,
    /// Where the gateway listens, as an IP socket address such as
    /// `127.0.0.1:8090`. Required when enabled. Loopback only, so a gateway
    /// never exposes a model backend beyond the host by configuration.
    pub listen: Option<String>,
    /// The routes to backends, matched by longest request-target prefix.
    pub routes: Vec<GatewayRoute>,
}

/// Bounded history retention.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct History {
    /// Maximum retained records.
    pub max_records: u32,
    /// Maximum retained age in days.
    pub max_age_days: u32,
    /// Maximum retained size in bytes.
    pub max_bytes: u64,
}

impl Default for History {
    fn default() -> Self {
        Self {
            max_records: 10_000,
            max_age_days: 14,
            max_bytes: 16 * 1024 * 1024,
        }
    }
}

/// A complete, validated configuration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    /// The schema version.
    pub version: u32,
    /// The management mode.
    pub mode: ManagementMode,
    /// Pressure thresholds.
    pub pressure: PressureThresholds,
    /// Dwell and cooldown timings.
    pub timing: Timing,
    /// Protected workloads.
    pub protection: Protection,
    /// Bounded per workload budgets.
    pub budgets: Vec<Budget>,
    /// Provider endpoints.
    pub providers: Vec<ProviderEndpoint>,
    /// Which actions automation may take.
    pub automation: Automation,
    /// Background job settings.
    pub jobs: JobPolicy,
    /// The optional local inference gateway.
    pub gateway: GatewayPolicy,
    /// History retention.
    pub history: History,
    /// Per workload rules.
    pub rules: Vec<Rule>,
    /// The legacy version 0 `automatic` switch, migrated into `mode` and never
    /// written back out.
    #[serde(default, rename = "automatic", skip_serializing)]
    pub legacy_automatic: Option<bool>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            version: CURRENT_CONFIG_VERSION,
            mode: ManagementMode::default(),
            pressure: PressureThresholds::default(),
            timing: Timing::default(),
            protection: Protection::default(),
            budgets: Vec::new(),
            providers: Vec::new(),
            automation: Automation::default(),
            jobs: JobPolicy::default(),
            gateway: GatewayPolicy::default(),
            history: History::default(),
            rules: Vec::new(),
            legacy_automatic: None,
        }
    }
}

impl Config {
    /// Parse, migrate, and validate configuration text.
    pub fn from_toml(text: &str) -> Result<Config, ConfigError> {
        let mut config: Config =
            toml::from_str(text).map_err(|err| ConfigError::Parse(err.to_string()))?;
        config.normalize()?;
        validate(&config)?;
        Ok(config)
    }

    fn normalize(&mut self) -> Result<(), ConfigError> {
        if self.version > CURRENT_CONFIG_VERSION {
            return Err(ConfigError::FutureVersion {
                found: self.version,
                supported: CURRENT_CONFIG_VERSION,
            });
        }
        if self.version == 0 || self.legacy_automatic.is_some() {
            if let Some(automatic) = self.legacy_automatic.take() {
                self.mode = if automatic {
                    ManagementMode::Automatic
                } else {
                    ManagementMode::Monitor
                };
            }
            self.version = CURRENT_CONFIG_VERSION;
        }
        Ok(())
    }
}

/// A configuration failure.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    /// The document could not be parsed.
    #[error("cannot parse configuration: {0}")]
    Parse(String),
    /// The document declares a schema version this build does not know.
    #[error("configuration version {found} is newer than the supported version {supported}")]
    FutureVersion {
        /// The version found in the document.
        found: u32,
        /// The version this build supports.
        supported: u32,
    },
    /// An unknown profile name.
    #[error("unknown profile {0:?}")]
    UnknownProfile(String),
    /// A threshold was out of range or inconsistent.
    #[error("invalid threshold {field}: {reason}")]
    InvalidThreshold {
        /// The field name.
        field: String,
        /// Why it is invalid.
        reason: String,
    },
    /// A timing value was out of range or inconsistent.
    #[error("invalid timing {field}: {reason}")]
    InvalidTiming {
        /// The field name.
        field: String,
        /// Why it is invalid.
        reason: String,
    },
    /// A budget was impossible.
    #[error("impossible budget for {scope}: {reason}")]
    InvalidBudget {
        /// The scope key.
        scope: String,
        /// Why it is impossible.
        reason: String,
    },
    /// Two budgets target the same scope.
    #[error("duplicate budget for scope {0}")]
    DuplicateBudget(String),
    /// An endpoint was missing, malformed, or unsafe for automation.
    #[error("unsafe endpoint {name}: {reason}")]
    UnsafeEndpoint {
        /// The provider name.
        name: String,
        /// Why it is unsafe.
        reason: String,
    },
    /// A provider names a scope key that is not a scope key.
    #[error("provider {name} names the scope {scope}, which is not a scope key such as unit:ollama.service")]
    InvalidProviderScope {
        /// The provider name.
        name: String,
        /// The scope that was rejected.
        scope: String,
    },
    /// Two providers share a name.
    #[error("duplicate provider {0}")]
    DuplicateProvider(String),
    /// Two rules share a name.
    #[error("duplicate rule {0}")]
    DuplicateRule(String),
    /// Two rules match the same workloads with different priorities.
    #[error("conflicting rule {name}: {reason}")]
    ConflictingRule {
        /// The later rule's name.
        name: String,
        /// Why they conflict.
        reason: String,
    },
    /// A history setting was out of range.
    #[error("invalid history setting {field}: {reason}")]
    InvalidHistory {
        /// The field name.
        field: String,
        /// Why it is invalid.
        reason: String,
    },
    /// A job setting was out of range.
    #[error("invalid job setting {field}: {reason}")]
    InvalidJob {
        /// The field name.
        field: String,
        /// Why it is invalid.
        reason: String,
    },
    /// A gateway setting was missing, malformed, or unsafe.
    #[error("invalid gateway setting {field}: {reason}")]
    InvalidGateway {
        /// The field name.
        field: String,
        /// Why it is invalid.
        reason: String,
    },
    /// The credential file is too permissive.
    #[error("credential file mode {mode:o} is too permissive, expected at most {max:o}")]
    CredentialPermissions {
        /// The mode found.
        mode: u32,
        /// The maximum allowed mode.
        max: u32,
    },
}

/// Validate a normalized configuration.
pub fn validate(config: &Config) -> Result<(), ConfigError> {
    validate_pressure(&config.pressure)?;
    validate_timing(&config.timing)?;
    validate_budgets(&config.budgets)?;
    validate_providers(&config.providers)?;
    validate_rules(&config.rules)?;
    validate_history(&config.history)?;
    validate_jobs(&config.jobs)?;
    validate_gateway(&config.gateway)?;
    Ok(())
}

fn validate_pressure(pressure: &PressureThresholds) -> Result<(), ConfigError> {
    let some = pressure.pressured_some_avg10;
    let critical = pressure.critical_some_avg10;
    let fraction = pressure.critical_available_fraction;

    if !(some > 0.0 && some < critical) {
        return Err(ConfigError::InvalidThreshold {
            field: "pressured_some_avg10".to_string(),
            reason: format!(
                "must be greater than 0 and less than critical_some_avg10 ({critical})"
            ),
        });
    }
    if !(critical > 0.0 && critical <= 100.0) {
        return Err(ConfigError::InvalidThreshold {
            field: "critical_some_avg10".to_string(),
            reason: "must be greater than 0 and at most 100".to_string(),
        });
    }
    if !(fraction > 0.0 && fraction < 1.0) {
        return Err(ConfigError::InvalidThreshold {
            field: "critical_available_fraction".to_string(),
            reason: "must be greater than 0 and less than 1".to_string(),
        });
    }
    Ok(())
}

fn validate_timing(timing: &Timing) -> Result<(), ConfigError> {
    if timing.cooldown_ms == 0 {
        return Err(ConfigError::InvalidTiming {
            field: "cooldown_ms".to_string(),
            reason: "must be greater than 0".to_string(),
        });
    }
    if timing.min_dwell_ms == 0 {
        return Err(ConfigError::InvalidTiming {
            field: "min_dwell_ms".to_string(),
            reason: "must be greater than 0".to_string(),
        });
    }
    if timing.settle_ms > timing.min_dwell_ms {
        return Err(ConfigError::InvalidTiming {
            field: "settle_ms".to_string(),
            reason: "must not exceed min_dwell_ms".to_string(),
        });
    }
    Ok(())
}

fn validate_budgets(budgets: &[Budget]) -> Result<(), ConfigError> {
    let mut seen: Vec<&str> = Vec::new();
    for budget in budgets {
        if budget.max_bytes < MIN_BUDGET_BYTES {
            return Err(ConfigError::InvalidBudget {
                scope: budget.scope.clone(),
                reason: format!("must be at least {MIN_BUDGET_BYTES} bytes"),
            });
        }
        if seen.contains(&budget.scope.as_str()) {
            return Err(ConfigError::DuplicateBudget(budget.scope.clone()));
        }
        seen.push(&budget.scope);
    }
    Ok(())
}

fn validate_providers(providers: &[ProviderEndpoint]) -> Result<(), ConfigError> {
    let mut seen: Vec<&str> = Vec::new();
    for provider in providers {
        if seen.contains(&provider.name.as_str()) {
            return Err(ConfigError::DuplicateProvider(provider.name.clone()));
        }
        seen.push(&provider.name);
        if let Some(scope) = &provider.scope {
            if !scope.contains(':') {
                return Err(ConfigError::InvalidProviderScope {
                    name: provider.name.clone(),
                    scope: scope.clone(),
                });
            }
        }
        validate_endpoint(provider)?;
    }
    Ok(())
}

fn validate_endpoint(provider: &ProviderEndpoint) -> Result<(), ConfigError> {
    let unsafe_endpoint = |reason: &str| ConfigError::UnsafeEndpoint {
        name: provider.name.clone(),
        reason: reason.to_string(),
    };

    if provider.kind == ProviderKind::Hook {
        return validate_hook_endpoint(provider, &unsafe_endpoint);
    }
    if !provider.command.is_empty()
        || provider.hook_timeout_ms.is_some()
        || provider.hook_max_output_bytes.is_some()
    {
        return Err(unsafe_endpoint(
            "hook command settings are only valid on a hook provider",
        ));
    }

    if let Some(rest) = provider.url.strip_prefix("unix:") {
        if rest.is_empty() {
            return Err(unsafe_endpoint("unix endpoint has no path"));
        }
        return Ok(());
    }

    // A breadsearch endpoint names a local daemon socket, like unix: does, so
    // automation is permitted wherever the path is absolute. The registry only
    // attaches a breadsearch url to a breadsearch provider, so anything else
    // on either side is a configuration mistake, never a fallback.
    if let Some(rest) = provider.url.strip_prefix("breadsearch:") {
        if provider.kind != ProviderKind::Breadsearch {
            return Err(unsafe_endpoint(
                "a breadsearch endpoint url is only valid on a breadsearch provider",
            ));
        }
        if !rest.starts_with('/') || rest.contains('\0') {
            return Err(unsafe_endpoint(
                "a breadsearch endpoint url must be breadsearch:<absolute socket path>",
            ));
        }
        return Ok(());
    }
    if provider.kind == ProviderKind::Breadsearch {
        return Err(unsafe_endpoint(
            "a breadsearch provider url must be breadsearch:<absolute socket path>",
        ));
    }

    let (scheme, rest) = provider
        .url
        .split_once("://")
        .ok_or_else(|| unsafe_endpoint("endpoint needs a scheme such as http://"))?;
    if scheme != "http" && scheme != "https" {
        return Err(unsafe_endpoint("scheme must be http, https, or unix"));
    }
    let authority = rest.split(['/', '?']).next().unwrap_or_default();
    if authority.is_empty() {
        return Err(unsafe_endpoint("endpoint has no host"));
    }
    if authority.contains('@') {
        return Err(unsafe_endpoint(
            "endpoint must not embed credentials, use credential_ref instead",
        ));
    }

    let host = authority
        .rsplit_once(':')
        .map_or(authority, |(host, _port)| host);
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let loopback = host == "localhost" || host.starts_with("127.") || host == "::1";

    if provider.allow_automation && !loopback {
        return Err(unsafe_endpoint(
            "automation is limited to loopback or unix endpoints",
        ));
    }
    if scheme == "http" && !loopback {
        return Err(unsafe_endpoint(
            "plain http is limited to loopback, use https for a remote endpoint",
        ));
    }
    Ok(())
}

/// Validate a hook provider endpoint and its command.
fn validate_hook_endpoint(
    provider: &ProviderEndpoint,
    unsafe_endpoint: &dyn Fn(&str) -> ConfigError,
) -> Result<(), ConfigError> {
    let Some(name) = provider.url.strip_prefix("hook:") else {
        return Err(unsafe_endpoint(
            "a hook endpoint url must be hook:<name>, naming this provider",
        ));
    };
    if name.is_empty() || name.contains('/') || name.contains(' ') {
        return Err(unsafe_endpoint(
            "a hook endpoint name must be a single token after hook:",
        ));
    }
    if provider.credential_ref.is_some() {
        return Err(unsafe_endpoint(
            "a hook endpoint takes no credential, it runs a local program",
        ));
    }
    let unsafe_owned = |reason: String| unsafe_endpoint(reason.as_str());
    validate_hook_command(
        &provider.command,
        provider.hook_timeout_ms,
        provider.hook_max_output_bytes,
        &unsafe_owned,
    )
}

/// Validate a hook command and its bounds.
fn validate_hook_command(
    command: &[String],
    timeout_ms: Option<u64>,
    max_output_bytes: Option<usize>,
    unsafe_endpoint: &dyn Fn(String) -> ConfigError,
) -> Result<(), ConfigError> {
    if command.is_empty() {
        return Err(unsafe_endpoint(
            "a hook provider needs a command: the program to run, as an argument array".to_string(),
        ));
    }
    if command.len() > MAX_HOOK_ARGS {
        return Err(unsafe_endpoint(format!(
            "a hook command holds at most {MAX_HOOK_ARGS} arguments"
        )));
    }
    for arg in command {
        if arg.is_empty() {
            return Err(unsafe_endpoint(
                "a hook command argument must not be empty".to_string(),
            ));
        }
        if arg.len() > MAX_HOOK_ARG_LEN {
            return Err(unsafe_endpoint(format!(
                "a hook command argument holds at most {MAX_HOOK_ARG_LEN} bytes"
            )));
        }
        if arg.contains('\0') {
            return Err(unsafe_endpoint(
                "a hook command argument must not contain a NUL byte".to_string(),
            ));
        }
    }
    let program = &command[0];
    if !program.starts_with('/') {
        return Err(unsafe_endpoint(
            "a hook program must be an absolute path, looked up in no directory".to_string(),
        ));
    }
    if program.contains("..") {
        return Err(unsafe_endpoint(
            "a hook program path must not contain .. segments".to_string(),
        ));
    }
    match timeout_ms {
        Some(ms) if !(MIN_HOOK_TIMEOUT_MS..=MAX_HOOK_TIMEOUT_MS).contains(&ms) => {
            return Err(unsafe_endpoint(format!(
                "hook_timeout_ms must be between {MIN_HOOK_TIMEOUT_MS} and {MAX_HOOK_TIMEOUT_MS}"
            )));
        }
        _ => {}
    }
    match max_output_bytes {
        Some(bytes) if !(MIN_HOOK_OUTPUT_BYTES..=MAX_HOOK_OUTPUT_BYTES).contains(&bytes) => {
            return Err(unsafe_endpoint(format!(
                "hook_max_output_bytes must be between {MIN_HOOK_OUTPUT_BYTES} and {MAX_HOOK_OUTPUT_BYTES}"
            )));
        }
        _ => {}
    }
    Ok(())
}

impl HookSpec {
    /// Build the validated hook spec for a hook provider endpoint.
    ///
    /// Returns `None` for any other provider kind. For a hook provider this
    /// always succeeds after [`validate`], so a failure here means the caller
    /// skipped validation and the endpoint must not be attached.
    pub fn from_endpoint(provider: &ProviderEndpoint) -> Option<Self> {
        if provider.kind != ProviderKind::Hook {
            return None;
        }
        if validate_hook_command(
            &provider.command,
            provider.hook_timeout_ms,
            provider.hook_max_output_bytes,
            &|_| ConfigError::Parse("unreachable".to_string()),
        )
        .is_err()
        {
            return None;
        }
        Some(Self {
            command: provider.command.clone(),
            timeout_ms: provider.hook_timeout_ms.unwrap_or(DEFAULT_HOOK_TIMEOUT_MS),
            max_output_bytes: provider
                .hook_max_output_bytes
                .unwrap_or(DEFAULT_HOOK_OUTPUT_BYTES),
        })
    }
}

fn validate_rules(rules: &[Rule]) -> Result<(), ConfigError> {
    let mut names: Vec<&str> = Vec::new();
    for rule in rules {
        if names.contains(&rule.name.as_str()) {
            return Err(ConfigError::DuplicateRule(rule.name.clone()));
        }
        names.push(&rule.name);
    }

    for (index, first) in rules.iter().enumerate() {
        for second in &rules[index + 1..] {
            if first.match_on == second.match_on && first.priority != second.priority {
                return Err(ConfigError::ConflictingRule {
                    name: second.name.clone(),
                    reason: format!(
                        "matches the same workloads as {:?} with a different priority",
                        first.name
                    ),
                });
            }
        }
    }
    Ok(())
}

fn validate_history(history: &History) -> Result<(), ConfigError> {
    if history.max_records == 0 || history.max_records > MAX_HISTORY_RECORDS {
        return Err(ConfigError::InvalidHistory {
            field: "max_records".to_string(),
            reason: format!("must be between 1 and {MAX_HISTORY_RECORDS}"),
        });
    }
    if history.max_age_days == 0 || history.max_age_days > MAX_HISTORY_DAYS {
        return Err(ConfigError::InvalidHistory {
            field: "max_age_days".to_string(),
            reason: format!("must be between 1 and {MAX_HISTORY_DAYS}"),
        });
    }
    if history.max_bytes == 0 || history.max_bytes > MAX_HISTORY_BYTES {
        return Err(ConfigError::InvalidHistory {
            field: "max_bytes".to_string(),
            reason: format!("must be between 1 and {MAX_HISTORY_BYTES}"),
        });
    }
    Ok(())
}

fn validate_jobs(jobs: &JobPolicy) -> Result<(), ConfigError> {
    if jobs.max_queued > MAX_QUEUED_JOBS {
        return Err(ConfigError::InvalidJob {
            field: "max_queued".to_string(),
            reason: format!("must be at most {MAX_QUEUED_JOBS}"),
        });
    }
    if jobs.enabled && jobs.default_estimate_bytes == 0 {
        return Err(ConfigError::InvalidJob {
            field: "default_estimate_bytes".to_string(),
            reason: "must be greater than 0 when job admission is enabled".to_string(),
        });
    }
    if jobs.enabled && jobs.total_budget_bytes == 0 {
        return Err(ConfigError::InvalidJob {
            field: "total_budget_bytes".to_string(),
            reason: "must be greater than 0 when job admission is enabled".to_string(),
        });
    }
    Ok(())
}

fn validate_gateway(gateway: &GatewayPolicy) -> Result<(), ConfigError> {
    let invalid = |field: &str, reason: String| ConfigError::InvalidGateway {
        field: field.to_string(),
        reason,
    };
    if gateway.enabled {
        let Some(listen) = &gateway.listen else {
            return Err(invalid(
                "listen",
                "a listen address such as 127.0.0.1:8090 is required when the gateway is enabled"
                    .to_string(),
            ));
        };
        parse_loopback_socket(listen, "listen")?;
        if gateway.routes.is_empty() {
            return Err(invalid(
                "routes",
                "at least one route is required when the gateway is enabled".to_string(),
            ));
        }
    }
    // Routes are validated even while disabled, so enabling later cannot
    // surprise an operator with an unsafe or unusable route.
    let mut seen: Vec<&str> = Vec::new();
    for route in &gateway.routes {
        if seen.contains(&route.path_prefix.as_str()) {
            return Err(invalid(
                "path_prefix",
                format!("duplicate route for prefix {}", route.path_prefix),
            ));
        }
        seen.push(&route.path_prefix);
        if !route.path_prefix.starts_with('/') {
            return Err(invalid(
                "path_prefix",
                format!(
                    "route prefix {} must start with '/', such as /v1",
                    route.path_prefix
                ),
            ));
        }
        if !route.workload_scope.contains(':') {
            return Err(invalid(
                "workload_scope",
                format!(
                    "route for {} names the scope {}, which is not a scope key such as unit:llama.service",
                    route.path_prefix, route.workload_scope
                ),
            ));
        }
        if let Some(model) = &route.wake_model {
            if model.is_empty() {
                return Err(invalid(
                    "wake_model",
                    format!("route {} names an empty wake model", route.path_prefix),
                ));
            }
        }
        for (field, path) in [
            ("wake_load_path", &route.wake_load_path),
            ("wake_health_path", &route.wake_health_path),
        ] {
            if let Some(path) = path {
                if !path.starts_with('/') {
                    return Err(invalid(
                        field,
                        format!(
                            "route {} path {path} must start with '/'",
                            route.path_prefix
                        ),
                    ));
                }
            }
        }
        parse_loopback_socket(&route.backend_addr, "backend_addr")?;
    }
    Ok(())
}

/// Parse an IP socket address that must be loopback, so neither the gateway
/// nor its backends are exposed beyond the host by configuration.
fn parse_loopback_socket(addr: &str, field: &str) -> Result<std::net::SocketAddr, ConfigError> {
    let parsed: std::net::SocketAddr = addr.parse().map_err(|_| ConfigError::InvalidGateway {
        field: field.to_string(),
        reason: format!("{addr} is not an IP socket address such as 127.0.0.1:8090"),
    })?;
    if !parsed.ip().is_loopback() {
        return Err(ConfigError::InvalidGateway {
            field: field.to_string(),
            reason: format!("{addr} is not loopback: the gateway serves the host only"),
        });
    }
    Ok(parsed)
}

/// Holds the current valid configuration and reloads it atomically.
#[derive(Debug, Clone)]
pub struct ConfigStore {
    current: Config,
}

impl ConfigStore {
    /// Start from an already valid configuration.
    pub fn new(initial: Config) -> Self {
        Self { current: initial }
    }

    /// The current valid configuration.
    pub fn current(&self) -> &Config {
        &self.current
    }

    /// Replace the configuration from text.
    ///
    /// On any parse or validation failure the previous configuration is kept and
    /// the error is returned, so a bad reload never leaves a half applied state.
    pub fn reload(&mut self, toml_text: &str) -> Result<(), ConfigError> {
        let next = Config::from_toml(toml_text)?;
        self.current = next;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FULL: &str = r#"
version = 1
mode = "automatic"

[pressure]
pressured_some_avg10 = 4.0
critical_some_avg10 = 20.0
critical_available_fraction = 0.08

[timing]
settle_ms = 2000
cooldown_ms = 20000
min_dwell_ms = 9000

[protection]
protected = ["unit:sshd.service"]

[[budgets]]
scope = "unit:ollama.service"
max_bytes = 8589934592

[[providers]]
name = "ollama"
kind = "ollama"
url = "http://127.0.0.1:11434"
credential_ref = "ollama"
allow_automation = true

[automation]
allowed_actions = ["cgroup_soft_limit", "reclaim_protection", "unload_idle_model"]

[jobs]
enabled = true
max_queued = 16
default_estimate_bytes = 2147483648

[history]
max_records = 5000
max_age_days = 7
max_bytes = 8388608

[[rules]]
name = "protect-compositor"
match = { kind = "executable", value = "Hyprland" }
priority = "protected"

[[rules]]
name = "background-builders"
match = { kind = "executable", value = "cargo" }
priority = "background"
budget_bytes = 2147483648
"#;

    #[test]
    fn parses_a_full_configuration() {
        let config = Config::from_toml(FULL).unwrap();
        assert_eq!(config.version, CURRENT_CONFIG_VERSION);
        assert_eq!(config.mode, ManagementMode::Automatic);
        assert_eq!(config.budgets.len(), 1);
        assert_eq!(config.providers.len(), 1);
        assert_eq!(config.rules.len(), 2);
        assert_eq!(config.automation.allowed_actions.len(), 3);
    }

    #[test]
    fn an_empty_document_is_the_safe_default() {
        let config = Config::from_toml("").unwrap();
        assert_eq!(config.mode, ManagementMode::Monitor);
        assert!(config.automation.allowed_actions.is_empty());
    }

    #[test]
    fn a_legacy_automatic_switch_migrates_into_mode() {
        let config = Config::from_toml("automatic = true\n").unwrap();
        assert_eq!(config.mode, ManagementMode::Automatic);
        assert_eq!(config.version, CURRENT_CONFIG_VERSION);
        assert_eq!(config.legacy_automatic, None);
    }

    #[test]
    fn a_future_version_is_rejected() {
        assert!(matches!(
            Config::from_toml("version = 99\n"),
            Err(ConfigError::FutureVersion { found: 99, .. })
        ));
    }

    #[test]
    fn an_impossible_budget_is_rejected() {
        let text = "[[budgets]]\nscope = \"unit:x.service\"\nmax_bytes = 10\n";
        assert!(matches!(
            Config::from_toml(text),
            Err(ConfigError::InvalidBudget { .. })
        ));
    }

    #[test]
    fn duplicate_budgets_are_rejected() {
        let text = "[[budgets]]\nscope = \"unit:x.service\"\nmax_bytes = 1048576\n\n\
                    [[budgets]]\nscope = \"unit:x.service\"\nmax_bytes = 2097152\n";
        assert!(matches!(
            Config::from_toml(text),
            Err(ConfigError::DuplicateBudget(_))
        ));
    }

    #[test]
    fn a_remote_automation_endpoint_is_rejected() {
        let text = "[[providers]]\nname = \"v\"\nkind = \"vllm\"\n\
                    url = \"https://gpu.example.net:8000\"\nallow_automation = true\n";
        assert!(matches!(
            Config::from_toml(text),
            Err(ConfigError::UnsafeEndpoint { .. })
        ));
    }

    #[test]
    fn a_remote_observation_endpoint_over_https_is_allowed() {
        let text = "[[providers]]\nname = \"v\"\nkind = \"vllm\"\n\
                    url = \"https://gpu.example.net:8000\"\n";
        assert!(Config::from_toml(text).is_ok());
    }

    #[test]
    fn a_plain_http_remote_endpoint_is_rejected() {
        let text = "[[providers]]\nname = \"v\"\nkind = \"vllm\"\n\
                    url = \"http://gpu.example.net:8000\"\n";
        assert!(matches!(
            Config::from_toml(text),
            Err(ConfigError::UnsafeEndpoint { .. })
        ));
    }

    #[test]
    fn an_endpoint_with_embedded_credentials_is_rejected() {
        let text = "[[providers]]\nname = \"v\"\nkind = \"vllm\"\n\
                    url = \"http://user:pass@127.0.0.1:8000\"\n";
        assert!(matches!(
            Config::from_toml(text),
            Err(ConfigError::UnsafeEndpoint { .. })
        ));
    }

    #[test]
    fn a_provider_scope_must_be_a_scope_key() {
        let good = "[[providers]]\nname = \"ollama\"\nkind = \"ollama\"\n\
                    url = \"http://127.0.0.1:11434\"\nscope = \"unit:ollama.service\"\n";
        let config = Config::from_toml(good).expect("a scope key is accepted");
        assert_eq!(
            config.providers[0].scope.as_deref(),
            Some("unit:ollama.service")
        );

        // A name is not a scope: it would silently never match a workload.
        let bad = "[[providers]]\nname = \"ollama\"\nkind = \"ollama\"\n\
                   url = \"http://127.0.0.1:11434\"\nscope = \"ollama\"\n";
        assert!(matches!(
            Config::from_toml(bad),
            Err(ConfigError::InvalidProviderScope { .. })
        ));

        // And an endpoint with no scope at all is still valid: it simply
        // contributes nothing until one is stated.
        let unscoped = "[[providers]]\nname = \"ollama\"\nkind = \"ollama\"\n\
                        url = \"http://127.0.0.1:11434\"\n";
        assert!(Config::from_toml(unscoped)
            .expect("a scope is optional")
            .providers[0]
            .scope
            .is_none());
    }

    #[test]
    fn a_unix_endpoint_is_accepted() {
        let text = "[[providers]]\nname = \"o\"\nkind = \"ollama\"\n\
                    url = \"unix:/run/ollama/ollama.sock\"\nallow_automation = false\n";
        assert!(Config::from_toml(text).is_ok());
    }

    #[test]
    fn a_breadsearch_endpoint_needs_an_absolute_socket_path_on_its_own_kind() {
        let good = "[[providers]]\nname = \"mill\"\nkind = \"breadsearch\"\n\
                    url = \"breadsearch:/run/user/1000/breadmill.sock\"\n\
                    scope = \"unit:mill.service\"\nallow_automation = true\n";
        assert!(Config::from_toml(good).is_ok());

        for bad in [
            // A relative path could resolve anywhere, so it is rejected.
            "[[providers]]\nname = \"mill\"\nkind = \"breadsearch\"\n\
             url = \"breadsearch:relative.sock\"\n",
            // An http url on a breadsearch provider would be probed as a
            // socket path, so it is rejected instead of silently contributing
            // nothing.
            "[[providers]]\nname = \"mill\"\nkind = \"breadsearch\"\n\
             url = \"http://127.0.0.1:8080\"\n",
            // A breadsearch url on any other kind would be fetched as that
            // kind's protocol, so it is rejected too.
            "[[providers]]\nname = \"o\"\nkind = \"ollama\"\n\
             url = \"breadsearch:/run/user/1000/breadmill.sock\"\n",
        ] {
            assert!(
                matches!(
                    Config::from_toml(bad),
                    Err(ConfigError::UnsafeEndpoint { .. })
                ),
                "rejected: {bad}"
            );
        }
    }

    #[test]
    fn a_hook_endpoint_needs_a_hook_url_and_a_command() {
        let good = "[[providers]]\nname = \"trainer\"\nkind = \"hook\"\n\
                    url = \"hook:trainer\"\nscope = \"unit:trainer.service\"\n\
                    command = [\"/usr/local/bin/breadram-hook-trainer\"]\n\
                    allow_automation = true\n";
        let config = Config::from_toml(good).expect("a hook endpoint is accepted");
        let spec =
            HookSpec::from_endpoint(&config.providers[0]).expect("a validated hook has a spec");
        assert_eq!(spec.timeout_ms, DEFAULT_HOOK_TIMEOUT_MS);
        assert_eq!(spec.max_output_bytes, DEFAULT_HOOK_OUTPUT_BYTES);

        for bad in [
            // No command: there is nothing to run.
            "[[providers]]\nname = \"h\"\nkind = \"hook\"\nurl = \"hook:h\"\n",
            // A unix url is not a hook identity.
            "[[providers]]\nname = \"h\"\nkind = \"hook\"\nurl = \"unix:/run/breadram/hook.sock\"\n\
             command = [\"/bin/hook\"]\n",
            // An http url is not a hook identity either.
            "[[providers]]\nname = \"h\"\nkind = \"hook\"\nurl = \"http://127.0.0.1:9999\"\n\
             command = [\"/bin/hook\"]\n",
            // A relative program would be resolved against some directory.
            "[[providers]]\nname = \"h\"\nkind = \"hook\"\nurl = \"hook:h\"\n\
             command = [\"bin/hook\"]\n",
            // A hook timeout outside the bounds.
            "[[providers]]\nname = \"h\"\nkind = \"hook\"\nurl = \"hook:h\"\n\
             command = [\"/bin/hook\"]\nhook_timeout_ms = 10\n",
            // A hook output cap outside the bounds.
            "[[providers]]\nname = \"h\"\nkind = \"hook\"\nurl = \"hook:h\"\n\
             command = [\"/bin/hook\"]\nhook_max_output_bytes = 10\n",
            // A credential has no meaning for a local program.
            "[[providers]]\nname = \"h\"\nkind = \"hook\"\nurl = \"hook:h\"\n\
             command = [\"/bin/hook\"]\ncredential_ref = \"hook\"\n",
        ] {
            assert!(
                matches!(
                    Config::from_toml(bad),
                    Err(ConfigError::UnsafeEndpoint { .. })
                ),
                "rejected: {bad}"
            );
        }
    }

    #[test]
    fn hook_command_settings_belong_to_hook_providers_only() {
        let text = "[[providers]]\nname = \"o\"\nkind = \"ollama\"\n\
                    url = \"http://127.0.0.1:11434\"\ncommand = [\"/bin/hook\"]\n";
        assert!(matches!(
            Config::from_toml(text),
            Err(ConfigError::UnsafeEndpoint { .. })
        ));
        let unvalidated = ProviderEndpoint {
            name: "h".to_string(),
            kind: ProviderKind::Ollama,
            url: "http://127.0.0.1:11434".to_string(),
            scope: None,
            credential_ref: None,
            allow_automation: false,
            igpu: false,
            command: Vec::new(),
            hook_timeout_ms: None,
            hook_max_output_bytes: None,
        };
        assert_eq!(HookSpec::from_endpoint(&unvalidated), None);
    }

    #[test]
    fn duplicate_providers_are_rejected() {
        let text =
            "[[providers]]\nname = \"a\"\nkind = \"ollama\"\nurl = \"http://127.0.0.1:1\"\n\n\
                    [[providers]]\nname = \"a\"\nkind = \"ollama\"\nurl = \"http://127.0.0.1:2\"\n";
        assert!(matches!(
            Config::from_toml(text),
            Err(ConfigError::DuplicateProvider(_))
        ));
    }

    #[test]
    fn unsupported_actions_are_rejected_at_parse_time() {
        let text = "[automation]\nallowed_actions = [\"reboot_machine\"]\n";
        assert!(matches!(
            Config::from_toml(text),
            Err(ConfigError::Parse(_))
        ));
    }

    #[test]
    fn duplicate_rules_are_rejected() {
        let text = "[[rules]]\nname = \"r\"\nmatch = { kind = \"executable\", value = \"a\" }\npriority = \"normal\"\n\n\
                    [[rules]]\nname = \"r\"\nmatch = { kind = \"executable\", value = \"b\" }\npriority = \"normal\"\n";
        assert!(matches!(
            Config::from_toml(text),
            Err(ConfigError::DuplicateRule(_))
        ));
    }

    #[test]
    fn conflicting_rules_are_rejected() {
        let text = "[[rules]]\nname = \"a\"\nmatch = { kind = \"executable\", value = \"x\" }\npriority = \"protected\"\n\n\
                    [[rules]]\nname = \"b\"\nmatch = { kind = \"executable\", value = \"x\" }\npriority = \"background\"\n";
        assert!(matches!(
            Config::from_toml(text),
            Err(ConfigError::ConflictingRule { .. })
        ));
    }

    #[test]
    fn inconsistent_thresholds_are_rejected() {
        let text = "[pressure]\npressured_some_avg10 = 30.0\ncritical_some_avg10 = 10.0\n";
        assert!(matches!(
            Config::from_toml(text),
            Err(ConfigError::InvalidThreshold { .. })
        ));
    }

    #[test]
    fn settle_longer_than_the_minimum_dwell_is_rejected() {
        let text = "[timing]\nsettle_ms = 20000\nmin_dwell_ms = 5000\n";
        assert!(matches!(
            Config::from_toml(text),
            Err(ConfigError::InvalidTiming { .. })
        ));
    }

    #[test]
    fn an_absent_provider_does_not_invalidate_the_rest() {
        // A config with no providers at all is perfectly valid.
        let config =
            Config::from_toml("[protection]\nprotected = [\"unit:sshd.service\"]\n").unwrap();
        assert!(config.providers.is_empty());
        assert_eq!(config.protection.protected.len(), 1);
    }

    #[test]
    fn a_zero_job_budget_is_rejected_when_enabled() {
        let text = "[jobs]\nenabled = true\ntotal_budget_bytes = 0\n";
        assert!(matches!(
            Config::from_toml(text),
            Err(ConfigError::InvalidJob { .. })
        ));
        let disabled = "[jobs]\nenabled = false\ntotal_budget_bytes = 0\n";
        assert!(Config::from_toml(disabled).is_ok());
        let full = Config::from_toml(FULL).unwrap();
        assert!(full.jobs.total_budget_bytes > 0);
    }

    #[test]
    fn automatic_launch_is_opt_in_and_defaults_off() {
        let config = Config::from_toml("").unwrap();
        assert!(!config.jobs.auto_launch);
        let config = Config::from_toml("[jobs]\nenabled = true\nauto_launch = true\n").unwrap();
        assert!(config.jobs.enabled && config.jobs.auto_launch);
    }

    #[test]
    fn a_gateway_needs_a_loopback_listen_and_loopback_backends() {
        let good = "[gateway]\nenabled = true\nlisten = \"127.0.0.1:8090\"\n\
                    [[gateway.routes]]\npath_prefix = \"/v1\"\n\
                    workload_scope = \"unit:llama.service\"\nbackend_addr = \"127.0.0.1:8080\"\n";
        let config = Config::from_toml(good).expect("a loopback gateway is accepted");
        assert!(config.gateway.enabled);
        assert_eq!(config.gateway.routes.len(), 1);
        assert_eq!(config.gateway.routes[0].tracking, GatewayTracking::Complete);

        // Disabled without a listen address is valid: nothing is served.
        let off = "[gateway]\nenabled = false\n";
        assert!(Config::from_toml(off).is_ok());

        for bad in [
            // Enabled without a listen address.
            "[gateway]\nenabled = true\n\
             [[gateway.routes]]\npath_prefix = \"/v1\"\n\
             workload_scope = \"unit:llama.service\"\nbackend_addr = \"127.0.0.1:8080\"\n",
            // Enabled without a route.
            "[gateway]\nenabled = true\nlisten = \"127.0.0.1:8090\"\n",
            // A non-loopback listen address would expose models beyond the host.
            "[gateway]\nenabled = true\nlisten = \"0.0.0.0:8090\"\n\
             [[gateway.routes]]\npath_prefix = \"/v1\"\n\
             workload_scope = \"unit:llama.service\"\nbackend_addr = \"127.0.0.1:8080\"\n",
            // A non-loopback backend likewise.
            "[gateway]\nenabled = true\nlisten = \"127.0.0.1:8090\"\n\
             [[gateway.routes]]\npath_prefix = \"/v1\"\n\
             workload_scope = \"unit:llama.service\"\nbackend_addr = \"192.168.1.10:8080\"\n",
            // Not a socket address at all.
            "[gateway]\nenabled = true\nlisten = \"localhost:8090\"\n\
             [[gateway.routes]]\npath_prefix = \"/v1\"\n\
             workload_scope = \"unit:llama.service\"\nbackend_addr = \"127.0.0.1:8080\"\n",
            // A prefix that cannot match a request target.
            "[gateway]\nenabled = true\nlisten = \"127.0.0.1:8090\"\n\
             [[gateway.routes]]\npath_prefix = \"v1\"\n\
             workload_scope = \"unit:llama.service\"\nbackend_addr = \"127.0.0.1:8080\"\n",
            // Not a scope key.
            "[gateway]\nenabled = true\nlisten = \"127.0.0.1:8090\"\n\
             [[gateway.routes]]\npath_prefix = \"/v1\"\n\
             workload_scope = \"llama\"\nbackend_addr = \"127.0.0.1:8080\"\n",
            // Two routes for one prefix.
            "[gateway]\nenabled = true\nlisten = \"127.0.0.1:8090\"\n\
             [[gateway.routes]]\npath_prefix = \"/v1\"\n\
             workload_scope = \"unit:a.service\"\nbackend_addr = \"127.0.0.1:8081\"\n\
             [[gateway.routes]]\npath_prefix = \"/v1\"\n\
             workload_scope = \"unit:b.service\"\nbackend_addr = \"127.0.0.1:8082\"\n",
        ] {
            assert!(
                matches!(
                    Config::from_toml(bad),
                    Err(ConfigError::InvalidGateway { .. })
                ),
                "rejected: {bad}"
            );
        }
    }

    #[test]
    fn a_gateway_wake_protocol_defaults_to_router_and_accepts_vllm() {
        let base = "[gateway]\nenabled = true\nlisten = \"127.0.0.1:8090\"\n\
                    [[gateway.routes]]\npath_prefix = \"/v1\"\n\
                    workload_scope = \"unit:vllm.service\"\nbackend_addr = \"127.0.0.1:8080\"\n\
                    wake_model = \"SmolLM2-135M-Instruct\"\n";
        let config = Config::from_toml(base).expect("default router wake");
        assert_eq!(
            config.gateway.routes[0].wake_protocol,
            GatewayWakeProtocol::Router,
            "existing routes keep the router-shaped wake"
        );
        let vllm = Config::from_toml(&format!("{base}wake_protocol = \"vllm\"\n"))
            .expect("vllm wake protocol");
        assert_eq!(
            vllm.gateway.routes[0].wake_protocol,
            GatewayWakeProtocol::Vllm
        );
    }

    #[test]
    fn reload_keeps_the_previous_configuration_on_failure() {
        let mut store = ConfigStore::new(Profile::Desktop.resolve());
        let before = store.current().clone();

        let err = store.reload("[[budgets]]\nscope = \"x\"\nmax_bytes = 1\n");
        assert!(err.is_err());
        assert_eq!(store.current(), &before, "previous config must survive");

        assert!(store.reload("mode = \"automatic\"\n").is_ok());
        assert_eq!(store.current().mode, ManagementMode::Automatic);
    }
}

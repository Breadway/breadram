//! The provider compatibility matrix, exercised as one contract suite.
//!
//! RAM-19 asks for the same contract run against every provider adapter and
//! for the environment axes (no providers, one provider, several providers,
//! missing breadsearch, transport and auth failures, provider restarts,
//! changing models, unsupported administration surfaces) to be recorded
//! rather than assumed. This suite is the runnable half of that matrix;
//! `docs/COMPATIBILITY.md` is the maintained record it feeds, and it names
//! which rows are scripted here, which dedicated suites cover them more
//! deeply, and which real deployments remain unverified blockers.
//!
//! Nothing here needs a GPU, a display, or a model runtime: Ollama runs
//! against the shared in-process fake over a real loopback socket, and the
//! other adapters run against scripted transports. A missing runtime is
//! reported by `hardware_gate`, never silently passed here.

mod support;

use breadram_core::adapter::{
    refresh_adapters, AdapterCapabilities, AdapterCapability, AdapterRegistry, CircuitConfig,
    HttpTransport, LlamaCppAdapter, NoSleep, OllamaAdapter, OperationTransport, ProbeClient,
    ProbeOutcome, ProbeRequest, Response, UnixSocketRunner, VllmAdapter, WorkloadAdapter,
};
use breadram_core::config::{ActionKind, Config, ProviderEndpoint, ProviderKind};
use breadram_core::inventory::{ControlLevel, MemoryAccounting, Workload, WorkloadId};
use breadram_core::serving::lease::RequestMeta;
use breadram_core::serving::TrackingCompleteness;
use breadram_core::telemetry::collect_host;
use breadram_core::telemetry::fs::{RealFs, SystemClock};

use support::fake_provider::{
    FakeProvider, FIXED_NOW_MS, MODEL, MODEL_HOST_BYTES, MODEL_VRAM_BYTES,
};

const GIB: u64 = 1024 * 1024 * 1024;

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

fn provider(
    name: &str,
    kind: ProviderKind,
    url: &str,
    scope: Option<&str>,
    allow_automation: bool,
) -> ProviderEndpoint {
    ProviderEndpoint {
        name: name.to_string(),
        kind,
        url: url.to_string(),
        scope: scope.map(str::to_string),
        credential_ref: None,
        allow_automation,
        igpu: false,
        command: Vec::new(),
        hook_timeout_ms: None,
        hook_max_output_bytes: None,
    }
}

fn outcome(url: String, status: u16, body: &str) -> ProbeOutcome {
    ProbeOutcome {
        request: ProbeRequest::get(url),
        result: Ok(Response::new(status, body.to_string())),
    }
}

/// Feed one scripted answer per discovery URL, chosen by URL suffix.
fn observe_by_suffix<A: WorkloadAdapter>(
    adapter: &A,
    at_ms: u64,
    answer: impl Fn(&str) -> (u16, String),
) {
    let outcomes: Vec<ProbeOutcome> = adapter
        .discover()
        .iter()
        .map(|request| {
            let (status, body) = answer(&request.url);
            outcome(request.url.clone(), status, &body)
        })
        .collect();
    adapter.observe(&outcomes, at_ms);
}

fn caps(list: &[AdapterCapability]) -> AdapterCapabilities {
    AdapterCapabilities::configured(list)
}

/// The environment axis with no providers at all: generic management still
/// works, because the core never depended on any adapter existing.
#[test]
fn no_providers_still_manages_generically() {
    let (registry, _) = AdapterRegistry::from_config(&Config::default());
    assert!(registry.is_empty());
    assert!(registry.names().is_empty());
    // Headless and CPU-only by construction: the host reading comes from
    // /proc and /sys through the generic path, with no display, bus, or
    // accelerator library involved.
    assert!(collect_host(&RealFs, &SystemClock::new()).is_ok());

    // A provider configured without a workload scope contributes nothing,
    // and says so instead of registering a scope-less adapter.
    let config = Config {
        providers: vec![provider(
            "stray",
            ProviderKind::Ollama,
            "http://127.0.0.1:11434",
            None,
            true,
        )],
        ..Config::default()
    };
    let (registry, notes) = AdapterRegistry::from_config(&config);
    assert!(registry.is_empty());
    assert!(notes.iter().any(|note| note.contains("no workload scope")));
}

/// One provider of each kind, automation on and off. Control capabilities
/// are granted per kind only with automation, sleep only ever together with
/// its wake, and every adapter owns exactly its configured scope.
#[test]
fn one_provider_of_each_kind_registers_with_its_own_contract() {
    use AdapterCapability as C;
    struct Case {
        kind: ProviderKind,
        scope: &'static str,
        url: &'static str,
        command: Option<&'static str>,
        control_caps: &'static [AdapterCapability],
    }
    let cases = [
        Case {
            kind: ProviderKind::Ollama,
            scope: "unit:ollama.service",
            url: "http://127.0.0.1:11434",
            command: None,
            control_caps: &[C::UnloadModel],
        },
        Case {
            kind: ProviderKind::LlamaCpp,
            scope: "unit:llama.service",
            url: "http://127.0.0.1:8080",
            command: None,
            control_caps: &[C::UnloadModel],
        },
        Case {
            kind: ProviderKind::Vllm,
            scope: "unit:vllm.service",
            url: "http://127.0.0.1:8000",
            command: None,
            control_caps: &[C::SleepModel, C::WakeModel],
        },
        Case {
            kind: ProviderKind::Breadsearch,
            scope: "unit:breadmill.service",
            url: "breadsearch:/run/user/1000/breadmill.sock",
            command: None,
            control_caps: &[C::UnloadModel],
        },
        Case {
            kind: ProviderKind::Hook,
            scope: "unit:trainer.service",
            url: "hook:trainer",
            command: Some("/bin/true"),
            control_caps: &[C::UnloadModel, C::WakeModel],
        },
    ];
    for case in &cases {
        let (kind, scope, url) = (&case.kind, case.scope, case.url);
        for allow_automation in [true, false] {
            let mut endpoint = provider("p", kind.clone(), url, Some(scope), allow_automation);
            if let Some(command) = case.command {
                endpoint.command = vec![command.to_string()];
            }
            let config = Config {
                providers: vec![endpoint],
                ..Config::default()
            };
            let (registry, _) = AdapterRegistry::from_config(&config);
            let owners = registry.owners(&workload(scope));
            assert_eq!(owners.len(), 1, "{kind:?} scope {scope}");
            assert_eq!(owners[0].kind(), kind.clone());
            assert!(registry.owners(&workload("unit:other.service")).is_empty());
            for capability in case.control_caps {
                assert_eq!(
                    owners[0].capabilities().supports(*capability),
                    allow_automation,
                    "{kind:?} {capability:?} with automation={allow_automation}"
                );
            }
        }
    }
}

/// Several providers at once: each keeps its own scope, and no adapter's
/// answer leaks into another workload's activity or operations.
#[test]
fn several_providers_coexist_without_cross_ownership() {
    let config = Config {
        providers: vec![
            provider(
                "ollama",
                ProviderKind::Ollama,
                "http://127.0.0.1:11434",
                Some("unit:ollama.service"),
                true,
            ),
            provider(
                "llama",
                ProviderKind::LlamaCpp,
                "http://127.0.0.1:8080",
                Some("unit:llama.service"),
                true,
            ),
            provider(
                "vllm",
                ProviderKind::Vllm,
                "http://127.0.0.1:8000",
                Some("unit:vllm.service"),
                true,
            ),
        ],
        ..Config::default()
    };
    let (registry, notes) = AdapterRegistry::from_config(&config);
    assert_eq!(registry.names(), vec!["ollama", "llama", "vllm"]);
    assert!(!notes
        .iter()
        .any(|note| note.contains("contributes nothing")));
    for (scope, kind) in [
        ("unit:ollama.service", ProviderKind::Ollama),
        ("unit:llama.service", ProviderKind::LlamaCpp),
        ("unit:vllm.service", ProviderKind::Vllm),
    ] {
        let owners = registry.owners(&workload(scope));
        assert_eq!(owners.len(), 1, "{scope}");
        assert_eq!(owners[0].kind(), kind);
    }
    assert_eq!(
        registry.activity(&workload("exe:unrelated")),
        breadram_core::policy::ActivityEvidence::Unknown
    );
}

/// Missing breadsearch, both ways: a malformed endpoint registers nothing,
/// and a well-formed socket path with no daemon behind it registers an
/// adapter that knows nothing and offers no unload.
#[test]
fn missing_breadsearch_offers_no_unload() {
    let config = Config {
        providers: vec![provider(
            "bs",
            ProviderKind::Breadsearch,
            "http://127.0.0.1:11434",
            Some("unit:breadmill.service"),
            true,
        )],
        ..Config::default()
    };
    let (registry, notes) = AdapterRegistry::from_config(&config);
    assert!(
        registry.is_empty(),
        "a non-socket endpoint attaches nothing"
    );
    assert!(notes.iter().any(|note| note.contains("breadsearch:")));

    let socket = std::env::temp_dir()
        .join(format!(
            "breadram-matrix-missing-{}.sock",
            std::process::id()
        ))
        .to_string_lossy()
        .into_owned();
    let url = format!("breadsearch:{socket}");
    let config = Config {
        providers: vec![provider(
            "bs",
            ProviderKind::Breadsearch,
            &url,
            Some("unit:breadmill.service"),
            true,
        )],
        ..Config::default()
    };
    let (registry, _) = AdapterRegistry::from_config(&config);
    let workload = workload("unit:breadmill.service");
    let notes = registry.refresh_sockets(&UnixSocketRunner, 1_000);
    assert!(!notes.is_empty(), "the unreachable socket is reported");
    assert_eq!(
        registry.activity(&workload),
        breadram_core::policy::ActivityEvidence::Unknown
    );
    assert!(registry
        .operation(ActionKind::UnloadIdleModel, &workload)
        .is_none());
}

/// Transport and auth failures clear every HTTP adapter the same way: a
/// good reading that gave an inventory and an operation is gone after a
/// denied or failed answer, and nothing is left current to act on.
#[test]
fn transport_and_auth_failures_clear_every_http_adapter() {
    // Ollama: a loaded model with separate host and device figures.
    let ollama = OllamaAdapter::new("ollama", "http://127.0.0.1:11434", "unit:ollama.service")
        .with_tracking(TrackingCompleteness::Complete, 0)
        .with_reference_time(FIXED_NOW_MS)
        .with_capabilities(caps(&[
            AdapterCapability::Discovery,
            AdapterCapability::Inventory,
            AdapterCapability::Activity,
            AdapterCapability::UnloadModel,
        ]));
    observe_by_suffix(&ollama, 1_000, |url| {
        if url.ends_with("/api/ps") {
            (
                200,
                format!(
                    r#"{{"models":[{{"name":"{MODEL}","size":{total},"size_vram":{vram},"expires_at":"2026-10-11T16:00:00Z"}}]}}"#,
                    total = 4 * GIB,
                    vram = 3 * GIB
                ),
            )
        } else {
            (200, r#"{"version":"0.12.6"}"#.to_string())
        }
    });
    let ollama_scope = workload("unit:ollama.service");
    let inventory = ollama.inventory();
    assert_eq!(inventory.len(), 1);
    assert_eq!(
        inventory[0].host_ram_bytes,
        Some(GIB),
        "host share is separate"
    );
    assert_eq!(
        inventory[0].device_ram_bytes,
        Some(3 * GIB),
        "device share is separate"
    );
    assert!(ollama
        .operation(ActionKind::UnloadIdleModel, &ollama_scope)
        .is_some());
    observe_by_suffix(&ollama, 2_000, |_| (401, "{}".to_string()));
    assert!(!ollama.inventory_is_current());
    assert!(ollama.inventory().is_empty());
    assert!(ollama
        .operation(ActionKind::UnloadIdleModel, &ollama_scope)
        .is_none());

    // llama.cpp: a loaded router model, with memory honestly unknown.
    let llama = LlamaCppAdapter::new("llama", "http://127.0.0.1:8080", "unit:llama.service")
        .with_capabilities(caps(&[
            AdapterCapability::Discovery,
            AdapterCapability::Inventory,
            AdapterCapability::Activity,
            AdapterCapability::UnloadModel,
        ]));
    observe_by_suffix(&llama, 1_000, |url| {
        if url.ends_with("/models") {
            (
                200,
                r#"{"data":[{"id":"m1","status":{"value":"loaded"}}]}"#.to_string(),
            )
        } else {
            (200, r#"{"status":"ok"}"#.to_string())
        }
    });
    let llama_scope = workload("unit:llama.service");
    let inventory = llama.inventory();
    assert_eq!(inventory.len(), 1);
    assert_eq!(
        inventory[0].host_ram_bytes, None,
        "unmeasured stays unknown"
    );
    assert_eq!(inventory[0].device_ram_bytes, None);
    assert!(llama
        .operation(ActionKind::UnloadIdleModel, &llama_scope)
        .is_some());
    observe_by_suffix(&llama, 2_000, |_| (500, "{}".to_string()));
    assert!(!llama.inventory_is_current());
    assert!(llama.inventory().is_empty());
    assert!(llama
        .operation(ActionKind::UnloadIdleModel, &llama_scope)
        .is_none());

    // vLLM: an awake backend with drained leases, then a denied reading.
    let vllm = VllmAdapter::new("vllm", "http://127.0.0.1:8000", "unit:vllm.service")
        .with_capabilities(caps(&[
            AdapterCapability::Discovery,
            AdapterCapability::Activity,
            AdapterCapability::SleepModel,
            AdapterCapability::WakeModel,
        ]));
    observe_by_suffix(&vllm, 1_000, |_| {
        (200, r#"{"is_sleeping":false}"#.to_string())
    });
    let admission = vllm.admit(RequestMeta::new("client"), 1_000);
    vllm.finish(admission.lease(), 2_000);
    let vllm_scope = workload("unit:vllm.service");
    assert!(vllm
        .operation(ActionKind::SleepModel, &vllm_scope)
        .is_some());
    observe_by_suffix(&vllm, 3_000, |_| (403, "{}".to_string()));
    assert!(!vllm.may_serve_inference());
    assert!(vllm
        .operation(ActionKind::SleepModel, &vllm_scope)
        .is_none());
    assert!(vllm.last_error().is_some());
}

/// Provider restarts and changing models replace the reading wholesale: the
/// previous model's inventory never survives into the next observation,
/// and for vLLM a sleep seen after service discards serving rights until
/// the ordered wake verifies again.
#[test]
fn restarts_and_changing_models_replace_the_reading() {
    // llama.cpp: two loaded models become one unloaded after a restart.
    let llama = LlamaCppAdapter::new("llama", "http://127.0.0.1:8080", "unit:llama.service")
        .with_capabilities(caps(&[
            AdapterCapability::Discovery,
            AdapterCapability::Inventory,
            AdapterCapability::Activity,
            AdapterCapability::UnloadModel,
        ]));
    let models = |body: &str| {
        observe_by_suffix(&llama, 1_000, |url| {
            if url.ends_with("/models") && !url.ends_with("/props") {
                (200, body.to_string())
            } else {
                (200, r#"{"status":"ok"}"#.to_string())
            }
        });
    };
    models(
        r#"{"data":[{"id":"a","status":{"value":"loaded"}},{"id":"b","status":{"value":"loaded"}}]}"#,
    );
    let names: Vec<String> = llama.inventory().iter().map(|r| r.name.clone()).collect();
    assert_eq!(names, vec!["a".to_string(), "b".to_string()]);
    models(r#"{"data":[{"id":"b","status":{"value":"unloaded"}}]}"#);
    let inventory = llama.inventory();
    assert_eq!(inventory.len(), 1);
    assert_eq!(inventory[0].name, "b");
    assert!(inventory[0].idle);
    assert!(llama
        .operation(ActionKind::UnloadIdleModel, &workload("unit:llama.service"))
        .is_none());

    // Ollama: the resident model changes underneath the adapter.
    let ollama = OllamaAdapter::new("ollama", "http://127.0.0.1:11434", "unit:ollama.service")
        .with_tracking(TrackingCompleteness::Complete, 0)
        .with_reference_time(FIXED_NOW_MS)
        .with_capabilities(caps(&[
            AdapterCapability::Discovery,
            AdapterCapability::Inventory,
            AdapterCapability::Activity,
            AdapterCapability::UnloadModel,
        ]));
    let ps = |name: &str| {
        observe_by_suffix(&ollama, 1_000, |url| {
            if url.ends_with("/api/ps") {
                (
                    200,
                    format!(
                        r#"{{"models":[{{"name":"{name}","size":1073741824,"size_vram":0,"expires_at":"2026-10-11T16:00:00Z"}}]}}"#
                    ),
                )
            } else {
                (200, r#"{"version":"0.12.6"}"#.to_string())
            }
        });
    };
    ps("first:model");
    assert_eq!(ollama.inventory()[0].name, "first:model");
    ps("second:model");
    let inventory = ollama.inventory();
    assert_eq!(inventory.len(), 1);
    assert_eq!(inventory[0].name, "second:model");

    // vLLM: asleep after service means no serving until a verified wake,
    // even when the next reading is awake again without one.
    let vllm = VllmAdapter::new("vllm", "http://127.0.0.1:8000", "unit:vllm.service")
        .with_capabilities(caps(&[
            AdapterCapability::Discovery,
            AdapterCapability::Activity,
            AdapterCapability::SleepModel,
            AdapterCapability::WakeModel,
        ]));
    observe_by_suffix(&vllm, 1_000, |_| {
        (200, r#"{"is_sleeping":false}"#.to_string())
    });
    assert!(vllm.may_serve_inference());
    observe_by_suffix(&vllm, 2_000, |_| {
        (200, r#"{"is_sleeping":true}"#.to_string())
    });
    assert!(!vllm.may_serve_inference());
    observe_by_suffix(&vllm, 3_000, |_| {
        (200, r#"{"is_sleeping":false}"#.to_string())
    });
    assert!(
        !vllm.may_serve_inference(),
        "awake again is not restored: the ordered wake never ran"
    );
}

/// An administration surface that does not exist offers no control: a
/// single-model llama.cpp server answers 404 for the router list, and no
/// unload is ever offered against it, automation or not.
#[test]
fn an_absent_administration_surface_offers_no_control() {
    let llama = LlamaCppAdapter::new("llama", "http://127.0.0.1:8080", "unit:llama.service")
        .with_capabilities(caps(&[
            AdapterCapability::Discovery,
            AdapterCapability::Inventory,
            AdapterCapability::Activity,
            AdapterCapability::UnloadModel,
        ]));
    observe_by_suffix(&llama, 1_000, |url| {
        if url.ends_with("/props") {
            (
                200,
                r#"{"is_sleeping":false,"model_path":"/models/a.gguf"}"#.to_string(),
            )
        } else if url.ends_with("/models") {
            (404, "{}".to_string())
        } else {
            (200, r#"{"status":"ok"}"#.to_string())
        }
    });
    assert_eq!(
        llama.inventory().len(),
        1,
        "the single model is still inventoried"
    );
    assert!(llama
        .operation(ActionKind::UnloadIdleModel, &workload("unit:llama.service"))
        .is_none());
}

/// Release then serve again (Ollama row): the model data survives the
/// release (same listing, same sizes), the reload path is the provider's
/// own, and a subsequent inference-shaped request succeeds afterwards.
#[test]
fn release_then_serve_again_per_provider() {
    // Ollama, over a real loopback socket against the shared fake: unload
    // through the documented generate call, confirm by listing, demand
    // reload on the next request, then a normal generate succeeds.
    let fake = FakeProvider::start(true);
    let scope = "unit:ollama.service";
    let adapter = OllamaAdapter::new("ollama", &fake.endpoint, scope)
        .with_tracking(TrackingCompleteness::Complete, 0)
        .with_reference_time(FIXED_NOW_MS)
        .with_capabilities(caps(&[
            AdapterCapability::Discovery,
            AdapterCapability::Inventory,
            AdapterCapability::Activity,
            AdapterCapability::UnloadModel,
        ]));
    let mut registry = AdapterRegistry::new();
    registry.register(Box::new(adapter));
    let transport = HttpTransport::default();
    let clock = SystemClock::new();
    refresh_adapters(
        &registry,
        &transport,
        &NoSleep,
        &clock,
        CircuitConfig::default(),
    );
    let workload = workload(scope);
    let inventory = registry.owners(&workload)[0].inventory();
    assert_eq!(inventory.len(), 1);
    assert_eq!(inventory[0].host_ram_bytes, Some(MODEL_HOST_BYTES));
    assert_eq!(inventory[0].device_ram_bytes, Some(MODEL_VRAM_BYTES));

    let operation = registry
        .operation(ActionKind::UnloadIdleModel, &workload)
        .expect("a loaded idle model can be released");
    let response = transport
        .send_operation(&operation.request, 5_000)
        .expect("the fake answers the unload");
    assert_eq!(response.status, 200);

    let client = ProbeClient::new(
        &transport,
        &NoSleep,
        &clock,
        CircuitConfig::default(),
        vec![fake.endpoint.clone()],
    );
    let confirmation = client
        .probe(&operation.confirmation.request)
        .expect("the confirmation probe answers");
    assert!(
        operation.confirmation.confirms(&confirmation.body),
        "the released model no longer lists: {}",
        confirmation.body
    );
    registry.observe(
        &[ProbeOutcome {
            request: operation.confirmation.request.clone(),
            result: Ok(confirmation),
        }],
        2_000,
    );
    let owner = registry.owners(&workload)[0];
    assert!(owner.inventory().is_empty());
    assert!(
        owner.inventory_is_current(),
        "an empty fresh listing is a measured zero"
    );

    // Demand reload: the next inference request reloads the model in the
    // provider, which the fake models by the resident flag returning.
    *fake.state.loaded.lock().expect("not poisoned") = true;
    refresh_adapters(
        &registry,
        &transport,
        &NoSleep,
        &clock,
        CircuitConfig::default(),
    );
    let inventory = registry.owners(&workload)[0].inventory();
    assert_eq!(inventory.len(), 1, "the same model is resident again");
    assert_eq!(
        inventory[0].host_ram_bytes.unwrap() + inventory[0].device_ram_bytes.unwrap(),
        MODEL_HOST_BYTES + MODEL_VRAM_BYTES,
        "model data survived: same sizes after reload"
    );
    let inference = breadram_core::adapter::OperationRequest::post(
        format!("{}/api/generate", fake.endpoint),
        format!(r#"{{"model":"{MODEL}","prompt":"ping"}}"#),
    );
    let response = transport
        .send_operation(&inference, 5_000)
        .expect("inference after release answers");
    assert_eq!(response.status, 200);
    let bodies = fake.bodies();
    assert!(
        bodies.iter().any(|body| body.contains("\"keep_alive\":0")),
        "the unload went out on the wire: {bodies:?}"
    );
    assert!(
        bodies.iter().any(|body| body.contains("\"ping\"")),
        "the later inference went out too: {bodies:?}"
    );
    drop(fake);
}

/// Release then serve again (llama.cpp and vLLM rows, scripted): the
/// router's own demand reload and the vLLM ordered wake both return the
/// backend to a serving state with its model listing intact. The real
/// llama.cpp cycle was verified against a live server for RAM-13; the
/// vLLM cycle's executor-level version is in the RAM-14 suite.
#[test]
fn release_then_serve_again_llamacpp_and_vllm() {
    // llama.cpp router: unload confirmed by the model's own status, then
    // the router reloads it on demand and an unload can be offered again.
    let llama = LlamaCppAdapter::new("llama", "http://127.0.0.1:8080", "unit:llama.service")
        .with_capabilities(caps(&[
            AdapterCapability::Discovery,
            AdapterCapability::Inventory,
            AdapterCapability::Activity,
            AdapterCapability::UnloadModel,
        ]));
    let scope = workload("unit:llama.service");
    let show = |status: &str, at_ms: u64| {
        observe_by_suffix(&llama, at_ms, |url| {
            if url.ends_with("/models") && !url.ends_with("/props") {
                (
                    200,
                    format!(r#"{{"data":[{{"id":"m1","status":{{"value":"{status}"}}}}]}}"#),
                )
            } else {
                (200, r#"{"status":"ok"}"#.to_string())
            }
        });
    };
    show("loaded", 1_000);
    let operation = llama
        .operation(ActionKind::UnloadIdleModel, &scope)
        .expect("a loaded router model can be unloaded");
    assert!(operation
        .confirmation
        .confirms(r#"{"data":[{"id":"m1","status":{"value":"unloaded"}}]}"#));
    assert!(!operation
        .confirmation
        .confirms(r#"{"data":[{"id":"m1","status":{"value":"loaded"}}]}"#));
    show("unloaded", 2_000);
    assert!(llama.inventory()[0].idle);
    assert!(llama
        .operation(ActionKind::UnloadIdleModel, &scope)
        .is_none());
    show("loaded", 3_000);
    assert_eq!(llama.inventory().len(), 1, "the same model serves again");
    assert!(!llama.inventory()[0].idle);
    assert!(llama
        .operation(ActionKind::UnloadIdleModel, &scope)
        .is_some());

    // vLLM: sleep, then the ordered wake, and serving only at the end.
    let vllm = VllmAdapter::new("vllm", "http://127.0.0.1:8000", "unit:vllm.service")
        .with_capabilities(caps(&[
            AdapterCapability::Discovery,
            AdapterCapability::Activity,
            AdapterCapability::SleepModel,
            AdapterCapability::WakeModel,
        ]));
    let scope = workload("unit:vllm.service");
    observe_by_suffix(&vllm, 1_000, |_| {
        (200, r#"{"is_sleeping":false}"#.to_string())
    });
    let admission = vllm.admit(RequestMeta::new("client"), 1_000);
    vllm.finish(admission.lease(), 2_000);
    assert!(vllm.operation(ActionKind::SleepModel, &scope).is_some());
    observe_by_suffix(&vllm, 3_000, |_| {
        (200, r#"{"is_sleeping":true}"#.to_string())
    });
    assert!(!vllm.may_serve_inference());
    let steps = vllm.wake_operations(&scope);
    assert_eq!(steps.len(), 3);
    for (index, _) in steps.iter().enumerate() {
        vllm.note_wake_step(index, true);
        assert!(
            !vllm.may_serve_inference(),
            "step {index} alone must not serve"
        );
    }
    observe_by_suffix(&vllm, 4_000, |_| {
        (200, r#"{"is_sleeping":false}"#.to_string())
    });
    assert!(
        vllm.may_serve_inference(),
        "only the completed restore serves again"
    );
}

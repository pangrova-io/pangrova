use super::*;
use meta_protocol::command_model::InstantValue;
use prost::Message;
use tonic::Code;

fn worker() -> WorkerIdentity {
    WorkerIdentity {
        worker_id: "worker-A".into(),
        admission_domain_id: "00000000-0000-0000-0000-000000000001".into(),
        incarnation_id: "00000000-0000-0000-0000-000000000002".into(),
    }
}

fn capabilities() -> WorkerRegistration {
    WorkerRegistration {
        identity: worker(),
        host: "worker.example".into(),
        http_port: 8090,
        transport_port: 8091,
        result_port: 0,
        copy_tls_port: 8092,
        protocol_version: 2,
        rack_id: None,
        data_locality: vec!["zone-A".into()],
        capability_inventory: vec![8, 2],
        shuffle: Some(WorkerShuffle::Remote("shuffle-a".into())),
        cdc_ingest_supported: false,
        stage: Some(StagePreparation {
            mode: StageMode::ExactVersioned,
            backend_scope: [3; 32],
            max_source_bytes: 4096,
            allowed_mime_types: vec!["image/jpeg".into()],
        }),
    }
}

fn assert_invalid<T>(r: Result<T, Status>) {
    assert_eq!(
        r.err().expect("invalid wire value was accepted").code(),
        Code::InvalidArgument
    );
}

#[test]
fn selected_worker_fence_roundtrips_all_identity_fields_and_requires_both_counters() {
    let expected = WorkerFence {
        identity: worker(),
        generation: 12,
        token: 77,
    };
    let encoded = wire_fence(expected.clone()).encode_to_vec();
    let selected = wire::WorkerProcessFence::decode(encoded.as_slice()).unwrap();
    assert_eq!(fence(selected.clone()).unwrap(), expected);
    let mut missing = selected.clone();
    missing.generation = None;
    assert_invalid(fence(missing));
    let mut zero = selected.clone();
    zero.fencing_token = Some(0);
    assert_invalid(fence(zero));
    let mut wrong = selected;
    wrong.identity.as_mut().unwrap().incarnation_id = "unknown".into();
    assert_invalid(fence(wrong));
}

#[test]
fn registration_wire_roundtrip_preserves_disabled_endpoints_and_capabilities() {
    let mut original = capabilities();
    original.stage = None;
    original.copy_tls_port = 0;
    let encoded = encode_registration(original.clone()).encode_to_vec();
    let decoded = wire::WorkerRegistration::decode(encoded.as_slice()).unwrap();
    assert_eq!(
        (decoded.result_port, decoded.copy_tls_port),
        (Some(0), Some(0))
    );
    assert_eq!(decoded.cdc_ingest_supported, Some(false));
    assert!(decode_registration(decoded).unwrap() == original);
}

#[test]
fn explicit_zero_is_not_a_substitute_for_a_missing_field_or_an_overflow() {
    let mut original = capabilities();
    original.stage = None;
    original.copy_tls_port = 0;
    let valid = encode_registration(original);
    let mut missing_result = valid.clone();
    missing_result.result_port = None;
    assert_invalid(decode_registration(missing_result));
    let mut missing_copy = valid.clone();
    missing_copy.copy_tls_port = None;
    assert_invalid(decode_registration(missing_copy));
    let mut missing_cdc = valid.clone();
    missing_cdc.cdc_ingest_supported = None;
    assert_invalid(decode_registration(missing_cdc));
    let mut highest = valid;
    highest.result_port = Some(u32::from(u16::MAX));
    assert_eq!(
        decode_registration(highest.clone()).unwrap().result_port,
        u16::MAX
    );
    highest.result_port = Some(u32::from(u16::MAX) + 1);
    assert_invalid(decode_registration(highest));
}

#[test]
fn unknown_modes_and_mismatched_shuffle_fields_are_not_defaulted() {
    let original = encode_registration(capabilities());
    let mut unknown_stage = original.clone();
    unknown_stage.stage.as_mut().unwrap().mode = i32::MAX;
    assert_invalid(decode_registration(unknown_stage));
    let mut unknown_shuffle = original.clone();
    unknown_shuffle.shuffle.as_mut().unwrap().mode = i32::MAX;
    assert_invalid(decode_registration(unknown_shuffle));
    let mut missing_remote_provider = original.clone();
    missing_remote_provider.shuffle.as_mut().unwrap().provider = None;
    assert_invalid(decode_registration(missing_remote_provider));
    let mut unexpected_provider = original;
    unexpected_provider.shuffle.as_mut().unwrap().mode =
        wire::worker_shuffle_deployment::Mode::Local as i32;
    assert_invalid(decode_registration(unexpected_provider));
}

#[test]
fn original_register_bytes_decode_to_the_same_intent_and_digest() {
    let route = MetaScopeRoute {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: b"group".to_vec(),
        scope_id: WORKER_REGISTRY_SCOPE.to_vec(),
        owner_epoch: 1,
        directory_revision: 2,
        authority_epoch: 3,
    };
    let original = capabilities();
    let intent = WorkerIntent {
        scope_id: route.scope_id.clone(),
        operation_id: b"register-op".to_vec(),
        identity: original.identity.clone(),
        action: WorkerAction::Register {
            mode: RegisterMode::Initial,
            expected: None,
            registration: original.clone(),
            lease_millis: 10_000,
        },
        absolute_deadline: InstantValue {
            epoch_second: 1000,
            nano: 5,
        },
    };
    let digest = intent.digest().unwrap();
    let request = wire::WorkerMutationRequest {
        route: Some(wire_route(route.clone())),
        operation_id: intent.operation_id.clone(),
        intent_sha256: digest.to_vec(),
        absolute_deadline: Some(wire_time(intent.absolute_deadline)),
        action: Some(wire::worker_mutation_request::Action::Register(
            wire::RegisterWorker {
                registration: Some(encode_registration(original)),
                lease_millis: Some(10_000),
            },
        )),
    };
    let bytes = request.encode_to_vec();
    let mut decoded = wire::WorkerMutationRequest::decode(bytes.as_slice()).unwrap();
    let (actual_route, actual_intent, actual_digest) = mutation(decoded.clone()).unwrap();
    assert_eq!(actual_route, route);
    assert_eq!(actual_intent, intent);
    assert_eq!(actual_digest, digest);
    let mut missing_stage_copy = decoded.clone();
    let Some(wire::worker_mutation_request::Action::Register(register)) =
        &mut missing_stage_copy.action
    else {
        panic!("expected the initial register action");
    };
    register.registration.as_mut().unwrap().copy_tls_port = Some(0);
    assert_eq!(
        mutation(missing_stage_copy).unwrap_err().message(),
        "invalid canonical worker intent"
    );
    decoded.operation_id.push(1);
    assert_invalid(mutation(decoded));
}

fn soft_sample() -> wire::WorkerSoftTelemetry {
    wire::WorkerSoftTelemetry {
        memory_pressure: wire::WorkerMemoryPressure::Low as i32,
        cpu_utilization: 0.25,
        in_flight_task_count: 2,
        available_memory_bytes: 4096,
        cached_file_paths: vec!["/cache/a".into()],
        tenant_usage: vec![wire::WorkerTenantUsage {
            tenant_id: "tenant-a".into(),
            memory_bytes: 128,
            active_queries: 1,
        }],
        sample_sequence: 1,
    }
}

#[test]
fn soft_telemetry_wire_roundtrip_and_strict_bounds_rejection() {
    let good = soft_sample();
    let decoded = decode_soft_telemetry(good.clone()).unwrap();
    assert_eq!(encode_soft_telemetry(&decoded).unwrap(), good);
    assert_eq!(decoded.sample_sequence, 1);
    for bad in [
        wire::WorkerSoftTelemetry {
            memory_pressure: 0,
            ..soft_sample()
        },
        wire::WorkerSoftTelemetry {
            memory_pressure: 99,
            ..soft_sample()
        },
        wire::WorkerSoftTelemetry {
            cpu_utilization: f64::NAN,
            ..soft_sample()
        },
        wire::WorkerSoftTelemetry {
            cpu_utilization: f64::INFINITY,
            ..soft_sample()
        },
        wire::WorkerSoftTelemetry {
            cpu_utilization: -0.01,
            ..soft_sample()
        },
        wire::WorkerSoftTelemetry {
            cpu_utilization: 1.01,
            ..soft_sample()
        },
        wire::WorkerSoftTelemetry {
            sample_sequence: 0,
            ..soft_sample()
        },
        wire::WorkerSoftTelemetry {
            in_flight_task_count: i32::MAX as u32 + 1,
            ..soft_sample()
        },
        wire::WorkerSoftTelemetry {
            available_memory_bytes: -1,
            ..soft_sample()
        },
        wire::WorkerSoftTelemetry {
            cached_file_paths: vec!["/x".into(); 257],
            ..soft_sample()
        },
        wire::WorkerSoftTelemetry {
            cached_file_paths: vec![" ".into()],
            ..soft_sample()
        },
        wire::WorkerSoftTelemetry {
            cached_file_paths: vec!["x".repeat(1025)],
            ..soft_sample()
        },
        wire::WorkerSoftTelemetry {
            cached_file_paths: (0..256)
                .map(|i| format!("{i:02}-{}", "x".repeat(180)))
                .collect(),
            ..soft_sample()
        },
        wire::WorkerSoftTelemetry {
            tenant_usage: vec![
                wire::WorkerTenantUsage {
                    tenant_id: "tenant-a".into(),
                    memory_bytes: 0,
                    active_queries: 0,
                };
                257
            ],
            ..soft_sample()
        },
        wire::WorkerSoftTelemetry {
            tenant_usage: vec![
                wire::WorkerTenantUsage {
                    tenant_id: "tenant-a".into(),
                    memory_bytes: 0,
                    active_queries: 0,
                },
                wire::WorkerTenantUsage {
                    tenant_id: "tenant-a".into(),
                    memory_bytes: 0,
                    active_queries: 0,
                },
            ],
            ..soft_sample()
        },
        wire::WorkerSoftTelemetry {
            tenant_usage: vec![wire::WorkerTenantUsage {
                tenant_id: "tenant-a".into(),
                memory_bytes: -1,
                active_queries: 0,
            }],
            ..soft_sample()
        },
        wire::WorkerSoftTelemetry {
            tenant_usage: vec![wire::WorkerTenantUsage {
                tenant_id: "tenant-a".into(),
                memory_bytes: 0,
                active_queries: i32::MAX as u32 + 1,
            }],
            ..soft_sample()
        },
    ] {
        assert_invalid(decode_soft_telemetry(bad));
    }
}

//! Real production `user_listener` qualification of the generated
//! WorkerRegistryService and CoordinatorMembershipService RPC paths over the
//! same signed three-phase root, pinned mTLS and real MetaStateMachine.
//! A test-only MetaBackupProviderService peer speaks the production reverse
//! authority protocol (Preview/Admit/Verify/Read); no registry or membership
//! service is replaced or bypassed.
use super::{
    config::OperatorConfig,
    current_root_authority::CurrentRootAuthority,
    runtime::{self, RootStart},
    system_clock::SystemReadClock,
};
use meta_protocol::{
    bootstrap_model::{RootBootstrapManifest, VerifiedRootBootstrap},
    command_model::InstantValue,
    coordinator_model::{
        CoordinatorFence, CoordinatorIdentity, CoordinatorMembershipAction,
        CoordinatorMembershipIntent, CoordinatorRegistration, COORDINATOR_REGISTRY_SCOPE,
    },
    coordinator_cache_baseline::CoordinatorCacheBaseline,
    root_directory_model::{
        DirectoryBudget, GroupDescriptor, ReplicaNode, RootActorEnrollment, RootActorRole,
        SECURITY_SOURCE_PUBLICATION_SCOPE, ROOT_DIRECTORY_SCOPE,
    },
    root_genesis::{RootGenesisBody, RootGenesisCommand},
    root_scope_model::{RegistryProvisionPolicy, RootScopeSpec, ScopeRecoveryPending},
    rpc as wire,
    execution_owner_model::{ExecutionAction, ExecutionOwnerIntent},
    query_journal_command::{QueryJournalCommand, QueryJournalIntent},
    query_journal_provider::QueryJournalProviderPolicy,
    task_window_model::{
        completion_report_digest, manifest_ref_canonical_bytes, TaskWindowAction,
        TaskWindowAttemptTerminal, TaskWindowCoverage, TaskWindowDrainState, TaskWindowIdentity,
        TaskWindowIntent, TaskWindowOutcome, TaskWindowOwnerFence, TaskWindowScopeFence,
        TaskWindowSinkContract,
    },
    source_acl_model::{AclCell, DirectRoleAssignments, GrantChildren, OriginalGrant, RoleGrants, TenantAuthority, TenantMembership},
    source_bootstrap_import::{
        SourceBootstrapAction, SourceBootstrapCell, SourceBootstrapImportPage,
    },
    source_bootstrap_receipt::SourceBootstrapEvidence,
    source_input_frame::FrameProviderPolicy,
    source_qualification_model::{
        InstallCatalogConfigQualification, SignedOriginalReleaseRole,
    },
    source_scope_policy::{
        CatalogConfigProviderPolicy, InitialSourceAuthority, InitialSourceRoster, SourceScopePolicy,
    },
    source_sql_session_model::{SqlSessionCell, SqlTenantRoster},
    state_model::{GroupPlacementIdentity, ReceiptBudget},
    storage_model::PersistedLogId,
    worker_model::{
        RegisterMode, WorkerAction, WorkerFence, WorkerIdentity, WorkerIntent, WorkerRegistration,
        WORKER_REGISTRY_SCOPE,
    },
    immutable_root_ref::{ImmutableObjectRef, ObjectProvider},
    receipt::archive::transfer::ArchiveNamespace,
    watch_model::WatchPosition,
};
use meta_raft::state_machine::{
    read_deadline::ReadDeadline, TrustedReadClock,
};
use crate::qualification::{
    hex, mtls_channel, private, reserve_addrs, shift,
    wire::{from_wire_log, from_wire_route, from_wire_time, wire_log, wire_route, wire_time},
    AdvancingClock, Fixture,
};
use crate::pki::{self, issue_cert as cert, sign_ed25519, signer_key};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        atomic::Ordering,
        Arc, Mutex,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::mpsc;
use tokio::net::TcpListener;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity, Server, ServerTlsConfig},
    Request, Response, Status, Code,
};

const CLUSTER: &[u8] = b"registry-membership-qualification";
const GROUP: &[u8] = b"root";
const FEATURES: u64 = 1 | 2 | 4 | 8 | 32 | 64 | 128 | 256 | 512 | 1024 | 2048;
const DOMAIN: &str = "00000000-0000-0000-0000-000000000001";

fn config(
    root: &Path,
    peer: SocketAddr,
    user: SocketAddr,
    provider: SocketAddr,
    provider_cert: [u8; 32],
) -> OperatorConfig {
    let mut j = super::config_model::tests::fixture();
    let work = root.join("node-root");
    j["storage_root"] = serde_json::json!(work);
    j["cluster_incarnation_hex"] = serde_json::json!(hex(CLUSTER));
    j["peer_bind"] = serde_json::json!(peer.to_string());
    j["tls"] = serde_json::json!({
        "ca_pem": root.join("ca.pem"),
        "certificate_pem": root.join("peer-0.pem"),
        "private_key_pem": root.join("peer-0.key")
    });
    j["authority"]["user_listener"]["bind"] = serde_json::json!(user.to_string());
    j["authority"]["user_listener"]["tls"] = serde_json::json!({
        "ca_pem": root.join("ca.pem"),
        "certificate_pem": root.join("user-0.pem"),
        "private_key_pem": root.join("user-0.key")
    });
    j["authority"]["user_listener"]["requests"] = serde_json::json!(32);
    j["authority"]["user_listener"]["per_connection"] = serde_json::json!(16);
    j["authority"]["user_listener"]["admin_requests"] = serde_json::json!(16);
    j["authority"]["user_listener"]["provider_control_requests"] = serde_json::json!(2);
    j["authority"]["user_listener"]["admission"] = serde_json::json!({
        "max_connections": 16,
        "worker_list_sessions": 4,
        "worker_scan_bytes": 8 * 1024 * 1024,
        "catalog_sessions": 2,
        "catalog_capture_records": 512,
        "catalog_capture_bytes": 8 * 1024 * 1024,
        "catalog_total_bytes": 100663296u64,
        "catalog_workflow_millis": 60000,
        "source_requests": 8,
        "source_bootstrap_requests": 2,
        "group_provision_requests": 2,
        "query_journal_requests": 4,
        "task_window_requests": 4
    });
    j["authority"]["backup_provider"] = serde_json::json!({
        "https_uri": format!("https://{provider}"),
        "dns_name": "127.0.0.1",
        "certificate_sha256_hex": hex(&provider_cert),
        "ca_pem": root.join("ca.pem"),
        "admin_certificate_pem": root.join("admin.pem"),
        "admin_private_key_pem": root.join("admin.key"),
        "max_captured_witness_bytes": 269485865u64,
        "captured_witness_spool_bytes": 1094851748u64,
        "captured_witness_scope_bytes": 1094851748u64
    });
    j["groups"][0]["group_id_hex"] = serde_json::json!(hex(GROUP));
    j["groups"][0]["node_id"] = serde_json::json!(0);
    j["groups"][0]["raft"]["max_payload_entries"] = serde_json::json!(1);
    j["groups"][0]["raft"]["max_append_entries"] = serde_json::json!(1);
    j["groups"][0]["raft"]["api_batch_capacity"] = serde_json::json!(1);
    j["groups"][0]["raft"]["heartbeat_ms"] = serde_json::json!(5);
    j["groups"][0]["raft"]["heartbeat_min_ms"] = serde_json::json!(1);
    j["host"]["max_groups"] = serde_json::json!(2);
    j["host"]["blocking_workers"] = serde_json::json!(8);
    j["host"]["peer_requests"] = serde_json::json!(16);
    j["host"]["max_per_connection"] = serde_json::json!(8);
    j["host"]["max_raft_queue_slots"] = serde_json::json!(256);
    j["host"]["max_buffered_payload_bytes"] = serde_json::json!(8u64 * 1024 * 1024 * 1024);
    j["host"]["recovery_operation_ms"] = serde_json::json!(140000);
    j["host"]["ack_persistence_ms"] = serde_json::json!(5000);
    let st = &mut j["groups"][0]["storage"];
    st["supported_features"] = serde_json::json!(FEATURES);
    st["batch_entries"] = serde_json::json!(4096);
    st["batch_key_bytes"] = serde_json::json!(32768);
    st["batch_value_bytes"] = serde_json::json!(16u64 * 1024 * 1024);
    st["batch_total_bytes"] = serde_json::json!(512u64 * 1024 * 1024);
    st["log_entries"] = serde_json::json!(512);
    st["log_bytes"] = serde_json::json!(128u64 * 1024 * 1024);
    st["log_page_entries"] = serde_json::json!(4);
    st["log_page_bytes"] = serde_json::json!(16u64 * 1024 * 1024);
    st["max_entry_payload_bytes"] = serde_json::json!(4_750_000u64);
    st["max_command_bytes"] = serde_json::json!(4_700_000u64);
    st["max_live_index"] = serde_json::json!(8192);
    st["apply"]["max_anchors"] = serde_json::json!(16);
    st["apply"]["max_receipt_bytes"] = serde_json::json!(262144);
    st["apply"]["scan_records"] = serde_json::json!(512);
    st["apply"]["scan_bytes"] = serde_json::json!(8u64 * 1024 * 1024);
    st["snapshot"]["max_manifest_bytes"] = serde_json::json!(131072);
    st["snapshot"]["max_records"] = serde_json::json!(2048);
    st["snapshot"]["max_stream_bytes"] = serde_json::json!(64u64 * 1024 * 1024);
    st["snapshot"]["max_key_bytes"] = serde_json::json!(16384);
    st["snapshot"]["max_value_bytes"] = serde_json::json!(5u64 * 1024 * 1024);
    st["artifact"]["stage_records"] = serde_json::json!(64);
    st["artifact"]["stage_bytes"] = serde_json::json!(16u64 * 1024 * 1024);
    st["artifact"]["artifact_files"] = serde_json::json!(64);
    st["artifact"]["artifact_bytes"] = serde_json::json!(256u64 * 1024 * 1024);
    st["artifact"]["max_inactive_records"] = serde_json::json!(2048);
    st["artifact"]["max_inactive_bytes"] = serde_json::json!(128u64 * 1024 * 1024);
    st["artifact"]["gc_records"] = serde_json::json!(64);
    st["artifact"]["gc_bytes"] = serde_json::json!(16u64 * 1024 * 1024);
    st["artifact"]["uniqueness_records"] = serde_json::json!(2048);
    st["artifact"]["uniqueness_bytes"] = serde_json::json!(128u64 * 1024 * 1024);
    OperatorConfig::parse(&serde_json::to_vec(&j).unwrap()).unwrap()
}

fn wire_fence(f: &CoordinatorFence) -> wire::CoordinatorProcessFence {
    wire::CoordinatorProcessFence {
        identity: Some(wire::CoordinatorProcessIdentity {
            coordinator_id: f.identity.coordinator_id.clone(),
            incarnation: f.identity.incarnation.clone(),
        }),
        generation: Some(f.generation),
        token: Some(f.token),
    }
}

fn fence_from_wire(f: &wire::CoordinatorProcessFence) -> CoordinatorFence {
    let identity = f.identity.as_ref().unwrap();
    CoordinatorFence {
        identity: CoordinatorIdentity {
            coordinator_id: identity.coordinator_id.clone(),
            incarnation: identity.incarnation.clone(),
        },
        generation: f.generation.unwrap(),
        token: f.token.unwrap(),
    }
}

fn inventory() -> Vec<u8> {
    let hex = include_str!("../../meta-raft/src/state_machine/worker_state_native_qualification/fixture_inventory.hex").trim();
    hex.as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

fn worker_registration(identity: &WorkerIdentity) -> WorkerRegistration {
    WorkerRegistration {
        identity: identity.clone(),
        host: "worker.example".into(),
        http_port: 8090,
        transport_port: 8091,
        protocol_version: 2,
        rack_id: None,
        data_locality: vec![],
        result_port: 0,
        capability_inventory: inventory(),
        copy_tls_port: 0,
        shuffle: None,
        cdc_ingest_supported: false,
        stage: None,
    }
}

fn wire_registration(identity: &WorkerIdentity) -> wire::WorkerRegistration {
    wire::WorkerRegistration {
        identity: Some(wire::WorkerProcessIdentity {
            worker_id: identity.worker_id.clone(),
            admission_domain_id: identity.admission_domain_id.clone(),
            incarnation_id: identity.incarnation_id.clone(),
        }),
        host: "worker.example".into(),
        http_port: Some(8090),
        transport_port: Some(8091),
        result_port: Some(0),
        copy_tls_port: Some(0),
        protocol_version: Some(2),
        rack_id: None,
        data_locality: vec![],
        capability_inventory: inventory(),
        shuffle: None,
        cdc_ingest_supported: Some(false),
        stage: None,
    }
}

fn wire_worker_fence(f: &WorkerFence) -> wire::WorkerProcessFence {
    wire::WorkerProcessFence {
        identity: Some(wire::WorkerProcessIdentity {
            worker_id: f.identity.worker_id.clone(),
            admission_domain_id: f.identity.admission_domain_id.clone(),
            incarnation_id: f.identity.incarnation_id.clone(),
        }),
        generation: Some(f.generation),
        fencing_token: Some(f.token),
    }
}
fn wire_soft_sample(sequence: u64, available_memory_bytes: i64) -> wire::WorkerSoftTelemetry {
    wire::WorkerSoftTelemetry {
        memory_pressure: wire::WorkerMemoryPressure::Low as i32,
        cpu_utilization: 0.25,
        in_flight_task_count: 2,
        available_memory_bytes,
        cached_file_paths: vec!["/cache/a".into()],
        tenant_usage: vec![wire::WorkerTenantUsage {
            tenant_id: "tenant-a".into(),
            memory_bytes: 128,
            active_queries: 1,
        }],
        sample_sequence: sequence,
    }
}
async fn worker_report_soft(
    client: &mut WorkerClient,
    route: &meta_protocol::command_model::MetaScopeRoute,
    expected: &WorkerFence,
    sample: wire::WorkerSoftTelemetry,
    absolute_deadline: InstantValue,
) -> wire::ReportWorkerSoftTelemetryResponse {
    client
        .report_worker_soft_telemetry(wire::ReportWorkerSoftTelemetryRequest {
            route: Some(wire_route(route)),
            expected: Some(wire_worker_fence(expected)),
            absolute_deadline: Some(wire_time(absolute_deadline)),
            sample: Some(sample),
        })
        .await
        .unwrap()
        .into_inner()
}
fn report_accepted(response: &wire::ReportWorkerSoftTelemetryResponse) -> bool {
    matches!(
        response.result,
        Some(wire::report_worker_soft_telemetry_response::Result::Accepted(_))
    )
}
fn report_reason(response: &wire::ReportWorkerSoftTelemetryResponse) -> i32 {
    match &response.result {
        Some(wire::report_worker_soft_telemetry_response::Result::Unavailable(u)) => u.reason,
        other => panic!("expected Worker telemetry unavailable: {other:?}"),
    }
}
async fn worker_read_soft(
    client: &mut WorkerClient,
    route: &meta_protocol::command_model::MetaScopeRoute,
    worker_id: &str,
    absolute_deadline: InstantValue,
) -> wire::ReadWorkerSoftTelemetryResponse {
    client
        .read_worker_soft_telemetry(wire::ReadWorkerSoftTelemetryRequest {
            route: Some(wire_route(route)),
            worker_id: worker_id.into(),
            absolute_deadline: Some(wire_time(absolute_deadline)),
        })
        .await
        .unwrap()
        .into_inner()
}
/// Use isolated clocks for direct calls against the very same running group.
/// First trace a successful read, then change only the publication sample.
/// This avoids hard-coding how many times each ReadIndex reads the clock.
async fn worker_publication_boundaries(
    group: &meta_raft::node::RunningGroup,
    route: &meta_protocol::command_model::MetaScopeRoute,
    fence: &WorkerFence,
    worker: [u8; 32],
    coordinator: [u8; 32],
    start: InstantValue,
) {
    use meta_raft::state_machine::{
        ReadFailure, WorkerListLimits, WorkerListRequest, WorkerPointAuthorization,
        WorkerPointRequest, ReadPublication, WorkerReadRevision, WorkerWatchRequest,
    };
    use std::sync::atomic::AtomicU32;

    struct TraceClock {
        start: InstantValue,
        count: AtomicU32,
        last: Option<(u32, InstantValue)>,
    }
    impl TraceClock {
        fn change_last(&self, value: InstantValue) -> Arc<Self> {
            let n = self.count.load(Ordering::Acquire);
            assert!(n > 1);
            Arc::new(Self { start: self.start, count: AtomicU32::new(0), last: Some((n, value)) })
        }
    }
    impl TrustedReadClock for TraceClock {
        fn now(&self) -> std::io::Result<InstantValue> {
            let n = self.count.fetch_add(1, Ordering::AcqRel) + 1;
            if let Some((i, value)) = self.last {
                if n == i { return Ok(value); }
            }
            Ok(meta_protocol::state_model::plus_millis(self.start, i64::from(n)).unwrap())
        }
    }
    // The service can spend time encoding a response after Raft has returned.
    // Sample each boundary independently without moving the running host's clock.
    fn delivery(
        publication: ReadPublication,
        revision: &WorkerReadRevision,
        clock: &TraceClock,
    ) -> InstantValue {
        let now = clock.now().unwrap();
        assert_eq!(publication.check(&AdvancingClock::new(now)), Ok(()));
        assert_eq!(
            publication.check(&AdvancingClock::new(revision.observed_at)),
            Err(ReadFailure::Unavailable),
        );
        assert_eq!(
            publication.check(&AdvancingClock::new(revision.expires_at)),
            Err(ReadFailure::DeadlineExceeded),
        );
        now
    }
    let trace = || Arc::new(TraceClock { start, count: AtomicU32::new(0), last: None });
    let deadline = || ReadDeadline::start(start, shift(start, 20)).unwrap();
    let id = &fence.identity.worker_id;
    let point = |clock: Arc<TraceClock>| group.read_worker_point(
        group, group,
        WorkerPointRequest { route: route.clone(), worker_id: id.clone(), expected: None, minimum: None },
        worker, deadline(), clock,
    );
    let point_clock = trace();
    let selected = point(point_clock.clone()).await.unwrap();
    assert!(matches!(selected.authorization, WorkerPointAuthorization::WorkerSelf(_)));
    // Equal to the original selection, but earlier than reauthorization.
    assert_eq!(
        point(point_clock.change_last(selected.revision.observed_at)).await.unwrap_err(),
        ReadFailure::Unavailable,
    );
    delivery(selected.publication, &selected.revision, &point_clock);

    let clock = trace();
    let selected = group.read_worker_point(
        group, group,
        WorkerPointRequest {
            route: route.clone(), worker_id: id.clone(), expected: Some(fence.clone()), minimum: None,
        },
        coordinator, deadline(), clock.clone(),
    ).await.unwrap();
    let WorkerPointAuthorization::Coordinator(actor) = selected.authorization else {
        panic!("Coordinator point was not authorized as Coordinator");
    };
    delivery(selected.publication, &selected.revision, &clock);

    // Drain the actual pinned List one member at a time. A later page
    // cannot reuse the first page's authorization or widen the List cut.
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let open = |clock: Arc<dyn TrustedReadClock>| group.open_worker_list(
        group, group,
        WorkerListRequest {
            route: route.clone(),
            minimum: Some(selected.revision.applied),
            limits: WorkerListLimits {
                max_members: 1, max_response_bytes: 1024 * 1024 - 16 * 1024, scan_bytes: 8 * 1024 * 1024,
            },
        },
        coordinator, deadline(), clock, slots.clone().try_acquire_owned().unwrap(),
    );

    // A canceled request cannot leave a retained handle able to resume
    // a cursor that might already have advanced. Keep that handle alive
    // until the blocking pin owner has actually released its permit.
    struct CancelClock {
        source: Arc<TraceClock>,
        caller: std::sync::OnceLock<std::thread::ThreadId>,
        release: std::sync::Mutex<()>,
    }
    impl TrustedReadClock for CancelClock {
        fn now(&self) -> std::io::Result<InstantValue> {
            if self.caller.get().is_some_and(|id| *id != std::thread::current().id()) {
                drop(self.release.lock().unwrap());
            }
            self.source.now()
        }
    }
    let canceled_clock = Arc::new(CancelClock {
        source: trace(), caller: std::sync::OnceLock::new(), release: std::sync::Mutex::new(()),
    });
    let mut canceled = open(canceled_clock.clone()).await.unwrap();
    {
        // Even a fast voter cannot finish synchronously. At least the pin
        // owner needs a clock sample on its own blocking thread. There is
        // no await or wall-clock sleep while the test holds this gate.
        let _blocked = canceled_clock.release.lock().unwrap();
        canceled_clock.caller.set(std::thread::current().id()).unwrap();
        let mut pending = Box::pin(group.next_worker_list(
            group, group, coordinator, &mut canceled, canceled_clock.clone(),
        ));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(std::future::Future::poll(pending.as_mut(), &mut cx).is_pending());
    }
    let end = canceled.cursor_deadline().monotonic_end();
    drop(tokio::time::timeout_at(end, slots.acquire()).await.unwrap().unwrap());
    assert_eq!(group.next_worker_list(
        group, group, coordinator, &mut canceled, canceled_clock,
    ).await.unwrap_err(), ReadFailure::StaleRoute);

    // Regress only the last sample after the real pin returned page one.
    let probe_clock = trace();
    let mut probe = open(probe_clock.clone()).await.unwrap();
    let page = group.next_worker_list(
        group, group, coordinator, &mut probe, probe_clock.clone(),
    ).await.unwrap();
    assert!(page.page.has_more);
    let rollback_clock = probe_clock.change_last(page.page.revision.observed_at);
    let end = probe.cursor_deadline().monotonic_end();
    drop(probe);
    drop(tokio::time::timeout_at(end, slots.acquire()).await.unwrap().unwrap());
    let mut failed = open(rollback_clock.clone()).await.unwrap();
    assert_eq!(group.next_worker_list(
        group, group, coordinator, &mut failed, rollback_clock.clone(),
    ).await.unwrap_err(), ReadFailure::Unavailable);
    let end = failed.cursor_deadline().monotonic_end();
    drop(tokio::time::timeout_at(end, slots.acquire()).await.unwrap().unwrap());
    assert_eq!(group.next_worker_list(
        group, group, coordinator, &mut failed, rollback_clock,
    ).await.unwrap_err(), ReadFailure::StaleRoute);

    let mut session = open(clock.clone()).await.unwrap();
    assert_eq!(session.identity(), actor);
    let mut previous = None;
    let (cursor, activation_version) = loop {
        let page = group.next_worker_list(
            group, group, coordinator, &mut session, clock.clone(),
        ).await.unwrap();
        let revision = &page.page.revision;
        assert_eq!(revision.expires_at, session.absolute_deadline());
        assert_eq!(page.page.members.len(), 1);
        let published = delivery(page.publication, revision, &clock);
        if let Some(prior) = previous {
            assert_eq!(
                page.publication.check(&AdvancingClock::new(prior)),
                Err(ReadFailure::Unavailable),
            );
        }
        if let Some(cursor) = page.completed_watch {
            assert!(previous.is_some());
            assert!(!page.page.has_more);
            break (cursor, revision.activation_version);
        }
        assert!(page.page.has_more);
        assert_eq!(slots.available_permits(), 0);
        previous = Some(published);
    };
    let end = session.cursor_deadline().monotonic_end();
    drop(session);
    drop(tokio::time::timeout_at(end, slots.acquire()).await.unwrap().unwrap());

    let watch_request = WorkerWatchRequest {
        route: route.clone(), cursor, activation_version, max_events: 128,
        max_bytes: 1024 * 1024 - 16 * 1024,
    };
    let mut stale = watch_request.clone();
    stale.activation_version = activation_version.checked_add(1).unwrap();
    for (request, valid) in [(stale, true), (watch_request.clone(), false)] {
        assert_eq!(group.read_worker_watch(
            group, group, request, coordinator, deadline(), clock.clone(),
            |current| valid && current == &actor,
        ).await.unwrap_err(), ReadFailure::StaleRoute);
    }
    let watch = group.read_worker_watch(
        group, group, watch_request, coordinator, deadline(), clock.clone(), |current| current == &actor,
    ).await.unwrap();
    assert_eq!(watch.actor, actor);
    assert_eq!(watch.deadline.absolute_deadline(), watch.revision.expires_at);
    delivery(watch.publication, &watch.revision, &clock);

    let report = |clock: Arc<TraceClock>| group.report_worker_soft_telemetry(
        group, route.clone(), id.clone(), fence.clone(), worker, deadline(), clock,
    );
    let report_clock = trace();
    let binding = report(report_clock.clone()).await.unwrap();
    let expiry = binding.lease_expires_at;
    assert!(expiry < shift(start, 5));
    assert_eq!(binding.expires_at, expiry);
    assert_eq!(report(report_clock.change_last(expiry)).await.unwrap_err(), ReadFailure::PermissionDenied);

    let read = |clock: Arc<TraceClock>| group.read_worker_soft_telemetry(
        group, group, route.clone(), id.clone(), coordinator, deadline(), clock,
    );
    let read_clock = trace();
    let auth = read(read_clock.clone()).await.unwrap();
    assert_eq!(auth.member.unwrap().lease.fence, *fence);
    assert_eq!(auth.revision.expires_at, expiry);
    assert!(auth.reauthorized_at > auth.revision.observed_at);
    assert_eq!(read(read_clock.change_last(expiry)).await.unwrap_err(), ReadFailure::PermissionDenied);
    assert_eq!(
        read(read_clock.change_last(auth.revision.observed_at)).await.unwrap_err(),
        ReadFailure::Unavailable,
    );
}

fn observation(response: wire::ReadWorkerSoftTelemetryResponse) -> wire::WorkerSoftTelemetryObservation {
    match response.result {
        Some(wire::read_worker_soft_telemetry_response::Result::Observation(o)) => o,
        other => panic!("expected Worker soft telemetry observation: {other:?}"),
    }
}
fn assert_absent(response: wire::ReadWorkerSoftTelemetryResponse, worker_id: &str) {
    match response.result {
        Some(wire::read_worker_soft_telemetry_response::Result::Absent(a)) => {
            assert_eq!(a.worker_id, worker_id);
            assert!(a.cut.is_some());
        }
        other => panic!("expected Worker soft telemetry absence: {other:?}"),
    }
}
fn read_unavailable_reason(response: &wire::ReadWorkerSoftTelemetryResponse) -> i32 {
    match &response.result {
        Some(wire::read_worker_soft_telemetry_response::Result::Unavailable(u)) => u.reason,
        other => panic!("expected Worker telemetry read unavailable: {other:?}"),
    }
}

struct StoredObject {
    bytes: Vec<u8>,
    content_sha256: [u8; 32],
}

#[derive(Clone)]
struct ProviderStub {
    root: PathBuf,
    root_addr: SocketAddr,
    provider_leaf: [u8; 32],
    admin_leaf: [u8; 32],
    clock: Arc<AdvancingClock>,
    objects: Arc<Mutex<HashMap<String, StoredObject>>>,
    authority_channel: Arc<tokio::sync::OnceCell<Channel>>,
}

impl ProviderStub {
    async fn authority(&self) -> Result<wire::meta_backup_operation_authority_service_client::MetaBackupOperationAuthorityServiceClient<Channel>, Status> {
        let tls = ClientTlsConfig::new()
            .domain_name("127.0.0.1")
            .ca_certificate(Certificate::from_pem(
                fs::read(self.root.join("ca.pem")).unwrap(),
            ))
            .identity(Identity::from_pem(
                fs::read(self.root.join("provider.pem")).unwrap(),
                fs::read(self.root.join("provider.key")).unwrap(),
            ));
        let channel = self
            .authority_channel
            .get_or_try_init(|| async {
                Endpoint::from_shared(format!("https://{}", self.root_addr))
                    .unwrap()
                    .tls_config(tls)
                    .unwrap()
                    .connect()
                    .await
                    .map_err(|_| Status::unavailable("provider authority transport"))
            })
            .await?
            .clone();
        Ok(wire::meta_backup_operation_authority_service_client::MetaBackupOperationAuthorityServiceClient::new(channel))
    }

    async fn read_authority(
        &self,
        operation: wire::meta_backup_authority_request::Operation,
        peer_leaf: &[u8; 32],
    ) -> Result<wire::MetaBackupAuthorityObservation, Status> {
        let mut client = self.authority().await?;
        let response = client
            .read_current_backup_authority(wire::MetaBackupAuthorityRequest {
                original_peer_certificate_sha256: peer_leaf.to_vec(),
                operation: Some(operation),
            })
            .await?;
        crate::backup_test::require_observation(response.into_inner())
    }
}


#[tonic::async_trait]
impl wire::meta_backup_provider_service_server::MetaBackupProviderService for ProviderStub {
    async fn preflight_backup_target(
        &self,
        request: Request<wire::MetaBackupPreflightRequest>,
    ) -> Result<Response<wire::MetaBackupPreflightResponse>, Status> {
        let req = request.into_inner();
        let observation = self
            .read_authority(
                wire::meta_backup_authority_request::Operation::Preflight(req.clone()),
                &self.admin_leaf,
            )
            .await?;
        let now = self.clock.now().unwrap();
        let available = shift(now, 3600);
        let requested = from_wire_time(req.claim.as_ref().and_then(|c| c.required_through.as_ref()).ok_or_else(|| Status::invalid_argument("claim horizon"))?);
        if available < requested || requested <= now {
            return Err(Status::permission_denied("provider protection horizon"));
        }
        Ok(Response::new(wire::MetaBackupPreflightResponse {
            claim: req.claim,
            observed_applied: observation.observed_applied,
            observed_at: Some(wire_time(now)),
            default_compliance_through: Some(wire_time(available)),
        }))
    }

    async fn put_reserved_backup(
        &self,
        request: Request<tonic::Streaming<wire::MetaBackupPutFrame>>,
    ) -> Result<Response<wire::MetaBackupPutAck>, Status> {
        let mut stream = request.into_inner();
        let header = match stream
            .message()
            .await?
            .and_then(|f| f.value)
            .ok_or_else(|| Status::invalid_argument("missing put header"))?
        {
            wire::meta_backup_put_frame::Value::Header(h) => h
                .started
                .ok_or_else(|| Status::invalid_argument("missing started claim"))?,
            _ => return Err(Status::invalid_argument("first frame must be header")),
        };
        let target = header
            .claim
            .as_ref()
            .and_then(|c| c.target.clone())
            .ok_or_else(|| Status::invalid_argument("missing target"))?;
        let size = u64::try_from(target.size_bytes.unwrap_or(-1))
            .map_err(|_| Status::invalid_argument("target size"))?;
        let mut data = Vec::with_capacity(usize::try_from(size).unwrap_or(0));
        while let Some(frame) = stream.message().await? {
            match frame.value.ok_or_else(|| Status::invalid_argument("empty frame"))? {
                wire::meta_backup_put_frame::Value::Chunk(chunk) => {
                    if chunk.offset != Some(data.len() as u64)
                        || chunk.data.is_empty()
                        || chunk.data.len() > 1024 * 1024
                    {
                        return Err(Status::invalid_argument("noncontiguous put chunk"));
                    }
                    data.extend_from_slice(&chunk.data);
                }
                wire::meta_backup_put_frame::Value::Header(_) => {
                    return Err(Status::invalid_argument("duplicate header"))
                }
            }
        }
        let digest: [u8; 32] = Sha256::digest(&data).into();
        if data.len() as u64 != size || digest.as_slice() != target.content_sha256.as_slice() {
            return Err(Status::invalid_argument("staged bytes differ from claim"));
        }
        let preview = self
            .read_authority(
                wire::meta_backup_authority_request::Operation::PreviewPut(header.clone()),
                &self.admin_leaf,
            )
            .await?;
        let preview = preview
            .preview
            .ok_or_else(|| Status::permission_denied("missing preview"))?;
        if preview.provider_certificate_sha256.as_slice() != self.provider_leaf.as_slice() {
            return Err(Status::permission_denied("provider preview identity"));
        }
        let mut client = self.authority().await?;
        let admitted = client
            .admit_backup_put(wire::MetaBackupAdmitPutRequest {
                started: Some(header.clone()),
                original_peer_certificate_sha256: self.admin_leaf.to_vec(),
                claim_id: preview.claim_id,
                provider_enrollment_revision: preview.provider_enrollment_revision,
            })
            .await
            .map_err(|e| e)?
            .into_inner();
        if admitted.admission.is_none() || admitted.started.as_ref() != Some(&header) {
            return Err(Status::internal("provider admission echo differs"));
        }
        self.objects.lock().unwrap().insert(
            target.object_key.clone(),
            StoredObject {
                bytes: data,
                content_sha256: digest,
            },
        );
        Ok(Response::new(wire::MetaBackupPutAck {
            started: Some(header),
            admission: admitted.admission,
            original: Some(wire::MetaBackupObjectRevision {
                target: Some(target),
                version_id: "qualification-v1".into(),
            }),
        }))
    }

    async fn verify_reserved_backup(
        &self,
        request: Request<wire::MetaBackupVerifyRequest>,
    ) -> Result<Response<wire::MetaBackupVerifyResponse>, Status> {
        let req = request.into_inner();
        let _ = self
            .read_authority(
                wire::meta_backup_authority_request::Operation::Verify(req.clone()),
                &self.admin_leaf,
            )
            .await?;
        let object = req
            .original
            .as_ref()
            .and_then(|o| o.target.as_ref())
            .ok_or_else(|| Status::invalid_argument("verify target missing"))?;
        let stored = self
            .objects
            .lock()
            .unwrap()
            .get(&object.object_key)
            .map(|v| v.content_sha256)
            .ok_or_else(|| Status::not_found("provider object absent"))?;
        if stored.as_slice() != object.content_sha256.as_slice() {
            return Err(Status::data_loss("provider object digest differs"));
        }
        let now = self.clock.now().unwrap();
        let retained = shift(now, 3600);
        Ok(Response::new(wire::MetaBackupVerifyResponse {
            request: Some(req),
            observed_content_sha256: stored.to_vec(),
            observed_at: Some(wire_time(now)),
            retained_through: Some(wire_time(retained)),
        }))
    }

    type ReadExactBackupRangeStream =
        ReceiverStream<Result<wire::MetaBackupReadFrame, Status>>;

    async fn read_exact_backup_range(
        &self,
        request: Request<wire::MetaBackupReadClaim>,
    ) -> Result<Response<Self::ReadExactBackupRangeStream>, Status> {
        let req = request.into_inner();
        if req.offset.unwrap_or(0) == 0 {
        }
        // The root session independently reauthorizes the provider role and
        // current grants before and after every range; the provider stub
        // keeps the production reverse protocol on Preflight/Admit/Verify.
        let original = req
            .original
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("read original missing"))?;
        let target = original
            .target
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("read target missing"))?;
        let offset = req.offset.unwrap_or(0);
        let length = req.length.unwrap_or(0);
        let stored_bytes = {
            let guard = self.objects.lock().unwrap();
            let obj = guard
                .get(&target.object_key)
                .ok_or_else(|| Status::not_found("provider object absent"))?;
            if obj.content_sha256.as_slice() != target.content_sha256.as_slice() {
                return Err(Status::data_loss("provider object digest differs"));
            }
            let start = usize::try_from(offset).map_err(|_| Status::invalid_argument("offset"))?;
            let end = start
                .checked_add(usize::try_from(length).map_err(|_| Status::invalid_argument("length"))?)
                .ok_or_else(|| Status::invalid_argument("range overflow"))?;
            obj.bytes
                .get(start..end)
                .ok_or_else(|| Status::invalid_argument("range outside object"))?
                .to_vec()
        };
        let (tx, rx) = mpsc::channel(4);
        let range_sha: [u8; 32] = Sha256::digest(&stored_bytes).into();
        let now = self.clock.now().unwrap();
        let retained = shift(now, 3600);
        let payload = stored_bytes.clone();
        let next_offset = offset + length;
        tokio::spawn(async move {
            let mut sent = 0usize;
            while sent < payload.len() {
                let end = (sent + 1024 * 1024).min(payload.len());
                let frame = wire::MetaBackupReadFrame {
                    value: Some(wire::meta_backup_read_frame::Value::Chunk(
                        wire::MetaBackupDataChunk {
                            offset: Some(offset + sent as u64),
                            data: payload[sent..end].to_vec(),
                        },
                    )),
                };
                if tx.send(Ok(frame)).await.is_err() {
                    return;
                }
                sent = end;
            }
            let _ = tx
                .send(Ok(wire::MetaBackupReadFrame {
                    value: Some(wire::meta_backup_read_frame::Value::End(
                        wire::MetaBackupReadEnd {
                            next_offset: Some(next_offset),
                            bytes_read: Some(length),
                            range_sha256: range_sha.to_vec(),
                            observed_at: Some(wire_time(now)),
                            retained_through: Some(wire_time(retained)),
                        },
                    )),
                }))
                .await;
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    type ReadCapturedArchiveRangeStream =
        ReceiverStream<Result<wire::MetaBackupReadFrame, Status>>;

    async fn read_captured_archive_range(
        &self,
        _request: Request<tonic::Streaming<wire::MetaBackupCapturedReadFrame>>,
    ) -> Result<Response<Self::ReadCapturedArchiveRangeStream>, Status> {
        Err(Status::unimplemented("qualification captures no archive member"))
    }

    async fn extend_exact_coverage_retention(
        &self,
        _request: Request<wire::MetaCoverageExtensionStart>,
    ) -> Result<Response<wire::MetaCoverageExtensionAck>, Status> {
        Err(Status::unimplemented("qualification extends no archive retention"))
    }

    async fn reconcile_exact_coverage_retention(
        &self,
        _request: Request<wire::MetaCoverageExtensionReconcile>,
    ) -> Result<Response<wire::MetaCoverageExtensionReconciled>, Status> {
        Err(Status::unimplemented("qualification reconciles no archive retention"))
    }
}

#[test]
fn actual_user_listener_worker_registry_and_coordinator_membership() {
    std::thread::Builder::new()
        .name("meta-user-listener-qualification".into())
        .stack_size(64 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(8)
                .thread_stack_size(64 * 1024 * 1024)
                .enable_all()
                .build()
                .unwrap()
                .block_on(actual_user_listener_worker_registry_and_coordinator_membership_inner());
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn actual_user_listener_worker_registry_and_coordinator_membership_inner() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let path = std::env::temp_dir().join(format!(
        "pangrova-registry-membership-qual-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    private(&path);
    let root = Fixture(fs::canonicalize(path).unwrap());
    let dir = &root.0;
    pki::write_ca(dir);
    let admin_leaf = cert(dir, "admin");
    let peer_leaf = cert(dir, "peer-0");
    let _user_leaf = cert(dir, "user-0");
    let provider_leaf = cert(dir, "provider");
    let worker_a1_leaf = cert(dir, "worker-a1");
    let worker_a2_leaf = cert(dir, "worker-a2");
    let worker_a3_leaf = cert(dir, "worker-a3");
    let worker_foreign_leaf = cert(dir, "worker-foreign");
    let worker_b_leaf = cert(dir, "worker-b");
    let worker_c_leaf = cert(dir, "worker-c");
    let coord1_leaf = cert(dir, "coord-1");
    let coord2_leaf = cert(dir, "coord-2");

    let addrs = reserve_addrs(3);
    let (peer_addr, user_addr, provider_addr) = (addrs[0], addrs[1], addrs[2]);

    let operator_pub = signer_key(dir, "operator");
    let operator_key_sha: [u8; 32] = Sha256::digest(operator_pub).into();
    let source_pub = signer_key(dir, "source-signer");
    let catalog_pub = signer_key(dir, "catalog-signer");
    let journal_pub = signer_key(dir, "journal-signer");
    let crypto = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let advancing = Arc::new(AdvancingClock::new(SystemReadClock::default().now().unwrap()));
    let clock: Arc<dyn TrustedReadClock> = advancing.clone();
    let base_now = clock.now().unwrap();

    let placement = GroupPlacementIdentity {
        cluster_incarnation: CLUSTER.to_vec(),
        group_id: GROUP.to_vec(),
        node_id: 0,
        storage_generation: 1,
    };
    let descriptor = GroupDescriptor {
        cluster_incarnation: CLUSTER.to_vec(),
        group_id: GROUP.to_vec(),
        replica_nodes: vec![ReplicaNode {
            placement: placement.clone(),
            voter: true,
            failure_domain: "zone-0".into(),
            peer_endpoint: format!("https://{peer_addr}"),
            peer_certificate_sha256: peer_leaf,
            process_incarnation: b"proc-0".to_vec(),
        }],
        voter_configs: vec![vec![0]],
        membership_log_id: PersistedLogId {
            term: 0,
            node_id: 0,
            index: 0,
        },
        minimum_distinct_voter_domains: 1,
        capability_set: FEATURES,
    };
    let body = RootGenesisBody {
        operator_signer_sha256: operator_key_sha,
        group: descriptor.clone(),
        admin: RootActorEnrollment {
            qualified_worker_pool_id: None,
            cluster_incarnation: CLUSTER.to_vec(),
            certificate_sha256: admin_leaf,
            role: RootActorRole::Administrator,
            logical_id: "admin".into(),
            process_incarnation: "admin-inc".into(),
            worker_admission_domain_id: None,
            root_authority_epoch: 1,
            registry_authority_epoch: 1,
            active: true,
            allowed_scopes: vec![ROOT_DIRECTORY_SCOPE.to_vec()],
        },
        directory_budget: DirectoryBudget {
            max_groups: 1,
            max_scopes: 8,
            max_transfers: 1,
            max_actors: 32,
            max_bytes: 8 * 1024 * 1024,
            groups: 0,
            scopes: 0,
            transfers: 0,
            actors: 0,
            bytes: 0,
            reserved_group_bytes: 0,
        },
        receipt_budget: ReceiptBudget {
            max_roster_anchors: 8,
            max_receipt_payload: 32768,
            max_count: 32,
            max_bytes: 1024 * 1024,
            used_count: 0,
            used_bytes: 0,
            reserved_count: 0,
            reserved_bytes: 0,
        },
        max_group_records: 2048,
        max_group_bytes: 64 * 1024 * 1024,
        unreleased_max_log_entries: 512,
        unreleased_max_log_bytes: 512 * 1024 * 1024,
        clock: base_now,
        archive_namespace: ArchiveNamespace {
            provider: ObjectProvider::S3,
            scope_sha256: [7; 32],
            key_prefix: "archive/root".into(),
        },
        min_hot_replay_millis: 1000,
        min_archive_protection_millis: 60_000,
        max_object_bytes: 8 * 1024 * 1024,
        max_leaf_bytes: 8192,
    };
    let command = RootGenesisCommand::from_body(&body).unwrap();
    assert_eq!(
        command.body().unwrap().canonical_bytes().unwrap(),
        command.canonical_body
    );
    let genesis_archive = body.archive().unwrap();
    genesis_archive.retention.limits(&body.receipt_budget).unwrap();
    genesis_archive.retention.encode(1).unwrap();
    meta_protocol::state_model::encode_clock(body.clock, 1).unwrap();
    body.receipt_budget.encode(1).unwrap();
    let mut dbg_budget = body.directory_budget.clone();
    dbg_budget.groups = 1;
    dbg_budget.scopes = 1;
    dbg_budget.actors = 1;
    dbg_budget.bytes = 1234;
    dbg_budget.encode(1).unwrap();
    body.group.encode(1).unwrap();
    body.admin.encode(1).unwrap();
    body.directory_budget.encode(0).unwrap();
    body.receipt_budget.encode(0).unwrap();
    genesis_archive.transfer.encode(0, body.max_object_bytes).unwrap();
    genesis_archive.barrier.encode(0, body.max_object_bytes).unwrap();
    meta_protocol::receipt::archive::root_backup::max_encoded_bytes().unwrap();
    let root_scope = body.route(1).unwrap();
    let root_binding = root_scope.binding().unwrap();
    meta_protocol::state_model::encode_route(&root_binding, 1, 1).unwrap();
    let limits = genesis_archive.retention.limits(&body.receipt_budget).unwrap();
    genesis_archive.root.encode(1, limits).unwrap();
    genesis_archive.transfer.encode(1, limits.max_object_bytes).unwrap();
    genesis_archive.barrier.encode(1, limits.max_object_bytes).unwrap();
    let marker = meta_protocol::root_genesis::RootGenesisCommitment {
        operator_signer_sha256: body.operator_signer_sha256,
        signed_manifest_sha256: [1; 32],
        root_genesis_sha256: body.digest().unwrap(),
        initial_membership_sha256: [2; 32],
        unreleased_max_log_entries: body.unreleased_max_log_entries,
        unreleased_max_log_bytes: body.unreleased_max_log_bytes,
        committed_at: Some(PersistedLogId { term: 1, node_id: 0, index: 1 }),
        ready: None,
        retention_released: None,
    };
    let history = meta_protocol::root_genesis::RootGenesisHistory {
        marker,
        canonical_genesis: body.canonical_bytes().unwrap(),
        canonical_ready: None,
        canonical_release: None,
    };
    history.encode().unwrap();
    history.max_encoded_bytes().unwrap();
    let manifest = RootBootstrapManifest {
        descriptor: descriptor.clone(),
        initializer_node_id: 0,
        root_genesis_sha256: command.digest().unwrap(),
        unreleased_max_log_entries: body.unreleased_max_log_entries,
        unreleased_max_log_bytes: body.unreleased_max_log_bytes,
        not_before: shift(base_now, -2),
        expires_at: shift(base_now, 300),
    };
    let manifest_body = manifest.canonical_bytes().unwrap();
    let manifest_sig = sign_ed25519(dir, "operator", &manifest_body);
    let mut signed_manifest = manifest_body;
    signed_manifest.extend(manifest_sig);
    let verified = Arc::new(
        VerifiedRootBootstrap::verify(
            &signed_manifest,
            &operator_pub,
            operator_key_sha,
            crypto.as_ref(),
            base_now,
        )
        .unwrap(),
    );
    verified.require_current(clock.now().unwrap()).unwrap();
    verified.require_process(&placement, peer_leaf, b"proc-0").unwrap();
    let membership_limits = meta_protocol::storage_model::MembershipLimits {
        max_configs: 4,
        max_voters_per_config: 16,
        max_nodes: 32,
        max_endpoint_bytes: 256,
        max_payload_bytes: 4096,
    };
    verified.manifest().expected_membership(membership_limits).unwrap();

    private(&dir.join("node-root"));
    let validated = config(dir, peer_addr, user_addr, provider_addr, provider_leaf)
        .validate()
        .unwrap();
    let mut boot = runtime::start_root(
        validated,
        RootStart::Fresh,
        verified,
        command,
        b"proc-0",
        Arc::new(CurrentRootAuthority::new(clock.clone())),
        clock.clone(),
        crypto.clone(),
    )
    .await
    .unwrap();
    boot.await_initial_ready(Duration::from_secs(30))
        .await
        .unwrap();
    let host = boot.into_committed().await.unwrap();
    let worker_group = Arc::downgrade(&host.group(GROUP).unwrap());
    let user_cfg = config(dir, peer_addr, user_addr, provider_addr, provider_leaf)
        .validate()
        .unwrap()
        .take_user_listener()
        .unwrap();
    let serving = host
        .start_user_listener(GROUP, user_cfg, clock.clone(), crypto.clone())
        .await
        .unwrap();

    let provider = ProviderStub {
        root: dir.clone(),
        root_addr: user_addr,
        provider_leaf,
        admin_leaf,
        clock: advancing.clone(),
        objects: Arc::new(Mutex::new(HashMap::new())),
        authority_channel: Arc::new(tokio::sync::OnceCell::new()),
    };
    let provider_listener = TcpListener::bind(provider_addr).await.unwrap();
    let provider_dir = dir.clone();
    let (provider_stop, provider_stopped) = tokio::sync::oneshot::channel::<()>();
    let provider_task = {
        let service = provider.clone();
        tokio::spawn(async move {
            let tls = ServerTlsConfig::new()
                .identity(Identity::from_pem(
                    fs::read(provider_dir.join("provider.pem")).unwrap(),
                    fs::read(provider_dir.join("provider.key")).unwrap(),
                ))
                .client_ca_root(Certificate::from_pem(fs::read(provider_dir.join("ca.pem")).unwrap()))
                .client_auth_optional(false);
            Server::builder()
                .tls_config(tls)
                .unwrap()
                .add_service(wire::meta_backup_provider_service_server::MetaBackupProviderServiceServer::new(service))
                .serve_with_incoming_shutdown(
                    TcpListenerStream::new(provider_listener),
                    async move { let _ = provider_stopped.await; },
                )
                .await
                .unwrap();
        })
    };

    let admin_channel = mtls_channel(dir, user_addr, "admin").await;
    let admin_target = admin_channel.clone();
    let mut admin =
        wire::root_recovery_control_service_client::RootRecoveryControlServiceClient::new(admin_target);

    // The base time is captured once; all test deadlines are relative with microsecond precision.
    let deadline = |secs: i64| wire_time(shift(clock.now().unwrap(), secs));
    let (root_route, admin_rev) = {
        let mut found = None;
        for revision in 1..=32u64 {
            let candidate = meta_protocol::command_model::MetaScopeRoute {
                cluster_incarnation: CLUSTER.to_vec(),
                group_id: GROUP.to_vec(),
                scope_id: ROOT_DIRECTORY_SCOPE.to_vec(),
                owner_epoch: 1,
                directory_revision: revision,
                authority_epoch: 1,
            };
            let reply = admin
                .read_root_recovery_actor(wire::ReadRootRecoveryActorRequest {
                    route: Some(wire_route(&candidate)),
                    absolute_deadline: Some(deadline(20)),
                })
                .await
                .unwrap()
                .into_inner();
            if let Some(wire::read_root_recovery_actor_response::Result::Actor(a)) = reply.result {
                assert_eq!(a.certificate_sha256, admin_leaf.to_vec());
                assert_eq!(a.logical_id, "admin");
                assert_eq!(a.process_incarnation, "admin-inc");
                found = Some((candidate, a.enrollment_revision.unwrap()));
                break;
            }
        }
        found.expect("actual root directory route revision")
    };

    async fn mutate_root(
        client: &mut wire::root_recovery_control_service_client::RootRecoveryControlServiceClient<Channel>,
        request: wire::RootRecoveryMutationRequest,
    ) -> wire::root_recovery_mutation_response::Result {
        let response = client.mutate_root_recovery(request).await.unwrap().into_inner();
        response.result.expect("root recovery response result")
    }

    let enroll = |cert: [u8; 32],
                  role: i32,
                  logical_id: &str,
                  process_incarnation: &str,
                  worker_domain: Option<String>,
                  scopes: Vec<Vec<u8>>,
                  op: &[u8],
                  admin_rev: u64| wire::RootRecoveryMutationRequest {
        route: Some(wire_route(&root_route)),
        operation_id: Some(op.to_vec()),
        absolute_deadline: Some(deadline(30)),
        action: Some(wire::root_recovery_mutation_request::Action::Enroll(
            wire::RootEnrollActor {
                certificate_sha256: cert.to_vec(),
                role,
                logical_id: logical_id.into(),
                process_incarnation: process_incarnation.into(),
                worker_admission_domain_id: worker_domain,
                allowed_scope_ids: scopes,
                registry_authority_epoch: Some(1),
                qualified_worker_pool_id: None,
            },
        )),
        original_admin_certificate_sha256: Some(admin_leaf.to_vec()),
        original_admin_enrollment_revision: Some(admin_rev),
    };

    // Enroll the real backup provider identity, then acquire the one reserved
    // root recovery anchor and grant its initial capture role + voter grant.
    match mutate_root(
        &mut admin,
        enroll(
            provider_leaf,
            5,
            "backup-provider",
            "provider-inc",
            None,
            vec![ROOT_DIRECTORY_SCOPE.to_vec()],
            b"enroll-provider",
            admin_rev,
        ),
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Actor(r) => {
            assert_eq!(r.certificate_sha256, provider_leaf.to_vec());
            assert_eq!(r.active, Some(true));
        }
        other => panic!("provider enrollment failed: {other:?}"),
    }

    let anchor_reply = match mutate_root(
        &mut admin,
        wire::RootRecoveryMutationRequest {
            route: Some(wire_route(&root_route)),
            operation_id: Some(b"acquire-root".to_vec()),
            absolute_deadline: Some(deadline(30)),
            action: Some(wire::root_recovery_mutation_request::Action::Acquire(
                wire::RootAcquireRecoveryAnchor {
                    lease_millis: Some(300_000),
                },
            )),
            original_admin_certificate_sha256: Some(admin_leaf.to_vec()),
            original_admin_enrollment_revision: Some(admin_rev),
        },
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Anchor(r) => r.anchor.unwrap(),
        other => panic!("anchor acquire failed: {other:?}"),
    };
    let anchor = wire::RootRecoveryActorFence {
        execution_id: anchor_reply.execution_id,
        owner_id: anchor_reply.owner_id,
        owner_incarnation: anchor_reply.owner_incarnation,
        fencing_token: anchor_reply.fencing_token,
    };
    let authority_expiry = shift(clock.now().unwrap(), 295);
    let max_target = PersistedLogId {
        term: 1,
        node_id: 0,
        index: 1_000_000,
    };
    let role_issue = |expected_role: Option<Vec<u8>>,
                      target_route: &meta_protocol::command_model::MetaScopeRoute,
                      action: wire::root_snapshot_role_change::Action| wire::RootRecoveryMutationRequest {
        route: Some(wire_route(&root_route)),
        operation_id: None,
        absolute_deadline: Some(deadline(30)),
        action: Some(wire::root_recovery_mutation_request::Action::Role(
            wire::RootSnapshotRoleChange {
                expected_role_sha256: expected_role,
                action: Some(action),
                target_route: Some(wire_route(target_route)),
            },
        )),
        original_admin_certificate_sha256: None,
        original_admin_enrollment_revision: None,
    };
    let grant_issue = |target_route: &meta_protocol::command_model::MetaScopeRoute,
                       role_sha: &[u8],
                       action: wire::root_snapshot_grant_change::Action| wire::RootRecoveryMutationRequest {
        route: Some(wire_route(&root_route)),
        operation_id: None,
        absolute_deadline: Some(deadline(30)),
        action: Some(wire::root_recovery_mutation_request::Action::Grant(
            wire::RootSnapshotGrantChange {
                target: Some(wire::RootSnapshotTarget {
                    cluster_incarnation: CLUSTER.to_vec(),
                    group_id: GROUP.to_vec(),
                    node_id: Some(0),
                    storage_generation: Some(1),
                }),
                anchor: Some(anchor.clone()),
                expected_role_sha256: role_sha.to_vec(),
                expected_grant_sha256: None,
                action: Some(action),
                target_route: Some(wire_route(target_route)),
            },
        )),
        original_admin_certificate_sha256: None,
        original_admin_enrollment_revision: None,
    };
    let root_role_sha = match mutate_root(
        &mut admin,
        role_issue(
            None,
            &root_route,
            wire::root_snapshot_role_change::Action::Issue(wire::RootSnapshotRoleIssue {
                anchor: Some(anchor.clone()),
                capabilities: Some(3),
                expires_at: Some(wire_time(authority_expiry)),
            }),
        ),
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Snapshot(r) => {
            assert_eq!(r.record_sha256.len(), 32);
            r.record_sha256
        }
        other => panic!("root role issue failed: {other:?}"),
    };
    match mutate_root(
        &mut admin,
        grant_issue(
            &root_route,
            &root_role_sha,
            wire::root_snapshot_grant_change::Action::Issue(wire::RootSnapshotGrantIssue {
                maximum_target: Some(wire_log(max_target)),
                expires_at: Some(wire_time(authority_expiry)),
            }),
        ),
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Snapshot(r) => {
            assert_eq!(r.record_sha256.len(), 32)
        }
        other => panic!("root grant issue failed: {other:?}"),
    }
    recover_once(&serving, clock.clone()).await;

    let domain = DOMAIN.to_string();
    let worker = |id: &str, inc: &str| WorkerIdentity {
        worker_id: id.into(),
        admission_domain_id: domain.clone(),
        incarnation_id: inc.into(),
    };
    let w_a1 = worker("worker-a", "00000000-0000-0000-0000-000000000011");
    let w_a2 = worker("worker-a", "00000000-0000-0000-0000-000000000012");
    let w_a3 = worker("worker-a", "00000000-0000-0000-0000-000000000015");
    let w_b = worker("worker-b", "00000000-0000-0000-0000-000000000013");
    let w_c = worker("worker-c", "00000000-0000-0000-0000-000000000014");
    let coord_scopes = vec![
        COORDINATOR_REGISTRY_SCOPE.to_vec(),
        meta_protocol::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec(),
        SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
        WORKER_REGISTRY_SCOPE.to_vec(),
    ];
    // Sign a real tenant, membership, direct role and exact storage-profile grant.
    let mut source_rows = vec![
        SourceBootstrapCell::Acl(AclCell::AuthorizationRevision(1)),
        SourceBootstrapCell::Acl(AclCell::Tenant(TenantAuthority {
            tenant: "tenant-a".into(),
            active: true,
            allowed_catalogs: vec![],
            allowed_schemas: vec![],
        })),
        SourceBootstrapCell::Acl(AclCell::Membership(TenantMembership {
            tenant: "tenant-a".into(), principal: "alice".into(), role: "MEMBER".into(),
        })),
        SourceBootstrapCell::Acl(AclCell::DirectRoles(DirectRoleAssignments {
            principal: "alice".into(), roles: vec!["reader".into()],
        })),
        SourceBootstrapCell::Acl(AclCell::RoleGrants(RoleGrants {
            role: "reader".into(),
            grants: vec![OriginalGrant {
                id: 1, privilege: "VIEW_STORAGE_PROFILE".into(), object_type: "STORAGE_PROFILE".into(),
                catalog: Some("media".into()), schema: None, table: None, column: None,
                with_grant_option: false, cascade_revoke: false, granted_by: Some("admin".into()),
                granted_at: base_now, parent_grant_id: None,
            }],
        })),
        // Imported grants require a complete child index, including leaves.
        SourceBootstrapCell::Acl(AclCell::GrantChildren(GrantChildren {
            parent: 1, children: vec![],
        })),
        SourceBootstrapCell::Session(SqlSessionCell::TenantRoster(
            SqlTenantRoster::empty("tenant-a").unwrap(),
        )),
    ];
    source_rows.sort_by_key(|row| row.encode_selected(1, 1).unwrap().0);
    let mut source_roster = InitialSourceRoster::new();
    let (mut max_key, mut max_value) = (0usize, 0usize);
    for row in &source_rows {
        let (key, raw) = row.encode_selected(1, 1).unwrap();
        source_roster.observe(&key[9..], &raw).unwrap();
        max_key = max_key.max(key.len());
        max_value = max_value.max(raw.len());
    }
    let (roster_hash, roster_records, roster_bytes) = source_roster.finish();
    let source_policy = SourceScopePolicy {
        maximum_records: 64,
        maximum_bytes: 1024 * 1024,
        watch_events: 128,
        catalog_baseline_max_records: 64,
        catalog_baseline_max_bytes: 262144,
        frame_provider: FrameProviderPolicy {
            provider: ObjectProvider::S3,
            scope_sha256: [11; 32],
            key_prefix: "private/source-frame".into(),
            purpose_mask: 15,
        },
        catalog_config_provider: CatalogConfigProviderPolicy {
            provider: ObjectProvider::S3,
            scope_sha256: [12; 32],
            key_prefix: "private/catalog-config".into(),
        },
        native_release_signer_sha256: Sha256::digest(source_pub).into(),
        frame_provider_signer_sha256: Sha256::digest(source_pub).into(),
        bootstrap_authority_signer_sha256: Sha256::digest(source_pub).into(),
        catalog_config_signer_sha256: Sha256::digest(catalog_pub).into(),
        initial_authority: InitialSourceAuthority {
            exact_manifest: ImmutableObjectRef {
                provider: ObjectProvider::S3,
                scope_sha256: [14; 32],
                object_key: "private/import/fixture/source.pb".into(),
                version_id: "fixture-v1".into(),
                size_bytes: 1,
                content_sha256: roster_hash,
            },
            semantic_roster_sha256: roster_hash,
            origin_authority_sha256: [15; 32],
            records: roster_records,
            bytes: roster_bytes,
            authorization_revision: 1,
            max_key_bytes: max_key as u64,
            max_value_bytes: max_value as u64,
            reference_records: 16,
            reference_bytes: 65536,
            pages: 1,
        },
    };
    let source_policy_sha = source_policy.commitment().unwrap();
    let (source_route, source_pending) = provision_scope(
        &mut admin,
        &root_route,
        admin_leaf,
        admin_rev,
        wire::provision_root_scope::Policy::SecuritySourcePublication(
            wire_source_policy(&source_policy),
        ),
        "archive/source",
        [21; 32],
        b"provision-source",
        clock.now().unwrap(),
    )
    .await;
    let mut source_client = SourceClient::new(admin_channel.clone());
    // Independent catalog configuration qualification over the pending route.
    let catalog_body = catalog_acceptance_body(&source_policy);
    let catalog_sig = sign_ed25519(dir, "catalog-signer", &catalog_body);
    let qualification = InstallCatalogConfigQualification {
        scope_policy_sha256: source_policy_sha,
        administrator_certificate_sha256: admin_leaf,
        administrator_enrollment_revision: admin_rev,
        evidence: SignedOriginalReleaseRole {
            signer_key: catalog_pub,
            body: catalog_body.clone(),
            signature: catalog_sig,
        },
    };
    let cat_op = b"catalog-config-qualification".to_vec();
    let cat_deadline = shift(clock.now().unwrap(), 30);
    let cat_digest =
        catalog_intent_digest(&root_route, &source_pending.route, &cat_op, cat_deadline, &qualification, clock.now().unwrap());
    let cat_reply = source_client
        .install_catalog_config_qualification(wire::InstallCatalogConfigQualificationRequest {
            root_route: Some(wire_route(&root_route)),
            target_route: Some(wire_route(&source_pending.route)),
            operation_id: cat_op,
            original_admin_certificate_sha256: admin_leaf.to_vec(),
            original_admin_enrollment_revision: Some(admin_rev),
            absolute_deadline: Some(wire_time(cat_deadline)),
            intent_sha256: cat_digest.to_vec(),
            scope_policy_sha256: source_policy_sha.to_vec(),
            signer_public_key: catalog_pub.to_vec(),
            canonical_original_acceptance: catalog_body,
            detached_signature: catalog_sig.to_vec(),
        })
        .await
        .unwrap()
        .into_inner();
    match cat_reply.result {
        Some(wire::source_bootstrap_mutation_response::Result::Receipt(r)) => match r.outcome {
            Some(wire::source_bootstrap_mutation_receipt::Outcome::CatalogQualification(q)) => {
                assert_eq!(q.policy_sha256, source_policy_sha.to_vec());
            }
            other => panic!("catalog qualification outcome differs: {other:?}"),
        },
        other => panic!("catalog qualification failed: {other:?}"),
    }
    // Import the signed page, then complete and verify the signed authority.
    let mut page = SourceBootstrapImportPage {
        pending: source_pending.clone(),
        policy_sha256: source_policy_sha,
        verified_original_authority: source_policy.initial_authority.clone(),
        ordinal: 0,
        rows: source_rows.clone(),
        signer_key: source_pub,
        signature: [0; 64],
    };
    let page_body = page.canonical_signed_body().unwrap();
    page.signature = sign_ed25519(dir, "source-signer", &page_body);
    let page_bytes = page.encode().unwrap();
    let page_deadline = shift(clock.now().unwrap(), 30);
    let page_intent = meta_protocol::source_bootstrap_command::SourceBootstrapIntent {
        administrator_certificate: admin_leaf,
        administrator_revision: admin_rev,
        absolute_deadline: page_deadline,
        target_route: source_pending.route.clone(),
        action: SourceBootstrapAction::ImportPage(page.clone()),
    };
    let page_digest = page_intent.digest().unwrap();
    let page_reply = source_client
        .mutate_source_bootstrap(wire::SourceBootstrapMutationRequest {
            root_route: Some(wire_route(&root_route)),
            target_route: Some(wire_route(&source_pending.route)),
            original_admin_certificate_sha256: admin_leaf.to_vec(),
            original_admin_enrollment_revision: Some(admin_rev),
            absolute_deadline: Some(wire_time(page_deadline)),
            intent_sha256: page_digest.to_vec(),
            action: Some(wire::source_bootstrap_mutation_request::Action::ImportPage(
                wire::SourceBootstrapImport {
                    signed_canonical_page: page_bytes,
                },
            )),
        })
        .await
        .unwrap()
        .into_inner();
    match page_reply.result {
        Some(wire::source_bootstrap_mutation_response::Result::Receipt(r)) => match r.outcome {
            Some(wire::source_bootstrap_mutation_receipt::Outcome::Page(_)) => {}
            other => panic!("source page outcome differs: {other:?}"),
        },
        other => panic!("source page import failed: {other:?}"),
    }
    let mut evidence = SourceBootstrapEvidence {
        pending: source_pending.clone(),
        observed_cut: source_pending.created,
        policy_sha256: source_policy_sha,
        verified_original_authority: source_policy.initial_authority.clone(),
        signer_key: source_pub,
        signature: [0; 64],
    };
    let evidence_body = evidence.canonical_signed_body().unwrap();
    evidence.signature = sign_ed25519(dir, "source-signer", &evidence_body);
    let evidence_bytes = evidence.encode().unwrap();
    let complete_deadline = shift(clock.now().unwrap(), 30);
    let complete_intent = meta_protocol::source_bootstrap_command::SourceBootstrapIntent {
        administrator_certificate: admin_leaf,
        administrator_revision: admin_rev,
        absolute_deadline: complete_deadline,
        target_route: source_pending.route.clone(),
        action: SourceBootstrapAction::VerifyComplete(evidence),
    };
    let complete_digest = complete_intent.digest().unwrap();
    let complete_reply = source_client
        .mutate_source_bootstrap(wire::SourceBootstrapMutationRequest {
            root_route: Some(wire_route(&root_route)),
            target_route: Some(wire_route(&source_pending.route)),
            original_admin_certificate_sha256: admin_leaf.to_vec(),
            original_admin_enrollment_revision: Some(admin_rev),
            absolute_deadline: Some(wire_time(complete_deadline)),
            intent_sha256: complete_digest.to_vec(),
            action: Some(wire::source_bootstrap_mutation_request::Action::VerifyComplete(
                wire::SourceBootstrapComplete {
                    signed_canonical_evidence: evidence_bytes,
                },
            )),
        })
        .await
        .unwrap()
        .into_inner();
    match complete_reply.result {
        Some(wire::source_bootstrap_mutation_response::Result::Receipt(r)) => match r.outcome {
            Some(wire::source_bootstrap_mutation_receipt::Outcome::Complete(_)) => {}
            other => panic!("source completion outcome differs: {other:?}"),
        },
        other => panic!("source completion failed: {other:?}"),
    }
    let staging_routes = vec![source_pending.route.clone()];
    stage_scope_recovery(
        &mut admin,
        &root_route,
        &anchor,
        &staging_routes,
        &source_pending,
        authority_expiry,
        max_target,
        clock.now().unwrap(),
    )
    .await;
    recover_once(&serving, clock.clone()).await;
    let mut active_nonroot = vec![source_route.clone()];

    let (worker_route, worker_pending) = provision_scope(
        &mut admin,
        &root_route,
        admin_leaf,
        admin_rev,
        wire::provision_root_scope::Policy::Worker(wire::RootWorkerScopePolicy {
            max_lease_millis: Some(60_000),
            max_members: Some(8),
            max_retired_identities: Some(8),
            max_bytes: Some(1024 * 1024),
            max_watch_events: Some(256),
        }),
        "archive/worker",
        [22; 32],
        b"provision-worker",
        clock.now().unwrap(),
    )
    .await;
    let mut staging_routes = active_nonroot.clone();
    staging_routes.push(worker_pending.route.clone());
    stage_scope_recovery(
        &mut admin,
        &root_route,
        &anchor,
        &staging_routes,
        &worker_pending,
        authority_expiry,
        max_target,
        clock.now().unwrap(),
    )
    .await;
    recover_once(&serving, clock.clone()).await;
    active_nonroot.push(worker_route.clone());

    let (coord_route, coord_pending) = provision_scope(
        &mut admin,
        &root_route,
        admin_leaf,
        admin_rev,
        wire::provision_root_scope::Policy::Coordinator(wire::RootCoordinatorScopePolicy {
            max_lease_millis: Some(60_000),
            max_members: Some(8),
            max_retired: Some(8),
            max_credentials: Some(16),
            max_bytes: Some(1024 * 1024),
        }),
        "archive/coordinator",
        [23; 32],
        b"provision-coordinator",
        clock.now().unwrap(),
    )
    .await;
    let mut staging_routes = active_nonroot.clone();
    staging_routes.push(coord_pending.route.clone());
    stage_scope_recovery(
        &mut admin,
        &root_route,
        &anchor,
        &staging_routes,
        &coord_pending,
        authority_expiry,
        max_target,
        clock.now().unwrap(),
    )
    .await;
    recover_once(&serving, clock.clone()).await;
    active_nonroot.push(coord_route.clone());
    assert_eq!(active_nonroot.len(), 3);

    // Provision and qualify the execution-owner scope, including the signed
    // original journal provider role, before any Coordinator may own work.
    let execution_budget = meta_protocol::execution_owner_model::ExecutionOwnerBudget {
        max_anchors: 8,
        max_protections: 16,
        max_windows: 16,
        max_windows_per_execution: 4,
        max_bytes: 4 * 1024 * 1024,
        max_lease_millis: 60_000,
        anchors: 0,
        protections: 0,
        windows: 0,
        bytes: 0,
        max_journal_records: 16,
        max_journal_bytes: 512 * 1024,
        max_journal_event_bytes: 65536,
        journal_records: 0,
        journal_bytes: 0,
        journal_reserved_bytes: 0,
        max_task_windows: 4,
        max_task_window_slots: 16,
        max_task_window_credits: 64,
        task_windows: 0,
        task_window_slots: 0,
        task_window_credits: 0,
    };
    let journal_policy = QueryJournalProviderPolicy {
        provider: ObjectProvider::S3,
        scope_sha256: [41; 32],
        key_prefix: "fixture/query-journal".into(),
        signer_sha256: Sha256::digest(journal_pub).into(),
        maximum_event_bytes: 65536,
    };
    let execution_spec = RootScopeSpec {
        policy: RegistryProvisionPolicy::ExecutionOwner {
            budget: execution_budget,
            journal_provider: journal_policy.clone(),
        },
        receipt_budget: ReceiptBudget {
            max_roster_anchors: 8,
            max_receipt_payload: 32768,
            max_count: 64,
            max_bytes: 4 * 1024 * 1024,
            used_count: 0,
            used_bytes: 0,
            reserved_count: 0,
            reserved_bytes: 0,
        },
        archive_namespace: ArchiveNamespace {
            provider: ObjectProvider::S3,
            scope_sha256: [24; 32],
            key_prefix: "archive/execution".into(),
        },
        min_hot_replay_millis: 1000,
        min_archive_protection_millis: 60_000,
        max_object_bytes: 8 * 1024 * 1024,
        max_leaf_bytes: 8192,
    };
    let execution_policy_sha = execution_spec.commitment().unwrap();
    let (execution_route, execution_pending) = provision_scope(
        &mut admin,
        &root_route,
        admin_leaf,
        admin_rev,
        wire::provision_root_scope::Policy::ExecutionOwner(wire::RootExecutionOwnerScopePolicy {
            max_anchors: Some(8),
            max_protections: Some(16),
            max_windows: Some(16),
            max_windows_per_execution: Some(4),
            max_bytes: Some(4 * 1024 * 1024),
            max_lease_millis: Some(60_000),
            max_journal_records: Some(16),
            max_journal_bytes: Some(512 * 1024),
            journal_provider: Some(wire::RootQueryJournalProviderPolicy {
                provider: 1,
                provider_scope_sha256: vec![41; 32],
                exact_key_prefix: "fixture/query-journal".into(),
                signer_sha256: Sha256::digest(journal_pub).to_vec(),
                maximum_event_bytes: Some(65536),
            }),
            max_task_windows: Some(4),
            max_task_window_slots: Some(16),
            max_task_window_credits: Some(64),
        }),
        "archive/execution",
        [24; 32],
        b"provision-execution",
        clock.now().unwrap(),
    )
    .await;
    let journal_commitment = hex(&journal_policy.commitment().unwrap());
    let role_body = {
        let source_commit = "e".repeat(40);
        let coordinator = "01".repeat(32);
        let worker = "02".repeat(32);
        let native = "03".repeat(32);
        let inventory = "04".repeat(32);
        let acceptance = "09".repeat(32);
        let cohort = format!("META_QUERY_JOURNAL_V17:{journal_commitment}");
        let mut body = Vec::new();
        for value in [
            "pangrova-independent-role-acceptance-v1",
            "META_QUERY_JOURNAL_PROVIDER",
            &source_commit,
            "fixture",
            "linux-x86_64",
            "49",
            "1",
            &coordinator,
            &worker,
            &native,
            &inventory,
            "fixture-role",
            &acceptance,
        ] {
            frame_u16(&mut body, value.as_bytes());
        }
        body.extend(1u32.to_be_bytes());
        frame_u16(&mut body, cohort.as_bytes());
        body
    };
    let journal_evidence = SignedOriginalReleaseRole {
        signer_key: journal_pub,
        signature: sign_ed25519(dir, "journal-signer", &role_body),
        body: role_body,
    };
    let qualify_deadline = shift(clock.now().unwrap(), 30);
    let qualify_intent = QueryJournalIntent::QualifyProvider {
        scope_policy_sha256: execution_policy_sha,
        created: execution_pending.created,
        administrator_certificate: admin_leaf,
        administrator_revision: admin_rev,
        evidence: journal_evidence,
    };
    let qualify_digest =
        QueryJournalCommand::intent_digest(&qualify_intent, qualify_deadline).unwrap();
    let qualify_body = qualify_intent.encode_body().unwrap();
    let mut journal_admin =
        wire::query_journal_service_client::QueryJournalServiceClient::new(admin_channel.clone());
    let qualify_reply = journal_admin
        .mutate_query_journal(wire::QueryJournalMutationRequest {
            route: Some(wire_route(&execution_pending.route)),
            operation_id: qualify_intent.operation_id().unwrap(),
            absolute_deadline: Some(wire_time(qualify_deadline)),
            intent_sha256: qualify_digest.to_vec(),
            action: Some(wire::query_journal_mutation_request::Action::QualifyProvider(
                wire::JournalQualifyProviderIntent {
                    canonical_original_body: qualify_body,
                },
            )),
        })
        .await
        .unwrap()
        .into_inner();
    match qualify_reply.result {
        Some(wire::query_journal_mutation_response::Result::Receipt(receipt)) => match receipt.outcome {
            Some(wire::query_journal_mutation_receipt::Outcome::Qualified(outcome)) => {
                assert_eq!(outcome.scope_policy_sha256, execution_policy_sha.to_vec());
            }
            other => panic!("journal provider qualification outcome differs: {other:?}"),
        },
        other => panic!("journal provider qualification failed: {other:?}"),
    }
    let mut staging_routes = active_nonroot.clone();
    staging_routes.push(execution_pending.route.clone());
    stage_scope_recovery(
        &mut admin,
        &root_route,
        &anchor,
        &staging_routes,
        &execution_pending,
        authority_expiry,
        max_target,
        clock.now().unwrap(),
    )
    .await;
    recover_once(&serving, clock.clone()).await;
    active_nonroot.push(execution_route.clone());
    assert_eq!(active_nonroot.len(), 4);

    let actor_plans = [
        (
            worker_a1_leaf,
            2,
            "worker-a",
            w_a1.incarnation_id.as_str(),
            Some(domain.clone()),
            vec![WORKER_REGISTRY_SCOPE.to_vec()],
            b"enroll-worker-a1".as_slice(),
        ),
        (
            worker_a2_leaf,
            2,
            "worker-a",
            w_a2.incarnation_id.as_str(),
            Some(domain.clone()),
            vec![WORKER_REGISTRY_SCOPE.to_vec()],
            b"enroll-worker-a2".as_slice(),
        ),
        (
            worker_a3_leaf,
            2,
            "worker-a",
            w_a3.incarnation_id.as_str(),
            Some(domain.clone()),
            vec![WORKER_REGISTRY_SCOPE.to_vec()],
            b"enroll-worker-a3".as_slice(),
        ),
        (
            worker_foreign_leaf,
            2,
            "worker-a",
            "00000000-0000-0000-0000-000000000016",
            Some("00000000-0000-0000-0000-000000000099".to_string()),
            vec![WORKER_REGISTRY_SCOPE.to_vec()],
            b"enroll-worker-foreign".as_slice(),
        ),
        (
            worker_b_leaf,
            2,
            "worker-b",
            w_b.incarnation_id.as_str(),
            Some(domain.clone()),
            vec![WORKER_REGISTRY_SCOPE.to_vec()],
            b"enroll-worker-b".as_slice(),
        ),
        (
            worker_c_leaf,
            2,
            "worker-c",
            w_c.incarnation_id.as_str(),
            Some(domain.clone()),
            vec![WORKER_REGISTRY_SCOPE.to_vec()],
            b"enroll-worker-c".as_slice(),
        ),
        (
            coord1_leaf,
            1,
            "coordinator-a",
            "inc-one",
            None,
            coord_scopes.clone(),
            b"enroll-coord-1".as_slice(),
        ),
        (
            coord2_leaf,
            1,
            "coordinator-a",
            "inc-two",
            None,
            coord_scopes.clone(),
            b"enroll-coord-2".as_slice(),
        ),
    ];
    let mut enrollment_revisions = HashMap::new();
    for (leaf, role, logical, process, admission, scopes, op) in actor_plans {
        match mutate_root(
            &mut admin,
            enroll(leaf, role, logical, process, admission, scopes, op, admin_rev),
        )
        .await
        {
            wire::root_recovery_mutation_response::Result::Actor(receipt) => {
                assert_eq!(receipt.certificate_sha256, leaf.to_vec());
                assert_eq!(receipt.active, Some(true));
                enrollment_revisions.insert(leaf, receipt.applied_revision.unwrap());
            }
            other => panic!("actor enrollment {logical} failed: {other:?}"),
        }
    }

    let worker_a1_channel = mtls_channel(dir, user_addr, "worker-a1").await;
    let worker_a2_channel = mtls_channel(dir, user_addr, "worker-a2").await;
    let worker_a3_channel = mtls_channel(dir, user_addr, "worker-a3").await;
    let worker_foreign_channel = mtls_channel(dir, user_addr, "worker-foreign").await;
    let worker_b_channel = mtls_channel(dir, user_addr, "worker-b").await;
    let worker_c_channel = mtls_channel(dir, user_addr, "worker-c").await;
    let coord1_channel = mtls_channel(dir, user_addr, "coord-1").await;
    let coord2_channel = mtls_channel(dir, user_addr, "coord-2").await;
    let mut worker_a1_client = WorkerClient::new(worker_a1_channel.clone());
    let mut worker_a2_client = WorkerClient::new(worker_a2_channel.clone());
    let mut worker_a3_client = WorkerClient::new(worker_a3_channel.clone());
    let mut worker_foreign_client = WorkerClient::new(worker_foreign_channel.clone());
    let mut worker_b_client = WorkerClient::new(worker_b_channel.clone());
    let mut worker_c_client = WorkerClient::new(worker_c_channel.clone());
    let mut coord1_client = CoordClient::new(coord1_channel.clone());
    let mut coord2_client = CoordClient::new(coord2_channel.clone());
    let mut registry_client = WorkerClient::new(coord2_channel.clone());

    // Worker Register -> MarkReady (wrong revision/digest first) -> Renew.
    let w_deadline = || shift(clock.now().unwrap(), 20);
    // A valid enrollment with no current member does not grant metadata reads.
    metadata_reads::denied(&coord2_channel, &source_route, w_deadline()).await;
    let receipt = worker_mutate(
        &mut worker_a1_client,
        true,
        &worker_route,
        b"w-a1-register",
        &w_a1,
        WorkerAction::Register {
            mode: RegisterMode::Initial,
            expected: None,
            registration: worker_registration(&w_a1),
            lease_millis: 60_000,
        },
        w_deadline(),
    )
    .await;
    let registered = worker_member(&receipt);
    assert_eq!(registered.lease.as_ref().unwrap().lifecycle, 1);
    let fence_a1 = member_fence(registered);
    assert_eq!(fence_a1.generation, 1);
    assert_eq!(fence_a1.token, 1);
    let registration_revision = registered
        .lease
        .as_ref()
        .unwrap()
        .registration_revision
        .unwrap();
    let record_sha: [u8; 32] = registered
        .lease
        .as_ref()
        .unwrap()
        .registration_record_sha256
        .clone()
        .try_into()
        .unwrap();
    // Duplicate initial registration is fenced and never replaces state.
    let duplicate = worker_mutate(
        &mut worker_a1_client,
        true,
        &worker_route,
        b"w-a1-duplicate",
        &w_a1,
        WorkerAction::Register {
            mode: RegisterMode::Initial,
            expected: None,
            registration: worker_registration(&w_a1),
            lease_millis: 60_000,
        },
        w_deadline(),
    )
    .await;
    assert_eq!(
        worker_rejected(&duplicate),
        wire::worker_mutation_rejected::Reason::Fenced as i32
    );
    // MarkReady with the wrong registration revision or digest fails closed.
    let wrong_revision = worker_mutate(
        &mut worker_a1_client,
        false,
        &worker_route,
        b"w-a1-ready-rev",
        &w_a1,
        WorkerAction::MarkReady {
            expected: fence_a1.clone(),
            registration_revision: registration_revision + 1,
            registration_record_sha256: record_sha,
        },
        w_deadline(),
    )
    .await;
    assert_eq!(
        worker_rejected(&wrong_revision),
        wire::worker_mutation_rejected::Reason::QualificationMismatch as i32
    );
    let wrong_digest = worker_mutate(
        &mut worker_a1_client,
        false,
        &worker_route,
        b"w-a1-ready-sha",
        &w_a1,
        WorkerAction::MarkReady {
            expected: fence_a1.clone(),
            registration_revision,
            registration_record_sha256: [9; 32],
        },
        w_deadline(),
    )
    .await;
    assert_eq!(
        worker_rejected(&wrong_digest),
        wire::worker_mutation_rejected::Reason::QualificationMismatch as i32
    );
    let ready = worker_mutate(
        &mut worker_a1_client,
        false,
        &worker_route,
        b"w-a1-ready",
        &w_a1,
        WorkerAction::MarkReady {
            expected: fence_a1.clone(),
            registration_revision,
            registration_record_sha256: record_sha,
        },
        w_deadline(),
    )
    .await;
    assert_eq!(
        worker_member(&ready).lease.as_ref().unwrap().lifecycle,
        2
    );
    let renewed = worker_mutate(
        &mut worker_a1_client,
        false,
        &worker_route,
        b"w-a1-renew",
        &w_a1,
        WorkerAction::Renew {
            expected: fence_a1.clone(),
            lease_millis: 60_000,
        },
        w_deadline(),
    )
    .await;
    assert_eq!(worker_member(&renewed).lease.as_ref().unwrap().lifecycle, 2);
    // Exact Worker self-read: the replacement process resolves its own current
    // predecessor fence before Replace; no other Worker or route is readable.
    let self_predecessor = worker_a2_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(wire_route(&worker_route)),
            worker_id: "worker-a".into(),
            expected: None,
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    let self_applied = match &self_predecessor.result {
        Some(wire::get_worker_response::Result::Observation(obs)) =>
            obs.cut.as_ref().unwrap().applied.clone().unwrap(),
        other => panic!("self-read has no original applied revision: {other:?}"),
    };
    let denied_minimum = worker_a2_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(wire_route(&worker_route)),
            worker_id: "worker-a".into(),
            expected: None,
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: Some(self_applied),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(denied_minimum.result,
        Some(wire::get_worker_response::Result::Unavailable(u)) if u.reason == 4
    ));
    match self_predecessor.result {
        Some(wire::get_worker_response::Result::Observation(obs)) => match obs.value {
            Some(wire::worker_point_observation::Value::Member(m)) => {
                assert_eq!(m.lease.as_ref().unwrap().fence, Some(wire_worker_fence(&fence_a1)));
                assert_eq!(m.lease.as_ref().unwrap().lifecycle, 2);
            }
            other => panic!("replacement process predecessor read failed: {other:?}"),
        },
        other => panic!("replacement process predecessor read failed: {other:?}"),
    }
    // Worker self-read never accepts expected/minimum and never reads another Worker.
    let denied_worker_expected = worker_a2_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(wire_route(&worker_route)),
            worker_id: "worker-a".into(),
            expected: Some(wire_worker_fence(&fence_a1)),
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    match denied_worker_expected.result {
        Some(wire::get_worker_response::Result::Unavailable(u)) => assert_eq!(u.reason, 4),
        other => panic!("Worker self-read with expected fence must be denied: {other:?}"),
    }
    for worker_id in ["worker-b", "missing-worker"] {
        let denied_other = worker_a2_client
            .get_worker(wire::GetWorkerRequest {
                route: Some(wire_route(&worker_route)),
                worker_id: worker_id.into(),
                expected: None,
                absolute_deadline: Some(wire_time(w_deadline())),
                minimum_applied: None,
            })
            .await
            .unwrap()
            .into_inner();
        match denied_other.result {
            Some(wire::get_worker_response::Result::Unavailable(u)) => assert_eq!(u.reason, 4),
            other => panic!("Worker self-read of another Worker must be denied: {other:?}"),
        }
    }
    let mut wrong_self_route = worker_route.clone();
    wrong_self_route.directory_revision += 1;
    let denied_route = worker_a2_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(wire_route(&wrong_self_route)),
            worker_id: "worker-a".into(),
            expected: None,
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        denied_route.result,
        Some(wire::get_worker_response::Result::Unavailable(u)) if u.reason != 0
    ));
    // Replacement by a new enrolled process of the same worker id fences the
    // predecessor generation; the old process and old fence are then rejected.
    let replaced = worker_mutate(
        &mut worker_a2_client,
        true,
        &worker_route,
        b"w-a2-replace",
        &w_a2,
        WorkerAction::Register {
            mode: RegisterMode::Replace,
            expected: Some(fence_a1.clone()),
            registration: worker_registration(&w_a2),
            lease_millis: 60_000,
        },
        w_deadline(),
    )
    .await;
    let replaced_member = worker_member(&replaced);
    let fence_a2 = member_fence(replaced_member);
    assert_eq!(fence_a2.generation, 2);
    assert_eq!(fence_a2.token, 2);
    assert_eq!(fence_a2.identity.incarnation_id, w_a2.incarnation_id);
    let stale_renew = worker_mutate(
        &mut worker_a1_client,
        false,
        &worker_route,
        b"w-a1-stale-renew",
        &w_a1,
        WorkerAction::Renew {
            expected: fence_a1.clone(),
            lease_millis: 60_000,
        },
        w_deadline(),
    )
    .await;
    assert_eq!(
        worker_rejected(&stale_renew),
        wire::worker_mutation_rejected::Reason::Fenced as i32
    );
    let a2_registration_revision = replaced_member
        .lease
        .as_ref()
        .unwrap()
        .registration_revision
        .unwrap();
    let a2_record_sha: [u8; 32] = replaced_member
        .lease
        .as_ref()
        .unwrap()
        .registration_record_sha256
        .clone()
        .try_into()
        .unwrap();
    let a2_ready = worker_mutate(
        &mut worker_a2_client,
        false,
        &worker_route,
        b"w-a2-ready",
        &w_a2,
        WorkerAction::MarkReady {
            expected: fence_a2.clone(),
            registration_revision: a2_registration_revision,
            registration_record_sha256: a2_record_sha,
        },
        w_deadline(),
    )
    .await;
    assert_eq!(
        worker_member(&a2_ready).lease.as_ref().unwrap().lifecycle,
        2
    );
    let a2_renew = worker_mutate(
        &mut worker_a2_client,
        false,
        &worker_route,
        b"w-a2-renew",
        &w_a2,
        WorkerAction::Renew {
            expected: fence_a2.clone(),
            lease_millis: 60_000,
        },
        w_deadline(),
    )
    .await;
    assert_eq!(
        worker_member(&a2_renew).lease.as_ref().unwrap().lifecycle,
        2
    );
    let self_current = worker_a2_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(wire_route(&worker_route)),
            worker_id: "worker-a".into(),
            expected: None,
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    match self_current.result {
        Some(wire::get_worker_response::Result::Observation(obs)) => match obs.value {
            Some(wire::worker_point_observation::Value::Member(m)) => {
                assert_eq!(m.lease.as_ref().unwrap().fence, Some(wire_worker_fence(&fence_a2)));
                assert_eq!(m.lease.as_ref().unwrap().lifecycle, 2);
            }
            other => panic!("Worker current self-read failed: {other:?}"),
        },
        other => panic!("Worker current self-read failed: {other:?}"),
    }
    // Complete drain/unregister lifecycle on worker-b.
    let b_register = worker_mutate(
        &mut worker_b_client,
        true,
        &worker_route,
        b"w-b-register",
        &w_b,
        WorkerAction::Register {
            mode: RegisterMode::Initial,
            expected: None,
            registration: worker_registration(&w_b),
            lease_millis: 60_000,
        },
        w_deadline(),
    )
    .await;
    let b_member = worker_member(&b_register);
    let fence_b = member_fence(b_member);
    let b_registration_revision = b_member
        .lease
        .as_ref()
        .unwrap()
        .registration_revision
        .unwrap();
    let b_record_sha: [u8; 32] = b_member
        .lease
        .as_ref()
        .unwrap()
        .registration_record_sha256
        .clone()
        .try_into()
        .unwrap();
    let _ = worker_mutate(
        &mut worker_b_client,
        false,
        &worker_route,
        b"w-b-ready",
        &w_b,
        WorkerAction::MarkReady {
            expected: fence_b.clone(),
            registration_revision: b_registration_revision,
            registration_record_sha256: b_record_sha,
        },
        w_deadline(),
    )
    .await;
    let _ = worker_mutate(
        &mut worker_b_client,
        false,
        &worker_route,
        b"w-b-renew",
        &w_b,
        WorkerAction::Renew {
            expected: fence_b.clone(),
            lease_millis: 60_000,
        },
        w_deadline(),
    )
    .await;
    let b_drain = worker_mutate(
        &mut worker_b_client,
        false,
        &worker_route,
        b"w-b-drain",
        &w_b,
        WorkerAction::BeginDrain {
            expected: fence_b.clone(),
        },
        w_deadline(),
    )
    .await;
    assert_eq!(
        worker_member(&b_drain).lease.as_ref().unwrap().lifecycle,
        3
    );
    let b_unregister = worker_mutate(
        &mut worker_b_client,
        false,
        &worker_route,
        b"w-b-unregister",
        &w_b,
        WorkerAction::Unregister {
            expected: fence_b.clone(),
        },
        w_deadline(),
    )
    .await;
    assert_eq!(
        worker_member(&b_unregister).lease.as_ref().unwrap().lifecycle,
        4
    );
    // Short lease used later for real clock-expiry rejection.
    let c_register = worker_mutate(
        &mut worker_c_client,
        true,
        &worker_route,
        b"w-c-register",
        &w_c,
        WorkerAction::Register {
            mode: RegisterMode::Initial,
            expected: None,
            registration: worker_registration(&w_c),
            lease_millis: 1500,
        },
        w_deadline(),
    )
    .await;
    let fence_c = member_fence(worker_member(&c_register));

    // Coordinator membership enrollment and lifecycle including replacement.
    let read_enrollment = |client: &mut CoordClient,
                           route: &meta_protocol::command_model::MetaScopeRoute,
                           deadline: InstantValue| {
        let mut client = client.clone();
        let route = route.clone();
        async move {
            let reply = client
                .read_coordinator_enrollment(wire::ReadCoordinatorEnrollmentRequest {
                    route: Some(wire_route(&route)),
                    absolute_deadline: Some(wire_time(deadline)),
                })
                .await
                .unwrap()
                .into_inner();
            match reply.result {
                Some(wire::read_coordinator_enrollment_response::Result::Enrollment(e)) => e,
                other => panic!("coordinator enrollment read failed: {other:?}"),
            }
        }
    };
    let coord1_enrollment = read_enrollment(&mut coord1_client, &coord_route, w_deadline()).await;
    let coord1_rev = coord1_enrollment.enrollment_revision.unwrap();
    assert_eq!(coord1_enrollment.certificate_sha256, coord1_leaf.to_vec());
    let coord2_enrollment = read_enrollment(&mut coord2_client, &coord_route, w_deadline()).await;
    let coord2_rev = coord2_enrollment.enrollment_revision.unwrap();
    assert_eq!(coord2_enrollment.certificate_sha256, coord2_leaf.to_vec());
    let coord_reg = CoordinatorRegistration {
        identity: CoordinatorIdentity {
            coordinator_id: "coordinator-a".into(),
            incarnation: "inc-one".into(),
        },
        host: "coordinator.example".into(),
        http_port: 8080,
        capabilities: None,
    };
    let coord1_register_deadline = shift(clock.now().unwrap(), 20);
    let (action, wire_action) = coord_register(coord_reg.clone(), None, 60_000);
    let coord1_register_request = coord_request(
        &coord_route,
        coord1_leaf,
        coord1_rev,
        b"coord-register-1",
        coord1_register_deadline,
        action,
        wire_action,
    );
    let coord1_register_reply = coord1_client
        .mutate_coordinator_membership(coord1_register_request.clone())
        .await
        .unwrap()
        .into_inner();
    let coord1_register_receipt = coord_receipt(coord1_register_reply);
    assert_eq!(coord1_register_receipt.lifecycle, 1);
    let fence1 = fence_from_wire(coord1_register_receipt.fence.as_ref().unwrap());
    assert_eq!(fence1.generation, 1);
    assert_eq!(fence1.token, 1);
    // Renew with the exact current fence advances member version.
    let (action, wire_action) = coord_renew(fence1.clone(), 60_000);
    let renew1 = coord_receipt(
        coord_mutate(
            &mut coord1_client,
            &coord_route,
            coord1_leaf,
            coord1_rev,
            b"coord-renew-1",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(renew1.lifecycle, 1);
    assert_eq!(
        renew1.member_version.unwrap(),
        coord1_register_receipt.member_version.unwrap() + 1
    );
    // Wrong fence on renew is rejected without advancing membership.
    let mut wrong_fence = fence1.clone();
    wrong_fence.token += 1;
    let (action, wire_action) = coord_renew(wrong_fence, 60_000);
    let wrong_renew = coord_rejected(
        coord_mutate(
            &mut coord1_client,
            &coord_route,
            coord1_leaf,
            coord1_rev,
            b"coord-renew-wrong",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(wrong_renew, 6); // INVALID_TRANSITION
    // BeginDrain -> Retire on the exact fence, then reject post-retire renew.
    let (action, wire_action) = coord_drain(fence1.clone());
    let drained = coord_receipt(
        coord_mutate(
            &mut coord1_client,
            &coord_route,
            coord1_leaf,
            coord1_rev,
            b"coord-drain-1",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(drained.lifecycle, 3);
    metadata_reads::denied(&coord1_channel, &source_route, w_deadline()).await;
    let (action, wire_action) = coord_retire(fence1.clone());
    let retired = coord_receipt(
        coord_mutate(
            &mut coord1_client,
            &coord_route,
            coord1_leaf,
            coord1_rev,
            b"coord-retire-1",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(retired.lifecycle, 4);
    let (action, wire_action) = coord_renew(fence1.clone(), 60_000);
    let retired_renew = coord_rejected(
        coord_mutate(
            &mut coord1_client,
            &coord_route,
            coord1_leaf,
            coord1_rev,
            b"coord-renew-retired",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(retired_renew, 5); // FENCED
    // Replacement by a new enrolled process of the same coordinator id.
    let coord2_reg = CoordinatorRegistration {
        identity: CoordinatorIdentity {
            coordinator_id: "coordinator-a".into(),
            incarnation: "inc-two".into(),
        },
        host: "coordinator.example".into(),
        http_port: 8080,
        capabilities: None,
    };
    let (action, wire_action) = coord_register(coord2_reg.clone(), Some(fence1.clone()), 60_000);
    let replaced = coord_receipt(
        coord_mutate(
            &mut coord2_client,
            &coord_route,
            coord2_leaf,
            coord2_rev,
            b"coord-replace",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(replaced.lifecycle, 1);
    let fence2 = fence_from_wire(replaced.fence.as_ref().unwrap());
    assert_eq!(fence2.generation, 2);
    assert_eq!(fence2.token, 2);
    let (action, wire_action) = coord_renew(fence1.clone(), 60_000);
    let old_fence_renew = coord_rejected(
        coord_mutate(
            &mut coord1_client,
            &coord_route,
            coord1_leaf,
            coord1_rev,
            b"coord-renew-old-fence",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(old_fence_renew, 5); // FENCED
    // Resolve exact original receipt and a known-missing operation.
    let resolve_reply = coord1_client
        .resolve_coordinator_membership(wire::ResolveCoordinatorMembershipRequest {
            original: Some(coord1_register_request.clone()),
            status_deadline: Some(wire_time(w_deadline())),
        })
        .await
        .unwrap()
        .into_inner();
    match resolve_reply.result {
        Some(wire::resolve_coordinator_membership_response::Result::Receipt(r)) => {
            assert_eq!(r.operation_id, coord1_register_receipt.operation_id);
            assert_eq!(r.applied_revision, coord1_register_receipt.applied_revision);
            assert_eq!(r.fence, coord1_register_receipt.fence);
        }
        other => panic!("coordinator receipt resolve failed: {other:?}"),
    }
    let mut missing_request = coord1_register_request.clone();
    missing_request.operation_id = b"coord-never-committed".to_vec();
    let missing_intent = CoordinatorMembershipIntent {
        operation_id: missing_request.operation_id.clone(),
        certificate_sha256: coord1_leaf,
        enrollment_revision: coord1_rev,
        absolute_deadline: from_wire_time(missing_request.absolute_deadline.as_ref().unwrap()),
        action: CoordinatorMembershipAction::Register {
            registration: coord_reg.clone(),
            expected: None,
            lease_millis: 60_000,
        },
    };
    missing_request.intent_sha256 = missing_intent.digest().unwrap().to_vec();
    let missing_reply = coord1_client
        .resolve_coordinator_membership(wire::ResolveCoordinatorMembershipRequest {
            original: Some(missing_request),
            status_deadline: Some(wire_time(w_deadline())),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        missing_reply.result,
        Some(wire::resolve_coordinator_membership_response::Result::Missing(_))
    ));
    // Negative authority: a Worker TLS identity is not a Coordinator.
    let mut denied_coord = CoordClient::new(worker_c_channel.clone());
    let denied_enrollment = denied_coord
        .read_coordinator_enrollment(wire::ReadCoordinatorEnrollmentRequest {
            route: Some(wire_route(&coord_route)),
            absolute_deadline: Some(wire_time(w_deadline())),
        })
        .await
        .unwrap()
        .into_inner();
    match denied_enrollment.result {
        Some(wire::read_coordinator_enrollment_response::Result::Unavailable(u)) => {
            assert_eq!(u.reason, 4) // PERMISSION_DENIED
        }
        other => panic!("worker TLS coordinator enrollment read should be denied: {other:?}"),
    }
    // Read the exact catalog baseline + seal as the registered Coordinator.
    let baseline_reply = coord2_client
        .read_coordinator_catalog_baseline(wire::ReadCoordinatorCatalogBaselineRequest {
            registry_route: Some(wire_route(&coord_route)),
            expected: Some(wire_fence(&fence2)),
            absolute_deadline: Some(wire_time(w_deadline())),
            max_page_records: Some(16),
            max_response_bytes: Some(1024 * 1024),
            start: Some(wire::read_coordinator_catalog_baseline_request::Start::Fresh(
                wire::StartWorkerList {},
            )),
        })
        .await
        .unwrap()
        .into_inner();
    let complete = match baseline_reply.result {
        Some(wire::read_coordinator_catalog_baseline_response::Result::Page(page)) => {
            match page.continuation {
                Some(wire::coordinator_catalog_baseline_page::Continuation::Complete(c)) => c,
                other => panic!("catalog baseline did not complete: {other:?}"),
            }
        }
        other => panic!("catalog baseline failed: {other:?}"),
    };
    let baseline_wire = complete.baseline.clone().expect("baseline");
    let baseline_rust = baseline_from_wire(&baseline_wire);
    // Tampered baseline is rejected as superseded and keeps Registered state.
    let mut tampered_wire = baseline_wire.clone();
    tampered_wire.catalog_count = Some(tampered_wire.catalog_count.unwrap() + 1);
    let tampered_rust = baseline_from_wire(&tampered_wire);
    let (action, wire_action) = coord_mark_ready(
        fence2.clone(),
        tampered_rust,
        tampered_wire,
        complete.completed_seal.clone(),
    );
    let tampered = coord_rejected(
        coord_mutate(
            &mut coord2_client,
            &coord_route,
            coord2_leaf,
            coord2_rev,
            b"coord-ready-tampered",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(tampered, 8); // BASELINE_SUPERSEDED
    metadata_reads::denied(&coord2_channel, &source_route, w_deadline()).await;
    let (action, wire_action) = coord_mark_ready(
        fence2.clone(),
        baseline_rust,
        baseline_wire.clone(),
        complete.completed_seal.clone(),
    );
    let ready_coord = coord_receipt(
        coord_mutate(
            &mut coord2_client,
            &coord_route,
            coord2_leaf,
            coord2_rev,
            b"coord-ready",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(ready_coord.lifecycle, 2);
    assert_eq!(ready_coord.fence, Some(wire_fence(&fence2)));
    // A Coordinator renewal changes the authenticated membership cut even
    // when the process, credential, route and original page budget still match.
    let worker_route_wire = wire_route(&worker_route);
    let fresh_worker_list = || wire::ListWorkersRequest {
        route: Some(worker_route_wire.clone()),
        absolute_deadline: Some(wire_time(w_deadline())),
        max_members: Some(1),
        max_response_bytes: Some(1024 * 1024),
        start: Some(wire::list_workers_request::Start::Fresh(wire::StartWorkerList {})),
        minimum_applied: None,
    };
    let mut prior = fresh_worker_list();
    let first = registry_client.list_workers(prior.clone()).await.unwrap().into_inner();
    let Some(wire::list_workers_response::Result::Page(first)) = first.result else {
        panic!("expected a Worker page before renewal");
    };
    assert_eq!(first.members.len(), 1);
    let prior_expiry = from_wire_time(first.cut.as_ref().unwrap().expires_at.as_ref().unwrap());
    let Some(wire::worker_list_page::Continuation::NextPageToken(token)) = first.continuation else {
        panic!("expected a retained Worker pin before renewal");
    };
    prior.start = Some(wire::list_workers_request::Start::PageToken(token));
    let (action, wire_action) = coord_renew(fence2.clone(), 60_000);
    let ready_renew = coord_receipt(
        coord_mutate(
            &mut coord2_client,
            &coord_route,
            coord2_leaf,
            coord2_rev,
            b"coord-ready-renew",
            w_deadline(),
            action,
            wire_action,
        )
        .await,
    );
    assert_eq!(ready_renew.lifecycle, 2);
    assert_eq!(ready_renew.fence, ready_coord.fence);
    assert_eq!(ready_renew.member_version.unwrap(), ready_coord.member_version.unwrap() + 1);
    let invalidated = registry_client.list_workers(prior).await.unwrap().into_inner();
    assert!(clock.now().unwrap() < prior_expiry);
    assert!(matches!(
        invalidated.result,
        Some(wire::list_workers_response::Result::ResyncRequired(_))
    ));
    metadata_reads::ready(&coord2_channel, &source_route, w_deadline(), &ready_renew).await;
    metadata_reads::denied(&coord1_channel, &source_route, w_deadline()).await;
    metadata_reads::denied(&worker_c_channel, &source_route, w_deadline()).await;

    // Real generated Worker Registry List/Get/Watch on the same listener,
    // authenticated by the current Ready Coordinator mTLS leaf.
    let mut list_request = fresh_worker_list();
    let mut first_page_token = None;
    let mut member_names = Vec::new();
    let completed_cursor;
    let mut page_count = 0usize;
    let mut first_cut = None;
    loop {
        let reply = registry_client
            .list_workers(list_request.clone())
            .await
            .unwrap()
            .into_inner();
        let page = match reply.result {
            Some(wire::list_workers_response::Result::Page(page)) => page,
            other => panic!("worker list failed: {other:?}"),
        };
        let cut = page.cut.clone().expect("list cut");
        if let Some(previous) = &first_cut {
            assert_eq!(&cut, previous);
        } else {
            first_cut = Some(cut.clone());
        }
        assert_eq!(cut.route, Some(worker_route_wire.clone()));
        for member in &page.members {
            let registration = member.registration.as_ref().expect("registration");
            member_names.push(registration.identity.as_ref().unwrap().worker_id.clone());
            assert_eq!(member.transport_fenced, Some(false));
            assert!(member.lease.is_some());
        }
        page_count += 1;
        match page.continuation {
            Some(wire::worker_list_page::Continuation::NextPageToken(token)) => {
                if first_page_token.is_none() {
                    first_page_token = Some(token.clone());
                }
                list_request.start = Some(wire::list_workers_request::Start::PageToken(token));
            }
            Some(wire::worker_list_page::Continuation::CompleteWatchCursor(cursor)) => {
                completed_cursor = Some(cursor);
                break;
            }
            None => panic!("worker list page without continuation"),
        }
    }
    assert_eq!(page_count, 3);
    assert_eq!(member_names, vec!["worker-a", "worker-b", "worker-c"]);
    let cursor = completed_cursor.expect("complete watch cursor");
    assert_eq!(cursor.route, Some(worker_route_wire.clone()));
    assert!(!cursor.sealed_token.is_empty());
    // Consumed page token cannot be replayed; stale route requires resync.
    let replay = registry_client
        .list_workers(wire::ListWorkersRequest {
            route: Some(worker_route_wire.clone()),
            absolute_deadline: Some(wire_time(w_deadline())),
            max_members: Some(1),
            max_response_bytes: Some(1024 * 1024),
            start: Some(wire::list_workers_request::Start::PageToken(
                first_page_token.unwrap(),
            )),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        replay.result,
        Some(wire::list_workers_response::Result::ResyncRequired(_))
    ));
    let mut stale_route = worker_route.clone();
    stale_route.directory_revision += 1;
    let stale_list = registry_client
        .list_workers(wire::ListWorkersRequest {
            route: Some(wire_route(&stale_route)),
            absolute_deadline: Some(wire_time(w_deadline())),
            max_members: Some(8),
            max_response_bytes: Some(1024 * 1024),
            start: Some(wire::list_workers_request::Start::Fresh(wire::StartWorkerList {})),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        stale_list.result,
        Some(wire::list_workers_response::Result::ResyncRequired(_))
    ));
    // Point reads: current Ready member, fenced retired predecessor, known absence.
    let get = |room_route: &meta_protocol::command_model::MetaScopeRoute,
               worker_id: &str,
               expected: Option<&WorkerFence>| {
        let route = route_wire_owned(room_route);
        let worker_id = worker_id.to_owned();
        let expected = expected.cloned();
        let deadline = w_deadline();
        let mut client = registry_client.clone();
        async move {
            client
                .get_worker(wire::GetWorkerRequest {
                    route: Some(route),
                    worker_id,
                    expected: expected.as_ref().map(wire_worker_fence),
                    absolute_deadline: Some(wire_time(deadline)),
                    minimum_applied: None,
                })
                .await
                .unwrap()
                .into_inner()
        }
    };
    let point_member = get(&worker_route, "worker-a", Some(&fence_a2)).await;
    match point_member.result {
        Some(wire::get_worker_response::Result::Observation(obs)) => match obs.value {
            Some(wire::worker_point_observation::Value::Member(member)) => {
                assert_eq!(member.lease.as_ref().unwrap().lifecycle, 2);
                assert_eq!(member.transport_fenced, Some(false));
            }
            other => panic!("expected current worker-a member: {other:?}"),
        },
        other => panic!("get worker failed: {other:?}"),
    }
    let point_fenced = get(&worker_route, "worker-b", Some(&fence_b)).await;
    match point_fenced.result {
        Some(wire::get_worker_response::Result::Observation(obs)) => match obs.value {
            Some(wire::worker_point_observation::Value::Fenced(f)) => {
                let expected = f.expected.expect("expected fence");
                assert_eq!(expected.identity.unwrap().worker_id, "worker-b");
            }
            other => panic!("expected fenced worker-b: {other:?}"),
        },
        other => panic!("get worker failed: {other:?}"),
    }
    let point_absent = get(&worker_route, "missing-worker", None).await;
    match point_absent.result {
        Some(wire::get_worker_response::Result::Observation(obs)) => {
            assert!(matches!(
                obs.value,
                Some(wire::worker_point_observation::Value::Absent(_))
            ));
        }
        other => panic!("get absent worker failed: {other:?}"),
    }
    // Watch: create two new committed events after the List snapshot cursor,
    // then consume both with max_events=1 and an authenticated sealed cursor.
    for (index, op) in [b"w-a2-watch-1".as_slice(), b"w-a2-watch-2".as_slice()]
        .into_iter()
        .enumerate()
    {
        let renewed = worker_mutate(
            &mut worker_a2_client,
            false,
            &worker_route,
            op,
            &w_a2,
            WorkerAction::Renew {
                expected: fence_a2.clone(),
                lease_millis: 60_000,
            },
            w_deadline(),
        )
        .await;
        assert_eq!(
            worker_member(&renewed).lease.as_ref().unwrap().lifecycle,
            2,
            "watch event renewal {index}"
        );
    }
    let mut watch_cursor = cursor.clone();
    let mut watched = 0usize;
    let mut last_sequence = 0u64;
    loop {
        let mut stream = registry_client
            .watch_workers(wire::WatchWorkersRequest {
                route: Some(worker_route_wire.clone()),
                absolute_deadline: Some(wire_time(w_deadline())),
                cursor: Some(watch_cursor.clone()),
                max_events: Some(1),
                max_response_bytes: Some(1024 * 1024),
            })
            .await
            .unwrap()
            .into_inner();
        let reply = stream.message().await.unwrap().expect("watch response");
        let page = match reply.result {
            Some(wire::watch_workers_response::Result::Page(page)) => page,
            other => panic!("watch failed: {other:?}"),
        };
        for event in &page.events {
            let position = event.position.as_ref().expect("position");
            let sequence = position.sequence.unwrap();
            if watched > 0 {
                assert_eq!(sequence, last_sequence + 1);
            }
            last_sequence = sequence;
            let lease = event.lease.as_ref().expect("lease");
            assert_eq!(
                lease.fence.as_ref().unwrap().identity.as_ref().unwrap().worker_id,
                "worker-a"
            );
            watched += 1;
        }
        let next = page.next.expect("next cursor");
        let has_more = page.has_more.unwrap_or(false);
        watch_cursor = next;
        if !has_more {
            break;
        }
        assert!(watched <= 2);
    }
    assert_eq!(watched, 2);
    // Tampered sealed cursor cannot be reused and fails closed with resync.
    let mut tampered_cursor = cursor.clone();
    tampered_cursor.sealed_token[0] ^= 1;
    let mut tampered_stream = registry_client
        .watch_workers(wire::WatchWorkersRequest {
            route: Some(worker_route_wire.clone()),
            absolute_deadline: Some(wire_time(w_deadline())),
            cursor: Some(tampered_cursor),
            max_events: Some(8),
            max_response_bytes: Some(1024 * 1024),
        })
        .await
        .unwrap()
        .into_inner();
    let tampered_watch = tampered_stream.message().await.unwrap().expect("watch response");
    assert!(matches!(
        tampered_watch.result,
        Some(wire::watch_workers_response::Result::ResyncRequired(_))
    ));
    // Negative reads: worker TLS identity cannot read another Worker and
    // Worker self-read never grants List/Watch/peer verification.
    let denied_point = worker_c_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(worker_route_wire.clone()),
            worker_id: "worker-a".into(),
            expected: None,
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    match denied_point.result {
        Some(wire::get_worker_response::Result::Unavailable(u)) => assert_eq!(u.reason, 4),
        other => panic!("worker TLS read should be denied: {other:?}"),
    }
    // An enrolled Worker certificate with the same logical id but a foreign
    // admission domain cannot read the current member record.
    let foreign_domain_point = worker_foreign_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(worker_route_wire.clone()),
            worker_id: "worker-a".into(),
            expected: None,
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    match foreign_domain_point.result {
        Some(wire::get_worker_response::Result::Unavailable(u)) => assert_eq!(u.reason, 4),
        other => panic!("foreign admission-domain Worker self-read must be denied: {other:?}"),
    }
    // A Worker may read its own exact retired or non-Ready current member;
    // the response preserves the real lifecycle and never becomes Fenced for expected=None.
    let self_retired = worker_b_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(worker_route_wire.clone()),
            worker_id: "worker-b".into(),
            expected: None,
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    match self_retired.result {
        Some(wire::get_worker_response::Result::Observation(obs)) => match obs.value {
            Some(wire::worker_point_observation::Value::Member(m)) => {
                assert_eq!(m.lease.as_ref().unwrap().fence, Some(wire_worker_fence(&fence_b)));
                assert_eq!(m.lease.as_ref().unwrap().lifecycle, 4);
            }
            other => panic!("retired Worker self-read failed: {other:?}"),
        },
        other => panic!("retired Worker self-read failed: {other:?}"),
    }
    let self_registered = worker_c_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(worker_route_wire.clone()),
            worker_id: "worker-c".into(),
            expected: None,
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    match self_registered.result {
        Some(wire::get_worker_response::Result::Observation(obs)) => match obs.value {
            Some(wire::worker_point_observation::Value::Member(m)) => {
                assert_eq!(m.lease.as_ref().unwrap().fence, Some(wire_worker_fence(&fence_c)));
                assert_eq!(m.lease.as_ref().unwrap().lifecycle, 1);
            }
            other => panic!("non-Ready Worker self-read failed: {other:?}"),
        },
        other => panic!("non-Ready Worker self-read failed: {other:?}"),
    }
    let denied_list = worker_a2_client
        .list_workers(wire::ListWorkersRequest {
            route: Some(worker_route_wire.clone()),
            absolute_deadline: Some(wire_time(w_deadline())),
            max_members: Some(1),
            max_response_bytes: Some(1024 * 1024),
            start: Some(wire::list_workers_request::Start::Fresh(wire::StartWorkerList {})),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    match denied_list.result {
        Some(wire::list_workers_response::Result::Unavailable(u)) => assert_eq!(u.reason, 4),
        other => panic!("Worker TLS List must be denied: {other:?}"),
    }
    let mut denied_watch_stream = worker_a2_client
        .watch_workers(wire::WatchWorkersRequest {
            route: Some(worker_route_wire.clone()),
            absolute_deadline: Some(wire_time(w_deadline())),
            cursor: Some(cursor.clone()),
            max_events: Some(1),
            max_response_bytes: Some(1024 * 1024),
        })
        .await
        .unwrap()
        .into_inner();
    let denied_watch = denied_watch_stream.message().await.unwrap().expect("watch response");
    match denied_watch.result {
        Some(wire::watch_workers_response::Result::Unavailable(u)) => assert_eq!(u.reason, 4),
        other => panic!("Worker TLS Watch must be denied: {other:?}"),
    }
    let denied_telemetry_peer = worker_a2_client
        .verify_worker_telemetry_peer(wire::VerifyWorkerTelemetryPeerRequest {
            route: Some(worker_route_wire.clone()),
            original_leaf_sha256: vec![5; 32],
            expected: Some(wire::WorkerProcessIdentity {
                worker_id: w_a2.worker_id.clone(),
                admission_domain_id: w_a2.admission_domain_id.clone(),
                incarnation_id: w_a2.incarnation_id.clone(),
            }),
            absolute_deadline: Some(wire_time(w_deadline())),
        })
        .await
        .unwrap()
        .into_inner();
    match denied_telemetry_peer.result {
        Some(wire::verify_worker_telemetry_peer_response::Result::Unavailable(u)) => {
            assert_eq!(u.reason, 4)
        }
        other => panic!("Worker TLS VerifyWorkerTelemetryPeer must be denied: {other:?}"),
    }
    let denied_private_peer = worker_a2_client
        .verify_worker_private_peer(wire::VerifyWorkerPrivatePeerRequest {
            route: Some(worker_route_wire.clone()),
            original_leaf_sha256: vec![6; 32],
            expected: Some(wire::WorkerProcessIdentity {
                worker_id: w_a2.worker_id.clone(),
                admission_domain_id: w_a2.admission_domain_id.clone(),
                incarnation_id: w_a2.incarnation_id.clone(),
            }),
            absolute_deadline: Some(wire_time(w_deadline())),
            purpose: 1,
        })
        .await
        .unwrap()
        .into_inner();
    match denied_private_peer.result {
        Some(wire::verify_worker_private_peer_response::Result::Unavailable(u)) => {
            assert_eq!(u.reason, 4)
        }
        other => panic!("Worker TLS VerifyWorkerPrivatePeer must be denied: {other:?}"),
    }

    // Soft telemetry round-trip over the same production listener. Reporting
    // must not append any Raft log/revision; only the bounded service store changes.
    let mut point_before_client = registry_client.clone();
    let point_before = point_before_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(worker_route_wire.clone()),
            worker_id: "worker-a".into(),
            expected: Some(wire_worker_fence(&fence_a2)),
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    let applied_before = match point_before.result {
        Some(wire::get_worker_response::Result::Observation(obs)) => {
            obs.cut.expect("cut").applied.expect("applied")
        }
        other => panic!("pre-telemetry point read failed: {other:?}"),
    };
    // No registered member and a live member without a sample both return
    // an authorized absence. Neither can invent telemetry or advance Raft.
    for worker_id in ["worker-missing", "worker-a"] {
        assert_absent(
            worker_read_soft(&mut registry_client, &worker_route, worker_id, w_deadline()).await,
            worker_id,
        );
    }
    let sample_a2_seq1 = wire_soft_sample(1, 4096);
    let accepted = worker_report_soft(
        &mut worker_a2_client,
        &worker_route,
        &fence_a2,
        sample_a2_seq1.clone(),
        w_deadline(),
    )
    .await;
    assert!(report_accepted(&accepted), "Worker telemetry report rejected: {accepted:?}");
    let read_a2 = observation(
        worker_read_soft(&mut registry_client, &worker_route, "worker-a", w_deadline()).await,
    );
    assert_eq!(read_a2.worker_id, "worker-a");
    assert_eq!(read_a2.lease.as_ref().unwrap().fence, Some(wire_worker_fence(&fence_a2)));
    assert_eq!(read_a2.lease.as_ref().unwrap().lifecycle, 2);
    assert_eq!(read_a2.sample, Some(sample_a2_seq1.clone()));
    assert_eq!(read_a2.cut.as_ref().unwrap().applied, Some(applied_before.clone()));
    assert_eq!(
        read_a2.cut.as_ref().unwrap().expires_at,
        Some(wire_time(shift(advancing.current(), 5))),
    );
    let mut point_after_client = registry_client.clone();
    let point_after = point_after_client
        .get_worker(wire::GetWorkerRequest {
            route: Some(worker_route_wire.clone()),
            worker_id: "worker-a".into(),
            expected: Some(wire_worker_fence(&fence_a2)),
            absolute_deadline: Some(wire_time(w_deadline())),
            minimum_applied: None,
        })
        .await
        .unwrap()
        .into_inner();
    match point_after.result {
        Some(wire::get_worker_response::Result::Observation(obs)) => {
            assert_eq!(obs.cut.expect("cut").applied, Some(applied_before.clone()));
            match obs.value {
                Some(wire::worker_point_observation::Value::Member(m)) => {
                    assert_eq!(m.lease.as_ref().unwrap().fence, Some(wire_worker_fence(&fence_a2)))
                }
                other => panic!("post-telemetry Coordinator GetWorker changed: {other:?}"),
            }
        }
        other => panic!("post-telemetry Coordinator GetWorker failed: {other:?}"),
    }
    // Same exact fence requires strictly newer sample sequence.
    let stale_sequence = worker_report_soft(
        &mut worker_a2_client,
        &worker_route,
        &fence_a2,
        sample_a2_seq1.clone(),
        w_deadline(),
    )
    .await;
    assert!(matches!(
        stale_sequence.result,
        Some(wire::report_worker_soft_telemetry_response::Result::Unavailable(_))
    ));
    assert_eq!(
        observation(worker_read_soft(&mut registry_client, &worker_route, "worker-a", w_deadline()).await).sample,
        Some(sample_a2_seq1.clone())
    );
    let sample_a2_seq2 = wire_soft_sample(2, 8192);
    let accepted = worker_report_soft(
        &mut worker_a2_client,
        &worker_route,
        &fence_a2,
        sample_a2_seq2.clone(),
        w_deadline(),
    )
    .await;
    assert!(report_accepted(&accepted));
    assert_eq!(
        observation(worker_read_soft(&mut registry_client, &worker_route, "worker-a", w_deadline()).await).sample,
        Some(sample_a2_seq2.clone())
    );
    // Negative authorization: wrong fence, foreign admission domain, stale
    // route, non-Ready lease, Coordinator caller and Worker read calls.
    let wrong_fence = worker_report_soft(
        &mut worker_a2_client,
        &worker_route,
        &fence_a1,
        wire_soft_sample(3, 1024),
        w_deadline(),
    )
    .await;
    assert_eq!(report_reason(&wrong_fence), 4);
    let mut foreign_domain = fence_a2.clone();
    foreign_domain.identity.admission_domain_id = "00000000-0000-0000-0000-000000000099".into();
    let foreign_domain_report = worker_report_soft(
        &mut worker_a2_client,
        &worker_route,
        &foreign_domain,
        wire_soft_sample(4, 1024),
        w_deadline(),
    )
    .await;
    assert_eq!(report_reason(&foreign_domain_report), 4);
    let mut wrong_report_route = worker_route.clone();
    wrong_report_route.directory_revision += 1;
    let wrong_route_report = worker_report_soft(
        &mut worker_a2_client,
        &wrong_report_route,
        &fence_a2,
        wire_soft_sample(5, 1024),
        w_deadline(),
    )
    .await;
    assert!(matches!(
        wrong_route_report.result,
        Some(wire::report_worker_soft_telemetry_response::Result::Unavailable(_))
    ));
    let non_ready_report = worker_report_soft(
        &mut worker_c_client,
        &worker_route,
        &fence_c,
        wire_soft_sample(1, 1024),
        w_deadline(),
    )
    .await;
    assert_eq!(report_reason(&non_ready_report), 4);
    let coordinator_report = worker_report_soft(
        &mut registry_client,
        &worker_route,
        &fence_a2,
        wire_soft_sample(6, 1024),
        w_deadline(),
    )
    .await;
    assert_eq!(report_reason(&coordinator_report), 4);
    assert_eq!(
        read_unavailable_reason(
            &worker_read_soft(&mut worker_a2_client, &worker_route, "worker-b", w_deadline()).await
        ),
        4
    );
    assert_eq!(
        read_unavailable_reason(
            &worker_read_soft(&mut worker_a2_client, &worker_route, "worker-a", w_deadline()).await
        ),
        4
    );
    // Oversized collection, long text and zero sequence fail before any update.
    for invalid_sample in [
        wire::WorkerSoftTelemetry {
            cached_file_paths: vec!["/x".into(); 257],
            ..wire_soft_sample(7, 1024)
        },
        wire::WorkerSoftTelemetry {
            cached_file_paths: vec!["x".repeat(1025)],
            ..wire_soft_sample(7, 1024)
        },
        wire::WorkerSoftTelemetry {
            cached_file_paths: (0..256).map(|i| format!("{i:02}-{}", "x".repeat(180))).collect(),
            ..wire_soft_sample(7, 1024)
        },
        wire_soft_sample(0, 1024),
    ] {
        let rejected = worker_a2_client
            .report_worker_soft_telemetry(wire::ReportWorkerSoftTelemetryRequest {
                route: Some(wire_route(&worker_route)),
                expected: Some(wire_worker_fence(&fence_a2)),
                absolute_deadline: Some(wire_time(w_deadline())),
                sample: Some(invalid_sample),
            })
            .await
            .unwrap_err();
        assert_eq!(rejected.code(), Code::InvalidArgument);
    }
    assert_eq!(
        observation(worker_read_soft(&mut registry_client, &worker_route, "worker-a", w_deadline()).await).sample,
        Some(sample_a2_seq2.clone())
    );
    // Replacement process reads exact predecessor fence, then removes the old
    // fence sample before reporting under its new fence.
    let a3_register = worker_mutate(
        &mut worker_a3_client,
        true,
        &worker_route,
        b"w-a3-replace",
        &w_a3,
        WorkerAction::Register {
            mode: RegisterMode::Replace,
            expected: Some(fence_a2.clone()),
            registration: worker_registration(&w_a3),
            lease_millis: 60_000,
        },
        w_deadline(),
    )
    .await;
    let a3_member = worker_member(&a3_register);
    let fence_a3 = member_fence(a3_member);
    assert_eq!(fence_a3.generation, 3);
    let a3_registration_revision = a3_member.lease.as_ref().unwrap().registration_revision.unwrap();
    let a3_record_sha: [u8; 32] = a3_member
        .lease
        .as_ref()
        .unwrap()
        .registration_record_sha256
        .clone()
        .try_into()
        .unwrap();
    assert_absent(
        worker_read_soft(&mut registry_client, &worker_route, "worker-a", w_deadline()).await,
        "worker-a",
    );
    let a3_ready = worker_mutate(
        &mut worker_a3_client,
        false,
        &worker_route,
        b"w-a3-ready",
        &w_a3,
        WorkerAction::MarkReady {
            expected: fence_a3.clone(),
            registration_revision: a3_registration_revision,
            registration_record_sha256: a3_record_sha,
        },
        w_deadline(),
    )
    .await;
    assert_eq!(worker_member(&a3_ready).lease.as_ref().unwrap().lifecycle, 2);
    assert_absent(
        worker_read_soft(&mut registry_client, &worker_route, "worker-a", w_deadline()).await,
        "worker-a",
    );
    let sample_a3 = wire_soft_sample(1, 2048);
    let accepted = worker_report_soft(
        &mut worker_a3_client,
        &worker_route,
        &fence_a3,
        sample_a3.clone(),
        w_deadline(),
    )
    .await;
    assert!(report_accepted(&accepted));
    let read_a3 = observation(
        worker_read_soft(&mut registry_client, &worker_route, "worker-a", w_deadline()).await,
    );
    assert_eq!(read_a3.lease.as_ref().unwrap().fence, Some(wire_worker_fence(&fence_a3)));
    assert_eq!(read_a3.sample, Some(sample_a3.clone()));
    // Revocation of the enrolled Worker certificate denies the next report.
    let a3_revision = enrollment_revisions[&worker_a3_leaf];
    match mutate_root(
        &mut admin,
        wire::RootRecoveryMutationRequest {
            route: Some(wire_route(&root_route)),
            operation_id: Some(b"revoke-worker-a3".to_vec()),
            absolute_deadline: Some(deadline(30)),
            action: Some(wire::root_recovery_mutation_request::Action::Revoke(
                wire::RootRevokeActor {
                    certificate_sha256: worker_a3_leaf.to_vec(),
                    expected_enrollment_revision: Some(a3_revision),
                },
            )),
            original_admin_certificate_sha256: Some(admin_leaf.to_vec()),
            original_admin_enrollment_revision: Some(admin_rev),
        },
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Actor(r) => {
            assert_eq!(r.certificate_sha256, worker_a3_leaf.to_vec());
            assert_eq!(r.active, Some(false));
        }
        other => panic!("Worker revocation failed: {other:?}"),
    }
    let revoked_report = worker_report_soft(
        &mut worker_a3_client,
        &worker_route,
        &fence_a3,
        wire_soft_sample(2, 2048),
        w_deadline(),
    )
    .await;
    assert_eq!(report_reason(&revoked_report), 4);
    // Ready worker-c reports on its short lease, then real expiry removes it.
    let c_member = worker_member(&c_register);
    let c_registration_revision = c_member.lease.as_ref().unwrap().registration_revision.unwrap();
    let c_record_sha: [u8; 32] = c_member
        .lease
        .as_ref()
        .unwrap()
        .registration_record_sha256
        .clone()
        .try_into()
        .unwrap();
    let c_ready = worker_mutate(
        &mut worker_c_client,
        false,
        &worker_route,
        b"w-c-ready",
        &w_c,
        WorkerAction::MarkReady {
            expected: fence_c.clone(),
            registration_revision: c_registration_revision,
            registration_record_sha256: c_record_sha,
        },
        w_deadline(),
    )
    .await;
    assert_eq!(worker_member(&c_ready).lease.as_ref().unwrap().lifecycle, 2);
    let sample_c = wire_soft_sample(1, 512);
    let accepted = worker_report_soft(
        &mut worker_c_client,
        &worker_route,
        &fence_c,
        sample_c.clone(),
        w_deadline(),
    )
    .await;
    assert!(report_accepted(&accepted));
    let read_c = observation(worker_read_soft(&mut registry_client, &worker_route, "worker-c", w_deadline()).await);
    assert_eq!(read_c.sample, Some(sample_c.clone()));
    let original_expiry = read_c.lease.unwrap().committed_expires_at.unwrap();
    assert_eq!(read_c.cut.unwrap().expires_at.unwrap(), original_expiry);
    worker_publication_boundaries(
        &worker_group.upgrade().unwrap(), &worker_route, &fence_c,
        worker_c_leaf, coord2_leaf, advancing.current(),
    ).await;
    // The same Ready fence renews from 1.5s to 3s. The old sample still
    // expires at 1.5s even though the committed Worker lease is now longer.
    let renewed = worker_mutate(
        &mut worker_c_client, false, &worker_route, b"w-c-renew", &w_c,
        WorkerAction::Renew { expected: fence_c.clone(), lease_millis: 3000 },
        w_deadline(),
    ).await;
    let renewed_expiry = wire_time(shift(advancing.current(), 3));
    assert_eq!(worker_member(&renewed).lease.as_ref().unwrap().committed_expires_at, Some(renewed_expiry));
    let retained = observation(worker_read_soft(&mut registry_client, &worker_route, "worker-c", w_deadline()).await);
    assert_eq!(retained.sample, Some(sample_c));
    assert_eq!(retained.lease.unwrap().committed_expires_at, Some(renewed_expiry));
    assert_eq!(retained.cut.unwrap().expires_at, Some(original_expiry));
    advancing.set_offset(2);
    assert_absent(worker_read_soft(&mut registry_client, &worker_route, "worker-c", w_deadline()).await, "worker-c");
    let fresh = wire_soft_sample(2, 1024);
    let accepted = worker_report_soft(
        &mut worker_c_client, &worker_route, &fence_c, fresh.clone(), w_deadline(),
    ).await;
    assert!(report_accepted(&accepted));
    let observed = observation(worker_read_soft(&mut registry_client, &worker_route, "worker-c", w_deadline()).await);
    assert_eq!(observed.sample, Some(fresh));
    assert_eq!(observed.cut.unwrap().expires_at, Some(renewed_expiry));
    // At 5s the renewed lease has also expired while the root floor is live.
    advancing.set_offset(5);
    let stale_lease = worker_mutate(
        &mut worker_c_client,
        false,
        &worker_route,
        b"w-c-expired-renew",
        &w_c,
        WorkerAction::Renew {
            expected: fence_c.clone(),
            lease_millis: 60_000,
        },
        w_deadline(),
    )
    .await;
    assert_eq!(
        worker_rejected(&stale_lease),
        wire::worker_mutation_rejected::Reason::Fenced as i32
    );
    // Real lease expiry removes the old telemetry sample and rejects new reports.
    let expired_report = worker_report_soft(
        &mut worker_c_client,
        &worker_route,
        &fence_c,
        wire_soft_sample(3, 512),
        w_deadline(),
    )
    .await;
    assert!(matches!(
        expired_report.result,
        Some(wire::report_worker_soft_telemetry_response::Result::Unavailable(_))
    ));
    assert_absent(
        worker_read_soft(&mut registry_client, &worker_route, "worker-c", w_deadline()).await,
        "worker-c",
    );

    // Live production mTLS TaskWindow qualification: bounded roster,
    // multi-participant out-of-order coverage, hole blocking, duplicate and
    // conflict rejection, coordinator replacement with unchanged scope fence,
    // proven-drain cancellation, never-dispatched replacement, and durable
    // restart/readback through the same production runtime.
    let mut task_client = TaskWindowClient::new(coord2_channel.clone());
    let mut execution_client = ExecutionClient::new(coord2_channel.clone());
    let execution_route_live = execution_route.clone();
    let execution_id = "live-task-window-execution";
    let tw_deadline = || shift(clock.now().unwrap(), 20);
    let acquire_anchor = |operation: &[u8], deadline: InstantValue| {
        ExecutionOwnerIntent {
            operation_id: operation.to_vec(),
            execution_id: execution_id.into(),
            owner: fence2.clone(),
            absolute_deadline: deadline,
            action: ExecutionAction::AcquireFresh { lease_millis: 60_000 },
        }
    };
    let anchor_intent = acquire_anchor(b"tw-anchor-acquire", tw_deadline());
    let anchor_reply = execution_client
        .mutate_execution_owner(live_execution_owner_request(&execution_route_live, &anchor_intent))
        .await
        .unwrap()
        .into_inner();
    let anchor = match anchor_reply.result {
        Some(wire::execution_owner_mutation_response::Result::Receipt(receipt)) => match receipt.outcome {
            Some(wire::execution_owner_mutation_receipt::Outcome::Anchor(ownership)) => {
                ownership.anchor.expect("live execution anchor")
            }
            other => panic!("live execution anchor outcome differs: {other:?}"),
        },
        other => panic!("live execution anchor failed: {other:?}"),
    };
    let owner_fence = live_owner_fence(&anchor);
    assert_eq!(owner_fence.owner_id, "coordinator-a");
    assert_eq!(owner_fence.execution_id, execution_id);
    let live_window = TaskWindowIdentity {
        execution_id: execution_id.into(),
        window_id: b"live-window".to_vec(),
        attempt_number: 1,
    };
    let open_intent = TaskWindowIntent {
        operation_id: b"live-open".to_vec(),
        identity: live_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: live_open_action(&execution_route_live, &owner_fence, 4, 4, 8, shift(clock.now().unwrap(), 60)),
    };
    let opened = live_window_mutate(&mut task_client, &execution_route_live, &open_intent)
        .await
        .expect("live TaskWindow open");
    assert_eq!(opened.state, 1);
    assert_eq!(opened.confirmed_frontier, Some(0));
    // Reserve and dispatch four distinct participant slots out of order.
    for slot in [2u32, 0, 3, 1] {
        let reserve = TaskWindowIntent {
            operation_id: format!("live-reserve-{slot}").into_bytes(),
            identity: live_window.clone(),
            owner: fence2.clone(),
            absolute_deadline: tw_deadline(),
            action: live_reserve_action(
                &owner_fence, slot, TaskWindowSinkContract::ExternalWrites,
                live_attempt_id(slot), 1,
            ),
        };
        let receipt = live_window_mutate(&mut task_client, &execution_route_live, &reserve)
            .await
            .expect("live TaskWindow reserve");
        assert!(matches!(receipt.outcome, Some(wire::task_window_mutation_receipt::Outcome::Reserved(_))));
    }
    for slot in [2u32, 0, 3, 1] {
        let dispatch = TaskWindowIntent {
            operation_id: format!("live-dispatch-{slot}").into_bytes(),
            identity: live_window.clone(),
            owner: fence2.clone(),
            absolute_deadline: tw_deadline(),
            action: live_dispatch_action(&owner_fence, slot, 1, live_attempt_id(slot)),
        };
        let receipt = live_window_mutate(&mut task_client, &execution_route_live, &dispatch)
            .await
            .expect("live TaskWindow dispatch");
        assert!(matches!(receipt.outcome, Some(wire::task_window_mutation_receipt::Outcome::Dispatched(_))));
    }
    // Out-of-order completion of slot 2: max index 2 cannot advance frontier.
    let complete_slot2 = TaskWindowIntent {
        operation_id: b"live-complete-2".to_vec(),
        identity: live_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: live_complete_action(
            &live_window, &owner_fence, 2, 1, live_attempt_id(2),
            TaskWindowOutcome::Finished, vec![wire_interval(2, 2)],
            TaskWindowDrainState::Drained, Some(1),
            Some(live_window_manifest("task-window/live-output-2")),
        ),
    };
    let first_complete = live_window_mutate(&mut task_client, &execution_route_live, &complete_slot2)
        .await
        .expect("live TaskWindow complete slot 2");
    assert_eq!(first_complete.state, 1);
    assert_eq!(first_complete.confirmed_frontier, Some(0));
    assert_eq!(first_complete.released, Some(false));
    // Duplicate completion and overlapping coverage conflict are rejected.
    let duplicate = TaskWindowIntent {
        operation_id: b"live-complete-2-duplicate".to_vec(),
        ..complete_slot2.clone()
    };
    assert_eq!(
        live_window_mutate(&mut task_client, &execution_route_live, &duplicate).await.unwrap_err(),
        3
    );
    let overlap = TaskWindowIntent {
        operation_id: b"live-complete-0-overlap".to_vec(),
        identity: live_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: live_complete_action(
            &live_window, &owner_fence, 0, 1, live_attempt_id(0),
            TaskWindowOutcome::Finished, vec![wire_interval(0, 2)],
            TaskWindowDrainState::Drained, Some(1),
            Some(live_window_manifest("task-window/live-output-0")),
        ),
    };
    assert_eq!(
        live_window_mutate(&mut task_client, &execution_route_live, &overlap).await.unwrap_err(),
        3
    );
    // Slot 0 advances the strict prefix to 1; slot 3 blocks on the hole at 1.
    for (slot, expected_frontier, expected_state) in [(0u32, 1u32, 1i32), (3u32, 1u32, 1i32)] {
        let complete = TaskWindowIntent {
            operation_id: format!("live-complete-{slot}").into_bytes(),
            identity: live_window.clone(),
            owner: fence2.clone(),
            absolute_deadline: tw_deadline(),
            action: live_complete_action(
                &live_window, &owner_fence, slot, 1, live_attempt_id(slot),
                TaskWindowOutcome::Finished, vec![wire_interval(slot, slot)],
                TaskWindowDrainState::Drained, Some(1),
                Some(live_window_manifest(&format!("task-window/live-output-{slot}"))),
            ),
        };
        let receipt = live_window_mutate(&mut task_client, &execution_route_live, &complete)
            .await
            .expect("live TaskWindow middle completion");
        assert_eq!(receipt.confirmed_frontier, Some(expected_frontier));
        assert_eq!(receipt.state, expected_state);
    }
    let hole = live_window_read(&mut task_client, &execution_route_live, &live_window)
        .await
        .expect("live TaskWindow read hole");
    assert_eq!(hole.confirmed_frontier, Some(1));
    assert_eq!(hole.state, 1);
    let hole_bits: u64 = u64::from_be_bytes(hole.coverage_bitmap.clone().try_into().unwrap());
    assert_eq!(hole_bits, 0b1101);
    // Final contiguous slot 1 closes the whole roster with proven drain.
    let complete_slot1 = TaskWindowIntent {
        operation_id: b"live-complete-1".to_vec(),
        identity: live_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: live_complete_action(
            &live_window, &owner_fence, 1, 1, live_attempt_id(1),
            TaskWindowOutcome::Finished, vec![wire_interval(1, 1)],
            TaskWindowDrainState::Drained, Some(1),
            Some(live_window_manifest("task-window/live-output-1")),
        ),
    };
    let complete_all = live_window_mutate(&mut task_client, &execution_route_live, &complete_slot1)
        .await
        .expect("live TaskWindow final completion");
    assert_eq!(complete_all.state, 2);
    assert_eq!(complete_all.confirmed_frontier, Some(4));
    assert_eq!(complete_all.released, Some(true));
    assert_eq!(complete_all.credits_used, Some(0));
    // Never-dispatched replacement, unproven drain rejection, and exact cancel.
    let cancel_window = TaskWindowIdentity {
        execution_id: execution_id.into(),
        window_id: b"live-cancel".to_vec(),
        attempt_number: 1,
    };
    let cancel_open = TaskWindowIntent {
        operation_id: b"live-cancel-open".to_vec(),
        identity: cancel_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: live_open_action(&execution_route_live, &owner_fence, 2, 2, 4, shift(clock.now().unwrap(), 60)),
    };
    live_window_mutate(&mut task_client, &execution_route_live, &cancel_open).await.unwrap();
    let reserve_c = TaskWindowIntent {
        operation_id: b"live-cancel-reserve".to_vec(),
        identity: cancel_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: live_reserve_action(&owner_fence, 0, TaskWindowSinkContract::ExternalWrites, [0x51; 16], 1),
    };
    live_window_mutate(&mut task_client, &execution_route_live, &reserve_c).await.unwrap();
    let replace_c = TaskWindowIntent {
        operation_id: b"live-cancel-replace".to_vec(),
        identity: cancel_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: TaskWindowAction::Replace {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            superseded_attempt_number: 1,
            superseded_attempt_id: [0x51; 16],
            new_attempt_number: 2,
            new_attempt_id: [0x52; 16],
            credit_cost: 1,
        },
    };
    let replaced = live_window_mutate(&mut task_client, &execution_route_live, &replace_c)
        .await
        .expect("live never-dispatched replacement");
    assert!(matches!(replaced.outcome, Some(wire::task_window_mutation_receipt::Outcome::Replaced(_))));
    let dispatch_c = TaskWindowIntent {
        operation_id: b"live-cancel-dispatch".to_vec(),
        identity: cancel_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: live_dispatch_action(&owner_fence, 0, 2, [0x52; 16]),
    };
    live_window_mutate(&mut task_client, &execution_route_live, &dispatch_c).await.unwrap();
    let cancel_unproven = TaskWindowIntent {
        operation_id: b"live-cancel-unproven".to_vec(),
        identity: cancel_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            attempt_number: 2,
            attempt_id: [0x52; 16],
            request_checksum: live_request(0),
            cancel_window: true,
            proven_drain: false,
            drain_proof_sha256: None,
        },
    };
    assert_eq!(
        live_window_mutate(&mut task_client, &execution_route_live, &cancel_unproven).await.unwrap_err(),
        8
    );
    let cancel_wrong_request = TaskWindowIntent {
        operation_id: b"live-cancel-wrong-request".to_vec(),
        identity: cancel_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            attempt_number: 2,
            attempt_id: [0x52; 16],
            request_checksum: [0x7f; 32],
            cancel_window: true,
            proven_drain: true,
            drain_proof_sha256: Some([0x77; 32]),
        },
    };
    assert_eq!(
        live_window_mutate(&mut task_client, &execution_route_live, &cancel_wrong_request).await.unwrap_err(),
        3
    );
    let cancel_proven = TaskWindowIntent {
        operation_id: b"live-cancel-proven".to_vec(),
        identity: cancel_window.clone(),
        owner: fence2.clone(),
        absolute_deadline: tw_deadline(),
        action: TaskWindowAction::Cancel {
            owner_fence: owner_fence.clone(),
            slot_index: 0,
            attempt_number: 2,
            attempt_id: [0x52; 16],
            request_checksum: live_request(0),
            cancel_window: true,
            proven_drain: true,
            drain_proof_sha256: Some([0x77; 32]),
        },
    };
    let cancelled = live_window_mutate(&mut task_client, &execution_route_live, &cancel_proven)
        .await
        .expect("live proven-drain cancellation");
    assert_eq!(cancelled.state, 3);
    assert_eq!(cancelled.released, Some(true));

    // Coordinator change with unchanged execution scope fence. Enroll and
    // qualify a second coordinator, yield the old anchor, then replace it.
    let coord3_leaf = cert(dir, "coord-3");
    let coord3_channel = mtls_channel(dir, user_addr, "coord-3").await;
    let mut coord3_client = CoordClient::new(coord3_channel.clone());
    match mutate_root(
        &mut admin,
        enroll(
            coord3_leaf, 1, "coordinator-b", "inc-three", None,
            coord_scopes.clone(),
            b"enroll-coord-3",
            admin_rev,
        ),
    )
    .await
    {
        wire::root_recovery_mutation_response::Result::Actor(receipt) => {
            assert_eq!(receipt.certificate_sha256, coord3_leaf.to_vec())
        }
        other => panic!("coord-3 enrollment failed: {other:?}"),
    }
    let coord3_rev = read_enrollment(&mut coord3_client, &coord_route, w_deadline())
        .await
        .enrollment_revision.unwrap();
    let coord3_registration = CoordinatorRegistration {
        identity: CoordinatorIdentity {
            coordinator_id: "coordinator-b".into(),
            incarnation: "inc-three".into(),
        },
        host: "coordinator.example".into(),
        http_port: 8080,
        capabilities: None,
    };
    let (action, wire_action) = coord_register(coord3_registration, None, 60_000);
    let register3 = coord_receipt(
        coord_mutate(
            &mut coord3_client, &coord_route, coord3_leaf, coord3_rev,
            b"coord3-register", w_deadline(), action, wire_action,
        ).await,
    );
    let fence3 = fence_from_wire(register3.fence.as_ref().unwrap());
    let baseline_reply3 = coord3_client
        .read_coordinator_catalog_baseline(wire::ReadCoordinatorCatalogBaselineRequest {
            registry_route: Some(wire_route(&coord_route)),
            expected: Some(wire_fence(&fence3)),
            absolute_deadline: Some(wire_time(w_deadline())),
            max_page_records: Some(16),
            max_response_bytes: Some(1024 * 1024),
            start: Some(wire::read_coordinator_catalog_baseline_request::Start::Fresh(
                wire::StartWorkerList {},
            )),
        })
        .await
        .unwrap()
        .into_inner();
    let complete3 = match baseline_reply3.result {
        Some(wire::read_coordinator_catalog_baseline_response::Result::Page(page)) => match page.continuation {
            Some(wire::coordinator_catalog_baseline_page::Continuation::Complete(c)) => c,
            other => panic!("coord3 baseline did not complete: {other:?}"),
        },
        other => panic!("coord3 baseline failed: {other:?}"),
    };
    let baseline3_wire = complete3.baseline.clone().expect("baseline");
    let baseline3 = baseline_from_wire(&baseline3_wire);
    let (action, wire_action) = coord_mark_ready(
        fence3.clone(), baseline3, baseline3_wire, complete3.completed_seal.clone(),
    );
    let ready3 = coord_receipt(
        coord_mutate(
            &mut coord3_client, &coord_route, coord3_leaf, coord3_rev,
            b"coord3-ready", w_deadline(), action, wire_action,
        ).await,
    );
    assert_eq!(ready3.lifecycle, 2);
    advancing.set_offset(6);
    let yield_deadline = tw_deadline();
    let yield_intent = ExecutionOwnerIntent {
        operation_id: b"live-anchor-yield".to_vec(),
        execution_id: String::new(),
        owner: fence2.clone(),
        absolute_deadline: yield_deadline,
        action: ExecutionAction::YieldOwned,
    };
    let yield_reply = execution_client
        .mutate_execution_owner(live_execution_owner_request(&execution_route_live, &yield_intent))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(yield_reply.result, Some(wire::execution_owner_mutation_response::Result::Receipt(_))));
    let ownership_reply = execution_client
        .read_execution_ownership(wire::ReadExecutionOwnershipRequest {
            route: Some(wire_route(&execution_route_live)),
            execution_id: execution_id.into(),
            absolute_deadline: Some(wire_time(tw_deadline())),
        })
        .await
        .unwrap()
        .into_inner();
    let (old_anchor, old_version) = match ownership_reply.result {
        Some(wire::read_execution_ownership_response::Result::Observation(observation)) => match observation.value {
            Some(wire::execution_ownership_observation::Value::Owner(owner)) => (
                owner.anchor.expect("old live anchor"),
                owner.version.expect("old live anchor version"),
            ),
            other => panic!("old execution ownership differs: {other:?}"),
        },
        other => panic!("old execution ownership read failed: {other:?}"),
    };
    let replace_deadline = tw_deadline();
    let replace_intent = ExecutionOwnerIntent {
        operation_id: b"live-anchor-replace".to_vec(),
        execution_id: execution_id.into(),
        owner: fence3.clone(),
        absolute_deadline: replace_deadline,
        action: ExecutionAction::ReplaceExpired {
            old: meta_protocol::execution_owner_model::ExpectedExecution {
                owner_id: old_anchor.owner_id.clone(),
                owner_incarnation: old_anchor.owner_incarnation.clone(),
                token: old_anchor.fencing_token.unwrap(),
                version: old_version,
            },
            lease_millis: 60_000,
        },
    };
    let mut execution3_client = ExecutionClient::new(coord3_channel.clone());
    let replaced_anchor_reply = execution3_client
        .mutate_execution_owner(live_execution_owner_request(&execution_route_live, &replace_intent))
        .await
        .unwrap()
        .into_inner();
    let new_anchor = match replaced_anchor_reply.result {
        Some(wire::execution_owner_mutation_response::Result::Receipt(receipt)) => match receipt.outcome {
            Some(wire::execution_owner_mutation_receipt::Outcome::Anchor(ownership)) => {
                ownership.anchor.expect("new live execution anchor")
            }
            other => panic!("new anchor outcome differs: {other:?}"),
        },
        other => panic!("new anchor replace failed: {other:?}"),
    };
    let new_owner_fence = live_owner_fence(&new_anchor);
    assert_eq!(new_owner_fence.owner_id, "coordinator-b");
    assert_eq!(new_owner_fence.execution_id, execution_id);
    assert_eq!(
        TaskWindowScopeFence::from_route(&execution_route_live).unwrap(),
        TaskWindowScopeFence {
            cluster_incarnation: CLUSTER.to_vec(),
            group_id: GROUP.to_vec(),
            scope_id: meta_protocol::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec(),
            owner_epoch: 1,
            authority_epoch: 1,
        }
    );
    let mut task_client3 = TaskWindowClient::new(coord3_channel.clone());
    let stale_old_owner = TaskWindowIntent {
        operation_id: b"live-stale-old-owner".to_vec(),
        identity: TaskWindowIdentity {
            execution_id: execution_id.into(),
            window_id: b"live-stale".to_vec(),
            attempt_number: 1,
        },
        owner: fence3.clone(),
        absolute_deadline: tw_deadline(),
        action: live_open_action(&execution_route_live, &owner_fence, 1, 1, 2, shift(clock.now().unwrap(), 60)),
    };
    assert_eq!(
        live_window_mutate(&mut task_client3, &execution_route_live, &stale_old_owner).await.unwrap_err(),
        5
    );
    let after_change = TaskWindowIdentity {
        execution_id: execution_id.into(),
        window_id: b"live-after-coordinator".to_vec(),
        attempt_number: 1,
    };
    let open_after = TaskWindowIntent {
        operation_id: b"live-open-after-coordinator".to_vec(),
        identity: after_change.clone(),
        owner: fence3.clone(),
        absolute_deadline: tw_deadline(),
        action: live_open_action(&execution_route_live, &new_owner_fence, 2, 2, 4, shift(clock.now().unwrap(), 60)),
    };
    live_window_mutate(&mut task_client3, &execution_route_live, &open_after)
        .await
        .expect("open after coordinator change");
    let reserve_after = TaskWindowIntent {
        operation_id: b"live-reserve-after-coordinator".to_vec(),
        identity: after_change.clone(),
        owner: fence3.clone(),
        absolute_deadline: tw_deadline(),
        action: live_reserve_action(&new_owner_fence, 0, TaskWindowSinkContract::PureIdempotent, live_attempt_id(0), 1),
    };
    live_window_mutate(&mut task_client3, &execution_route_live, &reserve_after).await.unwrap();
    let dispatch_after = TaskWindowIntent {
        operation_id: b"live-dispatch-after-coordinator".to_vec(),
        identity: after_change.clone(),
        owner: fence3.clone(),
        absolute_deadline: tw_deadline(),
        action: live_dispatch_action(&new_owner_fence, 0, 1, live_attempt_id(0)),
    };
    live_window_mutate(&mut task_client3, &execution_route_live, &dispatch_after).await.unwrap();
    let complete_after = TaskWindowIntent {
        operation_id: b"live-complete-after-coordinator".to_vec(),
        identity: after_change.clone(),
        owner: fence3.clone(),
        absolute_deadline: tw_deadline(),
        action: live_complete_action(
            &after_change, &new_owner_fence, 0, 1, live_attempt_id(0),
            TaskWindowOutcome::Finished, vec![wire_interval(0, 0)],
            TaskWindowDrainState::Drained, Some(1),
            Some(live_window_manifest("task-window/live-after-output")),
        ),
    };
    let after_receipt = live_window_mutate(&mut task_client3, &execution_route_live, &complete_after)
        .await
        .expect("complete after coordinator change");
    assert_eq!(after_receipt.state, 1);
    assert_eq!(after_receipt.confirmed_frontier, Some(1));
    let before_restart = live_window_read(&mut task_client3, &execution_route_live, &after_change)
        .await
        .expect("read before restart");
    assert_eq!(before_restart.confirmed_frontier, Some(1));
    assert_eq!(before_restart.state, 1);

    // Close all client handles and restart the same production host from its
    // durable directory; exact committed receipt and coverage survive.
    drop(task_client);
    drop(task_client3);
    drop(execution_client);
    drop(execution3_client);
    drop(coord3_client);
    drop(coord3_channel);
    drop(journal_admin);
    drop(registry_client);
    drop(denied_coord);
    drop(admin);
    drop(admin_channel);
    drop(source_client);
    drop(worker_a1_client);
    drop(worker_a2_client);
    drop(worker_b_client);
    drop(worker_c_client);
    drop(coord1_client);
    drop(coord2_client);
    drop(worker_a1_channel);
    drop(worker_a2_channel);
    drop(worker_b_channel);
    drop(worker_c_channel);
    drop(coord1_channel);
    drop(coord2_channel);
    serving.shutdown().await.unwrap();
    let restarted_config = config(dir, peer_addr, user_addr, provider_addr, provider_leaf)
        .validate()
        .unwrap();
    let restarted_current = Arc::new(CurrentRootAuthority::new(clock.clone()));
    let restarted_host = runtime::start_existing_root(
        restarted_config, GROUP, b"proc-0", restarted_current,
        crypto.clone(), clock.clone(),
    )
    .await
    .expect("restart existing production root host");
    let restarted_user = config(dir, peer_addr, user_addr, provider_addr, provider_leaf)
        .validate()
        .unwrap()
        .take_user_listener()
        .unwrap();
    let serving2 = restarted_host
        .start_user_listener(GROUP, restarted_user, clock.clone(), crypto.clone())
        .await
        .expect("restart production user listener");
    let restarted_channel = mtls_channel(dir, user_addr, "coord-3").await;
    metadata_reads::ready(&restarted_channel, &source_route, w_deadline(), &ready3).await;
    let mut task_client_restarted = TaskWindowClient::new(restarted_channel.clone());
    let after_restart = live_window_read(&mut task_client_restarted, &execution_route_live, &after_change)
        .await
        .expect("read after restart");
    assert_eq!(after_restart.confirmed_frontier, Some(1));
    assert_eq!(after_restart.state, before_restart.state);
    assert_eq!(after_restart.coverage_bitmap, before_restart.coverage_bitmap);
    assert_eq!(after_restart.credits_used, before_restart.credits_used);
    let resolve_restarted = task_client_restarted
        .resolve_task_window(wire::ResolveTaskWindowRequest {
            original: Some(live_window_request(&execution_route_live, &complete_after)),
            status_deadline: Some(wire_time(tw_deadline())),
        })
        .await
        .unwrap()
        .into_inner();
    match resolve_restarted.result {
        Some(wire::resolve_task_window_response::Result::Receipt(receipt)) => {
            assert_eq!(receipt.operation_id, after_receipt.operation_id);
            assert_eq!(receipt.intent_sha256, after_receipt.intent_sha256);
            assert_eq!(receipt.confirmed_frontier, Some(1));
        }
        other => panic!("restarted TaskWindow resolve failed: {other:?}"),
    }
    drop(task_client_restarted);
    // Keep the transport, enrollment and SQL principal unchanged. The
    // selected member lease alone must shorten, then end, read authority.
    let lease_end = from_wire_time(ready3.expires_at.as_ref().unwrap());
    let expires_in = lease_end.epoch_second - base_now.epoch_second;
    assert!(expires_in > advancing.offset() + 2);
    advancing.set_offset(expires_in - 2);
    metadata_reads::ready(&restarted_channel, &source_route, w_deadline(), &ready3).await;
    advancing.set_offset(expires_in + 1);
    metadata_reads::denied(&restarted_channel, &source_route, w_deadline()).await;
    drop(restarted_channel);
    let _ = provider_stop.send(());
    let _ = tokio::time::timeout(Duration::from_secs(5), provider_task).await;
    serving2.shutdown().await.unwrap();
}

mod metadata_reads;

type RootClient = wire::root_recovery_control_service_client::RootRecoveryControlServiceClient<Channel>;
type SourceClient = wire::source_bootstrap_service_client::SourceBootstrapServiceClient<Channel>;
type CoordClient = wire::coordinator_membership_service_client::CoordinatorMembershipServiceClient<Channel>;
type WorkerClient = wire::worker_registry_service_client::WorkerRegistryServiceClient<Channel>;

fn route_wire_owned(r: &meta_protocol::command_model::MetaScopeRoute) -> wire::ReadRoute {
    wire_route(r)
}

async fn recover_once(serving: &super::runtime::RunningUserHost, clock: Arc<dyn TrustedReadClock>) {
    let now = clock.now().unwrap();
    let deadline = ReadDeadline::start_recovery(now, shift(now, 140), Duration::from_secs(140)).unwrap();
    let result = serving.run_root_recovery(deadline).await.unwrap();
    assert!(result.released_at.index > 0);
    result.floor_hydration.unwrap();
}

fn frame_u16(out: &mut Vec<u8>, value: &[u8]) {
    out.extend(u16::try_from(value.len()).unwrap().to_be_bytes());
    out.extend(value);
}

fn catalog_acceptance_body(policy: &SourceScopePolicy) -> Vec<u8> {
    let cohort = format!(
        "META_CATALOG_CONFIG_V17:{}",
        hex(&policy.catalog_config_provider.commitment().unwrap())
    );
    let source_commit = "e".repeat(40);
    let hashes = [[1u8; 32], [2; 32], [3; 32], [4; 32]];
    let acceptance = [9u8; 32];
    let mut p = Vec::new();
    for value in [
        "pangrova-independent-role-acceptance-v1",
        "META_CATALOG_CONFIG_PROVIDER",
        source_commit.as_str(),
        "fixture",
        "osx-aarch_64",
        "49",
        "1",
    ] {
        frame_u16(&mut p, value.as_bytes());
    }
    for h in hashes {
        frame_u16(&mut p, hex(&h).as_bytes());
    }
    frame_u16(&mut p, b"fixture-role");
    frame_u16(&mut p, hex(&acceptance).as_bytes());
    p.extend(1u32.to_be_bytes());
    frame_u16(&mut p, cohort.as_bytes());
    p
}

fn wire_object_revision(value: &ImmutableObjectRef) -> wire::MetaBackupObjectRevision {
    wire::MetaBackupObjectRevision {
        target: Some(wire::MetaBackupObjectTarget {
            provider: value.provider as i32,
            provider_scope_sha256: value.scope_sha256.to_vec(),
            object_key: value.object_key.clone(),
            size_bytes: Some(value.size_bytes),
            content_sha256: value.content_sha256.to_vec(),
        }),
        version_id: value.version_id.clone(),
    }
}

fn wire_source_policy(policy: &SourceScopePolicy) -> wire::RootSecuritySourceScopePolicy {
    let authority = &policy.initial_authority;
    wire::RootSecuritySourceScopePolicy {
        max_records: Some(policy.maximum_records),
        max_bytes: Some(policy.maximum_bytes),
        max_watch_events: Some(policy.watch_events),
        catalog_baseline_max_records: Some(policy.catalog_baseline_max_records),
        catalog_baseline_max_bytes: Some(policy.catalog_baseline_max_bytes),
        frame_provider: Some(wire::RootSourceFramePolicy {
            provider: policy.frame_provider.provider as i32,
            provider_scope_sha256: policy.frame_provider.scope_sha256.to_vec(),
            exact_key_prefix: policy.frame_provider.key_prefix.clone(),
            purpose_mask: Some(u32::from(policy.frame_provider.purpose_mask)),
        }),
        native_release_signer_sha256: policy.native_release_signer_sha256.to_vec(),
        frame_provider_signer_sha256: policy.frame_provider_signer_sha256.to_vec(),
        bootstrap_authority_signer_sha256: policy.bootstrap_authority_signer_sha256.to_vec(),
        initial_authority: Some(wire::RootSourceAuthorityCheckpoint {
            exact_manifest: Some(wire_object_revision(&authority.exact_manifest)),
            semantic_roster_sha256: authority.semantic_roster_sha256.to_vec(),
            origin_authority_sha256: authority.origin_authority_sha256.to_vec(),
            records: Some(authority.records),
            bytes: Some(authority.bytes),
            authorization_revision: Some(authority.authorization_revision),
            max_key_bytes: Some(authority.max_key_bytes),
            max_value_bytes: Some(authority.max_value_bytes),
            reference_records: Some(authority.reference_records),
            reference_bytes: Some(authority.reference_bytes),
            pages: Some(authority.pages),
        }),
        catalog_config_provider: Some(wire::RootCatalogConfigProviderPolicy {
            provider: policy.catalog_config_provider.provider as i32,
            provider_scope_sha256: policy.catalog_config_provider.scope_sha256.to_vec(),
            exact_key_prefix: policy.catalog_config_provider.key_prefix.clone(),
        }),
        catalog_config_signer_sha256: policy.catalog_config_signer_sha256.to_vec(),
    }
}

async fn provision_scope(
    admin: &mut RootClient,
    root_route: &meta_protocol::command_model::MetaScopeRoute,
    admin_leaf: [u8; 32],
    admin_rev: u64,
    policy: wire::provision_root_scope::Policy,
    archive_prefix: &str,
    archive_scope: [u8; 32],
    operation_id: &[u8],
    now: InstantValue,
) -> (
    meta_protocol::command_model::MetaScopeRoute,
    ScopeRecoveryPending,
) {
    let request = wire::RootRecoveryMutationRequest {
        route: Some(wire_route(root_route)),
        operation_id: Some(operation_id.to_vec()),
        absolute_deadline: Some(wire_time(shift(now, 30))),
        action: Some(
            wire::root_recovery_mutation_request::Action::ProvisionScope(
                wire::ProvisionRootScope {
                    receipt: Some(wire::RootScopeReceiptPolicy {
                        max_roster_anchors: Some(8),
                        max_receipt_payload: Some(32768),
                        max_count: Some(64),
                        max_bytes: Some(4 * 1024 * 1024),
                    }),
                    archive: Some(wire::RootScopeArchivePolicy {
                        provider: 1,
                        provider_scope_sha256: archive_scope.to_vec(),
                        exact_key_prefix: archive_prefix.into(),
                        min_hot_replay_millis: Some(1000),
                        min_archive_protection_millis: Some(60_000),
                        max_object_bytes: Some(8 * 1024 * 1024),
                        max_leaf_bytes: Some(8192),
                    }),
                    policy: Some(policy),
                },
            ),
        ),
        original_admin_certificate_sha256: Some(admin_leaf.to_vec()),
        original_admin_enrollment_revision: Some(admin_rev),
    };
    let result = admin
        .mutate_root_recovery(request)
        .await
        .unwrap()
        .into_inner()
        .result
        .expect("provision result");
    let route = match result {
        wire::root_recovery_mutation_response::Result::Scope(receipt) => {
            assert_eq!(receipt.operation_id, operation_id.to_vec());
            from_wire_route(receipt.provisioned_route.as_ref().expect("route"))
        }
        other => panic!("scope provisioning failed: {other:?}"),
    };
    let status = admin
        .read_root_scope_status(wire::ReadRootScopeStatusRequest {
            root_route: Some(wire_route(root_route)),
            scope_id: route.scope_id.clone(),
            absolute_deadline: Some(wire_time(shift(now, 30))),
        })
        .await
        .unwrap()
        .into_inner();
    let status = match status.result {
        Some(wire::read_root_scope_status_response::Result::Status(s)) => s,
        other => panic!("root scope status failed: {other:?}"),
    };
    match status.state {
        Some(wire::root_scope_status::State::Pending(pending)) => {
            let pending_route = from_wire_route(pending.route.as_ref().expect("pending route"));
            assert_eq!(pending_route, route);
            let created = from_wire_log(pending.created.as_ref().expect("created"));
            let membership = from_wire_log(pending.membership.as_ref().expect("membership"));
            let descriptor: [u8; 32] = pending
                .group_descriptor_sha256
                .clone()
                .try_into()
                .expect("descriptor sha");
            (
                route.clone(),
                ScopeRecoveryPending {
                    route,
                    created,
                    membership,
                    group_descriptor_sha256: descriptor,
                },
            )
        }
        other => panic!("scope is not pending: {other:?}"),
    }
}

async fn stage_scope_recovery(
    admin: &mut RootClient,
    root_route: &meta_protocol::command_model::MetaScopeRoute,
    anchor: &wire::RootRecoveryActorFence,
    routes: &[meta_protocol::command_model::MetaScopeRoute],
    pending: &ScopeRecoveryPending,
    expiry: InstantValue,
    max_target: PersistedLogId,
    now: InstantValue,
) {
    let attempt = wire::RootScopeRecoveryAttempt {
        pending_scope_id: pending.route.scope_id.clone(),
        created: Some(wire_log(pending.created)),
    };
    let mut role_shas = Vec::new();
    for route in routes {
        let change = wire::RootSnapshotRoleChange {
            expected_role_sha256: None,
            action: Some(wire::root_snapshot_role_change::Action::IssueRecovery(
                wire::RootSnapshotRecoveryRoleIssue {
                    attempt: Some(attempt.clone()),
                    anchor: Some(anchor.clone()),
                    expires_at: Some(wire_time(expiry)),
                },
            )),
            target_route: Some(wire_route(route)),
        };
        let request = wire::RootRecoveryMutationRequest {
            route: Some(wire_route(root_route)),
            operation_id: None,
            absolute_deadline: Some(wire_time(shift(now, 30))),
            action: Some(wire::root_recovery_mutation_request::Action::Role(change)),
            original_admin_certificate_sha256: None,
            original_admin_enrollment_revision: None,
        };
        let result = admin
            .mutate_root_recovery(request)
            .await
            .unwrap()
            .into_inner()
            .result
            .expect("role issue result");
        let sha = match result {
            wire::root_recovery_mutation_response::Result::Snapshot(r) => {
                assert_eq!(r.record_sha256.len(), 32);
                r.record_sha256
            }
            other => panic!("scope recovery role {route:?} failed: {other:?}"),
        };
        role_shas.push((route.clone(), sha));
    }
    for (route, sha) in role_shas {
        let change = wire::RootSnapshotGrantChange {
            target: Some(wire::RootSnapshotTarget {
                cluster_incarnation: CLUSTER.to_vec(),
                group_id: GROUP.to_vec(),
                node_id: Some(0),
                storage_generation: Some(1),
            }),
            anchor: Some(anchor.clone()),
            expected_role_sha256: sha,
            expected_grant_sha256: None,
            action: Some(wire::root_snapshot_grant_change::Action::IssueRecovery(
                wire::RootSnapshotRecoveryGrantIssue {
                    attempt: Some(attempt.clone()),
                    maximum_target: Some(wire_log(max_target)),
                    expires_at: Some(wire_time(expiry)),
                },
            )),
            target_route: Some(wire_route(&route)),
        };
        let request = wire::RootRecoveryMutationRequest {
            route: Some(wire_route(root_route)),
            operation_id: None,
            absolute_deadline: Some(wire_time(shift(now, 30))),
            action: Some(wire::root_recovery_mutation_request::Action::Grant(change)),
            original_admin_certificate_sha256: None,
            original_admin_enrollment_revision: None,
        };
        let result = admin
            .mutate_root_recovery(request)
            .await
            .unwrap()
            .into_inner()
            .result
            .expect("grant issue result");
        match result {
            wire::root_recovery_mutation_response::Result::Snapshot(r) => {
                assert_eq!(r.record_sha256.len(), 32)
            }
            other => panic!("scope recovery grant {route:?} failed: {other:?}"),
        }
    }
    let _ = pending;
}

async fn worker_mutate(
    client: &mut WorkerClient,
    registration_method: bool,
    route: &meta_protocol::command_model::MetaScopeRoute,
    operation_id: &[u8],
    identity: &WorkerIdentity,
    action: WorkerAction,
    absolute_deadline: InstantValue,
) -> wire::WorkerMutationReceipt {
    let intent = WorkerIntent {
        scope_id: WORKER_REGISTRY_SCOPE.to_vec(),
        operation_id: operation_id.to_vec(),
        identity: identity.clone(),
        action: action.clone(),
        absolute_deadline,
    };
    let digest = intent.digest().unwrap();
    use wire::worker_mutation_request::Action as A;
    let wire_action = match action {
        WorkerAction::Register {
            mode,
            expected,
            registration,
            lease_millis,
        } => match mode {
            RegisterMode::Initial => A::Register(wire::RegisterWorker {
                registration: Some(wire_registration(&registration.identity)),
                lease_millis: Some(lease_millis),
            }),
            RegisterMode::Refresh => A::Refresh(wire::RefreshWorker {
                expected: expected.as_ref().map(wire_worker_fence),
                registration: Some(wire_registration(&registration.identity)),
                lease_millis: Some(lease_millis),
            }),
            RegisterMode::Replace => A::Replace(wire::ReplaceWorker {
                expected_predecessor: expected.as_ref().map(wire_worker_fence),
                registration: Some(wire_registration(&registration.identity)),
                lease_millis: Some(lease_millis),
            }),
        },
        WorkerAction::Renew {
            expected,
            lease_millis,
        } => A::Renew(wire::RenewWorker {
            expected: Some(wire_worker_fence(&expected)),
            lease_millis: Some(lease_millis),
        }),
        WorkerAction::MarkReady {
            expected,
            registration_revision,
            registration_record_sha256,
        } => A::MarkReady(wire::MarkWorkerReady {
            expected: Some(wire_worker_fence(&expected)),
            registration_revision: Some(registration_revision),
            registration_record_sha256: registration_record_sha256.to_vec(),
        }),
        WorkerAction::BeginDrain { expected } => A::BeginDrain(wire::BeginWorkerDrain {
            expected: Some(wire_worker_fence(&expected)),
        }),
        WorkerAction::Unregister { expected } => A::Unregister(wire::UnregisterWorker {
            expected: Some(wire_worker_fence(&expected)),
        }),
    };
    let request = wire::WorkerMutationRequest {
        route: Some(wire_route(route)),
        operation_id: operation_id.to_vec(),
        intent_sha256: digest.to_vec(),
        absolute_deadline: Some(wire_time(absolute_deadline)),
        action: Some(wire_action),
    };
    let response = if registration_method {
        client.mutate_worker_registration(request).await
    } else {
        client.mutate_worker(request).await
    }
    .unwrap()
    .into_inner();
    match response.result {
        Some(wire::worker_mutation_response::Result::Receipt(receipt)) => receipt,
        Some(wire::worker_mutation_response::Result::Unavailable(u)) => {
            panic!("worker mutation unavailable: {u:?}")
        }
        None => panic!("worker mutation response missing"),
    }
}

fn worker_member(receipt: &wire::WorkerMutationReceipt) -> &wire::WorkerMemberApplied {
    match &receipt.outcome {
        Some(wire::worker_mutation_receipt::Outcome::Member(m)) => m,
        other => panic!("expected worker member receipt, got {other:?}"),
    }
}

fn worker_rejected(receipt: &wire::WorkerMutationReceipt) -> i32 {
    match &receipt.outcome {
        Some(wire::worker_mutation_receipt::Outcome::Rejected(r)) => r.reason,
        other => panic!("expected worker rejection receipt, got {other:?}"),
    }
}

fn member_fence(member: &wire::WorkerMemberApplied) -> WorkerFence {
    let fence = member
        .lease
        .as_ref()
        .expect("lease")
        .fence
        .as_ref()
        .expect("fence");
    let identity = fence.identity.as_ref().expect("identity");
    WorkerFence {
        identity: WorkerIdentity {
            worker_id: identity.worker_id.clone(),
            admission_domain_id: identity.admission_domain_id.clone(),
            incarnation_id: identity.incarnation_id.clone(),
        },
        generation: fence.generation.unwrap(),
        token: fence.fencing_token.unwrap(),
    }
}

fn catalog_intent_digest(
    root_route: &meta_protocol::command_model::MetaScopeRoute,
    target_route: &meta_protocol::command_model::MetaScopeRoute,
    operation_id: &[u8],
    deadline: InstantValue,
    qualification: &InstallCatalogConfigQualification,
    now: InstantValue,
) -> [u8; 32] {
    let transport = meta_protocol::source_transport_model::SourceTransportActor {
        certificate_sha256: [1; 32],
        enrollment_revision: 1,
        enrollment_sha256: [2; 32],
        permanent_process_sha256: [3; 32],
        root_route: root_route.clone(),
        registry_route: root_route.clone(),
    };
    let command = meta_protocol::source_publication_model::SourceAuthorityCommand {
        transport_actor: transport,
        route: target_route.clone(),
        operation_id: operation_id.to_vec(),
        absolute_deadline: deadline,
        intent: meta_protocol::source_publication_model::SourceIntent::QualifyCatalogConfig(
            qualification.clone(),
        ),
        intent_sha256: [0; 32],
        observed_at: now,
        activation_version: 1,
        archive_evidence: None,
    };
    command.digest().unwrap()
}

fn coord_request(
    route: &meta_protocol::command_model::MetaScopeRoute,
    certificate_sha256: [u8; 32],
    enrollment_revision: u64,
    operation_id: &[u8],
    deadline: InstantValue,
    action: CoordinatorMembershipAction,
    wire_action: wire::coordinator_membership_mutation_request::Action,
) -> wire::CoordinatorMembershipMutationRequest {
    let intent = CoordinatorMembershipIntent {
        operation_id: operation_id.to_vec(),
        certificate_sha256,
        enrollment_revision,
        absolute_deadline: deadline,
        action,
    };
    let digest = intent.digest().unwrap();
    wire::CoordinatorMembershipMutationRequest {
        route: Some(wire_route(route)),
        operation_id: operation_id.to_vec(),
        intent_sha256: digest.to_vec(),
        absolute_deadline: Some(wire_time(deadline)),
        original_certificate_sha256: certificate_sha256.to_vec(),
        original_enrollment_revision: Some(enrollment_revision),
        action: Some(wire_action),
    }
}

async fn coord_mutate(
    client: &mut CoordClient,
    route: &meta_protocol::command_model::MetaScopeRoute,
    certificate_sha256: [u8; 32],
    enrollment_revision: u64,
    operation_id: &[u8],
    deadline: InstantValue,
    action: CoordinatorMembershipAction,
    wire_action: wire::coordinator_membership_mutation_request::Action,
) -> wire::CoordinatorMembershipMutationResponse {
    let request = coord_request(
        route,
        certificate_sha256,
        enrollment_revision,
        operation_id,
        deadline,
        action,
        wire_action,
    );
    client
        .mutate_coordinator_membership(request)
        .await
        .unwrap()
        .into_inner()
}

fn coord_receipt(response: wire::CoordinatorMembershipMutationResponse) -> wire::CoordinatorMembershipReceipt {
    match response.result {
        Some(wire::coordinator_membership_mutation_response::Result::Receipt(r)) => r,
        other => panic!("expected coordinator membership receipt, got {other:?}"),
    }
}

fn coord_rejected(response: wire::CoordinatorMembershipMutationResponse) -> i32 {
    match response.result {
        Some(wire::coordinator_membership_mutation_response::Result::Rejected(o)) => o.reason,
        other => panic!("expected coordinator membership rejection, got {other:?}"),
    }
}

fn coord_register(
    registration: CoordinatorRegistration,
    expected: Option<CoordinatorFence>,
    lease_millis: i64,
) -> (
    CoordinatorMembershipAction,
    wire::coordinator_membership_mutation_request::Action,
) {
    let wire_registration = wire::CoordinatorRegistration {
        identity: Some(wire::CoordinatorProcessIdentity {
            coordinator_id: registration.identity.coordinator_id.clone(),
            incarnation: registration.identity.incarnation.clone(),
        }),
        host: registration.host.clone(),
        http_port: Some(u32::from(registration.http_port)),
        capabilities: registration.capabilities.clone(),
    };
    (
        CoordinatorMembershipAction::Register {
            registration,
            expected: expected.clone(),
            lease_millis,
        },
        wire::coordinator_membership_mutation_request::Action::Register(
            wire::CoordinatorRegister {
                registration: Some(wire_registration),
                expected: expected.as_ref().map(wire_fence),
                lease_millis: Some(lease_millis),
            },
        ),
    )
}

fn coord_renew(
    expected: CoordinatorFence,
    lease_millis: i64,
) -> (
    CoordinatorMembershipAction,
    wire::coordinator_membership_mutation_request::Action,
) {
    (
        CoordinatorMembershipAction::Renew {
            expected: expected.clone(),
            lease_millis,
        },
        wire::coordinator_membership_mutation_request::Action::Renew(
            wire::CoordinatorRenew {
                expected: Some(wire_fence(&expected)),
                lease_millis: Some(lease_millis),
            },
        ),
    )
}

fn coord_drain(
    expected: CoordinatorFence,
) -> (
    CoordinatorMembershipAction,
    wire::coordinator_membership_mutation_request::Action,
) {
    (
        CoordinatorMembershipAction::BeginDrain {
            expected: expected.clone(),
        },
        wire::coordinator_membership_mutation_request::Action::BeginDrain(
            wire::CoordinatorBeginDrain {
                expected: Some(wire_fence(&expected)),
            },
        ),
    )
}

fn coord_retire(
    expected: CoordinatorFence,
) -> (
    CoordinatorMembershipAction,
    wire::coordinator_membership_mutation_request::Action,
) {
    (
        CoordinatorMembershipAction::Retire {
            expected: expected.clone(),
        },
        wire::coordinator_membership_mutation_request::Action::Retire(wire::CoordinatorRetire {
            expected: Some(wire_fence(&expected)),
        }),
    )
}

fn coord_mark_ready(
    expected: CoordinatorFence,
    baseline: CoordinatorCacheBaseline,
    baseline_wire: wire::CoordinatorCatalogBaseline,
    completed_seal: Vec<u8>,
) -> (
    CoordinatorMembershipAction,
    wire::coordinator_membership_mutation_request::Action,
) {
    (
        CoordinatorMembershipAction::MarkReady {
            expected: expected.clone(),
            baseline,
        },
        wire::coordinator_membership_mutation_request::Action::MarkReady(
            wire::CoordinatorMarkReady {
                expected: Some(wire_fence(&expected)),
                baseline: Some(baseline_wire),
                completed_seal,
            },
        ),
    )
}

fn baseline_from_wire(baseline: &wire::CoordinatorCatalogBaseline) -> CoordinatorCacheBaseline {
    CoordinatorCacheBaseline {
        catalog_route: from_wire_route(baseline.catalog_route.as_ref().expect("catalog route")),
        applied: from_wire_log(baseline.applied.as_ref().expect("applied")),
        generation: baseline.generation.unwrap(),
        activation_version: baseline.activation_version.unwrap(),
        newest: baseline.newest.as_ref().map(|p| WatchPosition {
            sequence: p.sequence.unwrap(),
            log: from_wire_log(p.producing_log.as_ref().expect("watch log")),
        }),
        registration_revision: baseline.registration_revision.unwrap(),
        registration_sha256: baseline
            .registration_sha256
            .clone()
            .try_into()
            .expect("registration sha"),
        catalog_count: baseline.catalog_count.unwrap(),
        catalog_roster_sha256: baseline
            .catalog_roster_sha256
            .clone()
            .try_into()
            .expect("catalog roster sha"),
    }
}

type TaskWindowClient = wire::task_window_service_client::TaskWindowServiceClient<Channel>;
type ExecutionClient = wire::execution_owner_service_client::ExecutionOwnerServiceClient<Channel>;

fn live_window_manifest(key: &str) -> ImmutableObjectRef {
    ImmutableObjectRef {
        provider: ObjectProvider::S3,
        scope_sha256: [0x41; 32],
        object_key: key.into(),
        version_id: "live-v1".into(),
        size_bytes: 64,
        content_sha256: [0x42; 32],
    }
}
fn live_owner_fence(anchor: &wire::CurrentExecutionAnchor) -> TaskWindowOwnerFence {
    TaskWindowOwnerFence {
        execution_id: anchor.execution_id.clone(),
        owner_id: anchor.owner_id.clone(),
        owner_incarnation: anchor.owner_incarnation.clone(),
        fencing_token: anchor.fencing_token.expect("live anchor fencing token"),
    }
}
fn wire_window_owner_fence(value: &TaskWindowOwnerFence) -> wire::TaskWindowOwnerFence {
    wire::TaskWindowOwnerFence {
        execution_id: value.execution_id.clone(),
        owner_id: value.owner_id.clone(),
        owner_incarnation: value.owner_incarnation.clone(),
        fencing_token: Some(value.fencing_token),
    }
}
fn wire_window_scope_fence(value: &TaskWindowScopeFence) -> wire::TaskWindowScopeFence {
    wire::TaskWindowScopeFence {
        cluster_incarnation: value.cluster_incarnation.clone(),
        group_id: value.group_id.clone(),
        scope_id: value.scope_id.clone(),
        owner_epoch: Some(value.owner_epoch),
        authority_epoch: Some(value.authority_epoch),
    }
}
fn wire_interval(start: u32, end: u32) -> wire::TaskWindowInterval {
    wire::TaskWindowInterval { start: Some(start), end: Some(end) }
}
fn live_request(slot: u32) -> [u8; 32] { [0x20 + slot as u8; 32] }
fn live_attempt_id(slot: u32) -> [u8; 16] { [0x40 + slot as u8; 16] }
fn live_open_action(
    route: &meta_protocol::command_model::MetaScopeRoute, owner_fence: &TaskWindowOwnerFence,
    expected_slots: u32, slot_count: u32, reserved_credits: u64, expires_at: InstantValue,
) -> TaskWindowAction {
    TaskWindowAction::Open {
        owner_fence: owner_fence.clone(),
        scope_fence: TaskWindowScopeFence::from_route(route).unwrap(),
        reserved_credits,
        slot_count,
        plan_roster_sha256: [1; 32],
        participant_set_sha256: [2; 32],
        roster_manifest: live_window_manifest("task-window/live-roster"),
        expected_slots,
        expires_at,
    }
}
fn live_reserve_action(
    owner_fence: &TaskWindowOwnerFence, slot: u32, sink: TaskWindowSinkContract,
    attempt_id: [u8; 16], credit_cost: u64,
) -> TaskWindowAction {
    TaskWindowAction::Reserve {
        owner_fence: owner_fence.clone(),
        slot_index: slot,
        task_id: format!("task-{slot}"),
        sink,
        roster_entry_sha256: [3 + slot as u8; 32],
        credit_cost,
        attempt_id,
    }
}
fn live_dispatch_action(
    owner_fence: &TaskWindowOwnerFence, slot: u32, attempt_number: u32, attempt_id: [u8; 16],
) -> TaskWindowAction {
    TaskWindowAction::Dispatch {
        owner_fence: owner_fence.clone(),
        slot_index: slot,
        attempt_number,
        attempt_id,
        worker_incarnation_sha256: [0x30 + slot as u8; 32],
        task_id: format!("task-{slot}"),
        plan_roster_sha256: [1; 32],
        request_checksum: live_request(slot),
    }
}
#[allow(clippy::too_many_arguments)]
fn live_complete_action(
    identity: &TaskWindowIdentity, owner_fence: &TaskWindowOwnerFence, slot: u32,
    attempt_number: u32, attempt_id: [u8; 16], outcome: TaskWindowOutcome,
    coverage: Vec<wire::TaskWindowInterval>, drain: TaskWindowDrainState,
    winning: Option<u32>, output: Option<ImmutableObjectRef>,
) -> TaskWindowAction {
    let intervals: Vec<::meta_protocol::task_window_model::TaskWindowInterval> = coverage
        .iter()
        .map(|value| ::meta_protocol::task_window_model::TaskWindowInterval {
            start: value.start.unwrap(), end: value.end.unwrap(),
        })
        .collect();
    let bits = TaskWindowCoverage::from_intervals(&intervals).unwrap();
    let terminal = TaskWindowAttemptTerminal {
        outcome,
        drain_state: drain,
        winning_attempt_number: winning,
        coverage: bits,
        output_manifest: output.clone(),
        report_sha256: [0x55; 32],
    };
    let report = completion_report_digest(
        identity, slot, attempt_number, attempt_id, live_request(slot), &format!("task-{slot}"), &terminal,
    ).unwrap();
    TaskWindowAction::Complete {
        owner_fence: owner_fence.clone(),
        slot_index: slot,
        attempt_number,
        attempt_id,
        request_checksum: live_request(slot),
        outcome,
        coverage: intervals,
        drain_state: drain,
        winning_attempt_number: winning,
        output_manifest: output,
        report_sha256: report,
    }
}
fn live_window_action(action: &TaskWindowAction) -> wire::task_window_mutation_request::Action {
    use wire::task_window_mutation_request::Action as A;
    match action {
        TaskWindowAction::Open {
            owner_fence, scope_fence, reserved_credits, slot_count, plan_roster_sha256,
            participant_set_sha256, roster_manifest, expected_slots, expires_at,
        } => A::Open(wire::TaskWindowOpenAction {
            owner_fence: Some(wire_window_owner_fence(owner_fence)),
            scope_fence: Some(wire_window_scope_fence(scope_fence)),
            reserved_credits: Some(*reserved_credits),
            slot_count: Some(*slot_count),
            plan_roster_sha256: plan_roster_sha256.to_vec(),
            participant_set_sha256: participant_set_sha256.to_vec(),
            canonical_roster_manifest_ref: manifest_ref_canonical_bytes(roster_manifest).unwrap(),
            expected_slots: Some(*expected_slots),
            expires_at: Some(wire_time(*expires_at)),
        }),
        TaskWindowAction::Reserve {
            owner_fence, slot_index, task_id, sink, roster_entry_sha256, credit_cost, attempt_id,
        } => A::Reserve(wire::TaskWindowReserveAction {
            owner_fence: Some(wire_window_owner_fence(owner_fence)),
            slot_index: Some(*slot_index),
            task_id: task_id.clone(),
            sink: *sink as i32,
            roster_entry_sha256: roster_entry_sha256.to_vec(),
            credit_cost: Some(*credit_cost),
            attempt_id: attempt_id.to_vec(),
        }),
        TaskWindowAction::Dispatch {
            owner_fence, slot_index, attempt_number, attempt_id, worker_incarnation_sha256,
            task_id, plan_roster_sha256, request_checksum,
        } => A::Dispatch(wire::TaskWindowDispatchAction {
            owner_fence: Some(wire_window_owner_fence(owner_fence)),
            slot_index: Some(*slot_index),
            attempt_number: Some(*attempt_number),
            attempt_id: attempt_id.to_vec(),
            worker_incarnation_sha256: worker_incarnation_sha256.to_vec(),
            task_id: task_id.clone(),
            plan_roster_sha256: plan_roster_sha256.to_vec(),
            request_checksum: request_checksum.to_vec(),
        }),
        TaskWindowAction::Complete {
            owner_fence, slot_index, attempt_number, attempt_id, request_checksum, outcome,
            coverage, drain_state, winning_attempt_number, output_manifest, report_sha256,
        } => A::Complete(wire::TaskWindowCompleteAction {
            owner_fence: Some(wire_window_owner_fence(owner_fence)),
            slot_index: Some(*slot_index),
            attempt_number: Some(*attempt_number),
            attempt_id: attempt_id.to_vec(),
            request_checksum: request_checksum.to_vec(),
            outcome: *outcome as i32,
            coverage: coverage.iter().map(|interval| wire_interval(interval.start, interval.end)).collect(),
            drain_state: *drain_state as i32,
            winning_attempt_number: *winning_attempt_number,
            canonical_output_manifest_ref: output_manifest
                .as_ref()
                .map(|manifest| manifest_ref_canonical_bytes(manifest).unwrap())
                .unwrap_or_default(),
            report_sha256: report_sha256.to_vec(),
        }),
        TaskWindowAction::Cancel {
            owner_fence, slot_index, attempt_number, attempt_id, request_checksum,
            cancel_window, proven_drain, drain_proof_sha256,
        } => A::Cancel(wire::TaskWindowCancelAction {
            owner_fence: Some(wire_window_owner_fence(owner_fence)),
            slot_index: Some(*slot_index),
            attempt_number: Some(*attempt_number),
            attempt_id: attempt_id.to_vec(),
            request_checksum: request_checksum.to_vec(),
            cancel_window: Some(*cancel_window),
            proven_drain: Some(*proven_drain),
            drain_proof_sha256: drain_proof_sha256.map(|value| value.to_vec()).unwrap_or_default(),
        }),
        TaskWindowAction::Replace {
            owner_fence, slot_index, superseded_attempt_number, superseded_attempt_id,
            new_attempt_number, new_attempt_id, credit_cost,
        } => A::Replace(wire::TaskWindowReplaceAction {
            owner_fence: Some(wire_window_owner_fence(owner_fence)),
            slot_index: Some(*slot_index),
            superseded_attempt_number: Some(*superseded_attempt_number),
            superseded_attempt_id: superseded_attempt_id.to_vec(),
            new_attempt_number: Some(*new_attempt_number),
            new_attempt_id: new_attempt_id.to_vec(),
            credit_cost: Some(*credit_cost),
        }),
    }
}
fn live_window_request(
    route: &meta_protocol::command_model::MetaScopeRoute, intent: &TaskWindowIntent,
) -> wire::TaskWindowMutationRequest {
    wire::TaskWindowMutationRequest {
        route: Some(wire_route(route)),
        operation_id: intent.operation_id.clone(),
        execution_id: intent.identity.execution_id.clone(),
        window_id: intent.identity.window_id.clone(),
        window_attempt_number: Some(intent.identity.attempt_number),
        owner: Some(wire_fence(&intent.owner)),
        absolute_deadline: Some(wire_time(intent.absolute_deadline)),
        intent_sha256: intent.digest().unwrap().to_vec(),
        action: Some(live_window_action(&intent.action)),
    }
}
async fn live_window_mutate(
    client: &mut TaskWindowClient, route: &meta_protocol::command_model::MetaScopeRoute,
    intent: &TaskWindowIntent,
) -> Result<wire::TaskWindowMutationReceipt, i32> {
    let reply = client
        .mutate_task_window(live_window_request(route, intent))
        .await
        .expect("live TaskWindow RPC")
        .into_inner();
    match reply.result {
        Some(wire::task_window_mutation_response::Result::Receipt(receipt)) => Ok(receipt),
        Some(wire::task_window_mutation_response::Result::Unavailable(unavailable)) => Err(unavailable.reason),
        other => panic!("live TaskWindow mutation result differs: {other:?}"),
    }
}
async fn live_window_read(
    client: &mut TaskWindowClient, route: &meta_protocol::command_model::MetaScopeRoute,
    identity: &TaskWindowIdentity,
) -> Result<wire::TaskWindowObservation, i32> {
    let reply = client
        .read_task_window(wire::ReadTaskWindowRequest {
            route: Some(wire_route(route)),
            execution_id: identity.execution_id.clone(),
            window_id: identity.window_id.clone(),
            window_attempt_number: Some(identity.attempt_number),
            absolute_deadline: Some(wire_time(InstantValue {
                epoch_second: SystemReadClock::default().now().unwrap().epoch_second + 30,
                nano: SystemReadClock::default().now().unwrap().nano,
            })),
        })
        .await
        .expect("live TaskWindow read RPC")
        .into_inner();
    match reply.result {
        Some(wire::read_task_window_response::Result::Observation(observation)) => Ok(observation),
        Some(wire::read_task_window_response::Result::Unavailable(unavailable)) => Err(unavailable.reason),
        other => panic!("live TaskWindow read result differs: {other:?}"),
    }
}
fn live_execution_owner_request(
    route: &meta_protocol::command_model::MetaScopeRoute, intent: &ExecutionOwnerIntent,
) -> wire::ExecutionOwnerMutationRequest {
    use wire::execution_owner_mutation_request::Action as A;
    let action = match &intent.action {
        ExecutionAction::AcquireFresh { lease_millis } => {
            A::AcquireFresh(wire::ExecutionAcquireFresh { lease_millis: Some(*lease_millis) })
        }
        ExecutionAction::YieldOwned => A::YieldOwned(wire::ExecutionYieldOwned {}),
        ExecutionAction::ReplaceExpired { old, lease_millis } => {
            A::ReplaceExpired(wire::ExecutionReplaceExpired {
                expected: Some(wire::ExecutionExpectedOwner {
                    owner_id: old.owner_id.clone(),
                    owner_incarnation: old.owner_incarnation.clone(),
                    fencing_token: Some(old.token),
                    version: Some(old.version),
                }),
                lease_millis: Some(*lease_millis),
            })
        }
        _ => panic!("live unsupported execution owner action"),
    };
    wire::ExecutionOwnerMutationRequest {
        route: Some(wire_route(route)),
        operation_id: intent.operation_id.clone(),
        execution_id: intent.execution_id.clone(),
        owner: Some(wire_fence(&intent.owner)),
        absolute_deadline: Some(wire_time(intent.absolute_deadline)),
        intent_sha256: intent.digest().unwrap().to_vec(),
        action: Some(action),
    }
}

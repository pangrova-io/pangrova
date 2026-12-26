//! Real production `user_listener` qualification of the generated
//! WorkerRegistryService and CoordinatorMembershipService RPC paths over the
//! same signed three-phase root, pinned mTLS and real MetaStateMachine.
//! A test-only MetaBackupProviderService peer speaks the production reverse
//! authority protocol (Preview/Admit/Verify/Read); no registry or membership
//! service is replaced or bypassed.
use super::{
    coordinator::{
        baseline_from_wire, coord_mark_ready, coord_mutate, coord_receipt, coord_register,
        coord_rejected, coord_renew, coord_request, fence_from_wire, wire_fence, CoordClient,
    },
    hex, mtls_channel, private,
    recovery::RecoveryControl,
    reserve_addrs, run_qualification, shift,
    source::{catalog_intent_digest, frame_u16, wire_source_policy},
    window::{
        live_attempt_id, live_complete_action, live_dispatch_action, live_open_action,
        live_owner_fence, live_request, live_reserve_action, live_window_manifest,
        live_window_mutate, live_window_read, live_window_request, wire_interval, TaskWindowClient,
    },
    wire::{
        from_wire_log, from_wire_route, from_wire_time, wire_log, wire_route, wire_time,
        ExecutionClient,
    },
    worker::{
        member_fence, wire_worker_fence, worker_member, worker_mutate, worker_registration,
        worker_rejected, WorkerClient,
    },
    AdvancingClock, Fixture,
};
use crate::pki::{self, issue_cert as cert, sign_ed25519, signer_key};
use crate::{
    authority::LocalRootAuthority,
    clock::SystemReadClock,
    config::OperatorConfig,
    runtime::{self, RootStart},
};
use meta_protocol::{
    command::InstantValue,
    coordinator::{
        CoordinatorFence, CoordinatorIdentity, CoordinatorMembershipAction,
        CoordinatorMembershipIntent, CoordinatorRegistration, COORDINATOR_REGISTRY_SCOPE,
    },
    execution::owner::{ExecutionAction, ExecutionOwnerIntent},
    journal::command::{QueryJournalCommand, QueryJournalIntent},
    journal::provider::QueryJournalProviderPolicy,
    object::{ImmutableObjectRef, ObjectProvider},
    receipt::archive::transfer::ArchiveNamespace,
    root::bootstrap::{RootBootstrapManifest, VerifiedRootBootstrap},
    root::directory::{
        DirectoryBudget, GroupDescriptor, ReplicaNode, RootActorEnrollment, RootActorRole,
        ROOT_DIRECTORY_SCOPE, SECURITY_SOURCE_PUBLICATION_SCOPE,
    },
    root::genesis::{RootGenesisBody, RootGenesisCommand},
    root::scope::{RegistryProvisionPolicy, RootScopeSpec, ScopeRecoveryPending},
    rpc as wire,
    source::acl::{
        AclCell, DirectRoleAssignments, GrantChildren, OriginalGrant, RoleGrants, TenantAuthority,
        TenantMembership,
    },
    source::bootstrap::import::{
        SourceBootstrapAction, SourceBootstrapCell, SourceBootstrapImportPage,
    },
    source::bootstrap::receipt::SourceBootstrapEvidence,
    source::input::FrameProviderPolicy,
    source::policy::{
        CatalogConfigProviderPolicy, InitialSourceAuthority, InitialSourceRoster, SourceScopePolicy,
    },
    source::qualification::{InstallCatalogConfigQualification, SignedOriginalReleaseRole},
    source::session::{SqlSessionCell, SqlTenantRoster},
    state::{GroupPlacementIdentity, ReceiptBudget},
    storage::PersistedLogId,
    task::window::{
        TaskWindowAction, TaskWindowDrainState, TaskWindowIdentity, TaskWindowIntent,
        TaskWindowOutcome, TaskWindowScopeFence, TaskWindowSinkContract,
    },
    worker::{RegisterMode, WorkerAction, WorkerFence, WorkerIdentity, WORKER_REGISTRY_SCOPE},
};
use meta_raft::replica::{ReadDeadline, TrustedReadClock};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{atomic::Ordering, Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{
    transport::{
        Certificate, Channel, ClientTlsConfig, Endpoint, Identity, Server, ServerTlsConfig,
    },
    Code, Request, Response, Status,
};

mod iceberg;
mod membership;
mod metadata;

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
    let mut j = crate::config::input::tests::fixture();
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
    route: &meta_protocol::command::MetaScopeRoute,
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
    route: &meta_protocol::command::MetaScopeRoute,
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
    route: &meta_protocol::command::MetaScopeRoute,
    fence: &WorkerFence,
    worker: [u8; 32],
    coordinator: [u8; 32],
    start: InstantValue,
) {
    use meta_raft::replica::{
        ReadFailure, ReadPublication, WorkerListLimits, WorkerListRequest,
        WorkerPointAuthorization, WorkerPointRequest, WorkerReadRevision, WorkerWatchRequest,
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
            Arc::new(Self {
                start: self.start,
                count: AtomicU32::new(0),
                last: Some((n, value)),
            })
        }
    }
    impl TrustedReadClock for TraceClock {
        fn now(&self) -> std::io::Result<InstantValue> {
            let n = self.count.fetch_add(1, Ordering::AcqRel) + 1;
            if let Some((i, value)) = self.last {
                if n == i {
                    return Ok(value);
                }
            }
            Ok(meta_protocol::state::plus_millis(self.start, i64::from(n)).unwrap())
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
    let trace = || {
        Arc::new(TraceClock {
            start,
            count: AtomicU32::new(0),
            last: None,
        })
    };
    let deadline = || ReadDeadline::start(start, shift(start, 20)).unwrap();
    let id = &fence.identity.worker_id;
    let point = |clock: Arc<TraceClock>| {
        group.read_worker_point(
            group,
            group,
            WorkerPointRequest {
                route: route.clone(),
                worker_id: id.clone(),
                expected: None,
                minimum: None,
            },
            worker,
            deadline(),
            clock,
        )
    };
    let point_clock = trace();
    let selected = point(point_clock.clone()).await.unwrap();
    assert!(matches!(
        selected.authorization,
        WorkerPointAuthorization::WorkerSelf(_)
    ));
    // Equal to the original selection, but earlier than reauthorization.
    assert_eq!(
        point(point_clock.change_last(selected.revision.observed_at))
            .await
            .unwrap_err(),
        ReadFailure::Unavailable,
    );
    delivery(selected.publication, &selected.revision, &point_clock);

    let clock = trace();
    let selected = group
        .read_worker_point(
            group,
            group,
            WorkerPointRequest {
                route: route.clone(),
                worker_id: id.clone(),
                expected: Some(fence.clone()),
                minimum: None,
            },
            coordinator,
            deadline(),
            clock.clone(),
        )
        .await
        .unwrap();
    let WorkerPointAuthorization::Coordinator(actor) = selected.authorization else {
        panic!("Coordinator point was not authorized as Coordinator");
    };
    delivery(selected.publication, &selected.revision, &clock);

    // Drain the actual pinned List one member at a time. A later page
    // cannot reuse the first page's authorization or widen the List cut.
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let open = |clock: Arc<dyn TrustedReadClock>| {
        group.open_worker_list(
            group,
            group,
            WorkerListRequest {
                route: route.clone(),
                minimum: Some(selected.revision.applied),
                limits: WorkerListLimits {
                    max_members: 1,
                    max_response_bytes: 1024 * 1024 - 16 * 1024,
                    scan_bytes: 8 * 1024 * 1024,
                },
            },
            coordinator,
            deadline(),
            clock,
            slots.clone().try_acquire_owned().unwrap(),
        )
    };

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
            if self
                .caller
                .get()
                .is_some_and(|id| *id != std::thread::current().id())
            {
                drop(self.release.lock().unwrap());
            }
            self.source.now()
        }
    }
    let canceled_clock = Arc::new(CancelClock {
        source: trace(),
        caller: std::sync::OnceLock::new(),
        release: std::sync::Mutex::new(()),
    });
    let mut canceled = open(canceled_clock.clone()).await.unwrap();
    {
        // Even a fast voter cannot finish synchronously. At least the pin
        // owner needs a clock sample on its own blocking thread. There is
        // no await or wall-clock sleep while the test holds this gate.
        let _blocked = canceled_clock.release.lock().unwrap();
        canceled_clock
            .caller
            .set(std::thread::current().id())
            .unwrap();
        let mut pending = Box::pin(group.next_worker_list(
            group,
            group,
            coordinator,
            &mut canceled,
            canceled_clock.clone(),
        ));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(std::future::Future::poll(pending.as_mut(), &mut cx).is_pending());
    }
    let end = canceled.cursor_deadline().monotonic_end();
    drop(
        tokio::time::timeout_at(end, slots.acquire())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(
        group
            .next_worker_list(group, group, coordinator, &mut canceled, canceled_clock,)
            .await
            .unwrap_err(),
        ReadFailure::StaleRoute
    );

    // Regress only the last sample after the real pin returned page one.
    let probe_clock = trace();
    let mut probe = open(probe_clock.clone()).await.unwrap();
    let page = group
        .next_worker_list(group, group, coordinator, &mut probe, probe_clock.clone())
        .await
        .unwrap();
    assert!(page.page.has_more);
    let rollback_clock = probe_clock.change_last(page.page.revision.observed_at);
    let end = probe.cursor_deadline().monotonic_end();
    drop(probe);
    drop(
        tokio::time::timeout_at(end, slots.acquire())
            .await
            .unwrap()
            .unwrap(),
    );
    let mut failed = open(rollback_clock.clone()).await.unwrap();
    assert_eq!(
        group
            .next_worker_list(
                group,
                group,
                coordinator,
                &mut failed,
                rollback_clock.clone(),
            )
            .await
            .unwrap_err(),
        ReadFailure::Unavailable
    );
    let end = failed.cursor_deadline().monotonic_end();
    drop(
        tokio::time::timeout_at(end, slots.acquire())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(
        group
            .next_worker_list(group, group, coordinator, &mut failed, rollback_clock,)
            .await
            .unwrap_err(),
        ReadFailure::StaleRoute
    );

    let mut session = open(clock.clone()).await.unwrap();
    assert_eq!(session.identity(), actor);
    let mut previous = None;
    let (cursor, activation_version) = loop {
        let page = group
            .next_worker_list(group, group, coordinator, &mut session, clock.clone())
            .await
            .unwrap();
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
    drop(
        tokio::time::timeout_at(end, slots.acquire())
            .await
            .unwrap()
            .unwrap(),
    );

    let watch_request = WorkerWatchRequest {
        route: route.clone(),
        cursor,
        activation_version,
        max_events: 128,
        max_bytes: 1024 * 1024 - 16 * 1024,
    };
    let mut stale = watch_request.clone();
    stale.activation_version = activation_version.checked_add(1).unwrap();
    for (request, valid) in [(stale, true), (watch_request.clone(), false)] {
        assert_eq!(
            group
                .read_worker_watch(
                    group,
                    group,
                    request,
                    coordinator,
                    deadline(),
                    clock.clone(),
                    |current| valid && current == &actor,
                )
                .await
                .unwrap_err(),
            ReadFailure::StaleRoute
        );
    }
    let watch = group
        .read_worker_watch(
            group,
            group,
            watch_request,
            coordinator,
            deadline(),
            clock.clone(),
            |current| current == &actor,
        )
        .await
        .unwrap();
    assert_eq!(watch.actor, actor);
    assert_eq!(
        watch.deadline.absolute_deadline(),
        watch.revision.expires_at
    );
    delivery(watch.publication, &watch.revision, &clock);

    let report = |clock: Arc<TraceClock>| {
        group.report_worker_soft_telemetry(
            group,
            route.clone(),
            id.clone(),
            fence.clone(),
            worker,
            deadline(),
            clock,
        )
    };
    let report_clock = trace();
    let binding = report(report_clock.clone()).await.unwrap();
    let expiry = binding.lease_expires_at;
    assert!(expiry < shift(start, 5));
    assert_eq!(binding.expires_at, expiry);
    assert_eq!(
        report(report_clock.change_last(expiry)).await.unwrap_err(),
        ReadFailure::PermissionDenied
    );

    let read = |clock: Arc<TraceClock>| {
        group.read_worker_soft_telemetry(
            group,
            group,
            route.clone(),
            id.clone(),
            coordinator,
            deadline(),
            clock,
        )
    };
    let read_clock = trace();
    let auth = read(read_clock.clone()).await.unwrap();
    assert_eq!(auth.member.unwrap().lease.fence, *fence);
    assert_eq!(auth.revision.expires_at, expiry);
    assert!(auth.reauthorized_at > auth.revision.observed_at);
    assert_eq!(
        read(read_clock.change_last(expiry)).await.unwrap_err(),
        ReadFailure::PermissionDenied
    );
    assert_eq!(
        read(read_clock.change_last(auth.revision.observed_at))
            .await
            .unwrap_err(),
        ReadFailure::Unavailable,
    );
}

fn observation(
    response: wire::ReadWorkerSoftTelemetryResponse,
) -> wire::WorkerSoftTelemetryObservation {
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
    async fn authority(&self) -> Result<wire::meta_backup_operation_authority_service_client::MetaBackupOperationAuthorityServiceClient<Channel>, Status>{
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
        crate::backup_observation::require_observation(response.into_inner())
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
        let requested = from_wire_time(
            req.claim
                .as_ref()
                .and_then(|c| c.required_through.as_ref())
                .ok_or_else(|| Status::invalid_argument("claim horizon"))?,
        );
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
            match frame
                .value
                .ok_or_else(|| Status::invalid_argument("empty frame"))?
            {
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

    type ReadExactBackupRangeStream = ReceiverStream<Result<wire::MetaBackupReadFrame, Status>>;

    async fn read_exact_backup_range(
        &self,
        request: Request<wire::MetaBackupReadClaim>,
    ) -> Result<Response<Self::ReadExactBackupRangeStream>, Status> {
        let req = request.into_inner();
        if req.offset.unwrap_or(0) == 0 {}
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
                .checked_add(
                    usize::try_from(length).map_err(|_| Status::invalid_argument("length"))?,
                )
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

    type ReadCapturedArchiveRangeStream = ReceiverStream<Result<wire::MetaBackupReadFrame, Status>>;

    async fn read_captured_archive_range(
        &self,
        _request: Request<tonic::Streaming<wire::MetaBackupCapturedReadFrame>>,
    ) -> Result<Response<Self::ReadCapturedArchiveRangeStream>, Status> {
        Err(Status::unimplemented(
            "qualification captures no archive member",
        ))
    }

    async fn extend_exact_coverage_retention(
        &self,
        _request: Request<wire::MetaCoverageExtensionStart>,
    ) -> Result<Response<wire::MetaCoverageExtensionAck>, Status> {
        Err(Status::unimplemented(
            "qualification extends no archive retention",
        ))
    }

    async fn reconcile_exact_coverage_retention(
        &self,
        _request: Request<wire::MetaCoverageExtensionReconcile>,
    ) -> Result<Response<wire::MetaCoverageExtensionReconciled>, Status> {
        Err(Status::unimplemented(
            "qualification reconciles no archive retention",
        ))
    }
}

type SourceClient = wire::source_bootstrap_service_client::SourceBootstrapServiceClient<Channel>;

async fn recover_once(serving: &runtime::RunningUserHost, clock: Arc<dyn TrustedReadClock>) {
    let now = clock.now().unwrap();
    let deadline =
        ReadDeadline::start_recovery(now, shift(now, 140), Duration::from_secs(140)).unwrap();
    let result = serving.run_root_recovery(deadline).await.unwrap();
    assert!(result.released_at.index > 0);
    result.floor_hydration.unwrap();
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

async fn provision_scope(
    admin: &mut RecoveryControl,
    root_route: &meta_protocol::command::MetaScopeRoute,
    admin_leaf: [u8; 32],
    admin_rev: u64,
    policy: wire::provision_root_scope::Policy,
    archive_prefix: &str,
    archive_scope: [u8; 32],
    operation_id: &[u8],
    now: InstantValue,
) -> (meta_protocol::command::MetaScopeRoute, ScopeRecoveryPending) {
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
    admin: &mut RecoveryControl,
    root_route: &meta_protocol::command::MetaScopeRoute,
    anchor: &wire::RootRecoveryActorFence,
    routes: &[meta_protocol::command::MetaScopeRoute],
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

fn live_execution_owner_request(
    route: &meta_protocol::command::MetaScopeRoute,
    intent: &ExecutionOwnerIntent,
) -> wire::ExecutionOwnerMutationRequest {
    use wire::execution_owner_mutation_request::Action as A;
    let action = match &intent.action {
        ExecutionAction::AcquireFresh { lease_millis } => {
            A::AcquireFresh(wire::ExecutionAcquireFresh {
                lease_millis: Some(*lease_millis),
            })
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

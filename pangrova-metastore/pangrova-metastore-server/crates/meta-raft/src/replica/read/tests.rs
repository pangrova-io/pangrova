//! Qualification only: actual OpenRaft ReadIndex and the same native state
//! machine. Transport is in-process loopback between three actual Raft nodes;
//! this is not deployed peer transport or production actor authorization.
mod coordinator;
use crate::replica::{
    execution::anchor::{read_current_anchor, AnchorObservation, AnchorRequest},
    read::deadline::ReadDeadline,
    read::{ReadFailure, TrustedReadClock},
    ApplyLimits, RaftReplica, SnapshotData, SnapshotRuntimeLimits,
};
use crate::ActualRaft as Node;
use crate::{
    codec::MetaConfig,
    log_store::{CanonicalLogCodec, LogStoreLimits, RaftLogStore},
};
use meta_protocol::root::actor::RootActorReceipt;
use meta_protocol::{
    command::{InstantValue, TypedCommand, TypedResponse},
    snapshot::SnapshotLimits,
    state::GroupPlacementIdentity,
    storage::entry::EntryLimits,
    storage::MembershipLimits,
};
use meta_protocol::{
    coordinator::{
        self as membership, CoordinatorIdentity, CoordinatorLifecycle, CoordinatorMembershipAction,
        CoordinatorMembershipCommand, CoordinatorMembershipIntent, CoordinatorRegistration,
    },
    execution::owner::{
        ExecutionAction, ExecutionOwnerCommand, ExecutionOwnerIntent, ExecutionOwnerOutcome,
    },
    root::actor::{RootActorChange, RootActorCommand, RootActorIntent},
    root::directory::{self, RootActorEnrollment, RootActorRole, EXECUTION_OWNER_SCOPE},
};
use meta_storage::{BatchLimits, GroupDb, GroupDirectory};
use openraft::{
    errors::{RPCError, ReplicationClosed, StreamingError, Unreachable},
    impls::BasicNode,
    network::RPCOption,
    raft::{AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse},
    storage::{IOFlushed, RaftLogStorage},
    type_config::alias::{EntryOf, SnapshotOf, VoteOf},
    type_config::TypeConfigExt,
    Config, OptionalSend, RaftNetworkFactory, RaftNetworkV2, ReadPolicy,
};
use std::{
    collections::BTreeMap,
    future::Future,
    io,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Semaphore;
fn error(v: impl std::fmt::Display) -> io::Error {
    io::Error::other(v.to_string())
}
fn now() -> io::Result<InstantValue> {
    let d = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(error)?;
    Ok(InstantValue {
        epoch_second: i64::try_from(d.as_secs()).map_err(error)?,
        nano: d.subsec_micros() * 1000,
    })
}
fn shift(t: InstantValue, secs: i64) -> InstantValue {
    InstantValue {
        epoch_second: t.epoch_second.checked_add(secs).unwrap(),
        nano: t.nano,
    }
}
// Only the qualification fixture creates this capability. Actual server must
// authenticate the original system actor and scope, not trust a caller field.
struct FixtureGrant {
    scope_id: Vec<u8>,
}
struct FixtureClock;
impl TrustedReadClock for FixtureClock {
    fn now(&self) -> io::Result<InstantValue> {
        now()
    }
}
async fn read_current(
    raft: &Node,
    request: AnchorRequest,
    grant: Option<&FixtureGrant>,
    barriers: &AtomicUsize,
) -> Result<AnchorObservation, ReadFailure> {
    let Some(g) = grant else {
        return Err(ReadFailure::PermissionDenied);
    };
    if g.scope_id != request.route.scope_id {
        return Err(ReadFailure::PermissionDenied);
    }
    let Ok(start) = now() else {
        return Err(ReadFailure::Unavailable);
    };
    let Ok(deadline) = ReadDeadline::start(start, request.absolute_deadline) else {
        return Err(ReadFailure::DeadlineExceeded);
    };
    barriers.fetch_add(1, Ordering::SeqCst);
    read_current_anchor(raft, request, deadline, Arc::new(FixtureClock)).await
}
type FixtureIngress = crate::node::PeerIngress<FixturePeerAuthority>;
#[derive(Clone)]
struct FixturePeerAuthority {
    voters: Arc<BTreeMap<u64, crate::peer::VerifiedPeer>>,
}
impl crate::peer::PeerAuthorizer for FixturePeerAuthority {
    type Context = crate::peer::VerifiedPeer;
    fn authorize<'a>(
        &'a self,
        context: &'a Self::Context,
        target: &'a GroupPlacementIdentity,
    ) -> impl Future<Output = io::Result<crate::peer::VerifiedPeer>> + Send + 'a {
        async move {
            if self.voters.get(&context.placement.node_id) != Some(context)
                || context.placement.cluster_incarnation != target.cluster_incarnation
                || context.placement.group_id != target.group_id
            {
                return Err(io::Error::other("fixture peer authority denied"));
            }
            Ok(context.clone())
        }
    }
}
/// Actual same physical ingress; only the test's existing exact peer
/// authorization is held in a separate pure admission queue.
struct QueuedPeerAuthority {
    original: FixturePeerAuthority,
    permits: Arc<Semaphore>,
    entered: Arc<AtomicUsize>,
}
impl crate::peer::PeerAuthorizer for QueuedPeerAuthority {
    type Context = crate::peer::VerifiedPeer;
    fn authorize<'a>(
        &'a self,
        context: &'a Self::Context,
        target: &'a GroupPlacementIdentity,
    ) -> impl Future<Output = io::Result<crate::peer::VerifiedPeer>> + Send + 'a {
        async move {
            self.entered.fetch_add(1, Ordering::SeqCst);
            let _permit = self.permits.acquire().await.map_err(error)?;
            crate::peer::PeerAuthorizer::authorize(&self.original, context, target).await
        }
    }
}
#[inline(never)]
fn queued_snapshot_authorization<'a>(
    source: &'a Node,
    target: &'a FixtureIngress,
    authority: FixturePeerAuthority,
) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
    Box::pin(async move {
        use sha2::{Digest, Sha256};
        use std::io::Read;
        let mut original = source
            .get_snapshot()
            .await
            .unwrap()
            .expect("actual original Ready snapshot");
        let manifest = original.snapshot.manifest().to_vec();
        let mut digest = Sha256::new();
        let mut bytes = 0u64;
        let mut buffer = [0u8; 4096];
        let reader = original.snapshot.read_handle().unwrap();
        loop {
            let n = reader.read(&mut buffer).unwrap();
            if n == 0 {
                break;
            }
            digest.update(&buffer[..n]);
            bytes += n as u64;
        }
        assert!(bytes > 0);
        let selected = target
            .qualification_raft()
            .get_snapshot()
            .await
            .unwrap()
            .unwrap()
            .meta;
        let permits = Arc::new(Semaphore::new(1));
        let held = permits.clone().acquire_owned().await.unwrap();
        let entered = Arc::new(AtomicUsize::new(0));
        let peer = authority.voters.get(&1).unwrap().clone();
        let queued = target.qualification_peer_queue(QueuedPeerAuthority {
            original: authority,
            permits,
            entered: entered.clone(),
        });
        let wall = now().unwrap();
        let deadline =
            ReadDeadline::start_recovery(wall, shift(wall, 5), Duration::from_millis(100)).unwrap();
        let error = tokio::time::timeout(
            Duration::from_secs(2),
            queued.begin_snapshot(
                &peer,
                openraft::impls::Vote::new_committed(1, 1),
                original.meta,
                manifest,
                bytes,
                digest.finalize().into(),
                deadline,
                Arc::new(FixtureClock),
            ),
        )
        .await
        .expect("first actual peer authorization stayed queued past original deadline")
        .err()
        .unwrap();
        assert_eq!(entered.load(Ordering::SeqCst), 1);
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(error
            .to_string()
            .contains("snapshot initial peer authorization deadline"));
        drop(held);
        assert_eq!(
            target
                .qualification_raft()
                .get_snapshot()
                .await
                .unwrap()
                .unwrap()
                .meta,
            selected
        );
    })
}
#[derive(Clone)]
struct InProcess {
    nodes: Arc<Mutex<BTreeMap<u64, Arc<FixtureIngress>>>>,
    blocked: Arc<AtomicBool>,
    local: crate::peer::VerifiedPeer,
    guard: crate::peer::PeerFrameGuard,
}
struct Peer {
    net: InProcess,
    target: u64,
}
impl Peer {
    fn target(&self) -> Result<Arc<FixtureIngress>, Unreachable<MetaConfig>> {
        if self.net.blocked.load(Ordering::SeqCst) {
            return Err(Unreachable::new(&io::Error::other("fixture partition")));
        }
        self.net
            .nodes
            .lock()
            .unwrap()
            .get(&self.target)
            .cloned()
            .ok_or_else(|| Unreachable::new(&io::Error::other("fixture peer absent")))
    }
}
impl RaftNetworkFactory<MetaConfig> for InProcess {
    type Network = Peer;
    async fn new_client(&mut self, target: u64, _: &BasicNode) -> Peer {
        Peer {
            net: self.clone(),
            target,
        }
    }
}
impl RaftNetworkV2<MetaConfig> for Peer {
    type SnapshotData = SnapshotData;
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<MetaConfig>,
        _: RPCOption,
    ) -> Result<AppendResult<MetaConfig>, RPCError<MetaConfig>> {
        let reply = self
            .target()
            .map_err(RPCError::Unreachable)?
            .append(&self.net.local, rpc.clone())
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;
        self.net
            .guard
            .validate_append_response(&rpc, &reply)
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;
        Ok(reply)
    }
    async fn vote(
        &mut self,
        rpc: VoteRequest<MetaConfig>,
        _: RPCOption,
    ) -> Result<VoteResponse<MetaConfig>, RPCError<MetaConfig>> {
        let reply = self
            .target()
            .map_err(RPCError::Unreachable)?
            .vote(&self.net.local, rpc)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;
        self.net
            .guard
            .validate_vote_response(&reply)
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;
        Ok(reply)
    }
    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<MetaConfig>,
        _: RPCOption,
    ) -> Result<VoteResponse<MetaConfig>, RPCError<MetaConfig>> {
        let reply = self
            .target()
            .map_err(RPCError::Unreachable)?
            .pre_vote(&self.net.local, rpc)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;
        self.net
            .guard
            .validate_vote_response(&reply)
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;
        Ok(reply)
    }
    async fn full_snapshot(
        &mut self,
        vote: VoteOf<MetaConfig>,
        snapshot: SnapshotOf<MetaConfig, Self::SnapshotData>,
        _: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _: RPCOption,
    ) -> Result<SnapshotResponse<MetaConfig>, StreamingError<MetaConfig>> {
        let target = self.target().map_err(StreamingError::Unreachable)?;
        let mut source = snapshot
            .snapshot
            .prepare_transfer(2 * 1024 * 1024, 65536)
            .map_err(|e| StreamingError::Unreachable(Unreachable::new(&e)))?;
        let t = now().map_err(|e| StreamingError::Unreachable(Unreachable::new(&e)))?;
        let absolute = InstantValue {
            epoch_second: t.epoch_second + 30,
            nano: t.nano,
        };
        let deadline = crate::replica::read::deadline::ReadDeadline::start_recovery(
            t,
            absolute,
            std::time::Duration::from_secs(30),
        )
        .unwrap();
        let mut receive = target
            .begin_snapshot(
                &self.net.local,
                vote,
                snapshot.meta,
                source.manifest().to_vec(),
                source.artifact_bytes(),
                source.artifact_sha256(),
                deadline,
                Arc::new(FixtureClock),
            )
            .await
            .map_err(|e| StreamingError::Unreachable(Unreachable::new(&e)))?;
        while let Some((offset, chunk)) = source
            .next_chunk()
            .map_err(|e| StreamingError::Unreachable(Unreachable::new(&e)))?
        {
            receive = receive
                .write_chunk(offset, chunk)
                .await
                .map_err(|e| StreamingError::Unreachable(Unreachable::new(&e)))?;
        }
        let reply = target
            .finish_snapshot(&self.net.local, receive)
            .await
            .map_err(|e| StreamingError::Unreachable(Unreachable::new(&e)))?;
        self.net
            .guard
            .validate_snapshot_response(&reply)
            .map_err(|e| StreamingError::Unreachable(Unreachable::new(&e)))?;
        Ok(reply)
    }
}
struct Root(PathBuf);
impl Drop for Root {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn private(path: &PathBuf) {
    let mut b = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        b.mode(0o700);
    }
    b.create(path).unwrap();
}
use crate::replica::{execution::tests as domain, root::recovery::tests as root_fixture};
type FixtureLimits = (
    BatchLimits,
    EntryLimits,
    ApplyLimits,
    SnapshotLimits,
    SnapshotRuntimeLimits,
);
fn fixture_limits() -> FixtureLimits {
    let member = MembershipLimits {
        max_configs: 4,
        max_voters_per_config: 10,
        max_nodes: 20,
        max_endpoint_bytes: 128,
        max_payload_bytes: 4096,
    };
    // Actual source, Coordinator, execution, Watch and full group/scope recovery
    // capacities; not the former undersized three-scope synthetic snapshot.
    let features = 1
        | 4
        | 8
        | 32
        | 64
        | 128
        | meta_protocol::managed::format::MANAGED_SOURCE_FEATURES
        | meta_protocol::journal::acceptance::FEATURE_QUERY_JOURNAL;
    let batch = BatchLimits::new(4096, 16384, 5 * 1024 * 1024, 128 * 1024 * 1024).unwrap();
    let entry = EntryLimits {
        max_entry_payload_bytes: 4 * 1024 * 1024 + 256,
        max_command_bytes: 4 * 1024 * 1024,
        membership: member,
        supported_features: features,
    };
    let apply = ApplyLimits {
        max_anchors: 8,
        max_receipt_bytes: 32768,
        scan_records: meta_protocol::source::policy::sql_roster_required_scan_bounds()
            .unwrap()
            .0,
        scan_bytes: 8 * 1024 * 1024,
    };
    let snapshot = SnapshotLimits {
        membership: member,
        supported_features: features,
        max_manifest_bytes: 8192,
        max_records: 8192,
        max_stream_bytes: 64 * 1024 * 1024,
        max_key_bytes: 16375,
        max_value_bytes: 4 * 1024 * 1024,
    };
    let runtime = SnapshotRuntimeLimits {
        stage_records: 16,
        stage_bytes: 8 * 1024 * 1024,
        artifact_files: 32,
        artifact_bytes: 256 * 1024 * 1024,
        max_inactive_records: 16384,
        max_inactive_bytes: 128 * 1024 * 1024,
        gc_records: 16,
        gc_bytes: 8 * 1024 * 1024,
        uniqueness_records: 8192,
        uniqueness_bytes: 64 * 1024 * 1024,
    };
    (batch, entry, apply, snapshot, runtime)
}
async fn make_physical(
    root: &Root,
    placement: &GroupPlacementIdentity,
    limits: FixtureLimits,
    crypto: Arc<rustls::crypto::CryptoProvider>,
) -> (GroupDb, RaftReplica, Arc<Semaphore>) {
    let dir = root.0.join(format!("node-{}", placement.node_id));
    private(&dir);
    let directory = GroupDirectory::new(&dir, std::ffi::OsStr::new("data")).unwrap();
    let (batch, entry, apply, snapshot, runtime) = limits;
    let permits = Arc::new(Semaphore::new(4));
    let (db, state) = RaftReplica::create_new(
        &directory,
        placement,
        batch,
        entry,
        apply,
        snapshot,
        runtime,
        permits.clone(),
        crypto,
    )
    .await
    .unwrap();
    (db, state, permits)
}
#[inline(never)]
fn make_node<'a>(
    placement: GroupPlacementIdentity,
    db: GroupDb,
    state: RaftReplica,
    permits: Arc<Semaphore>,
    nodes: Arc<Mutex<BTreeMap<u64, Arc<FixtureIngress>>>>,
    blocked: Arc<AtomicBool>,
    authority: FixturePeerAuthority,
    entries: &'a [EntryOf<MetaConfig>],
    crypto: Arc<rustls::crypto::CryptoProvider>,
    archive: Arc<
        impl crate::replica::PeerArchiveAuthority + crate::replica::GroupArchiveAuthority + 'static,
    >,
    clock: Arc<dyn TrustedReadClock>,
) -> std::pin::Pin<Box<dyn Future<Output = Arc<FixtureIngress>> + Send + 'a>> {
    Box::pin(async move {
        let (batch, entry) = state
            .current_read_core()
            .run(|inner| Ok((inner.limits, inner.entry_limits)))
            .await
            .unwrap();
        let log_limits = LogStoreLimits {
            batch,
            max_entries: 1024,
            max_bytes: 64 * 1024 * 1024,
            page_entries: 2,
            page_bytes: 6 * 1024 * 1024,
            recovery_timeout: Duration::from_secs(60),
        };
        let mut logs = RaftLogStore::<MetaConfig, _>::open(
            db,
            CanonicalLogCodec::new(entry),
            log_limits,
            permits,
        )
        .await
        .unwrap();
        let (tx, rx) = MetaConfig::oneshot::<io::Result<()>>();
        logs.append(entries.to_vec(), IOFlushed::signal(tx))
            .await
            .unwrap();
        rx.await.unwrap().unwrap();
        // The actual replayed committed entries were originally produced by a
        // committed leader. Persist that exact prior vote before restarting Raft;
        // a default vote could elect the same leader id and reuse lost LogIds.
        let prior = entries.last().unwrap().log_id;
        let vote =
            openraft::impls::Vote::new_committed(prior.leader_id.term, prior.leader_id.node_id);
        logs.save_vote(&vote).await.unwrap();
        assert_eq!(
            openraft::RaftLogReader::read_vote(&mut logs).await.unwrap(),
            Some(vote)
        );
        logs.save_committed(Some(prior)).await.unwrap();
        assert!(logs.verify_startup_state(&state).await.is_ok());
        let config = Arc::new(
            Config {
                cluster_name: "v17-readindex-qualification".into(),
                max_payload_entries: 1,
                max_append_entries: Some(1),
                snapshot_max_chunk_size: 65536,
                snapshot_policy: openraft::SnapshotPolicy::Never,
                heartbeat_interval: 50,
                election_timeout_min: 150,
                election_timeout_max: 300,
                ..Default::default()
            }
            .validate()
            .unwrap(),
        );
        let horizon = crate::live_horizon::LiveHorizon::new(4096, 4096).unwrap();
        let local = authority.voters.get(&placement.node_id).unwrap().clone();
        let leaf = if placement.node_id == 1 {
            [4; 32]
        } else {
            [19 + placement.node_id as u8; 32]
        };
        let process = local.process_incarnation.clone();
        let recovery = crate::node::GroupRecoveryRuntime {
            placement: placement.clone(),
            clock,
            crypto,
            authority: archive.clone(),
            local: crate::replica::LocalRootRecoveryIdentity {
                process_incarnation: process.clone(),
                certificate_sha256: leaf,
            },
            recovery_timeout: Duration::from_secs(30),
        };
        Arc::new(
            crate::node::PreparedGroup::prepare_owned(
                &placement,
                config,
                |guard, _| {
                    Ok(InProcess {
                        nodes,
                        blocked,
                        local,
                        guard,
                    })
                },
                logs,
                state,
                horizon,
                recovery,
            )
            .await
            .unwrap()
            .authorize_existing_root(leaf, &process)
            .await
            .unwrap()
            .run()
            .bind_peer_authority(authority, archive),
        )
    })
}
async fn apply_fixture(
    sm: &RaftReplica,
    copies: &[(GroupPlacementIdentity, &mut RaftReplica)],
    entries: &mut Vec<EntryOf<MetaConfig>>,
    f: &mut domain::QualifiedExecutionFixture,
    command: TypedCommand,
) -> TypedResponse {
    let next = f.root.next_index;
    let mut states = vec![sm];
    states.extend(copies.iter().map(|(_, s)| &**s));
    let r = root_fixture::apply_replicated(&states, entries, next, command).await;
    f.root.next_index = next + 1;
    r
}
#[inline(never)]
fn terminal_and_revoked<'a, 'b: 'a>(
    db: &'a GroupDb,
    sm: &'a RaftReplica,
    copies: &'a [(GroupPlacementIdentity, &'b mut RaftReplica)],
    entries: &'a mut Vec<EntryOf<MetaConfig>>,
    f: &'a mut domain::QualifiedExecutionFixture,
) -> std::pin::Pin<Box<dyn Future<Output = (u64, RootActorReceipt)> + Send + 'a>> {
    Box::pin(async move {
        let registry = f
            .root
            .active_scopes
            .iter()
            .find(|r| r.scope_id == membership::COORDINATOR_REGISTRY_SCOPE)
            .unwrap()
            .clone();
        let source = f
            .root
            .active_scopes
            .iter()
            .find(|r| r.scope_id == directory::SECURITY_SOURCE_PUBLICATION_SCOPE)
            .unwrap()
            .clone();
        let mut allowed = vec![
            registry.scope_id.clone(),
            source.scope_id.clone(),
            f.route.scope_id.clone(),
        ];
        allowed.sort();
        let observed = shift(f.root.base, 4);
        let absolute_deadline = shift(f.root.base, 200);
        let mut revocation = None;
        for (cert, name, terminal) in [
            ([11; 32], "terminal-coordinator", true),
            ([12; 32], "revoked-coordinator", false),
        ] {
            let identity = CoordinatorIdentity {
                coordinator_id: name.into(),
                incarnation: "instance".into(),
            };
            let enrollment = RootActorEnrollment {
                qualified_worker_pool_id: None,
                cluster_incarnation: f.route.cluster_incarnation.clone(),
                certificate_sha256: cert,
                role: RootActorRole::Coordinator,
                logical_id: identity.coordinator_id.clone(),
                process_incarnation: identity.incarnation.clone(),
                worker_admission_domain_id: None,
                root_authority_epoch: f.root.route.authority_epoch,
                registry_authority_epoch: registry.authority_epoch,
                active: true,
                allowed_scopes: allowed.clone(),
            };
            let intent = RootActorIntent {
                operation_id: format!("enroll-{name}").into_bytes(),
                administrator_certificate: [7; 32],
                administrator_revision: 1,
                absolute_deadline,
                change: RootActorChange::Enroll(enrollment),
            };
            let cmd = RootActorCommand {
                route: f.root.route.clone(),
                intent_sha256: intent.digest().unwrap(),
                intent,
                observed_at: observed,
                activation_version: 1,
                archive_evidence: Some(f.root.evidence.clone()),
            };
            let enroll =
                match apply_fixture(sm, copies, entries, f, TypedCommand::RootActor(cmd)).await {
                    TypedResponse::RootActor(r) => r,
                    v => panic!("original actor enroll: {v:?}"),
                };
            if terminal {
                let mut intent = CoordinatorMembershipIntent {
                    operation_id: b"terminal-register".to_vec(),
                    certificate_sha256: cert,
                    enrollment_revision: enroll.applied_revision,
                    absolute_deadline,
                    action: CoordinatorMembershipAction::Register {
                        registration: CoordinatorRegistration {
                            identity,
                            host: "terminal".into(),
                            http_port: 9000,
                            capabilities: None,
                        },
                        expected: None,
                        lease_millis: 60_000,
                    },
                };
                let evidence = domain::empty_evidence(db, membership::COORDINATOR_REGISTRY_SCOPE);
                let cmd = CoordinatorMembershipCommand::from_intent(
                    &intent,
                    registry.clone(),
                    observed,
                    1,
                    Some(evidence.clone()),
                )
                .unwrap();
                let reg = match apply_fixture(
                    sm,
                    copies,
                    entries,
                    f,
                    TypedCommand::CoordinatorMembership(cmd),
                )
                .await
                {
                    TypedResponse::CoordinatorMembership(r) => r,
                    v => panic!("terminal register: {v:?}"),
                };
                intent.operation_id = b"terminal-drain".to_vec();
                intent.action = CoordinatorMembershipAction::BeginDrain {
                    expected: reg.fence,
                };
                let cmd = CoordinatorMembershipCommand::from_intent(
                    &intent,
                    registry.clone(),
                    observed,
                    1,
                    Some(evidence.clone()),
                )
                .unwrap();
                let drain = match apply_fixture(
                    sm,
                    copies,
                    entries,
                    f,
                    TypedCommand::CoordinatorMembership(cmd),
                )
                .await
                {
                    TypedResponse::CoordinatorMembership(r) => r,
                    v => panic!("terminal drain: {v:?}"),
                };
                intent.operation_id = b"terminal-retire".to_vec();
                intent.action = CoordinatorMembershipAction::Retire {
                    expected: drain.fence,
                };
                let cmd = CoordinatorMembershipCommand::from_intent(
                    &intent,
                    registry.clone(),
                    observed,
                    1,
                    Some(evidence),
                )
                .unwrap();
                assert!(
                    matches!(apply_fixture(sm,copies,entries,f,TypedCommand::CoordinatorMembership(cmd)).await,TypedResponse::CoordinatorMembership(r) if r.lifecycle==CoordinatorLifecycle::Retired)
                );
            } else {
                let intent = RootActorIntent {
                    operation_id: b"revoke-coordinator".to_vec(),
                    administrator_certificate: [7; 32],
                    administrator_revision: 1,
                    absolute_deadline,
                    change: RootActorChange::Revoke {
                        certificate: cert,
                        expected_revision: enroll.applied_revision,
                    },
                };
                let cmd = RootActorCommand {
                    route: f.root.route.clone(),
                    intent_sha256: intent.digest().unwrap(),
                    intent,
                    observed_at: observed,
                    activation_version: 1,
                    archive_evidence: Some(f.root.evidence.clone()),
                };
                let TypedResponse::RootActor(receipt) =
                    apply_fixture(sm, copies, entries, f, TypedCommand::RootActor(cmd)).await
                else {
                    panic!("original coordinator revocation did not commit")
                };
                revocation = Some((enroll.applied_revision, receipt));
            }
        }
        revocation.unwrap()
    })
}

/// One ReadIndex authenticates the caller and examines the target under
/// the same physical root. Invalid identities must not reveal a stale route.
async fn verify_snapshot_preflight(
    group: &crate::node::RunningGroup,
    route: &meta_protocol::command::MetaScopeRoute,
    admin: [u8; 32],
) {
    use crate::node::{RootRecoveryControlAction, RootRecoveryControlRequest};
    use crate::replica::read::BARRIER_ATTEMPTS;
    use meta_protocol::snapshot::role::RoleAction;
    let mut stale = route.clone();
    stale.owner_epoch += 1;
    use meta_protocol::{receipt::archive::transfer::ArchiveActor, snapshot::role::GrantAction};
    let revoke = RootRecoveryControlAction::SnapshotRole {
        target_route: stale.clone(),
        expected_role: None,
        action: RoleAction::Revoke,
    };
    let wrong_grant = RootRecoveryControlAction::SnapshotGrant {
        target_route: stale,
        target: GroupPlacementIdentity {
            cluster_incarnation: route.cluster_incarnation.clone(),
            group_id: route.group_id.clone(),
            node_id: 1,
            storage_generation: 1,
        },
        anchor: ArchiveActor {
            execution_id: meta_protocol::root::anchor::ROOT_RECOVERY_EXECUTION_ID.into(),
            owner_id: "different".into(),
            owner_incarnation: "stale".into(),
            fencing_token: 1,
        },
        expected_role: [5; 32],
        expected_grant: None,
        action: GrantAction::Revoke,
    };
    let original = crate::node::OriginalRootAdministrator {
        certificate_sha256: admin,
        enrollment_revision: 1,
    };
    for (certificate, operation_id, original_admin, action, expected) in [
        (admin, None, None, revoke.clone(), ReadFailure::StaleRoute),
        (
            admin,
            Some(b"unexpected".to_vec()),
            None,
            revoke.clone(),
            ReadFailure::PermissionDenied,
        ),
        (
            admin,
            None,
            Some(original),
            revoke.clone(),
            ReadFailure::PermissionDenied,
        ),
        ([12; 32], None, None, revoke, ReadFailure::PermissionDenied),
        (
            admin,
            None,
            None,
            wrong_grant,
            ReadFailure::PermissionDenied,
        ),
    ] {
        let at = now().unwrap();
        let absolute_deadline = shift(at, 5);
        let request = RootRecoveryControlRequest {
            route: route.clone(),
            original_admin,
            operation_id,
            absolute_deadline,
            action,
        };
        BARRIER_ATTEMPTS
            .scope(std::cell::Cell::new(0), async {
                let result = group
                    .mutate_root_recovery(
                        request,
                        certificate,
                        ReadDeadline::start(at, absolute_deadline).unwrap(),
                        Arc::new(FixtureClock),
                    )
                    .await;
                assert_eq!(result.err(), Some(expected));
                assert_eq!(BARRIER_ATTEMPTS.with(std::cell::Cell::get), 1);
            })
            .await;
    }
}

/// Use the same three physical voters as the admin control cases. Only the
/// qualification reads raw rows again to compare the exact committed bytes.
async fn verify_group_selection(
    group: &crate::node::RunningGroup,
    route: &meta_protocol::command::MetaScopeRoute,
    admin: [u8; 32],
) {
    use crate::replica::{
        read::{with_verified_view, BARRIER_ATTEMPTS},
        root::control::select_root_actor,
    };
    use meta_protocol::root::genesis::ROOT_GENESIS_KEY;
    use meta_storage::Family;

    let deadline = || {
        let now = now().unwrap();
        ReadDeadline::start(now, shift(now, 5)).unwrap()
    };
    let expected = route.clone();
    with_verified_view(
        &group.qualification_raft(),
        deadline(),
        Arc::new(FixtureClock),
        move |inner, view, selected, cluster, root, applied, observed| {
            let cut = select_root_actor(
                inner,
                view,
                selected,
                cluster,
                root,
                applied,
                observed,
                &expected,
                admin,
                RootActorRole::Administrator,
            )?
            .unwrap();
            assert_eq!(cut.actor.applied, applied);
            assert_eq!(cut.actor.observed, observed);
            assert_eq!(cut.actor.route, expected);
            assert!(cut
                .marker
                .retention_released
                .as_ref()
                .unwrap()
                .released_at
                .at_or_before(applied));
            assert_eq!(
                cut.marker.encode().unwrap(),
                view.read(Family::HardState, ROOT_GENESIS_KEY)
                    .unwrap()
                    .unwrap(),
            );
            let key = directory::group_key(selected.generation, root).unwrap();
            assert_eq!(
                cut.descriptor_raw,
                view.read(Family::State, &key).unwrap().unwrap()
            );
            let (revision, descriptor) =
                directory::GroupDescriptor::decode(&cut.descriptor_raw).unwrap();
            assert!(revision <= applied.index);
            assert_eq!(cut.descriptor, descriptor);
            Ok(Ok(()))
        },
    )
    .await
    .unwrap();

    let mut stale = route.clone();
    stale.owner_epoch += 1;
    for (requested, caller, failure) in [
        (route.clone(), admin, None),
        (route.clone(), [12; 32], Some(ReadFailure::PermissionDenied)),
        (stale, admin, Some(ReadFailure::StaleRoute)),
    ] {
        BARRIER_ATTEMPTS
            .scope(std::cell::Cell::new(0), async {
                let result = group
                    .read_root_group_status(
                        requested,
                        b"unregistered-group".to_vec(),
                        caller,
                        deadline(),
                        Arc::new(FixtureClock),
                    )
                    .await;
                assert_eq!(BARRIER_ATTEMPTS.with(std::cell::Cell::get), 1);
                match failure {
                    Some(expected) => assert_eq!(result, Err(expected)),
                    None => assert!(result.unwrap().witness.is_none()),
                }
            })
            .await;
    }
}

async fn verify_root_status(
    group: Arc<crate::node::RunningGroup>,
    route: meta_protocol::command::MetaScopeRoute,
    (expected_revision, receipt): (u64, RootActorReceipt),
) {
    use crate::node::{
        OriginalRootAdministrator, RootRecoveryControlAction, RootRecoveryControlRequest,
    };
    use crate::replica::RootControlOperationStatus::{KnownMissing, Receipt};
    use meta_protocol::state::OperationReceipt;

    let admin = [7; 32];
    verify_snapshot_preflight(&group, &route, admin).await;
    verify_group_selection(&group, &route, admin).await;
    let original = RootRecoveryControlRequest {
        route,
        original_admin: Some(OriginalRootAdministrator {
            certificate_sha256: admin,
            enrollment_revision: 1,
        }),
        operation_id: Some(receipt.operation_id.clone()),
        absolute_deadline: receipt.absolute_deadline,
        action: RootRecoveryControlAction::Revoke {
            certificate: [12; 32],
            expected_revision,
        },
    };
    let resolve = |request, presented| {
        let at = now().unwrap();
        let deadline = ReadDeadline::start(at, shift(at, 5)).unwrap();
        group.resolve_root_recovery_operation(request, presented, deadline, Arc::new(FixtureClock))
    };
    assert_eq!(
        resolve(original.clone(), admin).await.unwrap(),
        (
            Receipt(OperationReceipt::RootActor(receipt.clone())),
            receipt.operation_id.clone(),
            receipt.intent_sha256
        ),
    );
    let mut wrong_admin = original.clone();
    wrong_admin
        .original_admin
        .as_mut()
        .unwrap()
        .enrollment_revision += 1;
    let mut changed = original.clone();
    changed.absolute_deadline = shift(changed.absolute_deadline, 1);
    for denied in [wrong_admin, changed] {
        assert_eq!(
            resolve(denied, admin).await,
            Err(ReadFailure::PermissionDenied)
        );
    }
    let mut stale = original.clone();
    stale.route.owner_epoch += 1;
    assert_eq!(resolve(stale, admin).await, Err(ReadFailure::StaleRoute));
    let mut missing = original;
    missing.operation_id = Some(b"unsubmitted-revocation".to_vec());
    assert_eq!(
        resolve(missing.clone(), [12; 32]).await,
        Err(ReadFailure::PermissionDenied)
    );
    let (status, operation, _) = resolve(missing, admin).await.unwrap();
    assert_eq!(operation, b"unsubmitted-revocation");
    assert!(
        matches!(status, KnownMissing { applied } if applied.index >= receipt.applied_revision)
    );
}
fn concrete_future_bytes<F: Future>(_: fn() -> F) -> usize {
    std::mem::size_of::<F>()
}
#[inline(never)]
fn boxed_readindex_case() -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(readindex_case())
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn actual_three_replica_readindex_same_state_and_partition() {
    eprintln!(
        "actual ReadIndex concrete case future bytes: {}",
        concrete_future_bytes(readindex_case)
    );
    let case = boxed_readindex_case();
    assert!(std::mem::size_of_val(&case) <= 64);
    case.await;
}
#[inline(never)]
async fn readindex_case() {
    eprintln!("actual ReadIndex fixture entered");
    let t = now().unwrap();
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "pangrova-readindex-{}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    private(&path);
    let root = Root(std::fs::canonicalize(path).unwrap());
    let places = (1..=3u64)
        .map(|node_id| GroupPlacementIdentity {
            cluster_incarnation: b"read-index-fixture-cluster".to_vec(),
            group_id: b"read-index-fixture-group".to_vec(),
            node_id,
            storage_generation: 1,
        })
        .collect::<Vec<_>>();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let limits = fixture_limits();
    let (db1, mut sm1, p1) = make_physical(&root, &places[0], limits, provider.clone()).await;
    let (db2, mut sm2, p2) = make_physical(&root, &places[1], limits, provider.clone()).await;
    let (db3, mut sm3, p3) = make_physical(&root, &places[2], limits, provider.clone()).await;
    let (_, entry, apply, snapshot, _) = limits;
    let mut replicas = [(places[1].clone(), &mut sm2), (places[2].clone(), &mut sm3)];
    let (initial, mut entries) = root_fixture::qualify_initial_root_replicated_at(
        &db1,
        &mut sm1,
        &places[0],
        &mut replicas,
        entry.membership,
        apply,
        snapshot,
        shift(t, -8),
    )
    .await;
    eprintln!("actual ReadIndex physical root qualified");
    let mut f = domain::qualify_execution_domain_replicated(
        &db1,
        &mut sm1,
        &places[0],
        &mut replicas,
        &mut entries,
        initial,
        entry.membership,
        snapshot,
        apply,
        &provider,
    )
    .await;
    eprintln!("actual ReadIndex execution domain qualified");
    let revocation = terminal_and_revoked(&db1, &sm1, &replicas, &mut entries, &mut f).await;
    let live = match f
        .operation_replicated(
            &db1,
            &sm1,
            &replicas,
            &mut entries,
            b"acquire-live",
            "live",
            ExecutionAction::AcquireFresh {
                lease_millis: 60_000,
            },
            4,
            200,
        )
        .await
    {
        TypedResponse::ExecutionOwner(r) => match r.outcome {
            ExecutionOwnerOutcome::Anchor { anchor, .. } => anchor,
            v => panic!("live anchor: {v:?}"),
        },
        v => panic!("actual acquire live: {v:?}"),
    };
    assert!(
        matches!(f.operation_replicated(&db1,&sm1,&replicas,&mut entries,b"acquire-expired","expired",ExecutionAction::AcquireFresh{lease_millis:1000},4,200).await,TypedResponse::ExecutionOwner(r) if matches!(r.outcome,ExecutionOwnerOutcome::Anchor{..}))
    );
    let live_token = live.fencing_token;
    assert!(live_token > 0);
    let route = f.route.clone();
    let owner = f.coordinator.clone();
    let current_cert = f.certificate;
    let enrollment_revision = f.enrollment_revision;
    let renewal_evidence = domain::empty_evidence(&db1, EXECUTION_OWNER_SCOPE);
    eprintln!("actual ReadIndex exact replicated fixture complete");
    drop(replicas);
    let authority = FixturePeerAuthority {
        voters: Arc::new(
            places
                .iter()
                .map(|p| {
                    (
                        p.node_id,
                        crate::peer::VerifiedPeer {
                            placement: p.clone(),
                            process_incarnation: if p.node_id == 1 {
                                b"fixture-node-inc".to_vec()
                            } else {
                                format!("fixture-node-inc-{}", p.node_id).into_bytes()
                            },
                            role: crate::peer::PeerRole::Voter,
                            membership_log_id: meta_protocol::storage::PersistedLogId {
                                term: 0,
                                node_id: 1,
                                index: 0,
                            },
                        },
                    )
                })
                .collect(),
        ),
    };
    let nodes = Arc::new(Mutex::new(BTreeMap::new()));
    let blocked = Arc::new(AtomicBool::new(false));
    let mut running = Vec::new();
    for (placement, db, state, permits) in [
        (places[0].clone(), db1, sm1, p1),
        (places[1].clone(), db2, sm2, p2),
        (places[2].clone(), db3, sm3, p3),
    ] {
        let id = placement.node_id;
        eprintln!("actual ReadIndex starting physical voter {id}");
        let node = make_node(
            placement,
            db,
            state,
            permits,
            nodes.clone(),
            blocked.clone(),
            authority.clone(),
            &entries,
            provider.clone(),
            Arc::new(crate::replica::snapshot::fixture::install::DenySnapshotAuthority),
            Arc::new(FixtureClock),
        )
        .await;
        nodes.lock().unwrap().insert(id, node.clone());
        running.push(node);
    }
    eprintln!("actual ReadIndex all physical voters started");
    for node in &running {
        node.wait_for_recovery(Duration::from_secs(15))
            .await
            .unwrap();
    }
    let copies: Vec<_> = running
        .iter()
        .map(|node| node.qualification_raft())
        .collect();
    queued_snapshot_authorization(&copies[0], &running[1], authority.clone()).await;
    // Actual peer guard receives transport-authorized fixture identities; a
    // different group and a high vote are denied before either can reach Raft.
    let wrong = {
        let mut p = authority.voters.get(&1).unwrap().clone();
        p.placement.group_id.push(1);
        p
    };
    let bad = VoteRequest::new(openraft::impls::Vote::new(2, 1), None);
    assert!(running[1].vote(&wrong, bad).await.is_err());
    let extreme = VoteRequest::new(openraft::impls::Vote::new(u64::MAX, 1), None);
    assert!(running[1]
        .vote(authority.voters.get(&1).unwrap(), extreme)
        .await
        .unwrap_err()
        .to_string()
        .contains("horizon exhausted"));
    let forged = VoteRequest::new(openraft::impls::Vote::new(2, 2), None);
    assert!(running[1]
        .vote(authority.voters.get(&1).unwrap(), forged)
        .await
        .is_err());
    let (leader_index, leader) = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            for (index, node) in copies.iter().enumerate() {
                if let Ok(Ok(_)) = tokio::time::timeout(
                    Duration::from_millis(300),
                    node.ensure_linearizable(ReadPolicy::ReadIndex),
                )
                .await
                {
                    return (index, node.clone());
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("actual elected leader and fresh quorum");
    Box::pin(verify_root_status(
        running[leader_index].qualification_group(),
        f.root.route.clone(),
        revocation,
    ))
    .await;
    let grant = FixtureGrant {
        scope_id: route.scope_id.clone(),
    };
    let calls = AtomicUsize::new(0);
    let req = |id: &str| AnchorRequest {
        route: route.clone(),
        execution_id: id.into(),
        absolute_deadline: shift(now().unwrap(), 5),
        minimum_applied_revision: Some(1),
    };
    // Actual same-co-located root, registry and target apply state. The same
    // read path performs each fresh quorum barrier, not the test-only grant.
    let auth = |id: &str, cert: [u8; 32]| {
        let request = req(id);
        let deadline = crate::replica::read::deadline::ReadDeadline::start(
            now().unwrap(),
            request.absolute_deadline,
        )
        .unwrap();
        crate::replica::authority::selection::read_authorized_current_anchor(
            &leader,
            &leader,
            &leader,
            request,
            cert,
            deadline,
            Arc::new(FixtureClock),
        )
    };
    struct DeliveredAt(InstantValue);
    impl TrustedReadClock for DeliveredAt {
        fn now(&self) -> io::Result<InstantValue> {
            Ok(self.0)
        }
    }
    for id in ["live", "absent"] {
        let (observation, publication) = auth(id, current_cert).await.unwrap();
        assert_eq!(observation.execution_id, id);
        if id == "live" {
            assert!(matches!(observation.live, Some(ref a) if a.fencing_token == live_token));
        } else {
            assert!(observation.live.is_none());
        }
        assert_eq!(publication.check(&FixtureClock), Ok(()));
        assert_eq!(
            publication.check(&DeliveredAt(shift(observation.observed_at, -1))),
            Err(ReadFailure::Unavailable)
        );
        assert_eq!(
            publication.check(&DeliveredAt(shift(observation.observed_at, 6))),
            Err(ReadFailure::DeadlineExceeded)
        );
    }
    for cert in [[11; 32], [12; 32], [14; 32]] {
        assert_eq!(
            auth("live", cert).await.unwrap_err(),
            ReadFailure::PermissionDenied
        );
    }

    assert_eq!(
        read_current(&leader, req("live"), None, &calls).await,
        Err(ReadFailure::PermissionDenied)
    );
    let wrong = FixtureGrant {
        scope_id: b"other".to_vec(),
    };
    assert_eq!(
        read_current(&leader, req("live"), Some(&wrong), &calls).await,
        Err(ReadFailure::PermissionDenied)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let live = read_current(&leader, req("live"), Some(&grant), &calls).await;
    assert!(
        matches!(live,Ok(AnchorObservation{live:Some(ref a),..}) if a.fencing_token==live_token&&a.execution_id=="live")
    );
    for id in ["expired", "absent"] {
        let result = read_current(&leader, req(id), Some(&grant), &calls).await;
        assert!(
            matches!(result,Ok(AnchorObservation{live:None,ref execution_id,..}) if execution_id==id)
        );
    }
    // Actual consensus client_write changes the same original live anchor;
    // subsequent fresh ReadIndex must observe the exact durable receipt.
    let accepted = now().unwrap();
    let intent = ExecutionOwnerIntent {
        operation_id: b"actual-readindex-renew".to_vec(),
        execution_id: String::new(),
        owner,
        action: ExecutionAction::RenewOwned {
            lease_millis: 60_000,
        },
        absolute_deadline: shift(accepted, 5),
    };
    let command = TypedCommand::ExecutionOwner(
        ExecutionOwnerCommand::from_intent(
            &intent,
            route.clone(),
            current_cert,
            enrollment_revision,
            accepted,
            1,
            Some(renewal_evidence),
        )
        .unwrap(),
    );
    let written =
        tokio::time::timeout(Duration::from_secs(5), leader.client_write(command.clone()))
            .await
            .unwrap()
            .unwrap();
    assert!(
        written.log_id().leader_id.term > entries.last().unwrap().log_id.leader_id.term,
        "actual election must advance the replayed prior leader term"
    );
    let renewed = match written.response() {
        TypedResponse::ExecutionOwner(r) => match &r.outcome {
            ExecutionOwnerOutcome::RenewedOwned { anchors } => {
                assert_eq!(anchors.len(), 1);
                anchors[0].clone()
            }
            v => panic!("actual renewal outcome: {v:?}"),
        },
        v => panic!("actual renewal did not commit: {v:?}"),
    };
    assert_eq!(renewed.expires_at, shift(accepted, 60));
    // Real three-voter conditional admission race: the exact prior committed
    // leader+tail is captured, a genuine intervening Raft blank commits, then
    // one conditional write at the stale tail must fail before append. The
    // exact current tail admits only one actual original replay. No fixture
    // fabricated log, no alternate Raft path or retry after uncertainty.
    {
        use futures_util::TryStreamExt;
        use openraft::{errors::ClientWriteError, raft::WriteOption};
        let old = written.log_id().clone();
        let blank = leader.write_blank().await.unwrap();
        assert_eq!(blank.log_id().index, old.index + 1);
        let current = blank.log_id().clone();
        let option = WriteOption::<MetaConfig>::expect_leader(current.leader_id.clone())
            .with_last_log_id(old.clone());
        let mut rejected = leader
            .client_write_many([command.clone()], option)
            .await
            .unwrap();
        assert!(matches!(
            rejected.try_next().await.unwrap().unwrap(),
            Err(ClientWriteError::PreconditionFailed(_))
        ));
        assert!(rejected.try_next().await.unwrap().is_none());
        let option = WriteOption::<MetaConfig>::expect_leader(
            entries.last().unwrap().log_id.leader_id.clone(),
        )
        .with_last_log_id(current.clone());
        let mut rejected = leader
            .client_write_many([command.clone()], option)
            .await
            .unwrap();
        assert!(matches!(
            rejected.try_next().await.unwrap().unwrap(),
            Err(ClientWriteError::ForwardToLeader(_))
        ));
        assert!(rejected.try_next().await.unwrap().is_none());
        let option = WriteOption::<MetaConfig>::expect_leader(current.leader_id.clone())
            .with_last_log_id(current.clone());
        let mut accepted = leader.client_write_many([command], option).await.unwrap();
        let replay = accepted.try_next().await.unwrap().unwrap().unwrap();
        assert_eq!(
            replay.log_id.index,
            current.index + 1,
            "both rejected conditional proposals appended nothing"
        );
        assert_eq!(&replay.response, written.response());
        assert!(accepted.try_next().await.unwrap().is_none());
    }
    let mut after = req("live");
    after.minimum_applied_revision = Some(written.log_id().index);
    assert!(
        matches!(read_current(&leader,after,Some(&grant),&calls).await,Ok(AnchorObservation{live:Some(ref a),applied_revision,..}) if a==&renewed&&applied_revision>=written.log_id().index)
    );
    let mut stale = req("live");
    stale.route.owner_epoch += 1;
    assert_eq!(
        read_current(&leader, stale, Some(&grant), &calls).await,
        Err(ReadFailure::StaleRoute)
    );
    let mut future = req("live");
    future.minimum_applied_revision = Some(u64::MAX);
    assert_eq!(
        read_current(&leader, future, Some(&grant), &calls).await,
        Err(ReadFailure::Unavailable)
    );
    let mut expired = req("live");
    expired.absolute_deadline = shift(now().unwrap(), -1);
    assert_eq!(
        read_current(&leader, expired, Some(&grant), &calls).await,
        Err(ReadFailure::DeadlineExceeded)
    );
    blocked.store(true, Ordering::SeqCst);
    assert!(matches!(
        auth("live", current_cert).await,
        Err(ReadFailure::NoQuorum | ReadFailure::Unavailable | ReadFailure::DeadlineExceeded)
    ));
    let mut partition = req("live");
    partition.absolute_deadline = shift(now().unwrap(), 1);
    assert!(matches!(
        read_current(&leader, partition, Some(&grant), &calls).await,
        Err(ReadFailure::NoQuorum | ReadFailure::Unavailable | ReadFailure::DeadlineExceeded)
    ));
    // A partitioned voter still needs the local descriptor to authenticate
    // consensus traffic. Keep this exact owner alive across Raft shutdown.
    let transport_owner = running[leader_index].qualification_group();
    let descriptor = transport_owner.local_root_peer_descriptor().await.unwrap();
    assert!(descriptor
        .replica_nodes
        .iter()
        .any(|member| member.voter && &member.placement == transport_owner.placement()));
    for node in &running {
        node.shutdown().await.unwrap();
    }
    let stopped = match transport_owner.local_root_peer_descriptor().await {
        Ok(_) => panic!("stopped root still returned its durable peer descriptor"),
        Err(error) => error,
    };
    assert_eq!(stopped.kind(), io::ErrorKind::NotConnected);
    drop(transport_owner);
    nodes.lock().unwrap().clear();
    drop(leader);
    drop(copies);
}

/// Actual three physical voters, signed existing cap, genuine original
/// receipt START after leader replacement, then exhaustion after the
/// finite designated election allowance. No external provider write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn actual_three_voter_original_receipt_reserve_survives_bounded_election_then_denies_extra_churn(
) {
    let future = boxed_receipt_reserve_case();
    assert!(std::mem::size_of_val(&future) <= 64);
    future.await
}
#[inline(never)]
fn boxed_receipt_reserve_case() -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(receipt_reserve_case())
}
#[inline(never)]
async fn receipt_reserve_case() {
    use meta_protocol::{
        object::ImmutableObjectTarget,
        receipt::archive::{
            control::{ArchiveAction, ArchiveControlCommand, ArchiveControlOutcome},
            retention::ArchiveRetentionPolicy,
            transfer::{
                ArchiveAuthority, ArchiveTransferState, OriginalProviderSlotKind, SlotKind,
            },
            ArchiveRoot,
        },
        scope::recovery::release::{scope_recovery_qualified_key, ScopeRecoveryQualified},
        scope::recovery::slots::ScopedArchiveAuthority,
        snapshot::role::{
            AdminOutcome, RoleAction, RoleIntent, ScopedAdminRoleCommand, INSTALL, RETENTION,
        },
        state::{self, ReceiptBudget},
        storage::PersistedLogId,
    };
    use meta_storage::Family;
    use sha2::{Digest, Sha256};
    let sha = |b: &[u8]| <[u8; 32]>::from(Sha256::digest(b));
    let wall = now().unwrap();
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "pangrova-receipt-reserve-{}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    private(&path);
    let root = Root(std::fs::canonicalize(path).unwrap());
    let places = (1..=3u64)
        .map(|node_id| GroupPlacementIdentity {
            cluster_incarnation: b"receipt-reserve-fixture-cluster".to_vec(),
            group_id: b"receipt-reserve-fixture-group".to_vec(),
            node_id,
            storage_generation: 1,
        })
        .collect::<Vec<_>>();
    let crypto = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let limits = fixture_limits();
    let (db1, mut sm1, p1) = make_physical(&root, &places[0], limits, crypto.clone()).await;
    let (db2, mut sm2, p2) = make_physical(&root, &places[1], limits, crypto.clone()).await;
    let (db3, mut sm3, p3) = make_physical(&root, &places[2], limits, crypto.clone()).await;
    let (_, entry, apply, snapshot, _) = limits;
    let mut replicas = [(places[1].clone(), &mut sm2), (places[2].clone(), &mut sm3)];
    let (initial, mut entries) = root_fixture::qualify_initial_root_replicated_at(
        &db1,
        &mut sm1,
        &places[0],
        &mut replicas,
        entry.membership,
        apply,
        snapshot,
        shift(wall, -10),
    )
    .await;
    let mut f = domain::qualify_execution_domain_replicated(
        &db1,
        &mut sm1,
        &places[0],
        &mut replicas,
        &mut entries,
        initial,
        entry.membership,
        snapshot,
        apply,
        &crypto,
    )
    .await;
    let base = f.root.base;
    let scope = EXECUTION_OWNER_SCOPE;
    let route = f.route.clone();
    let g = state::decode_active_generation(
        &db1.read(Family::HardState, state::ACTIVE_GENERATION_KEY)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let get = |family, key: &[u8]| db1.read(family, key).unwrap().unwrap();
    let budget = ReceiptBudget::decode(&get(
        Family::State,
        &state::receipt_budget_key(g, scope).unwrap(),
    ))
    .unwrap()
    .1;
    let policy_key = state::archive_retention_key(g, scope).unwrap();
    let root_key = state::archive_root_key(g, scope).unwrap();
    let transfer_key = state::archive_transfer_key(g, scope).unwrap();
    let p_raw = get(Family::State, &policy_key);
    let policy = ArchiveRetentionPolicy::decode(&p_raw).unwrap().1;
    let q = ScopeRecoveryQualified::decode(&get(
        Family::State,
        &scope_recovery_qualified_key(g, scope).unwrap(),
    ))
    .unwrap();
    let directory = meta_protocol::root::directory::ScopeRoute::decode(&get(
        Family::State,
        &directory::scope_key(g, scope).unwrap(),
    ))
    .unwrap();
    let applied = PersistedLogId::decode(&get(Family::HardState, state::LAST_APPLIED_KEY)).unwrap();
    let witness =
        ScopedArchiveAuthority::from_selected(&q, &directory, &policy, &budget, applied).unwrap();
    let root_actor = f.root.actor.clone();
    let issue = ScopedAdminRoleCommand::new(
        RoleIntent {
            route: route.clone(),
            issuer_credential: root_actor.credential_sha256,
            expected_role: None,
            deadline: shift(base, 200),
            action: RoleAction::IssueScopedArchive {
                actor: root_actor.actor.clone(),
                capabilities: INSTALL | RETENTION,
                expires_at: shift(base, 200),
                witness,
                expected_policy_sha256: sha(&p_raw),
            },
        },
        shift(base, 4),
        1,
    )
    .unwrap();
    let TypedResponse::SnapshotAdmin {
        outcome: AdminOutcome::Updated { record_sha256, .. },
        ..
    } = apply_fixture(
        &sm1,
        &replicas,
        &mut entries,
        &mut f,
        TypedCommand::SnapshotArchiveAdminRole(issue),
    )
    .await
    else {
        panic!("actual scoped archive role")
    };
    let actor = ArchiveAuthority {
        actor: root_actor.actor,
        credential_sha256: root_actor.credential_sha256,
        scoped_role_sha256: record_sha256,
    };
    assert!(
        matches!(f.operation_replicated(&db1,&sm1,&replicas,&mut entries,b"receipt-reserve-acquire","receipt-reserve-anchor",ExecutionAction::AcquireFresh{lease_millis:60_000},4,100).await,TypedResponse::ExecutionOwner(r) if matches!(r.outcome,ExecutionOwnerOutcome::Anchor{..}))
    );
    assert!(
        matches!(f.operation_replicated(&db1,&sm1,&replicas,&mut entries,b"receipt-reserve-original","",ExecutionAction::RenewOwned{lease_millis:60_000},4,6).await,TypedResponse::ExecutionOwner(r) if matches!(r.outcome,ExecutionOwnerOutcome::RenewedOwned{..}))
    );
    let receipt = get(
        Family::Auxiliary,
        &state::receipt_key(g, scope, b"receipt-reserve-original").unwrap(),
    );
    let backup = root_fixture::qualify_floor_advance_replicated(
        &db1,
        &mut sm1,
        &places[0],
        &mut replicas,
        &mut entries,
        entry.membership,
        snapshot,
        &mut f.root,
        shift(base, 8),
        shift(base, 200),
        shift(base, 300),
        shift(base, 200),
        &[],
    )
    .await;
    let control = |action, at| {
        let raw = get(Family::State, &policy_key);
        let policy = ArchiveRetentionPolicy::decode(&raw).unwrap().1;
        let limits = policy.limits(&budget).unwrap();
        let root = ArchiveRoot::decode(&get(Family::State, &root_key), limits)
            .unwrap()
            .1;
        TypedCommand::ArchiveControl(
            ArchiveControlCommand::new(
                route.clone(),
                1,
                at,
                root.commitment(limits).unwrap(),
                sha(&raw),
                &actor,
                &action,
                limits,
            )
            .unwrap(),
        )
    };
    for action in [
        ArchiveAction::IssueSafetyBarrier {
            backup: backup.clone(),
        },
        ArchiveAction::AdvanceWatermark,
    ] {
        let cmd = control(action, shift(base, 8));
        assert!(matches!(
            apply_fixture(&sm1, &replicas, &mut entries, &mut f, cmd).await,
            TypedResponse::ArchiveControl {
                outcome: ArchiveControlOutcome::Updated { .. },
                ..
            }
        ));
    }
    let policy_raw = get(Family::State, &policy_key);
    let policy_sha = sha(&policy_raw);
    let policy = ArchiveRetentionPolicy::decode(&policy_raw).unwrap().1;
    let limits = policy.limits(&budget).unwrap();
    let root_sha = ArchiveRoot::decode(&get(Family::State, &root_key), limits)
        .unwrap()
        .1
        .commitment(limits)
        .unwrap();
    let transfer =
        ArchiveTransferState::decode(&get(Family::State, &transfer_key), limits.max_object_bytes)
            .unwrap()
            .1;
    let sequence = transfer.highwater + 1;
    let target = ImmutableObjectTarget {
        provider: transfer.namespace.provider,
        scope_sha256: transfer.namespace.scope_sha256,
        object_key: transfer.next_key(SlotKind::Receipt).unwrap(),
        size_bytes: receipt.len() as i64,
        content_sha256: sha(&receipt),
    };
    let command = |action, at| {
        TypedCommand::ArchiveControl(
            ArchiveControlCommand::new(
                route.clone(),
                1,
                at,
                root_sha,
                policy_sha,
                &actor,
                &action,
                limits,
            )
            .unwrap(),
        )
    };
    drop(replicas);
    let authority = FixturePeerAuthority {
        voters: Arc::new(
            places
                .iter()
                .map(|p| {
                    (
                        p.node_id,
                        crate::peer::VerifiedPeer {
                            placement: p.clone(),
                            process_incarnation: if p.node_id == 1 {
                                b"fixture-node-inc".to_vec()
                            } else {
                                format!("fixture-node-inc-{}", p.node_id).into_bytes()
                            },
                            role: crate::peer::PeerRole::Voter,
                            membership_log_id: PersistedLogId {
                                term: 0,
                                node_id: 1,
                                index: 0,
                            },
                        },
                    )
                })
                .collect(),
        ),
    };
    let nodes = Arc::new(Mutex::new(BTreeMap::new()));
    let blocked = Arc::new(AtomicBool::new(false));
    let mut running = Vec::new();
    for (placement, db, state, permits) in [
        (places[0].clone(), db1, sm1, p1),
        (places[1].clone(), db2, sm2, p2),
        (places[2].clone(), db3, sm3, p3),
    ] {
        let id = placement.node_id;
        let node = make_node(
            placement,
            db,
            state,
            permits,
            nodes.clone(),
            blocked.clone(),
            authority.clone(),
            &entries,
            crypto.clone(),
            Arc::new(crate::replica::snapshot::fixture::install::DenySnapshotAuthority),
            Arc::new(FixtureClock),
        )
        .await;
        nodes.lock().unwrap().insert(id, node.clone());
        running.push(node);
    }
    for node in &running {
        node.wait_for_recovery(Duration::from_secs(15))
            .await
            .unwrap();
    }
    let choose = |excluded: Option<usize>| {
        let nodes = running.clone();
        async move {
            tokio::time::timeout(Duration::from_secs(15), async {
                loop {
                    for (i, node) in nodes.iter().enumerate() {
                        if excluded == Some(i) {
                            continue;
                        }
                        let raft = node.qualification_raft();
                        if let Ok(Ok(_)) = tokio::time::timeout(
                            Duration::from_millis(300),
                            raft.ensure_linearizable(ReadPolicy::ReadIndex),
                        )
                        .await
                        {
                            return (i, raft);
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .unwrap()
        }
    };
    let (first, leader) = choose(None).await;
    let group = running[first].qualification_group();
    let cap = running[first].qualification_capacity().await.unwrap();
    for node in &running {
        let actual = node.qualification_capacity().await.unwrap();
        assert_eq!(
            (actual.2, actual.3),
            (cap.2, cap.3),
            "all three physical voters share the original signed hard cap"
        );
    }
    let lower = cap.2 / 2;
    let target_used = lower.checked_sub(11).unwrap();
    assert!(
        cap.0 < target_used,
        "actual initial physical log count already exceeds receipt reserve"
    );
    // Actual committed blanks fill the non-reserved original log capacity,
    // no fabricated retained count or modified signed cap. Each is durable.
    for _ in cap.0..target_used {
        leader.write_blank().await.unwrap();
    }
    assert_eq!(
        running[first].qualification_capacity().await.unwrap().0,
        target_used
    );
    let deadline = || {
        let t = now().unwrap();
        ReadDeadline::start_recovery(t, shift(t, 20), Duration::from_secs(20)).unwrap()
    };
    let (start_begin, reply) = group
        .submit_root_control_with_id(
            command(
                ArchiveAction::Begin {
                    operation_id: b"receipt-reserve-original".to_vec(),
                    target: target.clone(),
                },
                now().unwrap(),
            ),
            deadline(),
            Arc::new(FixtureClock),
        )
        .await
        .unwrap();
    assert!(matches!(
        reply,
        TypedResponse::ArchiveControl {
            outcome: ArchiveControlOutcome::Updated { .. },
            ..
        }
    ));
    let old = crate::codec::log_to_library(start_begin).leader_id;
    let old_id = places[first].node_id;
    nodes.lock().unwrap().remove(&old_id);
    running[first].shutdown().await.unwrap();
    drop(group);
    drop(leader);
    let (second, leader) = choose(Some(first)).await;
    let group = running[second].qualification_group();
    // Actual election produces a new committed leader and original blank.
    let before = running[second].qualification_capacity().await.unwrap();
    assert_eq!(before.0, target_used + 2);
    let operation_deadline = deadline();
    let (start, reply) = group
        .submit_root_control_with_id(
            command(
                ArchiveAction::Start {
                    sequence,
                    kind: SlotKind::Receipt,
                    absolute_deadline: operation_deadline.absolute_deadline(),
                },
                now().unwrap(),
            ),
            operation_deadline,
            Arc::new(FixtureClock),
        )
        .await
        .unwrap();
    assert!(crate::codec::log_to_library(start).leader_id > old);
    assert!(matches!(
        reply,
        TypedResponse::ArchiveControl {
            outcome: ArchiveControlOutcome::Updated { .. },
            ..
        }
    ));
    leader.write_blank().await.unwrap(); // second designated original allowance
    let slot = crate::node::BackupSlotClaim {
        route: route.clone(),
        sequence,
        kind: OriginalProviderSlotKind::Receipt,
        archive_operation_id: Some(b"receipt-reserve-original".to_vec()),
        target,
        owner: actor.clone(),
        absolute_deadline: operation_deadline.absolute_deadline(),
        required_through: backup.required_horizon(),
    };
    let started = crate::node::BackupStartedClaim {
        slot,
        started_at: start,
    };
    let preview = group
        .read_backup_authority(
            crate::node::BackupAuthorityClaim::Preview(started.clone()),
            [5; 32],
            [7; 32],
            operation_deadline,
            Arc::new(FixtureClock),
        )
        .await
        .unwrap();
    let claim = preview.preview_claim_id.unwrap();
    let valid = command(
        ArchiveAction::ProviderAdmit {
            sequence,
            kind: SlotKind::Receipt,
            start_log: start,
            provider: preview.provider.clone(),
            claim_id: claim,
        },
        now().unwrap(),
    );
    // Exact selected next phase genuinely fits after both designated blanks.
    running[second]
        .qualification_receipt_capacity(valid, operation_deadline)
        .await
        .unwrap();
    let before = running[second].qualification_capacity().await.unwrap();
    let wrong = command(
        ArchiveAction::ProviderAdmit {
            sequence,
            kind: SlotKind::Receipt,
            start_log: start,
            provider: preview.provider.clone(),
            claim_id: [99; 32],
        },
        now().unwrap(),
    );
    assert!(
        running[second]
            .qualification_receipt_capacity(wrong, operation_deadline)
            .await
            .is_err(),
        "same original phase with wrong claim cannot obtain reserved credit"
    );
    assert!(group
        .admit_backup_put(
            started.clone(),
            [5; 32],
            [7; 32],
            [99; 32],
            preview.provider.enrollment_revision,
            operation_deadline,
            Arc::new(FixtureClock)
        )
        .await
        .is_err());
    assert_eq!(
        running[second].qualification_capacity().await.unwrap(),
        before
    );
    let extra = leader.write_blank().await.unwrap(); // third, extra churn not reserved
    let exhausted = running[second].qualification_capacity().await.unwrap();
    assert!(group
        .admit_backup_put(
            started.clone(),
            [5; 32],
            [7; 32],
            claim,
            preview.provider.enrollment_revision,
            operation_deadline,
            Arc::new(FixtureClock)
        )
        .await
        .is_err());
    assert_eq!(
        running[second].qualification_capacity().await.unwrap(),
        exhausted,
        "capacity denial must append nothing"
    );
    let unchanged = group
        .read_backup_authority(
            crate::node::BackupAuthorityClaim::Preview(started),
            [5; 32],
            [7; 32],
            operation_deadline,
            Arc::new(FixtureClock),
        )
        .await
        .unwrap();
    assert_eq!(
        unchanged.preview_claim_id,
        Some(claim),
        "original START still unadmitted; no provider permission or retry"
    );
    for (i, node) in running.iter().enumerate() {
        if i != first {
            node.qualification_raft()
                .wait(Some(Duration::from_secs(10)))
                .applied_index_at_least(
                    Some(extra.log_id().index),
                    "exact last original blank committed on surviving voter",
                )
                .await
                .unwrap();
            assert_eq!(node.qualification_capacity().await.unwrap(),exhausted,"surviving physical voters retain the same exact signed capacity and real log charge");
        }
    }
    for (i, node) in running.iter().enumerate() {
        if i != first {
            node.shutdown().await.unwrap();
        }
    }
    nodes.lock().unwrap().clear();
}

#[cfg(test)]
mod cold_receipt;

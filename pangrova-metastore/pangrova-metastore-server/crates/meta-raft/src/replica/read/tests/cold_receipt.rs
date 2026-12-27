//! Actual native single-voter ReadIndex and original controlled immutable
//! provider bytes. Each external range is independently checked by the same
//! real reverse authority. The Java SDK/mTLS provider gate is separate.
use super::*;
use crate::replica::OriginalSqlSessionRead;
use meta_protocol::{
    command::MetaScopeRoute,
    index::pages::{OriginalIndexReader, PathReadLimits},
    object::{ImmutableObjectRef, ImmutableObjectTarget},
    receipt::archive::ArchiveLimits,
    receipt::archive::{
        control::{ArchiveAction, ArchiveControlCommand, ArchiveControlOutcome},
        index::{
            self, OriginalReadUse, OriginalReadWitness, ReadNext, WitnessProofBuilder,
            WitnessProofSource, WitnessedArchiveReader,
        },
        retention::ArchiveRetentionPolicy,
        safety::FixedRetentionEvidence,
        transfer::{
            ArchiveAuthority, ArchiveTransferState, ProviderAdmission, ProviderIdentity, SlotKind,
        },
        ArchiveLeaf, ArchiveRoot, ReceiptKind,
    },
    root::actor::{RootActorChange, RootActorCommand, RootActorIntent},
    root::directory::{
        RootActorEnrollment, RootActorProcess, RootActorRole, SECURITY_SOURCE_PUBLICATION_SCOPE,
    },
    scope::recovery::release::{scope_recovery_qualified_key, ScopeRecoveryQualified},
    scope::recovery::slots::ScopedArchiveAuthority,
    snapshot::role::{
        AdminOutcome, RoleAction, RoleIntent, ScopedAdminRoleCommand, INSTALL, RETENTION,
    },
    source::publication::{SourceAuthorityCommand, SourceIntent},
    source::session::{
        SessionActor, SqlOwner, SqlProperties, SqlSessionIntent, SqlSessionMutation,
        SqlSessionOpenReadIntent,
    },
    source::transport::SourceTransportActor,
    state::{self, ReceiptBudget},
    storage::{CodecError, PersistedLogId},
};
use meta_storage::Family;
use sha2::{Digest, Sha256};
use std::sync::{OnceLock, Weak};
mod continuation;
mod coverage;
mod retirement;
mod selection;
mod source;
type RootGroup = crate::node::RunningGroup;
fn sha(v: &[u8]) -> [u8; 32] {
    Sha256::digest(v).into()
}
#[derive(Clone)]
struct ProofBytes(Vec<u8>);
impl WitnessProofSource for ProofBytes {
    fn len(&self) -> u64 {
        self.0.len() as u64
    }
    fn sha256(&self) -> [u8; 32] {
        sha(&self.0)
    }
    fn open_reader(&self) -> Result<Box<dyn io::Read + Send>, CodecError> {
        Ok(Box::new(io::Cursor::new(self.0.clone())))
    }
}
struct ProofBuilder {
    root: [u8; 32],
    count: usize,
    raw: Vec<u8>,
    budget: PathReadLimits,
}
impl WitnessProofBuilder for ProofBuilder {
    fn append(&mut self, bytes: &[u8], next: ReadNext) -> Result<(), CodecError> {
        if self.count >= self.budget.max_page_reads {
            return Err(CodecError::Bounds);
        }
        index::write_witness_ancestor(bytes, &next, &mut self.raw)?;
        self.count += 1;
        Ok(())
    }
    fn source(&self) -> Result<Box<dyn WitnessProofSource>, CodecError> {
        let mut bytes = Vec::new();
        index::write_witness_header(self.root, self.count, &mut bytes)?;
        bytes.extend(&self.raw);
        Ok(Box::new(ProofBytes(bytes)))
    }
}
struct ActualClock(Mutex<InstantValue>);
impl TrustedReadClock for ActualClock {
    fn now(&self) -> io::Result<InstantValue> {
        Ok(*self.0.lock().unwrap())
    }
}
struct ActualColdProvider {
    root: OnceLock<Weak<RootGroup>>,
    placement: GroupPlacementIdentity,
    objects: OnceLock<Vec<(ImmutableObjectRef, Vec<u8>)>>,
    permits: Arc<Semaphore>,
    opens: AtomicUsize,
    reads: AtomicUsize,
    corrupt: AtomicBool,
    deny: AtomicBool,
    clock: Arc<ActualClock>,
    rollback_at: AtomicUsize,
}
/// Retain one same physical provider fixture. Session never accepts arbitrary
/// targets, and every exact read invokes actual selected reverse ReadIndex.
struct ActualColdAuthority(Arc<ActualColdProvider>);
impl crate::replica::ProviderIoBudget for ActualColdAuthority {
    fn provider_io_permits(&self) -> Arc<Semaphore> {
        self.0.permits.clone()
    }
}
impl crate::replica::ReceiptAdmissionAuthority for ActualColdAuthority {
    fn open_receipt_admission(
        &self,
        target: &GroupPlacementIdentity,
        selected: crate::replica::ReceiptAdmissionSelection,
        deadline: ReadDeadline,
        clock: Arc<crate::replica::OperationClock>,
    ) -> io::Result<Box<dyn WitnessedArchiveReader + Send>> {
        self.0.opens.fetch_add(1, Ordering::SeqCst);
        if target != &self.0.placement {
            return Err(error("different physical cold owner"));
        }
        Ok(Box::new(ColdSession {
            owner: self.0.clone(),
            selected,
            deadline,
            clock,
            rt: tokio::runtime::Handle::current(),
        }))
    }
}
impl crate::replica::SnapshotInstallAuthority for ActualColdAuthority {
    fn open_snapshot_install(
        &self,
        _: &GroupPlacementIdentity,
        _: &crate::peer::VerifiedPeer,
        _: &meta_protocol::snapshot::SnapshotManifest,
        _: ReadDeadline,
    ) -> io::Result<Box<dyn crate::replica::SnapshotArchiveSession>> {
        Err(error("no snapshot fallback in cold fixture"))
    }
}
impl crate::replica::RootRecoveryAuthority for ActualColdAuthority {
    fn open_root_recovery(
        &self,
        _: &GroupPlacementIdentity,
        _: &crate::peer::VerifiedPeer,
        _: &meta_protocol::snapshot::SnapshotManifest,
        _: ReadDeadline,
    ) -> io::Result<Box<dyn crate::replica::RootRecoveryArchiveSession>> {
        Err(error("no backup fallback in cold fixture"))
    }
    fn open_floor_recovery(
        &self,
        _: &GroupPlacementIdentity,
        _: &crate::replica::LocalRootRecoveryIdentity,
        _: &meta_protocol::group::floor::GroupRecoveryFloor,
        _: ReadDeadline,
    ) -> io::Result<Box<dyn crate::replica::RootRecoveryArchiveSession>> {
        Err(error("no floor fallback in cold fixture"))
    }
}
struct ColdSession {
    owner: Arc<ActualColdProvider>,
    selected: crate::replica::ReceiptAdmissionSelection,
    deadline: ReadDeadline,
    clock: Arc<crate::replica::OperationClock>,
    rt: tokio::runtime::Handle,
}
impl WitnessedArchiveReader for ColdSession {
    fn new_witness(
        &mut self,
        root: [u8; 32],
        budget: PathReadLimits,
    ) -> Result<Box<dyn WitnessProofBuilder>, CodecError> {
        if self.selected.archive.root_commitment()? != root {
            return Err(CodecError::Inconsistent);
        }
        Ok(Box::new(ProofBuilder {
            root,
            count: 0,
            raw: Vec::new(),
            budget,
        }))
    }
    fn read_exact(
        &mut self,
        object: &ImmutableObjectRef,
        usage: OriginalReadUse,
        witness: &dyn WitnessProofSource,
    ) -> Result<Vec<u8>, CodecError> {
        if self.owner.deny.load(Ordering::SeqCst) {
            return Err(CodecError::Inconsistent);
        }
        let OriginalReadUse::Range { offset, length } = usage else {
            return Err(CodecError::Inconsistent);
        };
        let root = self
            .owner
            .root
            .get()
            .and_then(Weak::upgrade)
            .ok_or(CodecError::Inconsistent)?;
        let intent = self.selected.request.intent.as_ref();
        let operation = intent.operation_id()?;
        let digest = intent.intent_sha256()?;
        let body = Arc::new(ProofBytes(intent.encode_body()?));
        let mut raw = Vec::new();
        use std::io::Read;
        witness
            .open_reader()?
            .take(OriginalReadWitness::maximum_stream_bytes(
                self.selected.path_budget(),
            )?)
            .read_to_end(&mut raw)
            .map_err(|_| CodecError::Inconsistent)?;
        let proof = Arc::new(ProofBytes(raw));
        if proof.len() != witness.len() || proof.sha256() != witness.sha256() {
            return Err(CodecError::Inconsistent);
        }
        let claim = crate::replica::ReceiptAdmissionRangeClaim {
            root_route: self.selected.root_route.clone(),
            scope_route: self.selected.request.route.clone(),
            purpose: intent.purpose(),
            kind: intent.purpose().kind(),
            operation_id: operation,
            intent_sha256: digest,
            user_certificate: self.selected.request.user_certificate,
            actor_sha256: self.selected.actor_sha256,
            original_deadline: intent.absolute_deadline(),
            root_commitment: self.selected.archive.root_commitment()?,
            expected_applied: self.selected.archive.applied,
            original: object.clone(),
            absolute_deadline: self.deadline.absolute_deadline(),
            required_through: self
                .selected
                .required_through()
                .map_err(|_| CodecError::Inconsistent)?,
            offset,
            length,
            intent_length: body.len(),
            intent_body_sha256: body.sha256(),
            witness_length: proof.len(),
            witness_sha256: proof.sha256(),
        };
        let verify = || {
            self.rt
                .block_on(root.verify_receipt_admission_range(
                    claim.clone(),
                    body.clone(),
                    proof.clone(),
                    [5; 32],
                    [4; 32],
                    self.deadline,
                    self.clock.clone(),
                ))
                .map_err(|_| CodecError::Inconsistent)
        };
        verify()?;
        let (_, bytes) = self
            .owner
            .objects
            .get()
            .ok_or(CodecError::Inconsistent)?
            .iter()
            .find(|(r, _)| r == object)
            .ok_or(CodecError::Inconsistent)?;
        let start = usize::try_from(offset).map_err(|_| CodecError::Bounds)?;
        let end = usize::try_from(offset.checked_add(length).ok_or(CodecError::Bounds)?)
            .map_err(|_| CodecError::Bounds)?;
        let mut bytes = bytes.get(start..end).ok_or(CodecError::Bounds)?.to_vec();
        let number = self.owner.reads.fetch_add(1, Ordering::SeqCst) + 1;
        if self.owner.corrupt.load(Ordering::SeqCst) && !bytes.is_empty() {
            bytes[0] ^= 1
        }
        let rollback = self.owner.rollback_at.load(Ordering::SeqCst) == number;
        if rollback {
            let mut wall = self.owner.clock.0.lock().unwrap();
            *wall = shift(*wall, 2);
        }
        verify()?;
        if rollback {
            let mut wall = self.owner.clock.0.lock().unwrap();
            *wall = shift(*wall, -1);
        }
        Ok(bytes)
    }
}
struct Empty;
impl OriginalIndexReader for Empty {
    fn read_original(&mut self, _: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError> {
        Err(CodecError::Inconsistent)
    }
}
fn target(transfer: &ArchiveTransferState, kind: SlotKind, bytes: &[u8]) -> ImmutableObjectTarget {
    ImmutableObjectTarget {
        provider: transfer.namespace.provider,
        scope_sha256: transfer.namespace.scope_sha256,
        object_key: transfer.next_key(kind).unwrap(),
        size_bytes: bytes.len() as i64,
        content_sha256: sha(bytes),
    }
}
fn object(target: &ImmutableObjectTarget, version: &str) -> ImmutableObjectRef {
    ImmutableObjectRef {
        provider: target.provider,
        scope_sha256: target.scope_sha256,
        object_key: target.object_key.clone(),
        size_bytes: target.size_bytes,
        content_sha256: target.content_sha256,
        version_id: version.into(),
    }
}
fn updated(reply: TypedResponse) {
    assert!(
        matches!(
            reply,
            TypedResponse::ArchiveControl {
                outcome: ArchiveControlOutcome::Updated { .. },
                ..
            }
        ),
        "{reply:?}"
    )
}
fn source_route_for(db: &GroupDb, scope: &[u8]) -> (MetaScopeRoute, u64) {
    let g = state::decode_active_generation(
        &db.read(Family::HardState, state::ACTIVE_GENERATION_KEY)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let raw = db
        .read(Family::State, &state::route_key(g, scope).unwrap())
        .unwrap()
        .unwrap();
    let (_, route, activation) = state::decode_route(&raw).unwrap();
    (route, activation)
}
fn source_transport_for(
    db: &GroupDb,
    f: &domain::QualifiedExecutionFixture,
    role: RootActorRole,
    scope: &MetaScopeRoute,
    cert: [u8; 32],
) -> SourceTransportActor {
    let g = state::decode_active_generation(
        &db.read(Family::HardState, state::ACTIVE_GENERATION_KEY)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let actor_raw = db
        .read(
            Family::State,
            &directory::actor_enrollment_key(g, cert).unwrap(),
        )
        .unwrap()
        .unwrap();
    let (_, actor) = RootActorEnrollment::decode(&actor_raw).unwrap();
    let process = RootActorProcess::for_actor(&actor).unwrap();
    let process_raw = db
        .read(Family::State, &process.key(g).unwrap())
        .unwrap()
        .unwrap();
    let registry_scope = meta_protocol::source::transport::registry_scope(&role).unwrap();
    let (_, registry, _) = state::decode_route(
        &db.read(Family::State, &state::route_key(g, registry_scope).unwrap())
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    SourceTransportActor::from_selected(
        &role,
        f.root.route.clone(),
        registry,
        scope,
        cert,
        &actor_raw,
        &process_raw,
        PersistedLogId {
            term: 1,
            node_id: 1,
            index: f.root.next_index - 1,
        },
    )
    .unwrap()
}
fn source_control(
    db: &GroupDb,
    route: &MetaScopeRoute,
    activation: u64,
    actor: &ArchiveAuthority,
    action: ArchiveAction,
    at: InstantValue,
    limits: ArchiveLimits,
) -> TypedCommand {
    let g = state::decode_active_generation(
        &db.read(Family::HardState, state::ACTIVE_GENERATION_KEY)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let policy_raw = db
        .read(
            Family::State,
            &state::archive_retention_key(g, &route.scope_id).unwrap(),
        )
        .unwrap()
        .unwrap();
    let root = ArchiveRoot::decode(
        &db.read(
            Family::State,
            &state::archive_root_key(g, &route.scope_id).unwrap(),
        )
        .unwrap()
        .unwrap(),
        limits,
    )
    .unwrap()
    .1;
    TypedCommand::ArchiveControl(
        ArchiveControlCommand::new(
            route.clone(),
            activation,
            at,
            root.commitment(limits).unwrap(),
            sha(&policy_raw),
            actor,
            &action,
            limits,
        )
        .unwrap(),
    )
}
#[allow(clippy::too_many_arguments)]
async fn admit_source_slot(
    db: &GroupDb,
    sm: &RaftReplica,
    entries: &mut Vec<EntryOf<MetaConfig>>,
    f: &mut domain::QualifiedExecutionFixture,
    route: &MetaScopeRoute,
    activation: u64,
    actor: &ArchiveAuthority,
    sequence: u64,
    kind: SlotKind,
    at: InstantValue,
    original: &ImmutableObjectRef,
    limits: ArchiveLimits,
) -> ProviderAdmission {
    let g = state::decode_active_generation(
        &db.read(Family::HardState, state::ACTIVE_GENERATION_KEY)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let provider_raw = db
        .read(
            Family::State,
            &directory::actor_enrollment_key(g, [5; 32]).unwrap(),
        )
        .unwrap()
        .unwrap();
    let (rev, provider_actor) = RootActorEnrollment::decode(&provider_raw).unwrap();
    let process = RootActorProcess::for_actor(&provider_actor).unwrap();
    let provider = ProviderIdentity {
        certificate_sha256: [5; 32],
        enrollment_revision: rev,
        enrollment_sha256: sha(&provider_raw),
        process_sha256: sha(&db
            .read(Family::State, &process.key(g).unwrap())
            .unwrap()
            .unwrap()),
    };
    let transfer = ArchiveTransferState::decode(
        &db.read(
            Family::State,
            &state::archive_transfer_key(g, &route.scope_id).unwrap(),
        )
        .unwrap()
        .unwrap(),
        limits.max_object_bytes,
    )
    .unwrap()
    .1;
    let active = transfer.active.receipt().unwrap();
    let slot = match kind {
        SlotKind::Receipt => &active.receipt,
        SlotKind::Index => active.index.as_ref().unwrap(),
    };
    let start = slot.start_log().unwrap();
    let claim_id = transfer
        .receipt_provider_claim_id(sequence, kind, start, &provider, limits.max_object_bytes)
        .unwrap();
    let fake = ProviderAdmission {
        start_log: start,
        admitted_log: PersistedLogId {
            term: 1,
            node_id: 1,
            index: f.root.next_index,
        },
        provider: provider.clone(),
        claim_id,
    };
    let cmd = source_control(
        db,
        route,
        activation,
        actor,
        ArchiveAction::Acknowledge {
            sequence,
            kind,
            claim: fake,
            original: original.clone(),
        },
        at,
        limits,
    );
    assert!(matches!(
        apply_fixture(sm, &[], entries, f, cmd).await,
        TypedResponse::ArchiveControl {
            outcome: ArchiveControlOutcome::NotAdmitted(_),
            ..
        }
    ));
    let action = ArchiveAction::ProviderAdmit {
        sequence,
        kind,
        start_log: start,
        provider: provider.clone(),
        claim_id,
    };
    updated(
        apply_fixture(
            sm,
            &[],
            entries,
            f,
            source_control(db, route, activation, actor, action.clone(), at, limits),
        )
        .await,
    );
    let admitted = PersistedLogId::decode(
        &db.read(Family::HardState, state::LAST_APPLIED_KEY)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let claim = ProviderAdmission {
        start_log: start,
        admitted_log: admitted,
        provider,
        claim_id,
    };
    let transfer = ArchiveTransferState::decode(
        &db.read(
            Family::State,
            &state::archive_transfer_key(g, &route.scope_id).unwrap(),
        )
        .unwrap()
        .unwrap(),
        limits.max_object_bytes,
    )
    .unwrap()
    .1;
    let active = transfer.active.receipt().unwrap();
    let slot = match kind {
        SlotKind::Receipt => &active.receipt,
        SlotKind::Index => active.index.as_ref().unwrap(),
    };
    assert_eq!(
        slot.dispatch,
        meta_protocol::receipt::archive::transfer::ProviderDispatch::ProviderAdmitted(
            claim.clone()
        )
    );
    let before = db
        .read(
            Family::State,
            &state::archive_transfer_key(g, &route.scope_id).unwrap(),
        )
        .unwrap()
        .unwrap();
    assert!(matches!(
        apply_fixture(
            sm,
            &[],
            entries,
            f,
            source_control(db, route, activation, actor, action, at, limits)
        )
        .await,
        TypedResponse::ArchiveControl {
            outcome: ArchiveControlOutcome::NotAdmitted(_),
            ..
        }
    ));
    assert_eq!(
        db.read(
            Family::State,
            &state::archive_transfer_key(g, &route.scope_id).unwrap()
        )
        .unwrap()
        .unwrap(),
        before
    );
    claim
}
#[test]
fn actual_cold_original_receipt_readindex_replay_absence_and_foreign_denial() {
    run_cold_fixture(false)
}
#[test]
fn actual_first_terminal_receipt_reselects_each_slot_and_holds_unresolved_start() {
    run_cold_fixture(true)
}
fn run_cold_fixture(first_retirement: bool) {
    // The real multi-domain fixture keeps dozens of original command/response
    // values live across awaits in debug builds; run its boxed future on a
    // dedicated bounded stack instead of relying on the libtest thread size.
    std::thread::Builder::new()
        .name("cold-receipt-qualification".into())
        .stack_size(64 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let future = boxed(first_retirement);
                    assert!(std::mem::size_of_val(&future) <= 64);
                    future.await;
                });
        })
        .unwrap()
        .join()
        .unwrap();
}
#[inline(never)]
fn boxed(first_retirement: bool) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(body(first_retirement))
}
#[inline(never)]
async fn body(first_retirement: bool) {
    let wall = now().unwrap();
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "pangrova-cold-admission-{}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    private(&path);
    let root_dir = Root(std::fs::canonicalize(path).unwrap());
    let place = GroupPlacementIdentity {
        cluster_incarnation: b"cold-admission-fixture-cluster".to_vec(),
        group_id: b"cold-admission-fixture-group".to_vec(),
        node_id: 1,
        storage_generation: 1,
    };
    let crypto = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let limits = fixture_limits();
    let (db, mut sm, permits) = make_physical(&root_dir, &place, limits, crypto.clone()).await;
    let (_, entry, apply, snapshot, _) = limits;
    let (initial, mut entries) = root_fixture::qualify_initial_root_replicated_at(
        &db,
        &mut sm,
        &place,
        &mut [],
        entry.membership,
        apply,
        snapshot,
        shift(wall, -10),
    )
    .await;
    let mut f = domain::qualify_execution_domain_replicated(
        &db,
        &mut sm,
        &place,
        &mut [],
        &mut entries,
        initial,
        entry.membership,
        snapshot,
        apply,
        &crypto,
    )
    .await;
    let base = f.root.base;
    let route = f.route.clone();
    let g = state::decode_active_generation(
        &db.read(Family::HardState, state::ACTIVE_GENERATION_KEY)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let get = |family, key: &[u8]| db.read(family, key).unwrap().unwrap();
    let scope = EXECUTION_OWNER_SCOPE;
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
    let limits = policy.limits(&budget).unwrap();
    let actor = if first_retirement {
        None
    } else {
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
        let applied =
            PersistedLogId::decode(&get(Family::HardState, state::LAST_APPLIED_KEY)).unwrap();
        let witness =
            ScopedArchiveAuthority::from_selected(&q, &directory, &policy, &budget, applied)
                .unwrap();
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
            &sm,
            &[],
            &mut entries,
            &mut f,
            TypedCommand::SnapshotArchiveAdminRole(issue),
        )
        .await
        else {
            panic!("actual scoped cold archive role")
        };
        Some(ArchiveAuthority {
            actor: root_actor.actor,
            credential_sha256: root_actor.credential_sha256,
            scoped_role_sha256: record_sha256,
        })
    };
    let acquire = f
        .operation_replicated(
            &db,
            &sm,
            &[],
            &mut entries,
            b"cold-acquire",
            "cold-anchor",
            ExecutionAction::AcquireFresh {
                lease_millis: 60_000,
            },
            4,
            100,
        )
        .await;
    assert!(
        matches!(acquire,TypedResponse::ExecutionOwner(r) if matches!(r.outcome,ExecutionOwnerOutcome::Anchor{..}))
    );
    let original = f.command(
        &db,
        b"cold-old",
        "",
        ExecutionAction::RenewOwned {
            lease_millis: 60_000,
        },
        4,
        6,
    );
    let TypedCommand::ExecutionOwner(c) = &original else {
        panic!("exact execution intent")
    };
    let old_intent = c.intent().unwrap();
    let TypedResponse::ExecutionOwner(old) =
        apply_fixture(&sm, &[], &mut entries, &mut f, original).await
    else {
        panic!("original terminal receipt")
    };
    assert!(matches!(
        &old.outcome,
        ExecutionOwnerOutcome::RenewedOwned { .. }
    ));
    let raw = get(
        Family::Auxiliary,
        &state::receipt_key(g, scope, b"cold-old").unwrap(),
    );
    let second = if first_retirement {
        let renewal = f.command(
            &db,
            b"cold-two",
            "",
            ExecutionAction::RenewOwned {
                lease_millis: 60_000,
            },
            4,
            6,
        );
        let TypedCommand::ExecutionOwner(c) = &renewal else {
            panic!("second original execution operation")
        };
        let intent = c.intent().unwrap();
        let TypedResponse::ExecutionOwner(receipt) =
            apply_fixture(&sm, &[], &mut entries, &mut f, renewal).await
        else {
            panic!("second terminal receipt")
        };
        assert!(matches!(
            &receipt.outcome,
            ExecutionOwnerOutcome::RenewedOwned { .. }
        ));
        Some((intent, receipt))
    } else {
        None
    };
    let source_scope = SECURITY_SOURCE_PUBLICATION_SCOPE;
    let (source_route, source_activation) = source_route_for(&db, source_scope);
    let issuer_cert = [61; 32];
    let issuer_rev = {
        let enrollment = RootActorEnrollment {
            qualified_worker_pool_id: None,
            cluster_incarnation: place.cluster_incarnation.clone(),
            certificate_sha256: issuer_cert,
            role: RootActorRole::AuthenticationIssuer,
            logical_id: "cold-source-issuer".into(),
            process_incarnation: "cold-source-issuer-inc".into(),
            worker_admission_domain_id: None,
            root_authority_epoch: f.root.route.authority_epoch,
            registry_authority_epoch: source_route.authority_epoch,
            active: true,
            allowed_scopes: vec![source_scope.to_vec()],
        };
        let intent = RootActorIntent {
            operation_id: b"enroll-cold-source-issuer".to_vec(),
            administrator_certificate: [7; 32],
            administrator_revision: 1,
            absolute_deadline: shift(base, 200),
            change: RootActorChange::Enroll(enrollment),
        };
        let cmd = RootActorCommand {
            route: f.root.route.clone(),
            intent_sha256: intent.digest().unwrap(),
            intent,
            observed_at: shift(base, 4),
            activation_version: 1,
            archive_evidence: Some(domain::empty_evidence(
                &db,
                meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE,
            )),
        };
        let TypedResponse::RootActor(r) =
            apply_fixture(&sm, &[], &mut entries, &mut f, TypedCommand::RootActor(cmd)).await
        else {
            panic!("original source issuer enrollment")
        };
        r.applied_revision
    };
    let source_owner = SqlOwner {
        tenant: "tenant-a".into(),
        principal: "alice".into(),
    };
    let source_open_intent = SqlSessionIntent {
        actor: SessionActor {
            owner: source_owner.clone(),
            issuer_certificate_sha256: issuer_cert,
            enrollment_revision: issuer_rev,
        },
        mutation: SqlSessionMutation::Open {
            session_id: [31; 16],
            open_key_sha256: [32; 32],
            properties: SqlProperties(vec![]),
            lifetime_ms: 1_000,
        },
    };
    let source_op = source_open_intent.shared_operation_id().unwrap();
    let source_transport = source_transport_for(
        &db,
        &f,
        RootActorRole::AuthenticationIssuer,
        &source_route,
        issuer_cert,
    );
    let source_intent = SourceIntent::SqlSession(source_open_intent.clone());
    let mut source_cmd = SourceAuthorityCommand {
        transport_actor: source_transport,
        route: source_route.clone(),
        operation_id: source_op.clone(),
        absolute_deadline: shift(base, 6),
        intent: source_intent.clone(),
        intent_sha256: [0; 32],
        observed_at: shift(base, 5),
        activation_version: source_activation,
        archive_evidence: Some(domain::empty_evidence(&db, source_scope)),
    };
    source_cmd.intent_sha256 = source_cmd.digest().unwrap();
    let TypedResponse::SourceAuthority(source_receipt) = apply_fixture(
        &sm,
        &[],
        &mut entries,
        &mut f,
        TypedCommand::SourceAuthority(source_cmd),
    )
    .await
    else {
        panic!("original source cold receipt")
    };
    let s_budget = ReceiptBudget::decode(&get(
        Family::State,
        &state::receipt_budget_key(g, source_scope).unwrap(),
    ))
    .unwrap()
    .1;
    let s_policy_key = state::archive_retention_key(g, source_scope).unwrap();
    let s_policy_raw = get(Family::State, &s_policy_key);
    let s_policy = ArchiveRetentionPolicy::decode(&s_policy_raw).unwrap().1;
    let s_limits = s_policy.limits(&s_budget).unwrap();
    let s_root_key = state::archive_root_key(g, source_scope).unwrap();
    let s_transfer_key = state::archive_transfer_key(g, source_scope).unwrap();
    let s_q = ScopeRecoveryQualified::decode(&get(
        Family::State,
        &scope_recovery_qualified_key(g, source_scope).unwrap(),
    ))
    .unwrap();
    let s_directory = meta_protocol::root::directory::ScopeRoute::decode(&get(
        Family::State,
        &directory::scope_key(g, source_scope).unwrap(),
    ))
    .unwrap();
    let s_applied =
        PersistedLogId::decode(&get(Family::HardState, state::LAST_APPLIED_KEY)).unwrap();
    let s_witness =
        ScopedArchiveAuthority::from_selected(&s_q, &s_directory, &s_policy, &s_budget, s_applied)
            .unwrap();
    let source_root_actor = f.root.actor.clone();
    let s_issue = ScopedAdminRoleCommand::new(
        RoleIntent {
            route: source_route.clone(),
            issuer_credential: source_root_actor.credential_sha256,
            expected_role: None,
            deadline: shift(base, 200),
            action: RoleAction::IssueScopedArchive {
                actor: source_root_actor.actor.clone(),
                capabilities: INSTALL | RETENTION,
                expires_at: shift(base, 200),
                witness: s_witness,
                expected_policy_sha256: sha(&s_policy_raw),
            },
        },
        shift(base, 6),
        1,
    )
    .unwrap();
    let s_role_reply = apply_fixture(
        &sm,
        &[],
        &mut entries,
        &mut f,
        TypedCommand::SnapshotArchiveAdminRole(s_issue),
    )
    .await;
    let TypedResponse::SnapshotAdmin {
        outcome: AdminOutcome::Updated { record_sha256, .. },
        ..
    } = s_role_reply
    else {
        panic!("source cold archive role: {s_role_reply:?}")
    };
    let source_actor = ArchiveAuthority {
        actor: source_root_actor.actor,
        credential_sha256: source_root_actor.credential_sha256,
        scoped_role_sha256: record_sha256,
    };
    let backup = root_fixture::qualify_floor_advance_replicated(
        &db,
        &mut sm,
        &place,
        &mut [],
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
    let provider_raw = get(
        Family::State,
        &directory::actor_enrollment_key(g, [5; 32]).unwrap(),
    );
    let (rev, provider_actor) = RootActorEnrollment::decode(&provider_raw).unwrap();
    let process = directory::RootActorProcess::for_actor(&provider_actor).unwrap();
    let provider = ProviderIdentity {
        certificate_sha256: [5; 32],
        enrollment_revision: rev,
        enrollment_sha256: sha(&provider_raw),
        process_sha256: sha(&get(Family::State, &process.key(g).unwrap())),
    };
    let objects = OnceLock::new();
    if let Some(actor) = actor {
        let source_backup = backup.clone();
        let control = |action| {
            let policy_raw = get(Family::State, &policy_key);
            let root = ArchiveRoot::decode(&get(Family::State, &root_key), limits)
                .unwrap()
                .1;
            TypedCommand::ArchiveControl(
                ArchiveControlCommand::new(
                    route.clone(),
                    1,
                    shift(base, 8),
                    root.commitment(limits).unwrap(),
                    sha(&policy_raw),
                    &actor,
                    &action,
                    limits,
                )
                .unwrap(),
            )
        };
        for action in [
            ArchiveAction::IssueSafetyBarrier { backup },
            ArchiveAction::AdvanceWatermark,
        ] {
            let cmd = control(action);
            updated(apply_fixture(&sm, &[], &mut entries, &mut f, cmd).await);
        }
        let transfer = || {
            ArchiveTransferState::decode(
                &get(Family::State, &transfer_key),
                limits.max_object_bytes,
            )
            .unwrap()
            .1
        };
        let receipt_target = target(&transfer(), SlotKind::Receipt, &raw);
        let receipt_object = object(&receipt_target, "original-cold-receipt-v1");
        let sequence = transfer().highwater + 1;
        for action in [
            ArchiveAction::Begin {
                operation_id: b"cold-old".to_vec(),
                target: receipt_target,
            },
            ArchiveAction::Start {
                sequence,
                kind: SlotKind::Receipt,
                absolute_deadline: shift(base, 90),
            },
        ] {
            let cmd = control(action);
            updated(apply_fixture(&sm, &[], &mut entries, &mut f, cmd).await);
        }
        let retention = |o: &ImmutableObjectRef| {
            FixedRetentionEvidence::from_provider_observation(
                o,
                shift(base, 8),
                shift(base, 200),
                shift(base, 300),
                limits.max_object_bytes,
            )
            .unwrap()
        };
        let first = transfer();
        let slot = &first.active.receipt().unwrap().receipt;
        let started = slot.start_log().unwrap();
        let claim_id = first
            .receipt_provider_claim_id(
                sequence,
                SlotKind::Receipt,
                started,
                &provider,
                limits.max_object_bytes,
            )
            .unwrap();
        let cmd = control(ArchiveAction::ProviderAdmit {
            sequence,
            kind: SlotKind::Receipt,
            start_log: started,
            provider: provider.clone(),
            claim_id,
        });
        updated(apply_fixture(&sm, &[], &mut entries, &mut f, cmd).await);
        let admitted =
            PersistedLogId::decode(&get(Family::HardState, state::LAST_APPLIED_KEY)).unwrap();
        let claim = ProviderAdmission {
            start_log: started,
            admitted_log: admitted,
            provider: provider.clone(),
            claim_id,
        };
        for action in [
            ArchiveAction::Acknowledge {
                sequence,
                kind: SlotKind::Receipt,
                claim,
                original: receipt_object.clone(),
            },
            ArchiveAction::Confirm {
                sequence,
                kind: SlotKind::Receipt,
                original: receipt_object.clone(),
                observed_sha256: sha(&raw),
                retention: retention(&receipt_object),
            },
        ] {
            let cmd = control(action);
            updated(apply_fixture(&sm, &[], &mut entries, &mut f, cmd).await);
        }
        let root = ArchiveRoot::decode(&get(Family::State, &root_key), limits)
            .unwrap()
            .1;
        let leaf = ArchiveLeaf {
            scope_id: scope.to_vec(),
            operation_id: b"cold-old".to_vec(),
            kind: ReceiptKind::ExecutionOwner,
            intent_sha256: old.intent_sha256,
            absolute_deadline: old.absolute_deadline,
            applied_revision: old.applied_revision,
            object: receipt_object.clone(),
            offset: 0,
            length: raw.len() as u64,
            receipt_sha256: sha(&raw),
        };
        let path = index::read_path(
            &root,
            &transfer(),
            scope,
            b"cold-old",
            &mut Empty,
            limits,
            PathReadLimits {
                max_page_reads: 1,
                max_total_bytes: meta_protocol::index::pages::MAX_PAGE_BYTES as u64,
            },
        )
        .unwrap();
        let page = index::prepare_page(&root, &path, &leaf, limits).unwrap();
        let index_target = target(&transfer(), SlotKind::Index, &page);
        let index_object = object(&index_target, "original-cold-index-v1");
        for action in [
            ArchiveAction::ReserveIndex {
                sequence,
                leaf: leaf.clone(),
                path: path.clone(),
                target: index_target,
            },
            ArchiveAction::Start {
                sequence,
                kind: SlotKind::Index,
                absolute_deadline: shift(base, 90),
            },
        ] {
            let cmd = control(action);
            updated(apply_fixture(&sm, &[], &mut entries, &mut f, cmd).await);
        }
        let next = transfer();
        let started = next
            .active
            .receipt()
            .unwrap()
            .index
            .as_ref()
            .unwrap()
            .start_log()
            .unwrap();
        let claim_id = next
            .receipt_provider_claim_id(
                sequence,
                SlotKind::Index,
                started,
                &provider,
                limits.max_object_bytes,
            )
            .unwrap();
        let cmd = control(ArchiveAction::ProviderAdmit {
            sequence,
            kind: SlotKind::Index,
            start_log: started,
            provider: provider.clone(),
            claim_id,
        });
        updated(apply_fixture(&sm, &[], &mut entries, &mut f, cmd).await);
        let admitted =
            PersistedLogId::decode(&get(Family::HardState, state::LAST_APPLIED_KEY)).unwrap();
        let claim = ProviderAdmission {
            start_log: started,
            admitted_log: admitted,
            provider: provider.clone(),
            claim_id,
        };
        for action in [
            ArchiveAction::Acknowledge {
                sequence,
                kind: SlotKind::Index,
                claim,
                original: index_object.clone(),
            },
            ArchiveAction::Confirm {
                sequence,
                kind: SlotKind::Index,
                original: index_object.clone(),
                observed_sha256: sha(&page),
                retention: retention(&index_object),
            },
        ] {
            let cmd = control(action);
            updated(apply_fixture(&sm, &[], &mut entries, &mut f, cmd).await);
        }
        let cmd = control(ArchiveAction::Retire {
            sequence,
            leaf,
            path,
            index: index_object.clone(),
        });
        assert!(matches!(
            apply_fixture(&sm, &[], &mut entries, &mut f, cmd).await,
            TypedResponse::ArchiveControl {
                outcome: ArchiveControlOutcome::Retired { .. },
                ..
            }
        ));
        assert!(db
            .read(
                Family::Auxiliary,
                &state::receipt_key(g, scope, b"cold-old").unwrap()
            )
            .unwrap()
            .is_none());
        // Source SQL OPEN receipt retirement and cold provider proof bytes.
        let s_transfer = || {
            ArchiveTransferState::decode(
                &db.read(Family::State, &s_transfer_key).unwrap().unwrap(),
                s_limits.max_object_bytes,
            )
            .unwrap()
            .1
        };
        let s_retention = |o: &ImmutableObjectRef| {
            FixedRetentionEvidence::from_provider_observation(
                o,
                shift(base, 8),
                shift(base, 200),
                shift(base, 300),
                s_limits.max_object_bytes,
            )
            .unwrap()
        };
        for action in [
            ArchiveAction::IssueSafetyBarrier {
                backup: source_backup,
            },
            ArchiveAction::AdvanceWatermark,
        ] {
            updated(
                apply_fixture(
                    &sm,
                    &[],
                    &mut entries,
                    &mut f,
                    source_control(
                        &db,
                        &source_route,
                        source_activation,
                        &source_actor,
                        action,
                        shift(base, 8),
                        s_limits,
                    ),
                )
                .await,
            );
        }
        let s_raw = db
            .read(
                Family::Auxiliary,
                &state::receipt_key(g, source_scope, &source_op).unwrap(),
            )
            .unwrap()
            .unwrap();
        let s_receipt_target = target(&s_transfer(), SlotKind::Receipt, &s_raw);
        let s_receipt_object = object(&s_receipt_target, "original-source-cold-receipt-v1");
        let s_sequence = s_transfer().highwater + 1;
        for action in [
            ArchiveAction::Begin {
                operation_id: source_op.clone(),
                target: s_receipt_target,
            },
            ArchiveAction::Start {
                sequence: s_sequence,
                kind: SlotKind::Receipt,
                absolute_deadline: shift(base, 90),
            },
        ] {
            updated(
                apply_fixture(
                    &sm,
                    &[],
                    &mut entries,
                    &mut f,
                    source_control(
                        &db,
                        &source_route,
                        source_activation,
                        &source_actor,
                        action,
                        shift(base, 8),
                        s_limits,
                    ),
                )
                .await,
            );
        }
        let s_claim = admit_source_slot(
            &db,
            &sm,
            &mut entries,
            &mut f,
            &source_route,
            source_activation,
            &source_actor,
            s_sequence,
            SlotKind::Receipt,
            shift(base, 8),
            &s_receipt_object,
            s_limits,
        )
        .await;
        for action in [
            ArchiveAction::Acknowledge {
                sequence: s_sequence,
                kind: SlotKind::Receipt,
                claim: s_claim,
                original: s_receipt_object.clone(),
            },
            ArchiveAction::Confirm {
                sequence: s_sequence,
                kind: SlotKind::Receipt,
                original: s_receipt_object.clone(),
                observed_sha256: sha(&s_raw),
                retention: s_retention(&s_receipt_object),
            },
        ] {
            updated(
                apply_fixture(
                    &sm,
                    &[],
                    &mut entries,
                    &mut f,
                    source_control(
                        &db,
                        &source_route,
                        source_activation,
                        &source_actor,
                        action,
                        shift(base, 8),
                        s_limits,
                    ),
                )
                .await,
            );
        }
        let s_root = ArchiveRoot::decode(
            &db.read(Family::State, &s_root_key).unwrap().unwrap(),
            s_limits,
        )
        .unwrap()
        .1;
        let s_leaf = ArchiveLeaf {
            scope_id: source_scope.to_vec(),
            operation_id: source_op.clone(),
            kind: ReceiptKind::SourceAuthority,
            intent_sha256: source_receipt.intent_sha256,
            absolute_deadline: source_receipt.absolute_deadline,
            applied_revision: source_receipt.applied_revision,
            object: s_receipt_object.clone(),
            offset: 0,
            length: s_raw.len() as u64,
            receipt_sha256: sha(&s_raw),
        };
        let s_path = index::read_path(
            &s_root,
            &s_transfer(),
            source_scope,
            &source_op,
            &mut Empty,
            s_limits,
            PathReadLimits {
                max_page_reads: 1,
                max_total_bytes: meta_protocol::index::pages::MAX_PAGE_BYTES as u64,
            },
        )
        .unwrap();
        let s_page = index::prepare_page(&s_root, &s_path, &s_leaf, s_limits).unwrap();
        let s_index_target = target(&s_transfer(), SlotKind::Index, &s_page);
        let s_index_object = object(&s_index_target, "original-source-cold-index-v1");
        for action in [
            ArchiveAction::ReserveIndex {
                sequence: s_sequence,
                leaf: s_leaf.clone(),
                path: s_path.clone(),
                target: s_index_target,
            },
            ArchiveAction::Start {
                sequence: s_sequence,
                kind: SlotKind::Index,
                absolute_deadline: shift(base, 90),
            },
        ] {
            updated(
                apply_fixture(
                    &sm,
                    &[],
                    &mut entries,
                    &mut f,
                    source_control(
                        &db,
                        &source_route,
                        source_activation,
                        &source_actor,
                        action,
                        shift(base, 8),
                        s_limits,
                    ),
                )
                .await,
            );
        }
        let s_claim = admit_source_slot(
            &db,
            &sm,
            &mut entries,
            &mut f,
            &source_route,
            source_activation,
            &source_actor,
            s_sequence,
            SlotKind::Index,
            shift(base, 8),
            &s_index_object,
            s_limits,
        )
        .await;
        for action in [
            ArchiveAction::Acknowledge {
                sequence: s_sequence,
                kind: SlotKind::Index,
                claim: s_claim,
                original: s_index_object.clone(),
            },
            ArchiveAction::Confirm {
                sequence: s_sequence,
                kind: SlotKind::Index,
                original: s_index_object.clone(),
                observed_sha256: sha(&s_page),
                retention: s_retention(&s_index_object),
            },
        ] {
            updated(
                apply_fixture(
                    &sm,
                    &[],
                    &mut entries,
                    &mut f,
                    source_control(
                        &db,
                        &source_route,
                        source_activation,
                        &source_actor,
                        action,
                        shift(base, 8),
                        s_limits,
                    ),
                )
                .await,
            );
        }
        let cmd = source_control(
            &db,
            &source_route,
            source_activation,
            &source_actor,
            ArchiveAction::Retire {
                sequence: s_sequence,
                leaf: s_leaf,
                path: s_path,
                index: s_index_object.clone(),
            },
            shift(base, 8),
            s_limits,
        );
        assert!(matches!(
            apply_fixture(&sm, &[], &mut entries, &mut f, cmd).await,
            TypedResponse::ArchiveControl {
                outcome: ArchiveControlOutcome::Retired { .. },
                ..
            }
        ));
        assert!(db
            .read(
                Family::Auxiliary,
                &state::receipt_key(g, source_scope, &source_op).unwrap()
            )
            .unwrap()
            .is_none());
        let s_root_after = ArchiveRoot::decode(
            &db.read(Family::State, &s_root_key).unwrap().unwrap(),
            s_limits,
        )
        .unwrap()
        .1;
        assert_eq!(s_root_after.count, 1);
        objects
            .set(vec![
                (receipt_object, raw),
                (index_object, page),
                (s_receipt_object, s_raw),
                (s_index_object, s_page),
            ])
            .unwrap();
    };
    let coverage_db = db.clone();
    let actual_clock = Arc::new(ActualClock(Mutex::new(now().unwrap())));
    let controlled = Arc::new(ActualColdProvider {
        root: OnceLock::new(),
        placement: place.clone(),
        objects,
        permits: Arc::new(Semaphore::new(2)),
        opens: AtomicUsize::new(0),
        reads: AtomicUsize::new(0),
        corrupt: AtomicBool::new(false),
        deny: AtomicBool::new(false),
        clock: actual_clock.clone(),
        rollback_at: AtomicUsize::new(usize::MAX),
    });
    let authority = FixturePeerAuthority {
        voters: Arc::new(
            [(
                place.node_id,
                crate::peer::VerifiedPeer {
                    placement: place.clone(),
                    process_incarnation: b"fixture-node-inc".to_vec(),
                    role: crate::peer::PeerRole::Voter,
                    membership_log_id: PersistedLogId {
                        term: 0,
                        node_id: 1,
                        index: 0,
                    },
                },
            )]
            .into_iter()
            .collect(),
        ),
    };
    let nodes = Arc::new(Mutex::new(BTreeMap::new()));
    let blocked = Arc::new(AtomicBool::new(false));
    let running = make_node(
        place.clone(),
        db,
        sm,
        permits,
        nodes.clone(),
        blocked,
        authority,
        &entries,
        crypto,
        Arc::new(ActualColdAuthority(controlled.clone())),
        actual_clock.clone(),
    )
    .await;
    nodes.lock().unwrap().insert(place.node_id, running.clone());
    let group = running.qualification_group();
    assert!(controlled.root.set(Arc::downgrade(&group)).is_ok());
    running
        .wait_for_recovery(Duration::from_secs(15))
        .await
        .unwrap();
    let raft = running.qualification_raft();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if raft
                .ensure_linearizable(ReadPolicy::ReadIndex)
                .await
                .is_ok()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let original = crate::replica::SourceAuthorityOriginal {
        route: source_route.clone(),
        operation_id: source_op.clone(),
        absolute_deadline: shift(base, 6),
        intent_sha256: source_receipt.intent_sha256,
        intent: source_intent.clone(),
        archive_evidence: None,
    };
    if let Some(second) = second {
        // This fixture retired execution receipts only. The original SQL OPEN is hot.
        Box::pin(source::replay_window(
            &group,
            &original,
            &source_receipt,
            || crate::replica::source::authority::SourceCaller::initial(issuer_cert),
        ))
        .await;
        let actor = Box::pin(selection::issue(
            &group,
            &f.root.route,
            &route,
            &f.root.actor,
            &actual_clock,
            base,
        ))
        .await;
        let uploaded = Box::pin(retirement::qualify(
            &group,
            &coverage_db,
            &actual_clock,
            &actor,
            &provider,
            limits,
            base,
        ))
        .await;
        controlled.objects.set(uploaded).unwrap();
        for (intent, receipt) in [(old_intent, old), second] {
            let digest = intent.digest().unwrap();
            let now = actual_clock.now().unwrap();
            let (status, status_publication, status_clock) = group
                .resolve_execution_owner(
                    route.clone(),
                    intent,
                    digest,
                    f.certificate,
                    ReadDeadline::start(now, shift(now, 4)).unwrap(),
                    actual_clock.clone(),
                )
                .await
                .unwrap();
            assert_eq!(status_publication.check(status_clock.as_ref()), Ok(()));
            assert!(
                matches!(status,crate::replica::ExecutionOperationStatus::Receipt(r) if r==receipt)
            );
        }
        assert!(controlled.reads.load(Ordering::SeqCst) >= 4);
        drop(group);
        drop(raft);
        running.shutdown().await.unwrap();
        nodes.lock().unwrap().clear();
        return;
    }
    let deadline = || {
        let now = actual_clock.now().unwrap();
        ReadDeadline::start(now, shift(now, 4)).unwrap()
    };
    let digest = old_intent.digest().unwrap();
    let (current, current_publication, current_clock) = group
        .resolve_execution_owner(
            route.clone(),
            old_intent.clone(),
            digest,
            f.certificate,
            deadline(),
            actual_clock.clone(),
        )
        .await
        .unwrap();
    assert_eq!(current_publication.check(current_clock.as_ref()), Ok(()));
    assert!(matches!(current,crate::replica::ExecutionOperationStatus::Receipt(r) if r==old));
    assert_eq!(controlled.reads.load(Ordering::SeqCst), 2);
    let before = controlled.reads.load(Ordering::SeqCst);
    assert!(group
        .resolve_execution_owner(
            route.clone(),
            old_intent.clone(),
            digest,
            [99; 32],
            deadline(),
            actual_clock.clone()
        )
        .await
        .is_err());
    assert_eq!(controlled.reads.load(Ordering::SeqCst), before);
    let mut new_intent = old_intent.clone();
    new_intent.operation_id = b"cold-new".to_vec();
    new_intent.absolute_deadline = shift(actual_clock.now().unwrap(), 4);
    let new_digest = new_intent.digest().unwrap();
    let (absent, absent_publication, absent_clock) = group
        .resolve_execution_owner(
            route.clone(),
            new_intent.clone(),
            new_digest,
            f.certificate,
            deadline(),
            actual_clock.clone(),
        )
        .await
        .unwrap();
    assert_eq!(absent_publication.check(absent_clock.as_ref()), Ok(()));
    assert!(matches!(
        absent,
        crate::replica::ExecutionOperationStatus::KnownMissing { .. }
    ));
    assert_eq!(controlled.reads.load(Ordering::SeqCst), before + 1);
    controlled.corrupt.store(true, Ordering::SeqCst);
    assert!(group
        .resolve_execution_owner(
            route.clone(),
            old_intent.clone(),
            digest,
            f.certificate,
            deadline(),
            actual_clock.clone()
        )
        .await
        .is_err());
    controlled.corrupt.store(false, Ordering::SeqCst);
    let before = controlled.reads.load(Ordering::SeqCst);
    controlled.rollback_at.store(before + 1, Ordering::SeqCst);
    assert!(group
        .resolve_execution_owner(
            route.clone(),
            old_intent.clone(),
            digest,
            f.certificate,
            deadline(),
            actual_clock.clone()
        )
        .await
        .is_err());
    assert_eq!(
        controlled.reads.load(Ordering::SeqCst),
        before + 1,
        "rollback above initial but below latest original range forbids second SDK I/O"
    );
    {
        let mut wall = actual_clock.0.lock().unwrap();
        *wall = shift(*wall, 1);
    }
    let before = controlled.reads.load(Ordering::SeqCst);
    controlled.rollback_at.store(before + 2, Ordering::SeqCst);
    assert!(group
        .resolve_execution_owner(
            route.clone(),
            old_intent.clone(),
            digest,
            f.certificate,
            deadline(),
            actual_clock.clone()
        )
        .await
        .is_err());
    assert_eq!(
        controlled.reads.load(Ordering::SeqCst),
        before + 2,
        "original range bytes never escape after latest final clock rollback"
    );
    {
        let mut wall = actual_clock.0.lock().unwrap();
        *wall = shift(*wall, 1);
    }
    controlled.rollback_at.store(usize::MAX, Ordering::SeqCst);
    // The two real rollback cases above advanced this source by exactly four
    // seconds. Neither the original receipt nor the absence proof is still live.
    let reads = controlled.reads.load(Ordering::SeqCst);
    // The bare request clock and the provider's accumulated clock have
    // distinct failure modes at the original deadline. Keep the latter.
    assert_eq!(
        current_publication.check(actual_clock.as_ref()),
        Err(ReadFailure::DeadlineExceeded)
    );
    assert_eq!(
        current_publication.check(current_clock.as_ref()),
        Err(ReadFailure::Unavailable)
    );
    assert_eq!(
        absent_publication.check(absent_clock.as_ref()),
        Err(ReadFailure::Unavailable)
    );
    assert_eq!(controlled.reads.load(Ordering::SeqCst), reads);
    // Carry the exact completed cold proof's own accumulated clock into
    // the sole actual proposal owner; a rollback above the initial sample
    // but below the final sample must fail before physical append.
    new_intent.absolute_deadline = shift(actual_clock.now().unwrap(), 4);
    let request = crate::replica::ReceiptAdmissionRequest {
        route: route.clone(),
        user_certificate: f.certificate,
        intent: Arc::new(
            meta_protocol::receipt::admission::ReceiptAdmissionIntent::Execution {
                intent: new_intent.clone(),
                resolve: false,
            },
        ),
    };
    let original_deadline = deadline();
    let cold = Box::pin(continuation::qualify(
        &group,
        &controlled,
        request,
        original_deadline,
    ))
    .await;
    assert!(matches!(
        cold.decision,
        meta_protocol::receipt::archive::retention::AdmissionDecision::ProvenNewOperation
    ));
    {
        let mut wall = actual_clock.0.lock().unwrap();
        *wall = shift(*wall, 2);
    }
    let (bounded, accumulated, observed) = cold.finish_timing(original_deadline).unwrap();
    let command = meta_protocol::execution::owner::ExecutionOwnerCommand::from_intent(
        &new_intent,
        route.clone(),
        f.certificate,
        cold.selected.actor.enrollment_revision,
        observed,
        cold.selected.archive.activation_version,
        cold.evidence,
    )
    .unwrap();
    let physical_before = running.qualification_capacity().await.unwrap();
    {
        let mut wall = actual_clock.0.lock().unwrap();
        *wall = shift(*wall, -1);
    }
    assert!(group
        .submit_root_control_command(TypedCommand::ExecutionOwner(command), bounded, accumulated)
        .await
        .is_err());
    assert_eq!(
        running.qualification_capacity().await.unwrap(),
        physical_before,
        "rollback after verified cold absence must not append a mutation"
    );
    {
        let mut wall = actual_clock.0.lock().unwrap();
        *wall = shift(*wall, 1);
    }
    new_intent.operation_id = b"cold-after-rollback-new".to_vec();
    new_intent.absolute_deadline = shift(actual_clock.now().unwrap(), 4);
    let new_digest = new_intent.digest().unwrap();
    let (result, result_publication, result_clock) = group
        .mutate_execution_owner(
            route,
            new_intent,
            new_digest,
            f.certificate,
            deadline(),
            actual_clock.clone(),
        )
        .await
        .unwrap();
    assert_eq!(result_publication.check(result_clock.as_ref()), Ok(()));
    assert!(
        matches!(result,TypedResponse::ExecutionOwner(r) if matches!(r.outcome,ExecutionOwnerOutcome::RenewedOwned{..}))
    );
    // Production SourceAuthority SQL historical read and status resolve cold
    // admission over the same real reverse wire authority and provider bytes.
    let source_open_read = OriginalSqlSessionRead::Open(SqlSessionOpenReadIntent {
        owner: source_owner.clone(),
        key_sha256: [32; 32],
        lifetime_ms: 1_000,
        properties: SqlProperties(vec![]),
    });
    Box::pin(source::history_floor(
        &group,
        &coverage_db,
        &source_route,
        &source_open_read,
        issuer_cert,
    ))
    .await;
    let source_reads = controlled.reads.load(Ordering::SeqCst);
    let observed = group
        .read_source_sql_session(
            source_route.clone(),
            source_open_read.clone(),
            None,
            issuer_cert,
            deadline(),
            actual_clock.clone(),
        )
        .await
        .unwrap();
    match observed {
        crate::replica::SelectedSqlSessionObservation::Observed { selected, .. } => {
            assert_eq!(selected.value.session_id, [31; 16]);
            assert_eq!(selected.value.revision, 0);
        }
        other => panic!("exact archived source SQL OPEN read required: {other:?}"),
    }
    assert!(controlled.reads.load(Ordering::SeqCst) > source_reads);
    Box::pin(source::qualify(
        &group,
        &controlled,
        original.clone(),
        &source_open_read,
        issuer_cert,
        deadline(),
    ))
    .await;
    let (resolved, publication, clock) = group
        .resolve_source_authority(original, issuer_cert, deadline(), actual_clock.clone())
        .await
        .unwrap();
    publication.check(clock.as_ref()).unwrap();
    assert!(
        matches!(resolved,crate::replica::SourceAuthorityStatus::Receipt(r) if r==source_receipt)
    );
    let before = controlled.reads.load(Ordering::SeqCst);
    assert!(group
        .read_source_sql_session(
            source_route.clone(),
            source_open_read.clone(),
            None,
            [99; 32],
            deadline(),
            actual_clock.clone()
        )
        .await
        .is_err());
    assert_eq!(
        controlled.reads.load(Ordering::SeqCst),
        before,
        "non-authorized caller never enters provider I/O"
    );
    controlled.corrupt.store(true, Ordering::SeqCst);
    assert!(group
        .read_source_sql_session(
            source_route.clone(),
            source_open_read.clone(),
            None,
            issuer_cert,
            deadline(),
            actual_clock.clone()
        )
        .await
        .is_err());
    controlled.corrupt.store(false, Ordering::SeqCst);
    controlled.deny.store(true, Ordering::SeqCst);
    assert!(group
        .read_source_sql_session(
            source_route.clone(),
            source_open_read.clone(),
            None,
            issuer_cert,
            deadline(),
            actual_clock.clone()
        )
        .await
        .is_err());
    controlled.deny.store(false, Ordering::SeqCst);
    let absent_read = group
        .read_source_sql_session(
            source_route.clone(),
            OriginalSqlSessionRead::Open(SqlSessionOpenReadIntent {
                owner: source_owner.clone(),
                key_sha256: [33; 32],
                lifetime_ms: 1_000,
                properties: SqlProperties(vec![]),
            }),
            None,
            issuer_cert,
            deadline(),
            actual_clock.clone(),
        )
        .await;
    assert!(
        absent_read.is_err(),
        "absent archived source operation stays unavailable, never absence"
    );
    Box::pin(coverage::qualify(
        &group,
        &coverage_db,
        &controlled,
        &f.root.actor,
        &provider,
        limits,
        base,
    ))
    .await;
    drop(group);
    drop(raft);
    running.shutdown().await.unwrap();
    nodes.lock().unwrap().clear();
}

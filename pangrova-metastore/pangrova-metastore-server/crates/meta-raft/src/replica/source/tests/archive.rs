//! Real meta-storage + production deterministic apply/read qualification for
//! bounded Source-domain receipt archive retirement and exact historical
//! lookup. No synthetic archive root, precomputed receipt bytes or alternate
//! state owner.
use crate::replica::execution::tests::{
    empty_evidence, qualify_execution_domain_fixture, QualifiedExecutionFixture, SourceFixture,
};
use crate::replica::root::recovery::tests as root;
use crate::replica::{ApplyLimits, RaftReplica, SnapshotRuntimeLimits};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute, TypedCommand, TypedResponse},
    index::pages::{OriginalIndexReader, PathReadLimits, MAX_PAGE_BYTES},
    object::{ImmutableObjectRef, ImmutableObjectTarget},
    receipt::archive::{
        control::{ArchiveAction, ArchiveControlCommand, ArchiveControlOutcome},
        index::{prepare_page, read_path},
        retention::{
            AdmissionDecision, ArchiveAdmissionEvidence, ArchiveAdmissionProof,
            ArchiveRetentionPolicy,
        },
        safety::FixedRetentionEvidence,
        transfer::{
            ArchiveAuthority, ArchiveTransferState, ProviderAdmission, ProviderIdentity, SlotKind,
        },
        ArchiveLeaf, ArchiveLimits, ArchiveLookupProof, ArchiveRoot, ReceiptKind,
    },
    root::actor::{RootActorChange, RootActorCommand, RootActorIntent},
    root::directory::{self, RootActorRole, SECURITY_SOURCE_PUBLICATION_SCOPE},
    scope::recovery::release::{scope_recovery_qualified_key, ScopeRecoveryQualified},
    scope::recovery::slots::ScopedArchiveAuthority,
    snapshot::role::{
        AdminOutcome, RoleAction, RoleIntent, ScopedAdminRoleCommand, INSTALL, RETENTION,
    },
    snapshot::SnapshotLimits,
    source::publication::{
        SourceAuthorityCommand, SourceAuthorityReceipt, SourceIntent, SourceOutcome,
    },
    source::session::{
        self as sql, SessionActor, SqlOwner, SqlProperties, SqlSessionIntent, SqlSessionMutation,
        SqlSessionOpenReadIntent,
    },
    source::transport::SourceTransportActor,
    state::{self, GroupPlacementIdentity, OperationReceipt, ReceiptBudget},
    storage::entry::EntryLimits,
    storage::CodecError,
    storage::{MembershipLimits, PersistedLogId},
};
use meta_storage::{AtomicBatch, BatchLimits, CommitOutcome, Family, GroupDb, GroupDirectory};
use openraft::storage::RaftStateMachine;
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
fn t(epoch_second: i64) -> InstantValue {
    InstantValue {
        epoch_second,
        nano: 0,
    }
}
fn sha(b: &[u8]) -> [u8; 32] {
    Sha256::digest(b).into()
}
fn value(db: &GroupDb, f: Family, k: &[u8]) -> Vec<u8> {
    db.read(f, k).unwrap().unwrap()
}
fn generation(db: &GroupDb) -> u64 {
    state::decode_active_generation(&value(db, Family::HardState, state::ACTIVE_GENERATION_KEY))
        .unwrap()
}
fn root_operator() -> [u8; 32] {
    let raw = "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a";
    let mut out = [0; 32];
    for (i, p) in raw.as_bytes().chunks_exact(2).enumerate() {
        out[i] = u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap()
    }
    out
}
static ID: AtomicU64 = AtomicU64::new(1);
struct Fixture {
    path: PathBuf,
    dir: GroupDirectory,
    place: GroupPlacementIdentity,
    batch: BatchLimits,
    entry: EntryLimits,
    apply: ApplyLimits,
    snapshot: SnapshotLimits,
    runtime: SnapshotRuntimeLimits,
    crypto: Arc<rustls::crypto::CryptoProvider>,
}
impl Fixture {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "meta-source-archive-{}-{}",
            std::process::id(),
            ID.fetch_add(1, Ordering::Relaxed)
        ));
        let mut d = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            d.mode(0o700);
        }
        d.create(&path).unwrap();
        let path = fs::canonicalize(path).unwrap();
        let dir = GroupDirectory::new(&path, std::ffi::OsStr::new("db")).unwrap();
        let membership = MembershipLimits {
            max_configs: 4,
            max_voters_per_config: 10,
            max_nodes: 20,
            max_endpoint_bytes: 128,
            max_payload_bytes: 4096,
        };
        let features = 1
            | 4
            | 8
            | 32
            | 64
            | 128
            | meta_protocol::managed::format::MANAGED_SOURCE_FEATURES
            | meta_protocol::journal::acceptance::FEATURE_QUERY_JOURNAL;
        let entry = EntryLimits {
            max_entry_payload_bytes: 4 * 1024 * 1024 + 256,
            max_command_bytes: 4 * 1024 * 1024,
            membership,
            supported_features: features,
        };
        Self {
            path,
            dir,
            place: GroupPlacementIdentity {
                cluster_incarnation: b"actual-source-archive".to_vec(),
                group_id: b"root".to_vec(),
                node_id: 1,
                storage_generation: 1,
            },
            batch: BatchLimits::new(
                4096,
                16384,
                entry.max_encoded_entry_bytes().unwrap(),
                128 * 1024 * 1024,
            )
            .unwrap(),
            entry,
            apply: ApplyLimits {
                max_anchors: 8,
                max_receipt_bytes: 32768,
                scan_records: meta_protocol::source::policy::sql_roster_required_scan_bounds()
                    .unwrap()
                    .0,
                scan_bytes: 8 * 1024 * 1024,
            },
            snapshot: SnapshotLimits {
                membership,
                supported_features: features,
                max_manifest_bytes: 8192,
                max_records: 8192,
                max_stream_bytes:
                    crate::replica::execution::tests::FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES,
                max_key_bytes: 16375,
                max_value_bytes: 4 * 1024 * 1024,
            },
            runtime: SnapshotRuntimeLimits {
                stage_records: 16,
                stage_bytes: 8 * 1024 * 1024,
                artifact_files: 32,
                artifact_bytes: 256 * 1024 * 1024,
                max_inactive_records: 16384,
                max_inactive_bytes: 128 * 1024 * 1024,
                gc_records: 16,
                gc_bytes: 8 * 1024 * 1024,
                uniqueness_records: 8192,
                uniqueness_bytes: usize::try_from(
                    crate::replica::execution::tests::FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES,
                )
                .unwrap(),
            },
            crypto: Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        }
    }
    #[inline(never)]
    fn qualified(
        &self,
        source: SourceFixture,
    ) -> ::std::pin::Pin<
        Box<
            dyn ::std::future::Future<Output = (GroupDb, RaftReplica, QualifiedExecutionFixture)>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            let (db, mut sm) = RaftReplica::create_new(
                &self.dir,
                &self.place,
                self.batch,
                self.entry,
                self.apply,
                self.snapshot,
                self.runtime,
                Arc::new(tokio::sync::Semaphore::new(2)),
                self.crypto.clone(),
            )
            .await
            .unwrap();
            let (root, _) = root::qualify_initial_root_replicated_at_with_signer(
                &db,
                &mut sm,
                &self.place,
                &mut [],
                self.entry.membership,
                self.apply,
                self.snapshot,
                t(0),
                sha(&root_operator()),
                1,
            )
            .await;
            let execution = qualify_execution_domain_fixture(
                &db,
                &mut sm,
                &self.place,
                &mut [],
                &mut Vec::new(),
                root,
                self.entry.membership,
                self.snapshot,
                self.apply,
                &self.crypto,
                32,
                source,
            )
            .await;
            (db, sm, execution)
        })
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.path).unwrap();
    }
}
async fn apply_cmd(
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    command: TypedCommand,
) -> TypedResponse {
    let r = root::apply_replicated(&[sm], &mut Vec::new(), f.root.next_index, command).await;
    f.root.next_index += 1;
    r
}
fn source_route(db: &GroupDb) -> (MetaScopeRoute, u64) {
    let g = generation(db);
    let raw = value(
        db,
        Family::State,
        &state::route_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE).unwrap(),
    );
    let (_, route, activation) = state::decode_route(&raw).unwrap();
    (route, activation)
}
fn transport_for(
    db: &GroupDb,
    f: &QualifiedExecutionFixture,
    role: RootActorRole,
    scope: &MetaScopeRoute,
    certificate: [u8; 32],
) -> SourceTransportActor {
    let g = generation(db);
    let actor_raw = value(
        db,
        Family::State,
        &directory::actor_enrollment_key(g, certificate).unwrap(),
    );
    let (_, actor) = directory::RootActorEnrollment::decode(&actor_raw).unwrap();
    let process = directory::RootActorProcess::for_actor(&actor).unwrap();
    let process_raw = value(db, Family::State, &process.key(g).unwrap());
    let registry_scope = meta_protocol::source::transport::registry_scope(&role).unwrap();
    let (_, registry, _) = state::decode_route(&value(
        db,
        Family::State,
        &state::route_key(g, registry_scope).unwrap(),
    ))
    .unwrap();
    SourceTransportActor::from_selected(
        &role,
        f.root.route.clone(),
        registry,
        scope,
        certificate,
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
fn source_command(
    db: &GroupDb,
    f: &QualifiedExecutionFixture,
    route: &MetaScopeRoute,
    activation: u64,
    issuer: [u8; 32],
    intent: SourceIntent,
    operation_id: Vec<u8>,
    observed: i64,
    deadline: i64,
    evidence: Option<ArchiveAdmissionEvidence>,
) -> TypedCommand {
    let transport_actor = transport_for(db, f, RootActorRole::AuthenticationIssuer, route, issuer);
    let mut cmd = SourceAuthorityCommand {
        transport_actor,
        route: route.clone(),
        operation_id,
        absolute_deadline: t(deadline),
        intent,
        intent_sha256: [0; 32],
        observed_at: t(observed),
        activation_version: activation,
        archive_evidence: evidence,
    };
    cmd.intent_sha256 = cmd.digest().unwrap();
    TypedCommand::SourceAuthority(cmd)
}
async fn enroll_fixture_role(
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    scope: &MetaScopeRoute,
    role: RootActorRole,
    cert: [u8; 32],
    name: &str,
) -> u64 {
    let enrollment = directory::RootActorEnrollment {
        qualified_worker_pool_id: None,
        cluster_incarnation: scope.cluster_incarnation.clone(),
        certificate_sha256: cert,
        role,
        logical_id: name.into(),
        process_incarnation: format!("{name}-inc"),
        worker_admission_domain_id: None,
        root_authority_epoch: f.root.route.authority_epoch,
        registry_authority_epoch: scope.authority_epoch,
        active: true,
        allowed_scopes: vec![scope.scope_id.clone()],
    };
    let intent = RootActorIntent {
        operation_id: name.as_bytes().to_vec(),
        administrator_certificate: [7; 32],
        administrator_revision: 1,
        absolute_deadline: t(200),
        change: RootActorChange::Enroll(enrollment),
    };
    let cmd = RootActorCommand {
        route: f.root.route.clone(),
        intent_sha256: intent.digest().unwrap(),
        intent,
        observed_at: t(4),
        activation_version: 1,
        archive_evidence: Some(f.root.evidence.clone()),
    };
    match apply_cmd(sm, f, TypedCommand::RootActor(cmd)).await {
        TypedResponse::RootActor(r) => r.applied_revision,
        other => panic!("actual issuer fixture role enrollment {other:?}"),
    }
}
fn budget(db: &GroupDb) -> ReceiptBudget {
    ReceiptBudget::decode(&value(
        db,
        Family::State,
        &state::receipt_budget_key(generation(db), SECURITY_SOURCE_PUBLICATION_SCOPE).unwrap(),
    ))
    .unwrap()
    .1
}
fn archive_policy(db: &GroupDb) -> (ArchiveRetentionPolicy, Vec<u8>) {
    let b = value(
        db,
        Family::State,
        &state::archive_retention_key(generation(db), SECURITY_SOURCE_PUBLICATION_SCOPE).unwrap(),
    );
    (ArchiveRetentionPolicy::decode(&b).unwrap().1, b)
}
fn archive_root(db: &GroupDb) -> (ArchiveRoot, ArchiveLimits) {
    let limits = archive_policy(db).0.limits(&budget(db)).unwrap();
    let root = ArchiveRoot::decode(
        &value(
            db,
            Family::State,
            &state::archive_root_key(generation(db), SECURITY_SOURCE_PUBLICATION_SCOPE).unwrap(),
        ),
        limits,
    )
    .unwrap()
    .1;
    (root, limits)
}
fn transfer(db: &GroupDb) -> ArchiveTransferState {
    let (_, l) = archive_root(db);
    ArchiveTransferState::decode(
        &value(
            db,
            Family::State,
            &state::archive_transfer_key(generation(db), SECURITY_SOURCE_PUBLICATION_SCOPE)
                .unwrap(),
        ),
        l.max_object_bytes,
    )
    .unwrap()
    .1
}
fn control(
    db: &GroupDb,
    route: &MetaScopeRoute,
    authority: &ArchiveAuthority,
    action: ArchiveAction,
    at: i64,
) -> TypedCommand {
    let (r, l) = archive_root(db);
    let (_, p) = archive_policy(db);
    TypedCommand::ArchiveControl(
        ArchiveControlCommand::new(
            route.clone(),
            1,
            t(at),
            r.commitment(l).unwrap(),
            sha(&p),
            authority,
            &action,
            l,
        )
        .unwrap(),
    )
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
        "expected actual archive control success: {reply:?}"
    )
}
fn denied(
    reply: TypedResponse,
    reason: meta_protocol::receipt::archive::control::ArchiveControlRejection,
) {
    assert!(
        matches!(reply,TypedResponse::ArchiveControl{outcome:ArchiveControlOutcome::NotAdmitted(ref actual),..} if actual==&reason),
        "expected {reason:?}, got: {reply:?}"
    )
}
fn not_admitted(reply: TypedResponse) {
    assert!(
        matches!(
            reply,
            TypedResponse::ArchiveControl {
                outcome: ArchiveControlOutcome::NotAdmitted(_),
                ..
            }
        ),
        "expected actual archive denial: {reply:?}"
    )
}
async fn scoped_role(
    db: &GroupDb,
    sm: &mut RaftReplica,
    f: &mut QualifiedExecutionFixture,
    route: &MetaScopeRoute,
    who: meta_protocol::receipt::archive::transfer::ArchiveActor,
    credential: [u8; 32],
    old: Option<[u8; 32]>,
    at: i64,
) -> ArchiveAuthority {
    let g = generation(db);
    let q = ScopeRecoveryQualified::decode(&value(
        db,
        Family::State,
        &scope_recovery_qualified_key(g, &route.scope_id).unwrap(),
    ))
    .unwrap();
    let current = directory::ScopeRoute::decode(&value(
        db,
        Family::State,
        &directory::scope_key(g, &route.scope_id).unwrap(),
    ))
    .unwrap();
    let (policy, raw) = archive_policy(db);
    let prior = crate::codec::log_from_library(&sm.applied_state().await.unwrap().0.unwrap());
    let witness =
        ScopedArchiveAuthority::from_selected(&q, &current, &policy, &budget(db), prior).unwrap();
    let c = ScopedAdminRoleCommand::new(
        RoleIntent {
            route: route.clone(),
            issuer_credential: credential,
            expected_role: old,
            deadline: t(90),
            action: RoleAction::IssueScopedArchive {
                actor: who.clone(),
                capabilities: INSTALL | RETENTION,
                expires_at: t(90),
                witness,
                expected_policy_sha256: sha(&raw),
            },
        },
        t(at),
        1,
    )
    .unwrap();
    let reply = apply_cmd(sm, f, TypedCommand::SnapshotArchiveAdminRole(c)).await;
    let TypedResponse::SnapshotAdmin {
        outcome: AdminOutcome::Updated { record_sha256, .. },
        ..
    } = reply
    else {
        panic!("actual source scoped archive role {reply:?}")
    };
    ArchiveAuthority {
        actor: who,
        credential_sha256: credential,
        scoped_role_sha256: record_sha256,
    }
}
struct Empty;
impl OriginalIndexReader for Empty {
    fn read_original(&mut self, _: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError> {
        panic!("empty selected archive has no provider page")
    }
}
struct Page(ImmutableObjectRef, Vec<u8>);
impl OriginalIndexReader for Page {
    fn read_original(&mut self, o: &ImmutableObjectRef) -> Result<Vec<u8>, CodecError> {
        if o != &self.0 {
            return Err(CodecError::Inconsistent);
        }
        Ok(self.1.clone())
    }
}
fn target(db: &GroupDb, kind: SlotKind, bytes: &[u8]) -> ImmutableObjectTarget {
    let s = transfer(db);
    ImmutableObjectTarget {
        provider: s.namespace.provider,
        scope_sha256: s.namespace.scope_sha256,
        object_key: s.next_key(kind).unwrap(),
        size_bytes: bytes.len() as i64,
        content_sha256: sha(bytes),
    }
}
fn object(t: &ImmutableObjectTarget, version: &str) -> ImmutableObjectRef {
    ImmutableObjectRef {
        provider: t.provider,
        scope_sha256: t.scope_sha256,
        object_key: t.object_key.clone(),
        version_id: version.into(),
        size_bytes: t.size_bytes,
        content_sha256: t.content_sha256,
    }
}
fn fixed(o: &ImmutableObjectRef, at: i64, l: ArchiveLimits) -> FixedRetentionEvidence {
    FixedRetentionEvidence::from_provider_observation(o, t(at), t(200), t(300), l.max_object_bytes)
        .unwrap()
}
async fn admit_original_slot(
    db: &GroupDb,
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    route: &MetaScopeRoute,
    actor: &ArchiveAuthority,
    sequence: u64,
    kind: SlotKind,
    at: i64,
    original: &ImmutableObjectRef,
) -> ProviderAdmission {
    let g = generation(db);
    let raw = value(
        db,
        Family::State,
        &directory::actor_enrollment_key(g, [5; 32]).unwrap(),
    );
    let (r, record) = directory::RootActorEnrollment::decode(&raw).unwrap();
    let process = directory::RootActorProcess::for_actor(&record).unwrap();
    let process_raw = value(db, Family::State, &process.key(g).unwrap());
    let provider = ProviderIdentity {
        certificate_sha256: [5; 32],
        enrollment_revision: r,
        enrollment_sha256: sha(&raw),
        process_sha256: sha(&process_raw),
    };
    let current = transfer(db);
    let active = current.active.receipt().unwrap();
    let slot = match kind {
        SlotKind::Receipt => &active.receipt,
        SlotKind::Index => active.index.as_ref().unwrap(),
    };
    let start = slot.start_log().unwrap();
    let claim_id = current
        .receipt_provider_claim_id(
            sequence,
            kind,
            start,
            &provider,
            archive_root(db).1.max_object_bytes,
        )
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
    let c = control(
        db,
        route,
        actor,
        ArchiveAction::Acknowledge {
            sequence,
            kind,
            claim: fake,
            original: original.clone(),
        },
        at,
    );
    not_admitted(apply_cmd(sm, f, c).await);
    let action = ArchiveAction::ProviderAdmit {
        sequence,
        kind,
        start_log: start,
        provider: provider.clone(),
        claim_id,
    };
    let c = control(db, route, actor, action.clone(), at);
    updated(apply_cmd(sm, f, c).await);
    let admitted =
        PersistedLogId::decode(&value(db, Family::HardState, state::LAST_APPLIED_KEY)).unwrap();
    let claim = ProviderAdmission {
        start_log: start,
        admitted_log: admitted,
        provider,
        claim_id,
    };
    let current = transfer(db);
    let active = current.active.receipt().unwrap();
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
    let before = value(
        db,
        Family::State,
        &state::archive_transfer_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE).unwrap(),
    );
    let c = control(db, route, actor, action, at);
    not_admitted(apply_cmd(sm, f, c).await);
    assert_eq!(
        value(
            db,
            Family::State,
            &state::archive_transfer_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE).unwrap()
        ),
        before
    );
    claim
}
fn seed_held_source_receipt(
    db: &GroupDb,
    f: &Fixture,
    operation: &[u8],
) -> (OperationReceipt, Vec<u8>, Vec<u8>) {
    let g = generation(db);
    let scope = SECURITY_SOURCE_PUBLICATION_SCOPE;
    let applied =
        PersistedLogId::decode(&value(db, Family::HardState, state::LAST_APPLIED_KEY)).unwrap();
    let budget_key = state::receipt_budget_key(g, scope).unwrap();
    let (_, current) = ReceiptBudget::decode(&value(db, Family::State, &budget_key)).unwrap();
    let receipt = SourceAuthorityReceipt {
        operation_id: operation.to_vec(),
        intent_sha256: [9; 32],
        applied_revision: applied.index,
        absolute_deadline: t(15),
        outcome: SourceOutcome::TaskProgress {
            action: 6,
            state_sha256: [7; 32],
        },
    };
    let stored = OperationReceipt::SourceAuthority(receipt);
    let amount = state::operation_receipt_storage_bytes(
        scope,
        &stored,
        current.max_receipt_payload as usize,
    )
    .unwrap();
    let next = ReceiptBudget {
        used_count: current.used_count.checked_add(1).unwrap(),
        used_bytes: current.used_bytes.checked_add(amount).unwrap(),
        ..current
    };
    next.validate().unwrap();
    let key = state::receipt_key(g, scope, operation).unwrap();
    let raw = stored.encode(current.max_receipt_payload as usize).unwrap();
    let mut batch = AtomicBatch::new(f.batch);
    batch
        .put(
            Family::State,
            &budget_key,
            &next.encode(applied.index).unwrap(),
        )
        .unwrap();
    batch.put(Family::Auxiliary, &key, &raw).unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    (stored, key, raw)
}
fn session_open(
    owner: &SqlOwner,
    issuer_cert: [u8; 32],
    issuer_rev: u64,
    session_id: [u8; 16],
    key: [u8; 32],
    lifetime_ms: u64,
) -> SqlSessionIntent {
    SqlSessionIntent {
        actor: SessionActor {
            owner: owner.clone(),
            issuer_certificate_sha256: issuer_cert,
            enrollment_revision: issuer_rev,
        },
        mutation: SqlSessionMutation::Open {
            session_id,
            open_key_sha256: key,
            properties: SqlProperties(vec![]),
            lifetime_ms,
        },
    }
}
#[inline(never)]
fn body() -> ::std::pin::Pin<Box<dyn ::std::future::Future<Output = ()> + Send>> {
    Box::pin(async move {
        let f = Fixture::new();
        let (db, mut sm, mut e) = f.qualified(SourceFixture::Standard).await;
        let g = generation(&db);
        let (source, activation) = source_route(&db);
        assert_eq!(source.scope_id, SECURITY_SOURCE_PUBLICATION_SCOPE);
        let issuer_cert = [61; 32];
        let issuer_rev = enroll_fixture_role(
            &sm,
            &mut e,
            &source,
            RootActorRole::AuthenticationIssuer,
            issuer_cert,
            "source-archive-issuer",
        )
        .await;
        let owner = SqlOwner {
            tenant: "tenant-a".into(),
            principal: "alice".into(),
        };
        // Early exact terminal receipt whose operation deadline/expiry is already
        // safe at the later retention watermark.
        let early_open = session_open(&owner, issuer_cert, issuer_rev, [31; 16], [32; 32], 1_000);
        let early_op = early_open.shared_operation_id().unwrap();
        let early_cmd = source_command(
            &db,
            &e,
            &source,
            activation,
            issuer_cert,
            SourceIntent::SqlSession(early_open.clone()),
            early_op.clone(),
            4,
            20,
            Some(empty_evidence(&db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
        );
        let early_receipt = match apply_cmd(&sm, &mut e, early_cmd.clone()).await {
            TypedResponse::SourceAuthority(r) => r,
            other => panic!("actual early SQL session open {other:?}"),
        };
        assert!(
            matches!(&early_receipt.outcome,SourceOutcome::SqlSession{session_id,revision:0,..} if *session_id==[31;16])
        );
        let early_key =
            state::receipt_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE, &early_op).unwrap();
        let early_raw = value(&db, Family::Auxiliary, &early_key);
        let early_budget = budget(&db);
        // Hot window duplicate returns the exact original receipt and never reissues.
        assert_eq!(
            apply_cmd(&sm, &mut e, early_cmd.clone()).await,
            TypedResponse::SourceAuthority(early_receipt.clone())
        );
        assert_eq!(value(&db, Family::Auxiliary, &early_key), early_raw);
        assert_eq!(budget(&db), early_budget);
        // Different original deadline (same operation identity) is an exact
        // conflict while the original hot receipt is present.
        let conflict = source_command(
            &db,
            &e,
            &source,
            activation,
            issuer_cert,
            SourceIntent::SqlSession(early_open.clone()),
            early_op.clone(),
            4,
            100,
            Some(empty_evidence(&db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
        );
        assert!(matches!(
            apply_cmd(&sm, &mut e, conflict).await,
            TypedResponse::SourceAuthorityRejected {
                reason: meta_protocol::source::publication::SourceAuthorityRejection::Conflict,
                ..
            }
        ));
        assert_eq!(value(&db, Family::Auxiliary, &early_key), early_raw);
        assert_eq!(budget(&db), early_budget);
        // A real receipt whose session expiry is within the retention window must
        // stay hot even though its operation deadline is already safe.
        let long_open = session_open(
            &owner,
            issuer_cert,
            issuer_rev,
            [61; 16],
            [62; 32],
            86_400_000,
        );
        let long_op = long_open.shared_operation_id().unwrap();
        let long_cmd = source_command(
            &db,
            &e,
            &source,
            activation,
            issuer_cert,
            SourceIntent::SqlSession(long_open.clone()),
            long_op.clone(),
            4,
            20,
            Some(empty_evidence(&db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
        );
        let long_receipt = match apply_cmd(&sm, &mut e, long_cmd).await {
            TypedResponse::SourceAuthority(r) => r,
            other => panic!("actual long-lived SQL session open {other:?}"),
        };
        let long_key = state::receipt_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE, &long_op).unwrap();
        let long_raw = value(&db, Family::Auxiliary, &long_key);
        assert!(long_receipt.absolute_deadline < t(29));
        // A real late receipt beyond the selected policy watermark must stay hot.
        let late_open = session_open(&owner, issuer_cert, issuer_rev, [41; 16], [42; 32], 1_000);
        let late_op = late_open.shared_operation_id().unwrap();
        let late_cmd = source_command(
            &db,
            &e,
            &source,
            activation,
            issuer_cert,
            SourceIntent::SqlSession(late_open.clone()),
            late_op.clone(),
            5,
            100,
            Some(empty_evidence(&db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
        );
        let late_receipt = match apply_cmd(&sm, &mut e, late_cmd).await {
            TypedResponse::SourceAuthority(r) => r,
            other => panic!("actual late SQL session open {other:?}"),
        };
        let late_key = state::receipt_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE, &late_op).unwrap();
        let late_raw = value(&db, Family::Auxiliary, &late_key);
        // In-flight/UNKNOWN-sensitive TaskFrame START receipt is held nonterminal.
        let held_op = b"held-task-frame-start".to_vec();
        let (held_stored, held_key, held_raw) = seed_held_source_receipt(&db, &f, &held_op);
        assert_eq!(
            meta_protocol::receipt::archive::safety::classify_terminal_receipt(
                SECURITY_SOURCE_PUBLICATION_SCOPE,
                &held_stored
            )
            .unwrap(),
            meta_protocol::receipt::archive::safety::TerminalReceiptClass::HeldNonterminal
        );
        assert_eq!(
            meta_protocol::receipt::archive::safety::classify_terminal_receipt(
                SECURITY_SOURCE_PUBLICATION_SCOPE,
                &OperationReceipt::SourceAuthority(early_receipt.clone())
            )
            .unwrap(),
            meta_protocol::receipt::archive::safety::TerminalReceiptClass::EligibleTerminal
        );
        let p_l = archive_root(&db).1;
        let OperationReceipt::SourceAuthority(held_receipt) = held_stored.clone() else {
            unreachable!()
        };
        let held_leaf = ArchiveLeaf {
            scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
            operation_id: held_op.clone(),
            kind: ReceiptKind::SourceAuthority,
            intent_sha256: [9; 32],
            absolute_deadline: t(15),
            applied_revision: held_receipt.applied_revision,
            object: ImmutableObjectRef {
                provider: meta_protocol::object::ObjectProvider::S3,
                scope_sha256: [3; 32],
                object_key: "archive/held".into(),
                version_id: "v1".into(),
                size_bytes: held_raw.len() as i64,
                content_sha256: sha(&held_raw),
            },
            offset: 0,
            length: held_raw.len() as u64,
            receipt_sha256: sha(&held_raw),
        };
        assert!(
            held_leaf.verify_receipt_bytes(&held_raw, p_l).is_err(),
            "held nonterminal Source receipt must never verify as an archive leaf"
        );
        // Actual scoped archive role and later proven backup floor cover all
        // selected source scope receipts.
        let who = e.root.actor.actor.clone();
        let credential = e.root.actor.credential_sha256;
        let actor = scoped_role(&db, &mut sm, &mut e, &source, who, credential, None, 6).await;
        let member = f.entry.membership;
        let snapshot = f.snapshot;
        let place = f.place.clone();
        let backup = root::qualify_floor_advance_fixture(
            &db,
            &mut sm,
            &place,
            member,
            snapshot,
            &mut e.root,
            t(30),
            t(200),
            t(300),
            t(190),
            &[],
        )
        .await;
        let c = control(
            &db,
            &source,
            &actor,
            ArchiveAction::IssueSafetyBarrier { backup },
            30,
        );
        updated(apply_cmd(&sm, &mut e, c).await);
        let c = control(&db, &source, &actor, ArchiveAction::AdvanceWatermark, 30);
        updated(apply_cmd(&sm, &mut e, c).await);
        let (policy, _) = archive_policy(&db);
        assert_eq!(policy.safe_before, t(29));
        assert!(policy.safe_through_revision >= early_receipt.applied_revision);
        assert!(
            policy.safe_through_revision < late_receipt.applied_revision
                || late_receipt.absolute_deadline >= policy.safe_before
        );
        // Begin explicit archive transfer for the eligible early receipt.
        let reserved_target = target(&db, SlotKind::Receipt, &early_raw);
        let chunk = object(&reserved_target, "original-source-receipt-chunk-v1");
        let sequence = transfer(&db).highwater + 1;
        let c = control(
            &db,
            &source,
            &actor,
            ArchiveAction::Begin {
                operation_id: early_op.clone(),
                target: reserved_target,
            },
            30,
        );
        updated(apply_cmd(&sm, &mut e, c).await);
        let c = control(
            &db,
            &source,
            &actor,
            ArchiveAction::Start {
                sequence,
                kind: SlotKind::Receipt,
                absolute_deadline: t(85),
            },
            30,
        );
        updated(apply_cmd(&sm, &mut e, c).await);
        let claim = admit_original_slot(
            &db,
            &sm,
            &mut e,
            &source,
            &actor,
            sequence,
            SlotKind::Receipt,
            30,
            &chunk,
        )
        .await;
        let c = control(
            &db,
            &source,
            &actor,
            ArchiveAction::Acknowledge {
                sequence,
                kind: SlotKind::Receipt,
                claim: claim.clone(),
                original: chunk.clone(),
            },
            30,
        );
        updated(apply_cmd(&sm, &mut e, c).await);
        let c = control(
            &db,
            &source,
            &actor,
            ArchiveAction::Confirm {
                sequence,
                kind: SlotKind::Receipt,
                original: chunk.clone(),
                observed_sha256: sha(&early_raw),
                retention: fixed(&chunk, 30, archive_root(&db).1),
            },
            30,
        );
        updated(apply_cmd(&sm, &mut e, c).await);
        let (root_before, l) = archive_root(&db);
        assert_eq!(root_before.count, 0);
        let path = read_path(
            &root_before,
            &transfer(&db),
            SECURITY_SOURCE_PUBLICATION_SCOPE,
            &early_op,
            &mut Empty,
            l,
            PathReadLimits {
                max_page_reads: 1,
                max_total_bytes: MAX_PAGE_BYTES as u64,
            },
        )
        .unwrap();
        let leaf = ArchiveLeaf {
            scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
            operation_id: early_op.clone(),
            kind: ReceiptKind::SourceAuthority,
            intent_sha256: early_receipt.intent_sha256,
            absolute_deadline: early_receipt.absolute_deadline,
            applied_revision: early_receipt.applied_revision,
            object: chunk,
            offset: 0,
            length: early_raw.len() as u64,
            receipt_sha256: sha(&early_raw),
        };
        let page = prepare_page(&root_before, &path, &leaf, l).unwrap();
        let it = target(&db, SlotKind::Index, &page);
        let index = object(&it, "original-source-index-v1");
        let retire = || ArchiveAction::Retire {
            sequence,
            leaf: leaf.clone(),
            path: path.clone(),
            index: index.clone(),
        };
        for action in [
            ArchiveAction::ReserveIndex {
                sequence,
                leaf: leaf.clone(),
                path: path.clone(),
                target: it,
            },
            ArchiveAction::Start {
                sequence,
                kind: SlotKind::Index,
                absolute_deadline: t(85),
            },
        ] {
            let c = control(&db, &source, &actor, action, 30);
            updated(apply_cmd(&sm, &mut e, c).await);
        }
        let index_claim = admit_original_slot(
            &db,
            &sm,
            &mut e,
            &source,
            &actor,
            sequence,
            SlotKind::Index,
            30,
            &index,
        )
        .await;
        let c = control(
            &db,
            &source,
            &actor,
            ArchiveAction::Acknowledge {
                sequence,
                kind: SlotKind::Index,
                claim: index_claim,
                original: index.clone(),
            },
            30,
        );
        updated(apply_cmd(&sm, &mut e, c).await);
        let c = control(&db, &source, &actor, retire(), 30);
        not_admitted(apply_cmd(&sm, &mut e, c).await);
        assert_eq!(value(&db, Family::Auxiliary, &early_key), early_raw);
        let c = control(
            &db,
            &source,
            &actor,
            ArchiveAction::Confirm {
                sequence,
                kind: SlotKind::Index,
                original: index.clone(),
                observed_sha256: sha(&page),
                retention: fixed(&index, 30, archive_root(&db).1),
            },
            30,
        );
        updated(apply_cmd(&sm, &mut e, c).await);
        let before_retire = budget(&db);
        let c = control(&db, &source, &actor, retire(), 30);
        assert!(matches!(
            apply_cmd(&sm, &mut e, c).await,
            TypedResponse::ArchiveControl {
                outcome: ArchiveControlOutcome::Retired { .. },
                ..
            }
        ));
        assert!(db.read(Family::Auxiliary, &early_key).unwrap().is_none());
        let after = budget(&db);
        assert_eq!(after.used_count, before_retire.used_count - 1);
        assert_eq!(
            after.used_bytes,
            before_retire.used_bytes - (early_key.len() + early_raw.len()) as u64
        );
        let (root_after, _) = archive_root(&db);
        assert_eq!(root_after.count, 1);
        let transferred = transfer(&db);
        assert!(transferred.active.is_idle());
        assert_eq!(transferred.highwater, sequence);
        // Held/UNKNOWN-sensitive and still-within-retention receipts cannot enter
        // the archive protocol at all and remain exact hot state.
        let early_target = target(&db, SlotKind::Receipt, &early_raw);
        let c = control(
            &db,
            &source,
            &actor,
            ArchiveAction::Begin {
                operation_id: held_op.clone(),
                target: early_target.clone(),
            },
            30,
        );
        denied(
            apply_cmd(&sm, &mut e, c).await,
            meta_protocol::receipt::archive::control::ArchiveControlRejection::RetentionNotSafe,
        );
        assert_eq!(value(&db, Family::Auxiliary, &held_key), held_raw);
        let c = control(
            &db,
            &source,
            &actor,
            ArchiveAction::Begin {
                operation_id: long_op.clone(),
                target: early_target.clone(),
            },
            30,
        );
        denied(
            apply_cmd(&sm, &mut e, c).await,
            meta_protocol::receipt::archive::control::ArchiveControlRejection::RetentionNotSafe,
        );
        assert_eq!(value(&db, Family::Auxiliary, &long_key), long_raw);
        let c = control(
            &db,
            &source,
            &actor,
            ArchiveAction::Begin {
                operation_id: late_op.clone(),
                target: early_target,
            },
            30,
        );
        denied(
            apply_cmd(&sm, &mut e, c).await,
            meta_protocol::receipt::archive::control::ArchiveControlRejection::RetentionNotSafe,
        );
        assert_eq!(value(&db, Family::Auxiliary, &late_key), late_raw);
        // Exact proof from the committed immutable root and original provider bytes.
        let l = archive_root(&db).1;
        let mut reader = Page(index.clone(), page.clone());
        let archived_path = read_path(
            &root_after,
            &transfer(&db),
            SECURITY_SOURCE_PUBLICATION_SCOPE,
            &early_op,
            &mut reader,
            l,
            PathReadLimits {
                max_page_reads: 2,
                max_total_bytes: MAX_PAGE_BYTES as u64,
            },
        )
        .unwrap();
        let archived = ArchiveAdmissionEvidence::from_proof(
            &ArchiveAdmissionProof {
                membership: archived_path.proof().unwrap(),
                archived_receipt_bytes: Some(early_raw.clone()),
            },
            l,
        )
        .unwrap();
        let applied =
            PersistedLogId::decode(&value(&db, Family::HardState, state::LAST_APPLIED_KEY))
                .unwrap();
        let view = db.read_view().unwrap();
        let recovered = meta_state_machine::archive::decide_selected(
            &view,
            g,
            applied.index,
            meta_state_machine::archive::OperationIdentity {
                scope: SECURITY_SOURCE_PUBLICATION_SCOPE,
                operation: &early_op,
                kind: ReceiptKind::SourceAuthority,
                intent_sha256: early_receipt.intent_sha256,
            },
            Some(&archived),
            None,
        )
        .unwrap();
        assert_eq!(
            recovered,
            AdmissionDecision::ExactReplay(OperationReceipt::SourceAuthority(
                early_receipt.clone()
            ))
        );
        // Missing, stale and wrong-operation proofs are unavailable/conflict, never
        // new permission or a reissued receipt.
        assert_eq!(
            meta_state_machine::archive::decide_selected(
                &view,
                g,
                applied.index,
                meta_state_machine::archive::OperationIdentity {
                    scope: SECURITY_SOURCE_PUBLICATION_SCOPE,
                    operation: &early_op,
                    kind: ReceiptKind::SourceAuthority,
                    intent_sha256: early_receipt.intent_sha256
                },
                None,
                None
            )
            .unwrap(),
            AdmissionDecision::NotAdmittedUnavailable
        );
        let old_commitment = root_before.commitment(l).unwrap();
        let stale_membership = ArchiveLookupProof {
            expected_root: old_commitment,
            path: archived_path.proof().unwrap().path,
            leaf: Some(leaf.clone()),
        };
        let stale = ArchiveAdmissionEvidence::from_proof(
            &ArchiveAdmissionProof {
                membership: stale_membership,
                archived_receipt_bytes: Some(early_raw.clone()),
            },
            l,
        )
        .unwrap();
        assert_eq!(
            meta_state_machine::archive::decide_selected(
                &view,
                g,
                applied.index,
                meta_state_machine::archive::OperationIdentity {
                    scope: SECURITY_SOURCE_PUBLICATION_SCOPE,
                    operation: &early_op,
                    kind: ReceiptKind::SourceAuthority,
                    intent_sha256: early_receipt.intent_sha256
                },
                Some(&stale),
                None
            )
            .unwrap(),
            AdmissionDecision::NotAdmittedUnavailable
        );
        assert_eq!(
            meta_state_machine::archive::decide_selected(
                &view,
                g,
                applied.index,
                meta_state_machine::archive::OperationIdentity {
                    scope: SECURITY_SOURCE_PUBLICATION_SCOPE,
                    operation: b"foreign-archived-op",
                    kind: ReceiptKind::SourceAuthority,
                    intent_sha256: [5; 32]
                },
                Some(&archived),
                None
            )
            .unwrap(),
            AdmissionDecision::NotAdmittedUnavailable
        );
        assert_eq!(
            meta_state_machine::archive::decide_selected(
                &view,
                g,
                applied.index,
                meta_state_machine::archive::OperationIdentity {
                    scope: SECURITY_SOURCE_PUBLICATION_SCOPE,
                    operation: &early_op,
                    kind: ReceiptKind::SourceAuthority,
                    intent_sha256: [99; 32]
                },
                Some(&archived),
                None
            )
            .unwrap(),
            AdmissionDecision::Conflict
        );
        let archived_proof = archived.decode_for_policy(l).unwrap();
        assert_eq!(
            meta_protocol::receipt::archive::retention::resolve_historical_admission(
                &root_after,
                SECURITY_SOURCE_PUBLICATION_SCOPE,
                &early_op,
                ReceiptKind::SourceAuthority,
                Some(&archived_proof),
                l
            )
            .unwrap(),
            AdmissionDecision::ExactReplay(OperationReceipt::SourceAuthority(
                early_receipt.clone()
            ))
        );
        let stale_proof = stale.decode_for_policy(l).unwrap();
        assert_eq!(
            meta_protocol::receipt::archive::retention::resolve_historical_admission(
                &root_after,
                SECURITY_SOURCE_PUBLICATION_SCOPE,
                &early_op,
                ReceiptKind::SourceAuthority,
                Some(&stale_proof),
                l
            )
            .unwrap(),
            AdmissionDecision::NotAdmittedUnavailable
        );
        assert!(
            meta_protocol::receipt::archive::retention::resolve_historical_admission(
                &root_after,
                SECURITY_SOURCE_PUBLICATION_SCOPE,
                b"foreign-archived-op",
                ReceiptKind::SourceAuthority,
                Some(&archived_proof),
                l
            )
            .is_err()
        );
        assert_eq!(
            meta_protocol::receipt::archive::retention::resolve_historical_admission(
                &root_before,
                SECURITY_SOURCE_PUBLICATION_SCOPE,
                &early_op,
                ReceiptKind::SourceAuthority,
                Some(&archived_proof),
                l
            )
            .unwrap(),
            AdmissionDecision::NotAdmittedUnavailable
        );
        drop(view);
        // Exact historical SQL OPEN read returns the original committed observation
        // only after the selected archive proof verifies.
        let transport = transport_for(
            &db,
            &e,
            RootActorRole::AuthenticationIssuer,
            &source,
            issuer_cert,
        );
        let membership = meta_protocol::storage::PersistedStoredMembership::decode(
            &value(&db, Family::HardState, state::APPLIED_MEMBERSHIP_KEY),
            member,
        )
        .unwrap();
        let open_read = SqlSessionOpenReadIntent {
            owner: owner.clone(),
            key_sha256: [32; 32],
            lifetime_ms: 1_000,
            properties: SqlProperties(vec![]),
        };
        let read = |request: &SqlSessionOpenReadIntent,
                    evidence: Option<&ArchiveAdmissionEvidence>| {
            let view = db.read_view().unwrap();
            meta_state_machine::source::read_source_sql_open_receipt(
                &view,
                g,
                applied,
                &source,
                request,
                &transport,
                t(30),
                membership.clone(),
                f.apply,
                &f.crypto,
                evidence,
            )
            .unwrap()
        };
        let valid_through = match read(&open_read, Some(&archived)) {
            meta_state_machine::source::SourceSqlSessionRead::Observed(v) => {
                assert_eq!(v.session_id, [31; 16]);
                assert_eq!(v.revision, 0);
                assert_eq!(v.row_revision, early_receipt.applied_revision);
                assert_eq!(v.expires_at, t(5));
                assert!(v.valid_through > t(30) && v.valid_through <= t(200));
                v.valid_through
            }
            other => panic!("exact archived SQL OPEN observation required: {other:?}"),
        };
        let changed = SqlSessionOpenReadIntent {
            lifetime_ms: 2_000,
            ..open_read.clone()
        };
        assert_eq!(
            read(&changed, Some(&archived)),
            meta_state_machine::source::SourceSqlSessionRead::Rejected {
                reason: sql::SqlSessionRejection::OpenConflict,
                valid_through,
            }
        );
        assert_eq!(
            read(&open_read, None),
            meta_state_machine::source::SourceSqlSessionRead::ArchiveRequired {
                operation_id: early_op.clone(),
                valid_through: e.root.floor.effective_deadline(),
            }
        );
        assert_eq!(
            read(&open_read, Some(&stale)),
            meta_state_machine::source::SourceSqlSessionRead::Unavailable
        );
        // Archived conflict cannot reissue or become a new operation.
        let archived_conflict = source_command(
            &db,
            &e,
            &source,
            activation,
            issuer_cert,
            SourceIntent::SqlSession(early_open.clone()),
            early_op.clone(),
            31,
            100,
            Some(archived.clone()),
        );
        assert!(matches!(
            apply_cmd(&sm, &mut e, archived_conflict).await,
            TypedResponse::SourceAuthorityRejected {
                reason: meta_protocol::source::publication::SourceAuthorityRejection::Conflict,
                ..
            }
        ));
        assert!(db.read(Family::Auxiliary, &early_key).unwrap().is_none());
        assert_eq!(budget(&db).used_count, after.used_count);
        // A nonempty archive does not block a genuinely new Source operation when
        // exact nonmembership under the selected root is proven.
        let new_open = session_open(&owner, issuer_cert, issuer_rev, [51; 16], [52; 32], 60_000);
        let new_op = new_open.shared_operation_id().unwrap();
        let mut reader = Page(index, page);
        let absent_path = read_path(
            &root_after,
            &transfer(&db),
            SECURITY_SOURCE_PUBLICATION_SCOPE,
            &new_op,
            &mut reader,
            l,
            PathReadLimits {
                max_page_reads: 2,
                max_total_bytes: MAX_PAGE_BYTES as u64,
            },
        )
        .unwrap();
        assert!(absent_path.proof().unwrap().leaf.is_none());
        let absent = ArchiveAdmissionEvidence::from_proof(
            &ArchiveAdmissionProof {
                membership: absent_path.proof().unwrap(),
                archived_receipt_bytes: None,
            },
            l,
        )
        .unwrap();
        let absent_command = source_command(
            &db,
            &e,
            &source,
            activation,
            issuer_cert,
            SourceIntent::SqlSession(new_open.clone()),
            new_op.clone(),
            31,
            100,
            Some(absent.clone()),
        );
        let new_digest = match &absent_command {
            TypedCommand::SourceAuthority(c) => c.intent_sha256,
            _ => unreachable!(),
        };
        let view = db.read_view().unwrap();
        assert_eq!(
            meta_state_machine::archive::decide_selected(
                &view,
                g,
                applied.index,
                meta_state_machine::archive::OperationIdentity {
                    scope: SECURITY_SOURCE_PUBLICATION_SCOPE,
                    operation: &new_op,
                    kind: ReceiptKind::SourceAuthority,
                    intent_sha256: new_digest
                },
                Some(&absent),
                None
            )
            .unwrap(),
            AdmissionDecision::ProvenNewOperation
        );
        drop(view);
        match apply_cmd(&sm, &mut e, absent_command).await {
            TypedResponse::SourceAuthority(r) => assert!(matches!(
                r.outcome,
                SourceOutcome::SqlSession { revision: 0, .. }
            )),
            other => panic!("nonempty archive blocked new Source operation: {other:?}"),
        }
        assert!(db
            .read(
                Family::Auxiliary,
                &state::receipt_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE, &new_op).unwrap()
            )
            .unwrap()
            .is_some());
        assert_eq!(archive_root(&db).0.count, 1);
        // Missing archive proof on a replayed archived operation is unavailable,
        // never a new operation or reissued receipt.
        let replay_without_proof = source_command(
            &db,
            &e,
            &source,
            activation,
            issuer_cert,
            SourceIntent::SqlSession(early_open.clone()),
            early_op.clone(),
            31,
            100,
            None,
        );
        assert!(matches!(
            apply_cmd(&sm, &mut e, replay_without_proof).await,
            TypedResponse::ArchiveUnavailable { .. }
        ));
        assert!(db.read(Family::Auxiliary, &early_key).unwrap().is_none());
        drop(sm);
        drop(db);
    })
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_source_receipt_archive_retirement_and_exact_historical_lookup() {
    let future = body();
    assert!(std::mem::size_of_val(&future) <= 64);
    future.await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incomplete_signed_page_preserves_import_and_accepts_corrected_original() {
    let fixture = Fixture::new();
    // The fixture submits an incomplete signed page, checks rejection and
    // reuses its operation id for the complete page before sealing the scope.
    let (db, _sm, _execution) = fixture.qualified(SourceFixture::IncompletePage).await;
    assert_eq!(
        source_route(&db).0.scope_id,
        SECURITY_SOURCE_PUBLICATION_SCOPE
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn imported_admission_without_freeze_receipt_cannot_reserve_journal() {
    use crate::replica::execution::tests::journal_fixture_command;
    use meta_protocol::{
        execution::owner::{budget_key, ExecutionAction, ExecutionOwnerOutcome},
        journal::acceptance::{query_acceptance_key, query_idempotency_key, QueryJournalDraft},
        journal::command::QueryJournalIntent,
        journal::provider::{query_journal_provider_key, QueryJournalProviderAuthority},
        root::directory::EXECUTION_OWNER_SCOPE,
        source::publication::DdlExecutionOwner,
        source::query::{
            admission_key, plan_freeze, FreezeQueryIntent, OriginalQueryAdmission, QueryOrigin,
        },
    };

    const QUERY: &str = "imported-ordinary-query";
    fn original() -> FreezeQueryIntent {
        FreezeQueryIntent {
            actor: SessionActor {
                owner: SqlOwner {
                    tenant: "tenant-a".into(),
                    principal: "alice".into(),
                },
                issuer_certificate_sha256: [61; 32],
                enrollment_revision: 1,
            },
            query_operation_id: QUERY.as_bytes().to_vec(),
            origin: QueryOrigin::Ordinary,
            raw_request_fingerprint: [25; 32],
            effective_properties: SqlProperties(Vec::new()),
        }
    }
    fn imported() -> OriginalQueryAdmission {
        plan_freeze(&original(), None, t(3), t(60)).unwrap()
    }

    // A genuine signed bootstrap imports the row, but never issues a FreezeQuery receipt.
    let fixture = Fixture::new();
    let (db, sm, mut execution) = fixture
        .qualified(SourceFixture::ImportedAdmission(imported))
        .await;
    let g = generation(&db);
    let key = admission_key(g, QUERY.as_bytes()).unwrap();
    let raw = value(&db, Family::State, &key);
    let (_, admission) = OriginalQueryAdmission::decode(&raw).unwrap();
    assert_eq!(admission, imported());
    admission.require_live(t(4)).unwrap();
    let freeze_key = state::receipt_key(
        g,
        SECURITY_SOURCE_PUBLICATION_SCOPE,
        &original().shared_operation_id().unwrap(),
    )
    .unwrap();
    assert!(db.read(Family::Auxiliary, &freeze_key).unwrap().is_none());

    let acquired = execution
        .operation(
            &db,
            &sm,
            b"acquire-imported",
            QUERY,
            ExecutionAction::AcquireTenant {
                tenant_id: admission.owner.tenant.clone(),
                max_concurrent_queries: 32,
                lease_millis: 20_000,
            },
            4,
            30,
        )
        .await;
    let TypedResponse::ExecutionOwner(receipt) = acquired else {
        panic!("expected an actual tenant grant: {acquired:?}")
    };
    let ExecutionOwnerOutcome::Anchor { anchor, .. } = receipt.outcome else {
        panic!("missing original grant")
    };
    let (_, authority) = QueryJournalProviderAuthority::decode(&value(
        &db,
        Family::State,
        &query_journal_provider_key(g).unwrap(),
    ))
    .unwrap();
    let policy = authority.policy;
    let event = [26; 16];
    let content = [27; 32];
    let hex = |raw: &[u8]| raw.iter().map(|b| format!("{b:02x}")).collect::<String>();
    let target = ImmutableObjectTarget {
        provider: policy.provider,
        scope_sha256: policy.scope_sha256,
        object_key: format!(
            "{}/{}/{}/{}.json",
            policy.key_prefix,
            hex(&sha(QUERY.as_bytes())),
            hex(&event),
            hex(&content)
        ),
        size_bytes: 42,
        content_sha256: content,
    };
    policy.require_target(QUERY, event, &target).unwrap();
    let draft = QueryJournalDraft {
        owner: DdlExecutionOwner {
            execution_id: anchor.execution_id,
            owner_id: anchor.owner_id,
            owner_incarnation: anchor.owner_incarnation,
            fence: anchor.fencing_token,
            coordinator_certificate_sha256: execution.certificate,
            coordinator_enrollment_revision: execution.enrollment_revision,
        },
        subject: admission.owner.clone(),
        idempotency_key_sha256: [28; 32],
        request_fingerprint: admission.scoped_request_fingerprint,
        sql_admission_sha256: admission.commitment().unwrap(),
        assignment_statement_sha256: None,
        explicit_key: true,
        retention_ms: 3000,
        event_id: event,
        timestamp_ms: 4000,
        acceptance_sha256: [29; 32],
        target,
    };
    let cmd = journal_fixture_command(&db, &execution, QueryJournalIntent::Reserve(draft), 4, 10);
    cmd.validate().unwrap();
    let selected = meta_state_machine::source::qualify_query_journal_transport(
        &db.read_view().unwrap(),
        g,
        PersistedLogId::decode(&value(&db, Family::HardState, state::LAST_APPLIED_KEY)).unwrap(),
        &cmd,
        meta_protocol::storage::PersistedStoredMembership::decode(
            &value(&db, Family::HardState, state::APPLIED_MEMBERSHIP_KEY),
            fixture.entry.membership,
        )
        .unwrap(),
        fixture.apply,
        &fixture.crypto,
        cmd.absolute_deadline,
    )
    .unwrap();
    let journal_receipt = state::receipt_key(g, EXECUTION_OWNER_SCOPE, &cmd.operation_id).unwrap();
    let budgets = || {
        (
            value(&db, Family::State, &budget_key(g).unwrap()),
            value(
                &db,
                Family::State,
                &state::receipt_budget_key(g, EXECUTION_OWNER_SCOPE).unwrap(),
            ),
        )
    };
    let before = budgets();
    let response = apply_cmd(&sm, &mut execution, TypedCommand::QueryJournal(cmd)).await;
    assert!(
        matches!(response, TypedResponse::ArchiveUnavailable { .. }),
        "{response:?}"
    );
    assert_eq!(selected, None);
    assert_eq!(budgets(), before);
    assert_eq!(value(&db, Family::State, &key), raw);
    let primary = query_acceptance_key(g, QUERY).unwrap();
    assert!(db.read(Family::State, &primary).unwrap().is_none());
    let index = query_idempotency_key(g, "alice", [28; 32]).unwrap();
    for k in [freeze_key, journal_receipt, index] {
        assert!(db.read(Family::Auxiliary, &k).unwrap().is_none());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_open_charges_three_new_records_or_rejects_without_a_partial_write() {
    use meta_protocol::source::{
        budget::{source_domain_budget_key, SourceDomainBudget},
        publication::SourceAuthorityRejection,
    };
    for limit in [64, 65] {
        let fixture = Fixture::new();
        let (db, sm, mut execution) = fixture
            .qualified(SourceFixture::SessionDomainLimit(limit))
            .await;
        let g = generation(&db);
        let (scope, activation) = source_route(&db);
        let cert = [61; 32];
        let issuer = enroll_fixture_role(
            &sm,
            &mut execution,
            &scope,
            RootActorRole::AuthenticationIssuer,
            cert,
            "session-capacity-issuer",
        )
        .await;
        let owner = SqlOwner {
            tenant: "tenant-a".into(),
            principal: "alice".into(),
        };
        let session = [31; 16];
        let key = [32; 32];
        let op = sql::open_receipt_operation_id(&owner, key).unwrap();
        let command = |e: &QualifiedExecutionFixture, candidate: [u8; 16]| {
            source_command(
                &db,
                e,
                &scope,
                activation,
                cert,
                SourceIntent::SqlSession(session_open(&owner, cert, issuer, candidate, key, 1000)),
                op.clone(),
                4,
                20,
                Some(empty_evidence(&db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
            )
        };
        let domain_key = source_domain_budget_key(g).unwrap();
        let domain = || {
            SourceDomainBudget::decode(&value(&db, Family::State, &domain_key))
                .unwrap()
                .1
        };
        let tracked = [
            (Family::State, state::clock_key(g, &scope.scope_id).unwrap()),
            (Family::State, domain_key.clone()),
            (
                Family::State,
                state::receipt_budget_key(g, &scope.scope_id).unwrap(),
            ),
            (Family::State, sql::sql_head_key(g, session).unwrap()),
            (Family::State, sql::sql_revision_key(g, session, 0).unwrap()),
            (
                Family::State,
                sql::sql_open_index_key(g, &owner, &key).unwrap(),
            ),
            (
                Family::State,
                sql::sql_tenant_roster_key(g, &owner.tenant).unwrap(),
            ),
            (
                Family::Auxiliary,
                state::receipt_key(g, &scope.scope_id, &op).unwrap(),
            ),
        ];
        let rows = || {
            let view = db.read_view().unwrap();
            tracked
                .iter()
                .map(|(family, key)| view.read(*family, key).unwrap())
                .collect::<Vec<_>>()
        };
        let before = rows();
        assert_eq!((domain().used_records, domain().max_records), (62, limit));
        assert!(budget(&db).used_count < budget(&db).max_count);
        let attempt = command(&execution, session);
        let reply = apply_cmd(&sm, &mut execution, attempt).await;
        if limit == 64 {
            assert!(
                matches!(
                    reply,
                    TypedResponse::SourceAuthorityRejected {
                        reason: SourceAuthorityRejection::Capacity,
                        ..
                    }
                ),
                "{reply:?}"
            );
            assert_eq!(rows(), before);
        } else {
            assert!(
                matches!(reply,TypedResponse::SourceAuthority(ref original)
                if matches!(original.outcome,SourceOutcome::SqlSession{session_id,revision:0,..} if session_id==session)),
                "{reply:?}"
            );
            assert_eq!(domain().used_records, 65);
            assert!(rows().iter().all(Option::is_some));
        }
        let committed = rows();
        let replay = command(&execution, [33; 16]);
        let again = apply_cmd(&sm, &mut execution, replay).await;
        if limit == 64 {
            assert!(
                matches!(
                    again,
                    TypedResponse::SourceAuthorityRejected {
                        reason: SourceAuthorityRejection::Capacity,
                        ..
                    }
                ),
                "{again:?}"
            );
        } else {
            assert_eq!(again, reply);
        }
        assert_eq!(rows(), committed);
        assert!(db
            .read_view()
            .unwrap()
            .read(Family::State, &sql::sql_head_key(g, [33; 16]).unwrap())
            .unwrap()
            .is_none());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_receipt_limit_rejects_atomically_and_allows_next_entry() {
    use meta_protocol::source::{
        budget::source_domain_budget_key, publication::SourceAuthorityRejection,
    };
    let fixture = Fixture::new();
    let (db, sm, mut execution) = fixture.qualified(SourceFixture::ReceiptLimit(256)).await;
    let g = generation(&db);
    let (scope, activation) = source_route(&db);
    let cert = [61; 32];
    let issuer = enroll_fixture_role(
        &sm,
        &mut execution,
        &scope,
        RootActorRole::AuthenticationIssuer,
        cert,
        "source-limited-issuer",
    )
    .await;
    let owner = SqlOwner {
        tenant: "tenant-a".into(),
        principal: "alice".into(),
    };
    let session = [31; 16];
    let key = [32; 32];
    let open = session_open(&owner, cert, issuer, session, key, 1000);
    let mut large = open.clone();
    let SqlSessionMutation::Open { properties, .. } = &mut large.mutation else {
        panic!("open intent")
    };
    *properties = SqlProperties(vec![sql::SqlProperty::Catalog("x".repeat(200))]);
    let op = large.shared_operation_id().unwrap();
    let command = |execution: &QualifiedExecutionFixture, intent: SqlSessionIntent| {
        source_command(
            &db,
            execution,
            &scope,
            activation,
            cert,
            SourceIntent::SqlSession(intent),
            op.clone(),
            4,
            20,
            Some(empty_evidence(&db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
        )
    };
    let tracked = [
        (Family::State, state::clock_key(g, &scope.scope_id).unwrap()),
        (Family::State, source_domain_budget_key(g).unwrap()),
        (
            Family::State,
            state::receipt_budget_key(g, &scope.scope_id).unwrap(),
        ),
        (Family::State, sql::sql_head_key(g, session).unwrap()),
        (Family::State, sql::sql_revision_key(g, session, 0).unwrap()),
        (
            Family::State,
            sql::sql_open_index_key(g, &owner, &key).unwrap(),
        ),
        (
            Family::State,
            sql::sql_tenant_roster_key(g, &owner.tenant).unwrap(),
        ),
        (
            Family::Auxiliary,
            state::receipt_key(g, &scope.scope_id, &op).unwrap(),
        ),
    ];
    let rows = || {
        let view = db.read_view().unwrap();
        tracked
            .iter()
            .map(|(family, key)| view.read(*family, key).unwrap())
            .collect::<Vec<_>>()
    };
    let before = rows();
    let revision = execution.root.next_index;
    let over = command(&execution, large);
    let response = apply_cmd(&sm, &mut execution, over).await;
    assert!(
        matches!(response, TypedResponse::SourceAuthorityRejected {
        applied_revision, reason: SourceAuthorityRejection::Capacity, ref operation_id, ..
    } if applied_revision == revision && operation_id == &op),
        "{response:?}"
    );
    assert_eq!(before, rows());
    assert_eq!(
        PersistedLogId::decode(&value(&db, Family::HardState, state::LAST_APPLIED_KEY))
            .unwrap()
            .index,
        revision
    );
    assert_eq!(budget(&db).max_receipt_payload, 256);
    let within = command(&execution, open);
    let result = apply_cmd(&sm, &mut execution, within.clone()).await;
    assert!(
        matches!(result, TypedResponse::SourceAuthority(_)),
        "{result:?}"
    );
    let admitted = rows();
    assert_ne!(before, admitted);
    assert_eq!(apply_cmd(&sm, &mut execution, within).await, result);
    assert_eq!(rows(), admitted);
}

#[tokio::test]
async fn committed_close_has_a_distinct_owner_bound_read_without_a_second_write() {
    use meta_state_machine::source::{read_source_sql_session, SourceSqlSessionRead};
    use sql::{SqlSessionReadIntent, SqlSessionReadPurpose};
    let f = Fixture::new();
    let (db, sm, mut e) = f.qualified(SourceFixture::Standard).await;
    let g = generation(&db);
    let (source, activation) = source_route(&db);
    let cert = [61; 32];
    let issuer = enroll_fixture_role(
        &sm,
        &mut e,
        &source,
        RootActorRole::AuthenticationIssuer,
        cert,
        "close-confirmation",
    )
    .await;
    let owner = SqlOwner {
        tenant: "tenant-a".into(),
        principal: "alice".into(),
    };
    let id = [31; 16];
    let open = session_open(&owner, cert, issuer, id, [32; 32], 60_000);
    let close = SqlSessionIntent {
        actor: open.actor.clone(),
        mutation: SqlSessionMutation::Close { session_id: id },
    };
    let command = |e: &QualifiedExecutionFixture, intent: SqlSessionIntent, now| {
        let op = intent.shared_operation_id().unwrap();
        source_command(
            &db,
            e,
            &source,
            activation,
            cert,
            SourceIntent::SqlSession(intent),
            op,
            now,
            40,
            Some(empty_evidence(&db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
        )
    };
    let open = command(&e, open, 4);
    assert!(matches!(
        apply_cmd(&sm, &mut e, open).await,
        TypedResponse::SourceAuthority(_)
    ));
    let read = |e: &QualifiedExecutionFixture, purpose, owner, now| {
        let transport = transport_for(&db, e, RootActorRole::AuthenticationIssuer, &source, cert);
        let applied =
            PersistedLogId::decode(&value(&db, Family::HardState, state::LAST_APPLIED_KEY))
                .unwrap();
        let membership = meta_protocol::storage::PersistedStoredMembership::decode(
            &value(&db, Family::HardState, state::APPLIED_MEMBERSHIP_KEY),
            f.entry.membership,
        )
        .unwrap();
        read_source_sql_session(
            &db.read_view().unwrap(),
            g,
            applied,
            &source,
            &SqlSessionReadIntent {
                owner,
                session_id: id,
                purpose,
            },
            &transport,
            t(now),
            membership,
            f.apply,
            &f.crypto,
            None,
        )
        .unwrap()
    };
    let closed = SqlSessionReadPurpose::ClosedHead;
    assert!(matches!(
        read(&e, closed.clone(), owner.clone(), 5),
        SourceSqlSessionRead::Unavailable
    ));
    let command = command(&e, close, 6);
    let TypedResponse::SourceAuthority(receipt) = apply_cmd(&sm, &mut e, command).await else {
        panic!("close must commit");
    };
    assert!(matches!(
        receipt.outcome,
        SourceOutcome::SqlSession { closed: true, .. }
    ));
    let applied = value(&db, Family::HardState, state::LAST_APPLIED_KEY);
    let SourceSqlSessionRead::Observed(head) = read(&e, closed.clone(), owner.clone(), 7) else {
        panic!("committed close must be observable by its owner");
    };
    assert_eq!(head.row_revision, receipt.applied_revision);
    assert_eq!(head.session_id, id);
    assert_eq!(head.revision, 0);
    assert!(matches!(
        read(&e, SqlSessionReadPurpose::ActiveHead, owner.clone(), 7),
        SourceSqlSessionRead::Unavailable
    ));
    let mut foreign = owner;
    foreign.principal = "other".into();
    assert!(matches!(
        read(&e, closed, foreign, 7),
        SourceSqlSessionRead::Unavailable
    ));
    assert_eq!(
        applied,
        value(&db, Family::HardState, state::LAST_APPLIED_KEY)
    );
    db.check_healthy().unwrap();
}

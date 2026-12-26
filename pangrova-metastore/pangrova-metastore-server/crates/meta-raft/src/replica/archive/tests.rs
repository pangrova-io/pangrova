//! Original two archive positive qualification scenarios on genuine selected
//! Stage14/16 and the sole authenticated ExecutionOwner receipt. Current
//! maintenance must produce a later proven physical floor before these
//! positives can pass. No seeding ordinary anchors or fabricated fence.
mod scope;
use crate::replica::execution::tests::{
    fixture_sign, qualify_execution_domain, QualifiedExecutionFixture,
};
use crate::replica::root::recovery::tests as root;
use crate::replica::{physical_identity, ApplyLimits, RaftReplica, SnapshotRuntimeLimits};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute, TypedCommand, TypedResponse},
    execution::owner::{
        ExecutionAction, ExecutionOwnerCommand, ExecutionOwnerIntent, ExecutionOwnerOutcome,
    },
    index::pages::{OriginalIndexReader, PathReadLimits, MAX_PAGE_BYTES},
    object::{ImmutableObjectRef, ImmutableObjectTarget},
    receipt::archive::{
        backup::proof::VerifiedBackupCoverage,
        control::{ArchiveAction, ArchiveControlCommand, ArchiveControlOutcome},
        index::{prepare_page, read_path},
        retention::{ArchiveAdmissionEvidence, ArchiveAdmissionProof, ArchiveRetentionPolicy},
        safety::{ArchiveSafetyBarrier, FixedRetentionEvidence},
        transfer::{
            ArchiveActor, ArchiveAuthority, ArchiveTransferState, ProviderAdmission,
            ProviderDispatch, ProviderIdentity, SlotKind, SlotPhase,
        },
        ArchiveLeaf, ArchiveLimits, ArchiveRoot, ReceiptKind,
    },
    root::directory::{
        self, RootActorEnrollment, RootActorProcess, RootActorRole, EXECUTION_OWNER_SCOPE,
        ROOT_DIRECTORY_SCOPE,
    },
    root::emergency::{PreviousRootAnchor, RootEmergencyCommand, RootEmergencyIntent},
    root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
    scope::recovery::release::{scope_recovery_qualified_key, ScopeRecoveryQualified},
    scope::recovery::slots::ScopedArchiveAuthority,
    snapshot::role::{
        AdminOutcome, RoleAction, RoleIntent, ScopedAdminRoleCommand, INSTALL, RETENTION,
    },
    snapshot::SnapshotLimits,
    state::{self, AnchorState, GroupPlacementIdentity, OwnerIndex, ReceiptBudget},
    storage::entry::EntryLimits,
    storage::CodecError,
    storage::{MembershipLimits, PersistedLogId},
};
use meta_storage::{BatchLimits, Family, GroupDb, GroupDirectory};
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
fn scope() -> &'static [u8] {
    EXECUTION_OWNER_SCOPE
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
            "meta-archive-positive-{}-{}",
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
                cluster_incarnation: b"actual-archive-positive".to_vec(),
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
            let execution = qualify_execution_domain(
                &db,
                &mut sm,
                &self.place,
                root,
                self.entry.membership,
                self.snapshot,
                self.apply,
                &self.crypto,
            )
            .await;
            (db, sm, execution)
        })
    }
    async fn reopen(&self) -> (GroupDb, RaftReplica) {
        let db = GroupDb::open_existing(
            &self.dir,
            &physical_identity(&self.place).unwrap(),
            self.batch,
        )
        .unwrap();
        let sm = RaftReplica::claim(
            db.clone(),
            self.batch,
            self.entry,
            self.apply,
            self.snapshot,
            self.runtime,
            Arc::new(tokio::sync::Semaphore::new(2)),
            &self.place,
            self.crypto.clone(),
        )
        .await
        .unwrap();
        (db, sm)
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.path).unwrap();
    }
}
async fn apply(
    sm: &RaftReplica,
    e: &mut QualifiedExecutionFixture,
    c: TypedCommand,
) -> TypedResponse {
    let r = root::apply_replicated(&[sm], &mut Vec::new(), e.root.next_index, c).await;
    e.root.next_index += 1;
    r
}
fn budget(db: &GroupDb) -> ReceiptBudget {
    ReceiptBudget::decode(&value(
        db,
        Family::State,
        &state::receipt_budget_key(generation(db), scope()).unwrap(),
    ))
    .unwrap()
    .1
}
// The actual signed QueryJournal provider qualification now produces one
// original shared execution-scope receipt before the archive workload.
// Verify its selected origin independently, not an unexplained count offset.
struct OriginalJournalQualifier {
    key: Vec<u8>,
    raw: Vec<u8>,
}
impl OriginalJournalQualifier {
    fn selected(
        db: &GroupDb,
        e: &QualifiedExecutionFixture,
        crypto: &rustls::crypto::CryptoProvider,
    ) -> Self {
        use meta_protocol::{
            journal::command::{QueryJournalCommand, QueryJournalIntent, QueryJournalOutcome},
            journal::provider::{query_journal_provider_key, QueryJournalProviderAuthority},
        };
        let g = generation(db);
        let q = ScopeRecoveryQualified::decode(&value(
            db,
            Family::State,
            &scope_recovery_qualified_key(g, scope()).unwrap(),
        ))
        .unwrap();
        assert_eq!(q.route, e.route);
        let (pr, policy) = QueryJournalProviderAuthority::decode(&value(
            db,
            Family::State,
            &query_journal_provider_key(g).unwrap(),
        ))
        .unwrap();
        let acceptance = policy.verify_selected(crypto).unwrap();
        let (ar, admin) = RootActorEnrollment::decode(&value(
            db,
            Family::State,
            &directory::actor_enrollment_key(g, [7; 32]).unwrap(),
        ))
        .unwrap();
        assert_eq!(ar, 1);
        assert_eq!(admin.role, RootActorRole::Administrator);
        assert!(admin.active);
        assert_eq!(admin.certificate_sha256, [7; 32]);
        let expected_process = RootActorProcess::for_actor(&admin).unwrap();
        let (process_revision, process) =
            RootActorProcess::decode(&value(db, Family::State, &expected_process.key(g).unwrap()))
                .unwrap();
        assert_eq!(process_revision, ar);
        assert_eq!(process, expected_process);
        let intent = QueryJournalIntent::QualifyProvider {
            scope_policy_sha256: policy.scope_policy_sha256,
            created: q.created,
            administrator_certificate: admin.certificate_sha256,
            administrator_revision: ar,
            evidence: policy.evidence.unwrap(),
        };
        let operation = intent.operation_id().unwrap();
        let key = state::receipt_key(g, scope(), &operation).unwrap();
        assert_eq!(db.read(Family::State, &key).unwrap(), None);
        let raw = value(db, Family::Auxiliary, &key);
        let b = budget(db);
        let receipt = state::decode_operation_receipt(
            &raw,
            b.max_receipt_payload as usize,
            b.max_roster_anchors as usize,
        )
        .unwrap();
        let state::OperationReceipt::QueryJournal(ref r) = receipt else {
            panic!("actual original qualifier receipt has wrong kind")
        };
        assert_eq!(r.operation_id, operation);
        assert_eq!(r.absolute_deadline, t(200));
        assert_eq!(
            r.intent_sha256,
            QueryJournalCommand::intent_digest(&intent, r.absolute_deadline).unwrap()
        );
        assert_eq!(
            r.outcome,
            QueryJournalOutcome::Qualified {
                policy_sha256: policy.scope_policy_sha256,
                acceptance_sha256: acceptance
            }
        );
        assert_eq!(r.applied_revision, pr);
        assert!(q.created.index < pr && pr < q.activated.index && ar < pr);
        assert_eq!(receipt.encode(b.max_receipt_payload as usize).unwrap(), raw);
        let out = Self { key, raw };
        out.require_budget(db, &[]);
        out
    }
    fn require_budget(&self, db: &GroupDb, operations: &[&[u8]]) {
        let g = generation(db);
        let b = budget(db);
        let max = b.max_receipt_payload as usize;
        let roster = b.max_roster_anchors as usize;
        assert_eq!(value(db, Family::Auxiliary, &self.key), self.raw);
        let qualifier = state::decode_operation_receipt(&self.raw, max, roster).unwrap();
        let charge = |key: &[u8], raw: &[u8], receipt: &state::OperationReceipt| {
            let encoded = state::operation_receipt_storage_bytes(scope(), receipt, max).unwrap();
            assert_eq!(encoded, (key.len() + raw.len()) as u64);
            encoded
        };
        let mut bytes = charge(&self.key, &self.raw, &qualifier);
        for op in operations {
            let key = state::receipt_key(g, scope(), op).unwrap();
            let raw = value(db, Family::Auxiliary, &key);
            let receipt = state::decode_operation_receipt(&raw, max, roster).unwrap();
            assert!(matches!(
                &receipt,
                state::OperationReceipt::ExecutionOwner(_)
            ));
            assert_eq!(receipt.operation_id().unwrap(), *op);
            bytes = bytes.checked_add(charge(&key, &raw, &receipt)).unwrap();
        }
        assert_eq!(b.used_count, 1 + operations.len() as u64);
        assert_eq!(b.used_bytes, bytes);
        assert_eq!((b.reserved_count, b.reserved_bytes), (0, 0));
    }
}
fn archive_policy(db: &GroupDb) -> (ArchiveRetentionPolicy, Vec<u8>) {
    let b = value(
        db,
        Family::State,
        &state::archive_retention_key(generation(db), scope()).unwrap(),
    );
    (ArchiveRetentionPolicy::decode(&b).unwrap().1, b)
}
fn archive_root(db: &GroupDb) -> (ArchiveRoot, ArchiveLimits) {
    let limits = archive_policy(db).0.limits(&budget(db)).unwrap();
    let root = ArchiveRoot::decode(
        &value(
            db,
            Family::State,
            &state::archive_root_key(generation(db), scope()).unwrap(),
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
            &state::archive_transfer_key(generation(db), scope()).unwrap(),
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
fn denied(reply: TypedResponse) {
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
    e: &mut QualifiedExecutionFixture,
    who: ArchiveActor,
    credential: [u8; 32],
    old: Option<[u8; 32]>,
    at: i64,
) -> ArchiveAuthority {
    let g = generation(db);
    let q = ScopeRecoveryQualified::decode(&value(
        db,
        Family::State,
        &scope_recovery_qualified_key(g, scope()).unwrap(),
    ))
    .unwrap();
    let current = directory::ScopeRoute::decode(&value(
        db,
        Family::State,
        &directory::scope_key(g, scope()).unwrap(),
    ))
    .unwrap();
    let (policy, raw) = archive_policy(db);
    let prior = crate::codec::log_from_library(&sm.applied_state().await.unwrap().0.unwrap());
    let witness =
        ScopedArchiveAuthority::from_selected(&q, &current, &policy, &budget(db), prior).unwrap();
    let c = ScopedAdminRoleCommand::new(
        RoleIntent {
            route: e.route.clone(),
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
    let reply = apply(sm, e, TypedCommand::SnapshotArchiveAdminRole(c)).await;
    let TypedResponse::SnapshotAdmin {
        outcome: AdminOutcome::Updated { record_sha256, .. },
        ..
    } = reply
    else {
        panic!("actual scoped archive role {reply:?}")
    };
    ArchiveAuthority {
        actor: who,
        credential_sha256: credential,
        scoped_role_sha256: record_sha256,
    }
}
fn renew(
    e: &QualifiedExecutionFixture,
    op: &[u8],
    at: i64,
    deadline: i64,
    evidence: Option<ArchiveAdmissionEvidence>,
) -> TypedCommand {
    let intent = ExecutionOwnerIntent {
        operation_id: op.to_vec(),
        execution_id: String::new(),
        owner: e.coordinator.clone(),
        absolute_deadline: t(deadline),
        action: ExecutionAction::RenewOwned {
            lease_millis: 60_000,
        },
    };
    TypedCommand::ExecutionOwner(
        ExecutionOwnerCommand::from_intent(
            &intent,
            e.route.clone(),
            e.certificate,
            e.enrollment_revision,
            t(at),
            1,
            evidence,
        )
        .unwrap(),
    )
}
/// Require the actual current physical recovery floor and selected original
/// backup manifest to cover the new state. Current Stage16 only has the older
/// capture; the real FloorAdvance must qualify a later one, not forge a seal.
async fn current_backup(
    f: &Fixture,
    db: &GroupDb,
    sm: &mut RaftReplica,
    e: &mut QualifiedExecutionFixture,
    minimum: PersistedLogId,
    now: i64,
    role_expiry: i64,
    known: &[(ImmutableObjectRef, Vec<u8>, FixedRetentionEvidence)],
) -> VerifiedBackupCoverage {
    let before = meta_protocol::group::floor::GroupRecoveryFloor::decode(&value(
        db,
        Family::State,
        &meta_protocol::group::floor::group_recovery_floor_key(generation(db)).unwrap(),
    ))
    .unwrap();
    let backup = root::qualify_floor_advance_fixture(
        db,
        sm,
        &f.place,
        f.entry.membership,
        f.snapshot,
        &mut e.root,
        t(now),
        t(200),
        t(300),
        t(role_expiry),
        known,
    )
    .await;
    let latest = crate::codec::log_from_library(&sm.applied_state().await.unwrap().0.unwrap());
    let floor = meta_protocol::group::floor::GroupRecoveryFloor::decode(&value(
        db,
        Family::State,
        &meta_protocol::group::floor::group_recovery_floor_key(generation(db)).unwrap(),
    ))
    .unwrap();
    assert!(
        minimum.at_or_before(floor.floor())
            && floor.floor().at_or_before(latest)
            && floor.floor().index > before.floor().index
    );
    assert_eq!(floor.backup, backup);
    backup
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
#[inline(never)]
fn prepare(
    f: &Fixture,
) -> ::std::pin::Pin<
    Box<
        dyn ::std::future::Future<
                Output = (
                    GroupDb,
                    RaftReplica,
                    QualifiedExecutionFixture,
                    ArchiveAuthority,
                    Vec<u8>,
                    Vec<u8>,
                    ArchiveAdmissionEvidence,
                    OriginalJournalQualifier,
                ),
            > + Send
            + '_,
    >,
> {
    Box::pin(async move {
        let (db, mut sm, mut e) = f.qualified().await;
        let qualifier = OriginalJournalQualifier::selected(&db, &e, &f.crypto);
        let who = e.root.actor.actor.clone();
        let credential = e.root.actor.credential_sha256;
        let actor = scoped_role(&db, &mut sm, &mut e, who, credential, None, 5).await;
        let TypedResponse::ExecutionOwner(acquired) = e
            .operation(
                &db,
                &sm,
                b"acquire",
                "parent",
                ExecutionAction::AcquireFresh {
                    lease_millis: 60_000,
                },
                6,
                20,
            )
            .await
        else {
            panic!("actual nonempty acquire")
        };
        assert!(matches!(
            acquired.outcome,
            ExecutionOwnerOutcome::Anchor { .. }
        ));
        let evidence = crate::replica::execution::tests::empty_evidence(&db, scope());
        let c = renew(&e, b"old", 10, 20, Some(evidence.clone()));
        let TypedResponse::ExecutionOwner(r) = apply(&sm, &mut e, c).await else {
            panic!("actual bulk renew")
        };
        assert!(
            matches!(&r.outcome,ExecutionOwnerOutcome::RenewedOwned{anchors} if anchors.len()==1)
        );
        let original = state::receipt_key(generation(&db), scope(), b"old").unwrap();
        let raw = value(&db, Family::Auxiliary, &original);
        let acquired = value(
            &db,
            Family::Auxiliary,
            &state::receipt_key(generation(&db), scope(), b"acquire").unwrap(),
        );
        let c = renew(&e, b"never", 11, 50, None);
        assert!(matches!(
            apply(&sm, &mut e, c).await,
            TypedResponse::ArchiveUnavailable { .. }
        ));
        let c = renew(&e, b"later", 30, 80, Some(evidence.clone()));
        assert!(matches!(
            apply(&sm, &mut e, c).await,
            TypedResponse::ExecutionOwner(_)
        ));
        qualifier.require_budget(&db, &[b"acquire", b"old", b"later"]);
        assert!(db
            .read(
                Family::Auxiliary,
                &state::receipt_key(generation(&db), scope(), b"never").unwrap()
            )
            .unwrap()
            .is_none());
        let c = control(&db, &e.route, &actor, ArchiveAction::AdvanceWatermark, 30);
        denied(apply(&sm, &mut e, c).await);
        (db, sm, e, actor, raw, acquired, evidence, qualifier)
    })
}
/// The genuine selected provider enrollment and immutable START define
/// the only first durable admission. No fixture can skip ProviderAdmit.
async fn admit_original_slot(
    db: &GroupDb,
    sm: &RaftReplica,
    e: &mut QualifiedExecutionFixture,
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
    let (r, record) = RootActorEnrollment::decode(&raw).unwrap();
    let process = RootActorProcess::for_actor(&record).unwrap();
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
    // An invented admitted cut (even a structurally valid next ID) never
    // substitutes for the actual first selected CAS.
    let fake = ProviderAdmission {
        start_log: start,
        admitted_log: PersistedLogId {
            term: start.term,
            node_id: start.node_id,
            index: e.root.next_index,
        },
        provider: provider.clone(),
        claim_id,
    };
    let c = control(
        db,
        &e.route,
        actor,
        ArchiveAction::Acknowledge {
            sequence,
            kind,
            claim: fake,
            original: original.clone(),
        },
        at,
    );
    denied(apply(sm, e, c).await);
    let action = ArchiveAction::ProviderAdmit {
        sequence,
        kind,
        start_log: start,
        provider: provider.clone(),
        claim_id,
    };
    let c = control(db, &e.route, actor, action.clone(), at);
    updated(apply(sm, e, c).await);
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
        ProviderDispatch::ProviderAdmitted(claim.clone())
    );
    let before = value(
        db,
        Family::State,
        &state::archive_transfer_key(g, scope()).unwrap(),
    );
    let c = control(db, &e.route, actor, action, at);
    denied(apply(sm, e, c).await);
    assert_eq!(
        value(
            db,
            Family::State,
            &state::archive_transfer_key(g, scope()).unwrap()
        ),
        before
    );
    claim
}
async fn issue_and_start(
    f: &Fixture,
    db: &GroupDb,
    sm: &mut RaftReplica,
    e: &mut QualifiedExecutionFixture,
    actor: &ArchiveAuthority,
    raw: &[u8],
) -> (u64, ImmutableObjectRef, ProviderAdmission) {
    let minimum = crate::codec::log_from_library(&sm.applied_state().await.unwrap().0.unwrap());
    let backup = current_backup(f, db, sm, e, minimum, 30, 190, &[]).await;
    let c = control(
        db,
        &e.route,
        actor,
        ArchiveAction::IssueSafetyBarrier { backup },
        30,
    );
    updated(apply(sm, e, c).await);
    let c = control(db, &e.route, actor, ArchiveAction::AdvanceWatermark, 30);
    updated(apply(sm, e, c).await);
    let (policy, _) = archive_policy(db);
    assert_eq!(policy.safe_before, t(29));
    assert!(
        policy.safe_through_revision
            >= state::decode_operation_receipt(raw, 32768, 8)
                .unwrap()
                .applied_revision()
                .unwrap()
    );
    let reserved_target = target(db, SlotKind::Receipt, raw);
    let chunk = object(&reserved_target, "original-chunk-fixture-version");
    let sequence = transfer(db).highwater + 1;
    let c = control(
        db,
        &e.route,
        actor,
        ArchiveAction::Begin {
            operation_id: b"old".to_vec(),
            target: reserved_target,
        },
        30,
    );
    updated(apply(sm, e, c).await);
    let c = control(
        db,
        &e.route,
        actor,
        ArchiveAction::Start {
            sequence,
            kind: SlotKind::Receipt,
            absolute_deadline: t(85),
        },
        30,
    );
    updated(apply(sm, e, c).await);
    let c = control(
        db,
        &e.route,
        actor,
        ArchiveAction::Start {
            sequence,
            kind: SlotKind::Receipt,
            absolute_deadline: t(85),
        },
        30,
    );
    denied(apply(sm, e, c).await);
    assert_eq!(
        value(
            db,
            Family::Auxiliary,
            &state::receipt_key(generation(db), scope(), b"old").unwrap()
        ),
        raw
    );
    let claim =
        admit_original_slot(db, sm, e, actor, sequence, SlotKind::Receipt, 30, &chunk).await;
    (sequence, chunk, claim)
}
#[tokio::test]
async fn actual_archive_control_root_cas_and_hot_miss_fail_closed() {
    let scenario: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> =
        Box::pin(async move {
            let f = Fixture::new();
            let (db, mut sm, mut e, actor, raw, acquired, evidence, qualifier) = prepare(&f).await;
            let (sequence, chunk, claim) =
                issue_and_start(&f, &db, &mut sm, &mut e, &actor, &raw).await;
            let (root, l) = archive_root(&db);
            let c = control(
                &db,
                &e.route,
                &actor,
                ArchiveAction::Acknowledge {
                    sequence,
                    kind: SlotKind::Receipt,
                    claim: claim.clone(),
                    original: chunk.clone(),
                },
                30,
            );
            updated(apply(&sm, &mut e, c).await);
            let c = control(
                &db,
                &e.route,
                &actor,
                ArchiveAction::Confirm {
                    sequence,
                    kind: SlotKind::Receipt,
                    original: chunk.clone(),
                    observed_sha256: sha(&raw),
                    retention: fixed(&chunk, 30, l),
                },
                30,
            );
            // Same real selected applied cut, canonical self-consistent but too
            // short retention cannot consume the exact next phase reservation.
            // The genuine next fixture log is predicted only for this dry-run,
            // never written by the planner; actual Apply is independently checked.
            {
                let wrong = control(
                    &db,
                    &e.route,
                    &actor,
                    ArchiveAction::Confirm {
                        sequence,
                        kind: SlotKind::Receipt,
                        original: chunk.clone(),
                        observed_sha256: sha(&raw),
                        retention: FixedRetentionEvidence::from_provider_observation(
                            &chunk,
                            t(30),
                            t(40),
                            t(50),
                            l.max_object_bytes,
                        )
                        .unwrap(),
                    },
                    30,
                );
                let before = value(
                    &db,
                    Family::State,
                    &state::archive_transfer_key(generation(&db), scope()).unwrap(),
                );
                let applied =
                    PersistedLogId::decode(&value(&db, Family::HardState, state::LAST_APPLIED_KEY))
                        .unwrap();
                let next = crate::codec::log_from_library(
                    &crate::replica::snapshot::fixture::admin::id(e.root.next_index),
                );
                let view = db.read_view().unwrap();
                let check = || Ok(());
                for (command, expected) in [(&wrong, false), (&c, true)] {
                    let TypedCommand::ArchiveControl(command) = command else {
                        panic!("actual receipt control")
                    };
                    let mut batch = meta_storage::AtomicBatch::new(f.batch);
                    assert_eq!(
                        meta_state_machine::archive::preview_receipt_archive_control(
                            &view,
                            generation(&db),
                            applied,
                            next,
                            command,
                            &mut batch,
                            f.apply,
                            f.snapshot,
                            f.entry.max_command_bytes,
                            &check
                        )
                        .unwrap(),
                        expected
                    );
                }
                drop(view);
                assert_eq!(
                    value(
                        &db,
                        Family::State,
                        &state::archive_transfer_key(generation(&db), scope()).unwrap()
                    ),
                    before
                );
                assert_eq!(
                    PersistedLogId::decode(&value(&db, Family::HardState, state::LAST_APPLIED_KEY))
                        .unwrap(),
                    applied
                );
            }
            updated(apply(&sm, &mut e, c).await);
            let receipt = state::decode_operation_receipt(&raw, 32768, 8).unwrap();
            let leaf = ArchiveLeaf {
                scope_id: scope().to_vec(),
                operation_id: b"old".to_vec(),
                kind: ReceiptKind::ExecutionOwner,
                intent_sha256: receipt.intent_sha256().unwrap(),
                absolute_deadline: t(20),
                applied_revision: receipt.applied_revision().unwrap(),
                object: chunk,
                offset: 0,
                length: raw.len() as u64,
                receipt_sha256: sha(&raw),
            };
            let path = read_path(
                &root,
                &transfer(&db),
                scope(),
                b"old",
                &mut Empty,
                l,
                PathReadLimits {
                    max_page_reads: 1,
                    max_total_bytes: MAX_PAGE_BYTES as u64,
                },
            )
            .unwrap();
            let page = prepare_page(&root, &path, &leaf, l).unwrap();
            let it = target(&db, SlotKind::Index, &page);
            let index = object(&it, "original-index-fixture-version");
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
                let c = control(&db, &e.route, &actor, action, 30);
                updated(apply(&sm, &mut e, c).await);
            }
            let index_claim = admit_original_slot(
                &db,
                &sm,
                &mut e,
                &actor,
                sequence,
                SlotKind::Index,
                30,
                &index,
            )
            .await;
            let c = control(
                &db,
                &e.route,
                &actor,
                ArchiveAction::Acknowledge {
                    sequence,
                    kind: SlotKind::Index,
                    claim: index_claim,
                    original: index.clone(),
                },
                30,
            );
            updated(apply(&sm, &mut e, c).await);
            let c = control(&db, &e.route, &actor, retire(), 30);
            denied(apply(&sm, &mut e, c).await);
            let hot = state::receipt_key(generation(&db), scope(), b"old").unwrap();
            assert_eq!(value(&db, Family::Auxiliary, &hot), raw);
            let c = control(
                &db,
                &e.route,
                &actor,
                ArchiveAction::Confirm {
                    sequence,
                    kind: SlotKind::Index,
                    original: index.clone(),
                    observed_sha256: sha(&page),
                    retention: fixed(&index, 30, l),
                },
                30,
            );
            updated(apply(&sm, &mut e, c).await);
            let before = budget(&db);
            let c = control(&db, &e.route, &actor, retire(), 30);
            assert!(matches!(
                apply(&sm, &mut e, c).await,
                TypedResponse::ArchiveControl {
                    outcome: ArchiveControlOutcome::Retired { .. },
                    ..
                }
            ));
            assert_eq!(db.read(Family::Auxiliary, &hot).unwrap(), None);
            let after = budget(&db);
            assert_eq!(after.used_count, before.used_count - 1);
            qualifier.require_budget(&db, &[b"acquire", b"later"]);
            assert_eq!(
                after.used_bytes,
                before.used_bytes - (hot.len() + raw.len()) as u64
            );
            assert_eq!(
                value(
                    &db,
                    Family::Auxiliary,
                    &state::receipt_key(generation(&db), scope(), b"acquire").unwrap()
                ),
                acquired
            );
            let (root, l) = archive_root(&db);
            assert_eq!(root.count, 1);
            let transferred = transfer(&db);
            assert!(transferred.active.is_idle());
            assert_eq!(transferred.highwater, sequence);
            let c = renew(&e, b"next", 31, 40, Some(evidence));
            assert!(matches!(
                apply(&sm, &mut e, c).await,
                TypedResponse::ArchiveUnavailable { .. }
            ));
            let mut reader = Page(index, page);
            let path = read_path(
                &root,
                &transferred,
                scope(),
                b"old",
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
                    membership: path.proof().unwrap(),
                    archived_receipt_bytes: Some(raw.clone()),
                },
                l,
            )
            .unwrap();
            let view = db.read_view().unwrap();
            let recovered = meta_state_machine::archive::decide_selected(
                &view,
                generation(&db),
                e.root.next_index - 1,
                meta_state_machine::archive::OperationIdentity {
                    scope: scope(),
                    operation: b"old",
                    kind: ReceiptKind::ExecutionOwner,
                    intent_sha256: receipt.intent_sha256().unwrap(),
                },
                Some(&archived),
                None,
            )
            .unwrap();
            assert_eq!(
                recovered,
                meta_protocol::receipt::archive::retention::AdmissionDecision::ExactReplay(receipt)
            );
            drop(view);
            let path = read_path(
                &root,
                &transferred,
                scope(),
                b"next",
                &mut reader,
                l,
                PathReadLimits {
                    max_page_reads: 2,
                    max_total_bytes: MAX_PAGE_BYTES as u64,
                },
            )
            .unwrap();
            let absent = ArchiveAdmissionEvidence::from_proof(
                &ArchiveAdmissionProof {
                    membership: path.proof().unwrap(),
                    archived_receipt_bytes: None,
                },
                l,
            )
            .unwrap();
            let c = renew(&e, b"next", 31, 40, Some(absent));
            assert!(matches!(
                apply(&sm, &mut e, c).await,
                TypedResponse::ExecutionOwner(_)
            ));
            qualifier.require_budget(&db, &[b"acquire", b"later", b"next"]);
            // Controlled original immutable provider observations only: actual state,
            // exact current provider identity, one admitted dispatch claim, and distinct
            // read-only reconciliation are independently checked by production Apply.
            let coverage = qualify_coverage_extension(
                &f,
                &db,
                &mut sm,
                &mut e,
                &reader.0,
                &reader.1,
                &leaf.object,
                &raw,
            );
            assert!(::std::mem::size_of_val(&coverage) <= 64);
            coverage.await;
            qualifier.require_budget(&db, &[b"acquire", b"later", b"next"]);
            let records = sm.qualification_records().await.unwrap();
            drop(sm);
            drop(db);
            let (db, sm) = f.reopen().await;
            assert_eq!(sm.qualification_records().await.unwrap(), records);
            assert_eq!(value(&db, Family::Auxiliary, &qualifier.key), qualifier.raw);
            drop(sm);
            drop(db);
        });
    scenario.await;
}
#[inline(never)]
fn qualify_coverage_extension<'a>(
    f: &'a Fixture,
    db: &'a GroupDb,
    sm: &'a mut RaftReplica,
    e: &'a mut QualifiedExecutionFixture,
    index: &'a ImmutableObjectRef,
    page: &'a [u8],
    chunk: &'a ImmutableObjectRef,
    receipt: &'a [u8],
) -> ::std::pin::Pin<Box<dyn ::std::future::Future<Output = ()> + Send + 'a>> {
    Box::pin(async move {
        use meta_protocol::receipt::archive::{
            index::coverage::{
                extension::{CoverageExtensionKind, ExtensionObservation, ExtensionPhase},
                CoveragePageEvidence,
            },
            transfer::RecoveryVerifiedEvidence,
        };
        let g = generation(db);
        let p = value(
            db,
            Family::State,
            &directory::actor_enrollment_key(g, [5; 32]).unwrap(),
        );
        let (revision, actor) = RootActorEnrollment::decode(&p).unwrap();
        let process = RootActorProcess::for_actor(&actor).unwrap();
        let process_raw = value(db, Family::State, &process.key(g).unwrap());
        let provider = ProviderIdentity {
            certificate_sha256: [5; 32],
            enrollment_revision: revision,
            enrollment_sha256: sha(&p),
            process_sha256: sha(&process_raw),
        };
        let maintenance = e.root.actor.clone();
        let route = e.route.clone();
        let (_, limits) = archive_root(db);
        let key = state::archive_safety_key(g, scope()).unwrap();
        let safety = || {
            let raw = value(db, Family::State, &key);
            ArchiveSafetyBarrier::decode(&raw, limits.max_object_bytes)
                .unwrap()
                .1
        };
        let progress = || safety().coverage.progress.unwrap();
        let now = t(32);
        let required = t(350);
        let c = control(
            db,
            &route,
            &maintenance,
            ArchiveAction::BeginCoverage {
                expected_safety: sha(&value(db, Family::State, &key)),
                provider: provider.clone(),
                required,
            },
            32,
        );
        updated(apply(sm, e, c).await);
        let evidence = CoveragePageEvidence {
            page: page.to_vec(),
            receipt: receipt.to_vec(),
            page_retention: fixed(index, 32, limits),
            receipt_retention: FixedRetentionEvidence::from_provider_observation(
                chunk,
                now,
                required,
                t(400),
                limits.max_object_bytes,
            )
            .unwrap(),
        };
        let c = control(
            db,
            &route,
            &maintenance,
            ArchiveAction::PrepareCoverageExtension {
                expected_progress: progress().commitment().unwrap(),
                provider: provider.clone(),
                evidence: evidence.clone(),
            },
            32,
        );
        updated(apply(sm, e, c).await);
        let p = progress();
        assert!(matches!(
            p.extension.as_ref().unwrap().receipt.phase,
            ExtensionPhase::Sufficient
        ));
        assert!(matches!(
            p.extension.as_ref().unwrap().page.phase,
            ExtensionPhase::Reserved
        ));
        let kind = CoverageExtensionKind::Page;
        let c = control(
            db,
            &route,
            &maintenance,
            ArchiveAction::StartCoverageExtension {
                expected_progress: p.commitment().unwrap(),
                provider: provider.clone(),
                kind,
                deadline: t(60),
            },
            32,
        );
        updated(apply(sm, e, c).await);
        let p = progress();
        let digest = p.commitment().unwrap();
        let claim = p.extension_claim(kind, &provider).unwrap();
        let ExtensionPhase::Started { at: start, .. } = p.extension.as_ref().unwrap().page.phase
        else {
            panic!("actual durable START")
        };
        let selected =
            crate::codec::log_from_library(&sm.applied_state().await.unwrap().0.unwrap());
        {
            let view = db.read_view().unwrap();
            let got = meta_state_machine::archive::select_coverage_extension(
                &view,
                g,
                selected,
                &route,
                1,
                &maintenance,
                &provider,
                kind,
                digest,
                now,
                t(60),
                meta_state_machine::archive::CoverageExtensionPurpose::PreviewStarted,
                f.snapshot,
            )
            .unwrap()
            .unwrap();
            assert_eq!(got.claim, claim);
            assert_eq!(&got.original, index);
        }
        let c = control(
            db,
            &route,
            &maintenance,
            ArchiveAction::AdmitCoverageExtension {
                expected_progress: digest,
                provider: provider.clone(),
                kind,
                start,
                claim,
            },
            32,
        );
        updated(apply(sm, e, c).await);
        let admitted = progress();
        let admitted_sha = admitted.commitment().unwrap();
        let c = control(
            db,
            &route,
            &maintenance,
            ArchiveAction::AdmitCoverageExtension {
                expected_progress: admitted_sha,
                provider: provider.clone(),
                kind,
                start,
                claim,
            },
            32,
        );
        denied(apply(sm, e, c).await);
        let c = control(
            db,
            &route,
            &maintenance,
            ArchiveAction::CancelCoverage {
                expected_progress: admitted_sha,
                provider: provider.clone(),
            },
            32,
        );
        denied(apply(sm, e, c).await);
        assert_eq!(progress().commitment().unwrap(), admitted_sha);
        let selected =
            crate::codec::log_from_library(&sm.applied_state().await.unwrap().0.unwrap());
        {
            let view = db.read_view().unwrap();
            assert!(meta_state_machine::archive::select_coverage_extension(
                &view,
                g,
                selected,
                &route,
                1,
                &maintenance,
                &provider,
                kind,
                admitted_sha,
                now,
                t(60),
                meta_state_machine::archive::CoverageExtensionPurpose::PreviewStarted,
                f.snapshot
            )
            .unwrap()
            .is_none());
        }
        let after = FixedRetentionEvidence::from_provider_observation(
            index,
            now,
            required,
            t(400),
            limits.max_object_bytes,
        )
        .unwrap();
        let observed = RecoveryVerifiedEvidence {
            original: index.clone(),
            observed_sha256: index.content_sha256,
            retention: after.clone(),
        };
        let mut incorrect = observed.clone();
        incorrect.observed_sha256 = [7; 32];
        // A content checksum mismatch must fail the actual canonical encoder,
        // not be manufactured as an invalid typed command passed to Apply.
        let bad = ArchiveAction::ObserveCoverageExtension {
            expected_progress: admitted_sha,
            provider: provider.clone(),
            kind,
            claim,
            observation: ExtensionObservation::ReconciledReadOnly,
            evidence: incorrect,
        };
        let (current, limits) = archive_root(db);
        let (_, policy) = archive_policy(db);
        assert!(matches!(
            ArchiveControlCommand::new(
                route.clone(),
                1,
                now,
                current.commitment(limits).unwrap(),
                sha(&policy),
                &maintenance,
                &bad,
                limits
            ),
            Err(CodecError::Checksum)
        ));
        // Independently exercise deterministic Apply: a self-consistent whole
        // immutable observation of a different original version is canonical,
        // but cannot reconcile this exact selected durable admission.
        let mut foreign = observed.clone();
        foreign.original.version_id = "different-original-version".into();
        foreign.retention = FixedRetentionEvidence::from_provider_observation(
            &foreign.original,
            now,
            required,
            t(400),
            limits.max_object_bytes,
        )
        .unwrap();
        let c = control(
            db,
            &route,
            &maintenance,
            ArchiveAction::ObserveCoverageExtension {
                expected_progress: admitted_sha,
                provider: provider.clone(),
                kind,
                claim,
                observation: ExtensionObservation::ReconciledReadOnly,
                evidence: foreign,
            },
            32,
        );
        denied(apply(sm, e, c).await);
        assert_eq!(progress().commitment().unwrap(), admitted_sha);
        let c = control(
            db,
            &route,
            &maintenance,
            ArchiveAction::ObserveCoverageExtension {
                expected_progress: admitted_sha,
                provider: provider.clone(),
                kind,
                claim,
                observation: ExtensionObservation::ReconciledReadOnly,
                evidence: observed,
            },
            32,
        );
        updated(apply(sm, e, c).await);
        let c = control(
            db,
            &route,
            &maintenance,
            ArchiveAction::StepCoverage {
                expected_progress: progress().commitment().unwrap(),
                provider: provider.clone(),
                evidence: CoveragePageEvidence {
                    page_retention: after,
                    ..evidence
                },
            },
            32,
        );
        updated(apply(sm, e, c).await);
        let c = control(
            db,
            &route,
            &maintenance,
            ArchiveAction::CompleteCoverage {
                expected_progress: progress().commitment().unwrap(),
                provider,
            },
            32,
        );
        updated(apply(sm, e, c).await);
        assert!(safety().coverage.progress.is_none());
        assert!(safety().coverage.completed.unwrap().minimum >= required);
        assert_eq!(archive_root(db).0.count, 1);
    })
}
/// Original independently signed operator recovery request against the exact
/// current root/admin/anchor/process/transfer state. Current product pre-release
/// restriction rejects it until genuine post-release higher-fence authority
/// and all-scope UNKNOWN preservation are implemented. No synthetic new token.
async fn higher_fence(
    f: &Fixture,
    db: &GroupDb,
    sm: &RaftReplica,
    e: &mut QualifiedExecutionFixture,
) -> ArchiveActor {
    let g = generation(db);
    let marker =
        RootGenesisCommitment::decode(&value(db, Family::HardState, ROOT_GENESIS_KEY)).unwrap();
    let cert = e.root.actor.credential_sha256;
    let old_raw = value(
        db,
        Family::State,
        &directory::actor_enrollment_key(g, cert).unwrap(),
    );
    let (rev, old) = RootActorEnrollment::decode(&old_raw).unwrap();
    let process = value(
        db,
        Family::State,
        &RootActorProcess::for_actor(&old).unwrap().key(g).unwrap(),
    );
    let ar = value(
        db,
        Family::State,
        &state::authoritative_anchor_key(g, &e.root.actor.actor.execution_id).unwrap(),
    );
    let (_, a) = AnchorState::decode(&ar).unwrap();
    let ix = value(
        db,
        Family::Auxiliary,
        &state::authoritative_owner_index_key(
            g,
            &a.anchor.owner_id,
            &a.anchor.owner_incarnation,
            &a.anchor.execution_id,
        )
        .unwrap(),
    );
    let (_, oi) = OwnerIndex::decode(&ix).unwrap();
    let role = value(
        db,
        Family::State,
        &meta_protocol::snapshot::role::role_key(g, ROOT_DIRECTORY_SCOPE).unwrap(),
    );
    let transfer = value(
        db,
        Family::State,
        &state::archive_transfer_key(g, ROOT_DIRECTORY_SCOPE).unwrap(),
    );
    let backup = value(
        db,
        Family::State,
        &meta_protocol::receipt::archive::backup::root_backup_key(g).unwrap(),
    );
    let mut next = old.clone();
    next.active = true;
    next.certificate_sha256 = [19; 32];
    next.process_incarnation = "actual-higher-fence-root-admin".into();
    assert_eq!(next.role, RootActorRole::Administrator);
    let post_release = {
        let view = db.read_view().unwrap();
        let group_raw = value(
            db,
            Family::State,
            &directory::group_key(g, &e.root.route.group_id).unwrap(),
        );
        let (_, group) = directory::GroupDescriptor::decode(&group_raw).unwrap();
        meta_state_machine::root::emergency::read_post_release_authority_cut(
            &view,
            g,
            PersistedLogId {
                term: 1,
                node_id: 1,
                index: e.root.next_index - 1,
            },
            &e.root.route,
            &group,
            &group_raw,
            t(90),
            None,
        )
        .unwrap()
    };
    let intent = RootEmergencyIntent {
        route: e.root.route.clone(),
        operation_id: b"archive-emergency-recover".to_vec(),
        root_genesis_sha256: marker.root_genesis_sha256,
        signed_manifest_sha256: marker.signed_manifest_sha256,
        old_certificate: cert,
        old_enrollment_revision: rev,
        old_enrollment_sha256: sha(&old_raw),
        old_process_sha256: sha(&process),
        old_anchor: Some(PreviousRootAnchor {
            token: oi.token,
            version: oi.version,
            anchor_sha256: sha(&ar),
            owner_index_sha256: sha(&ix),
        }),
        old_scope_role_sha256: Some(sha(&role)),
        transfer_sha256: sha(&transfer),
        backup_transfer_sha256: sha(&backup),
        post_release: Some(post_release),
        new_administrator: next,
        not_before: t(31),
        absolute_deadline: t(90),
        lease_millis: 60_000,
    };
    let body = intent.canonical_bytes().unwrap();
    let c = RootEmergencyCommand {
        canonical_body: body.clone(),
        operator_key: root_operator(),
        signature: fixture_sign(&f.crypto, &body).to_vec(),
        presented_certificate_sha256: [19; 32],
        observed_at: t(31),
        archive_evidence: Some(e.root.evidence.clone()),
    };
    c.verify(&marker, &f.crypto).unwrap();
    let reply = apply(sm, e, TypedCommand::RootEmergency(c)).await;
    let TypedResponse::RootEmergency(r) = reply else {
        panic!("actual post-release signed higher-fence recovery required: {reply:?}")
    };
    assert!(r.anchor.fencing_token > a.anchor.fencing_token);
    let holder = ArchiveActor {
        execution_id: r.anchor.execution_id,
        owner_id: r.anchor.owner_id,
        owner_incarnation: r.anchor.owner_incarnation,
        fencing_token: r.anchor.fencing_token,
    };
    let roles = meta_protocol::scope::recovery::slots::RecoveryRoleSlots::decode(&value(
        db,
        Family::State,
        &meta_protocol::snapshot::role::role_key(g, ROOT_DIRECTORY_SCOPE).unwrap(),
    ))
    .unwrap();
    let current = roles.root_ordinary().unwrap();
    assert_eq!(current.record.actor, holder);
    assert_eq!(current.record.credential_sha256, [19; 32]);
    e.root.actor = ArchiveAuthority {
        actor: holder.clone(),
        credential_sha256: [19; 32],
        scoped_role_sha256: current.record_sha256().unwrap(),
    };
    e.root.floor = meta_protocol::group::floor::GroupRecoveryFloor::decode(&value(
        db,
        Family::State,
        &meta_protocol::group::floor::group_recovery_floor_key(g).unwrap(),
    ))
    .unwrap();
    assert!(e.root.floor.invalidated_at.is_some());
    holder
}
#[tokio::test]
async fn actual_archive_higher_fence_rebind_holds_unknown_until_exact_ack() {
    let scenario: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> = Box::pin(
        async move {
            let f = Fixture::new();
            let (db, mut sm, mut e, actor, raw, acquired, _, qualifier) = prepare(&f).await;
            let (sequence, chunk, claim) =
                issue_and_start(&f, &db, &mut sm, &mut e, &actor, &raw).await;
            let old_transfer = transfer(&db);
            let holder = higher_fence(&f, &db, &sm, &mut e).await;
            let maintenance = e.root.actor.clone();
            let c = control(
                &db,
                &e.route,
                &maintenance,
                ArchiveAction::ClaimRecovery { sequence },
                31,
            );
            updated(apply(&sm, &mut e, c).await);
            let tk = state::archive_transfer_key(generation(&db), scope()).unwrap();
            let bk = state::archive_safety_key(generation(&db), scope()).unwrap();
            let before = value(&db, Family::State, &tk);
            let barrier = value(&db, Family::State, &bk);
            let backup = e.root.floor.backup.clone();
            let c = control(
                &db,
                &e.route,
                &maintenance,
                ArchiveAction::RebindRecoveryBarrier {
                    sequence,
                    prior_barrier_sha256: sha(&barrier),
                    backup,
                    receipt: None,
                    index: None,
                },
                31,
            );
            denied(apply(&sm, &mut e, c).await);
            assert_eq!(value(&db, Family::State, &tk), before);
            assert_eq!(value(&db, Family::State, &bk), barrier);
            let mut foreign = actor.clone();
            foreign.credential_sha256 = [33; 32];
            let ack = || ArchiveAction::Acknowledge {
                sequence,
                kind: SlotKind::Receipt,
                claim: claim.clone(),
                original: chunk.clone(),
            };
            let c = control(&db, &e.route, &foreign, ack(), 31);
            denied(apply(&sm, &mut e, c).await);
            let c = control(&db, &e.route, &actor, ack(), 31);
            updated(apply(&sm, &mut e, c).await);
            let minimum =
                crate::codec::log_from_library(&sm.applied_state().await.unwrap().0.unwrap());
            let (_, limits) = archive_root(&db);
            let original_retention = fixed(&chunk, 31, limits);
            let known = [(chunk.clone(), raw.clone(), original_retention)];
            let backup = current_backup(&f, &db, &mut sm, &mut e, minimum, 31, 89, &known).await;
            let authority = scoped_role(
                &db,
                &mut sm,
                &mut e,
                holder,
                [19; 32],
                Some(actor.scoped_role_sha256),
                31,
            )
            .await;
            let c = control(
                &db,
                &e.route,
                &authority,
                ArchiveAction::RebindRecoveryBarrier {
                    sequence,
                    prior_barrier_sha256: sha(&barrier),
                    backup,
                    receipt: None,
                    index: None,
                },
                31,
            );
            updated(apply(&sm, &mut e, c).await);
            let selected = transfer(&db);
            assert_eq!(selected.highwater, old_transfer.highwater);
            assert!(
                matches!(&selected.active.receipt().unwrap().receipt.phase,SlotPhase::Acknowledged(starter,o) if starter==&actor&&o==&chunk)
            );
            let (root, l) = archive_root(&db);
            assert_eq!(root.count, 0);
            let (_, new) =
                ArchiveSafetyBarrier::decode(&value(&db, Family::State, &bk), l.max_object_bytes)
                    .unwrap();
            let verified = new.verified.unwrap();
            assert_eq!(verified.actor, authority);
            let proof = verified.recovery.unwrap();
            assert_eq!(proof.sequence, sequence);
            assert_eq!(proof.prior_actor, actor);
            assert_eq!(
                value(
                    &db,
                    Family::Auxiliary,
                    &state::receipt_key(generation(&db), scope(), b"old").unwrap()
                ),
                raw
            );
            assert_eq!(
                value(
                    &db,
                    Family::Auxiliary,
                    &state::receipt_key(generation(&db), scope(), b"acquire").unwrap()
                ),
                acquired
            );
            let c = control(
                &db,
                &e.route,
                &authority,
                ArchiveAction::Confirm {
                    sequence,
                    kind: SlotKind::Receipt,
                    original: chunk.clone(),
                    observed_sha256: sha(&raw),
                    retention: fixed(&chunk, 31, l),
                },
                31,
            );
            updated(apply(&sm, &mut e, c).await);
            qualifier.require_budget(&db, &[b"acquire", b"old", b"later"]);
            let records = sm.qualification_records().await.unwrap();
            drop(sm);
            drop(db);
            let (db, sm) = f.reopen().await;
            assert_eq!(sm.qualification_records().await.unwrap(), records);
            assert_eq!(value(&db, Family::Auxiliary, &qualifier.key), qualifier.raw);
            drop(sm);
            drop(db);
        },
    );
    scenario.await;
}

/// Independent physical replicas may have different local snapshot selectors;
/// deterministic committed S19 safety must use the exact same logical floor.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_archive_safety_is_independent_of_replica_local_snapshot_selection() {
    let future = archive_safety_replica_body();
    assert!(::std::mem::size_of_val(&future) <= 64);
    future.await
}
#[inline(never)]
fn archive_safety_replica_body(
) -> ::std::pin::Pin<Box<dyn ::std::future::Future<Output = ()> + Send>> {
    Box::pin(async move {
        use crate::{
            codec::MetaConfig,
            live_horizon::LiveHorizon,
            log_store::{CanonicalLogCodec, LogCodec, LogStoreLimits, RaftLogStore},
            recovery_floor::GroupRecoveryRuntime,
        };
        use openraft::{
            storage::{IOFlushed, RaftLogStorage, RaftSnapshotBuilder},
            type_config::TypeConfigExt,
        };
        struct Clock;
        impl crate::replica::TrustedReadClock for Clock {
            fn now(&self) -> std::io::Result<InstantValue> {
                Ok(t(30))
            }
        }
        let f1 = Fixture::new();
        let mut f2 = Fixture::new();
        let mut f3 = Fixture::new();
        f2.place = f1.place.clone();
        f2.place.node_id = 2;
        f3.place = f1.place.clone();
        f3.place.node_id = 3;
        let make = |f: &Fixture| {
            let f = (
                f.dir.clone(),
                f.place.clone(),
                f.batch,
                f.entry,
                f.apply,
                f.snapshot,
                f.runtime,
                f.crypto.clone(),
            );
            async move {
                RaftReplica::create_new(
                    &f.0,
                    &f.1,
                    f.2,
                    f.3,
                    f.4,
                    f.5,
                    f.6,
                    Arc::new(tokio::sync::Semaphore::new(2)),
                    f.7,
                )
                .await
                .unwrap()
            }
        };
        let (db1, mut sm1) = make(&f1).await;
        let (db2, mut sm2) = make(&f2).await;
        let (db3, mut sm3) = make(&f3).await;
        let (root, mut entries) = {
            let mut copies = [(f2.place.clone(), &mut sm2), (f3.place.clone(), &mut sm3)];
            root::qualify_initial_root_replicated_at_with_signer(
                &db1,
                &mut sm1,
                &f1.place,
                &mut copies,
                f1.entry.membership,
                f1.apply,
                f1.snapshot,
                t(0),
                sha(&root_operator()),
                1,
            )
            .await
        };
        // Initial Ready selected a genuine original full-ID artifact on each
        // physical replica. Later committed floor changes need not change selectors.
        let ready = [&db1, &db2, &db3].map(|db| {
            db.read(Family::HardState, state::SNAPSHOT_SELECTION_KEY)
                .unwrap()
                .unwrap()
        });
        let ready_log = PersistedLogId {
            term: 1,
            node_id: 1,
            index: 2,
        };
        for sm in [&mut sm1, &mut sm2, &mut sm3] {
            let current = sm.get_current_snapshot().await.unwrap().unwrap();
            assert_eq!(
                current
                    .meta
                    .last_log_id
                    .map(|id| crate::codec::log_from_library(&id)),
                Some(ready_log)
            );
        }
        let mut e = {
            let mut copies = [(f2.place.clone(), &mut sm2), (f3.place.clone(), &mut sm3)];
            Box::pin(
                crate::replica::execution::tests::qualify_execution_domain_replicated(
                    &db1,
                    &mut sm1,
                    &f1.place,
                    &mut copies,
                    &mut entries,
                    root,
                    f1.entry.membership,
                    f1.snapshot,
                    f1.apply,
                    &f1.crypto,
                ),
            )
            .await
        };
        let g = generation(&db1);
        let q = ScopeRecoveryQualified::decode(&value(
            &db1,
            Family::State,
            &scope_recovery_qualified_key(g, scope()).unwrap(),
        ))
        .unwrap();
        let current = directory::ScopeRoute::decode(&value(
            &db1,
            Family::State,
            &directory::scope_key(g, scope()).unwrap(),
        ))
        .unwrap();
        let (policy, raw) = archive_policy(&db1);
        let prior = crate::codec::log_from_library(&sm1.applied_state().await.unwrap().0.unwrap());
        let witness =
            ScopedArchiveAuthority::from_selected(&q, &current, &policy, &budget(&db1), prior)
                .unwrap();
        let i = RoleIntent {
            route: e.route.clone(),
            issuer_credential: e.root.actor.credential_sha256,
            expected_role: None,
            deadline: t(190),
            action: RoleAction::IssueScopedArchive {
                actor: e.root.actor.actor.clone(),
                capabilities: INSTALL | RETENTION,
                expires_at: t(190),
                witness,
                expected_policy_sha256: sha(&raw),
            },
        };
        let response = root::apply_replicated(
            &[&sm1, &sm2, &sm3],
            &mut entries,
            e.root.next_index,
            TypedCommand::SnapshotArchiveAdminRole(
                ScopedAdminRoleCommand::new(i, t(5), 1).unwrap(),
            ),
        )
        .await;
        e.root.next_index += 1;
        let TypedResponse::SnapshotAdmin {
            outcome: AdminOutcome::Updated { record_sha256, .. },
            ..
        } = response
        else {
            panic!("actual scoped role {response:?}")
        };
        let authority = ArchiveAuthority {
            actor: e.root.actor.actor.clone(),
            credential_sha256: e.root.actor.credential_sha256,
            scoped_role_sha256: record_sha256,
        };
        {
            let copies = [(f2.place.clone(), &mut sm2), (f3.place.clone(), &mut sm3)];
            assert!(matches!(
                e.operation_replicated(
                    &db1,
                    &sm1,
                    &copies,
                    &mut entries,
                    b"actual-parent",
                    "parent",
                    ExecutionAction::AcquireFresh {
                        lease_millis: 60000
                    },
                    6,
                    20
                )
                .await,
                TypedResponse::ExecutionOwner(_)
            ));
            assert!(matches!(
                e.operation_replicated(
                    &db1,
                    &sm1,
                    &copies,
                    &mut entries,
                    b"actual-renew",
                    "",
                    ExecutionAction::RenewOwned {
                        lease_millis: 60000
                    },
                    10,
                    20
                )
                .await,
                TypedResponse::ExecutionOwner(_)
            ));
        }
        let old = e.root.floor.backup.clone();
        let backup = {
            let mut copies = [(f2.place.clone(), &mut sm2), (f3.place.clone(), &mut sm3)];
            Box::pin(root::qualify_floor_advance_replicated(
                &db1,
                &mut sm1,
                &f1.place,
                &mut copies,
                &mut entries,
                f1.entry.membership,
                f1.snapshot,
                &mut e.root,
                t(30),
                t(200),
                t(300),
                t(190),
                &[],
            ))
            .await
        };
        let permits = Arc::new(tokio::sync::Semaphore::new(2));
        let limits = LogStoreLimits {
            batch: f1.batch,
            max_entries: 1024,
            max_bytes: 64 * 1024 * 1024,
            page_entries: 8,
            page_bytes: 8 * 1024 * 1024,
            recovery_timeout: std::time::Duration::from_secs(60),
        };
        let codec = CanonicalLogCodec::new(f1.entry);
        // Exact actual replicated roster fits the admitted physical log batch;
        // the previous 1 GiB logical limit could not fit the 128 MiB physical batch.
        let encoded = entries
            .iter()
            .try_fold(0usize, |n, e| {
                n.checked_add(codec.encode_entry(e).unwrap().len())
                    .and_then(|n| n.checked_add(codec.log_key(e.log_id.index).len()))
            })
            .unwrap();
        assert!(entries.len() <= limits.max_entries && encoded <= limits.max_bytes);
        let mut store = RaftLogStore::<MetaConfig, _>::open(db1.clone(), codec, limits, permits)
            .await
            .unwrap();
        let (tx, rx) = MetaConfig::oneshot::<std::io::Result<()>>();
        store
            .append(entries.clone(), IOFlushed::signal(tx))
            .await
            .unwrap();
        rx.await.unwrap().unwrap();
        store
            .save_committed(Some(entries.last().unwrap().log_id))
            .await
            .unwrap();
        let runtime = GroupRecoveryRuntime {
            placement: f1.place.clone(),
            clock: Arc::new(Clock),
            crypto: f1.crypto.clone(),
            authority: e.root.qualification_archive_authority(),
            local: e.root.local.clone(),
            recovery_timeout: std::time::Duration::from_secs(60),
        };
        store
            .arm_live(&sm1, LiveHorizon::new(10_000, 100).unwrap(), runtime)
            .await
            .unwrap();
        // Actual production host separates provider hydration from the Raft
        // snapshot builder. Only replica one performs this independently.
        assert_eq!(
            db1.read(Family::HardState, state::SNAPSHOT_SELECTION_KEY)
                .unwrap()
                .as_ref(),
            Some(&ready[0])
        );
        assert_eq!(
            sm1.get_current_snapshot()
                .await
                .unwrap()
                .unwrap()
                .meta
                .last_log_id
                .map(|id| crate::codec::log_from_library(&id)),
            Some(ready_log)
        );
        assert!(backup.applied().index > ready_log.index);
        let deadline = crate::replica::read::deadline::ReadDeadline::start_recovery(
            t(30),
            t(90),
            std::time::Duration::from_secs(60),
        )
        .unwrap();
        let plan = sm1.plan_floor_hydration(deadline).await.unwrap().unwrap();
        let prepared = plan.execute().await.unwrap();
        sm1.publish_floor_hydration(prepared).await.unwrap();
        {
            let mut builder = sm1.get_snapshot_builder().await;
            let _selected = builder.build_snapshot().await.unwrap();
        }
        let local = db1
            .read(Family::HardState, state::SNAPSHOT_SELECTION_KEY)
            .unwrap();
        let selected = local.as_ref().unwrap();
        assert_ne!(selected, &ready[0]);
        backup
            .require_selected_manifest(selected, f1.snapshot)
            .unwrap();
        assert_eq!(
            sm1.get_current_snapshot()
                .await
                .unwrap()
                .unwrap()
                .meta
                .last_log_id
                .map(|id| crate::codec::log_from_library(&id)),
            Some(backup.applied())
        );
        assert_eq!(
            db2.read(Family::HardState, state::SNAPSHOT_SELECTION_KEY)
                .unwrap()
                .as_ref(),
            Some(&ready[1])
        );
        assert_eq!(
            db3.read(Family::HardState, state::SNAPSHOT_SELECTION_KEY)
                .unwrap()
                .as_ref(),
            Some(&ready[2])
        );
        for sm in [&mut sm2, &mut sm3] {
            assert_eq!(
                sm.get_current_snapshot()
                    .await
                    .unwrap()
                    .unwrap()
                    .meta
                    .last_log_id
                    .map(|id| crate::codec::log_from_library(&id)),
                Some(ready_log)
            );
        }
        let wrong = control(
            &db1,
            &e.route,
            &authority,
            ArchiveAction::IssueSafetyBarrier { backup: old },
            30,
        );
        denied(
            root::apply_replicated(&[&sm1, &sm2, &sm3], &mut entries, e.root.next_index, wrong)
                .await,
        );
        e.root.next_index += 1;
        let c = control(
            &db1,
            &e.route,
            &authority,
            ArchiveAction::IssueSafetyBarrier { backup },
            30,
        );
        updated(
            root::apply_replicated(&[&sm1, &sm2, &sm3], &mut entries, e.root.next_index, c).await,
        );
        let key = state::archive_safety_key(g, scope()).unwrap();
        let exact = value(&db1, Family::State, &key);
        assert_eq!(value(&db2, Family::State, &key), exact);
        assert_eq!(value(&db3, Family::State, &key), exact);
        assert_eq!(
            db1.read(Family::HardState, state::SNAPSHOT_SELECTION_KEY)
                .unwrap(),
            local
        );
        drop(store);
        drop(sm1);
        drop(sm2);
        drop(sm3);
        drop(db1);
        drop(db2);
        drop(db3);
    })
}

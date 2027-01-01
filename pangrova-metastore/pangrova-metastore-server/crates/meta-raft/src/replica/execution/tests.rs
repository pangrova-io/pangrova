//! Actual physical RaftReplica qualification: genuine Stage14 and each
//! original Stage16 scope, independently signed source bootstrap fixture,
//! actual selected catalog baseline, original root Coordinator actor,
//! and same global original execution owner. No unsigned authority rows.
use crate::replica::root::recovery::tests::{self as root, QualifiedRootFixture};
use crate::replica::{ApplyLimits, RaftReplica, SnapshotRuntimeLimits};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute, TypedCommand, TypedResponse},
    coordinator::cache::CoordinatorCacheBaseline,
    coordinator::{
        CoordinatorFence, CoordinatorIdentity, CoordinatorLifecycle, CoordinatorMembershipAction,
        CoordinatorMembershipCommand, CoordinatorMembershipIntent, CoordinatorRegistration,
        CoordinatorRegistryBudget, COORDINATOR_REGISTRY_SCOPE,
    },
    execution::owner::{
        self, ExecutionAction, ExecutionExpiryIndex, ExecutionOwnerBudget, ExecutionOwnerCommand,
        ExecutionOwnerIntent, ExecutionOwnerOutcome, ExecutionProtection,
    },
    journal::command::{QueryJournalCommand, QueryJournalIntent, QueryJournalOutcome},
    journal::provider::QueryJournalProviderPolicy,
    object::ObjectProvider,
    receipt::archive::{
        retention::{ArchiveAdmissionEvidence, ArchiveRetentionPolicy},
        transfer::ArchiveNamespace,
        ArchiveRoot,
    },
    root::actor::{RootActorChange, RootActorCommand, RootActorIntent},
    root::directory::{
        RootActorEnrollment, RootActorRole, EXECUTION_OWNER_SCOPE,
        SECURITY_SOURCE_PUBLICATION_SCOPE,
    },
    root::scope::{RegistryProvisionPolicy, RootScopeSpec, MIN_EXECUTION_RECEIPTS},
    snapshot::{SnapshotFamily, SnapshotLimits},
    source::bootstrap::command::{SourceBootstrapCommand, SourceBootstrapIntent},
    source::bootstrap::import::{SourceBootstrapAction, SourceBootstrapImportPage},
    source::bootstrap::receipt::SourceBootstrapEvidence,
    source::policy::SourceScopePolicy,
    source::publication::{SourceAuthorityCommand, SourceIntent, SourceOutcome},
    source::qualification::{InstallCatalogConfigQualification, SignedOriginalReleaseRole},
    state::{self, AnchorState, GroupPlacementIdentity, OwnerIndex, ReceiptBudget},
    storage::entry::EntryLimits,
    storage::{MembershipLimits, PersistedLogId},
};
use meta_storage::{BatchLimits, Family, GroupDb, GroupDirectory};
use openraft::storage::RaftStateMachine;
use std::{fs, path::PathBuf, sync::Arc};
mod ai_model;
mod ddl;
mod embedding;
mod iceberg;
mod maintenance;
mod paimon;
mod parent;
mod privilege;
mod quality;
mod quality_recovery;
mod rules;
mod security_audit;
mod semantic;
#[path = "../../../../testing/source_bootstrap.rs"]
mod source_vectors;
mod tenant;
use source_vectors::hex;
fn generation(db: &GroupDb) -> u64 {
    state::decode_active_generation(
        &db.read(Family::HardState, state::ACTIVE_GENERATION_KEY)
            .unwrap()
            .unwrap(),
    )
    .unwrap()
}
fn value(db: &GroupDb, f: Family, key: &[u8]) -> Vec<u8> {
    db.read(f, key).unwrap().unwrap()
}
fn time(root: &QualifiedRootFixture, seconds: i64) -> InstantValue {
    InstantValue {
        epoch_second: root.base.epoch_second + seconds,
        nano: root.base.nano,
    }
}
fn id(index: u64) -> PersistedLogId {
    PersistedLogId {
        term: 1,
        node_id: 1,
        index,
    }
}
pub(crate) fn empty_evidence(db: &GroupDb, scope: &[u8]) -> ArchiveAdmissionEvidence {
    let g = generation(db);
    let (_, b) = ReceiptBudget::decode(&value(
        db,
        Family::State,
        &state::receipt_budget_key(g, scope).unwrap(),
    ))
    .unwrap();
    let (_, p) = ArchiveRetentionPolicy::decode(&value(
        db,
        Family::State,
        &state::archive_retention_key(g, scope).unwrap(),
    ))
    .unwrap();
    let l = p.limits(&b).unwrap();
    let (_, r) = ArchiveRoot::decode(
        &value(
            db,
            Family::State,
            &state::archive_root_key(g, scope).unwrap(),
        ),
        l,
    )
    .unwrap();
    r.empty_admission_evidence(l).unwrap()
}
/// Same complete physical snapshot envelope already used by the original
/// ReadIndex and streamed execution fixtures. The actual committed root
/// capacity + signed source policy lower bound is checked before provision.
pub(crate) const FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES: u64 = 64 * 1024 * 1024;
fn spec(policy: RegistryProvisionPolicy, prefix: &str, scope_hash: u8) -> RootScopeSpec {
    RootScopeSpec {
        policy,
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
        archive_namespace: ArchiveNamespace {
            provider: ObjectProvider::S3,
            scope_sha256: [scope_hash; 32],
            key_prefix: prefix.into(),
        },
        min_hot_replay_millis: 1000,
        min_archive_protection_millis: 60000,
        max_object_bytes: 1024 * 1024,
        max_leaf_bytes: 8192,
    }
}
/// Same genuine initial signed source policy used by the complete source
/// fixture, exposed only to the physical pending reservation test.
pub(crate) fn source_scope_fixture_spec() -> RootScopeSpec {
    let (_, policy) = SourceScopePolicy::decode(&hex(source_vectors::POLICY)).unwrap();
    spec(
        RegistryProvisionPolicy::SecuritySourcePublication(policy),
        "fixture/source-archive",
        30,
    )
}
async fn apply(
    sm: &RaftReplica,
    root: &mut QualifiedRootFixture,
    command: TypedCommand,
) -> TypedResponse {
    let mut entries = Vec::new();
    apply_replicated(sm, &[], &mut entries, root, command).await
}
async fn apply_replicated(
    sm: &RaftReplica,
    copies: &[(GroupPlacementIdentity, &mut RaftReplica)],
    entries: &mut Vec<openraft::type_config::alias::EntryOf<crate::codec::MetaConfig>>,
    root: &mut QualifiedRootFixture,
    command: TypedCommand,
) -> TypedResponse {
    let next = root.next_index;
    let mut states = vec![sm];
    states.extend(copies.iter().map(|(_, s)| &**s));
    let r = root::apply_replicated(&states, entries, next, command).await;
    root.next_index = next + 1;
    r
}
/// RFC8032 public test seed; actual AWS-LC provider signs the exact new
/// original pending/cut bytes, never transplanting a signature from another
/// group/scope/commitment. No deployed key is involved.
pub(crate) fn fixture_sign(provider: &rustls::crypto::CryptoProvider, bytes: &[u8]) -> [u8; 64] {
    let raw = hex(
        "302e020100300506032b6570042204209d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60",
    );
    let key =
        rustls::pki_types::PrivateKeyDer::Pkcs8(rustls::pki_types::PrivatePkcs8KeyDer::from(raw));
    let signer = provider
        .key_provider
        .load_private_key(key)
        .unwrap()
        .choose_scheme(&[rustls::SignatureScheme::ED25519])
        .unwrap();
    signer.sign(bytes).unwrap().try_into().unwrap()
}
/// Same original signed role body accepted by the production canonical parser,
/// independently signed via the configured actual AWS-LC fixture provider.
fn journal_provider_fixture(
    provider: &rustls::crypto::CryptoProvider,
) -> (QueryJournalProviderPolicy, SignedOriginalReleaseRole) {
    use sha2::{Digest, Sha256};
    let signer: [u8; 32] = hex("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a")
        .try_into()
        .unwrap();
    let policy = QueryJournalProviderPolicy {
        provider: ObjectProvider::S3,
        scope_sha256: [41; 32],
        key_prefix: "fixture/query-journal".into(),
        signer_sha256: Sha256::digest(signer).into(),
        maximum_event_bytes: 65536,
    };
    let commitment = policy
        .commitment()
        .unwrap()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    let source_commit = "e".repeat(40);
    let coordinator = "01".repeat(32);
    let worker = "02".repeat(32);
    let native = "03".repeat(32);
    let inventory = "04".repeat(32);
    let acceptance = "09".repeat(32);
    let cohort = format!("META_QUERY_JOURNAL_V17:{commitment}");
    let mut body = Vec::new();
    let frame = |out: &mut Vec<u8>, s: &str| {
        out.extend((s.len() as u16).to_be_bytes());
        out.extend(s.as_bytes())
    };
    for v in [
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
        frame(&mut body, v);
    }
    body.extend(1u32.to_be_bytes());
    frame(&mut body, &cohort);
    let evidence = SignedOriginalReleaseRole {
        signer_key: signer,
        signature: fixture_sign(provider, &body),
        body,
    };
    (policy, evidence)
}
#[allow(clippy::too_many_arguments)]
async fn qualify_journal_provider_pending(
    db: &GroupDb,
    sm: &RaftReplica,
    copies: &[(GroupPlacementIdentity, &mut RaftReplica)],
    entries: &mut Vec<openraft::type_config::alias::EntryOf<crate::codec::MetaConfig>>,
    root: &mut QualifiedRootFixture,
    pending: &meta_protocol::root::scope::ScopeRecoveryPending,
    policy_sha256: [u8; 32],
    evidence: SignedOriginalReleaseRole,
) {
    let g = generation(db);
    let actor_raw = value(
        db,
        Family::State,
        &meta_protocol::root::directory::actor_enrollment_key(g, [7; 32]).unwrap(),
    );
    let (_, actor) = RootActorEnrollment::decode(&actor_raw).unwrap();
    let process = meta_protocol::root::directory::RootActorProcess::for_actor(&actor).unwrap();
    let process_raw = value(db, Family::State, &process.key(g).unwrap());
    let transport = meta_protocol::source::transport::SourceTransportActor::from_selected(
        &RootActorRole::Administrator,
        root.route.clone(),
        root.route.clone(),
        &pending.route,
        [7; 32],
        &actor_raw,
        &process_raw,
        id(root.next_index - 1),
    )
    .unwrap();
    let intent = QueryJournalIntent::QualifyProvider {
        scope_policy_sha256: policy_sha256,
        created: pending.created,
        administrator_certificate: [7; 32],
        administrator_revision: 1,
        evidence,
    };
    let deadline = time(root, 200);
    let cmd = QueryJournalCommand {
        route: pending.route.clone(),
        operation_id: intent.operation_id().unwrap(),
        intent_sha256: QueryJournalCommand::intent_digest(&intent, deadline).unwrap(),
        intent,
        absolute_deadline: deadline,
        observed_at: time(root, 4),
        activation_version: 1,
        transport,
        archive_evidence: Some(empty_evidence(db, EXECUTION_OWNER_SCOPE)),
    };
    assert!(
        matches!(apply_replicated(sm,copies,entries,root,TypedCommand::QueryJournal(cmd)).await,
  TypedResponse::QueryJournal(r) if matches!(r.outcome,QueryJournalOutcome::Qualified{..}))
    );
}
pub(crate) struct QualifiedExecutionFixture {
    pub root: QualifiedRootFixture,
    pub route: MetaScopeRoute,
    pub coordinator: CoordinatorFence,
    pub certificate: [u8; 32],
    pub enrollment_revision: u64,
    pub task_window_certificate: [u8; 32],
    pub task_window_enrollment_revision: u64,
}
impl QualifiedExecutionFixture {
    pub(crate) fn command(
        &self,
        db: &GroupDb,
        op: &[u8],
        execution: &str,
        action: ExecutionAction,
        at: i64,
        deadline: i64,
    ) -> TypedCommand {
        let intent = ExecutionOwnerIntent {
            operation_id: op.to_vec(),
            execution_id: execution.into(),
            owner: self.coordinator.clone(),
            absolute_deadline: time(&self.root, deadline),
            action,
        };
        let command = ExecutionOwnerCommand::from_intent(
            &intent,
            self.route.clone(),
            self.certificate,
            self.enrollment_revision,
            time(&self.root, at),
            1,
            Some(empty_evidence(db, EXECUTION_OWNER_SCOPE)),
        )
        .unwrap();
        TypedCommand::ExecutionOwner(command)
    }
    pub(crate) async fn operation(
        &mut self,
        db: &GroupDb,
        sm: &RaftReplica,
        op: &[u8],
        execution: &str,
        action: ExecutionAction,
        at: i64,
        deadline: i64,
    ) -> TypedResponse {
        let command = self.command(db, op, execution, action, at, deadline);
        apply(sm, &mut self.root, command).await
    }
    pub(crate) async fn operation_replicated(
        &mut self,
        db: &GroupDb,
        sm: &RaftReplica,
        copies: &[(GroupPlacementIdentity, &mut RaftReplica)],
        entries: &mut Vec<openraft::type_config::alias::EntryOf<crate::codec::MetaConfig>>,
        op: &[u8],
        execution: &str,
        action: ExecutionAction,
        at: i64,
        deadline: i64,
    ) -> TypedResponse {
        let command = self.command(db, op, execution, action, at, deadline);
        apply_replicated(sm, copies, entries, &mut self.root, command).await
    }
}
#[allow(clippy::too_many_arguments)]
pub(crate) async fn qualify_execution_domain(
    db: &GroupDb,
    sm: &mut RaftReplica,
    place: &GroupPlacementIdentity,
    root: QualifiedRootFixture,
    member: MembershipLimits,
    snapshot: SnapshotLimits,
    apply_limits: ApplyLimits,
    provider: &rustls::crypto::CryptoProvider,
) -> QualifiedExecutionFixture {
    let mut entries = Vec::new();
    qualify_execution_domain_replicated(
        db,
        sm,
        place,
        &mut [],
        &mut entries,
        root,
        member,
        snapshot,
        apply_limits,
        provider,
    )
    .await
}
#[allow(clippy::too_many_arguments)]
pub(crate) async fn qualify_execution_domain_replicated(
    db: &GroupDb,
    sm: &mut RaftReplica,
    place: &GroupPlacementIdentity,
    copies: &mut [(GroupPlacementIdentity, &mut RaftReplica)],
    entries: &mut Vec<openraft::type_config::alias::EntryOf<crate::codec::MetaConfig>>,
    root: QualifiedRootFixture,
    member: MembershipLimits,
    snapshot: SnapshotLimits,
    apply_limits: ApplyLimits,
    provider: &rustls::crypto::CryptoProvider,
) -> QualifiedExecutionFixture {
    qualify_execution_domain_replicated_with_receipts(
        db,
        sm,
        place,
        copies,
        entries,
        root,
        member,
        snapshot,
        apply_limits,
        provider,
        32,
    )
    .await
}
#[allow(clippy::too_many_arguments)]
#[inline(never)]
pub(crate) fn qualify_execution_domain_replicated_with_receipts<'a, 'b: 'a>(
    db: &'a GroupDb,
    sm: &'a mut RaftReplica,
    place: &'a GroupPlacementIdentity,
    copies: &'a mut [(GroupPlacementIdentity, &'b mut RaftReplica)],
    entries: &'a mut Vec<openraft::type_config::alias::EntryOf<crate::codec::MetaConfig>>,
    root: QualifiedRootFixture,
    member: MembershipLimits,
    snapshot: SnapshotLimits,
    apply_limits: ApplyLimits,
    provider: &'a rustls::crypto::CryptoProvider,
    receipt_count: u64,
) -> ::std::pin::Pin<Box<dyn ::std::future::Future<Output = QualifiedExecutionFixture> + Send + 'a>>
{
    qualify_execution_domain_fixture(
        db,
        sm,
        place,
        copies,
        entries,
        root,
        member,
        snapshot,
        apply_limits,
        provider,
        receipt_count,
        SourceFixture::Standard,
    )
}
fn quota_fixture_principal(group: u8) -> String {
    format!("p{group:02}{}", "😀".repeat(252))
}
/// Only the directed full-quota Native fixture adds these controlled original
/// members and re-signs its newly derived original immutable manifest.
fn full_sql_quota_fixture(policy: &mut SourceScopePolicy, page: &mut SourceBootstrapImportPage) {
    use meta_protocol::{
        source::acl::{AclCell, TenantMembership},
        source::bootstrap::import::SourceBootstrapCell,
    };
    for group in 0..16u8 {
        page.rows.push(SourceBootstrapCell::Acl(AclCell::Membership(
            TenantMembership {
                tenant: "tenant-a".into(),
                principal: quota_fixture_principal(group),
                role: "writer".into(),
            },
        )));
    }
    rebuild_source_roster(policy, page);
}

fn rebuild_source_roster(policy: &mut SourceScopePolicy, page: &mut SourceBootstrapImportPage) {
    use meta_protocol::source::policy::InitialSourceRoster;
    use sha2::{Digest, Sha256};
    page.rows
        .sort_by_key(|r| r.encode_selected(1, 1).unwrap().0);
    let mut roster = InitialSourceRoster::new();
    let (mut max_key, mut max_value) = (0, 0);
    let mut manifest = b"PANGROVA-CONTROLLED-ORIGINAL-SOURCE-FIXTURE-V17\0".to_vec();
    manifest.extend((page.rows.len() as u64).to_be_bytes());
    for row in &page.rows {
        let (key, raw) = row.encode_selected(1, 1).unwrap();
        let relative = &key[9..];
        roster.observe(relative, &raw).unwrap();
        max_key = max_key.max(key.len());
        max_value = max_value.max(raw.len());
        manifest.extend((relative.len() as u32).to_be_bytes());
        manifest.extend(relative);
        manifest.extend((raw.len() as u32).to_be_bytes());
        manifest.extend(raw);
    }
    let (hash, records, bytes) = roster.finish();
    let sha: [u8; 32] = Sha256::digest(&manifest).into();
    let hex = sha.iter().map(|b| format!("{b:02x}")).collect::<String>();
    let a = &mut policy.initial_authority;
    a.semantic_roster_sha256 = hash;
    a.records = records;
    a.bytes = bytes;
    a.max_key_bytes = max_key as u64;
    a.max_value_bytes = max_value as u64;
    a.exact_manifest.object_key = format!("private/import/fixture/{hex}.pb");
    a.exact_manifest.version_id = format!("fixture-{hex}");
    a.exact_manifest.size_bytes = i64::try_from(manifest.len()).unwrap();
    a.exact_manifest.content_sha256 = sha;
    page.verified_original_authority = a.clone();
}
#[derive(Clone, Copy)]
pub(in crate::replica) enum SourceFixture {
    Standard,
    Semantic,
    Rules(bool),
    ManagedCatalog(&'static str),
    GeneratedIceberg,
    Privilege,
    Embedding,
    TenantAdmin,
    IncompletePage,
    FullQuota,
    ImportedAdmission(fn() -> meta_protocol::source::query::OriginalQueryAdmission),
    TenantLimits(meta_protocol::source::acl::TenantQueryLimits),
    ReceiptLimit(u32),
    SessionDomainLimit(u64),
}

#[allow(clippy::too_many_arguments)]
#[inline(never)]
pub(in crate::replica) fn qualify_execution_domain_fixture<'a, 'b: 'a>(
    db: &'a GroupDb,
    sm: &'a mut RaftReplica,
    place: &'a GroupPlacementIdentity,
    copies: &'a mut [(GroupPlacementIdentity, &'b mut RaftReplica)],
    entries: &'a mut Vec<openraft::type_config::alias::EntryOf<crate::codec::MetaConfig>>,
    mut root: QualifiedRootFixture,
    member: MembershipLimits,
    snapshot: SnapshotLimits,
    apply_limits: ApplyLimits,
    provider: &'a rustls::crypto::CryptoProvider,
    receipt_count: u64,
    source: SourceFixture,
) -> ::std::pin::Pin<Box<dyn ::std::future::Future<Output = QualifiedExecutionFixture> + Send + 'a>>
{
    Box::pin(async move {
        // Use the earlier independent actual typed source fixture bytes. The
        // original authority bodies are controlled fixture data, not cloud audit
        // evidence. Every current pending signature is freshly verified here.
        let (_, mut policy) = SourceScopePolicy::decode(&hex(source_vectors::POLICY)).unwrap();
        let mut page = SourceBootstrapImportPage::decode(&hex(source_vectors::PAGE)).unwrap();
        if let SourceFixture::ManagedCatalog(provider) = source {
            ddl::configure_catalog(&mut policy, &mut page, provider);
        }
        if matches!(source, SourceFixture::GeneratedIceberg) {
            ddl::configure_catalog(&mut policy, &mut page, "iceberg");
        }
        if matches!(
            source,
            SourceFixture::Embedding | SourceFixture::GeneratedIceberg
        ) {
            embedding::configure(&mut policy, &mut page);
            ai_model::configure(&mut policy, &mut page);
        }
        if matches!(source, SourceFixture::Privilege) {
            privilege::configure(&mut policy, &mut page);
        }
        if matches!(source, SourceFixture::TenantAdmin) {
            tenant::configure(&mut policy, &mut page);
        }
        if let SourceFixture::Rules(named) = source {
            rules::configure(&mut policy, &mut page, named);
        }
        if matches!(source, SourceFixture::Semantic) {
            semantic::configure(&mut policy, &mut page);
        }
        if matches!(source, SourceFixture::FullQuota) {
            full_sql_quota_fixture(&mut policy, &mut page);
        }
        if let SourceFixture::SessionDomainLimit(limit) = source {
            use meta_protocol::source::{
                acl::{AclCell, TenantMembership},
                bootstrap::import::SourceBootstrapCell,
            };
            for i in page.rows.len()..62 {
                page.rows.push(SourceBootstrapCell::Acl(AclCell::Membership(
                    TenantMembership {
                        tenant: "tenant-a".into(),
                        principal: format!("capacity-{i}"),
                        role: "writer".into(),
                    },
                )));
            }
            rebuild_source_roster(&mut policy, &mut page);
            policy.maximum_records = limit;
            policy.catalog_baseline_max_records = policy.catalog_baseline_max_records.min(limit);
        }
        if let SourceFixture::ImportedAdmission(row) = source {
            use meta_protocol::source::bootstrap::import::SourceBootstrapCell;
            page.rows.push(SourceBootstrapCell::Admission(row()));
            rebuild_source_roster(&mut policy, &mut page);
        }
        if let SourceFixture::TenantLimits(limits) = source {
            use meta_protocol::source::{acl::AclCell, bootstrap::import::SourceBootstrapCell};
            let tenant = page
                .rows
                .iter_mut()
                .find_map(|row| match row {
                    SourceBootstrapCell::Acl(AclCell::Tenant(t)) if t.tenant == "tenant-a" => {
                        Some(t)
                    }
                    _ => None,
                })
                .unwrap();
            tenant.query_limits = limits;
            rebuild_source_roster(&mut policy, &mut page);
        }
        // The old 16 MiB fixture rejected the very first real source provision.
        // Prove the reason against the actual selected signed root reservation,
        // exact signed source domain/watch maxima and canonical recovery slots,
        // even before the remaining mandatory source proof/control rows.
        let g = generation(db);
        let (_, group_capacity) = meta_protocol::root::scope::GroupScopeCapacity::decode(&value(
            db,
            Family::State,
            &meta_protocol::root::scope::group_capacity_key(g).unwrap(),
        ))
        .unwrap();
        let mut source_spec = spec(
            RegistryProvisionPolicy::SecuritySourcePublication(policy.clone()),
            "fixture/source-archive",
            30,
        );
        match source {
            SourceFixture::Standard
            | SourceFixture::IncompletePage
            | SourceFixture::ImportedAdmission(_)
            | SourceFixture::SessionDomainLimit(_)
            | SourceFixture::TenantLimits(_) => {}
            SourceFixture::FullQuota
            | SourceFixture::Semantic
            | SourceFixture::ManagedCatalog(_)
            | SourceFixture::GeneratedIceberg
            | SourceFixture::Embedding
            | SourceFixture::Privilege
            | SourceFixture::TenantAdmin
            | SourceFixture::Rules(_) => source_spec.receipt_budget.max_count = 160,
            SourceFixture::ReceiptLimit(max) => {
                source_spec.receipt_budget.max_receipt_payload = max
            }
        }
        let (_, recovery_bytes) = meta_protocol::snapshot::grant::scope_recovery_capacity(
            SECURITY_SOURCE_PUBLICATION_SCOPE,
        )
        .unwrap();
        let source_lower_bound = group_capacity
            .reserved_bytes
            .checked_add(policy.maximum_bytes)
            .and_then(|v| v.checked_add(policy.initial_watch().ok()?.max_bytes))
            .and_then(|v| v.checked_add(recovery_bytes))
            .and_then(|v| v.checked_add(source_spec.receipt_budget.max_bytes))
            .unwrap();
        assert!(
            source_lower_bound > 16 * 1024 * 1024,
            "old physical stream bound must be insufficient: {source_lower_bound}"
        );
        assert!(
            source_lower_bound <= group_capacity.max_bytes
                && group_capacity.max_bytes <= snapshot.max_stream_bytes,
            "complete signed source capacity must fit the physical fixture"
        );
        let (_, mut config) =
            InstallCatalogConfigQualification::decode(&hex(source_vectors::CONFIG)).unwrap();
        config.scope_policy_sha256 = policy.commitment().unwrap();
        let pending = root::begin_scope_replicated(
            db,
            sm,
            place,
            copies,
            entries,
            &mut root,
            source_spec,
            b"create-source".to_vec(),
        )
        .await;
        let g = generation(db);
        let actor_raw = value(
            db,
            Family::State,
            &meta_protocol::root::directory::actor_enrollment_key(g, [7; 32]).unwrap(),
        );
        let (_, actor) = RootActorEnrollment::decode(&actor_raw).unwrap();
        let process = meta_protocol::root::directory::RootActorProcess::for_actor(&actor).unwrap();
        let process_raw = value(db, Family::State, &process.key(g).unwrap());
        let transport_actor =
            meta_protocol::source::transport::SourceTransportActor::from_selected(
                &RootActorRole::Administrator,
                root.route.clone(),
                root.route.clone(),
                &pending.route,
                [7; 32],
                &actor_raw,
                &process_raw,
                id(root.next_index - 1),
            )
            .unwrap();
        let mut command = SourceAuthorityCommand {
            transport_actor,
            route: pending.route.clone(),
            operation_id: b"catalog-config".to_vec(),
            absolute_deadline: time(&root, 200),
            intent: SourceIntent::QualifyCatalogConfig(config.clone()),
            intent_sha256: [0; 32],
            observed_at: time(&root, 4),
            activation_version: 1,
            archive_evidence: Some(empty_evidence(db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
        };
        config.administrator_certificate_sha256 = [7; 32];
        config.administrator_enrollment_revision = 1;
        config.verify(&policy, provider).unwrap();
        command.intent = SourceIntent::QualifyCatalogConfig(config);
        command.intent_sha256 = command.digest().unwrap();
        assert!(
            matches!(apply_replicated(sm,copies,entries,&mut root,TypedCommand::SourceAuthority(command)).await,TypedResponse::SourceAuthority(r) if matches!(r.outcome,SourceOutcome::CatalogConfigQualified{..}))
        );
        page.pending = pending.clone();
        page.policy_sha256 = policy.commitment().unwrap();
        page.signature = fixture_sign(provider, &page.canonical_signed_body().unwrap());
        page.verify(&pending, &policy, id(root.next_index - 1), provider)
            .unwrap();
        let intent = SourceBootstrapIntent {
            administrator_certificate: [7; 32],
            administrator_revision: 1,
            absolute_deadline: time(&root, 200),
            target_route: pending.route.clone(),
            action: SourceBootstrapAction::ImportPage(page.clone()),
        };
        if matches!(source, SourceFixture::IncompletePage) {
            use meta_protocol::source::{
                bootstrap::import::source_bootstrap_import_progress_key,
                budget::source_domain_budget_key,
            };
            let mut incomplete = page.clone();
            assert_eq!(policy.initial_authority.pages, 1);
            assert!(incomplete.rows.len() > 1);
            incomplete.rows.pop();
            use meta_protocol::source::{
                bootstrap::import::SourceBootstrapCell,
                session::{SqlSessionCell, SqlTenantRoster},
            };
            let mut swapped = page.clone();
            let row = swapped
                .rows
                .iter_mut()
                .find(|r| {
                    matches!(
                        r,
                        SourceBootstrapCell::Session(SqlSessionCell::TenantRoster(_))
                    )
                })
                .unwrap();
            *row = SourceBootstrapCell::Session(SqlSessionCell::TenantRoster(
                SqlTenantRoster::empty("tenant-b").unwrap(),
            ));
            swapped
                .rows
                .sort_by_key(|r| r.encode_selected(1, 1).unwrap().0);
            assert_eq!(
                swapped.encode().unwrap().len(),
                page.encode().unwrap().len()
            );
            for mut incomplete in [incomplete, swapped] {
                incomplete.signature =
                    fixture_sign(provider, &incomplete.canonical_signed_body().unwrap());
                incomplete
                    .verify(&pending, &policy, id(root.next_index - 1), provider)
                    .unwrap();
                let bad = SourceBootstrapIntent {
                    action: SourceBootstrapAction::ImportPage(incomplete),
                    ..intent.clone()
                };
                let op = bad.operation_id().unwrap();
                assert_eq!(op, intent.operation_id().unwrap());
                let cmd = SourceBootstrapCommand::from_intent(
                    &bad,
                    root.route.clone(),
                    time(&root, 4),
                    1,
                    Some(empty_evidence(db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
                )
                .unwrap();
                let scope = SECURITY_SOURCE_PUBLICATION_SCOPE;
                let revision = root.next_index;
                let key = page.rows[0].encode_selected(g, revision).unwrap().0;
                let selected = [
                    (Family::State, source_domain_budget_key(g).unwrap()),
                    (
                        Family::State,
                        source_bootstrap_import_progress_key(g).unwrap(),
                    ),
                    (Family::State, state::receipt_budget_key(g, scope).unwrap()),
                    (
                        Family::Auxiliary,
                        state::receipt_key(g, scope, &op).unwrap(),
                    ),
                    (Family::State, key),
                ];
                let read = || {
                    selected
                        .iter()
                        .map(|(f, k)| db.read(*f, k).unwrap())
                        .collect::<Vec<_>>()
                };
                let before = read();
                let digest = cmd.intent_sha256;
                let response = apply_replicated(
                    sm,
                    copies,
                    entries,
                    &mut root,
                    TypedCommand::SourceBootstrap(cmd),
                )
                .await;
                assert_eq!(
                    response,
                    TypedResponse::RootActorRejected {
                        operation_id: op,
                        intent_sha256: digest,
                        applied_revision: revision,
                        reason: meta_protocol::root::actor::RootActorRejection::Conflict,
                    }
                );
                assert_eq!(read(), before);
            }
        }
        let cmd = SourceBootstrapCommand::from_intent(
            &intent,
            root.route.clone(),
            time(&root, 4),
            1,
            Some(empty_evidence(db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
        )
        .unwrap();
        assert!(
            matches!(apply_replicated(sm,copies,entries,&mut root,TypedCommand::SourceBootstrap(cmd)).await,TypedResponse::SourceAuthority(r) if matches!(r.outcome,SourceOutcome::BootstrapPage{..}))
        );
        let mut evidence = SourceBootstrapEvidence {
            pending: pending.clone(),
            observed_cut: id(root.next_index - 1),
            policy_sha256: policy.commitment().unwrap(),
            verified_original_authority: policy.initial_authority.clone(),
            signer_key: page.signer_key,
            signature: [1; 64],
        };
        evidence.signature = fixture_sign(provider, &evidence.canonical_signed_body().unwrap());
        evidence
            .verify(&pending, &policy, id(root.next_index - 1), provider)
            .unwrap();
        let complete = SourceBootstrapIntent {
            action: SourceBootstrapAction::VerifyComplete(evidence),
            ..intent
        };
        let cmd = SourceBootstrapCommand::from_intent(
            &complete,
            root.route.clone(),
            time(&root, 4),
            1,
            Some(empty_evidence(db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
        )
        .unwrap();
        assert!(
            matches!(apply_replicated(sm,copies,entries,&mut root,TypedCommand::SourceBootstrap(cmd)).await,TypedResponse::SourceAuthority(r) if matches!(r.outcome,SourceOutcome::BootstrapComplete{..}))
        );
        root::finish_scope_replicated(
            db, sm, place, copies, entries, member, snapshot, &mut root, pending,
        )
        .await;
        let pending = root::begin_scope_replicated(
            db,
            sm,
            place,
            copies,
            entries,
            &mut root,
            spec(
                RegistryProvisionPolicy::Coordinator(CoordinatorRegistryBudget {
                    max_lease_ms: 60_000,
                    max_members: 4,
                    max_retired: 8,
                    max_credentials: 12,
                    max_bytes: 256 * 1024,
                    members: 0,
                    retired: 0,
                    credentials: 0,
                    bytes: 0,
                }),
                "fixture/coord-archive",
                31,
            ),
            b"create-coordinator".to_vec(),
        )
        .await;
        root::finish_scope_replicated(
            db, sm, place, copies, entries, member, snapshot, &mut root, pending,
        )
        .await;
        let (journal_provider, journal_evidence) = journal_provider_fixture(provider);
        let task_window =
            snapshot.supported_features & meta_protocol::task::window::FEATURE_TASK_WINDOW != 0;
        let budget = ExecutionOwnerBudget {
            max_anchors: 8,
            max_protections: 16,
            max_windows: 16,
            max_windows_per_execution: 4,
            max_bytes: 1024 * 1024,
            max_lease_millis: 60_000,
            anchors: 0,
            protections: 0,
            windows: 0,
            bytes: 0,
            max_journal_records: 16,
            max_journal_bytes: 512 * 1024,
            max_journal_event_bytes: journal_provider.maximum_event_bytes,
            journal_records: 0,
            journal_bytes: 0,
            journal_reserved_bytes: 0,
            max_task_windows: if task_window { 4 } else { 0 },
            max_task_window_slots: if task_window { 16 } else { 0 },
            max_task_window_credits: if task_window { 256 } else { 0 },
            task_windows: 0,
            task_window_slots: 0,
            task_window_credits: 0,
            released_task_records: 0,
            table_terms: 0,
        };
        let mut execution_spec = spec(
            RegistryProvisionPolicy::ExecutionOwner {
                budget,
                journal_provider,
            },
            "fixture/execution-archive",
            32,
        );
        execution_spec.receipt_budget.max_count = receipt_count.max(MIN_EXECUTION_RECEIPTS);
        let policy_sha256 = execution_spec.commitment().unwrap();
        let pending = root::begin_scope_replicated(
            db,
            sm,
            place,
            copies,
            entries,
            &mut root,
            execution_spec,
            b"create-execution".to_vec(),
        )
        .await;
        qualify_journal_provider_pending(
            db,
            sm,
            copies,
            entries,
            &mut root,
            &pending,
            policy_sha256,
            journal_evidence,
        )
        .await;
        root::finish_scope_replicated(
            db, sm, place, copies, entries, member, snapshot, &mut root, pending,
        )
        .await;
        let cert = [13; 32];
        let identity = CoordinatorIdentity {
            coordinator_id: "execution-coordinator".into(),
            incarnation: "execution-inc".into(),
        };
        let mut result = qualify_execution_coordinator(
            db,
            sm,
            copies,
            entries,
            root,
            apply_limits,
            identity,
            cert,
            None,
            "",
            if matches!(source, SourceFixture::Rules(_)) {
                &["lake", "warehouse"]
            } else {
                &["lake"]
            },
        )
        .await;
        if receipt_count < MIN_EXECUTION_RECEIPTS {
            // Provision the full production policy, then use genuine typed
            // empty-roster operations to leave the exact requested allowance.
            let g = generation(db);
            let (_, budget) = ReceiptBudget::decode(&value(
                db,
                Family::State,
                &state::receipt_budget_key(g, EXECUTION_OWNER_SCOPE).unwrap(),
            ))
            .unwrap();
            let desired = receipt_count;
            let fill = budget
                .max_count
                .checked_sub(budget.used_count + budget.reserved_count + desired)
                .unwrap();
            for n in 0..fill {
                let operation = format!("original-capacity-setup-{n}");
                let response = result
                    .operation_replicated(
                        db,
                        sm,
                        copies,
                        entries,
                        operation.as_bytes(),
                        "",
                        ExecutionAction::RenewOwned { lease_millis: 7000 },
                        4,
                        50,
                    )
                    .await;
                assert!(
                    matches!(response,TypedResponse::ExecutionOwner(r) if matches!(&r.outcome,ExecutionOwnerOutcome::RenewedOwned{anchors} if anchors.is_empty()))
                );
            }
        }
        result
    })
}
/// Register an independent credential and publish an actual catalog baseline.
pub(in crate::replica) async fn qualify_execution_coordinator(
    db: &GroupDb,
    sm: &RaftReplica,
    copies: &[(GroupPlacementIdentity, &mut RaftReplica)],
    entries: &mut Vec<openraft::type_config::alias::EntryOf<crate::codec::MetaConfig>>,
    mut root: QualifiedRootFixture,
    apply_limits: ApplyLimits,
    identity: CoordinatorIdentity,
    cert: [u8; 32],
    expected: Option<CoordinatorFence>,
    operation_suffix: &str,
    expected_catalogs: &[&str],
) -> QualifiedExecutionFixture {
    let active = |scope: &[u8]| {
        root.active_scopes
            .iter()
            .find(|r| r.scope_id == scope)
            .unwrap()
            .clone()
    };
    let route = active(EXECUTION_OWNER_SCOPE);
    let registry = active(COORDINATOR_REGISTRY_SCOPE);
    let source = active(SECURITY_SOURCE_PUBLICATION_SCOPE);
    let mut scopes = vec![
        registry.scope_id.clone(),
        source.scope_id.clone(),
        route.scope_id.clone(),
    ];
    scopes.sort();
    let enrollment = RootActorEnrollment {
        qualified_worker_pool_id: None,
        cluster_incarnation: route.cluster_incarnation.clone(),
        certificate_sha256: cert,
        role: RootActorRole::Coordinator,
        logical_id: identity.coordinator_id.clone(),
        process_incarnation: identity.incarnation.clone(),
        worker_admission_domain_id: None,
        root_authority_epoch: root.route.authority_epoch,
        registry_authority_epoch: registry.authority_epoch,
        active: true,
        allowed_scopes: scopes,
    };
    let intent = RootActorIntent {
        operation_id: format!("enroll-execution-coordinator{operation_suffix}").into_bytes(),
        administrator_certificate: [7; 32],
        administrator_revision: 1,
        absolute_deadline: time(&root, 200),
        change: RootActorChange::Enroll(enrollment),
    };
    let cmd = RootActorCommand {
        route: root.route.clone(),
        intent_sha256: intent.digest().unwrap(),
        intent,
        observed_at: time(&root, 4),
        activation_version: 1,
        archive_evidence: Some(root.evidence.clone()),
    };
    let enroll = match apply_replicated(
        sm,
        copies,
        entries,
        &mut root,
        TypedCommand::RootActor(cmd),
    )
    .await
    {
        TypedResponse::RootActor(r) => r,
        other => panic!("actual root Coordinator enrollment {other:?}"),
    };
    // Independent TaskWindow role credential bound to the same Coordinator
    // process identity; never the ordinary Coordinator certificate.
    let mut task_window_cert = cert;
    task_window_cert[0] ^= 0x80;
    let task_window_enrollment = RootActorEnrollment {
        qualified_worker_pool_id: None,
        cluster_incarnation: route.cluster_incarnation.clone(),
        certificate_sha256: task_window_cert,
        role: RootActorRole::TaskWindow,
        logical_id: identity.coordinator_id.clone(),
        process_incarnation: identity.incarnation.clone(),
        worker_admission_domain_id: None,
        root_authority_epoch: root.route.authority_epoch,
        registry_authority_epoch: route.authority_epoch,
        active: true,
        allowed_scopes: vec![EXECUTION_OWNER_SCOPE.to_vec()],
    };
    let task_window_intent = RootActorIntent {
        operation_id: format!("enroll-execution-task-window{operation_suffix}").into_bytes(),
        administrator_certificate: [7; 32],
        administrator_revision: 1,
        absolute_deadline: time(&root, 200),
        change: RootActorChange::Enroll(task_window_enrollment),
    };
    let task_window_cmd = RootActorCommand {
        route: root.route.clone(),
        intent_sha256: task_window_intent.digest().unwrap(),
        intent: task_window_intent,
        observed_at: time(&root, 4),
        activation_version: 1,
        archive_evidence: Some(root.evidence.clone()),
    };
    let task_window_enroll = match apply_replicated(
        sm,
        copies,
        entries,
        &mut root,
        TypedCommand::RootActor(task_window_cmd),
    )
    .await
    {
        TypedResponse::RootActor(r) => r,
        other => panic!("actual root TaskWindow enrollment {other:?}"),
    };
    let registration = CoordinatorRegistration {
        identity,
        host: "coordinator".into(),
        http_port: 9000,
        capabilities: None,
    };
    let intent = CoordinatorMembershipIntent {
        operation_id: format!("register-coordinator{operation_suffix}").into_bytes(),
        certificate_sha256: cert,
        enrollment_revision: enroll.applied_revision,
        absolute_deadline: time(&root, 200),
        action: CoordinatorMembershipAction::Register {
            registration: registration.clone(),
            expected,
            lease_millis: 60_000,
        },
    };
    let cmd = CoordinatorMembershipCommand::from_intent(
        &intent,
        registry.clone(),
        time(&root, 4),
        1,
        Some(empty_evidence(db, COORDINATOR_REGISTRY_SCOPE)),
    )
    .unwrap();
    let registered = match apply_replicated(
        sm,
        copies,
        entries,
        &mut root,
        TypedCommand::CoordinatorMembership(cmd),
    )
    .await
    {
        TypedResponse::CoordinatorMembership(r) => r,
        other => panic!("actual registered Coordinator {other:?}"),
    };
    assert_eq!(registered.lifecycle, CoordinatorLifecycle::Registered);
    let applied = id(root.next_index - 1);
    let g = generation(db);
    let mut seen = Vec::new();
    let roster = {
        let view = db.read_view().unwrap();
        meta_state_machine::catalog::baseline::scan_current_catalogs(
            &view,
            g,
            applied,
            apply_limits.scan_bytes,
            |descriptor, _| {
                seen.push(descriptor.name.clone());
                Ok(())
            },
        )
        .unwrap()
    };
    assert_eq!(seen, expected_catalogs);
    assert_eq!(roster.count as usize, expected_catalogs.len());
    let wm = meta_protocol::watch::WatchWatermark::decode(&value(
        db,
        Family::State,
        &meta_protocol::watch::watermark_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE).unwrap(),
    ))
    .unwrap();
    let baseline = CoordinatorCacheBaseline {
        catalog_route: source,
        applied,
        generation: g,
        activation_version: 1,
        newest: wm.newest,
        registration_revision: registered.static_revision,
        registration_sha256: registered.static_sha256,
        catalog_count: roster.count,
        catalog_roster_sha256: roster.digest,
    };
    let intent = CoordinatorMembershipIntent {
        operation_id: format!("mark-ready-coordinator{operation_suffix}").into_bytes(),
        action: CoordinatorMembershipAction::MarkReady {
            expected: registered.fence.clone(),
            baseline,
        },
        ..intent
    };
    let cmd = CoordinatorMembershipCommand::from_intent(
        &intent,
        registry,
        time(&root, 4),
        1,
        Some(empty_evidence(db, COORDINATOR_REGISTRY_SCOPE)),
    )
    .unwrap();
    let ready = match apply_replicated(
        sm,
        copies,
        entries,
        &mut root,
        TypedCommand::CoordinatorMembership(cmd),
    )
    .await
    {
        TypedResponse::CoordinatorMembership(r) => r,
        other => panic!("actual qualified Coordinator {other:?}"),
    };
    assert_eq!(ready.lifecycle, CoordinatorLifecycle::Ready);
    for (_, copy) in copies.iter() {
        assert_eq!(
            copy.qualification_records().await.unwrap(),
            sm.qualification_records().await.unwrap()
        );
    }
    QualifiedExecutionFixture {
        root,
        route,
        coordinator: ready.fence,
        certificate: cert,
        enrollment_revision: enroll.applied_revision,
        task_window_certificate: task_window_cert,
        task_window_enrollment_revision: task_window_enroll.applied_revision,
    }
}
struct Temp(PathBuf);
impl Drop for Temp {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}
#[tokio::test]
async fn actual_root_and_ordinary_global_tokens_and_authenticated_bulk_renewal() {
    let folder =
        std::env::temp_dir().join(format!("meta-v17-execution-native-{}", std::process::id()));
    let mut dir = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        dir.mode(0o700);
    }
    dir.create(&folder).unwrap();
    let temp = Temp(fs::canonicalize(folder).unwrap());
    let directory = GroupDirectory::new(&temp.0, std::ffi::OsStr::new("db")).unwrap();
    let place = GroupPlacementIdentity {
        cluster_incarnation: b"actual-execution-fixture".to_vec(),
        group_id: b"root".to_vec(),
        node_id: 1,
        storage_generation: 1,
    };
    let member = MembershipLimits {
        max_configs: 4,
        max_voters_per_config: 10,
        max_nodes: 20,
        max_endpoint_bytes: 128,
        max_payload_bytes: 4096,
    };
    let features =
        1 | 4 | 8 | 32 | 64 | 128 | meta_protocol::managed::format::MANAGED_SOURCE_FEATURES | 1024;
    let entry = EntryLimits {
        max_entry_payload_bytes: 4 * 1024 * 1024 + 256,
        max_command_bytes: 4 * 1024 * 1024,
        membership: member,
        supported_features: features,
    };
    let batch = BatchLimits::new(
        4096,
        16384,
        entry.max_encoded_entry_bytes().unwrap(),
        128 * 1024 * 1024,
    )
    .unwrap();
    let apply_limits = ApplyLimits {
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
        max_stream_bytes: FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES,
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
        uniqueness_bytes: usize::try_from(FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES).unwrap(),
    };
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let (db, mut sm) = RaftReplica::create_new(
        &directory,
        &place,
        batch,
        entry,
        apply_limits,
        snapshot,
        runtime,
        Arc::new(tokio::sync::Semaphore::new(2)),
        provider.clone(),
    )
    .await
    .unwrap();
    let initial =
        root::qualify_initial_root(&db, &mut sm, &place, member, apply_limits, snapshot).await;
    let mut f = qualify_execution_domain(
        &db,
        &mut sm,
        &place,
        initial,
        member,
        snapshot,
        apply_limits,
        &provider,
    )
    .await;
    let acquire = match f
        .operation(
            &db,
            &sm,
            b"acquire",
            "ordinary-execution",
            ExecutionAction::AcquireFresh {
                lease_millis: 20_000,
            },
            4,
            30,
        )
        .await
    {
        TypedResponse::ExecutionOwner(r) => r,
        other => panic!("actual ordinary execution acquisition {other:?}"),
    };
    let ExecutionOwnerOutcome::Anchor { anchor, .. } = acquire.outcome else {
        panic!("actual anchor receipt")
    };
    assert!(anchor.fencing_token > f.root.actor.actor.fencing_token);
    let renewal = match f
        .operation(
            &db,
            &sm,
            b"renew",
            "",
            ExecutionAction::RenewOwned {
                lease_millis: 20_000,
            },
            5,
            20,
        )
        .await
    {
        TypedResponse::ExecutionOwner(r) => r,
        other => panic!("actual atomic renewal {other:?}"),
    };
    assert!(
        matches!(&renewal.outcome,ExecutionOwnerOutcome::RenewedOwned{anchors} if anchors.len()==1&&anchors[0].execution_id==anchor.execution_id&&anchors[0].fencing_token==anchor.fencing_token)
    );
    assert_eq!(
        f.operation(
            &db,
            &sm,
            b"renew",
            "",
            ExecutionAction::RenewOwned {
                lease_millis: 20_000
            },
            6,
            20
        )
        .await,
        TypedResponse::ExecutionOwner(renewal.clone())
    );
    // Canonical exact reverse and eligibility index are updated to match the
    // forged ordinary anchor. The only defect is global duplicate root token.
    let before = sm.applied_state().await.unwrap();
    let original = sm.qualification_records().await.unwrap();
    let mut forged = original.clone();
    let key = state::authoritative_anchor_key(1, &anchor.execution_id).unwrap();
    let row = forged
        .iter_mut()
        .find(|(family, k, _)| *family == SnapshotFamily::State && k.as_slice() == &key[9..])
        .unwrap();
    let (ar, mut primary) = AnchorState::decode(&row.2).unwrap();
    primary.anchor.fencing_token = f.root.actor.actor.fencing_token;
    row.2 = primary.encode(ar).unwrap();
    let key = state::authoritative_owner_index_key(
        1,
        &primary.anchor.owner_id,
        &primary.anchor.owner_incarnation,
        &primary.anchor.execution_id,
    )
    .unwrap();
    let row = forged
        .iter_mut()
        .find(|(family, k, _)| *family == SnapshotFamily::Auxiliary && k.as_slice() == &key[9..])
        .unwrap();
    row.2 = OwnerIndex {
        token: primary.anchor.fencing_token,
        version: primary.version,
    }
    .encode(ar)
    .unwrap();
    let key = owner::protection_key(1, &primary.anchor.execution_id).unwrap();
    let (pr, protection) = ExecutionProtection::decode(
        &forged
            .iter()
            .find(|(family, k, _)| *family == SnapshotFamily::State && k.as_slice() == &key[9..])
            .unwrap()
            .2,
    )
    .unwrap();
    let expected = ExecutionExpiryIndex::for_selected(&primary, ar, &protection, pr)
        .unwrap()
        .unwrap();
    let key =
        owner::expiry_key(1, primary.anchor.expires_at, &primary.anchor.execution_id).unwrap();
    forged
        .iter_mut()
        .find(|(family, k, _)| *family == SnapshotFamily::Auxiliary && k.as_slice() == &key[9..])
        .unwrap()
        .2 = expected.encode().unwrap();
    let next = crate::replica::snapshot::fixture::admin::id(before.0.as_ref().unwrap().index + 1);
    let denied = match sm
        .fixture_snapshot(Some(next), before.1.clone(), forged)
        .await
    {
        Ok(s) => sm.install_snapshot(&s.meta, s.snapshot).await.unwrap_err(),
        Err(e) => e,
    };
    assert!(
        denied
            .to_string()
            .contains("snapshot duplicate globally issued execution fencing token"),
        "{denied}"
    );
    assert_eq!(sm.applied_state().await.unwrap(), before);
    assert_eq!(sm.qualification_records().await.unwrap(), original);
    drop(sm);
    drop(db);
}

async fn enroll_fixture_role(
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    scope: &MetaScopeRoute,
    role: RootActorRole,
    cert: [u8; 32],
    name: &str,
) -> u64 {
    let enrollment = RootActorEnrollment {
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
        absolute_deadline: time(&f.root, 200),
        change: RootActorChange::Enroll(enrollment),
    };
    let cmd = RootActorCommand {
        route: f.root.route.clone(),
        intent_sha256: intent.digest().unwrap(),
        intent,
        observed_at: time(&f.root, 4),
        activation_version: 1,
        archive_evidence: Some(f.root.evidence.clone()),
    };
    match apply(sm, &mut f.root, TypedCommand::RootActor(cmd)).await {
        TypedResponse::RootActor(r) => r.applied_revision,
        other => panic!("actual journal fixture role enrollment {other:?}"),
    }
}
fn transport_for_fixture(
    db: &GroupDb,
    f: &QualifiedExecutionFixture,
    role: RootActorRole,
    scope: &MetaScopeRoute,
    certificate: [u8; 32],
) -> meta_protocol::source::transport::SourceTransportActor {
    let g = generation(db);
    let actor_raw = value(
        db,
        Family::State,
        &meta_protocol::root::directory::actor_enrollment_key(g, certificate).unwrap(),
    );
    let (_, actor) = RootActorEnrollment::decode(&actor_raw).unwrap();
    let process = meta_protocol::root::directory::RootActorProcess::for_actor(&actor).unwrap();
    let process_raw = value(db, Family::State, &process.key(g).unwrap());
    let registry_scope = meta_protocol::source::transport::registry_scope(&role).unwrap();
    let (_, registry, _) = state::decode_route(&value(
        db,
        Family::State,
        &state::route_key(g, registry_scope).unwrap(),
    ))
    .unwrap();
    meta_protocol::source::transport::SourceTransportActor::from_selected(
        &role,
        f.root.route.clone(),
        registry,
        scope,
        certificate,
        &actor_raw,
        &process_raw,
        id(f.root.next_index - 1),
    )
    .unwrap()
}
async fn source_fixture_command(
    db: &GroupDb,
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    scope: &MetaScopeRoute,
    issuer: [u8; 32],
    intent: SourceIntent,
    operation_id: Vec<u8>,
    at: i64,
) -> TypedResponse {
    let transport_actor =
        transport_for_fixture(db, f, RootActorRole::AuthenticationIssuer, scope, issuer);
    let mut cmd = SourceAuthorityCommand {
        transport_actor,
        route: scope.clone(),
        operation_id,
        absolute_deadline: match &intent {
            SourceIntent::AttestSubject(subject) => subject.expires_at,
            _ => time(&f.root, 200),
        },
        intent,
        intent_sha256: [0; 32],
        observed_at: time(&f.root, at),
        activation_version: 1,
        archive_evidence: Some(empty_evidence(db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
    };
    cmd.intent_sha256 = cmd.digest().unwrap();
    apply(sm, &mut f.root, TypedCommand::SourceAuthority(cmd)).await
}
pub(in crate::replica) fn journal_fixture_command(
    db: &GroupDb,
    f: &QualifiedExecutionFixture,
    intent: QueryJournalIntent,
    at: i64,
    deadline: i64,
) -> QueryJournalCommand {
    use meta_protocol::journal::command::JournalTransportRole;
    let (role, certificate, _) = intent.transport_subject();
    let role = match role {
        JournalTransportRole::Coordinator => RootActorRole::Coordinator,
        JournalTransportRole::JournalProvider => RootActorRole::QueryJournalProvider,
        _ => panic!("ordinary journal fixture"),
    };
    let transport = transport_for_fixture(db, f, role, &f.route, certificate);
    let absolute_deadline = time(&f.root, deadline);
    QueryJournalCommand {
        route: f.route.clone(),
        operation_id: intent.operation_id().unwrap(),
        intent_sha256: QueryJournalCommand::intent_digest(&intent, absolute_deadline).unwrap(),
        intent,
        absolute_deadline,
        observed_at: time(&f.root, at),
        activation_version: 1,
        transport,
        archive_evidence: Some(empty_evidence(db, EXECUTION_OWNER_SCOPE)),
    }
}
#[tokio::test]
async fn actual_selected_sql_roster_fills_original_128_at_required_scan_capacity() {
    use meta_protocol::source::session::{
        self as sql, SessionActor, SqlOwner, SqlProperties, SqlSessionIntent, SqlSessionMutation,
    };
    let folder = std::env::temp_dir().join(format!(
        "meta-v17-sql-full-quota-native-{}",
        std::process::id()
    ));
    let mut dir = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        dir.mode(0o700);
    }
    dir.create(&folder).unwrap();
    let temp = Temp(fs::canonicalize(folder).unwrap());
    let directory = GroupDirectory::new(&temp.0, std::ffi::OsStr::new("db")).unwrap();
    let place = GroupPlacementIdentity {
        cluster_incarnation: b"actual-full-sql-quota".to_vec(),
        group_id: b"root".to_vec(),
        node_id: 1,
        storage_generation: 1,
    };
    let membership = MembershipLimits {
        max_configs: 4,
        max_voters_per_config: 10,
        max_nodes: 20,
        max_endpoint_bytes: 128,
        max_payload_bytes: 4096,
    };
    let features =
        1 | 4 | 8 | 32 | 64 | 128 | meta_protocol::managed::format::MANAGED_SOURCE_FEATURES | 1024;
    let entry = EntryLimits {
        max_entry_payload_bytes: 4 * 1024 * 1024 + 256,
        max_command_bytes: 4 * 1024 * 1024,
        membership,
        supported_features: features,
    };
    let batch = BatchLimits::new(
        4096,
        16384,
        entry.max_encoded_entry_bytes().unwrap(),
        128 * 1024 * 1024,
    )
    .unwrap();
    let (scan_records, scan_bytes) =
        meta_protocol::source::policy::sql_roster_required_scan_bounds().unwrap();
    assert_eq!(scan_records, 145);
    assert!(
        meta_protocol::source::policy::require_sql_roster_scan_capacity(64, scan_bytes).is_err()
    );
    let apply_limits = ApplyLimits {
        max_anchors: 8,
        max_receipt_bytes: 32768,
        scan_records,
        scan_bytes,
    };
    let snapshot = SnapshotLimits {
        membership,
        supported_features: features,
        max_manifest_bytes: 8192,
        max_records: 8192,
        max_stream_bytes: FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES,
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
        uniqueness_bytes: usize::try_from(FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES).unwrap(),
    };
    // The actual complete root snapshot admits larger canonical coverage
    // records than the SQL-only selected roster bound. Derive the smallest
    // jointly qualified byte grant with the original configuration checker;
    // keep the exact independent SQL scan record limit and negative.
    let scan_bytes = crate::replica::snapshot::qualification_min_scan_bytes(
        batch,
        entry,
        apply_limits,
        snapshot,
        runtime,
        8 * 1024 * 1024,
    )
    .unwrap();
    let apply_limits = ApplyLimits {
        scan_bytes,
        ..apply_limits
    };
    assert_eq!(apply_limits.scan_records, 145);
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let (db, mut sm) = RaftReplica::create_new(
        &directory,
        &place,
        batch,
        entry,
        apply_limits,
        snapshot,
        runtime,
        Arc::new(tokio::sync::Semaphore::new(2)),
        provider.clone(),
    )
    .await
    .unwrap();
    let initial =
        root::qualify_initial_root(&db, &mut sm, &place, membership, apply_limits, snapshot).await;
    let mut f = qualify_execution_domain_fixture(
        &db,
        &mut sm,
        &place,
        &mut [],
        &mut Vec::new(),
        initial,
        membership,
        snapshot,
        apply_limits,
        &provider,
        32,
        SourceFixture::FullQuota,
    )
    .await;
    let g = generation(&db);
    let (_, source, _) = state::decode_route(&value(
        &db,
        Family::State,
        &state::route_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE).unwrap(),
    ))
    .unwrap();
    let issuer_cert = [61; 32];
    let issuer_rev = enroll_fixture_role(
        &sm,
        &mut f,
        &source,
        RootActorRole::AuthenticationIssuer,
        issuer_cert,
        "full-quota-original-issuer",
    )
    .await;
    let open_for = |principal: String, n: u8| SqlSessionIntent {
        actor: SessionActor {
            owner: SqlOwner {
                tenant: "tenant-a".into(),
                principal,
            },
            issuer_certificate_sha256: issuer_cert,
            enrollment_revision: issuer_rev,
        },
        mutation: SqlSessionMutation::Open {
            session_id: [n; 16],
            open_key_sha256: [n; 32],
            properties: SqlProperties(vec![]),
            lifetime_ms: 60_000,
        },
    };
    let used = || {
        ReceiptBudget::decode(&value(
            &db,
            Family::State,
            &state::receipt_budget_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE).unwrap(),
        ))
        .unwrap()
        .1
        .used_count
    };
    for group in 0..16u8 {
        for j in 1..=8u8 {
            let n = group * 8 + j;
            let open = open_for(quota_fixture_principal(group), n);
            let response = source_fixture_command(
                &db,
                &sm,
                &mut f,
                &source,
                issuer_cert,
                SourceIntent::SqlSession(open.clone()),
                open.shared_operation_id().unwrap(),
                4,
            )
            .await;
            assert!(
                matches!(&response,TypedResponse::SourceAuthority(r) if matches!(&r.outcome,SourceOutcome::SqlSession{session_id,revision:0,..} if *session_id==[n;16])),
                "original full tenant session {n}: {response:?}"
            );
        }
        if group == 0 {
            let n = used();
            let ninth = open_for(quota_fixture_principal(0), 129);
            let denied = source_fixture_command(
                &db,
                &sm,
                &mut f,
                &source,
                issuer_cert,
                SourceIntent::SqlSession(ninth.clone()),
                ninth.shared_operation_id().unwrap(),
                4,
            )
            .await;
            assert!(!matches!(denied, TypedResponse::SourceAuthority(_)));
            assert!(matches!(denied, TypedResponse::SourceAuthorityRejected {
                reason: meta_protocol::source::publication::SourceAuthorityRejection::SqlSessionActiveQuota, ..
            }), "{denied:?}");
            assert_eq!(used(), n);
        }
    }
    let roster = || {
        sql::SqlSessionCell::decode(&value(
            &db,
            Family::State,
            &sql::sql_tenant_roster_key(g, "tenant-a").unwrap(),
        ))
        .unwrap()
        .1
    };
    assert!(matches!(roster(),sql::SqlSessionCell::TenantRoster(r) if r.active.len()==128));
    let n = used();
    let extra = open_for("alice".into(), 130);
    let denied = source_fixture_command(
        &db,
        &sm,
        &mut f,
        &source,
        issuer_cert,
        SourceIntent::SqlSession(extra.clone()),
        extra.shared_operation_id().unwrap(),
        4,
    )
    .await;
    assert!(!matches!(denied, TypedResponse::SourceAuthority(_)));
    assert!(matches!(denied, TypedResponse::SourceAuthorityRejected {
                reason: meta_protocol::source::publication::SourceAuthorityRejection::SqlSessionActiveQuota, ..
            }), "{denied:?}");
    assert_eq!(used(), n);
    let first = open_for(quota_fixture_principal(0), 1);
    let retried = source_fixture_command(
        &db,
        &sm,
        &mut f,
        &source,
        issuer_cert,
        SourceIntent::SqlSession(first.clone()),
        first.shared_operation_id().unwrap(),
        4,
    )
    .await;
    assert!(matches!(retried, TypedResponse::SourceAuthority(ref r)
        if matches!(r.outcome, SourceOutcome::SqlSession { session_id, revision: 0, .. } if session_id == [1; 16])));
    assert_eq!(used(), n);
    let close = SqlSessionIntent {
        actor: first.actor,
        mutation: SqlSessionMutation::Close {
            session_id: [1; 16],
        },
    };
    // Same canonical key/byte occupancy and valid envelope checksum cannot
    // disguise an actual original member's raw principal commitment. Keep
    // the exact selected prior revision, and restore only this controlled
    // corrupted fixture before the genuine mutation.
    let key = sql::sql_tenant_roster_key(g, "tenant-a").unwrap();
    let raw = value(&db, Family::State, &key);
    let (rev, sql::SqlSessionCell::TenantRoster(mut corrupt)) =
        sql::SqlSessionCell::decode(&raw).unwrap()
    else {
        panic!("actual original SQL roster")
    };
    let first_principal = corrupt.active[0].principal_sha256;
    assert_ne!(first_principal, corrupt.active[8].principal_sha256);
    corrupt.active[0].principal_sha256 = corrupt.active[8].principal_sha256;
    corrupt.active[8].principal_sha256 = first_principal;
    let bad = sql::SqlSessionCell::TenantRoster(corrupt)
        .encode(rev)
        .unwrap();
    assert_eq!(bad.len(), raw.len());
    let mut write = meta_storage::AtomicBatch::new(batch);
    write.put(Family::State, &key, &bad).unwrap();
    assert_eq!(
        db.commit(write).unwrap(),
        meta_storage::CommitOutcome::Applied
    );
    let n = used();
    let refused = source_fixture_command(
        &db,
        &sm,
        &mut f,
        &source,
        issuer_cert,
        SourceIntent::SqlSession(close.clone()),
        close.shared_operation_id().unwrap(),
        5,
    )
    .await;
    assert!(!matches!(refused, TypedResponse::SourceAuthority(_)));
    assert!(!matches!(
        refused,
        TypedResponse::SourceAuthorityRejected {
            reason:
                meta_protocol::source::publication::SourceAuthorityRejection::SqlSessionActiveQuota,
            ..
        }
    ));
    assert_eq!(used(), n);
    assert_eq!(value(&db, Family::State, &key), bad);
    let mut write = meta_storage::AtomicBatch::new(batch);
    write.put(Family::State, &key, &raw).unwrap();
    assert_eq!(
        db.commit(write).unwrap(),
        meta_storage::CommitOutcome::Applied
    );
    let closed = source_fixture_command(
        &db,
        &sm,
        &mut f,
        &source,
        issuer_cert,
        SourceIntent::SqlSession(close.clone()),
        close.shared_operation_id().unwrap(),
        5,
    )
    .await;
    assert!(
        matches!(&closed,TypedResponse::SourceAuthority(r) if matches!(&r.outcome,SourceOutcome::SqlSession{closed:true,..})),
        "full original roster CLOSE: {closed:?}"
    );
    assert!(matches!(roster(),sql::SqlSessionCell::TenantRoster(r) if r.active.len()==127));
    let extra = open_for("alice".into(), 131);
    let opened = source_fixture_command(
        &db,
        &sm,
        &mut f,
        &source,
        issuer_cert,
        SourceIntent::SqlSession(extra.clone()),
        extra.shared_operation_id().unwrap(),
        5,
    )
    .await;
    assert!(matches!(opened, TypedResponse::SourceAuthority(_)));
    assert!(matches!(roster(),sql::SqlSessionCell::TenantRoster(r) if r.active.len()==128));
    drop(sm);
    drop(db);
}
fn check_exit_receipt_limits(
    before: ReceiptBudget,
    pending: ReceiptBudget,
    grant: &AnchorState,
) -> u64 {
    let slot = owner::CoordinatorWork::exit_receipt_bytes(grant, pending)
        .unwrap()
        .unwrap();
    assert_eq!(pending.used_count, before.used_count + 1);
    assert_eq!(pending.reserved_count, before.reserved_count + 1);
    assert_eq!(pending.reserved_bytes, before.reserved_bytes + slot);
    let amount = pending.used_bytes - before.used_bytes;
    let count = pending.used_count + pending.reserved_count;
    let bytes = pending.used_bytes + pending.reserved_bytes;
    let admit = |max_count, max_bytes| {
        ReceiptBudget {
            max_count,
            max_bytes,
            ..before
        }
        .reserve_and_admit_encoded_bytes(amount, 1, slot)
        .unwrap()
    };
    assert!(admit(count - 1, bytes).is_none());
    assert!(admit(count, bytes - 1).is_none());
    let full = admit(count, bytes).unwrap();
    assert!(full.admit_encoded_bytes(1).unwrap().is_none());
    assert!(full.admit_reserved_encoded_bytes(slot + 1, slot).is_err());
    let short = full.admit_reserved_encoded_bytes(slot - 1, slot).unwrap();
    assert_eq!(short.reserved_count, before.reserved_count);
    assert_eq!(short.reserved_bytes, before.reserved_bytes);
    assert_eq!(short.used_bytes + short.reserved_bytes, bytes - 1);
    slot
}

async fn reject_invalid_work_snapshot(
    sm: &mut RaftReplica,
    budget_key: &[u8],
    anchor_key: &[u8],
    slot: u64,
) {
    let before = sm.applied_state().await.unwrap();
    let original = sm.qualification_records().await.unwrap();
    let selected = |key: &[u8]| {
        &original
            .iter()
            .find(|(family, k, _)| *family == SnapshotFamily::State && k.as_slice() == &key[9..])
            .unwrap()
            .2
    };
    let (br, budget) = ReceiptBudget::decode(selected(budget_key)).unwrap();
    // Keep the exact journal reserve while omitting the physical exit.
    let mut missing = budget;
    missing.reserved_count -= 1;
    missing.reserved_bytes -= slot;
    let mut excess = budget;
    excess.reserved_bytes += 1;

    // After renewal, the original Reserve receipt is older than the selected
    // anchor. Changing just the domain preserves the index, token and charges.
    let (ar, mut anchor) = AnchorState::decode(selected(anchor_key)).unwrap();
    let work = anchor.coordinator_work.as_mut().unwrap();
    assert!(!work.exited);
    let other = "12345678-1234-4234-9234-123456789abd";
    assert_ne!(work.domain_id, other);
    work.domain_id = other.into();
    let changed = anchor.encode(ar).unwrap();
    assert_eq!(changed.len(), selected(anchor_key).len());
    for (key, replacement, expected) in [
        (
            budget_key,
            missing.encode(br).unwrap(),
            "journal selected occupancy/receipt reserve closure mismatch",
        ),
        (
            budget_key,
            excess.encode(br).unwrap(),
            "snapshot scope receipt future reserve differs from exact records",
        ),
        (
            anchor_key,
            changed,
            "Coordinator work differs from retained execution receipt",
        ),
    ] {
        let mut records = original.clone();
        let row = records
            .iter_mut()
            .find(|(family, k, _)| *family == SnapshotFamily::State && k.as_slice() == &key[9..])
            .unwrap();
        row.2 = replacement;
        let next =
            crate::replica::snapshot::fixture::admin::id(before.0.as_ref().unwrap().index + 1);
        let denied = match sm
            .fixture_snapshot(Some(next), before.1.clone(), records)
            .await
        {
            Ok(s) => sm.install_snapshot(&s.meta, s.snapshot).await.unwrap_err(),
            Err(e) => e,
        };
        assert!(denied.to_string().contains(expected), "{denied}");
        assert_eq!(sm.applied_state().await.unwrap(), before);
        assert_eq!(sm.qualification_records().await.unwrap(), original);
    }
}

/// Use the selected tenant grant and the real committed journal. The reserve,
/// renewal and exit all run through the owning Raft state machine.
async fn check_work_exit_budget(
    db: &GroupDb,
    sm: &mut RaftReplica,
    f: &mut QualifiedExecutionFixture,
    query: &str,
) -> meta_protocol::command::AnchorReceipt {
    let g = generation(db);
    let key = state::authoritative_anchor_key(g, query).unwrap();
    let primary = || value(db, Family::State, &key);
    let budget = || {
        ExecutionOwnerBudget::decode(&value(db, Family::State, &owner::budget_key(g).unwrap()))
            .unwrap()
            .1
    };
    let receipt_key = state::receipt_budget_key(g, EXECUTION_OWNER_SCOPE).unwrap();
    let receipts = || {
        ReceiptBudget::decode(&value(db, Family::State, &receipt_key))
            .unwrap()
            .1
    };
    let initial = receipts();
    assert_eq!(initial.reserved_count, 5);
    let before = budget();
    let original = primary();
    let grant = AnchorState::decode(&original).unwrap().1;
    let expected = |version| owner::ExpectedExecution {
        owner_id: grant.anchor.owner_id.clone(),
        owner_incarnation: grant.anchor.owner_incarnation.clone(),
        token: grant.anchor.fencing_token,
        version,
    };
    let expiry = owner::expiry_key(g, grant.anchor.expires_at, query).unwrap();
    let row_bytes = (expiry.len() + value(db, Family::Auxiliary, &expiry).len()) as u64;
    let domain = "12345678-1234-4234-9234-123456789abc";
    let reserve = ExecutionAction::ReserveCoordinatorWork {
        old: expected(grant.version),
        domain_id: domain.into(),
    };
    let result = f
        .operation(db, sm, b"reserve-work", query, reserve.clone(), 5, 20)
        .await;
    assert!(
        matches!(&result, TypedResponse::ExecutionOwner(_)),
        "{result:?}"
    );
    let pending = primary();
    let marker = u64::try_from(pending.len() - original.len()).unwrap();
    assert!(marker > 0 && marker < row_bytes);
    assert!(db.read(Family::Auxiliary, &expiry).unwrap().is_none());
    let charged = budget();
    let slot = check_exit_receipt_limits(
        initial,
        receipts(),
        &AnchorState::decode(&pending).unwrap().1,
    );
    assert_eq!(charged.bytes, before.bytes + marker);
    assert_eq!(charged.anchors, before.anchors);
    assert_eq!(
        charged.future_records().unwrap(),
        before.future_records().unwrap()
    );

    // With a cap of B (the original charge), debiting the hidden row would
    // wrongly admit reserve and strand exit. Test both sides of B + marker
    // using the selected physical row sizes and the production admission code.
    let admit = |limit| {
        ExecutionOwnerBudget {
            max_bytes: limit,
            ..before
        }
        .replace_occupancy(before.bytes, charged.bytes, false, false)
        .unwrap()
    };
    assert!(admit(before.bytes).is_none());
    assert!(admit(charged.bytes - 1).is_none());
    let exact = admit(charged.bytes).unwrap();
    assert!(exact
        .replace_occupancy(0, 1, false, false)
        .unwrap()
        .is_none());

    let renewed = f
        .operation(
            db,
            sm,
            b"renew-work",
            "",
            ExecutionAction::RenewOwned {
                lease_millis: 20_000,
            },
            5,
            30,
        )
        .await;
    assert!(matches!(renewed, TypedResponse::ExecutionOwner(ref r)
        if matches!(&r.outcome, ExecutionOwnerOutcome::RenewedOwned { anchors }
            if anchors.len() == 1 && anchors[0].execution_id == query)));
    assert_eq!(
        f.operation(db, sm, b"reserve-work", query, reserve, 5, 20)
            .await,
        result
    );
    let current = AnchorState::decode(&primary()).unwrap().1;
    assert!(current.coordinator_work_pending());
    assert_eq!(current.version, grant.version + 2);
    let next_key = owner::expiry_key(g, current.anchor.expires_at, query).unwrap();
    assert_ne!(next_key, expiry);
    assert!(db.read(Family::Auxiliary, &next_key).unwrap().is_none());
    assert_eq!(budget(), charged);
    let full = receipts();
    assert_eq!(full.used_count + full.reserved_count, full.max_count);
    assert_eq!(full.reserved_bytes, initial.reserved_bytes + slot);
    assert!(matches!(
        f.operation(
            db,
            sm,
            b"excess-renewal",
            "",
            ExecutionAction::RenewOwned {
                lease_millis: 20_000,
            },
            5,
            30
        )
        .await,
        TypedResponse::NotAdmitted { .. }
    ));
    assert_eq!(receipts(), full);
    Box::pin(reject_invalid_work_snapshot(sm, &receipt_key, &key, slot)).await;

    let exit = ExecutionAction::ExitCoordinatorWork {
        old: expected(current.version),
        domain_id: domain.into(),
    };
    let operation = [b'x'; 128];
    let joined = f
        .operation(db, sm, &operation, query, exit.clone(), 5, 30)
        .await;
    assert!(
        matches!(&joined, TypedResponse::ExecutionOwner(_)),
        "{joined:?}"
    );
    assert_eq!(
        f.operation(db, sm, &operation, query, exit, 5, 30).await,
        joined
    );
    let after = receipts();
    assert_eq!(after.reserved_count, initial.reserved_count);
    assert_eq!(after.reserved_bytes, initial.reserved_bytes);
    assert_eq!(after.used_count, full.used_count + 1);
    assert_eq!(after.used_bytes, full.used_bytes + slot);
    let materialized = value(db, Family::Auxiliary, &next_key);
    assert_eq!((next_key.len() + materialized.len()) as u64, row_bytes);
    assert_eq!(budget(), charged);
    assert_eq!(
        exact
            .replace_occupancy(charged.bytes, budget().bytes, false, false)
            .unwrap(),
        Some(exact)
    );
    assert!(!sm.qualification_records().await.unwrap().is_empty());
    current.anchor
}

// Prepare an Exit after grant expiry, but do not deliver it. The membership
// service then commits its own clock at exactly the original Exit deadline.
async fn snapshot_delayed_exit(
    db: &GroupDb,
    sm: &mut RaftReplica,
    f: &mut QualifiedExecutionFixture,
    query: &str,
) -> TypedCommand {
    let g = generation(db);
    let key = state::authoritative_anchor_key(g, query).unwrap();
    let grant = AnchorState::decode(&value(db, Family::State, &key))
        .unwrap()
        .1;
    let expected = |version| owner::ExpectedExecution {
        owner_id: grant.anchor.owner_id.clone(),
        owner_incarnation: grant.anchor.owner_incarnation.clone(),
        token: grant.anchor.fencing_token,
        version,
    };
    let domain = "12345678-1234-4234-9234-123456789abc";
    let reserve = ExecutionAction::ReserveCoordinatorWork {
        old: expected(grant.version),
        domain_id: domain.into(),
    };
    let reserved = f
        .operation(db, sm, b"reserve-work", query, reserve, 5, 20)
        .await;
    assert!(
        matches!(reserved, TypedResponse::ExecutionOwner(_)),
        "{reserved:?}"
    );
    let pending = value(db, Family::State, &key);
    let current = AnchorState::decode(&pending).unwrap().1;
    assert!(current.coordinator_work_pending());
    assert!(current.anchor.expires_at < time(&f.root, 25));
    let exit = ExecutionAction::ExitCoordinatorWork {
        old: expected(current.version),
        domain_id: domain.into(),
    };
    let delayed = f.command(db, b"delayed-exit", query, exit, 25, 26);
    let registry = f
        .root
        .active_scopes
        .iter()
        .find(|r| r.scope_id == COORDINATOR_REGISTRY_SCOPE)
        .unwrap();
    let renew = CoordinatorMembershipCommand::from_intent(
        &CoordinatorMembershipIntent {
            operation_id: b"renew-before-delayed-exit".to_vec(),
            certificate_sha256: f.certificate,
            enrollment_revision: f.enrollment_revision,
            absolute_deadline: time(&f.root, 30),
            action: CoordinatorMembershipAction::Renew {
                expected: f.coordinator.clone(),
                lease_millis: 60_000,
            },
        },
        registry.clone(),
        time(&f.root, 26),
        1,
        Some(empty_evidence(db, COORDINATOR_REGISTRY_SCOPE)),
    )
    .unwrap();
    let result = apply(sm, &mut f.root, TypedCommand::CoordinatorMembership(renew)).await;
    let TypedResponse::CoordinatorMembership(receipt) = result else {
        panic!("membership renewal failed: {result:?}");
    };
    assert_eq!(receipt.fence, f.coordinator);
    let clock = state::clock_key(g, COORDINATOR_REGISTRY_SCOPE).unwrap();
    let (revision, floor) = state::decode_clock(&value(db, Family::State, &clock)).unwrap();
    assert_eq!(revision, receipt.applied_revision);
    assert_eq!(floor, time(&f.root, 26));
    assert_eq!(
        receipt.expires_at,
        state::plus_millis(floor, 60_000).unwrap()
    );
    assert_eq!(value(db, Family::State, &key), pending);

    let rows = sm.qualification_records().await.unwrap();
    let (_, membership) = sm.applied_state().await.unwrap();
    let next = crate::replica::snapshot::fixture::admin::id(f.root.next_index);
    let snapshot = sm
        .fixture_snapshot(Some(next), membership, rows)
        .await
        .unwrap();
    sm.install_snapshot(&snapshot.meta, snapshot.snapshot)
        .await
        .unwrap();
    f.root.next_index += 1;
    let restored_key = state::authoritative_anchor_key(generation(db), query).unwrap();
    assert_eq!(value(db, Family::State, &restored_key), pending);
    delayed
}

async fn check_delayed_exit(
    db: &GroupDb,
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    delayed: TypedCommand,
) {
    let TypedCommand::ExecutionOwner(command) = &delayed else {
        panic!("expected original execution command");
    };
    let intent = command.intent().unwrap();
    let query = &intent.execution_id;
    let g = generation(db);
    let clock = |scope| {
        let key = state::clock_key(g, scope).unwrap();
        state::decode_clock(&value(db, Family::State, &key))
            .unwrap()
            .1
    };
    // Only the membership clock can reject this otherwise unchanged CAS.
    assert!(clock(meta_protocol::root::directory::ROOT_DIRECTORY_SCOPE) <= command.observed_at);
    assert!(clock(EXECUTION_OWNER_SCOPE) <= command.observed_at);
    assert_eq!(clock(COORDINATOR_REGISTRY_SCOPE), intent.absolute_deadline);
    let key = state::authoritative_anchor_key(g, query).unwrap();
    let pending = value(db, Family::State, &key);
    let mut expected = AnchorState::decode(&pending).unwrap().1;
    assert!(expected.coordinator_work_pending());
    let budget = state::receipt_budget_key(g, EXECUTION_OWNER_SCOPE).unwrap();
    let before = value(db, Family::State, &budget);
    let receipt = state::receipt_key(g, EXECUTION_OWNER_SCOPE, &intent.operation_id).unwrap();
    assert!(db.read(Family::Auxiliary, &receipt).unwrap().is_none());
    let rejected = apply(sm, &mut f.root, delayed).await;
    assert!(
        matches!(&rejected, TypedResponse::ExecutionOwnerRejected {
        operation_id, reason: owner::ExecutionOwnerRejection::ClockRegression, ..
    } if *operation_id == intent.operation_id),
        "{rejected:?}"
    );
    assert!(db.read(Family::Auxiliary, &receipt).unwrap().is_none());
    assert_eq!(value(db, Family::State, &key), pending);
    assert_eq!(value(db, Family::State, &budget), before);
    let fresh = f
        .operation(db, sm, b"confirmed-exit", query, intent.action, 26, 30)
        .await;
    assert!(
        matches!(fresh, TypedResponse::ExecutionOwner(_)),
        "{fresh:?}"
    );
    expected.version += 1;
    expected.coordinator_work.as_mut().unwrap().exited = true;
    assert_eq!(
        AnchorState::decode(&value(db, Family::State, &key))
            .unwrap()
            .1,
        expected
    );
    let after = ReceiptBudget::decode(&value(db, Family::State, &budget))
        .unwrap()
        .1;
    assert_eq!(
        after.reserved_count + 1,
        ReceiptBudget::decode(&before).unwrap().1.reserved_count
    );
}

#[derive(Debug)]
enum JournalScenario {
    Parent,
    Quality(quality::Case),
    Maintenance,
    Semantic,
    Rules(rules::Case),
    Paimon,
    Iceberg,
    GeneratedIceberg(bool),
    Privilege(bool),
    External,
    Embedding,
    AiModel,
    SecurityAudit,
    TenantAdmin,
    SharedReceiptReserve,
    RetirementHistory,
    DelayedExit,
    ExpiredAdmission,
    ExcessDeadline,
    ExcessLease,
    MissingMembership,
}

async fn reject_work_without_admission(
    db: &GroupDb,
    sm: &RaftReplica,
    f: &mut QualifiedExecutionFixture,
    query: &str,
    admission: &meta_protocol::source::query::OriginalQueryAdmission,
    batch: BatchLimits,
    scenario: JournalScenario,
) {
    let g = generation(db);
    let key = state::authoritative_anchor_key(g, query).unwrap();
    let grant = AnchorState::decode(&value(db, Family::State, &key))
        .unwrap()
        .1;
    let action = ExecutionAction::ReserveCoordinatorWork {
        old: owner::ExpectedExecution {
            owner_id: grant.anchor.owner_id,
            owner_incarnation: grant.anchor.owner_incarnation,
            token: grant.anchor.fencing_token,
            version: grant.version,
        },
        domain_id: "12345678-1234-4234-9234-123456789abc".into(),
    };
    let before = sm.qualification_records().await.unwrap();
    let (observed, deadline) = match scenario {
        JournalScenario::ExcessDeadline => (5, 21),
        JournalScenario::ExcessLease => (5, 30),
        _ => (20, 30),
    };
    let at = time(&f.root, observed);
    assert!(grant.anchor.expires_at > at);
    let removed = match scenario {
        JournalScenario::ExpiredAdmission => {
            assert_eq!(admission.expires_at, at);
            None
        }
        JournalScenario::ExcessDeadline => {
            admission.require_live(at).unwrap();
            assert_eq!(admission.expires_at, time(&f.root, 20));
            assert!(grant.anchor.expires_at >= time(&f.root, deadline));
            None
        }
        JournalScenario::ExcessLease => {
            admission.require_live(time(&f.root, deadline)).unwrap();
            assert!(grant.anchor.expires_at < time(&f.root, deadline));
            None
        }
        JournalScenario::MissingMembership => {
            admission.require_live(at).unwrap();
            // Remove only the selected membership in this isolated fixture.
            // An open journal and a current catalog watermark still remain.
            let key = meta_protocol::source::acl::AclIdentity::Membership(
                admission.owner.tenant.clone(),
                admission.owner.principal.clone(),
            )
            .key(g)
            .unwrap();
            let raw = value(db, Family::State, &key);
            let mut remove = meta_storage::AtomicBatch::new(batch);
            remove.delete(Family::State, &key).unwrap();
            assert_eq!(
                db.commit(remove).unwrap(),
                meta_storage::CommitOutcome::Applied
            );
            Some((key, raw))
        }
        _ => unreachable!(),
    };
    let denied = f
        .operation(db, sm, b"denied-work", query, action, observed, deadline)
        .await;
    assert!(
        matches!(
            &denied,
            TypedResponse::ExecutionOwnerRejected {
                reason: owner::ExecutionOwnerRejection::PermissionDenied,
                ..
            }
        ),
        "{denied:?}"
    );
    if let Some((key, raw)) = removed {
        assert!(db.read(Family::State, &key).unwrap().is_none());
        let mut restore = meta_storage::AtomicBatch::new(batch);
        restore.put(Family::State, &key, &raw).unwrap();
        assert_eq!(
            db.commit(restore).unwrap(),
            meta_storage::CommitOutcome::Applied
        );
    }
    // No changed anchor, eligibility index, tenant charge or receipt ledger.
    assert_eq!(sm.qualification_records().await.unwrap(), before);
}

#[tokio::test]
async fn actual_original_query_journal_custody_set_and_terminal_shared_receipt_reserve() {
    Box::pin(run_original_query_journal(
        JournalScenario::SharedReceiptReserve,
    ))
    .await;
}

#[tokio::test]
async fn actual_history_requires_selected_retirement_after_terminal_and_handoff() {
    Box::pin(run_original_query_journal(
        JournalScenario::RetirementHistory,
    ))
    .await;
}

#[tokio::test]
async fn actual_expired_work_rejects_late_exit_after_membership_renewal_and_reopen() {
    Box::pin(run_original_query_journal(JournalScenario::DelayedExit)).await;
}

#[tokio::test]
async fn actual_work_reserve_rejects_expired_admission_on_live_grant() {
    Box::pin(run_original_query_journal(
        JournalScenario::ExpiredAdmission,
    ))
    .await;
}

#[tokio::test]
async fn actual_work_reserve_rejects_deadline_past_live_admission() {
    Box::pin(run_original_query_journal(JournalScenario::ExcessDeadline)).await;
}

#[tokio::test]
async fn actual_work_reserve_rejects_deadline_past_live_grant() {
    Box::pin(run_original_query_journal(JournalScenario::ExcessLease)).await;
}

#[tokio::test]
async fn actual_work_reserve_rejects_lost_tenant_membership_after_acceptance() {
    Box::pin(run_original_query_journal(
        JournalScenario::MissingMembership,
    ))
    .await;
}

async fn run_original_query_journal(scenario: JournalScenario) {
    use meta_protocol::{
        journal::acceptance::{
            self as journal, JournalProviderActor, QueryJournalDraft, QueryJournalRecord,
            QueryJournalTerminalDraft, TerminalQueryState,
        },
        journal::command::{JournalEventSelector, QueryJournalReceipt},
        journal::provider::{query_journal_provider_key, QueryJournalProviderAuthority},
        object::{ImmutableObjectRef, ImmutableObjectTarget},
        source::input::FrameTransferPhase,
        source::publication::DdlExecutionOwner,
        source::session::{
            self as sql, SessionActor, SqlOwner, SqlProperties, SqlProperty, SqlSessionIntent,
            SqlSessionMutation,
        },
    };
    use meta_state_machine::source::{
        read_query_journal_acceptance, QueryJournalAcceptanceReadIntent,
        QueryJournalAcceptanceSelector::{Original, QueryId},
        SelectedQueryJournalAcceptance as Selection,
    };
    use sha2::{Digest, Sha256};
    struct Clock(InstantValue);
    impl crate::replica::TrustedReadClock for Clock {
        fn now(&self) -> std::io::Result<InstantValue> {
            Ok(self.0)
        }
    }
    let folder = std::env::temp_dir().join(format!(
        "meta-v17-query-journal-native-{scenario:?}-{}",
        std::process::id()
    ));
    let mut dir = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        dir.mode(0o700);
    }
    dir.create(&folder).unwrap();
    let temp = Temp(fs::canonicalize(folder).unwrap());
    let directory = GroupDirectory::new(&temp.0, std::ffi::OsStr::new("db")).unwrap();
    let place = GroupPlacementIdentity {
        cluster_incarnation: b"actual-query-journal-fixture".to_vec(),
        group_id: b"root".to_vec(),
        node_id: 1,
        storage_generation: 1,
    };
    let member = MembershipLimits {
        max_configs: 4,
        max_voters_per_config: 10,
        max_nodes: 20,
        max_endpoint_bytes: 128,
        max_payload_bytes: 4096,
    };
    let features =
        1 | 4 | 8 | 32 | 64 | 128 | meta_protocol::managed::format::MANAGED_SOURCE_FEATURES | 1024;
    let features = if matches!(scenario, JournalScenario::Parent) {
        features | meta_protocol::task::window::FEATURE_TASK_WINDOW
    } else {
        features
    };
    let entry = EntryLimits {
        max_entry_payload_bytes: 4 * 1024 * 1024 + 256,
        max_command_bytes: 4 * 1024 * 1024,
        membership: member,
        supported_features: features,
    };
    let batch = BatchLimits::new(
        4096,
        16384,
        entry.max_encoded_entry_bytes().unwrap(),
        128 * 1024 * 1024,
    )
    .unwrap();
    let apply_limits = ApplyLimits {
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
        max_stream_bytes: FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES,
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
        uniqueness_bytes: usize::try_from(FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES).unwrap(),
    };
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let (db, mut sm) = RaftReplica::create_new(
        &directory,
        &place,
        batch,
        entry,
        apply_limits,
        snapshot,
        runtime,
        Arc::new(tokio::sync::Semaphore::new(2)),
        provider.clone(),
    )
    .await
    .unwrap();
    // Keep the root bootstrap future off the stack of the multi-scenario journal fixture.
    let initial = Box::pin(root::qualify_initial_root(
        &db,
        &mut sm,
        &place,
        member,
        apply_limits,
        snapshot,
    ))
    .await;
    // Saturate the signed receipt budget with the real qualification,
    // acquisition, accepted journal, work reserve, renewal and reserved exits.
    let mut f = Box::pin(qualify_execution_domain_fixture(
        &db,
        &mut sm,
        &place,
        &mut [],
        &mut Vec::new(),
        initial,
        member,
        snapshot,
        apply_limits,
        &provider,
        match scenario {
            JournalScenario::RetirementHistory => MIN_EXECUTION_RECEIPTS + 3,
            JournalScenario::Quality(_)
            | JournalScenario::Parent
            | JournalScenario::Rules(_)
            | JournalScenario::Paimon
            | JournalScenario::Iceberg
            | JournalScenario::GeneratedIceberg(_)
            | JournalScenario::Privilege(_)
            | JournalScenario::External
            | JournalScenario::TenantAdmin
            | JournalScenario::Semantic
            | JournalScenario::AiModel
            | JournalScenario::Maintenance => MIN_EXECUTION_RECEIPTS + 80,
            _ => MIN_EXECUTION_RECEIPTS,
        },
        if let JournalScenario::Rules(named) = scenario {
            SourceFixture::Rules(matches!(named, rules::Case::Named))
        } else if matches!(scenario, JournalScenario::Paimon) {
            SourceFixture::ManagedCatalog("paimon")
        } else if matches!(scenario, JournalScenario::GeneratedIceberg(_)) {
            SourceFixture::GeneratedIceberg
        } else if matches!(scenario, JournalScenario::Iceberg) {
            SourceFixture::ManagedCatalog("iceberg")
        } else if matches!(scenario, JournalScenario::Embedding | JournalScenario::AiModel) {
            SourceFixture::Embedding
        } else if matches!(
            scenario,
            JournalScenario::Privilege(_) | JournalScenario::External
        ) {
            SourceFixture::Privilege
        } else if matches!(scenario, JournalScenario::TenantAdmin) {
            SourceFixture::TenantAdmin
        } else if matches!(scenario, JournalScenario::Semantic) {
            SourceFixture::Semantic
        } else {
            SourceFixture::Standard
        },
    ))
    .await;
    if matches!(scenario, JournalScenario::Maintenance) {
        let (mut owner, term) = Box::pin(maintenance::transfer(&db, &sm, f, apply_limits)).await;
        let selected = sm.applied_state().await.unwrap();
        drop(sm);
        drop(db);
        let identity = crate::replica::physical_identity(&place).unwrap();
        let db = GroupDb::open_existing(&directory, &identity, batch).unwrap();
        let mut sm = RaftReplica::claim(
            db.clone(),
            batch,
            entry,
            apply_limits,
            snapshot,
            runtime,
            Arc::new(tokio::sync::Semaphore::new(2)),
            &place,
            provider,
        )
        .await
        .unwrap();
        assert_eq!(sm.applied_state().await.unwrap(), selected);
        Box::pin(maintenance::after_restart(&db, &sm, &mut owner, term)).await;
        return;
    }
    let standby = if matches!(
        scenario,
        JournalScenario::Quality(quality::Case::Expired) | JournalScenario::Parent
    ) {
        let (original, peer) = quality_recovery::standby(&db, &sm, f, apply_limits).await;
        f = original;
        Some(peer)
    } else {
        None
    };
    let g = generation(&db);
    let (_, source, _) = state::decode_route(&value(
        &db,
        Family::State,
        &state::route_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE).unwrap(),
    ))
    .unwrap();
    if matches!(scenario, JournalScenario::Embedding) {
        Box::pin(embedding::exercise(
            &db,
            &mut sm,
            &mut f,
            &source,
            member,
            apply_limits,
        ))
        .await;
        return;
    }
    if matches!(scenario, JournalScenario::AiModel) {
        Box::pin(ai_model::exercise(
            &db,
            &mut sm,
            &mut f,
            &source,
            member,
            apply_limits,
        ))
        .await;
        return;
    }
    if matches!(scenario, JournalScenario::SecurityAudit) {
        Box::pin(security_audit::exercise(
            &db,
            &mut sm,
            &mut f,
            &source,
            member,
            apply_limits,
        ))
        .await;
        return;
    }
    let execution_route = f.route.clone();
    let issuer_cert = [61; 32];
    let journal_cert = [62; 32];
    let issuer_rev = enroll_fixture_role(
        &sm,
        &mut f,
        &source,
        RootActorRole::AuthenticationIssuer,
        issuer_cert,
        "original-test-issuer",
    )
    .await;
    let journal_rev = enroll_fixture_role(
        &sm,
        &mut f,
        &execution_route,
        RootActorRole::QueryJournalProvider,
        journal_cert,
        "original-test-journal-provider",
    )
    .await;
    let result_provider = if matches!(
        scenario,
        JournalScenario::Rules(
            rules::Case::Manual
                | rules::Case::Scheduled
                | rules::Case::PublishGate
                | rules::Case::WarnGate
        )
    ) {
        Some(
            enroll_fixture_role(
                &sm,
                &mut f,
                &source,
                RootActorRole::QualityResultProvider,
                rules::RESULT_CERT,
                "quality-result-provider",
            )
            .await,
        )
    } else {
        None
    };
    let semantic_provider = if matches!(scenario, JournalScenario::Semantic) {
        Some(
            enroll_fixture_role(
                &sm,
                &mut f,
                &source,
                RootActorRole::SemanticDefinitionProvider,
                semantic::CERT,
                "semantic-provider",
            )
            .await,
        )
    } else {
        None
    };
    let subject = SqlOwner {
        tenant: "tenant-a".into(),
        principal: "alice".into(),
    };
    let issuer = SessionActor {
        owner: subject.clone(),
        issuer_certificate_sha256: issuer_cert,
        enrollment_revision: issuer_rev,
    };
    let session = [23; 16];
    let props = SqlProperties(vec![SqlProperty::Catalog("lake".into())]);
    let open = SqlSessionIntent {
        actor: issuer.clone(),
        mutation: SqlSessionMutation::Open {
            session_id: session,
            open_key_sha256: [24; 32],
            properties: props.clone(),
            lifetime_ms: match scenario {
                JournalScenario::ExpiredAdmission
                | JournalScenario::ExcessDeadline
                | JournalScenario::DelayedExit => 16_000,
                _ => 60_000,
            },
        },
    };
    let response = source_fixture_command(
        &db,
        &sm,
        &mut f,
        &source,
        issuer_cert,
        SourceIntent::SqlSession(open.clone()),
        open.shared_operation_id().unwrap(),
        4,
    )
    .await;
    assert!(
        matches!(&response,TypedResponse::SourceAuthority(r) if matches!(&r.outcome,SourceOutcome::SqlSession{session_id,revision:0,..} if *session_id==session)),
        "actual first signed tenant OPEN: {response:?}"
    );
    let original_open_response = response.clone();
    let selected_roster_key = sql::sql_tenant_roster_key(g, &subject.tenant).unwrap();
    let selected = sql::SqlSessionCell::decode(&value(&db, Family::State, &selected_roster_key))
        .unwrap()
        .1;
    let sql::SqlSessionCell::TenantRoster(selected) = selected else {
        panic!("actual original SQL roster")
    };
    assert!(selected.require_tenant(&subject.tenant).is_ok());
    assert_eq!(selected.active.len(), 1);
    let sql::SqlSessionCell::Head(selected_head) = sql::SqlSessionCell::decode(&value(
        &db,
        Family::State,
        &sql::sql_head_key(g, session).unwrap(),
    ))
    .unwrap()
    .1
    else {
        panic!("actual original SQL head")
    };
    selected.active[0].require_head(&selected_head).unwrap();
    let quality = if let JournalScenario::Quality(case) = scenario {
        Some(case)
    } else {
        None
    };
    let query = if matches!(scenario, JournalScenario::Parent) {
        "actual-quality-parent"
    } else if matches!(scenario, JournalScenario::Paimon) {
        "actual-paimon"
    } else if matches!(
        scenario,
        JournalScenario::Iceberg | JournalScenario::GeneratedIceberg(_)
    ) {
        "actual-iceberg"
    } else if matches!(
        scenario,
        JournalScenario::Privilege(_) | JournalScenario::External
    ) {
        "actual-privilege"
    } else if matches!(scenario, JournalScenario::TenantAdmin) {
        "actual-grant-member"
    } else if matches!(scenario, JournalScenario::Rules(_)) {
        "actual-create-quality"
    } else if quality.is_some() {
        "actual-scheduled-quality"
    } else if semantic_provider.is_some() {
        "actual-create-semantic"
    } else {
        "actual-set"
    };
    use meta_protocol::source::query::{FreezeQueryIntent, OriginalQueryAdmission, QueryOrigin};
    let freeze = FreezeQueryIntent {
        actor: issuer.clone(),
        query_operation_id: query.as_bytes().to_vec(),
        origin: if let Some(case) = quality {
            Box::pin(quality::begin(&db, &sm, &mut f, case)).await
        } else {
            QueryOrigin::Session {
                id: session,
                revision: 0,
            }
        },
        raw_request_fingerprint: [25; 32],
        effective_properties: if quality.is_some() {
            SqlProperties(Vec::new())
        } else {
            props
        },
    };
    let response = source_fixture_command(
        &db,
        &sm,
        &mut f,
        &source,
        issuer_cert,
        SourceIntent::FreezeQuery(freeze.clone()),
        freeze.shared_operation_id().unwrap(),
        4,
    )
    .await;
    assert!(
        matches!(response,TypedResponse::SourceAuthority(r) if matches!(r.outcome,SourceOutcome::QueryFrozen{..}))
    );
    let (_, admission) = OriginalQueryAdmission::decode(&value(
        &db,
        Family::State,
        &meta_protocol::source::query::admission_key(g, query.as_bytes()).unwrap(),
    ))
    .unwrap();
    // This controlled current fixture acquires the actual original execution
    // owner. The final charged-query producer uses this same frozen admission.
    let acquire = match f
        .operation(
            &db,
            &sm,
            b"acquire-original-journal",
            query,
            ExecutionAction::AcquireTenant {
                tenant_id: admission.owner.tenant.clone(),
                max_concurrent_queries: 32,
                lease_millis: 20_000,
            },
            4,
            30,
        )
        .await
    {
        TypedResponse::ExecutionOwner(r) => r,
        other => panic!("actual journal owner acquisition {other:?}"),
    };
    let ExecutionOwnerOutcome::Anchor { anchor, .. } = acquire.outcome else {
        panic!("actual original journal owner")
    };
    let owner = DdlExecutionOwner {
        execution_id: anchor.execution_id.clone(),
        owner_id: anchor.owner_id.clone(),
        owner_incarnation: anchor.owner_incarnation.clone(),
        fence: anchor.fencing_token,
        coordinator_certificate_sha256: f.certificate,
        coordinator_enrollment_revision: f.enrollment_revision,
    };
    let (_, authority) = QueryJournalProviderAuthority::decode(&value(
        &db,
        Family::State,
        &query_journal_provider_key(g).unwrap(),
    ))
    .unwrap();
    let policy = authority.policy;
    let hex_sha = |raw: &[u8]| raw.iter().map(|b| format!("{b:02x}")).collect::<String>();
    let target_for = |event: [u8; 16], digest: [u8; 32]| ImmutableObjectTarget {
        provider: policy.provider,
        scope_sha256: policy.scope_sha256,
        object_key: format!(
            "{}/{}/{}/{}.json",
            policy.key_prefix,
            hex_sha(&Sha256::digest(query.as_bytes())),
            hex_sha(&event),
            hex_sha(&digest)
        ),
        size_bytes: 42,
        content_sha256: digest,
    };
    let property = SqlProperty::Schema("raw".into());
    let event = [26; 16];
    let target = target_for(event, [27; 32]);
    let timestamp = time(&f.root, 4).epoch_second as u64 * 1000;
    let draft = QueryJournalDraft {
        owner: owner.clone(),
        subject: subject.clone(),
        idempotency_key_sha256: [28; 32],
        request_fingerprint: admission.scoped_request_fingerprint,
        sql_admission_sha256: admission.commitment().unwrap(),
        assignment_statement_sha256: if semantic_provider.is_some()
            || quality.is_some()
            || matches!(
                scenario,
                JournalScenario::Rules(_)
                    | JournalScenario::Paimon
                    | JournalScenario::Iceberg
                    | JournalScenario::GeneratedIceberg(_)
                    | JournalScenario::Privilege(_)
                    | JournalScenario::External
                    | JournalScenario::TenantAdmin
                    | JournalScenario::Parent
            ) {
            None
        } else {
            Some(journal::session_assignment_statement_sha256(&admission, &property).unwrap())
        },
        explicit_key: true,
        retention_ms: 3_000,
        event_id: event,
        timestamp_ms: timestamp,
        acceptance_sha256: [29; 32],
        target: target.clone(),
    };
    let selector = JournalEventSelector {
        query_id: query.into(),
        event_id: event,
        draft_sha256: draft.commitment(65536).unwrap(),
    };
    let actor = JournalProviderActor {
        certificate_sha256: journal_cert,
        enrollment_revision: journal_rev,
    };
    let selected_key = journal::query_acceptance_key(g, query).unwrap();
    let selected_budget = || {
        ReceiptBudget::decode(&value(
            &db,
            Family::State,
            &state::receipt_budget_key(g, EXECUTION_OWNER_SCOPE).unwrap(),
        ))
        .unwrap()
        .1
    };
    let initial_reserved = selected_budget().reserved_count;
    let cmd = journal_fixture_command(&db, &f, QueryJournalIntent::Reserve(draft), 4, 50);
    if quality == Some(quality::Case::WrongRegistration) {
        assert!(matches!(
            apply(&sm, &mut f.root, TypedCommand::QueryJournal(cmd)).await,
            TypedResponse::ArchiveUnavailable { .. }
        ));
        assert!(db.read(Family::State, &selected_key).unwrap().is_none());
        assert_eq!(selected_budget().reserved_count, initial_reserved);
        return;
    }
    crate::replica::query::journal::tests::assert_cold_actor(&sm, &cmd).await;
    // A real selected owner, not just the request, bounds a queued mutation
    // and disclosure of an existing receipt. No Raft state is changed here.
    {
        let view = db.read_view().unwrap();
        let stored = meta_protocol::storage::PersistedStoredMembership::decode(
            &value(&db, Family::HardState, state::APPLIED_MEMBERSHIP_KEY),
            member,
        )
        .unwrap();
        let select = |until| {
            meta_state_machine::source::qualify_query_journal_transport(
                &view,
                g,
                id(f.root.next_index - 1),
                &cmd,
                stored.clone(),
                apply_limits,
                &provider,
                until,
            )
            .unwrap()
        };
        let end = select(cmd.absolute_deadline).unwrap();
        if quality.is_some() {
            assert_eq!(end, time(&f.root, 16));
        }
        assert!(end > cmd.observed_at && end <= anchor.expires_at && end <= admission.expires_at);
        assert!(end < cmd.absolute_deadline);
        assert_eq!(select(cmd.observed_at), None);
        let short = time(&f.root, 5);
        assert_eq!(select(short), Some(short));

        let d = crate::replica::read::deadline::ReadDeadline::start_recovery(
            cmd.observed_at,
            cmd.absolute_deadline,
            std::time::Duration::from_secs(50),
        )
        .unwrap();
        let publication = crate::replica::ReadPublication::new(d, cmd.observed_at, end);
        let proposal = publication
            .proposal_deadline(cmd.absolute_deadline)
            .unwrap();
        assert_eq!(proposal.absolute_deadline(), end);
        publication.check(&Clock(short)).unwrap();
        assert_eq!(
            publication.check(&Clock(end)),
            Err(crate::replica::ReadFailure::PermissionDenied)
        );
        assert!(proposal.check(end, Some(cmd.observed_at)).is_err());
    }
    assert!(matches!(
        apply(&sm, &mut f.root, TypedCommand::QueryJournal(cmd)).await,
        TypedResponse::QueryJournal(_)
    ));
    assert_eq!(selected_budget().reserved_count, initial_reserved + 9);
    let history = QueryJournalAcceptanceReadIntent {
        source_route: source.clone(),
        execution_route: execution_route.clone(),
        owner: subject.clone(),
        selector: QueryId(query.into()),
    };
    {
        let view = db.read_view().unwrap();
        let membership = meta_protocol::storage::PersistedStoredMembership::decode(
            &value(&db, Family::HardState, state::APPLIED_MEMBERSHIP_KEY),
            member,
        )
        .unwrap();
        let issuer_actor = transport_for_fixture(
            &db,
            &f,
            RootActorRole::AuthenticationIssuer,
            &source,
            issuer_cert,
        );
        // A reservation is not yet a committed QUEUED event.
        assert!(matches!(read_query_journal_acceptance(
            &view, g, id(f.root.next_index - 1), &history, &issuer_actor, time(&f.root, 4),
            membership, apply_limits, &provider,
        ).unwrap(), Selection::PendingHeld(end) if end > time(&f.root, 4)));
    }
    // Same original START cannot authorize physical I/O past selected execution/member/admission/floor.
    let overlong = journal_fixture_command(
        &db,
        &f,
        QueryJournalIntent::Start {
            selector: selector.clone(),
            actor: actor.clone(),
            terminal: false,
        },
        4,
        50,
    );
    assert!(!matches!(
        apply(&sm, &mut f.root, TypedCommand::QueryJournal(overlong)).await,
        TypedResponse::QueryJournalEntered { .. } | TypedResponse::QueryJournal(_)
    ));
    assert_eq!(selected_budget().reserved_count, initial_reserved + 9);
    let cmd = journal_fixture_command(
        &db,
        &f,
        QueryJournalIntent::Start {
            selector: selector.clone(),
            actor: actor.clone(),
            terminal: false,
        },
        4,
        15,
    );
    crate::replica::query::journal::tests::assert_cold_actor(&sm, &cmd).await;
    let entered = apply(&sm, &mut f.root, TypedCommand::QueryJournal(cmd.clone())).await;
    let TypedResponse::QueryJournalEntered { receipt } = entered else {
        panic!("first actual journal START must enter")
    };
    assert_eq!(
        apply(&sm, &mut f.root, TypedCommand::QueryJournal(cmd)).await,
        TypedResponse::QueryJournal(receipt)
    );
    let (_, pending) =
        QueryJournalRecord::decode(&value(&db, Family::State, &selected_key), 65536).unwrap();
    let transfer = pending.selected_transfer_observation(false, 65536).unwrap();
    let start_sha = transfer.start_sha256().unwrap();
    assert!(matches!(transfer.phase, FrameTransferPhase::Started { .. }));
    assert_eq!(selected_budget().reserved_count, initial_reserved + 8);
    if quality == Some(quality::Case::UnknownStart) {
        quality_recovery::recover(&db, &mut sm, &mut f, query, standby, admission.origin, None)
            .await;
        return;
    }
    let revision = ImmutableObjectRef {
        provider: target.provider,
        scope_sha256: target.scope_sha256,
        object_key: target.object_key.clone(),
        version_id: "original-initial-version".into(),
        size_bytes: target.size_bytes,
        content_sha256: target.content_sha256,
    };
    let cmd = journal_fixture_command(
        &db,
        &f,
        QueryJournalIntent::Ack {
            selector: selector.clone(),
            actor: actor.clone(),
            start_sha256: start_sha,
            revision: revision.clone(),
            terminal: false,
        },
        5,
        50,
    );
    let original_ack = Box::new(cmd.clone());
    {
        // An ACK preserves the original starter's custody. Its independent
        // status lookup must survive both the owner and original request.
        let stored = meta_protocol::storage::PersistedStoredMembership::decode(
            &value(&db, Family::HardState, state::APPLIED_MEMBERSHIP_KEY),
            member,
        )
        .unwrap();
        let until = time(&f.root, 55);
        let mut status = cmd.clone();
        status.observed_at = time(&f.root, 51);
        assert!(
            status.observed_at >= cmd.absolute_deadline && status.observed_at >= anchor.expires_at
        );
        assert_eq!(
            meta_state_machine::source::qualify_query_journal_transport(
                &db.read_view().unwrap(),
                g,
                id(f.root.next_index - 1),
                &status,
                stored,
                apply_limits,
                &provider,
                until,
            )
            .unwrap(),
            Some(until)
        );
    }
    assert!(matches!(
        apply(&sm, &mut f.root, TypedCommand::QueryJournal(cmd)).await,
        TypedResponse::QueryJournal(_)
    ));
    let wrong = SqlSessionIntent {
        actor: issuer.clone(),
        mutation: SqlSessionMutation::Set {
            session_id: session,
            expected_revision: 0,
            assignment_operation_id: query.as_bytes().to_vec(),
            execution_owner: owner.clone(),
            property: property.clone(),
        },
    };
    let denied = source_fixture_command(
        &db,
        &sm,
        &mut f,
        &source,
        issuer_cert,
        SourceIntent::SqlSession(wrong.clone()),
        wrong.shared_operation_id().unwrap(),
        5,
    )
    .await;
    assert!(
        !matches!(denied,TypedResponse::SourceAuthority(r) if matches!(r.outcome,SourceOutcome::SqlSession{revision:1,..}))
    );
    let cmd = journal_fixture_command(
        &db,
        &f,
        QueryJournalIntent::Verify {
            selector: selector.clone(),
            actor: actor.clone(),
            start_sha256: start_sha,
            revision,
            observed_draft_sha256: selector.draft_sha256,
            terminal: false,
        },
        5,
        50,
    );
    assert!(matches!(
        apply(&sm, &mut f.root, TypedCommand::QueryJournal(cmd)).await,
        TypedResponse::QueryJournal(_)
    ));
    let commit_at = if let Some(case) = quality {
        Box::pin(quality::before_commit(
            &db,
            &sm,
            &mut f,
            case,
            admission.origin,
        ))
        .await
    } else {
        5
    };
    let cmd = journal_fixture_command(
        &db,
        &f,
        QueryJournalIntent::Commit {
            selector: selector.clone(),
            owner: owner.clone(),
            terminal: false,
        },
        commit_at,
        50,
    );
    if matches!(
        quality,
        Some(quality::Case::ChangedEpoch | quality::Case::Expired)
    ) {
        let before = value(&db, Family::State, &selected_key);
        let prior = selected_budget().reserved_count;
        assert!(cmd.observed_at < anchor.expires_at && cmd.observed_at < admission.expires_at);
        assert!(matches!(
            apply(&sm, &mut f.root, TypedCommand::QueryJournal(cmd.clone())).await,
            TypedResponse::ArchiveUnavailable { .. }
        ));
        assert_eq!(value(&db, Family::State, &selected_key), before);
        assert_eq!(selected_budget().reserved_count, prior);
        let (_, record) = QueryJournalRecord::decode(&before, 65536).unwrap();
        assert!(record.active_accepted().is_none());
        assert!(matches!(
            record
                .selected_transfer_observation(false, 65536)
                .unwrap()
                .phase,
            FrameTransferPhase::Verified { .. }
        ));
        quality_recovery::recover(
            &db,
            &mut sm,
            &mut f,
            query,
            standby,
            admission.origin,
            Some((original_ack, cmd)),
        )
        .await;
        return;
    }
    assert!(matches!(
        apply(&sm, &mut f.root, TypedCommand::QueryJournal(cmd)).await,
        TypedResponse::QueryJournal(_)
    ));
    assert_eq!(selected_budget().reserved_count, initial_reserved + 5);
    if quality == Some(quality::Case::Current) {
        let (_, record) =
            QueryJournalRecord::decode(&value(&db, Family::State, &selected_key), 65536).unwrap();
        let accepted = record.active_accepted().unwrap();
        assert_eq!(accepted.original_owner, owner);
        assert_eq!(accepted.subject, subject);
        record.require_original_admission(&admission).unwrap();
        return;
    }
    if matches!(scenario, JournalScenario::Parent) {
        let proof = parent::exercise(&db, &mut sm, &mut f, &owner, &subject.tenant).await;
        let selected = sm.applied_state().await.unwrap();
        drop(sm);
        drop(db);
        let identity = crate::replica::physical_identity(&place).unwrap();
        let db = GroupDb::open_existing(&directory, &identity, batch).unwrap();
        let mut sm = RaftReplica::claim(
            db.clone(),
            batch,
            entry,
            apply_limits,
            snapshot,
            runtime,
            Arc::new(tokio::sync::Semaphore::new(2)),
            &place,
            provider,
        )
        .await
        .unwrap();
        assert_eq!(sm.applied_state().await.unwrap(), selected);
        parent::recover(&db, &mut sm, &mut f, standby.unwrap(), proof).await;
        return;
    }
    if matches!(
        scenario,
        JournalScenario::Paimon | JournalScenario::Iceberg | JournalScenario::GeneratedIceberg(_)
    ) {
        let foreground = ddl::Foreground {
            db: &db,
            route: &source,
            issuer: &issuer,
            journal_actor: actor,
        };
        if matches!(
            scenario,
            JournalScenario::Iceberg | JournalScenario::GeneratedIceberg(_)
        ) {
            let generated = match scenario {
                JournalScenario::GeneratedIceberg(stale) => Some(stale),
                _ => None,
            };
            Box::pin(iceberg::exercise(
                &mut sm, &mut f, foreground, owner, admission, generated,
            ))
            .await;
        } else {
            Box::pin(paimon::exercise(
                &mut sm, &mut f, foreground, owner, admission,
            ))
            .await;
        }
        return;
    }
    if matches!(scenario, JournalScenario::External) {
        let foreground = ddl::Foreground {
            db: &db,
            route: &source,
            issuer: &issuer,
            journal_actor: actor,
        };
        Box::pin(privilege::external::exercise(
            &mut sm,
            &mut f,
            foreground,
            owner,
            admission,
            member,
            apply_limits,
        ))
        .await;
        return;
    }
    if let JournalScenario::Privilege(profile) = scenario {
        let foreground = ddl::Foreground {
            db: &db,
            route: &source,
            issuer: &issuer,
            journal_actor: actor,
        };
        if profile {
            Box::pin(privilege::profile(
                &mut sm, &mut f, foreground, owner, admission,
            ))
            .await;
            return;
        }
        Box::pin(privilege::exercise(
            &mut sm, &mut f, foreground, owner, admission,
        ))
        .await;
        return;
    }
    if matches!(scenario, JournalScenario::TenantAdmin) {
        let foreground = ddl::Foreground {
            db: &db,
            route: &source,
            issuer: &issuer,
            journal_actor: actor,
        };
        Box::pin(tenant::exercise(
            &mut sm, &mut f, foreground, owner, admission,
        ))
        .await;
        return;
    }
    if let JournalScenario::Rules(named) = scenario {
        Box::pin(rules::exercise(
            &db,
            &mut sm,
            &mut f,
            &source,
            owner,
            admission,
            issuer,
            actor,
            member,
            apply_limits,
            named,
            result_provider,
        ))
        .await;
        return;
    }
    if let Some(provider_revision) = semantic_provider {
        Box::pin(semantic::exercise(
            &db,
            &mut sm,
            &mut f,
            &source,
            owner,
            admission,
            issuer,
            provider_revision,
            actor,
        ))
        .await;
        return;
    }
    if matches!(
        scenario,
        JournalScenario::ExpiredAdmission
            | JournalScenario::ExcessDeadline
            | JournalScenario::ExcessLease
            | JournalScenario::MissingMembership
    ) {
        Box::pin(reject_work_without_admission(
            &db, &sm, &mut f, query, &admission, batch, scenario,
        ))
        .await;
        return;
    }
    if matches!(scenario, JournalScenario::DelayedExit) {
        assert!(admission.expires_at < anchor.expires_at);
        let delayed = Box::pin(snapshot_delayed_exit(&db, &mut sm, &mut f, query)).await;
        let selected = sm.applied_state().await.unwrap();
        drop(sm);
        drop(db);
        let identity = crate::replica::physical_identity(&place).unwrap();
        let db = GroupDb::open_existing(&directory, &identity, batch).unwrap();
        let mut sm = RaftReplica::claim(
            db.clone(),
            batch,
            entry,
            apply_limits,
            snapshot,
            runtime,
            Arc::new(tokio::sync::Semaphore::new(2)),
            &place,
            provider,
        )
        .await
        .unwrap();
        assert_eq!(sm.applied_state().await.unwrap(), selected);
        Box::pin(check_delayed_exit(&db, &sm, &mut f, delayed)).await;
        return;
    }
    let renewed = if matches!(scenario, JournalScenario::RetirementHistory) {
        // Keep capacity for the later handoff and physical retirement.
        let response = f
            .operation(
                &db,
                &sm,
                b"renew-history",
                "",
                ExecutionAction::RenewOwned {
                    lease_millis: 20_000,
                },
                5,
                30,
            )
            .await;
        assert!(
            matches!(&response, TypedResponse::ExecutionOwner(_)),
            "{response:?}"
        );
        AnchorState::decode(&value(
            &db,
            Family::State,
            &state::authoritative_anchor_key(g, query).unwrap(),
        ))
        .unwrap()
        .1
        .anchor
    } else {
        Box::pin(check_work_exit_budget(&db, &mut sm, &mut f, query)).await
    };
    assert_eq!(renewed.fencing_token, anchor.fencing_token);
    assert!(renewed.expires_at > anchor.expires_at);
    let mut changed = wrong.clone();
    if let SqlSessionMutation::Set { property, .. } = &mut changed.mutation {
        *property = SqlProperty::Schema("wrong".into());
    }
    let denied = source_fixture_command(
        &db,
        &sm,
        &mut f,
        &source,
        issuer_cert,
        SourceIntent::SqlSession(changed.clone()),
        changed.shared_operation_id().unwrap(),
        6,
    )
    .await;
    assert!(
        !matches!(denied,TypedResponse::SourceAuthority(r) if matches!(r.outcome,SourceOutcome::SqlSession{revision:1,..}))
    );
    let applied = source_fixture_command(
        &db,
        &sm,
        &mut f,
        &source,
        issuer_cert,
        SourceIntent::SqlSession(wrong.clone()),
        wrong.shared_operation_id().unwrap(),
        6,
    )
    .await;
    let TypedResponse::SourceAuthority(mut set_receipt) = applied else {
        panic!("expected a committed SET")
    };
    assert!(matches!(
        set_receipt.outcome,
        SourceOutcome::SqlSession {
            revision: 1,
            assigned_property_rank: Some(2),
            ..
        }
    ));
    let event = [30; 16];
    let target = target_for(event, [31; 32]);
    let terminal = QueryJournalTerminalDraft {
        owner: owner.clone(),
        state: TerminalQueryState::Finished,
        event_id: event,
        timestamp_ms: time(&f.root, 7).epoch_second as u64 * 1000,
        target: target.clone(),
    };
    let selector = JournalEventSelector {
        query_id: query.into(),
        event_id: event,
        draft_sha256: terminal.commitment(65536).unwrap(),
    };
    let cmd = journal_fixture_command(
        &db,
        &f,
        QueryJournalIntent::ReserveTerminal(terminal),
        7,
        50,
    );
    assert!(matches!(
        apply(&sm, &mut f.root, TypedCommand::QueryJournal(cmd)).await,
        TypedResponse::QueryJournal(_)
    ));
    let cmd = journal_fixture_command(
        &db,
        &f,
        QueryJournalIntent::Start {
            selector: selector.clone(),
            actor: actor.clone(),
            terminal: true,
        },
        7,
        15,
    );
    assert!(matches!(
        apply(&sm, &mut f.root, TypedCommand::QueryJournal(cmd)).await,
        TypedResponse::QueryJournalEntered { .. }
    ));
    let (record_revision, record) =
        QueryJournalRecord::decode(&value(&db, Family::State, &selected_key), 65536).unwrap();
    {
        use meta_state_machine::source::{
            JournalTransferReadPurpose as Purpose, QueryJournalTransferReadIntent,
        };
        let view = db.read_view().unwrap();
        let applied_log = id(f.root.next_index - 1);
        let membership = meta_protocol::storage::PersistedStoredMembership::decode(
            &value(&db, Family::HardState, state::APPLIED_MEMBERSHIP_KEY),
            member,
        )
        .unwrap();
        let provider_actor = transport_for_fixture(
            &db,
            &f,
            RootActorRole::QueryJournalProvider,
            &execution_route,
            journal_cert,
        );
        let issuer_actor = transport_for_fixture(
            &db,
            &f,
            RootActorRole::AuthenticationIssuer,
            &source,
            issuer_cert,
        );
        // A terminal START cannot replace the last committed QUEUED fact.
        let Selection::Accepted(queued) = read_query_journal_acceptance(
            &view,
            g,
            applied_log,
            &history,
            &issuer_actor,
            time(&f.root, 7),
            membership.clone(),
            apply_limits,
            &provider,
        )
        .unwrap() else {
            panic!("queued history while terminal is in flight")
        };
        assert_eq!(queued.execution_retired(), Some(false));
        let queued = queued.frames(journal_cert, None).unwrap().unwrap();
        assert!(queued.accepted.acceptance.terminal.is_none());
        assert!(queued.terminal_frame.is_none());
        let transfer = |proof, purpose, limits, offset| {
            let request = QueryJournalTransferReadIntent {
                route: execution_route.clone(),
                selector: selector.clone(),
                terminal: true,
                purpose,
            };
            meta_state_machine::source::read_query_journal_transfer(
                &view,
                g,
                applied_log,
                &request,
                proof,
                time(&f.root, offset),
                membership.clone(),
                limits,
                &provider,
            )
            .unwrap()
        };
        let custody = transfer(
            &provider_actor,
            Purpose::OriginalStartedCustody,
            apply_limits,
            7,
        )
        .unwrap();
        assert_eq!(custody.primary_revision, record_revision);
        assert_eq!(
            custody.transfer,
            record.selected_transfer_observation(true, 65536).unwrap()
        );
        assert_eq!(custody.valid_through, None);
        let live = transfer(&provider_actor, Purpose::LiveOriginalOwner, apply_limits, 7).unwrap();
        assert_eq!(live.transfer, custody.transfer);
        assert!(live
            .valid_through
            .is_some_and(|expires| expires <= renewed.expires_at));
        assert!(transfer(
            &provider_actor,
            Purpose::LiveOriginalOwner,
            apply_limits,
            30
        )
        .is_none());
        assert!(transfer(
            &provider_actor,
            Purpose::OriginalStartedCustody,
            apply_limits,
            30
        )
        .is_some());
        let mut foreign = provider_actor.clone();
        foreign.enrollment_revision += 1;
        assert!(transfer(&foreign, Purpose::OriginalStartedCustody, apply_limits, 7).is_none());
        assert!(transfer(&issuer_actor, Purpose::LiveOriginalOwner, apply_limits, 7).is_none());
        let mut bounded = apply_limits;
        bounded.scan_records = 1;
        assert!(transfer(&provider_actor, Purpose::OriginalStartedCustody, bounded, 7).is_none());
    }
    let start_sha = record
        .selected_transfer_observation(true, 65536)
        .unwrap()
        .start_sha256()
        .unwrap();
    let revision = ImmutableObjectRef {
        provider: target.provider,
        scope_sha256: target.scope_sha256,
        object_key: target.object_key.clone(),
        version_id: "terminal-version".into(),
        size_bytes: target.size_bytes,
        content_sha256: target.content_sha256,
    };
    let cmd = journal_fixture_command(
        &db,
        &f,
        QueryJournalIntent::Ack {
            selector: selector.clone(),
            actor: actor.clone(),
            start_sha256: start_sha,
            revision: revision.clone(),
            terminal: true,
        },
        7,
        50,
    );
    assert!(matches!(
        apply(&sm, &mut f.root, TypedCommand::QueryJournal(cmd)).await,
        TypedResponse::QueryJournal(_)
    ));
    let cmd = journal_fixture_command(
        &db,
        &f,
        QueryJournalIntent::Verify {
            selector: selector.clone(),
            actor,
            start_sha256: start_sha,
            revision,
            observed_draft_sha256: selector.draft_sha256,
            terminal: true,
        },
        7,
        50,
    );
    assert!(matches!(
        apply(&sm, &mut f.root, TypedCommand::QueryJournal(cmd)).await,
        TypedResponse::QueryJournal(_)
    ));
    let cmd = journal_fixture_command(
        &db,
        &f,
        QueryJournalIntent::Commit {
            selector,
            owner,
            terminal: true,
        },
        7,
        50,
    );
    assert!(matches!(
        apply(&sm, &mut f.root, TypedCommand::QueryJournal(cmd)).await,
        TypedResponse::QueryJournal(_)
    ));
    let (record_revision, record) =
        QueryJournalRecord::decode(&value(&db, Family::State, &selected_key), 65536).unwrap();
    assert!(record.terminal());
    assert_eq!(selected_budget().reserved_count, initial_reserved);
    assert_eq!(
        QueryJournalReceipt::future_receipt_reserve(&record, 32768).unwrap(),
        (0, 0)
    );
    // Close the actual first opened original session, remove only its
    // positive active roster member, and replay its exact retained OPEN receipt.
    let close = SqlSessionIntent {
        actor: issuer.clone(),
        mutation: SqlSessionMutation::Close {
            session_id: session,
        },
    };
    let response = source_fixture_command(
        &db,
        &sm,
        &mut f,
        &source,
        issuer_cert,
        SourceIntent::SqlSession(close.clone()),
        close.shared_operation_id().unwrap(),
        8,
    )
    .await;
    assert!(
        matches!(&response,TypedResponse::SourceAuthority(r) if matches!(&r.outcome,SourceOutcome::SqlSession{revision:1,closed:true,..})),
        "actual compact roster CLOSE: {response:?}"
    );
    let roster = sql::SqlSessionCell::decode(&value(
        &db,
        Family::State,
        &sql::sql_tenant_roster_key(g, &subject.tenant).unwrap(),
    ))
    .unwrap()
    .1;
    assert!(
        matches!(roster,sql::SqlSessionCell::TenantRoster(r) if r.require_tenant(&subject.tenant).is_ok()&&r.active.is_empty())
    );
    let closed_roster_raw = value(&db, Family::State, &selected_roster_key);
    let budget_key = state::receipt_budget_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE).unwrap();
    let budget_raw = value(&db, Family::State, &budget_key);
    let replay = source_fixture_command(
        &db,
        &sm,
        &mut f,
        &source,
        issuer_cert,
        SourceIntent::SqlSession(open.clone()),
        open.shared_operation_id().unwrap(),
        8,
    )
    .await;
    assert_eq!(replay, original_open_response);
    assert_eq!(
        value(&db, Family::State, &selected_roster_key),
        closed_roster_raw
    );
    assert_eq!(value(&db, Family::State, &budget_key), budget_raw);
    // True selected physical store retained receipt and original index join.
    let applied_log = id(f.root.next_index - 1);
    let actor = transport_for_fixture(
        &db,
        &f,
        RootActorRole::AuthenticationIssuer,
        &source,
        issuer_cert,
    );
    let membership = meta_protocol::storage::PersistedStoredMembership::decode(
        &value(&db, Family::HardState, state::APPLIED_MEMBERSHIP_KEY),
        member,
    )
    .unwrap();
    let intent = meta_state_machine::source::QueryJournalAcceptanceReadIntent {
        source_route: source,
        execution_route,
        owner: subject,
        selector: Original {
            idempotency_key_sha256: [28; 32],
            scoped_request_sha256: admission.scoped_request_fingerprint,
        },
    };
    let view = db.read_view().unwrap();
    {
        // Each redemption selects the original issuer and current dedicated
        // provider anew. One pinned selection serves both immutable references.
        let current = || {
            let observed = meta_state_machine::source::read_query_journal_acceptance(
                &view,
                g,
                applied_log,
                &intent,
                &actor,
                time(&f.root, 8),
                membership.clone(),
                apply_limits,
                &provider,
            )
            .unwrap();
            let meta_state_machine::source::SelectedQueryJournalAcceptance::Accepted(value) =
                observed
            else {
                panic!("actual retained issuer acceptance");
            };
            value
        };
        let missing = meta_state_machine::source::QueryJournalAcceptanceReadIntent {
            selector: Original {
                idempotency_key_sha256: [113; 32],
                scoped_request_sha256: admission.scoped_request_fingerprint,
            },
            ..intent.clone()
        };
        let absent = meta_state_machine::source::read_query_journal_acceptance(
            &view,
            g,
            applied_log,
            &missing,
            &actor,
            time(&f.root, 8),
            membership.clone(),
            apply_limits,
            &provider,
        )
        .unwrap();
        assert!(
            matches!(absent, meta_state_machine::source::SelectedQueryJournalAcceptance::Absent(floor)
      if floor > time(&f.root, 8))
        );
        // A conflicting submission is visible only while the original terminal
        // receipt is retained. Let that end inside the read and recovery budgets.
        let observed = time(&f.root, 8);
        let replay_end = record
            .accepted()
            .unwrap()
            .replay_valid_through()
            .unwrap()
            .unwrap();
        let mut conflict = intent.clone();
        let Original {
            scoped_request_sha256,
            ..
        } = &mut conflict.selector
        else {
            unreachable!()
        };
        scoped_request_sha256[0] ^= 1;
        let conflict_at = |now| {
            meta_state_machine::source::read_query_journal_acceptance(
                &view,
                g,
                applied_log,
                &conflict,
                &actor,
                now,
                membership.clone(),
                apply_limits,
                &provider,
            )
            .unwrap()
        };
        let meta_state_machine::source::SelectedQueryJournalAcceptance::Conflict(valid_through) =
            conflict_at(observed)
        else {
            panic!("retained conflicting request")
        };
        assert_eq!(valid_through, replay_end);
        let deadline =
            crate::replica::read::deadline::ReadDeadline::start(observed, time(&f.root, 12))
                .unwrap();
        let publication = crate::replica::ReadPublication::new(deadline, observed, valid_through);
        publication.check(&Clock(observed)).unwrap();
        assert_eq!(
            publication.check(&Clock(replay_end)),
            Err(crate::replica::ReadFailure::PermissionDenied)
        );
        assert!(matches!(conflict_at(replay_end),
      meta_state_machine::source::SelectedQueryJournalAcceptance::ReceiptExpired(floor) if floor > replay_end));
        let actual = current();
        assert_eq!(actual.execution_retired(), None);
        assert_eq!(&actual.observation().acceptance, record.accepted().unwrap());
        let claim = actual.frames(journal_cert, None).unwrap().unwrap();
        assert_eq!(claim.issuer, actor);
        let history_at = |now, limits| {
            read_query_journal_acceptance(
                &view,
                g,
                applied_log,
                &history,
                &actor,
                now,
                membership.clone(),
                limits,
                &provider,
            )
            .unwrap()
        };
        let Selection::Accepted(by_id) = history_at(observed, apply_limits) else {
            panic!("missing retained query history");
        };
        assert_eq!(by_id.execution_retired(), Some(false));
        assert_eq!(
            by_id.frames(journal_cert, None).unwrap().as_ref(),
            Some(&claim)
        );
        let Selection::Accepted(by_id) = history_at(observed, apply_limits) else {
            panic!("missing retained query history");
        };
        assert!(by_id.frames(issuer_cert, None).unwrap().is_none());
        assert!(matches!(history_at(replay_end, apply_limits),
            Selection::ReceiptExpired(floor) if floor > replay_end));
        let verify_terminal_evidence = |selector| {
            let terminal = QueryJournalAcceptanceReadIntent {
                selector,
                ..history.clone()
            };
            let Selection::Accepted(evidence) = read_query_journal_acceptance(
                &view,
                g,
                applied_log,
                &terminal,
                &actor,
                replay_end,
                membership.clone(),
                apply_limits,
                &provider,
            )
            .unwrap() else {
                panic!("terminal evidence unavailable at the original replay boundary");
            };
            assert_eq!(
                evidence.observation().original_replay_valid_through,
                Some(replay_end)
            );
            assert!(evidence.observation().valid_through > replay_end);
            assert_eq!(evidence.execution_retired(), None);
            let frames = evidence.frames(journal_cert, None).unwrap().unwrap();
            assert_eq!(frames.terminal_frame, claim.terminal_frame);
            assert_eq!(frames.canonical_body, claim.canonical_body);
        };
        use meta_state_machine::source::QueryJournalAcceptanceSelector::{
            TerminalAudit, TerminalAuditClaim,
        };
        verify_terminal_evidence(TerminalAudit(query.into()));
        // Keep page fixtures out of the async state machine's poll frame.
        let verify_list = || {
            use meta_protocol::source::acl::{AclCell, AclIdentity};
            use meta_state_machine::source::{list_query_terminal_audits, QueryAuditListing};
            let (_, AclCell::AuthorizationRevision(authorization_revision)) =
                AclCell::decode(&value(
                    &db,
                    Family::State,
                    &AclIdentity::AuthorizationRevision.key(g).unwrap(),
                ))
                .unwrap()
            else {
                panic!("missing authorization revision");
            };
            let listing = QueryAuditListing {
                source_route: intent.source_route.clone(),
                execution_route: intent.execution_route.clone(),
                owner: intent.owner.clone(),
                authorization_revision,
                limit: 1,
                through_revision: None,
                after_query_id: None,
            };
            let list = |request: &QueryAuditListing, limits| {
                list_query_terminal_audits(
                    &view,
                    g,
                    applied_log,
                    request,
                    &actor,
                    replay_end,
                    membership.clone(),
                    limits,
                    &provider,
                )
                .unwrap()
            };
            let page = list(&listing, apply_limits).expect("audit survives receipt expiration");
            assert_eq!(page.through_revision, applied_log.index);
            assert!(!page.has_more);
            assert_eq!(page.candidates.len(), 1);
            let item = &page.candidates[0];
            assert_eq!(item.query_id, query);
            assert_eq!(item.original_key, [28; 32]);
            assert_eq!(item.primary_revision, claim.accepted.primary_revision);
            let mut next = listing.clone();
            next.after_query_id = Some(query.into());
            assert!(list(&next, apply_limits).is_none());
            next.through_revision = Some(page.through_revision);
            assert!(list(&next, apply_limits).unwrap().candidates.is_empty());
            next.through_revision = Some(item.primary_revision - 1);
            assert!(list(&next, apply_limits).is_none());
            let mut wrong = listing.clone();
            wrong.owner.tenant.push_str("-other");
            assert!(list(&wrong, apply_limits).is_none());
            let mut stale = listing.clone();
            stale.authorization_revision += 1;
            assert!(list(&stale, apply_limits).is_none());
            let mut limited = apply_limits;
            limited.scan_records = 1;
            assert!(list(&listing, limited).is_none());
            let mut oversized = listing;
            oversized.limit = 17;
            assert!(list(&oversized, apply_limits).is_none());
        };
        verify_list();
        verify_terminal_evidence(TerminalAuditClaim {
            idempotency_key_sha256: [28; 32],
            scoped_request_sha256: admission.scoped_request_fingerprint,
        });
        let mut limited = apply_limits;
        limited.scan_records = 1;
        assert!(matches!(
            history_at(observed, limited),
            Selection::Unavailable
        ));
        let missing_history = QueryJournalAcceptanceReadIntent {
            selector: QueryId("no-such-query".into()),
            ..history.clone()
        };
        assert!(matches!(read_query_journal_acceptance(
            &view, g, applied_log, &missing_history, &actor, observed, membership.clone(), apply_limits, &provider,
        ).unwrap(), Selection::Absent(floor) if floor > observed));
        let mut changed = history.clone();
        changed.owner.principal = "not-a-member".into();
        assert!(matches!(
            read_query_journal_acceptance(
                &view,
                g,
                applied_log,
                &changed,
                &actor,
                observed,
                membership.clone(),
                apply_limits,
                &provider,
            )
            .unwrap(),
            Selection::Unavailable
        ));
        let mut foreign = actor.clone();
        foreign.enrollment_revision += 1;
        assert!(matches!(
            read_query_journal_acceptance(
                &view,
                g,
                applied_log,
                &history,
                &foreign,
                observed,
                membership.clone(),
                apply_limits,
                &provider,
            )
            .unwrap(),
            Selection::Unavailable
        ));
        let provider_actor = transport_for_fixture(
            &db,
            &f,
            RootActorRole::QueryJournalProvider,
            &intent.execution_route,
            journal_cert,
        );
        assert_eq!(claim.provider_actor, provider_actor);
        let original = record.accepted().unwrap();
        let canonical = original.canonical_accepted_bytes(65536).unwrap();
        assert_eq!(claim.canonical_body, canonical);
        let terminal = claim.terminal_frame.as_ref().unwrap();
        for (frame, is_terminal) in [(&claim.accepted_frame, false), (terminal, true)] {
            let reference = original
                .canonical_event_reference(is_terminal, 65536)
                .unwrap();
            assert_eq!(frame.canonical_reference, reference);
            assert_eq!(frame.identity.terminal, is_terminal);
            assert_eq!(frame.identity.primary_revision, record_revision);
            assert_eq!(
                frame.identity.acceptance_sha256,
                <[u8; 32]>::from(Sha256::digest(&canonical))
            );
            assert_eq!(
                frame.identity.reference_sha256,
                <[u8; 32]>::from(Sha256::digest(&reference))
            );
        }
        let accepted = &claim.accepted_frame.identity;
        let terminal = &terminal.identity;
        let redeem = |provider, original, last| {
            current()
                .frames(journal_cert, Some((provider, original, last)))
                .unwrap()
        };
        assert_eq!(
            redeem(&provider_actor, accepted, Some(terminal)).as_ref(),
            Some(&claim)
        );
        assert!(current().frames(issuer_cert, None).unwrap().is_none());
        let mut different = provider_actor.clone();
        different.permanent_process_sha256[0] ^= 1;
        assert!(redeem(&different, accepted, Some(terminal)).is_none());
        assert!(redeem(&provider_actor, accepted, None).is_none());
        let mut stale = accepted.clone();
        stale.primary_revision -= 1;
        assert!(redeem(&provider_actor, &stale, Some(terminal)).is_none());
        let mut other = terminal.clone();
        other.reference_sha256[0] ^= 1;
        assert!(redeem(&provider_actor, accepted, Some(&other)).is_none());
    }
    // A valid primary alone cannot prove the retained pair. Use fresh physical
    // views to check missing and mismatched reverse rows, then restore the original.
    {
        let key = journal::query_idempotency_key(g, &history.owner.principal, [28; 32]).unwrap();
        let raw = value(&db, Family::Auxiliary, &key);
        let (rev, mut index) = journal::QueryJournalIdempotency::decode(&raw).unwrap();
        index.acceptance_sha256[0] ^= 1;
        let changed = index.encode(rev).unwrap();
        for (replacement, reason) in [
            (None, "primary without idempotency"),
            (Some(&changed), "retained primary/index mismatch"),
        ] {
            let mut write = meta_storage::AtomicBatch::new(batch);
            match replacement {
                Some(bytes) => write.put(Family::Auxiliary, &key, bytes).unwrap(),
                None => write.delete(Family::Auxiliary, &key).unwrap(),
            }
            assert_eq!(
                db.commit(write).unwrap(),
                meta_storage::CommitOutcome::Applied
            );
            let changed_view = db.read_view().unwrap();
            let error = read_query_journal_acceptance(
                &changed_view,
                g,
                applied_log,
                &history,
                &actor,
                time(&f.root, 8),
                membership.clone(),
                apply_limits,
                &provider,
            )
            .err()
            .expect("history without its exact reverse index");
            assert!(error.to_string().contains(reason), "{error}");
        }
        let mut restore = meta_storage::AtomicBatch::new(batch);
        restore.put(Family::Auxiliary, &key, &raw).unwrap();
        assert_eq!(
            db.commit(restore).unwrap(),
            meta_storage::CommitOutcome::Applied
        );
    }
    // Closing the session keeps the receipt bound to the originally assigned key.
    // Both keys are present in the retained revision.
    let check = crate::replica::source::snapshot::require_session_assignment;
    check(&view, g, &set_receipt).unwrap();
    if let SourceOutcome::SqlSession {
        assigned_property_rank,
        ..
    } = &mut set_receipt.outcome
    {
        *assigned_property_rank = Some(1);
    }
    let encoded = set_receipt.encode(32768).unwrap();
    let changed =
        meta_protocol::source::publication::SourceAuthorityReceipt::decode(&encoded, 32768)
            .unwrap();
    assert!(check(&view, g, &changed)
        .unwrap_err()
        .to_string()
        .contains("retained SET differs"));
    // Actual selected snapshot proof accepts the genuine original chronology.
    // A checksum-valid alternative with the same exact original semantic event
    // and index cannot transplant a Reserve before original admission.
    let mut closure = crate::replica::query::snapshot::QueryJournalSnapshot::load(
        &view,
        g,
        applied_log,
        &provider,
        false,
        apply_limits.scan_records,
        apply_limits.scan_bytes,
    )
    .unwrap()
    .unwrap();
    let genuine = journal::validate_relative_record(
        false,
        &selected_key[9..],
        &record.encode(record_revision, 65536).unwrap(),
    )
    .unwrap();
    closure.observe(&genuine).unwrap();
    drop(closure);
    let mut forged = record.clone();
    let QueryJournalRecord::Accepted {
        accepted_transfer, ..
    } = &mut forged
    else {
        unreachable!()
    };
    accepted_transfer.reserved_at = id(1);
    let forged = journal::validate_relative_record(
        false,
        &selected_key[9..],
        &forged.encode(record_revision, 65536).unwrap(),
    )
    .unwrap();
    let mut closure = crate::replica::query::snapshot::QueryJournalSnapshot::load(
        &view,
        g,
        applied_log,
        &provider,
        false,
        apply_limits.scan_records,
        apply_limits.scan_bytes,
    )
    .unwrap()
    .unwrap();
    let rejected = closure.observe(&forged).unwrap_err();
    assert!(
        rejected
            .to_string()
            .contains("historical original query admission mismatch"),
        "{rejected}"
    );
    drop(closure);
    drop(view);
    if matches!(scenario, JournalScenario::RetirementHistory) {
        let key = state::authoritative_anchor_key(g, query).unwrap();
        let expected = || {
            let anchor = AnchorState::decode(&value(&db, Family::State, &key))
                .unwrap()
                .1;
            owner::ExpectedExecution {
                owner_id: anchor.anchor.owner_id,
                owner_incarnation: anchor.anchor.owner_incarnation,
                token: anchor.anchor.fencing_token,
                version: anchor.version,
            }
        };
        let observed = time(&f.root, 8);
        let read_history = |index| {
            let selected = db.read_view().unwrap();
            let Selection::Accepted(row) = read_query_journal_acceptance(
                &selected,
                g,
                id(index),
                &history,
                &actor,
                observed,
                membership.clone(),
                apply_limits,
                &provider,
            )
            .unwrap() else {
                panic!("expected retained history after execution transition");
            };
            let retired = row.execution_retired();
            assert!(row.frames(journal_cert, None).unwrap().is_some());
            retired
        };
        let yielded = f
            .operation(
                &db,
                &sm,
                b"history-yield",
                query,
                ExecutionAction::Yield { old: expected() },
                8,
                50,
            )
            .await;
        assert!(
            matches!(&yielded, TypedResponse::ExecutionOwner(_)),
            "{yielded:?}"
        );
        assert_eq!(read_history(f.root.next_index - 1), Some(false));
        let old = expected();
        let token = old.token;
        let replaced = f
            .operation(
                &db,
                &sm,
                b"history-replace",
                query,
                ExecutionAction::ReplaceExpired {
                    old,
                    lease_millis: 10_000,
                },
                8,
                50,
            )
            .await;
        assert!(
            matches!(&replaced, TypedResponse::ExecutionOwner(_)),
            "{replaced:?}"
        );
        assert!(expected().token > token);
        assert_eq!(read_history(f.root.next_index - 1), Some(false));
        let retired = f
            .operation(
                &db,
                &sm,
                b"history-retire",
                query,
                ExecutionAction::Retire { old: expected() },
                8,
                50,
            )
            .await;
        assert!(
            matches!(&retired, TypedResponse::ExecutionOwner(_)),
            "{retired:?}"
        );
        let applied = f.root.next_index - 1;
        assert_eq!(read_history(applied), Some(true));

        // Neither a missing grant nor a missing reverse index is a drain proof.
        let last = expected();
        let index =
            state::authoritative_owner_index_key(g, &last.owner_id, &last.owner_incarnation, query)
                .unwrap();
        for (family, key) in [(Family::State, key), (Family::Auxiliary, index)] {
            let raw = value(&db, family, &key);
            let mut remove = meta_storage::AtomicBatch::new(batch);
            remove.delete(family, &key).unwrap();
            assert_eq!(
                db.commit(remove).unwrap(),
                meta_storage::CommitOutcome::Applied
            );
            assert_eq!(read_history(applied), None);
            let mut restore = meta_storage::AtomicBatch::new(batch);
            restore.put(family, &key, &raw).unwrap();
            assert_eq!(
                db.commit(restore).unwrap(),
                meta_storage::CommitOutcome::Applied
            );
            assert_eq!(read_history(applied), Some(true));
        }
    }
    drop(sm);
    drop(db);
}

#[tokio::test]
async fn actual_file_space_and_storage_profile_lifecycle_is_atomic_and_exact() {
    use meta_protocol::source::{
        file::{
            storage_profile_incarnation, FileSpaceAction, FileSpaceIntent, FileSpaceMutation,
            FileSpaceType, FileStorageType, StorageProfileAction, StorageProfileDefinition,
            StorageProfileIntent, StorageProfileState, MAX_PROFILE_OPTION_VALUE_BYTES,
        },
        publication::{
            SourceAuthorityReceipt, SourceAuthorityRejection, SourceCell, MAX_SOURCE_CELL_BYTES,
        },
    };
    let folder = std::env::temp_dir().join(format!(
        "meta-v17-file-registry-native-{}",
        std::process::id()
    ));
    let mut dir = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        dir.mode(0o700);
    }
    dir.create(&folder).unwrap();
    let temp = Temp(fs::canonicalize(folder).unwrap());
    let directory = GroupDirectory::new(&temp.0, std::ffi::OsStr::new("db")).unwrap();
    let place = GroupPlacementIdentity {
        cluster_incarnation: b"actual-file-registry-fixture".to_vec(),
        group_id: b"root".to_vec(),
        node_id: 1,
        storage_generation: 1,
    };
    let member = MembershipLimits {
        max_configs: 4,
        max_voters_per_config: 10,
        max_nodes: 20,
        max_endpoint_bytes: 128,
        max_payload_bytes: 4096,
    };
    let features =
        1 | 4 | 8 | 32 | 64 | 128 | meta_protocol::managed::format::MANAGED_SOURCE_FEATURES | 1024;
    let entry = EntryLimits {
        max_entry_payload_bytes: 4 * 1024 * 1024 + 256,
        max_command_bytes: 4 * 1024 * 1024,
        membership: member,
        supported_features: features,
    };
    let batch = BatchLimits::new(
        4096,
        16384,
        entry.max_encoded_entry_bytes().unwrap(),
        128 * 1024 * 1024,
    )
    .unwrap();
    let apply_limits = ApplyLimits {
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
        max_stream_bytes: FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES,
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
        uniqueness_bytes: usize::try_from(FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES).unwrap(),
    };
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let (db, mut sm) = RaftReplica::create_new(
        &directory,
        &place,
        batch,
        entry,
        apply_limits,
        snapshot,
        runtime,
        Arc::new(tokio::sync::Semaphore::new(2)),
        provider.clone(),
    )
    .await
    .unwrap();
    let initial =
        root::qualify_initial_root(&db, &mut sm, &place, member, apply_limits, snapshot).await;
    let mut f = qualify_execution_domain(
        &db,
        &mut sm,
        &place,
        initial,
        member,
        snapshot,
        apply_limits,
        &provider,
    )
    .await;
    let g = generation(&db);
    let (_, source, _) = state::decode_route(&value(
        &db,
        Family::State,
        &state::route_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE).unwrap(),
    ))
    .unwrap();
    let cert = f.certificate;
    let revision = f.enrollment_revision;
    let file_intent = |action: FileSpaceAction| {
        SourceIntent::FileSpace(Box::new(FileSpaceIntent {
            coordinator_certificate_sha256: cert,
            coordinator_enrollment_revision: revision,
            coordinator_id: "execution-coordinator".into(),
            coordinator_incarnation: "execution-inc".into(),
            action,
        }))
    };
    let profile_intent = |action: StorageProfileAction| {
        SourceIntent::StorageProfile(Box::new(StorageProfileIntent {
            coordinator_certificate_sha256: cert,
            coordinator_enrollment_revision: revision,
            coordinator_id: "execution-coordinator".into(),
            coordinator_incarnation: "execution-inc".into(),
            action,
        }))
    };
    async fn send(
        db: &GroupDb,
        sm: &RaftReplica,
        f: &mut QualifiedExecutionFixture,
        source: &MetaScopeRoute,
        intent: SourceIntent,
        op: &[u8],
        at: i64,
    ) -> TypedResponse {
        let transport =
            transport_for_fixture(db, f, RootActorRole::Coordinator, source, f.certificate);
        let mut cmd = SourceAuthorityCommand {
            transport_actor: transport,
            route: source.clone(),
            operation_id: op.to_vec(),
            absolute_deadline: time(&f.root, 200),
            intent,
            intent_sha256: [0; 32],
            observed_at: time(&f.root, at),
            activation_version: 1,
            archive_evidence: Some(empty_evidence(db, SECURITY_SOURCE_PUBLICATION_SCOPE)),
        };
        cmd.intent_sha256 = cmd.digest().unwrap();
        apply(sm, &mut f.root, TypedCommand::SourceAuthority(cmd)).await
    }
    let definition = StorageProfileDefinition {
        name: "media".into(),
        storage_type: FileStorageType::S3,
        bucket: "bucket".into(),
        prefix: "prefix".into(),
        endpoint: "https://s3.example".into(),
        region: "us-east-1".into(),
        options: vec![
            ("expected-bucket-owner".into(), "123456789012".into()),
            ("path-style-access".into(), "false".into()),
        ],
    };
    // All three requests are valid on the wire. The first exceeds the row
    // limit, the second only exceeds it with the original receipt fields,
    // and the third fits both formats but exceeds the committed scope budget.
    let before = sm.qualification_records().await.unwrap();
    let (_, budget) = ReceiptBudget::decode(&value(
        &db,
        Family::State,
        &state::receipt_budget_key(g, &source.scope_id).unwrap(),
    ))
    .unwrap();
    for (last_len, cell_fits, receipt_fits) in [
        (MAX_PROFILE_OPTION_VALUE_BYTES, false, false),
        (1600, true, false),
        (0, true, true),
    ] {
        let mut large = definition.clone();
        large.options = (0..32)
            .map(|i| {
                let len = if i == 31 {
                    last_len
                } else {
                    MAX_PROFILE_OPTION_VALUE_BYTES
                };
                (format!("opt-{i:02}"), "a".repeat(len))
            })
            .collect();
        let intent = profile_intent(StorageProfileAction::CreateIfAbsent(large.clone()));
        let body = intent.encode_body().unwrap();
        assert_eq!(
            SourceIntent::decode_body(intent.discriminator(), &body).unwrap(),
            intent
        );
        let op = b"profile-create";
        let applied_revision = f.root.next_index;
        let absolute_deadline = time(&f.root, 200);
        let intent_sha256 =
            SourceAuthorityCommand::intent_digest(&source.scope_id, op, absolute_deadline, &intent)
                .unwrap();
        let profile = Box::new(StorageProfileState {
            definition: large,
            incarnation_id: storage_profile_incarnation(op),
            revision: 1,
        });
        assert_eq!(
            SourceCell::StorageProfile(profile.clone())
                .encode(applied_revision)
                .is_ok(),
            cell_fits
        );
        let receipt = SourceAuthorityReceipt {
            operation_id: op.to_vec(),
            intent_sha256,
            applied_revision,
            absolute_deadline,
            outcome: SourceOutcome::StorageProfile {
                action: 1,
                profile: Some(profile),
                changed: true,
            },
        };
        let size = receipt.encode(u32::MAX as usize).unwrap().len();
        let limit = meta_protocol::storage::max_encoded_envelope_bytes;
        assert_eq!(size <= limit(MAX_SOURCE_CELL_BYTES).unwrap(), receipt_fits);
        assert!(size > limit(budget.max_receipt_payload as usize).unwrap());
        assert_eq!(
            send(&db, &sm, &mut f, &source, intent, op, 5).await,
            TypedResponse::SourceAuthorityRejected {
                operation_id: op.to_vec(),
                intent_sha256,
                applied_revision,
                reason: SourceAuthorityRejection::Capacity,
            }
        );
        assert_eq!(sm.qualification_records().await.unwrap(), before);
    }
    let response = send(
        &db,
        &sm,
        &mut f,
        &source,
        profile_intent(StorageProfileAction::CreateIfAbsent(definition.clone())),
        b"profile-create",
        5,
    )
    .await;
    let TypedResponse::SourceAuthority(receipt) = response else {
        panic!("storage profile create: {response:?}")
    };
    let SourceOutcome::StorageProfile {
        action,
        profile: Some(profile),
        changed,
    } = &receipt.outcome
    else {
        panic!("storage profile outcome")
    };
    assert_eq!((*action, *changed, profile.revision), (1, true, 1));
    assert_eq!(profile.definition, definition);
    let incarnation = profile.incarnation_id;
    let revision_key =
        meta_protocol::source::file::storage_profile_key(g, "media", &incarnation, 1).unwrap();
    assert!(db.read(Family::State, &revision_key).unwrap().is_some());
    let replay = send(
        &db,
        &sm,
        &mut f,
        &source,
        profile_intent(StorageProfileAction::CreateIfAbsent(definition.clone())),
        b"profile-create",
        5,
    )
    .await;
    assert_eq!(replay, TypedResponse::SourceAuthority(receipt.clone()));
    let stage_action = FileSpaceAction::Create {
        space_type: FileSpaceType::Stage,
        catalog: "lake".into(),
        schema: "raw".into(),
        name: "events".into(),
        external: false,
        storage_profile: "media".into(),
        location: String::new(),
        directory_enabled: true,
        comment: "first".into(),
        owner: "writer".into(),
        if_not_exists: false,
    };
    let response = send(
        &db,
        &sm,
        &mut f,
        &source,
        file_intent(stage_action.clone()),
        b"stage-create",
        6,
    )
    .await;
    let TypedResponse::SourceAuthority(receipt) = response else {
        panic!("stage create: {response:?}")
    };
    let SourceOutcome::FileSpace {
        action,
        space: Some(stage),
        changed,
    } = &receipt.outcome
    else {
        panic!("stage outcome")
    };
    assert_eq!((*action, *changed), (1, true));
    let stage_id = stage.id;
    assert_eq!(stage.created_at, time(&f.root, 6));
    assert_eq!(stage.updated_at, time(&f.root, 6));
    assert_eq!(
        stage.managed_root,
        meta_protocol::source::file::managed_root(FileSpaceType::Stage, &stage_id)
    );
    let name_key = meta_protocol::source::file::file_space_name_key(
        g,
        FileSpaceType::Stage,
        "lake",
        "raw",
        "events",
    )
    .unwrap();
    assert!(db.read(Family::State, &name_key).unwrap().is_some());
    let duplicate = send(
        &db,
        &sm,
        &mut f,
        &source,
        file_intent(FileSpaceAction::Create {
            space_type: FileSpaceType::Stage,
            catalog: "lake".into(),
            schema: "raw".into(),
            name: "events".into(),
            external: false,
            storage_profile: "media".into(),
            location: String::new(),
            directory_enabled: true,
            comment: "first".into(),
            owner: "writer".into(),
            if_not_exists: true,
        }),
        b"stage-create-if",
        7,
    )
    .await;
    let TypedResponse::SourceAuthority(duplicate) = duplicate else {
        panic!("duplicate if not exists: {duplicate:?}")
    };
    assert!(
        matches!(duplicate.outcome,SourceOutcome::FileSpace{action:1,changed:false,space:Some(ref s)} if s.id==stage_id)
    );
    let refused = send(
        &db,
        &sm,
        &mut f,
        &source,
        file_intent(stage_action),
        b"stage-create-conflict",
        7,
    )
    .await;
    assert!(
        matches!(
            refused,
            TypedResponse::SourceAuthorityRejected {
                reason: meta_protocol::source::publication::SourceAuthorityRejection::Conflict,
                ..
            }
        ),
        "duplicate create must conflict: {refused:?}"
    );
    let response = send(
        &db,
        &sm,
        &mut f,
        &source,
        file_intent(FileSpaceAction::Alter {
            space_type: FileSpaceType::Stage,
            catalog: "lake".into(),
            schema: "raw".into(),
            name: "events".into(),
            mutation: FileSpaceMutation::SetComment("changed".into()),
        }),
        b"stage-alter",
        8,
    )
    .await;
    let TypedResponse::SourceAuthority(altered) = response else {
        panic!("stage alter: {response:?}")
    };
    let SourceOutcome::FileSpace {
        action: 2,
        space: Some(altered),
        changed: true,
    } = &altered.outcome
    else {
        panic!("altered outcome")
    };
    assert_eq!(altered.comment, "changed");
    assert_eq!(altered.created_at, time(&f.root, 6));
    assert_eq!(altered.updated_at, time(&f.root, 8));
    let response = send(
        &db,
        &sm,
        &mut f,
        &source,
        file_intent(FileSpaceAction::Rename {
            space_type: FileSpaceType::Stage,
            catalog: "lake".into(),
            schema: "raw".into(),
            name: "events".into(),
            new_name: "renamed".into(),
        }),
        b"stage-rename",
        9,
    )
    .await;
    let TypedResponse::SourceAuthority(renamed) = response else {
        panic!("stage rename: {response:?}")
    };
    let SourceOutcome::FileSpace {
        action: 3,
        space: Some(renamed),
        changed: true,
    } = &renamed.outcome
    else {
        panic!("renamed outcome")
    };
    assert_eq!((renamed.id, renamed.name.as_str()), (stage_id, "renamed"));
    assert!(db.read(Family::State, &name_key).unwrap().is_none());
    let renamed_key = meta_protocol::source::file::file_space_name_key(
        g,
        FileSpaceType::Stage,
        "lake",
        "raw",
        "renamed",
    )
    .unwrap();
    assert!(db.read(Family::State, &renamed_key).unwrap().is_some());
    let external = FileSpaceAction::Create {
        space_type: FileSpaceType::Volume,
        catalog: "lake".into(),
        schema: "raw".into(),
        name: "ext".into(),
        external: true,
        storage_profile: "media".into(),
        location: "s3://bucket/prefix/ext".into(),
        directory_enabled: false,
        comment: String::new(),
        owner: "writer".into(),
        if_not_exists: false,
    };
    let response = send(
        &db,
        &sm,
        &mut f,
        &source,
        file_intent(external),
        b"volume-ext",
        10,
    )
    .await;
    let TypedResponse::SourceAuthority(created_volume) = response else {
        panic!("external volume: {response:?}")
    };
    let SourceOutcome::FileSpace {
        action: 1,
        space: Some(volume),
        changed: true,
    } = &created_volume.outcome
    else {
        panic!("external volume outcome")
    };
    assert!(
        volume.external
            && volume.managed_root.is_empty()
            && volume.location == "s3://bucket/prefix/ext"
    );
    let overlap = send(
        &db,
        &sm,
        &mut f,
        &source,
        file_intent(FileSpaceAction::Create {
            space_type: FileSpaceType::Volume,
            catalog: "lake".into(),
            schema: "raw".into(),
            name: "ext-child".into(),
            external: true,
            storage_profile: "media".into(),
            location: "s3://bucket/prefix/ext/child".into(),
            directory_enabled: false,
            comment: String::new(),
            owner: "writer".into(),
            if_not_exists: false,
        }),
        b"volume-overlap",
        11,
    )
    .await;
    assert!(
        matches!(
            overlap,
            TypedResponse::SourceAuthorityRejected {
                reason: meta_protocol::source::publication::SourceAuthorityRejection::Conflict,
                ..
            }
        ),
        "overlapping location must conflict: {overlap:?}"
    );
    let response = send(
        &db,
        &sm,
        &mut f,
        &source,
        profile_intent(StorageProfileAction::Unregister {
            name: "media".into(),
        }),
        b"profile-unregister",
        12,
    )
    .await;
    let TypedResponse::SourceAuthority(removed) = response else {
        panic!("profile unregister: {response:?}")
    };
    assert!(matches!(
        removed.outcome,
        SourceOutcome::StorageProfile {
            action: 2,
            changed: true,
            profile: Some(_)
        }
    ));
    assert!(db
        .read(
            Family::State,
            &meta_protocol::source::file::storage_profile_current_key(g, "media").unwrap()
        )
        .unwrap()
        .is_none());
    assert!(db.read(Family::State, &revision_key).unwrap().is_some());
    let response = send(
        &db,
        &sm,
        &mut f,
        &source,
        profile_intent(StorageProfileAction::CreateIfAbsent(definition)),
        b"profile-recreate",
        13,
    )
    .await;
    let TypedResponse::SourceAuthority(recreated) = response else {
        panic!("profile recreate: {response:?}")
    };
    let SourceOutcome::StorageProfile {
        action: 1,
        profile: Some(profile),
        changed: true,
    } = &recreated.outcome
    else {
        panic!("recreated profile outcome")
    };
    assert_eq!(profile.revision, 1);
    assert_ne!(profile.incarnation_id, incarnation);
    assert!(db.read(Family::State, &revision_key).unwrap().is_some());
    let response = send(
        &db,
        &sm,
        &mut f,
        &source,
        file_intent(FileSpaceAction::Drop {
            space_type: FileSpaceType::Volume,
            catalog: "lake".into(),
            schema: "raw".into(),
            name: "ext".into(),
            if_exists: false,
        }),
        b"volume-drop",
        14,
    )
    .await;
    let TypedResponse::SourceAuthority(dropped) = response else {
        panic!("volume drop: {response:?}")
    };
    assert!(matches!(
        dropped.outcome,
        SourceOutcome::FileSpace {
            action: 4,
            changed: true,
            space: Some(_)
        }
    ));
    assert!(db
        .read(
            Family::State,
            &meta_protocol::source::file::file_space_key(g, &volume.id).unwrap()
        )
        .unwrap()
        .is_none());
    let response = send(
        &db,
        &sm,
        &mut f,
        &source,
        file_intent(FileSpaceAction::Drop {
            space_type: FileSpaceType::Volume,
            catalog: "lake".into(),
            schema: "raw".into(),
            name: "ext".into(),
            if_exists: true,
        }),
        b"volume-drop-missing",
        15,
    )
    .await;
    let TypedResponse::SourceAuthority(dropped) = response else {
        panic!("volume drop missing: {response:?}")
    };
    assert!(matches!(
        dropped.outcome,
        SourceOutcome::FileSpace {
            action: 4,
            changed: false,
            space: None
        }
    ));

    // Draining retains the credential and can finish existing work. Neither
    // registry mutation below carries an execution anchor.
    let registry = f
        .root
        .active_scopes
        .iter()
        .find(|r| r.scope_id == COORDINATOR_REGISTRY_SCOPE)
        .unwrap();
    let drain = CoordinatorMembershipCommand::from_intent(
        &CoordinatorMembershipIntent {
            operation_id: b"drain-registry-writer".to_vec(),
            certificate_sha256: cert,
            enrollment_revision: revision,
            absolute_deadline: time(&f.root, 200),
            action: CoordinatorMembershipAction::BeginDrain {
                expected: f.coordinator.clone(),
            },
        },
        registry.clone(),
        time(&f.root, 16),
        1,
        Some(empty_evidence(&db, COORDINATOR_REGISTRY_SCOPE)),
    )
    .unwrap();
    let changed = apply(&sm, &mut f.root, TypedCommand::CoordinatorMembership(drain)).await;
    assert!(
        matches!(changed, TypedResponse::CoordinatorMembership(r) if r.lifecycle == CoordinatorLifecycle::Draining)
    );
    let current_key = meta_protocol::source::file::storage_profile_current_key(g, "media").unwrap();
    let current = value(&db, Family::State, &current_key);
    let drop_missing = FileSpaceAction::Drop {
        space_type: FileSpaceType::Volume,
        catalog: "lake".into(),
        schema: "raw".into(),
        name: "ext".into(),
        if_exists: true,
    };
    for (intent, op) in [
        (
            profile_intent(StorageProfileAction::Unregister {
                name: "media".into(),
            }),
            "drain-unregister",
        ),
        (file_intent(drop_missing), "drain-drop"),
    ] {
        let result = send(&db, &sm, &mut f, &source, intent, op.as_bytes(), 17).await;
        assert!(
            matches!(result, TypedResponse::SourceAuthorityRejected {
         reason: meta_protocol::source::publication::SourceAuthorityRejection::PermissionDenied, ..
     }),
            "{op}: {result:?}"
        );
        let key = state::receipt_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE, op.as_bytes()).unwrap();
        assert!(db.read(Family::Auxiliary, &key).unwrap().is_none());
        assert_eq!(value(&db, Family::State, &current_key), current);
    }
}

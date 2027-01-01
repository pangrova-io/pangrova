//! Same original security/source authority and storage batch. No detached
//! ACL precheck, copied grants, external I/O or independent commit.
use crate::CommittedCapacity;
pub(crate) mod activation;
pub(crate) mod admission;
mod apply;
pub(crate) use apply::materialization_reader::{plan_reader_retirement, shuffle_readers_clear, ReaderRetirement};
pub(crate) use apply::materialization_schedule_retirement::{plan_schedule_retirement, ScheduleRetirement};
pub(crate) use apply::retained::{plan_retained_retirement, RetainedRetirement};
mod generation;
pub use generation::read_generation;
pub(crate) use generation::authorize_generation_execution;
mod compaction;
pub(crate) mod maintenance;
mod ai_model;
mod embedding;
mod event;
mod external;
mod file;
mod iceberg;
pub(crate) mod journal;
mod leadership;
mod lineage;
mod publication;
mod quality;
pub(crate) mod read;
mod security_audit;
mod selection;
mod semantic;
mod statement;
mod stream;
mod table;
pub use apply::lance_read_control::prepare_original_blob_read_control;
pub(crate) use apply::lance_read_control::original_read_control_drained;
mod original_stage_result;
pub use original_stage_result::prepare_original_stage_result;
mod task_terminal;
pub use task_terminal::prepare_original_task_terminal;
pub(crate) mod worker;

pub(crate) mod bootstrap;
pub mod snapshot;

pub use admission::{
    prepare_original_task_selection, qualify_source_transport, SourceAuthorization,
};
pub use apply::lance_ordinary_slot::read_lance_ordinary_slot;
pub use apply::cdc::matches_cdc_receipt;
pub use apply::lance_namespace::read_lance_namespace;
pub use apply::lance_declaration::{read_lance_blob_acceptance, read_lance_declaration, read_lance_preplan};
pub use apply::training::{read_training_dataset,read_original_dataset_ancestor};
pub use apply::ordinary_native::read_ordinary_native_original;
pub use apply::native_slot::read_managed_native_slot;
pub use apply::refresh::native_admit::{read_private_native_original,read_private_native_prepared};
pub use apply::iceberg_append::{read_ordinary_iceberg_append,read_ordinary_iceberg_preparation};
pub use apply::native_origin::{read_native_origin_observation, read_native_renewal};
pub use apply::feature::read_feature_catalog;
pub use apply::stage_import::work::read_stage_work;
pub use bootstrap::page::SourceImportView;
pub use compaction::read_compaction_page;
pub use maintenance::read_table_maintenance;
pub use ai_model::read_ai_models;
pub use embedding::read_embedding_models;
pub use event::read_realtime_event_slot;
pub use apply::event_posting::read_realtime_event_publication;
pub use file::registry::read_authorized_registry as read_file_registry;
pub use journal::{
    list_query_terminal_audits, qualify_query_journal_start, qualify_query_journal_transport,
    read_accepted_task_authority, read_current_query_journal_provider_actor,
    read_query_journal_acceptance, read_query_journal_transfer, require_journal_owner,
    JournalTransferReadPurpose, QueryAuditListing, QueryAuditPage,
    QueryJournalAcceptanceObservation, QueryJournalAcceptanceReadIntent,
    QueryJournalAcceptanceSelector, QueryJournalAcceptedFrameIdentity,
    QueryJournalAcceptedFrameObservation, QueryJournalTransferObservation,
    QueryJournalTransferReadIntent, ReadTaskApproval, SelectedJournalClaim,
    SelectedQueryJournalAcceptance,
};
pub use lineage::{read_lineage_delivery, DeliveryQuery, DeliveryRead};
pub use meta_protocol::source::acl::{FileAclCheck, FileAclObject};
pub use read::read_generated_work;
pub use read::{
    read_catalog_acl, read_catalog_config_transfer, read_file_acl, read_iceberg_input,
    read_index_directory, read_managed_iceberg_catalog, read_materialization_publications,read_materialization_pin_state, read_materialization_schedule_page,
    read_quality_result, read_quality_rules, read_scheduled_quality_rules, read_semantic_view,
    read_source_active_tenant, read_source_query_admission, read_source_sql_open_receipt,
    read_source_sql_session, read_write_quality_rules, CatalogAclCheck, EffectiveCatalogAcl,
    IcebergInputContext, SourceActiveTenantRead, SourceSqlSessionRead,
};
pub use security_audit::{read_security_audit, AuditPage};
pub use stream::{read_running_streams, read_stream_definitions};
pub use worker::{
    read_worker_execution_authority, SelectedWorkerExecutionProof, WorkerExecutionProofIntent,
};

use meta_protocol::{
    command::{MetaScopeRoute, TypedResponse},
    coordinator::{
        self, CoordinatorCredentialIndex, CoordinatorMembershipCell, CoordinatorPurpose,
        COORDINATOR_REGISTRY_SCOPE,
    },
    receipt::archive::{retention::AdmissionDecision, ReceiptKind},
    root::directory::{
        self, GroupDescriptor, RootActorEnrollment, RootActorProcess, RootActorRole, RouteState,
        ScopeRoute, ROOT_DIRECTORY_SCOPE, SECURITY_SOURCE_PUBLICATION_SCOPE,
    },
    source::acl::{
        source_membership_prefix, AclCell, AclIdentity, CurrentAcl, DirectRoleAssignments,
        RoleGrants, TenantAuthority, TenantMembership,
    },
    source::budget::{source_domain_budget_key, SourceDomainBudget},
    source::catalog::{self, CatalogCell, CatalogMutation, CurrentCatalogProof},
    source::policy::{
        source_scope_policy_key, SourceScopePolicy, MAX_SOURCE_SELECTED_BYTES,
        MAX_SOURCE_SELECTED_RECORDS,
    },
    source::prepare::CurrentSourcePrepare,
    source::publication::{
        self as published, SourceAuthorityCommand, SourceAuthorityReceipt,
        SourceAuthorityRejection, SourceCell, SourceIntent, SourceOutcome,
    },
    source::qualification::CurrentSourceQualification,
    source::query::OriginalQueryAdmission,
    source::session::{self as sql, CurrentSessionIssuer, SqlSessionCell, SqlSessionMutation},
    source::stage::{
        state::SourceStageAction,
        transition::{CurrentSourceFrame, CurrentSourceStage},
        CurrentStageWorker, SignedSourceQualification, StageWorker,
    },
    source::subject::{self, CurrentSubjectIssuer, SourceSubjectAttestation},
    state::{self, AnchorState, OperationReceipt, ReceiptBudget},
    worker::{
        self as registry, WorkerLeaseRecord, WorkerMember, WorkerRegistrationRecord,
        WORKER_REGISTRY_SCOPE,
    },
};
use meta_storage::{AtomicBatch, Family, ReadView, ScanStart, StateFamily};
use publication::{
    CurrentQueryFreeze, CurrentSourceAccept, CurrentSourceRevoke, CurrentSqlMutation,
};
use read::live_query_issuer;
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
};
// Physical page sizes are independent of each selector's cumulative quota.
pub(crate) const SOURCE_PAGE_RECORDS: usize = 32;
pub(crate) const SOURCE_PAGE_BYTES: usize = 1024 * 1024;
fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}
fn prior(rev: u64, previous: u64) -> io::Result<()> {
    if rev == 0 || rev > previous {
        return Err(err(
            "source authority record revision outside pinned boundary",
        ));
    }
    Ok(())
}
struct Selected<'a, 'b> {
    view: &'a ReadView<'b>,
    generation: u64,
    previous: u64,
    raw: BTreeMap<(Family, Vec<u8>), Option<Vec<u8>>>,
    bytes: usize,
    max_records: usize,
    max_bytes: usize,
    exhausted: bool,
    membership: meta_protocol::storage::PersistedStoredMembership,
    applied: meta_protocol::storage::PersistedLogId,
}
struct OwnedDdl {
    owner: published::DdlExecutionOwner,
    anchor: AnchorState,
    execution_route: MetaScopeRoute,
    member_expires_at: meta_protocol::command::InstantValue,
}
impl OwnedDdl {
    fn current(&self) -> published::CurrentDdlOwner<'_> {
        published::CurrentDdlOwner {
            identity: &self.owner,
            anchor: &self.anchor,
            execution_route: &self.execution_route,
        }
    }
}
struct OwnedAcl {
    tenant: TenantAuthority,
    membership: TenantMembership,
    direct_roles: DirectRoleAssignments,
    grants: Vec<RoleGrants>,
}
impl OwnedAcl {
    fn refs(&self) -> Vec<&RoleGrants> {
        self.grants.iter().collect()
    }
    fn view<'a>(&'a self, refs: &'a [&'a RoleGrants]) -> CurrentAcl<'a> {
        CurrentAcl {
            tenant: &self.tenant,
            membership: &self.membership,
            direct_roles: &self.direct_roles,
            role_grants: refs,
        }
    }
}
fn load_acl(
    selected: &mut Selected<'_, '_>,
    tenant: &str,
    principal: &str,
) -> io::Result<Option<OwnedAcl>> {
    let Some(AclCell::Tenant(t)) = selected.acl(AclIdentity::Tenant(tenant.into()))? else {
        return Ok(None);
    };
    let Some(AclCell::Membership(m)) =
        selected.acl(AclIdentity::Membership(tenant.into(), principal.into()))?
    else {
        return Ok(None);
    };
    let Some(AclCell::DirectRoles(d)) = selected.acl(AclIdentity::DirectRoles(principal.into()))?
    else {
        return Ok(None);
    };
    let mut grants = Vec::with_capacity(d.roles.len());
    for r in &d.roles {
        let Some(g) = selected.effective_role(tenant, r)? else {
            return Ok(None);
        };
        grants.push(g);
    }
    Ok(Some(OwnedAcl {
        tenant: t,
        membership: m,
        direct_roles: d,
        grants,
    }))
}
fn active_tenant_member(
    selected: &mut Selected<'_, '_>,
    tenant: &str,
    principal: &str,
) -> io::Result<bool> {
    let Some(AclCell::Tenant(t)) = selected.acl(AclIdentity::Tenant(tenant.into()))? else {
        return Ok(false);
    };
    let Some(AclCell::Membership(m)) =
        selected.acl(AclIdentity::Membership(tenant.into(), principal.into()))?
    else {
        return Ok(false);
    };
    Ok(t.active && t.tenant == tenant && m.tenant == tenant && m.principal == principal)
}
struct OwnedSubject {
    subject: SourceSubjectAttestation,
    admission: OriginalQueryAdmission,
    issuer: RootActorEnrollment,
    issuer_rev: u64,
    root: MetaScopeRoute,
}
impl OwnedSubject {
    fn current<'a>(
        &'a self,
        route: &'a MetaScopeRoute,
        clock: meta_protocol::command::InstantValue,
    ) -> io::Result<CurrentSubjectIssuer<'a>> {
        Ok(CurrentSubjectIssuer {
            route,
            root_route: &self.root,
            enrollment: &self.issuer,
            enrollment_revision: self.issuer_rev,
            original_admission: self.admission.subject_evidence(&self.subject).map_err(err)?,
            current_at: clock,
        })
    }
}
fn load_subject(selected: &mut Selected<'_, '_>, query: &[u8]) -> io::Result<Option<OwnedSubject>> {
    Ok(load_issued_subject(selected, query)?.filter(|original| original.subject.file_plan().is_none()))
}

fn load_task_subject(selected: &mut Selected<'_, '_>, owner: &meta_protocol::source::task::OriginalTaskOwner)
    -> io::Result<Option<OwnedSubject>> {
    Ok(load_issued_subject(selected, owner.execution.as_bytes())?.filter(|original|
        original.subject.file_plan().is_none_or(|plan| &plan.authority == owner)))
}

fn load_issued_subject(selected: &mut Selected<'_, '_>, query: &[u8]) -> io::Result<Option<OwnedSubject>> {
    let Some(subject) = selected.subject(query)? else {
        return Ok(None);
    };
    let Some(admission) = selected.admission(query)? else {
        return Ok(None);
    };
    let Some((issuer, issuer_rev, root)) = selected.issuer(subject.issuer_certificate_sha256)?
    else {
        return Ok(None);
    };
    Ok(Some(OwnedSubject {
        subject,
        admission,
        issuer,
        issuer_rev,
        root,
    }))
}
struct OwnedStageWorker {
    root: MetaScopeRoute,
    registry: MetaScopeRoute,
    enrollment_revision: u64,
    enrollment: RootActorEnrollment,
    member: WorkerMember,
    qualification: SignedSourceQualification,
}
impl OwnedStageWorker {
    fn current<'a>(
        &'a self,
        route: &'a MetaScopeRoute,
        clock: meta_protocol::command::InstantValue,
    ) -> CurrentStageWorker<'a> {
        CurrentStageWorker {
            source_route: route,
            root_route: &self.root,
            worker_registry_route: &self.registry,
            selected_enrollment: &self.enrollment,
            enrollment_revision: self.enrollment_revision,
            selected_worker: &self.member,
            selected_signed_source_release: &self.qualification,
            current_at: clock,
        }
    }
}
enum Change {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}
struct Mutation {
    changes: Vec<Change>,
    receipt: SourceAuthorityReceipt,
    entered_now: bool,
}
fn source_rows(g: u64, revision: u64, cells: Vec<SourceCell>) -> io::Result<Vec<Change>> {
    cells
        .into_iter()
        .map(|c| {
            Ok(Change::Put(
                c.key(g).map_err(err)?,
                c.encode(revision).map_err(err)?,
            ))
        })
        .collect()
}
fn session_rows(g: u64, revision: u64, cells: Vec<SqlSessionCell>) -> io::Result<Vec<Change>> {
    cells
        .into_iter()
        .map(|c| {
            Ok(Change::Put(
                c.key(g).map_err(err)?,
                c.encode(revision).map_err(err)?,
            ))
        })
        .collect()
}
fn catalog_rows(g: u64, revision: u64, cells: Vec<CatalogCell>) -> io::Result<Vec<Change>> {
    cells
        .into_iter()
        .map(|c| {
            Ok(Change::Put(
                c.key(g).map_err(err)?,
                c.encode(revision).map_err(err)?,
            ))
        })
        .collect()
}
fn gate(
    view: &ReadView<'_>,
    g: u64,
    prev: u64,
    cmd: &SourceAuthorityCommand,
    batch: &mut AtomicBatch,
) -> io::Result<AdmissionDecision> {
    crate::archive::admission::decide_selected(
        view,
        g,
        prev,
        crate::archive::admission::OperationIdentity {
            scope: SECURITY_SOURCE_PUBLICATION_SCOPE,
            operation: &cmd.operation_id,
            kind: ReceiptKind::SourceAuthority,
            intent_sha256: cmd.intent_sha256,
        },
        cmd.archive_evidence.as_ref(),
        Some(batch),
    )
}
type ConfigQualification = meta_protocol::source::qualification::InstallCatalogConfigQualification;
fn selected_source_transport(
    selected: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    intent: &SourceIntent,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(SourceScopePolicy, ConfigQualification)>> {
    let applied = selected.applied;
    if !selected.require_transport(intent, transport, target, applied)? {
        return Ok(None);
    }
    selected_source_policy(selected, target, now, provider)
}
fn selected_source_policy(
    selected: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    now: meta_protocol::command::InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(SourceScopePolicy, ConfigQualification)>> {
    let g = selected.generation;
    let Some((current, _)) = selected.active_route(SECURITY_SOURCE_PUBLICATION_SCOPE)? else {
        return Ok(None);
    };
    if &current != target {
        return Ok(None);
    }
    let Some(raw) =
        selected.get(state::clock_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE).map_err(err)?)?
    else {
        return Ok(None);
    };
    let (rev, floor) = state::decode_clock(&raw).map_err(err)?;
    prior(rev, selected.previous)?;
    if now < floor {
        return Ok(None);
    }
    let Some(policy) = selected.source_policy()? else {
        return Ok(None);
    };
    let Some(raw) = selected.get(
        meta_protocol::source::qualification::catalog_config_qualification_key(g).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let (rev, config) = ConfigQualification::decode(&raw).map_err(err)?;
    prior(rev, selected.previous)?;
    if config.verify(&policy, provider).is_err() {
        return Ok(None);
    }
    Ok(Some((policy, config)))
}
fn exact_catalog_subject(
    selected: &mut Selected<'_, '_>,
    i: &catalog::CatalogMutationIntent,
    policy: &SourceScopePolicy,
) -> io::Result<Option<SourceSubjectAttestation>> {
    if let Some(draft) = i.action.draft() {
        if policy.catalog_config_provider.require_draft(draft).is_err() {
            return Ok(None);
        }
    } else if i.expected_previous_sha256.is_none() {
        return Ok(None);
    }
    let Some(subject) = selected.subject(&i.query_operation_id)? else {
        return Ok(None);
    };
    if i.owner.require_query(&i.query_operation_id).is_err()
        || subject.principal != i.actor_principal
        || subject.tenant != i.tenant
        || subject.commitment().map_err(err)? != i.subject_attestation_sha256
        || subject.statement_sha256 != i.statement_sha256(&i.query_operation_id).map_err(err)?
    {
        return Ok(None);
    }
    Ok(Some(subject))
}
fn live_catalog_authority(
    selected: &mut Selected<'_, '_>,
    i: &catalog::CatalogMutationIntent,
    subject: &SourceSubjectAttestation,
    target: &MetaScopeRoute,
    now: meta_protocol::command::InstantValue,
) -> io::Result<bool> {
    let (name, _, _) = i.action.target();
    if selected.ddl_owner(&i.owner, target, now)?.is_none() {
        return Ok(false);
    }
    let Some(o) = load_subject(selected, &i.query_operation_id)? else {
        return Ok(false);
    };
    if o.current(target, now)?.require(target, subject).is_err() {
        return Ok(false);
    }
    let Some(acl) = load_acl(selected, &i.tenant, &i.actor_principal)? else {
        return Ok(false);
    };
    let refs = acl.refs();
    Ok(acl
        .view(&refs)
        .require_catalog(
            &i.actor_principal,
            &i.tenant,
            name,
            i.action.privilege(),
        )
        .is_ok())
}
fn exact_catalog_slot(
    i: &catalog::CatalogMutationIntent,
    t: &catalog::CatalogConfigTransfer,
    policy: &SourceScopePolicy,
    config: &ConfigQualification,
) -> io::Result<bool> {
    Ok(t.require_original(
        i,
        policy.catalog_config_provider.commitment().map_err(err)?,
        config.acceptance_sha256(policy).map_err(err)?,
    )
    .is_ok())
}
/// Call only from the sole apply dispatcher before generic hot replay. Source
/// public ACCEPT must recheck original current ACL even if exact receipt exists.
pub(crate) fn stage_source_authority(
    view: &ReadView<'_>,
    g: u64,
    previous_id: Option<meta_protocol::storage::PersistedLogId>,
    applied: meta_protocol::storage::PersistedLogId,
    cmd: &SourceAuthorityCommand,
    batch: &mut AtomicBatch,
    snapshot_limits: crate::CommittedCapacity,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<TypedResponse> {
    let revision = applied.index;
    let previous = previous_id.map(|v| v.index);
    let reject = |reason| TypedResponse::SourceAuthorityRejected {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        applied_revision: revision,
        reason,
    };
    if cmd.validate().is_err() {
        return Ok(reject(SourceAuthorityRejection::Conflict));
    }
    if let Err(reason) = cmd.intent.require_ordinary_authority() {
        return Ok(reject(reason));
    }
    let unavailable = || TypedResponse::ArchiveUnavailable {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        applied_revision: revision,
    };
    let prev = previous.ok_or_else(|| err("source authority before explicit applied baseline"))?;
    // The sole ApplyCore has already compared the exact HardState membership preimage.
    let membership_raw = view
        .read(Family::HardState, state::APPLIED_MEMBERSHIP_KEY)
        .map_err(err)?
        .ok_or_else(|| err("missing applied membership"))?;
    let membership = meta_protocol::storage::PersistedStoredMembership::decode(
        &membership_raw,
        snapshot_limits.membership,
    )
    .map_err(err)?;
    let prior_id = previous_id.ok_or_else(|| err("source transport lacks applied log identity"))?;
    let mut selected = Selected::at_prior_committed(view, g, prior_id, membership, snapshot_limits);
    let Some((route, activation)) = selected.active_route(SECURITY_SOURCE_PUBLICATION_SCOPE)?
    else {
        selected.compare(batch)?;
        return Ok(reject(if selected.exhausted {
            SourceAuthorityRejection::Capacity
        } else {
            SourceAuthorityRejection::StaleRoute
        }));
    };
    if route != cmd.route || activation != cmd.activation_version {
        selected.compare(batch)?;
        return Ok(reject(SourceAuthorityRejection::StaleRoute));
    }
    if !selected.require_transport(&cmd.intent, &cmd.transport_actor, &route, prior_id)? {
        selected.compare(batch)?;
        return Ok(reject(SourceAuthorityRejection::PermissionDenied));
    }

    let domain_key = source_domain_budget_key(g).map_err(err)?;
    let Some(domain_raw) = selected.get(domain_key.clone())? else {
        selected.compare(batch)?;
        return Ok(reject(SourceAuthorityRejection::Capacity));
    };
    let (domain_rev, domain) = SourceDomainBudget::decode(&domain_raw).map_err(err)?;
    prior(domain_rev, prev)?;
    let Some(scope_policy) = selected.source_policy()? else {
        selected.compare(batch)?;
        return Ok(reject(SourceAuthorityRejection::PermissionDenied));
    };
    let config_key =
        meta_protocol::source::qualification::catalog_config_qualification_key(g).map_err(err)?;
    let Some(config_raw) = selected.get(config_key)? else {
        selected.compare(batch)?;
        return Ok(reject(SourceAuthorityRejection::PermissionDenied));
    };
    let (config_revision, config) =
        meta_protocol::source::qualification::InstallCatalogConfigQualification::decode(
            &config_raw,
        )
        .map_err(err)?;
    prior(config_revision, prev)?;
    if config.verify(&scope_policy, provider).is_err() {
        selected.compare(batch)?;
        return Ok(reject(SourceAuthorityRejection::PermissionDenied));
    }

    if domain.max_records != scope_policy.maximum_records
        || domain.max_bytes != scope_policy.maximum_bytes
        || domain.max_catalog_records != scope_policy.catalog_baseline_max_records
        || domain.max_catalog_bytes != scope_policy.catalog_baseline_max_bytes
    {
        return Err(err(
            "original source domain budget differs from committed scope policy",
        ));
    }
    if domain.max_records > snapshot_limits.max_records
        || domain.max_bytes > snapshot_limits.max_stream_bytes
    {
        return Err(err(
            "local voter cannot cover committed source-domain capacity",
        ));
    }
    let clock_key = state::clock_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE).map_err(err)?;
    // Gate owns clock/budget/hot comparisons for early terminal responses;
    // proven-new planner owns them below, never duplicate the comparison.
    let clock_raw = view
        .read(Family::State, &clock_key)
        .map_err(err)?
        .ok_or_else(|| err("missing original source authority clock"))?;
    let (cr, floor) = state::decode_clock(&clock_raw).map_err(err)?;
    prior(cr, prev)?;
    if cmd.observed_at < floor {
        selected.compare(batch)?;
        return Ok(reject(SourceAuthorityRejection::ClockRegression));
    }
    let clock = cmd.observed_at;
    use apply::{PlanError, Transition};
    let mut transition = Transition {
        cmd,
        applied,
        scope_policy: &scope_policy,
        config: &config,
        provider,
        batch,
        snapshot_limits,
        format_domain: domain,
        native_reserve: None,
        catalog_watch: None,
        write_commit: None,
        proven_new: None,
    };
    let mutation = match transition.plan(&mut selected) {
        Ok(mutation) if !selected.exhausted => mutation,
        Err(PlanError::Storage(error)) => return Err(error),
        outcome => {
            selected.compare(batch)?;
            return Ok(match outcome {
                Err(PlanError::Unavailable) => unavailable(),
                Err(PlanError::Rejected(reason)) => reject(reason),
                _ if selected.exhausted => reject(SourceAuthorityRejection::Capacity),
                _ => reject(SourceAuthorityRejection::PermissionDenied),
            });
        }
    };
    let Transition {
        format_domain,
        native_reserve,
        catalog_watch,
        proven_new,
        write_commit,
        ..
    } = transition;
    let proven_new =
        proven_new.ok_or_else(|| err("source authority mutation without admission"))?;
    // Every original state mutation must have an exact selected preimage,
    // including new canonical key absence. Compute the exact net state bytes
    // before any durable write, not from approximate serialization sizes.
    if mutation.changes.len() > MAX_SOURCE_SELECTED_RECORDS {
        selected.compare(batch)?;
        return Ok(reject(SourceAuthorityRejection::Capacity));
    }
    let mut mutation_bytes = 0usize;
    let mut keys = BTreeSet::new();
    let mut deltas = Vec::with_capacity(mutation.changes.len());
    for change in &mutation.changes {
        let (key, after) = match change {
            Change::Put(key, raw) => (key, Some(raw.len())),
            Change::Delete(key) => (key, None),
        };
        mutation_bytes = mutation_bytes
            .checked_add(key.len())
            .and_then(|n| n.checked_add(after.unwrap_or(0)))
            .ok_or_else(|| err("source proposed mutation bytes overflow"))?;
        if mutation_bytes > MAX_SOURCE_SELECTED_BYTES {
            selected.compare(batch)?;
            return Ok(reject(SourceAuthorityRejection::Capacity));
        }
        if key == &domain_key || !keys.insert(key.clone()) {
            return Err(err("duplicate or reserved source domain mutation key"));
        }
        let Some(before) = selected.raw.get(&(Family::State, key.clone())) else {
            return Err(err("source mutation lacks exact selected preimage"));
        };
        if after.is_none() && before.is_none() {
            return Err(err("source mutation deletes absent canonical row"));
        }
        // Native proof policy occupies an existing pre-reserved SourceScope slot, not a
        // SourceAuthority business row. Keep preimage/command byte checks above for this fixed key.
        if matches!(&cmd.intent,SourceIntent::QualifyNativeProofPolicy(i) if i.install_operation().is_ok_and(|v|v.is_some()))
            && key==&meta_protocol::managed::policy::native_proof_policy_key(g).map_err(err)? {continue;}
        let size = |len: usize| -> io::Result<u64> {
            u64::try_from(
                key.len()
                    .checked_add(len)
                    .ok_or_else(|| err("source domain cell size overflow"))?,
            )
            .map_err(err)
        };
        deltas.push((
            before.as_ref().map(|v| size(v.len())).transpose()?,
            after.map(size).transpose()?,
            key.starts_with(&catalog::catalog_current_prefix(g).map_err(err)?),
        ));
    }
    let next_domain = if proven_new {
        if let Some((old, new)) = native_reserve {
            format_domain
                .apply_with_native_reserve(&deltas, old, new)
                .map_err(err)?
        } else {
            format_domain.apply(&deltas).map_err(err)?
        }
    } else {
        Some(domain)
    };
    selected.compare(batch)?;
    if !proven_new {
        if !mutation.changes.is_empty() || write_commit.is_some() {
            return Err(err("exact source replay attempted mutation"));
        }
        return Ok(TypedResponse::SourceAuthority(mutation.receipt));
    }
    let Some(next_domain) = next_domain else {
        return Ok(reject(SourceAuthorityRejection::Capacity));
    };
    if mutation.receipt.applied_revision != revision {
        return Err(err("new source receipt revision mismatch"));
    }
    // One shared bounded original receipt key and budget; no second ledger.
    let receipt_key =
        state::receipt_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE, &cmd.operation_id).map_err(err)?;
    let budget_key =
        state::receipt_budget_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE).map_err(err)?;
    let budget_raw = view
        .read(Family::State, &budget_key)
        .map_err(err)?
        .ok_or_else(|| err("original source receipt budget unavailable"))?;
    let (br, budget) = ReceiptBudget::decode(&budget_raw).map_err(err)?;
    prior(br, prev)?;
    if !snapshot_limits.admit_receipt_budget(&budget) {
        return Ok(reject(SourceAuthorityRejection::Capacity));
    }
    batch
        .compare(Family::State, &clock_key, Some(&clock_raw))
        .map_err(err)?;
    batch
        .compare(Family::State, &budget_key, Some(&budget_raw))
        .map_err(err)?;
    batch
        .compare(Family::Auxiliary, &receipt_key, None)
        .map_err(err)?;
    let stored = OperationReceipt::SourceAuthority(mutation.receipt.clone());
    let Some((next_budget, receipt_bytes)) = budget
        .admit_receipt(SECURITY_SOURCE_PUBLICATION_SCOPE, &stored)
        .map_err(err)?
    else {
        return Ok(reject(SourceAuthorityRejection::Capacity));
    };
    // Only a genuinely new current descriptor CAS emits an advisory event,
    // after both original domain and shared receipt admission. Same atomic
    // ApplyCore; no event on rejected, prepared, or replayed publication.
    if let Some((name, incarnation, descriptor_revision, sha)) = catalog_watch {
        crate::watch::stage_catalog_change(
            view,
            g,
            SECURITY_SOURCE_PUBLICATION_SCOPE,
            applied,
            previous_id,
            name,
            incarnation,
            descriptor_revision,
            sha,
            batch,
        )?;
    }
    if next_domain != domain {
        batch
            .put(
                Family::State,
                &domain_key,
                &next_domain.encode(revision).map_err(err)?,
            )
            .map_err(err)?;
    }
    if let Some(commit) = write_commit {
        commit.stage(batch)?;
    }
    for change in mutation.changes {
        match change {
            Change::Put(key, value) => batch.put(Family::State, &key, &value).map_err(err)?,
            Change::Delete(key) => batch.delete(Family::State, &key).map_err(err)?,
        }
    }
    batch
        .put(
            Family::State,
            &budget_key,
            &next_budget.encode(revision).map_err(err)?,
        )
        .map_err(err)?;
    batch
        .put(Family::Auxiliary, &receipt_key, &receipt_bytes)
        .map_err(err)?;
    batch
        .put(
            Family::State,
            &clock_key,
            &state::encode_clock(clock, revision).map_err(err)?,
        )
        .map_err(err)?;
    if mutation.entered_now {
        if matches!(cmd.intent, SourceIntent::IcebergCreateSeed(_)) {
            Ok(TypedResponse::IcebergCreateSeedEntered {receipt: mutation.receipt})
        } else if matches!(&cmd.intent,SourceIntent::Generation(i) if matches!(i.as_ref(),meta_protocol::source::generation::Intent::Issue(..)))
            || matches!(&cmd.intent,SourceIntent::MaterializationGc(i) if i.ack.is_none())
            || matches!(&cmd.intent,SourceIntent::LanceOfficialBtree(i) if i.dispatches())
            || matches!(&cmd.intent,SourceIntent::CompactionPage(_))
            || matches!(&cmd.intent, SourceIntent::ManagedFormat(i) if matches!(&i.action,meta_protocol::managed::format::ManagedFormatAction::BoundEffect{effect,..} if effect.tag()==6)){
            Ok(TypedResponse::NativeProviderEntered {receipt:mutation.receipt})
        } else if matches!(cmd.intent, SourceIntent::OrdinaryIcebergAppend(_)) {
            Ok(TypedResponse::OrdinaryIcebergAppendEntered {receipt: mutation.receipt})
        } else if matches!(cmd.intent, SourceIntent::LanceBlobReadControl(_)) {
            Ok(TypedResponse::LanceBlobReadControlEntered {receipt:mutation.receipt})
        } else if matches!(cmd.intent, SourceIntent::QualityResult(_)) {
            Ok(TypedResponse::QualityResultEntered {
                receipt: mutation.receipt,
            })
        } else if matches!(cmd.intent,SourceIntent::MaterializationModeChange(_)){
            Ok(TypedResponse::MaterializationModeChangeEntered{receipt:mutation.receipt})
        } else if matches!(
            cmd.intent,
            SourceIntent::Materialization(_) | SourceIntent::MaterializationSeed(_)
        ) {
            Ok(TypedResponse::MaterializationEntered {
                receipt: mutation.receipt,
            })
        } else if matches!(cmd.intent, SourceIntent::EventPublication(_)) {
            Ok(TypedResponse::EventPublicationEntered {
                receipt: mutation.receipt,
            })
        } else if matches!(cmd.intent, SourceIntent::GeneratedPublication(_)) {
            Ok(TypedResponse::GeneratedPublicationEntered {
                receipt: mutation.receipt,
            })
        } else if matches!(cmd.intent, SourceIntent::EventSlot(_)) {
            Ok(TypedResponse::EventSlotEntered {
                receipt: mutation.receipt,
            })
        } else if matches!(cmd.intent, SourceIntent::PaimonPublication(_)) {
            Ok(TypedResponse::PaimonPublicationEntered {
                receipt: mutation.receipt,
            })
        } else if matches!(cmd.intent, SourceIntent::TrainingDataset(_)) {
            Ok(TypedResponse::TrainingDatasetEntered {
                receipt: mutation.receipt,
            })
        } else if matches!(cmd.intent, SourceIntent::LanceOrdinarySlot(_)) {
            Ok(TypedResponse::LanceOrdinarySlotEntered {
                receipt: mutation.receipt,
            })
        } else if matches!(cmd.intent, SourceIntent::Stream(_)) {
            Ok(TypedResponse::StreamEntered {
                receipt: mutation.receipt,
            })
        } else if matches!(cmd.intent, SourceIntent::Semantic(_)) {
            Ok(TypedResponse::SemanticEntered {
                receipt: mutation.receipt,
            })
        } else if matches!(cmd.intent, SourceIntent::Catalog(_)) {
            Ok(TypedResponse::CatalogConfigEntered {
                receipt: mutation.receipt,
            })
        } else if matches!(cmd.intent, SourceIntent::Task(_)) {
            Ok(TypedResponse::SourceTaskEntered {
                receipt: mutation.receipt,
            })
        } else {
            Ok(TypedResponse::SourceStageEntered {
                receipt: mutation.receipt,
            })
        }
    } else {
        Ok(TypedResponse::SourceAuthority(mutation.receipt))
    }
}

#[cfg(test)]
mod tests;

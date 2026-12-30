use super::*;
mod input;
pub(in crate::source) use input::{select as select_iceberg_input,select_empty_for_frozen_refresh};
pub use input::{read_iceberg_input, IcebergInputContext};
mod cdc;
pub(super) use cdc::CdcWindow;
mod generated;
pub use generated::read_generated_work;
mod indexing;
mod materialization;
mod materialization_pin_state;
pub use materialization_pin_state::read_materialization_pin_state;
pub(super) mod materialization_schedule;
mod materialization_due;
pub use materialization_due::read_materialization_schedule_page;
pub use indexing::read_index_directory;
pub use materialization::read_materialization_publications;
pub(crate) use materialization::select_publication_revision;
mod quality;
mod result;
pub use result::read_quality_result;
mod schedule;
pub use quality::{read_quality_rules, read_write_quality_rules};
pub use schedule::read_scheduled_quality_rules;
pub(super) use schedule::maintenance_term;
pub(super) mod semantic;
pub use semantic::read_semantic_view;

/// The caller pins the active source route and applied cut. Compare even a
/// missing tenant so a concurrent import cannot race the admission decision.
pub(crate) fn tenant_query_limits(
    view: &ReadView<'_>,
    generation: u64,
    applied: meta_protocol::storage::PersistedLogId,
    tenant: &str,
    batch: &mut AtomicBatch,
) -> io::Result<Option<meta_protocol::source::acl::TenantQueryLimits>> {
    let id = AclIdentity::Tenant(tenant.to_owned());
    let key = id.key(generation).map_err(err)?;
    let raw = view.read(Family::State, &key).map_err(err)?;
    batch
        .compare(Family::State, &key, raw.as_deref())
        .map_err(err)?;
    let Some(raw) = raw else {
        return Ok(None);
    };
    let AclCell::Tenant(authority) = selection::checked_acl(&raw, id, applied.index)? else {
        return Err(err("expected tenant ACL record"));
    };
    Ok(authority.active.then_some(authority.query_limits))
}

/// Exact read-only original pending catalog transfer. The only late custody
/// exception is the still-enrolled original START actor and its own previously
/// entered slot. This cannot enter provider I/O, acknowledge, verify, or save.
pub fn read_catalog_config_transfer(
    view: &ReadView<'_>,
    g: u64,
    applied: meta_protocol::storage::PersistedLogId,
    target: &MetaScopeRoute,
    intent: &SourceIntent,
    purpose: catalog::CatalogConfigReadPurpose,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(u64, catalog::CatalogConfigTransfer)>> {
    let SourceIntent::Catalog(i) = intent else {
        return Ok(None);
    };
    if !matches!(
        i.action,
        CatalogMutation::Reserve(_) | CatalogMutation::Start { .. }
    ) {
        return Ok(None);
    }
    let mut selected = Selected {
        view,
        generation: g,
        previous: applied.index,
        raw: BTreeMap::new(),
        bytes: 0,
        max_records: limits.scan_records.min(MAX_SOURCE_SELECTED_RECORDS),
        max_bytes: limits.scan_bytes.min(MAX_SOURCE_SELECTED_BYTES),
        exhausted: false,
        membership,
        applied,
    };
    let Some((policy, config)) =
        selected_source_transport(&mut selected, target, intent, transport, now, provider)?
    else {
        return Ok(None);
    };
    let Some(subject) = exact_catalog_subject(&mut selected, i, &policy)? else {
        return Ok(None);
    };
    let draft = i
        .action
        .draft()
        .ok_or_else(|| err("missing original catalog draft"))?;
    let Some((rev, CatalogCell::ConfigTransfer(t))) = selected.catalog_record(
        catalog::catalog_config_transfer_key(g, &draft.projection.name).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    if t.require_read_purpose(
        i,
        policy.catalog_config_provider.commitment().map_err(err)?,
        config.acceptance_sha256(&policy).map_err(err)?,
        purpose,
    )
    .is_err()
    {
        return Ok(None);
    }
    if purpose == catalog::CatalogConfigReadPurpose::LiveOriginalDdl {
        if !live_catalog_authority(&mut selected, i, &subject, target, now)? {
            return Ok(None);
        }
        let Some(raw) =
            selected.get(meta_protocol::group::floor::group_recovery_floor_key(g).map_err(err)?)?
        else {
            return Ok(None);
        };
        if !crate::recovery::horizon::require_current_read(
            &raw,
            applied,
            target,
            now,
            selected.membership.log_id,
        )? {
            return Ok(None);
        }
    }
    if selected.exhausted {
        return Ok(None);
    }
    Ok(Some((rev, t)))
}
pub(super) fn live_query_issuer(
    selected: &mut Selected<'_, '_>,
    i: &meta_protocol::source::query::FreezeQueryIntent,
    target: &MetaScopeRoute,
    now: meta_protocol::command::InstantValue,
) -> io::Result<bool> {
    let Some((enrollment, enrollment_revision, root)) =
        selected.issuer(i.actor.issuer_certificate_sha256)?
    else {
        return Ok(false);
    };
    let current = CurrentSessionIssuer {
        root: &root,
        route: target,
        enrollment: &enrollment,
        enrollment_revision,
        certificate_sha256: i.actor.issuer_certificate_sha256,
        authenticated_owner: &i.actor.owner,
        effective_at: now,
    };
    Ok(current
        .require(
            target,
            &i.actor.owner,
            &i.actor.issuer_certificate_sha256,
            i.actor.enrollment_revision,
        )
        .is_ok()
        && active_tenant_member(selected, &i.actor.owner.tenant, &i.actor.owner.principal)?)
}
/// Preserve the actual recovery deadline from this pin. The journal also
/// uses this selection for the execution scope, including deterministic Apply.
pub(super) fn selected_floor_deadline(
    selected: &mut Selected<'_, '_>,
    route: &MetaScopeRoute,
    now: meta_protocol::command::InstantValue,
    prior: meta_protocol::storage::PersistedLogId,
) -> io::Result<Option<meta_protocol::command::InstantValue>> {
    use meta_protocol::group::floor::{group_recovery_floor_key, GroupRecoveryFloor};
    let Some(raw) = selected.get(group_recovery_floor_key(selected.generation).map_err(err)?)?
    else {
        return Ok(None);
    };
    let floor = GroupRecoveryFloor::decode(&raw).map_err(err)?;
    let permitted = floor
        .permits_new_effect(route, prior, selected.membership.log_id, now)
        .map_err(err)?;
    Ok(permitted.then_some(floor.effective_deadline()))
}

/// Live admissions retain their original hot receipt. A bootstrap row alone
/// cannot authorize either a foreground lookup or a new journal transition.
pub(super) fn live_freeze(
    selected: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    query: &[u8],
    now: meta_protocol::command::InstantValue,
) -> io::Result<Option<(u64, OriginalQueryAdmission, SourceAuthorityReceipt)>> {
    let Some((rev, admission)) = selected.admission_record(query)? else {
        return Ok(None);
    };
    if admission.require_live(now).is_err() {
        return Ok(None);
    }
    let operation = meta_protocol::source::query::freeze_operation_id(query).map_err(err)?;
    let SqlReceiptLookup::Found(receipt) =
        original_sql_receipt(selected, target, &operation, None)?
    else {
        return Ok(None);
    };
    if rev != receipt.applied_revision || selected.exhausted {
        return Ok(None);
    }
    Ok(Some((rev, admission, receipt)))
}

/// Exact original admitted query under selected current AuthenticationIssuer and
/// owner. May survive later session SET/close, but never the original admission
/// expiry, tenant membership removal or current recovery authority cutoff.
pub fn read_source_query_admission(
    view: &ReadView<'_>,
    g: u64,
    applied: meta_protocol::storage::PersistedLogId,
    command: &SourceAuthorityCommand,
    now: meta_protocol::command::InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<
    Option<(
        u64,
        OriginalQueryAdmission,
        meta_protocol::command::InstantValue,
    )>,
> {
    let target = &command.route;
    let intent = &command.intent;
    let transport = &command.transport_actor;
    let SourceIntent::FreezeQuery(i) = intent else {
        return Ok(None);
    };
    let mut selected = Selected {
        view,
        generation: g,
        previous: applied.index,
        raw: BTreeMap::new(),
        bytes: 0,
        max_records: limits.scan_records.min(MAX_SOURCE_SELECTED_RECORDS),
        max_bytes: limits.scan_bytes.min(MAX_SOURCE_SELECTED_BYTES),
        exhausted: false,
        membership,
        applied,
    };
    if selected_source_transport(&mut selected, target, intent, transport, now, provider)?.is_none()
        || !live_query_issuer(&mut selected, i, target, now)?
    {
        return Ok(None);
    }
    let Some((rev, admission, receipt)) =
        live_freeze(&mut selected, target, &i.query_operation_id, now)?
    else {
        return Ok(None);
    };
    if publication::require_original_freeze(command, &admission, &receipt).is_err() {
        return Ok(None);
    }
    let Some(floor) = selected_floor_deadline(&mut selected, target, now, applied)? else {
        return Ok(None);
    };
    if selected.exhausted {
        return Ok(None);
    }
    Ok(Some((rev, admission, floor)))
}
fn selected_session_reader(
    selected: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    owner: &sql::SqlOwner,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<meta_protocol::command::InstantValue>> {
    let applied = selected.applied;
    let cert = transport.certificate_sha256;
    if !selected.require_transport_subject(
        &RootActorRole::AuthenticationIssuer,
        cert,
        Some(transport.enrollment_revision),
        transport,
        target,
        applied,
    )? || selected_source_policy(selected, target, now, provider)?.is_none()
    {
        return Ok(None);
    }
    let Some((enrollment, enrollment_revision, root)) = selected.issuer(cert)? else {
        return Ok(None);
    };
    let issuer = CurrentSessionIssuer {
        root: &root,
        route: target,
        enrollment: &enrollment,
        enrollment_revision,
        certificate_sha256: cert,
        authenticated_owner: owner,
        effective_at: now,
    };
    if issuer
        .require(target, owner, &cert, transport.enrollment_revision)
        .is_err()
        || !active_tenant_member(selected, &owner.tenant, &owner.principal)?
    {
        return Ok(None);
    }
    let floor = selected_floor_deadline(selected, target, now, applied)?;
    Ok(floor.filter(|_| !selected.exhausted))
}

/// A selected outcome carries the authority limit of the same pinned read.
/// The wire rejection remains the original domain reason.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SourceSqlSessionRead {
    Observed(sql::SqlSessionReadObservation),
    Rejected {
        reason: sql::SqlSessionRejection,
        valid_through: meta_protocol::command::InstantValue,
    },
    Unavailable,
    // An archived receipt may outlive the session. Its lookup must still
    // honor the recovery floor of the read that selected the operation.
    ArchiveRequired {
        operation_id: Vec<u8>,
        valid_through: meta_protocol::command::InstantValue,
    },
}

fn bounded_session_read(
    result: sql::SelectedSqlSessionRead,
    head: &sql::SqlSessionHead,
    floor: meta_protocol::command::InstantValue,
) -> io::Result<SourceSqlSessionRead> {
    use sql::SelectedSqlSessionRead as Domain;
    Ok(match result {
        Domain::Observed(mut value) => {
            // A historical receipt can outlive the session. Preserve the
            // original session expiry and bound only publication.
            value.valid_through = value.valid_through.min(floor);
            SourceSqlSessionRead::Observed(value)
        }
        Domain::Rejected(reason) => {
            // At the replay boundary OPEN changes from conflict to expired.
            // ReceiptExpired itself remains true after that boundary.
            let valid_through = match reason {
                sql::SqlSessionRejection::OpenConflict => {
                    floor.min(head.replay_until().map_err(err)?)
                }
                sql::SqlSessionRejection::ReceiptExpired => floor,
                _ => return Err(err("unexpected SQL session read rejection")),
            };
            SourceSqlSessionRead::Rejected {
                reason,
                valid_through,
            }
        }
        Domain::Unavailable => SourceSqlSessionRead::Unavailable,
        Domain::ArchiveRequired(operation_id) => SourceSqlSessionRead::ArchiveRequired {
            operation_id,
            valid_through: floor,
        },
    })
}

enum SqlReceiptLookup {
    Missing,
    ArchiveRequired(Vec<u8>),
    Found(SourceAuthorityReceipt),
}
fn archived_sql_receipt(
    selected: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    operation: &[u8],
    budget: &ReceiptBudget,
    archive_evidence: Option<&meta_protocol::receipt::archive::retention::ArchiveAdmissionEvidence>,
) -> io::Result<SqlReceiptLookup> {
    use meta_protocol::receipt::archive::{
        lookup, retention::ArchiveRetentionPolicy, transfer::ArchiveTransferState, ArchiveRoot,
        LookupDecision, ReceiptKind,
    };
    let g = selected.generation;
    let scope = SECURITY_SOURCE_PUBLICATION_SCOPE;
    let Some(policy_raw) = selected.get(state::archive_retention_key(g, scope).map_err(err)?)?
    else {
        return Ok(SqlReceiptLookup::Missing);
    };
    let (pr, policy) = ArchiveRetentionPolicy::decode(&policy_raw).map_err(err)?;
    prior(pr, selected.previous)?;
    if policy.scope_id != scope {
        return Err(err("source archive policy scope mismatch"));
    }
    let limits = policy.limits(budget).map_err(err)?;
    let Some(root_raw) = selected.get(state::archive_root_key(g, scope).map_err(err)?)? else {
        return Ok(SqlReceiptLookup::Missing);
    };
    let (ar, root) = ArchiveRoot::decode(&root_raw, limits).map_err(err)?;
    prior(ar, selected.previous)?;
    if root.scope_id != scope {
        return Err(err("source archive root scope mismatch"));
    }
    if root.count == 0 {
        return Ok(SqlReceiptLookup::Missing);
    }
    let Some(transfer_raw) = selected.get(state::archive_transfer_key(g, scope).map_err(err)?)?
    else {
        return Ok(SqlReceiptLookup::Missing);
    };
    let (tr, transfer) =
        ArchiveTransferState::decode(&transfer_raw, limits.max_object_bytes).map_err(err)?;
    prior(tr, selected.previous)?;
    transfer
        .require_applied(tr, selected.applied)
        .map_err(err)?;
    transfer.require_current_route(target).map_err(err)?;
    root.require_original_transfer(&transfer, limits)
        .map_err(err)?;
    // A missing hot receipt is unavailable unless this exact selected
    // committed root and authenticated immutable proof identify the original
    // receipt. Missing evidence requests the original typed provider path;
    // invalid, stale or forged external evidence never proves absence.
    let Some(evidence) = archive_evidence else {
        return Ok(SqlReceiptLookup::ArchiveRequired(operation.to_vec()));
    };
    let Ok(proof) = evidence.decode_for_policy(limits) else {
        return Ok(SqlReceiptLookup::Missing);
    };
    let Some(leaf) = proof.membership.leaf.as_ref() else {
        return Ok(SqlReceiptLookup::Missing);
    };
    if leaf.scope_id != scope
        || leaf.operation_id != operation
        || leaf.kind != ReceiptKind::SourceAuthority
    {
        return Ok(SqlReceiptLookup::Missing);
    }
    let Ok(decision) = lookup(
        &root,
        scope,
        operation,
        ReceiptKind::SourceAuthority,
        leaf.intent_sha256,
        Some(&proof.membership),
        limits,
    ) else {
        return Ok(SqlReceiptLookup::Missing);
    };
    let LookupDecision::Historical(leaf) = decision else {
        return Ok(SqlReceiptLookup::Missing);
    };
    let Some(bytes) = proof.archived_receipt_bytes.as_ref() else {
        return Ok(SqlReceiptLookup::Missing);
    };
    let Ok(OperationReceipt::SourceAuthority(receipt)) = leaf.verify_receipt_bytes(bytes, limits)
    else {
        return Ok(SqlReceiptLookup::Missing);
    };
    prior(receipt.applied_revision, selected.previous)?;
    if receipt.operation_id != operation {
        return Ok(SqlReceiptLookup::Missing);
    }
    Ok(SqlReceiptLookup::Found(receipt))
}
/// A retained canonical acquisition receipt only. Missing/archived-without-proof cannot prove a release.
pub(in crate::source) fn retained_lance_reader_receipt(selected:&mut Selected<'_, '_>,target:&MetaScopeRoute,operation:&[u8])
    -> io::Result<Option<SourceAuthorityReceipt>> {
    Ok(match original_sql_receipt(selected,target,operation,None)? {
        SqlReceiptLookup::Found(r) if matches!(r.outcome,SourceOutcome::LanceBlobReader(_))=>Some(r),
        _=>None,
    })
}
fn original_sql_receipt(
    selected: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    operation: &[u8],
    archive_evidence: Option<&meta_protocol::receipt::archive::retention::ArchiveAdmissionEvidence>,
) -> io::Result<SqlReceiptLookup> {
    let g = selected.generation;
    let Some(raw) = selected
        .get(state::receipt_budget_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE).map_err(err)?)?
    else {
        return Ok(SqlReceiptLookup::Missing);
    };
    let (rev, budget) = ReceiptBudget::decode(&raw).map_err(err)?;
    prior(rev, selected.previous)?;
    let key = state::receipt_key(g, SECURITY_SOURCE_PUBLICATION_SCOPE, operation).map_err(err)?;
    let Some(raw) = selected.get_family(Family::Auxiliary, key)? else {
        return archived_sql_receipt(selected, target, operation, &budget, archive_evidence);
    };
    let OperationReceipt::SourceAuthority(receipt) = state::decode_operation_receipt(
        &raw,
        budget.max_receipt_payload as usize,
        budget.max_roster_anchors as usize,
    )
    .map_err(err)?
    else {
        return Err(err("foreign original SQL receipt kind"));
    };
    prior(receipt.applied_revision, selected.previous)?;
    if receipt.operation_id != operation {
        return Err(err("original SQL receipt key/body mismatch"));
    }
    Ok(SqlReceiptLookup::Found(receipt))
}
/// Original current head or exact accepted SET receipt, same private
/// current role4 ingress and selected tenant/root/authority. Unknown is never absence.
pub fn read_source_sql_session(
    view: &ReadView<'_>,
    g: u64,
    applied: meta_protocol::storage::PersistedLogId,
    target: &MetaScopeRoute,
    intent: &sql::SqlSessionReadIntent,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider: &rustls::crypto::CryptoProvider,
    archive_evidence: Option<&meta_protocol::receipt::archive::retention::ArchiveAdmissionEvidence>,
) -> io::Result<SourceSqlSessionRead> {
    use SourceSqlSessionRead::{ArchiveRequired, Unavailable};
    if intent.validate().is_err() {
        return Ok(Unavailable);
    }
    let mut selected = Selected {
        view,
        generation: g,
        previous: applied.index,
        raw: BTreeMap::new(),
        bytes: 0,
        max_records: limits.scan_records.min(MAX_SOURCE_SELECTED_RECORDS),
        max_bytes: limits.scan_bytes.min(MAX_SOURCE_SELECTED_BYTES),
        exhausted: false,
        membership,
        applied,
    };
    let Some(floor) = selected_session_reader(
        &mut selected,
        target,
        &intent.owner,
        transport,
        now,
        provider,
    )?
    else {
        return Ok(Unavailable);
    };
    let Some((head_rev, SqlSessionCell::Head(head))) =
        selected.session_record(sql::sql_head_key(g, intent.session_id).map_err(err)?)?
    else {
        return Ok(Unavailable);
    };
    if head.owner != intent.owner {
        return Ok(Unavailable);
    }
    let observation = match &intent.purpose {
        sql::SqlSessionReadPurpose::ActiveHead | sql::SqlSessionReadPurpose::ClosedHead => {
            let Some((row_rev, SqlSessionCell::Revision(revision))) = selected.session_record(
                sql::sql_revision_key(g, intent.session_id, head.current_revision).map_err(err)?,
            )?
            else {
                return Ok(Unavailable);
            };
            let observe = if intent.purpose == sql::SqlSessionReadPurpose::ClosedHead {
                sql::SqlSessionReadObservation::from_closed
            } else {
                sql::SqlSessionReadObservation::from_active
            };
            match observe(intent, &head, &revision, head_rev, row_rev, now) {
                Ok(v) => sql::SelectedSqlSessionRead::Observed(v),
                Err(_) => sql::SelectedSqlSessionRead::Unavailable,
            }
        }
        sql::SqlSessionReadPurpose::AssignmentReceipt { operation_id } => {
            let operation = sql::assignment_receipt_operation_id(
                &intent.owner,
                intent.session_id,
                operation_id,
            )
            .map_err(err)?;
            let receipt =
                match original_sql_receipt(&mut selected, target, &operation, archive_evidence)? {
                    SqlReceiptLookup::Found(r) => r,
                    SqlReceiptLookup::ArchiveRequired(operation_id) => {
                        return Ok(ArchiveRequired {
                            operation_id,
                            valid_through: floor,
                        })
                    }
                    SqlReceiptLookup::Missing => return Ok(Unavailable),
                };
            let SourceOutcome::SqlSession {
                revision: assigned, ..
            } = &receipt.outcome
            else {
                return Err(err("original assignment receipt outcome mismatch"));
            };
            let Some((row_rev, SqlSessionCell::Revision(revision))) = selected.session_record(
                sql::sql_revision_key(g, intent.session_id, *assigned).map_err(err)?,
            )?
            else {
                return Ok(Unavailable);
            };
            sql::SqlSessionReadObservation::from_assignment(
                intent, &head, &revision, row_rev, &receipt, now,
            )
            .map_err(err)?
        }
    };
    if selected.exhausted {
        return Ok(Unavailable);
    }
    bounded_session_read(observation, &head, floor)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogAclCheck {
    pub privilege: String,
    pub catalog: String,
    pub schema: Option<String>,
    pub table: Option<String>,
}
/// Complete effective ACL on one selected SourceAuthority snapshot. A checked
/// read projects only its target catalog. Unchecked reads carry the full
/// tenant-visible serving roster. No copy is cached across reads.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EffectiveCatalogAcl {
    pub tenant: TenantAuthority,
    pub membership: TenantMembership,
    pub direct_roles: DirectRoleAssignments,
    pub role_grants: Vec<RoleGrants>,
    pub authorization_revision: u64,
    pub catalogs: Vec<catalog::CatalogDescriptor>,
    pub checked: bool,
    pub authorized: bool,
}
/// One selected membership belongs to one complete principal prefix. The
/// native cursor looks ahead at the second key within the exclusive bound,
/// so ambiguity is detected even when only one value fits the byte budget.
fn resolve_principal_tenant(
    selected: &mut Selected<'_, '_>,
    principal: &str,
) -> io::Result<Option<TenantMembership>> {
    match membership_lookup(selected, principal)? {
        MembershipLookup::Unique(member) => Ok(Some(member)),
        MembershipLookup::Absent => Ok(None),
        MembershipLookup::Ambiguous => Err(err("duplicate principal tenant membership")),
    }
}

pub(super) enum MembershipLookup {
    Absent,
    Unique(TenantMembership),
    Ambiguous,
}

pub(super) fn membership_lookup(
    selected: &mut Selected<'_, '_>,
    principal: &str,
) -> io::Result<MembershipLookup> {
    if !selected.has_record_capacity() {
        return Ok(MembershipLookup::Absent);
    }
    let prefix = source_membership_prefix(selected.generation, principal).map_err(err)?;
    let end = state::prefix_upper_bound(&prefix).map_err(err)?;
    let page = selected
        .view
        .state_cursor(
            StateFamily::State,
            ScanStart::Inclusive(&prefix),
            Some(&end),
        )
        .map_err(err)?
        .next_page(1, selected.max_bytes)
        .map_err(err)?;
    if page.has_more {
        return Ok(MembershipLookup::Ambiguous);
    }
    let Some(record) = page.records.into_iter().next() else {
        return Ok(MembershipLookup::Absent);
    };
    let (revision, cell) = AclCell::decode(&record.value).map_err(err)?;
    prior(revision, selected.previous)?;
    if cell.identity().key(selected.generation).map_err(err)? != record.key {
        return Err(err("ACL membership key/body mismatch"));
    }
    let AclCell::Membership(membership) = cell else {
        return Err(err("unexpected ACL membership row kind"));
    };
    if membership.principal != principal {
        return Err(err("ACL membership principal mismatch"));
    }
    // Charge the same preimage as an explicit-tenant point read, without
    // fetching or decoding the membership a second time.
    if selected
        .cache_preimage((Family::State, record.key), Some(record.value))?
        .is_none()
    {
        return Ok(MembershipLookup::Absent);
    }
    Ok(MembershipLookup::Unique(membership))
}
fn selected_acl_reader(
    selected: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
) -> io::Result<bool> {
    if !selected.require_transport_subject(
        &RootActorRole::Coordinator,
        transport.certificate_sha256,
        None,
        transport,
        target,
        selected.applied,
    )? {
        return Ok(false);
    }
    let Some((current, _)) = selected.active_route(SECURITY_SOURCE_PUBLICATION_SCOPE)? else {
        return Ok(false);
    };
    if &current != target {
        return Ok(false);
    }
    let key =
        state::clock_key(selected.generation, SECURITY_SOURCE_PUBLICATION_SCOPE).map_err(err)?;
    let Some(raw) = selected.get(key)? else {
        return Ok(false);
    };
    let (revision, floor) = state::decode_clock(&raw).map_err(err)?;
    prior(revision, selected.previous)?;
    Ok(now >= floor)
}

pub(super) fn selected_reader_deadline(
    selected: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
) -> io::Result<Option<meta_protocol::command::InstantValue>> {
    reader_deadline(selected, target, transport, now, None)
}

fn reader_deadline(
    selected: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
    expected: Option<&coordinator::CoordinatorIdentity>,
) -> io::Result<Option<meta_protocol::command::InstantValue>> {
    if !selected_acl_reader(selected, target, transport, now)? {
        return Ok(None);
    }
    let Some(lease) = selected.coordinator_lease(
        transport.certificate_sha256,
        expected.map(|id| {
            (
                transport.enrollment_revision,
                id.coordinator_id.as_str(),
                id.incarnation.as_str(),
            )
        }),
        target,
        now,
        CoordinatorPurpose::NewQuery,
    )?
    else {
        return Ok(None);
    };
    let Some(floor) = selected_floor_deadline(selected, target, now, selected.applied)? else {
        return Ok(None);
    };
    Ok(Some(lease.min(floor)))
}

/// A proven absence is bound to the same authorization revision and publication
/// horizon as a positive read. Neither outcome grants a catalog privilege.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SourceActiveTenantRead {
    Active {
        tenant_id: String,
        query_limits: meta_protocol::source::acl::TenantQueryLimits,
        active_execution_count: Option<u64>,
        authorization_revision: u64,
        valid_through: meta_protocol::command::InstantValue,
    },
    Absent {
        authorization_revision: u64,
        valid_through: meta_protocol::command::InstantValue,
    },
    Unavailable,
}

/// Resolve one principal on the current Ready Coordinator's pinned source cut.
/// An active tenant with a zero limit is still a member's tenant.
pub fn read_source_active_tenant(
    view: &ReadView<'_>,
    g: u64,
    applied: meta_protocol::storage::PersistedLogId,
    target: &MetaScopeRoute,
    principal: &str,
    execution_count_tenant: Option<&str>,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<SourceActiveTenantRead> {
    use SourceActiveTenantRead::{Absent, Active, Unavailable};
    let mut selected = Selected::at_prior(view, g, applied, membership, limits);
    let Some(valid_through) = selected_reader_deadline(&mut selected, target, transport, now)?
    else {
        return Ok(Unavailable);
    };
    let Some(AclCell::AuthorizationRevision(authorization_revision)) =
        selected.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(Unavailable);
    };
    let absent = Absent {
        authorization_revision,
        valid_through,
    };
    let Some(member) = resolve_principal_tenant(&mut selected, principal)? else {
        return Ok(if selected.exhausted {
            Unavailable
        } else {
            absent
        });
    };
    let Some(AclCell::Tenant(tenant)) = selected.acl(AclIdentity::Tenant(member.tenant))? else {
        // A dangling membership or an unreadable tenant is not a negative answer.
        return Ok(Unavailable);
    };
    if !tenant.active {
        return Ok(absent);
    }
    let active_execution_count = if let Some(expected) = execution_count_tenant {
        use meta_protocol::root::directory::EXECUTION_OWNER_SCOPE;

        if expected != tenant.tenant {
            return Ok(Unavailable);
        }
        let Some((route, _)) = selected.active_route(EXECUTION_OWNER_SCOPE)? else {
            return Ok(Unavailable);
        };
        if !selected.require_transport_subject(
            &RootActorRole::Coordinator,
            transport.certificate_sha256,
            None,
            transport,
            &route,
            applied,
        )? || !selected.current_scope_clock(EXECUTION_OWNER_SCOPE, now)?
        {
            return Ok(Unavailable);
        }
        Some(crate::execution::charged_queries(view, g, applied, expected)?)
    } else {
        None
    };
    Ok(Active {
        active_execution_count,
        tenant_id: tenant.tenant,
        query_limits: tenant.query_limits,
        authorization_revision,
        valid_through,
    })
}

/// Shared exact selected ACL read for SQL metadata and FILE/Stage checks.
/// Tenant resolution, membership validation, complete direct-role grants,
/// authorization revision and catalog selection come from one pinned snapshot.
#[allow(clippy::too_many_arguments)]
fn read_effective_acl(
    view: &ReadView<'_>,
    g: u64,
    applied: meta_protocol::storage::PersistedLogId,
    target: &MetaScopeRoute,
    tenant: Option<&str>,
    principal: &str,
    metadata_check: Option<&CatalogAclCheck>,
    file_check: Option<&FileAclCheck>,
    expected_authorization_revision: Option<u64>,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<EffectiveCatalogAcl>> {
    if metadata_check.is_some() && file_check.is_some() {
        return Err(err("ambiguous selected ACL check"));
    }
    let mut selected = Selected::at_prior(view, g, applied, membership, limits);
    if !selected_acl_reader(&mut selected, target, transport, now)? {
        return Ok(None);
    }
    let resolved = match tenant {
        Some("") => return Ok(None),
        Some(_) => None,
        None => resolve_principal_tenant(&mut selected, principal)?,
    };
    let Some(tenant) = tenant.or_else(|| resolved.as_ref().map(|m| m.tenant.as_str())) else {
        return Ok(None);
    };
    let Some(AclCell::Tenant(t)) = selected.acl(AclIdentity::Tenant(tenant.to_owned()))? else {
        return Ok(None);
    };
    if t.tenant != tenant || !t.active {
        return Ok(None);
    }
    let tenant = t.tenant.as_str();
    let m = match resolved {
        Some(membership) => membership,
        None => {
            let Some(AclCell::Membership(membership)) = selected.acl(AclIdentity::Membership(
                tenant.to_owned(),
                principal.to_owned(),
            ))?
            else {
                return Ok(None);
            };
            membership
        }
    };
    let Some(AclCell::DirectRoles(d)) =
        selected.acl(AclIdentity::DirectRoles(principal.to_owned()))?
    else {
        return Ok(None);
    };
    if d.roles.is_empty() {
        return Ok(None);
    }
    let mut role_grants = Vec::with_capacity(d.roles.len());
    for role in &d.roles {
        let Some(grants) = selected.effective_role(tenant, role)? else {
            return Ok(None);
        };
        role_grants.push(grants);
    }
    let Some(AclCell::AuthorizationRevision(authorization_revision)) =
        selected.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(None);
    };
    if expected_authorization_revision.is_some_and(|expected| expected != authorization_revision) {
        return Ok(None);
    }
    let refs: Vec<&RoleGrants> = role_grants.iter().collect();
    let acl = CurrentAcl {
        tenant: &t,
        membership: &m,
        direct_roles: &d,
        role_grants: &refs,
    };
    if acl.require_active(principal, tenant).is_err() {
        return Ok(None);
    }
    let checked = metadata_check.is_some() || file_check.is_some();
    let visible = |descriptor: &catalog::CatalogDescriptor| {
        descriptor.deployment_use == catalog::DeploymentUse::Serving
            && (descriptor.allowed_tenants.is_empty()
                || descriptor.allowed_tenants.contains(&t.tenant))
            && (t.allowed_catalogs.is_empty() || t.allowed_catalogs.contains(&descriptor.name))
    };
    let mut catalogs = Vec::new();
    if checked {
        let name = metadata_check
            .map(|c| c.catalog.as_str())
            .or_else(|| file_check.and_then(|c| c.catalog.as_deref()));
        catalogs.extend(checked_acl_catalog(&mut selected, name)?.filter(visible));
    } else {
        crate::catalog::baseline::scan_current_catalogs(
            view,
            g,
            applied,
            limits.scan_bytes,
            |descriptor, _record| {
                if visible(&descriptor) {
                    catalogs.push(descriptor);
                }
                Ok(())
            },
        )?;
        // The baseline digest uses length-prefixed physical keys. ACL consumers
        // require UTF-8 name order for the returned tenant-visible descriptors.
        catalogs.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    }
    let authorized = if let Some(c) = file_check {
        acl.require_file_acl(principal, tenant, c).is_ok()
    } else if let Some(c) = metadata_check {
        let target_present = catalogs.iter().any(|d| d.name == c.catalog);
        target_present
            && acl
                .require_metadata(
                    principal,
                    tenant,
                    &c.catalog,
                    c.schema.as_deref(),
                    c.table.as_deref(),
                    &c.privilege,
                )
                .is_ok()
    } else {
        false
    };
    Ok(Some(EffectiveCatalogAcl {
        tenant: t,
        membership: m,
        direct_roles: d,
        role_grants,
        authorization_revision,
        catalogs,
        checked,
        authorized,
    }))
}

/// An explicit check consumes the committed budget and at most one current
/// descriptor. Only a roster read can attest to total occupancy and order.
fn checked_acl_catalog(
    selected: &mut Selected<'_, '_>,
    name: Option<&str>,
) -> io::Result<Option<catalog::CatalogDescriptor>> {
    let key = source_domain_budget_key(selected.generation).map_err(err)?;
    let raw = selected
        .get(key)?
        .ok_or_else(|| err("missing ACL source domain budget"))?;
    let (rev, budget) = SourceDomainBudget::decode(&raw).map_err(err)?;
    prior(rev, selected.previous)?;
    // Even an unvisited row needs a non-empty name and a storage envelope.
    // Reserve that lower bound for every row before spending any surplus on
    // the selected descriptor. The actual descriptor payload is larger.
    let key_floor = catalog::catalog_current_key(selected.generation, "a")
        .map_err(err)?
        .len();
    let envelope = meta_protocol::storage::max_encoded_envelope_bytes(0).map_err(err)?;
    let row_floor = key_floor
        .checked_add(envelope)
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(|| err("ACL catalog row size overflow"))?;
    let surplus = budget
        .used_catalog_records
        .checked_mul(row_floor)
        .and_then(|min| budget.used_catalog_bytes.checked_sub(min))
        .ok_or_else(|| err("ACL catalog budget cannot hold committed row count"))?;
    let Some(name) = name else {
        // Storage profiles carry no catalog.
        return Ok(None);
    };
    let key = match catalog::catalog_current_key(selected.generation, name) {
        Ok(key) => key,
        // An unrepresentable target cannot match a current descriptor.
        Err(meta_protocol::storage::CodecError::Bounds) => return Ok(None),
        Err(failure) => return Err(err(failure)),
    };
    let Some(cell) = selected.catalog(key.clone())? else {
        if selected.exhausted {
            return Err(err("ACL catalog exceeds selected read bound"));
        }
        return Ok(None);
    };
    let CatalogCell::Current(descriptor) = cell else {
        return Err(err("ACL catalog is not a current descriptor"));
    };
    let key_bytes = key.len();
    let bytes = selected
        .raw
        .get(&(Family::State, key))
        .and_then(Option::as_ref)
        .and_then(|raw| key_bytes.checked_add(raw.len()))
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(|| err("invalid selected ACL catalog size"))?;
    if budget.used_catalog_records == 0
        || bytes
            .checked_sub(row_floor)
            .is_none_or(|extra| extra > surplus)
        || (budget.used_catalog_records == 1 && bytes != budget.used_catalog_bytes)
    {
        return Err(err("ACL catalog inconsistent with committed occupancy"));
    }
    Ok(Some(descriptor))
}

/// Exact current tenant ACL view on one pinned selected source snapshot.
/// A missing/inactive tenant or membership, absent direct roles/role grants,
/// missing authorization revision or stale expected revision is denied (None).
/// Without an explicit check the complete canonical roster must validate
/// against the committed source domain budget before the view is returned.
#[allow(clippy::too_many_arguments)]
pub fn read_catalog_acl(
    view: &ReadView<'_>,
    g: u64,
    applied: meta_protocol::storage::PersistedLogId,
    target: &MetaScopeRoute,
    tenant: Option<&str>,
    principal: &str,
    check: Option<&CatalogAclCheck>,
    expected_authorization_revision: Option<u64>,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<EffectiveCatalogAcl>> {
    read_effective_acl(
        view,
        g,
        applied,
        target,
        tenant,
        principal,
        check,
        None,
        expected_authorization_revision,
        transport,
        now,
        membership,
        limits,
    )
}
/// Exact current FILE/Stage/storage-profile ACL view on one pinned selected
/// source snapshot. When tenant is absent, exactly one current membership for
/// principal is resolved inside that same selected snapshot; no copied ACL or
/// client-supplied tenant/role is trusted.
#[allow(clippy::too_many_arguments)]
pub fn read_file_acl(
    view: &ReadView<'_>,
    g: u64,
    applied: meta_protocol::storage::PersistedLogId,
    target: &MetaScopeRoute,
    tenant: Option<&str>,
    principal: &str,
    check: Option<&FileAclCheck>,
    expected_authorization_revision: Option<u64>,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<EffectiveCatalogAcl>> {
    read_effective_acl(
        view,
        g,
        applied,
        target,
        tenant,
        principal,
        None,
        check,
        expected_authorization_revision,
        transport,
        now,
        membership,
        limits,
    )
}
/// Bounded read of managed Iceberg namespace/table bindings and current
/// metadata-location pointers for one authenticated Coordinator actor.
pub fn read_managed_iceberg_catalog(
    view: &ReadView<'_>,
    g: u64,
    applied: meta_protocol::storage::PersistedLogId,
    target: &MetaScopeRoute,
    tenant: &str,
    principal: &str,
    catalog: &str,
    query: &meta_protocol::managed::iceberg::ManagedIcebergCatalogQuery,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<meta_protocol::managed::iceberg::ManagedIcebergCatalogRead>> {
    iceberg::read(
        view, g, applied, target, tenant, principal, catalog, query, transport, now, membership,
        limits, provider,
    )
}
/// Original keyed OPEN lookup. The caller supplies no candidate session UUID
/// or prior transport deadline. Only an exact original committed receipt
/// after selected private current issuer/tenant can return the original revision zero.
    provider: &rustls::crypto::CryptoProvider,
pub fn read_source_sql_open_receipt(
    view: &ReadView<'_>,
    g: u64,
    applied: meta_protocol::storage::PersistedLogId,
    target: &MetaScopeRoute,
    intent: &sql::SqlSessionOpenReadIntent,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
    provider: &rustls::crypto::CryptoProvider,
    archive_evidence: Option<&meta_protocol::receipt::archive::retention::ArchiveAdmissionEvidence>,
) -> io::Result<SourceSqlSessionRead> {
    use SourceSqlSessionRead::{ArchiveRequired, Unavailable};
    if intent.validate().is_err() {
        return Ok(Unavailable);
    }
    let mut selected = Selected {
        view,
        generation: g,
        previous: applied.index,
        raw: BTreeMap::new(),
        bytes: 0,
        max_records: limits.scan_records.min(MAX_SOURCE_SELECTED_RECORDS),
        max_bytes: limits.scan_bytes.min(MAX_SOURCE_SELECTED_BYTES),
        exhausted: false,
        membership,
        applied,
    };
    let Some(floor) = selected_session_reader(
        &mut selected,
        target,
        &intent.owner,
        transport,
        now,
        provider,
    )?
    else {
        return Ok(Unavailable);
    };
    let Some(SqlSessionCell::OpenIndex(index)) = selected
        .session(sql::sql_open_index_key(g, &intent.owner, &intent.key_sha256).map_err(err)?)?
    else {
        return Ok(Unavailable);
    };
    let Some(SqlSessionCell::Head(head)) =
        selected.session(sql::sql_head_key(g, index.session_id).map_err(err)?)?
    else {
        return Ok(Unavailable);
    };
    let Some((row_rev, SqlSessionCell::Revision(revision))) =
        selected.session_record(sql::sql_revision_key(g, index.session_id, 0).map_err(err)?)?
    else {
        return Ok(Unavailable);
    };
    let operation =
        sql::open_receipt_operation_id(&intent.owner, intent.key_sha256).map_err(err)?;
    let receipt = match original_sql_receipt(&mut selected, target, &operation, archive_evidence)? {
        SqlReceiptLookup::Found(r) => r,
        SqlReceiptLookup::ArchiveRequired(operation_id) => {
            return Ok(ArchiveRequired {
                operation_id,
                valid_through: floor,
            })
        }
        SqlReceiptLookup::Missing => return Ok(Unavailable),
    };
    let result = sql::SqlSessionReadObservation::from_open(
        intent, &index, &head, &revision, row_rev, &receipt, now,
    )
    .map_err(err)?;
    if selected.exhausted {
        return Ok(Unavailable);
    }
    bounded_session_read(result, &head, floor)
}

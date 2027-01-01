//! Decide changes against already selected source facts. All writes, budgets
//! and receipt admission remain in the enclosing atomic apply.
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    index::Hash,
    source::acl::{AclCell, CurrentAcl, GrantChildren, RevokeAclPlan, RoleGrants},
    source::catalog::{CatalogCell, CatalogDescriptor, CatalogMutation, CurrentCatalogProof},
    source::publication::{
        CurrentDdlOwner, NativeWriteFinalization, OriginalPublicationReservation,
        OriginalWriteJournal, SourceAcceptIntent, SourceAuthorityCommand, SourceAuthorityReceipt,
        SourceCell, SourceHead, SourceIntent, SourceOutcome, WriteState, MAX_SOURCE_CELL_BYTES,
    },
    source::query::OriginalQueryAdmission,
    source::session::{
        self as sessions, CurrentSessionIssuer, SqlOpenIndex, SqlSessionCell, SqlSessionHead,
        SqlSessionMutation, SqlSessionRevision, SqlTenantRoster,
    },
    source::subject::{CurrentSubjectIssuer, SourceSubjectAttestation},
    state::AnchorState,
    storage::CodecError,
};
use sha2::{Digest, Sha256};
pub(super) struct CurrentSourceAccept<'a> {
    pub route: &'a MetaScopeRoute,
    pub effective_at: InstantValue,
    pub activation_version: u64,
    pub acl: CurrentAcl<'a>,
    pub anchor: &'a AnchorState,
    pub execution_route: &'a MetaScopeRoute,
    pub catalog: &'a CatalogDescriptor,
    pub head: &'a SourceHead,
    pub reservation: &'a OriginalPublicationReservation,
    pub journal: &'a OriginalWriteJournal,
    /// Exact selected already durable original journal receipt decoded by its
    /// real owner from the genuine Java INSERT scope, not ingress grant.
    pub exact_eager_insert_authorization_sha256: Hash,
    pub current_coordinator_certificate_sha256: Hash,
    pub current_coordinator_enrollment_revision: u64,
}
pub(super) struct CurrentSourceRevoke<'a> {
    pub ddl_owner: CurrentDdlOwner<'a>,
    pub route: &'a MetaScopeRoute,
    pub effective_at: InstantValue,
    pub activation_version: u64,
    /// Actual authenticated foreground subject from verified actor context,
    /// group roles are explicitly unavailable in this first exact tranche.
    pub subject: &'a SourceSubjectAttestation,
    pub current_issuer: CurrentSubjectIssuer<'a>,
    pub acl: CurrentAcl<'a>,
    pub authorization_revision: u64,
    pub target_role: &'a RoleGrants,
    pub selected_children: &'a [GrantChildren],
    pub selected_parent_children: &'a [GrantChildren],
}
pub(super) struct CurrentSqlMutation<'a> {
    pub issuer: CurrentSessionIssuer<'a>,
    pub activation_version: u64,
    pub head: Option<&'a SqlSessionHead>,
    pub selected_revision: Option<&'a SqlSessionRevision>,
    pub open_index: Option<&'a SqlOpenIndex>,
    pub tenant_roster: &'a SqlTenantRoster,
    pub accepted_assignment:
        Option<&'a meta_protocol::journal::acceptance::CurrentAcceptedSessionAssignment<'a>>,
}
pub(super) struct CurrentQueryFreeze<'a> {
    pub issuer: CurrentSessionIssuer<'a>,
    pub activation_version: u64,
    pub session: Option<(&'a SqlSessionHead, &'a SqlSessionRevision)>,
    pub existing_admission: Option<&'a OriginalQueryAdmission>,
}
pub(super) struct SqlMutationPlan {
    pub session_changes: Vec<SqlSessionCell>,
    pub receipt: SourceAuthorityReceipt,
}
pub(super) struct SourceAcceptPlan {
    pub source_changes: Vec<SourceCell>,
    pub receipt: SourceAuthorityReceipt,
}
pub(super) struct SourceRevokePlan {
    pub acl_changes: Vec<AclCell>,
    pub removed_grant_child_cells: Vec<u64>,
    pub receipt: SourceAuthorityReceipt,
}
fn exact_route_clock(
    cmd: &SourceAuthorityCommand,
    route: &MetaScopeRoute,
    clock: InstantValue,
    activation: u64,
) -> Result<(), CodecError> {
    cmd.validate()?;
    clock.validate()?;
    if &cmd.route != route || cmd.activation_version != activation || clock < cmd.observed_at {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}
fn exact_current(
    cmd: &SourceAuthorityCommand,
    route: &MetaScopeRoute,
    clock: InstantValue,
    activation: u64,
) -> Result<(), CodecError> {
    exact_route_clock(cmd, route, clock, activation)?;
    if clock >= cmd.absolute_deadline {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}
fn receipt_matches(
    cmd: &SourceAuthorityCommand,
    existing: &SourceAuthorityReceipt,
) -> Result<(), CodecError> {
    if existing.operation_id != cmd.operation_id
        || existing.intent_sha256 != cmd.intent_sha256
        || existing.absolute_deadline != cmd.absolute_deadline
    {
        return Err(CodecError::Inconsistent);
    }
    cmd.intent.require_outcome(&existing.outcome)?;
    Ok(())
}
pub(super) fn plan_qualification(
    cmd: &SourceAuthorityCommand,
    current: &meta_protocol::source::qualification::CurrentSourceQualification<'_>,
    clock: InstantValue,
    activation: u64,
    existing: Option<&SourceAuthorityReceipt>,
    revision: u64,
    provider: &rustls::crypto::CryptoProvider,
) -> Result<(Option<SourceCell>, SourceAuthorityReceipt), CodecError> {
    exact_current(cmd, current.route, clock, activation)?;
    let SourceIntent::Qualify(i) = &cmd.intent else {
        return Err(CodecError::Kind);
    };
    current.require(i)?;
    let q = i.verify(current.policy, provider)?;
    let outcome = SourceOutcome::Qualified {
        stable_scope_sha256: q.stable_scope_sha256,
        native_acceptance_sha256: q.acceptance_sha256,
        frame_authority_sha256: q.frame_authority_sha256,
    };
    if let Some(receipt) = existing {
        receipt_matches(cmd, receipt)?;
        if current.existing != Some(i) || receipt.outcome != outcome {
            return Err(CodecError::Inconsistent);
        }
        return Ok((None, receipt.clone()));
    }
    // A different operation may never overwrite an installed original
    // release while any exact task/frame/stage might still own it.
    if current.existing.is_some() {
        return Err(CodecError::Inconsistent);
    }
    let record = SourceCell::SourceQualification(i.clone());
    record.encode(revision)?;
    let receipt = SourceAuthorityReceipt {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        applied_revision: revision,
        absolute_deadline: cmd.absolute_deadline,
        outcome,
    };
    receipt.encode(MAX_SOURCE_CELL_BYTES)?;
    Ok((Some(record), receipt))
}
pub(super) fn require_accept<'a>(
    cmd: &'a SourceAuthorityCommand,
    current: &CurrentSourceAccept<'_>,
) -> Result<&'a SourceAcceptIntent, CodecError> {
    exact_current(
        cmd,
        current.route,
        current.effective_at,
        current.activation_version,
    )?;
    let SourceIntent::Accept(i) = &cmd.intent else {
        return Err(CodecError::Kind);
    };
    // IMPORTANT: current permission first, including on exact historical
    // operation replay. Shared hot/archive receipt lookup may preserve
    // durable evidence but cannot itself grant public retry.
    current.acl.require_insert(&i.principal, &i.source.table)?;
    current.catalog.require_lance_source(
        &i.source.table,
        &i.source.deployment_incarnation,
        i.source.deployment_revision,
        &i.source.dataset_uri,
    )?;
    current.execution_route.validate()?;
    if current.execution_route.scope_id != i.execution_scope_id
        || current.execution_route.cluster_incarnation != current.route.cluster_incarnation
        || current.execution_route.group_id != current.route.group_id
    {
        return Err(CodecError::Inconsistent);
    }
    let (a, h, r, j) = (
        &current.anchor.anchor,
        current.head,
        current.reservation,
        current.journal,
    );
    h.validate_records(r, j)?;
    if current.current_coordinator_certificate_sha256!=i.coordinator_certificate_sha256||current.current_coordinator_enrollment_revision!=i.coordinator_enrollment_revision
            ||a.execution_id!=i.execution_id||a.owner_id!=i.owner_id||a.owner_incarnation!=i.owner_incarnation||a.fencing_token!=i.fence
            ||current.effective_at<a.acquired_at||current.effective_at>=a.expires_at||h.source!=i.source||r.source!=i.source||j.source!=i.source
            ||r.execution_id!=i.execution_id||j.execution_id!=i.execution_id||j.principal!=i.principal||j.owner_id!=i.owner_id||j.owner_incarnation!=i.owner_incarnation||j.fence!=i.fence
            ||r.fingerprint!=i.fingerprint||j.fingerprint!=i.fingerprint||j.authorization_receipt_sha256!=i.authorization_receipt_sha256
            ||current.exact_eager_insert_authorization_sha256!=i.authorization_receipt_sha256||j.elected_fragments_sha256!=i.elected_fragments_sha256
            ||r.seal_receipt_sha256!=i.seal_receipt_sha256||r.candidate.commitment(&r.source)?!=i.candidate_sha256
            ||r.base_head_revision!=i.expected_base_head_revision||r.base_version!=i.expected_base_version
            // Exact eager INSERT is the only admitted original mode here.
            // No independently retained FILE/media/pin release is invented.
            ||r.original_source_hold_sha256.is_some()||j.source_hold_sha256.is_some()||j.source_hold_released
    {
        return Err(CodecError::Inconsistent);
    }
    Ok(i)
}
pub(super) fn plan_accept(
    cmd: &SourceAuthorityCommand,
    current: &CurrentSourceAccept<'_>,
    existing: Option<&SourceAuthorityReceipt>,
    applied_revision: u64,
) -> Result<SourceAcceptPlan, CodecError> {
    let i = require_accept(cmd, current)?;
    let (h, r, j) = (current.head, current.reservation, current.journal);
    if let Some(existing) = existing {
        receipt_matches(cmd, existing)?;
        if r.state != WriteState::Accepted
            || j.state != WriteState::Accepted
            || h.version < r.candidate.version
            || !matches!(existing.outcome,SourceOutcome::Accepted{native_root_sha256,version,head_revision:_,manifest_sha256}
                    if native_root_sha256==i.candidate_sha256&&version==r.candidate.version&&manifest_sha256==r.candidate.manifest.content_sha256&&j.finalization.as_ref()==Some(&NativeWriteFinalization{published_version:version,manifest_sha256}))
        {
            return Err(CodecError::Inconsistent);
        }
        return Ok(SourceAcceptPlan {
            source_changes: Vec::new(),
            receipt: existing.clone(),
        });
    }
    if applied_revision == 0
        || r.state != WriteState::Pending
        || j.state != WriteState::Pending
        || h.head_revision != i.expected_base_head_revision
        || h.version != i.expected_base_version
        || h.schema_sha256 != r.candidate.schema_sha256
        || h.rows.checked_add(j.elected_rows) != Some(r.candidate.rows)
        || h.version.checked_add(1) != Some(r.candidate.version)
    {
        return Err(CodecError::Inconsistent);
    }
    let mut next_head = h.clone();
    next_head.head_revision = h.head_revision.checked_add(1).ok_or(CodecError::Bounds)?;
    next_head.version = r.candidate.version;
    next_head.rows = r.candidate.rows;
    next_head.accepted = Some(r.candidate.clone());
    let mut next_reservation = r.clone();
    next_reservation.state = WriteState::Accepted;
    let mut next_journal = j.clone();
    next_journal.state = WriteState::Accepted;
    let manifest_sha256 = r.candidate.manifest.content_sha256;
    next_journal.finalization = Some(NativeWriteFinalization {
        published_version: next_head.version,
        manifest_sha256,
    });
    let origin = meta_protocol::source::lance::retention::Origin::accepted(
        h, &next_reservation, current.effective_at, applied_revision,
    )?;
    let live=meta_protocol::source::lance::retention::Live::from_accept(&origin,&next_reservation)?;
    let plan = SourceAcceptPlan {
        source_changes: vec![
            SourceCell::Head(next_head.clone()),
            SourceCell::Reservation(next_reservation),
            SourceCell::Journal(next_journal),
            SourceCell::BlobRetentionOrigin(origin),
            SourceCell::BlobRetentionLive(live),
        ],
        receipt: SourceAuthorityReceipt {
            operation_id: cmd.operation_id.clone(),
            intent_sha256: cmd.intent_sha256,
            applied_revision,
            absolute_deadline: cmd.absolute_deadline,
            outcome: SourceOutcome::Accepted {
                native_root_sha256: i.candidate_sha256,
                version: next_head.version,
                head_revision: next_head.head_revision,
                manifest_sha256,
            },
        },
    };
    for cell in &plan.source_changes {
        cell.encode(applied_revision)?;
    }
    plan.receipt.encode(MAX_SOURCE_CELL_BYTES)?;
    Ok(plan)
}
pub(super) fn plan_prepare(
    cmd: &SourceAuthorityCommand,
    current: &meta_protocol::source::prepare::CurrentSourcePrepare<'_>,
    existing: Option<&SourceAuthorityReceipt>,
    applied_revision: u64,
    activation: u64,
) -> Result<(Vec<SourceCell>, SourceAuthorityReceipt), CodecError> {
    use meta_protocol::source::prepare::{OriginalPublicationAllocation, SourcePrepareAction};
    exact_current(cmd, current.route, current.effective_at, activation)?;
    let SourceIntent::Prepare(i) = &cmd.intent else {
        return Err(CodecError::Kind);
    };
    i.require(current)?;
    if i.operation_id()? != cmd.operation_id {
        return Err(CodecError::Inconsistent);
    }
    let allocation = OriginalPublicationAllocation::from_original(current.head, current.journal, current.empty_declaration)?;
    let allocation_sha256 = allocation.commitment()?;
    if let Some(previous) = existing {
        receipt_matches(cmd, previous)?;
        let expected = match &i.action {
            SourcePrepareAction::Allocate => {
                if current.allocation != Some(&allocation)
                    && !current
                        .sealed
                        .is_some_and(|r| r.original_allocation_sha256 == allocation_sha256)
                {
                    return Err(CodecError::Inconsistent);
                }
                SourceOutcome::SourceAllocated { allocation_sha256 }
            }
            SourcePrepareAction::Seal {..} | SourcePrepareAction::SealGenesisObservation{..} => {
                let selected_stage_sha256=i.selected_seal(current,&allocation)?;
                let stage = current.selected_stage.ok_or(CodecError::Inconsistent)?;
                let prepared = stage.prepare(&allocation)?;
                if current.sealed != Some(&prepared)
                    || stage.commitment() != Ok(selected_stage_sha256)
                {
                    return Err(CodecError::Inconsistent);
                }
                SourceOutcome::SourcePrepared {
                    allocation_sha256,
                    stage_sha256: selected_stage_sha256,
                    candidate_sha256: prepared.candidate.commitment(&prepared.source)?,
                }
            }
        };
        if previous.outcome != expected {
            return Err(CodecError::Inconsistent);
        }
        return Ok((Vec::new(), previous.clone()));
    }
    let next = i.plan(current)?;
    let outcome = match &next {
        SourceCell::Allocated(_) => SourceOutcome::SourceAllocated { allocation_sha256 },
        SourceCell::Reservation(r) => SourceOutcome::SourcePrepared {
            allocation_sha256,
            stage_sha256: r.seal_receipt_sha256,
            candidate_sha256: r.candidate.commitment(&r.source)?,
        },
        _ => return Err(CodecError::Inconsistent),
    };
    next.encode(applied_revision)?;
    let receipt = SourceAuthorityReceipt {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        applied_revision,
        absolute_deadline: cmd.absolute_deadline,
        outcome,
    };
    receipt.encode(MAX_SOURCE_CELL_BYTES)?;
    Ok((vec![next], receipt))
}

mod progress;
pub(super) use progress::{
    plan_frame, plan_stage, plan_task, plan_task_frame, plan_task_registration,
};

pub(super) fn plan_catalog(
    cmd: &SourceAuthorityCommand,
    current: &CurrentCatalogProof<'_>,
    existing: Option<&SourceAuthorityReceipt>,
    applied: meta_protocol::storage::PersistedLogId,
    activation: u64,
) -> Result<(Vec<CatalogCell>, bool, bool, SourceAuthorityReceipt), CodecError> {
    exact_current(cmd, current.route, current.observed_at, activation)?;
    let SourceIntent::Catalog(i) = &cmd.intent else {
        return Err(CodecError::Kind);
    };
    i.require_subject(current, current.route)?;
    if cmd.operation_id != i.operation_id()? {
        return Err(CodecError::Inconsistent);
    }
    if let Some(r) = existing {
        receipt_matches(cmd, r)?;
        let compatible = match (&i.action, &r.outcome) {
            (
                CatalogMutation::Save(_),
                SourceOutcome::CatalogChanged {
                    descriptor_sha256: Some(_),
                    revision,
                },
            ) => *revision == i.action.target().2,
            (
                CatalogMutation::Drop {
                    revision: expected, ..
                },
                SourceOutcome::CatalogChanged {
                    descriptor_sha256: None,
                    revision,
                },
            ) => revision == expected,
            (_, SourceOutcome::CatalogConfigProgress { action, phase, .. }) => {
                *action == i.action.number() && action == phase
            }
            _ => false,
        };
        if !compatible {
            return Err(CodecError::Inconsistent);
        }
        return Ok((Vec::new(), false, false, r.clone()));
    }
    let plan = i.plan(current, &cmd.route, &cmd.operation_id, applied)?;
    let applied_revision = applied.index;
    let outcome = if let Some(transfer_sha256) = plan.transfer_sha256 {
        SourceOutcome::CatalogConfigProgress {
            action: i.action.number(),
            phase: plan.phase,
            transfer_sha256,
        }
    } else {
        SourceOutcome::CatalogChanged {
            descriptor_sha256: plan.descriptor_sha256,
            revision: plan.revision,
        }
    };
    let receipt = SourceAuthorityReceipt {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        applied_revision,
        absolute_deadline: cmd.absolute_deadline,
        outcome,
    };
    for cell in &plan.changes {
        cell.encode(applied_revision)?;
    }
    receipt.encode(MAX_SOURCE_CELL_BYTES)?;
    Ok((
        plan.changes,
        plan.delete_transfer,
        plan.entered_now,
        receipt,
    ))
}
pub(super) fn plan_sql_session(
    cmd: &SourceAuthorityCommand,
    current: &CurrentSqlMutation<'_>,
    existing: Option<&SourceAuthorityReceipt>,
    applied_revision: u64,
) -> Result<SqlMutationPlan, sessions::SqlSessionPlanError> {
    exact_route_clock(
        cmd,
        current.issuer.route,
        current.issuer.effective_at,
        current.activation_version,
    )?;
    let SourceIntent::SqlSession(i) = &cmd.intent else {
        return Err(CodecError::Kind.into());
    };
    current.issuer.require(
        &cmd.route,
        &i.actor.owner,
        &i.actor.issuer_certificate_sha256,
        i.actor.enrollment_revision,
    )?;
    if cmd.operation_id != i.shared_operation_id()? {
        return Err(CodecError::Inconsistent.into());
    }
    if let Some(existing) = existing {
        receipt_matches(cmd, existing)?;
        let (Some(h), Some(r)) = (current.head, current.selected_revision) else {
            return Err(CodecError::Inconsistent.into());
        };
        if h.owner != i.actor.owner
            || current.issuer.effective_at >= h.replay_until()?
            || r.session_id != h.session_id
        {
            return Err(CodecError::Inconsistent.into());
        }
        match &existing.outcome {
            SourceOutcome::SqlSession {
                session_id,
                revision,
                expires_at,
                properties,
                ..
            } if *session_id == h.session_id
                && *revision == r.revision
                && *expires_at == h.expires_at
                && properties == &r.properties => {}
            _ => return Err(CodecError::Inconsistent.into()),
        }
        match &i.mutation {
            SqlSessionMutation::Open {
                open_key_sha256,
                properties,
                lifetime_ms,
                ..
            } => {
                let x = current.open_index.ok_or(CodecError::Inconsistent)?;
                if x.owner != i.actor.owner
                    || x.key_sha256 != *open_key_sha256
                    || x.session_id != h.session_id
                    || h.open_key_sha256 != *open_key_sha256
                    || h.lifetime_ms != *lifetime_ms
                    || r.revision != 0
                    || &r.properties != properties
                {
                    return Err(CodecError::Inconsistent.into());
                }
            }
            SqlSessionMutation::Set {
                session_id,
                expected_revision,
                assignment_operation_id,
                property,
                ..
            } => {
                if *session_id != h.session_id
                    || expected_revision.checked_add(1) != Some(r.revision)
                    || r.assignment()? != (assignment_operation_id.as_slice(), property)
                {
                    return Err(CodecError::Inconsistent.into());
                }
            }
            SqlSessionMutation::Close { session_id } => {
                if *session_id != h.session_id || h.closed_at.is_none() {
                    return Err(CodecError::Inconsistent.into());
                }
            }
        }
        return Ok(SqlMutationPlan {
            session_changes: Vec::new(),
            receipt: existing.clone(),
        });
    }
    let now = current.issuer.effective_at;
    if now >= cmd.absolute_deadline {
        return Err(CodecError::Inconsistent.into());
    }
    let mut changes = Vec::new();
    let (h, r, closed, assigned_property_rank) = match &i.mutation {
        SqlSessionMutation::Open {
            session_id,
            open_key_sha256,
            properties,
            lifetime_ms,
        } => {
            if current.open_index.is_some()
                || current.head.is_some()
                || current.selected_revision.is_some()
            {
                return Err(CodecError::Inconsistent.into());
            }
            let (h, r) = sessions::plan_open(
                &i.actor.owner,
                *session_id,
                *open_key_sha256,
                properties.clone(),
                *lifetime_ms,
                now,
            )?;
            let roster = current.tenant_roster.admit(&h, now)?;
            changes.push(SqlSessionCell::OpenIndex(SqlOpenIndex {
                owner: i.actor.owner.clone(),
                key_sha256: *open_key_sha256,
                session_id: *session_id,
            }));
            changes.push(SqlSessionCell::TenantRoster(roster));
            changes.push(SqlSessionCell::Revision(r.clone()));
            (h, r, false, None)
        }
        SqlSessionMutation::Set {
            session_id,
            expected_revision,
            assignment_operation_id,
            execution_owner,
            property,
        } => {
            current
                .accepted_assignment
                .ok_or(CodecError::Inconsistent)?
                .require(
                    execution_owner,
                    current.issuer.route,
                    *session_id,
                    *expected_revision,
                    assignment_operation_id,
                    property,
                    &i.actor.owner,
                    now,
                )?;
            let (h, r) = sessions::plan_set(
                current.head.ok_or(CodecError::Inconsistent)?,
                current.selected_revision.ok_or(CodecError::Inconsistent)?,
                &i.actor.owner,
                *session_id,
                *expected_revision,
                assignment_operation_id,
                property.clone(),
                now,
            )?;
            changes.push(SqlSessionCell::Revision(r.clone()));
            (h, r, false, Some(property.rank()))
        }
        SqlSessionMutation::Close { session_id } => {
            let head = current.head.ok_or(CodecError::Inconsistent)?;
            let r = current.selected_revision.ok_or(CodecError::Inconsistent)?;
            if r.session_id != head.session_id || r.revision != head.current_revision {
                return Err(CodecError::Inconsistent.into());
            }
            let roster = current.tenant_roster.close(head, now)?;
            let h = sessions::plan_close(head, &i.actor.owner, *session_id, now)?;
            changes.push(SqlSessionCell::TenantRoster(roster));
            (h, r.clone(), true, None)
        }
    };
    changes.push(SqlSessionCell::Head(h.clone()));
    for cell in &changes {
        cell.encode(applied_revision)?;
    }
    let receipt = SourceAuthorityReceipt {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        applied_revision,
        absolute_deadline: cmd.absolute_deadline,
        outcome: SourceOutcome::SqlSession {
            session_id: h.session_id,
            revision: r.revision,
            expires_at: h.expires_at,
            properties: r.properties,
            assigned_property_rank,
            closed,
        },
    };
    receipt.encode(MAX_SOURCE_CELL_BYTES)?;
    Ok(SqlMutationPlan {
        session_changes: changes,
        receipt,
    })
}
/// A live lookup and an original replay must identify the same issuer,
/// stable operation, deadline, admission, and receipt outcome.
pub(super) fn require_original_freeze(
    cmd: &SourceAuthorityCommand,
    admission: &OriginalQueryAdmission,
    receipt: &SourceAuthorityReceipt,
) -> Result<(), CodecError> {
    let SourceIntent::FreezeQuery(intent) = &cmd.intent else {
        return Err(CodecError::Kind);
    };
    if cmd.operation_id != intent.shared_operation_id()? || cmd.intent_sha256 != cmd.digest()? {
        return Err(CodecError::Inconsistent);
    }
    receipt_matches(cmd, receipt)?;
    admission.require_intent(intent)?;
    require_freeze_outcome(admission, receipt)
}

pub(super) fn require_freeze_outcome(
    admission: &OriginalQueryAdmission,
    receipt: &SourceAuthorityReceipt,
) -> Result<(), CodecError> {
    if receipt.outcome
        != (SourceOutcome::QueryFrozen {
            admission_sha256: admission.commitment()?,
            admitted_at: admission.admitted_at,
            expires_at: admission.expires_at,
        })
    {
        return Err(CodecError::Inconsistent);
    }
    Ok(())
}

pub(super) fn plan_freeze_query(
    cmd: &SourceAuthorityCommand,
    current: &CurrentQueryFreeze<'_>,
    existing: Option<&SourceAuthorityReceipt>,
    applied_revision: u64,
) -> Result<(Option<OriginalQueryAdmission>, SourceAuthorityReceipt), CodecError> {
    exact_route_clock(
        cmd,
        current.issuer.route,
        current.issuer.effective_at,
        current.activation_version,
    )?;
    let SourceIntent::FreezeQuery(i) = &cmd.intent else {
        return Err(CodecError::Kind);
    };
    current.issuer.require(
        &cmd.route,
        &i.actor.owner,
        &i.actor.issuer_certificate_sha256,
        i.actor.enrollment_revision,
    )?;
    if cmd.operation_id != i.shared_operation_id()? {
        return Err(CodecError::Inconsistent);
    }
    match (current.existing_admission, existing) {
        (Some(old), Some(receipt)) => {
            require_original_freeze(cmd, old, receipt)?;
            return Ok((None, receipt.clone()));
        }
        (None, None) => {}
        _ => return Err(CodecError::Inconsistent),
    }
    if current.issuer.effective_at >= cmd.absolute_deadline {
        return Err(CodecError::Inconsistent);
    }
    let admission = meta_protocol::source::query::plan_freeze(
        i,
        current.session,
        current.issuer.effective_at,
        cmd.absolute_deadline,
    )?;
    let receipt = SourceAuthorityReceipt {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        applied_revision,
        absolute_deadline: cmd.absolute_deadline,
        outcome: SourceOutcome::QueryFrozen {
            admission_sha256: admission.commitment()?,
            admitted_at: admission.admitted_at,
            expires_at: admission.expires_at,
        },
    };
    admission.encode(applied_revision)?;
    receipt.encode(MAX_SOURCE_CELL_BYTES)?;
    Ok((Some(admission), receipt))
}
pub(super) fn plan_attest(
    cmd: &SourceAuthorityCommand,
    current: &CurrentSubjectIssuer<'_>,
    existing_attestation: Option<&SourceSubjectAttestation>,
    existing_receipt: Option<&SourceAuthorityReceipt>,
    applied_revision: u64,
    activation: u64,
) -> Result<(Option<SourceSubjectAttestation>, SourceAuthorityReceipt), CodecError> {
    exact_current(cmd, current.route, current.current_at, activation)?;
    let SourceIntent::AttestSubject(subject) = &cmd.intent else {
        return Err(CodecError::Kind);
    };
    current.require(current.route, subject)?;
    if cmd.operation_id != subject.issuance_operation_id()?
        || cmd.absolute_deadline > subject.expires_at
    {
        return Err(CodecError::Inconsistent);
    }
    let commitment = subject.commitment()?;
    match (existing_attestation, existing_receipt) {
        (Some(old), Some(receipt)) if old == subject => {
            receipt_matches(cmd, receipt)?;
            if receipt.outcome
                != (SourceOutcome::SubjectAttested {
                    attestation_sha256: commitment,
                })
            {
                return Err(CodecError::Inconsistent);
            }
            return Ok((None, receipt.clone()));
        }
        (None, None) => {}
        _ => return Err(CodecError::Inconsistent),
    }
    let receipt = SourceAuthorityReceipt {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        applied_revision,
        absolute_deadline: cmd.absolute_deadline,
        outcome: SourceOutcome::SubjectAttested {
            attestation_sha256: commitment,
        },
    };
    subject.encode(applied_revision)?;
    receipt.encode(MAX_SOURCE_CELL_BYTES)?;
    Ok((Some(subject.clone()), receipt))
}
pub(super) fn plan_revoke(
    cmd: &SourceAuthorityCommand,
    current: &CurrentSourceRevoke<'_>,
    existing: Option<&SourceAuthorityReceipt>,
    applied_revision: u64,
) -> Result<SourceRevokePlan, CodecError> {
    exact_current(
        cmd,
        current.route,
        current.effective_at,
        current.activation_version,
    )?;
    let SourceIntent::RevokeInsertRestrict(i) = &cmd.intent else {
        return Err(CodecError::Kind);
    };
    i.owner.require_query(&cmd.operation_id)?;
    current
        .ddl_owner
        .require(&i.owner, current.route, current.effective_at)?;
    current
        .current_issuer
        .require(current.route, current.subject)?;
    if current.subject.principal != i.actor_principal
        || current.subject.tenant != i.table.tenant
        || current.subject.query_operation_id != cmd.operation_id
        || current.subject.statement_sha256 != i.statement_sha256(&cmd.operation_id)?
        || current.subject.commitment()? != i.subject_attestation_sha256
        || current.target_role.role != i.target_role
    {
        return Err(CodecError::Inconsistent);
    }
    // Original mutation ledger exact actor/intent replay occurs before
    // support grants, unlike deferred source public acceptance.
    if let Some(existing) = existing {
        receipt_matches(cmd, existing)?;
        if !matches!(existing.outcome, SourceOutcome::RevokedInsert { .. }) {
            return Err(CodecError::Kind);
        }
        return Ok(SourceRevokePlan {
            acl_changes: Vec::new(),
            removed_grant_child_cells: Vec::new(),
            receipt: existing.clone(),
        });
    }
    let RevokeAclPlan {
        role,
        removed_grants,
        parent_updates,
    } = current.acl.plan_revoke_insert(
        &i.actor_principal,
        &i.table,
        current.target_role,
        current.selected_children,
        current.selected_parent_children,
    )?;
    let mut acl_changes = vec![AclCell::RoleGrants(role)];
    acl_changes.extend(parent_updates.into_iter().map(AclCell::GrantChildren));
    AclCell::AuthorizationRevision(current.authorization_revision).encode(applied_revision)?;
    // V17 current authority revision is one monotonic logical revision
    // per successful effective mutation (not PostgreSQL statement-trigger
    // invocation count). No-op receipt keeps the original current value.
    let authorization_revision = if removed_grants.is_empty() {
        current.authorization_revision
    } else {
        current
            .authorization_revision
            .checked_add(1)
            .ok_or(CodecError::Bounds)?
    };
    acl_changes.push(AclCell::AuthorizationRevision(authorization_revision));
    for v in &acl_changes {
        v.encode(applied_revision)?;
    }
    // An authorized no-op still has its own durable operation receipt.
    // Keep the original ACL row revisions too: no ACL facts changed.
    if removed_grants.is_empty() {
        acl_changes.clear();
    }
    let receipt = SourceAuthorityReceipt {
        operation_id: cmd.operation_id.clone(),
        intent_sha256: cmd.intent_sha256,
        applied_revision,
        absolute_deadline: cmd.absolute_deadline,
        outcome: SourceOutcome::RevokedInsert {
            removed_count: u32::try_from(removed_grants.len()).map_err(|_| CodecError::Bounds)?,
            authorization_revision,
            recorded_at: current.effective_at,
        },
    };
    receipt.encode(MAX_SOURCE_CELL_BYTES)?;
    Ok(SourceRevokePlan {
        acl_changes,
        removed_grant_child_cells: removed_grants,
        receipt,
    })
}

#[cfg(test)]
pub(super) mod tests;

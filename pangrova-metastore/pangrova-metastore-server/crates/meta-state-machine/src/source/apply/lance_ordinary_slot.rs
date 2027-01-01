// SPDX-License-Identifier: Apache-2.0
//! The admission cut, the sealed dispatch and its original source must agree
//! for every new effect. Late ACK only retains a version on a prior START.
use super::*;
mod finalize;
mod membership;
pub(in crate::source) use finalize::retained_winners;
pub(super) use membership::{accepted_btree_members, accepted_dataset_members, accepted_members, accepted_scalar_members};
use meta_protocol::{
    command::InstantValue,
    source::ordinary::{self, Action, Command, Observation, Phase, Query, Slot},
};

fn get(
    selected: &mut Selected<'_, '_>,
    fingerprint: &[u8; 32],
    index: u32,
) -> io::Result<Option<Box<Slot>>> {
    let key = ordinary::key(selected.generation, fingerprint, index).map_err(err)?;
    match selected.source(key)? {
        Some(SourceCell::LanceOrdinarySlot(v))
            if v.issue.index == index && v.issue.allocation.fingerprint() == *fingerprint =>
        {
            Ok(Some(v))
        }
        None => Ok(None),
        _ => Err(err("foreign ordinary slot")),
    }
}

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    command: &Command,
    target: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<(InstantValue, Option<Box<Slot>>)>> {
    let purpose = if command.custody_only() {
        CoordinatorPurpose::ExistingExecutionRead
    } else {
        CoordinatorPurpose::NewQuery
    };
    let Some(lease) = selected.coordinator_owner_purpose(
        command.certificate,
        command.enrollment,
        &command.actor,
        &command.incarnation,
        target,
        now,
        purpose,
    )?
    else {
        return Ok(None);
    };
    if let Action::Final(v, step) = &command.action {
        return Ok(
            finalize::authorized(selected, v, step, target, now, lease)?.map(|until| (until, None))
        );
    }
    let old = get(selected, &command.fingerprint, command.index)?;
    let issue = match (&command.action, &old) {
        (_, Some(s))
            if s.certificate == command.certificate && s.enrollment == command.enrollment =>
        {
            &s.issue
        }
        (Action::Reserve(i), None) => i.as_ref(),
        _ => return Ok(None),
    };
    if selected.exhausted || !command.matches(issue) {
        return Ok(None);
    }
    let plan = &issue.allocation;
    let seal = plan.original().map_err(err)?;
    let Some(a) = seal.attempt.as_ref() else {
        return Ok(None);
    };
    let Some(owner) = a.execution_owner.as_ref() else {
        return Ok(None);
    };
    if owner.owner_id != command.actor || owner.owner_incarnation != command.incarnation {
        return Ok(None);
    }
    if command.custody_only() {
        if command.apply(old.as_deref()).is_err() {
            return Ok(None);
        }
        return Ok(Some((lease, old)));
    }
    let execution = a.query_or_job_id.clone();
    let Some(until) = super::external_window::dispatch(
        selected,
        seal,
        plan.window(execution.clone()).map_err(err)?,
        plan.fingerprint(),
        target,
        now,
    )?
    else {
        return Ok(None);
    };
    let Some((_, admission, receipt)) =
        read::live_freeze(selected, target, execution.as_bytes(), now)?
    else {
        return Ok(None);
    };
    if admission.origin.maintenance_term().is_some()
        || admission.owner.tenant != plan.source.table.tenant
        || admission.owner.principal != plan.principal
        || admission.query_operation_id != execution.as_bytes()
        || publication::require_freeze_outcome(&admission, &receipt).is_err()
        || !current(selected, plan)?
        || !parent(selected, plan, target, now)?
    {
        return Ok(None);
    }
    Ok(Some((lease.min(until).min(admission.expires_at), old)))
}

pub(in crate::source) fn parent(
    selected: &mut Selected<'_, '_>,
    plan: &ordinary::Allocation,
    route: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<bool> {
    let attempt = plan
        .original()
        .map_err(err)?
        .attempt
        .ok_or_else(|| err("missing ordinary attempt"))?;
    let peer = attempt
        .worker_execution_identity
        .as_ref()
        .ok_or_else(|| err("missing original ordinary worker"))?;
    match stage_import::require_ordinary_parent(
        selected,
        route,
        now,
        &attempt.query_or_job_id,
        &plan.source,
        &plan.principal,
        plan.base_version,
        Some((&peer.admission_domain_id, &peer.incarnation_id)),
    ) {
        Ok(()) => Ok(true),
        Err(PlanError::Storage(e)) => Err(e),
        Err(_) => Ok(false),
    }
}

pub(in crate::source) fn current(
    selected: &mut Selected<'_, '_>,
    plan: &ordinary::Allocation,
) -> io::Result<bool> {
    let source = &plan.source;
    let name = &source.table;
    let Some(acl) = load_acl(selected, &name.tenant, &plan.principal)? else {
        return Ok(false);
    };
    let refs = acl.refs();
    let view = acl.view(&refs);
    if view.require_active(&plan.principal, &name.tenant).is_err()
        || view.require_insert(&plan.principal, name).is_err()
        || !selected.lance_scope(&view, name, &plan.principal, &["INSERT"])?
        || !read::semantic::visible_catalog(selected, &name.tenant, &name.catalog)?
    {
        return Ok(false);
    }
    let g = selected.generation;
    let Some(CatalogCell::Current(catalog)) =
        selected.catalog(catalog::catalog_current_key(g, &name.catalog).map_err(err)?)?
    else {
        return Ok(false);
    };
    if catalog.provider != "lance"
        || catalog.name != name.catalog
        || catalog.incarnation != source.deployment_incarnation
        || catalog.revision != source.deployment_revision
        || catalog
            .require_lance_source(
                name,
                &source.deployment_incarnation,
                source.deployment_revision,
                &source.dataset_uri,
            )
            .is_err()
    {
        return Ok(false);
    }
    let Some(lookup) = super::lance_namespace::binding::select(selected, name, &source.deployment_incarnation)?
        else {return Ok(false)};
    if lookup.logical_source() != *source { return Ok(false); }
    if lookup.revision.is_some() {
        let Some(attempt) = plan.original().map_err(err)?.attempt else {return Ok(false)};
        let Some(AclCell::AuthorizationRevision(revision)) = selected.acl(AclIdentity::AuthorizationRevision)?
            else {return Ok(false)};
        if !lookup.admitted_writer(selected, &attempt.query_or_job_id, &plan.principal)?
            || !lance_declaration::scalar_read::full_select(selected, &plan.principal, revision, source)? {
            return Ok(false);
        }
    }
    let head = lookup.current.head;
    if plan.base_version == 0 {
        use meta_protocol::source::lance::{declaration_key, Slot as DeclarationSlot};
        let key = declaration_key(g, source.table_uuid().map_err(err)?).map_err(err)?;
        let Some(SourceCell::LanceDeclaration(row)) = selected.source(key)? else {
            return Ok(false);
        };
        let DeclarationSlot::Document(d) = *row else {
            return Ok(false);
        };
        if d.event_table() || d.source != head.source
            || d.schema_sha256 != plan.schema
            || d.declaration_sha256 != plan.source_digest
            || head != d.initial()
        {
            return Ok(false);
        }
    }
    if plan.base_version > 0
        && (!accepted_head(selected, &head)?
            || head
                .ordinary
                .as_ref()
                .is_none_or(|root| root.payload_sha256 != plan.source_digest))
    {
        return Ok(false);
    }
    // This is the exact admitted attempt's staging/head check, not a publication
    // grant. Ordinary workers must be able to produce their original isolated
    // candidate even when a rule is active, so the elected write can measure the
    // committed version. All finalization effects except ACK of an already
    // existing custody claim independently require permits_quality_commit.
    if head.head_revision != plan.revision
        || head.version != plan.base_version
        || head.schema_sha256 != plan.schema
        || head.ordinary.as_ref().map(|h| &h.manifest) != plan.manifest.as_ref()
        || head.accepted.is_some()
        || selected.exhausted
    {
        return Ok(false);
    }
    Ok(true)
}

/// A positive version is an exact SDK publication, never merely a nonempty table.
pub(super) fn accepted_head(
    selected: &mut Selected<'_, '_>,
    head: &published::SourceHead,
) -> io::Result<bool> {
    Ok(super::lance_declaration::version::committed_data(selected, head, head.version)?.is_some())
}

fn put(slot: Box<Slot>, g: u64, revision: u64) -> Result<Change, PlanError> {
    Ok(Change::Put(
        slot.key(g).map_err(err)?,
        SourceCell::LanceOrdinarySlot(slot)
            .encode(revision)
            .map_err(err)?,
    ))
}

/// Only the first DATA slot maintains the last reserved ordinal, so appending
/// to a 256-file task never enumerates all previous targets or versions.
fn advance_prefix(
    selected: &mut Selected<'_, '_>,
    slot: &Slot,
    revision: u64,
) -> Result<Option<Change>, PlanError> {
    let seal = slot.issue.allocation.fingerprint();
    let index = slot.issue.index;
    if get(selected, &seal, 0)?.is_some() {
        return Err(PlanError::Denied);
    }
    let Some(mut first) = get(selected, &seal, 1)? else {
        if index == 1 || slot.issue.empty {
            return Ok(None);
        }
        return Err(PlanError::Denied);
    };
    if !slot.owns(&first) || slot.issue.empty || (index > 0 && index != first.tail + 1) {
        return Err(PlanError::Denied);
    }
    let last = get(selected, &seal, first.tail)?.ok_or(PlanError::Denied)?;
    if !slot.owns(&last) || !matches!(last.phase, Phase::Verified(_)) {
        return Err(PlanError::Denied);
    }
    if index == 0 {
        return Ok(None);
    }
    first.tail = index;
    Ok(Some(put(first, selected.generation, revision)?))
}
impl Transition<'_> {
    pub(super) fn lance_ordinary_slot(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &Command,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let Some((_, old)) = authorize(selected, intent, &cmd.route, cmd.observed_at)? else {
            return Err(PlanError::Denied);
        };
        if let Action::Final(v, step) = &intent.action {
            return self.ordinary_publication(selected, v, step, intent.index);
        }
        if !intent.custody_only() {
            let issue = match (&intent.action, &old) {
                (_, Some(slot)) => &slot.issue,
                (Action::Reserve(i), None) => i.as_ref(),
                _ => return Err(PlanError::Denied),
            };
            if !journal::ordinary_owner(
                selected,
                &issue.allocation,
                &cmd.route,
                cmd.observed_at,
                self.provider,
            )? {
                return Err(PlanError::Denied);
            }
        }
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let applied_revision = self.applied.index;
        let next = intent
            .apply(old.as_deref())
            .map_err(|_| PlanError::Denied)?;
        let mut changes = Vec::new();
        if old.is_none() {
            changes.extend(advance_prefix(selected, &next, applied_revision)?);
        }
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        if old.as_deref() != Some(&next) {
            changes.push(put(Box::new(next), selected.generation, applied_revision)?);
        }
        Ok(Mutation {
            changes,
            entered_now: matches!(intent.action, Action::Start),
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision,
                outcome: SourceOutcome::LanceOrdinarySlot(
                    cmd.operation_id
                        .as_slice()
                        .try_into()
                        .map_err(|_| err("invalid ordinary file operation"))?,
                ),
            },
        })
    }
}

/// Pending targets require the full current admission. The original receiver
/// may also confirm an already retained version after the task expires.
#[allow(clippy::too_many_arguments)]
pub fn read_lance_ordinary_slot(
    view: &ReadView<'_>,
    generation: u64,
    applied: meta_protocol::storage::PersistedLogId,
    target: &MetaScopeRoute,
    query: &Query,
    transport: &meta_protocol::source::transport::SourceTransportActor,
    now: meta_protocol::command::InstantValue,
    membership: meta_protocol::storage::PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<Observation>> {
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let Some(original) = get(&mut selected, &query.fingerprint, query.index)? else {
        return Ok(None);
    };
    let action = match original.phase {
        Phase::Reserved | Phase::Started => Action::Start,
        Phase::Acknowledged(v) | Phase::Verified(v) => Action::Acknowledge(v),
    };
    let request = Command {
        certificate: transport.certificate_sha256,
        enrollment: transport.enrollment_revision,
        actor: query.actor.clone(),
        incarnation: query.incarnation.clone(),
        fingerprint: query.fingerprint,
        index: query.index,
        template_sha256: query.template_sha256,
        action,
    };
    let Some((valid_through, Some(slot))) = authorize(&mut selected, &request, target, now)? else {
        return Ok(None);
    };
    let data = if query.include_data {
        let Some(data) = verified_data(&mut selected, &slot)? else {
            return Ok(None);
        };
        data
    } else {
        Vec::new()
    };
    Ok(Some(Observation {
        data,
        valid_through,
        reservation: slot.issue.id().map_err(err)?,
        phase: slot.phase,
    }))
}

/// A verified transaction closes the original contiguous prefix. Never infer
/// the number of closed objects from the allocation's maximum file count.
pub(super) fn verified_data(
    selected: &mut Selected<'_, '_>,
    transaction: &Slot,
) -> io::Result<Option<Vec<meta_protocol::object::ImmutableObjectRef>>> {
    if transaction.issue.index != 0 || !matches!(transaction.phase, Phase::Verified(_)) {
        return Ok(None);
    }
    let seal = transaction.issue.allocation.fingerprint();
    let first = get(selected, &seal, 1)?;
    if transaction.issue.empty {
        return Ok((first.is_none() && !selected.exhausted).then(Vec::new));
    }
    let Some(first) = first else { return Ok(None) };
    let last = first.tail;
    if last == 0 || last > transaction.issue.allocation.files {
        return Ok(None);
    }
    let mut data = Vec::new();
    let mut current = first;
    for i in 1..=last {
        if !transaction.owns(&current) || current.issue.index != i {
            return Ok(None);
        }
        let Phase::Verified(version) = &current.phase else {
            return Ok(None);
        };
        data.push(version.clone());
        if i < last {
            let Some(next) = get(selected, &seal, i + 1)? else {
                return Ok(None);
            };
            current = next;
        }
    }
    if last < transaction.issue.allocation.files && get(selected, &seal, last + 1)?.is_some() {
        return Ok(None);
    }
    Ok((!selected.exhausted).then_some(data))
}

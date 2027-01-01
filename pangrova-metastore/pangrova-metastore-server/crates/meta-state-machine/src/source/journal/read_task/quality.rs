// SPDX-License-Identifier: Apache-2.0
//! Observe a single pinned input for a RUN. A successful observation grants
//! neither execution authority nor a read of any object. In particular, a borrowed
//! anchor never satisfies the independent table-free worker admission contract.
use super::*;
use meta_protocol::{
    execution::tenant::{QualityChild, QuerySlot},
    managed::iceberg::{IcebergInputRequest, IcebergReadPurpose},
};

pub(in crate::source) fn quality_expiry(
    selected: &mut Selected<'_, '_>,
    context: &IcebergInputContext<'_>,
    request: &IcebergInputRequest,
) -> io::Result<Option<InstantValue>> {
    let IcebergReadPurpose::Quality {
        parent,
        child_execution_id,
        child_token,
        acceptance_sha256,
        rule_id,
        rule_revision,
        write_commit_fingerprint,
    } = &request.purpose
    else {
        return Ok(None);
    };
    let write = if let Some(fingerprint) = write_commit_fingerprint {
        let (Some(uuid), Some(snapshot)) = (request.table_uuid, &request.snapshot) else { return Ok(None); };
        Some(WriteSourceQualityCut {
            target: meta_protocol::source::quality::QualityTarget {
                tenant: request.tenant.clone(), catalog: request.catalog.clone(),
                catalog_incarnation: request.catalog_incarnation.clone(), schema: request.schema.clone(),
                table: request.table.clone(), table_uuid: uuid,
            },
            authorization_revision: request.authorization_revision,
            catalog_revision: request.catalog_revision, head_revision: snapshot.head_revision,
            parent: parent.clone(), acceptance: *acceptance_sha256, fingerprint: *fingerprint,
            rule_id: *rule_id, rule_revision: *rule_revision, rule_principal: request.principal.clone(),
        })
    } else { None };
    original_child_expiry(selected, context, &OriginalQualityChild {
        parent, child_execution_id, child_token: *child_token, acceptance: *acceptance_sha256,
        tenant: &request.tenant, principal: &request.principal, authorization_revision: request.authorization_revision,
        rule_id: *rule_id, rule_revision: *rule_revision, write,
    })
}

/// The original borrowed child may consume only the existing quality parent's
/// live single tenant charge. Format-specific physical proof is separate.
pub(in crate::source) struct OriginalQualityChild<'a> {
    pub parent: &'a published::DdlExecutionOwner,
    pub child_execution_id: &'a str,
    pub child_token: i64,
    pub acceptance: [u8; 32],
    pub tenant: &'a str,
    pub principal: &'a str,
    pub authorization_revision: u64,
    pub rule_id: u64,
    pub rule_revision: u64,
    pub write: Option<WriteSourceQualityCut>,
}

pub(in crate::source) fn original_child_expiry(
    selected: &mut Selected<'_, '_>,
    context: &IcebergInputContext<'_>,
    cut: &OriginalQualityChild<'_>,
) -> io::Result<Option<InstantValue>> {
    let parent = cut.parent;
    let now = context.now;
    if context.transport.certificate_sha256 != parent.coordinator_certificate_sha256
        || context.transport.enrollment_revision != parent.coordinator_enrollment_revision
    {
        return Ok(None);
    }
    let Some(owner) = selected.ddl_owner(parent, context.source_route, now)? else {
        return Ok(None);
    };
    if !live_work(&owner.anchor, cut.tenant, now) {
        return Ok(None);
    }
    let route = &owner.execution_route;
    let Some(floor) = selected_floor_deadline(selected, route, now, selected.applied)? else {
        return Ok(None);
    };
    let Some(child) = borrowed(selected, &owner.anchor, cut.child_execution_id, cut.child_token, now)? else {
        return Ok(None);
    };
    if let Some(write) = &cut.write {
        if write.parent != *parent || write.acceptance != cut.acceptance
            || write.target.tenant != cut.tenant || write.authorization_revision != cut.authorization_revision
            || write.rule_id != cut.rule_id || write.rule_revision != cut.rule_revision
            || write.rule_principal != cut.principal {
            return Ok(None);
        }
        let deadline = floor.min(child.anchor.expires_at);
        return Ok(write_source_expiry(selected, context.source_route, now, context.provider, write)?
            .map(|until| until.min(deadline)).filter(|until| *until > now));
    }
    let subject = sql::SqlOwner { tenant: cut.tenant.to_owned(), principal: cut.principal.to_owned() };
    let Some(admission) = current_admission(selected, route, &parent.execution_id, &subject, now, context.provider)? else {
        return Ok(None);
    };
    let until = match admission.origin {
        QueryOrigin::ScheduledQuality { .. } | QueryOrigin::ScheduledCdc(_) => return Ok(None),
        QueryOrigin::ScheduledRun(run) => {
            if run.rule_id != cut.rule_id || run.rule_revision != cut.rule_revision
                || run.authorization_revision != cut.authorization_revision {
                return Ok(None);
            }
            let Some(until) = selected.scheduled_run_until(run, &admission.owner, Some(parent), now)? else {
                return Ok(None);
            };
            until.min(floor)
        }
        _ => floor,
    };
    if !permits_active_statement(selected, parent, cut.acceptance, &admission, now, context.provider)? {
        return Ok(None);
    }
    let expiry = owner_expiry(&owner, Some(&admission)).min(child.anchor.expires_at).min(until);
    Ok((!selected.exhausted && expiry > now).then_some(expiry))
}

pub(super) fn live_work(parent: &AnchorState, tenant: &str, now: InstantValue) -> bool {
    let grant = &parent.anchor;
    !parent.retired
        && parent.recovery_drain_state == 0
        && parent.quality_parent.is_none()
        && parent.query_tenant.as_deref() == Some(tenant)
        && grant.acquired_at <= now
        && grant.expires_at > now
        && parent.coordinator_work.as_ref().is_some_and(|work| {
            !work.exited
                && work.token == grant.fencing_token
                && work.incarnation_id == grant.owner_incarnation
        })
}

/// Borrowing preserves the parent's single charge. The reverse binding is created
/// once. A renewal changes the anchor revision without moving either tenant row.
pub(super) fn borrowed(
    selected: &mut Selected<'_, '_>,
    parent: &AnchorState,
    execution: &str,
    token: i64,
    now: InstantValue,
) -> io::Result<Option<AnchorState>> {
    let g = selected.generation;
    let grant = &parent.anchor;
    let Some((revision, child)) = selected.execution_anchor(execution, |a| {
        a.owner_id == grant.owner_id
            && a.owner_incarnation == grant.owner_incarnation
            && a.fencing_token == token
    })?
    else {
        return Ok(None);
    };
    let Some(binding) = QualityChild::for_anchor(&child) else {
        return Ok(None);
    };
    let Some(slot) = QuerySlot::for_anchor(parent) else {
        return Ok(None);
    };
    if child.retired
        || child.recovery_drain_state != 0
        || child.coordinator_work.is_some()
        || child.anchor.acquired_at > now
        || child.anchor.expires_at <= now
        || binding.parent_execution_id != grant.execution_id
        || binding.parent_fencing_token != grant.fencing_token
        || binding.tenant_id != slot.tenant_id
    {
        return Ok(None);
    }
    let Some(raw) = selected.get_family(Family::Auxiliary, binding.key(g).map_err(err)?)? else {
        return Ok(None);
    };
    let (acquired, reverse) = QualityChild::decode(&raw).map_err(err)?;
    if acquired > revision || reverse != binding {
        return Ok(None);
    }
    let Some(raw) = selected.get_family(Family::Auxiliary, slot.key(g).map_err(err)?)? else {
        return Ok(None);
    };
    let (charged, actual) = QuerySlot::decode(&raw).map_err(err)?;
    if charged >= acquired || actual != slot {
        return Ok(None);
    }
    let duplicate = QuerySlot {
        tenant_id: slot.tenant_id,
        execution_id: execution.to_owned(),
    };
    if selected
        .get_family(Family::Auxiliary, duplicate.key(g).map_err(err)?)?
        .is_some()
        || selected.exhausted
    {
        return Ok(None);
    }
    Ok(Some(child))
}

#[cfg(test)]
mod tests;

/// A writer can borrow only the current rule owner's exact input. The signed
/// foreground writer and the rule owner are separate subjects in this check.
pub(super) fn write_expiry(
    selected: &mut Selected<'_, '_>,
    request: &IcebergInputRequest,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<InstantValue>> {
    use meta_protocol::source::quality::QualityTarget;
    let IcebergReadPurpose::Quality {
        parent,
        acceptance_sha256,
        rule_id,
        rule_revision,
        write_commit_fingerprint: Some(fp),
        ..
    } = &request.purpose
    else {
        return Ok(None);
    };
    let (Some(table_uuid), Some(snapshot)) = (request.table_uuid, &request.snapshot) else {
        return Ok(None);
    };
    let target = QualityTarget {
        tenant: request.tenant.clone(), catalog: request.catalog.clone(),
        catalog_incarnation: request.catalog_incarnation.clone(), schema: request.schema.clone(),
        table: request.table.clone(), table_uuid,
    };
    write_source_expiry(selected, route, now, provider, &WriteSourceQualityCut {
        target, authorization_revision: request.authorization_revision,
        catalog_revision: request.catalog_revision, head_revision: snapshot.head_revision,
        parent: parent.clone(), acceptance: *acceptance_sha256,
        fingerprint: *fp, rule_id: *rule_id, rule_revision: *rule_revision,
        rule_principal: request.principal.clone(),
    })
}

/// Native-format-independent original writer proof. This binds the exact
/// rule owner's child to the writer's existing committed parent and roster;
/// it does not itself grant a physical read or authorize a new writer.
pub(in crate::source) struct WriteSourceQualityCut {
    pub target: meta_protocol::source::quality::QualityTarget,
    pub authorization_revision: u64,
    pub catalog_revision: u64,
    pub head_revision: u64,
    pub parent: published::DdlExecutionOwner,
    pub acceptance: [u8; 32],
    pub fingerprint: [u8; 32],
    pub rule_id: u64,
    pub rule_revision: u64,
    pub rule_principal: String,
}

pub(in crate::source) fn write_source_expiry(
    selected: &mut Selected<'_, '_>,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
    cut: &WriteSourceQualityCut,
) -> io::Result<Option<InstantValue>> {
    use meta_protocol::source::quality::{QualityScope, WriteQualityQuery};
    let Some(subject) = selected.subject(cut.parent.execution_id.as_bytes())? else { return Ok(None) };
    let query = WriteQualityQuery {
        scope: QualityScope {
            target: cut.target.clone(), principal: subject.principal,
            authorization_revision: cut.authorization_revision,
            catalog_revision: cut.catalog_revision,
        },
        owner: cut.parent.clone(), acceptance_sha256: cut.acceptance,
        expected_head_revision: cut.head_revision, commit_fingerprint: cut.fingerprint,
    };
    let Some(page) = selected.write_quality_rules(route, &query, now, provider)? else {
        return Ok(None);
    };
    Ok((page.rule_revision == cut.rule_revision
        && page.rows.iter().any(|rule| rule.owner.rule_id == cut.rule_id && rule.principal == cut.rule_principal))
        .then_some(page.valid_through))
}

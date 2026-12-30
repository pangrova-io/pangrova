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
    let now = context.now;
    if context.transport.certificate_sha256 != parent.coordinator_certificate_sha256
        || context.transport.enrollment_revision != parent.coordinator_enrollment_revision
    {
        return Ok(None);
    }
    let Some(owner) = selected.ddl_owner(parent, context.source_route, now)? else {
        return Ok(None);
    };
    if !live_work(&owner.anchor, &request.tenant, now) {
        return Ok(None);
    }
    let route = &owner.execution_route;
    let Some(floor) = selected_floor_deadline(selected, route, now, selected.applied)? else {
        return Ok(None);
    };
    let Some(child) = borrowed(
        selected,
        &owner.anchor,
        child_execution_id,
        *child_token,
        now,
    )?
    else {
        return Ok(None);
    };
    if write_commit_fingerprint.is_some() {
        let deadline = floor.min(child.anchor.expires_at);
        return Ok(write_expiry(
            selected,
            request,
            context.source_route,
            now,
            context.provider,
        )?
        .map(|until| until.min(deadline))
        .filter(|until| *until > now));
    }
    let subject = sql::SqlOwner {
        tenant: request.tenant.clone(),
        principal: request.principal.clone(),
    };
    let Some(admission) = current_admission(
        selected,
        route,
        &parent.execution_id,
        &subject,
        now,
        context.provider,
    )?
    else {
        return Ok(None);
    };
    let until = match admission.origin {
        QueryOrigin::ScheduledQuality { .. } | QueryOrigin::ScheduledCdc(_) => return Ok(None),
        QueryOrigin::ScheduledRun(run) => {
            if run.rule_id != *rule_id
                || run.rule_revision != *rule_revision
                || run.authorization_revision != request.authorization_revision
            {
                return Ok(None);
            }
            let Some(until) =
                selected.scheduled_run_until(run, &admission.owner, Some(parent), now)?
            else {
                return Ok(None);
            };
            until.min(floor)
        }
        _ => floor,
    };
    if !permits_active_statement(
        selected,
        parent,
        *acceptance_sha256,
        &admission,
        now,
        context.provider,
    )? {
        return Ok(None);
    }
    let expiry = owner_expiry(&owner, Some(&admission))
        .min(child.anchor.expires_at)
        .min(until);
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
    use meta_protocol::source::quality::{QualityScope, QualityTarget, WriteQualityQuery};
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
    let Some(subject) = selected.subject(parent.execution_id.as_bytes())? else {
        return Ok(None);
    };
    let query = WriteQualityQuery {
        scope: QualityScope {
            target: QualityTarget {
                tenant: request.tenant.clone(),
                catalog: request.catalog.clone(),
                catalog_incarnation: request.catalog_incarnation.clone(),
                schema: request.schema.clone(),
                table: request.table.clone(),
                table_uuid,
            },
            principal: subject.principal,
            authorization_revision: request.authorization_revision,
            catalog_revision: request.catalog_revision,
        },
        owner: parent.clone(),
        acceptance_sha256: *acceptance_sha256,
        expected_head_revision: snapshot.head_revision,
        commit_fingerprint: *fp,
    };
    let Some(page) = selected.write_quality_rules(route, &query, now, provider)? else {
        return Ok(None);
    };
    Ok((page.rule_revision == *rule_revision
        && page
            .rows
            .iter()
            .any(|rule| rule.owner.rule_id == *rule_id && rule.principal == request.principal))
    .then_some(page.valid_through))
}

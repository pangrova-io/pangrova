// SPDX-License-Identifier: Apache-2.0
//! Internal timer reconciliation. The maintenance holder may observe liveness,
//! never execute from this result. SQL reads still use the principal's own index.
use super::*;
use crate::source::quality::binding_with_acl;
use meta_protocol::{
    command::InstantValue,
    managed::iceberg::{table_uuid_key, IcebergIdentity},
    root::directory::EXECUTION_OWNER_SCOPE,
    source::{quality::*, transport::SourceTransportActor},
    storage::{PersistedLogId, PersistedStoredMembership},
};

pub fn read_scheduled_quality_rules(
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    target: &MetaScopeRoute,
    query: &QualityScheduleQuery,
    transport: &SourceTransportActor,
    now: InstantValue,
    membership: PersistedStoredMembership,
    limits: crate::ApplyLimits,
) -> io::Result<Option<QualityScheduleRead>> {
    if query.validate().is_err()
        || applied.index == 0
        || applied.index > i64::MAX as u64
        || query.through.is_some_and(|end| end > applied.index)
    {
        return Ok(None);
    }
    let mut selected = Selected::at_prior(view, generation, applied, membership, limits);
    let Some(valid_through) = active_holder(&mut selected, target, query, transport, now)? else {
        return Ok(None);
    };
    let Some(AclCell::AuthorizationRevision(authorization_revision)) =
        selected.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(None);
    };
    // IDs are CREATE log indexes. A later CREATE can never fall behind this horizon.
    let mut result = QualityScheduleRead {
        horizon: query.through.unwrap_or(applied.index),
        last_visited: 0,
        observed_ids: vec![],
        rows: vec![],
        authorization_revision,
        valid_through,
    };
    if query.through.is_some() && !page(&mut selected, query, &mut result)? {
        return Ok(None);
    }
    Ok((!selected.exhausted).then_some(result))
}

fn active_holder(
    selected: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    query: &QualityScheduleQuery,
    transport: &SourceTransportActor,
    now: InstantValue,
) -> io::Result<Option<InstantValue>> {
    let holder = &query.holder;
    let Some(ready) = reader_deadline(selected, target, transport, now, Some(&holder.identity))?
    else {
        return Ok(None);
    };
    maintenance_deadline(selected, target, holder, query.epoch, ready, now)
}

fn maintenance_deadline(
    selected: &mut Selected<'_, '_>,
    target: &MetaScopeRoute,
    holder: &coordinator::CoordinatorFence,
    epoch: i64,
    ready: InstantValue,
    now: InstantValue,
) -> io::Result<Option<InstantValue>> {
    let Some((execution, _)) = selected.active_route(EXECUTION_OWNER_SCOPE)? else {
        return Ok(None);
    };
    if execution.group_id != target.group_id
        || execution.cluster_incarnation != target.cluster_incarnation
    {
        return Ok(None);
    }
    let key = coordinator::member_key(selected.generation, &holder.identity.coordinator_id)
        .map_err(err)?;
    let Some(raw) = selected.get(key)? else {
        return Ok(None);
    };
    let (rev, current) = CoordinatorMembershipCell::decode(&raw).map_err(err)?;
    prior(rev, selected.previous)?;
    if &current.member.fence != holder {
        return Ok(None);
    }
    Ok(journal::maintenance_until(selected, holder, epoch, now)?.map(|until| ready.min(until)))
}

pub(super) fn page(
    selected: &mut Selected<'_, '_>,
    query: &QualityScheduleQuery,
    result: &mut QualityScheduleRead,
) -> io::Result<bool> {
    let g = selected.generation;
    let prefix = quality_rules_prefix(g).map_err(err)?;
    let after = (query.after != 0)
        .then(|| quality_rule_key(g, query.after))
        .transpose()
        .map_err(err)?;
    let end = quality_rule_key(g, result.horizon).map_err(err)?;
    let limit = query.limit as usize;
    let mut incomplete = false;
    let complete = selected.table_interval::<QualityCell>(
        &prefix,
        after.as_deref(),
        Some(&end),
        limit,
        |selected, page| {
            for (rev, cell) in page.rows {
                let QualityCell::Rule(rule) = cell else {
                    return Err(err("unexpected quality schedule record"));
                };
                let id = rule.owner.rule_id;
                if rev != id || id <= result.last_visited.max(query.after) || id > result.horizon {
                    return Err(err("quality schedule key escaped its interval"));
                }
                let Some(rule) = selected.quality_rule(id)? else {
                    incomplete = true;
                    break;
                };
                result.observed_ids.push(id);
                result.last_visited = id;
                match candidate(selected, rule)? {
                    Candidate::Inactive => {}
                    Candidate::Current(row) => result.rows.push(*row),
                    Candidate::Incomplete => {
                        incomplete = true;
                        break;
                    }
                }
            }
            Ok(())
        },
    )?;
    if incomplete || selected.exhausted || !complete && result.observed_ids.len() != limit {
        return Ok(false);
    }
    if result.observed_ids.len() < limit {
        result.last_visited = result.horizon;
    }
    Ok(true)
}

enum Candidate {
    Inactive,
    Incomplete,
    Current(Box<QualityScheduledRule>),
}

fn candidate(selected: &mut Selected<'_, '_>, rule: Box<QualityRule>) -> io::Result<Candidate> {
    let owner = &rule.owner;
    if rule.definition.schedule.is_none()
        || !active_tenant_member(selected, &owner.tenant, &rule.principal)?
    {
        return Ok(Candidate::Inactive);
    }
    // An incomplete grant roster is not authoritative absence. Keep the cursor
    // and timers unchanged until this entire interval can be reconciled.
    let Some(acl) = load_acl(selected, &owner.tenant, &rule.principal)? else {
        return Ok(Candidate::Incomplete);
    };
    let key = table_uuid_key(selected.generation, owner.table_uuid).map_err(err)?;
    let Some((_, SourceCell::IcebergUuid(identity))) = selected.table_cell(key)? else {
        return Ok(Candidate::Incomplete);
    };
    let IcebergIdentity::Current { binding, .. } = identity.as_ref() else {
        return Ok(Candidate::Inactive);
    };
    let target = QualityTarget {
        tenant: binding.tenant.clone(),
        catalog: binding.catalog.clone(),
        catalog_incarnation: binding.catalog_incarnation.clone(),
        schema: binding.namespace.clone(),
        table: binding.table.clone(),
        table_uuid: owner.table_uuid,
    };
    if !owner.matches(&target) {
        return Err(err("quality schedule UUID changed deployment"));
    }
    let Some(table) = binding_with_acl(selected, &target, &rule.principal, false, &acl)? else {
        return Ok(Candidate::Inactive);
    };
    if owner.catalog_revision > table.catalog_revision
        || owner.root_sha256 != table.root_sha256
        || selected.quality_revision(&target)? < owner.rule_id
    {
        return Ok(Candidate::Incomplete);
    }
    Ok(Candidate::Current(Box::new(QualityScheduledRule {
        target,
        catalog_revision: table.catalog_revision,
        rule: *rule,
    })))
}

// Same view as timer discovery. A timer, or even a prior successful freeze,
// never authorizes a new query, input, dispatch or result after a takeover.
impl Selected<'_, '_> {
    pub(in crate::source) fn scheduled_run_until(
        &mut self,
        run: meta_protocol::source::query::ScheduledRun,
        owner: &sql::SqlOwner,
        process: Option<&published::DdlExecutionOwner>,
        now: InstantValue,
    ) -> io::Result<Option<InstantValue>> {
        Ok(self
            .scheduled_run_selection(run, owner, process, now)?
            .map(|(until, _)| until))
    }

    pub(in crate::source) fn scheduled_run_selection(
        &mut self,
        run: meta_protocol::source::query::ScheduledRun,
        owner: &sql::SqlOwner,
        process: Option<&published::DdlExecutionOwner>,
        now: InstantValue,
    ) -> io::Result<Option<(InstantValue, QualityTarget)>> {
        use meta_protocol::execution::owner;
        let g = self.generation;
        let Some(raw) = self.get(
            meta_protocol::execution::owner::LeadershipPurpose::MaintenanceControl
                .key(g)
                .map_err(err)?,
        )?
        else {
            return Ok(None);
        };
        let (revision, term) = owner::LeadershipTerm::decode_slot(
            &raw,
            meta_protocol::execution::owner::LeadershipPurpose::MaintenanceControl,
        )
        .map_err(err)?;
        prior(revision, self.previous)?;
        let Some(term) = term else {
            return Ok(None);
        };
        let holder = &term.holder;
        let id = &holder.identity;
        if run.occurrence() > now
            || !term.held_by(holder, run.epoch, now)
            || holder.generation != run.holder_generation
            || holder.token != run.holder_token
            || process.is_some_and(|p| {
                p.owner_id != id.coordinator_id || p.owner_incarnation != id.incarnation
            })
        {
            return Ok(None);
        }
        let Some(raw) = self.get(coordinator::member_key(g, &id.coordinator_id).map_err(err)?)?
        else {
            return Ok(None);
        };
        let (revision, current) = CoordinatorMembershipCell::decode(&raw).map_err(err)?;
        prior(revision, self.previous)?;
        if current.member.fence != *holder
            || current.member.lifecycle != coordinator::CoordinatorLifecycle::Ready
            || current.member.expires_at <= now
            || self.acl(AclIdentity::AuthorizationRevision)?
                != Some(AclCell::AuthorizationRevision(run.authorization_revision))
        {
            return Ok(None);
        }
        let Some(until) = journal::maintenance_until(self, holder, run.epoch, now)? else {
            return Ok(None);
        };
        let Some(rule) = self.quality_rule(run.rule_id)? else {
            return Ok(None);
        };
        if rule.owner.tenant != owner.tenant
            || rule.principal != owner.principal
            || rule.created_at > run.occurrence()
        {
            return Ok(None);
        }
        let Candidate::Current(row) = candidate(self, rule)? else {
            return Ok(None);
        };
        Ok(
            (self.quality_revision(&row.target)? == run.rule_revision && !self.exhausted)
                .then_some((until.min(current.member.expires_at), row.target)),
        )
    }
}

// Only the process currently authorized to discover this schedule can report.
// A tombstone or an inactive binding never selects or discloses a journal row.
impl Selected<'_, '_> {
    pub(in crate::source) fn quality_audit(
        &mut self,
        target: &MetaScopeRoute,
        transport: &SourceTransportActor,
        intent: &QualityAuditIntent,
        now: InstantValue,
        provider: &rustls::crypto::CryptoProvider,
    ) -> io::Result<Option<(InstantValue, QualityAuditOutcome)>> {
        if now.validate_micros().is_err()
            || intent.scheduled_epoch_second > now.epoch_second
            || intent.certificate_sha256 != transport.certificate_sha256
            || intent.enrollment_revision != transport.enrollment_revision
        {
            return Ok(None);
        }
        // The mutation gate owns source clock and recovery floor comparisons.
        // Share the same process lease and maintenance checks with discovery.
        let identity = &intent.holder.identity;
        let Some(ready) = self.coordinator_lease(
            intent.certificate_sha256,
            Some((
                intent.enrollment_revision,
                identity.coordinator_id.as_str(),
                identity.incarnation.as_str(),
            )),
            target,
            now,
            CoordinatorPurpose::NewQuery,
        )?
        else {
            return Ok(None);
        };
        let Some(mut until) =
            maintenance_deadline(self, target, &intent.holder, intent.epoch, ready, now)?
        else {
            return Ok(None);
        };
        let id = intent.rule_id;
        let occurrence = InstantValue {
            epoch_second: intent.scheduled_epoch_second,
            nano: 0,
        };
        let evidence = if let Some(rule) = self.quality_rule(id)? {
            if rule.owner.tenant != intent.tenant
                || rule.owner.table_uuid != intent.table_uuid
                || rule.definition.schedule.is_none()
                || rule.created_at > occurrence
            {
                return Ok(None);
            }
            match candidate(self, rule)? {
                Candidate::Incomplete => return Ok(None),
                Candidate::Inactive => (QualityObservation::Inactive, id),
                Candidate::Current(row) => {
                    let Some((observed, revision, end)) = journal::quality_observation(
                        self,
                        intent,
                        &row.rule.principal,
                        now,
                        provider,
                    )?
                    else {
                        return Ok(None);
                    };
                    if let Some(expiry) = end {
                        until = until.min(expiry);
                    }
                    (observed, revision)
                }
            }
        } else {
            let Some((revision, QualityCell::Retired(owner))) =
                self.table_cell(quality_retired_key(self.generation, id).map_err(err)?)?
            else {
                return Ok(None);
            };
            if owner.tenant != intent.tenant
                || owner.table_uuid != intent.table_uuid
                || owner.rule_id != id
            {
                return Ok(None);
            }
            (QualityObservation::Retired, revision)
        };
        if self.exhausted || until <= now || evidence.1 < id {
            return Ok(None);
        }
        Ok(Some((
            until,
            QualityAuditOutcome {
                occurrence_sha256: intent.occurrence(),
                epoch: intent.epoch,
                rule_id: id,
                scheduled_epoch_second: intent.scheduled_epoch_second,
                report: intent.report,
                observed: evidence.0,
                evidence_revision: evidence.1,
                observed_at: now,
            },
        )))
    }
}

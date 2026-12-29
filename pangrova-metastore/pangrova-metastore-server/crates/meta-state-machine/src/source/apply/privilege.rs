// SPDX-License-Identifier: Apache-2.0
//! Validate the accepted statement and current actor on the same view that
//! publishes the role delta, lineage, authorization revision and owner receipt.
use super::*;
use crate::source::read::{membership_lookup, MembershipLookup};
use meta_protocol::{
    command::InstantValue,
    source::acl::{privilege::*, Delegations, GrantChildren, OriginalGrant, Override},
};
mod graph;
use graph::Graph;

fn conflict() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Conflict)
}
fn capacity() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Capacity)
}

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &PrivilegeIntent,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(SourceAuthorization, u64)>> {
    let query = intent.owner.execution_id.as_bytes();
    let Some(subject) = selected.subject(query)? else {
        return Ok(None);
    };
    if subject.principal != intent.actor.principal
        || subject.tenant != intent.actor.tenant
        || subject.query_operation_id != query
        || intent.statement_sha256().ok() != Some(subject.statement_sha256)
        || !matches!(membership_lookup(selected,&subject.principal)?,MembershipLookup::Unique(m) if m.tenant==subject.tenant)
        || !active_tenant_member(selected, &subject.tenant, &subject.principal)?
    {
        return Ok(None);
    }
    let Some(AclCell::AuthorizationRevision(current)) =
        selected.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(None);
    };
    let auth = statement::authorize(
        selected,
        &intent.owner,
        intent.acceptance_sha256,
        subject,
        current,
        route,
        now,
        provider,
    )?;
    Ok(auth.map(|auth| (auth, current)))
}

fn put(g: u64, revision: u64, v: AclCell) -> Result<Change, PlanError> {
    Ok(Change::Put(
        v.identity().key(g).map_err(err)?,
        v.encode(revision).map_err(|_| capacity())?,
    ))
}

impl Transition<'_> {
    pub(super) fn privilege(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &PrivilegeIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let Some((_, current)) =
            authorize(selected, intent, &cmd.route, cmd.observed_at, self.provider)?
        else {
            return Err(PlanError::Denied);
        };
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        if current != intent.authorization_revision {
            return Err(conflict());
        }
        let applied = self.applied.index;
        let mut changes = Vec::new();
        let actor = &intent.actor;
        let request = match &intent.action {
            PrivilegeAction::Change(_) => &intent.owner.execution_id,
            PrivilegeAction::Inspect(id) => id,
        };
        let original = selected.acl(AclIdentity::PrivilegeRecord(
            actor.tenant.clone(),
            actor.principal.clone(),
            request.clone(),
        ))?;
        if selected.exhausted {
            return Err(capacity());
        }
        let result = match &intent.action {
            PrivilegeAction::Inspect(_) => match original {
                Some(AclCell::PrivilegeRecord { record, .. })
                    if record.authorization_revision <= current =>
                {
                    Some(record)
                }
                None => None,
                _ => return Err(PlanError::Denied),
            },
            PrivilegeAction::Change(change) => {
                if original.is_some() {
                    return Err(conflict());
                }
                let acl = load_acl(selected, &actor.tenant, &actor.principal)?
                    .ok_or(PlanError::Denied)?;
                let refs = acl.refs();
                let view = acl.view(&refs);
                let parents = change
                    .support(&view, &actor.principal, &actor.tenant)
                    .ok_or(PlanError::Denied)?;
                let mut graph = Graph::new(selected, &actor.tenant, applied);
                let changed = match change.operation {
                    Operation::Grant { option } => {
                        graph.grant(change, &actor.principal, &parents, option, cmd.observed_at)?
                    }
                    Operation::Revoke {
                        option_only,
                        cascade,
                    } => graph.revoke(
                        change,
                        &actor.principal,
                        change.owned(&view),
                        option_only,
                        cascade,
                    )?,
                };
                let next = current
                    .checked_add(u64::from(changed > 0))
                    .filter(|v| *v <= i64::MAX as u64)
                    .ok_or_else(capacity)?;
                if changed > 0 {
                    graph.publish(&mut changes)?;
                    changes.push(put(
                        selected.generation,
                        applied,
                        AclCell::AuthorizationRevision(next),
                    )?);
                }
                if selected.exhausted {
                    return Err(capacity());
                }
                let record = PrivilegeRecord {
                    authorization_revision: next,
                    changed,
                    recorded_at: cmd.observed_at,
                };
                changes.push(put(
                    selected.generation,
                    applied,
                    AclCell::PrivilegeRecord {
                        tenant: actor.tenant.clone(),
                        principal: actor.principal.clone(),
                        request: request.clone(),
                        record: record.clone(),
                    },
                )?);
                Some(record)
            }
        };
        Ok(Mutation {
            changes,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: applied,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::Privilege(PrivilegeOutcome(result)),
            },
            entered_now: false,
        })
    }
}

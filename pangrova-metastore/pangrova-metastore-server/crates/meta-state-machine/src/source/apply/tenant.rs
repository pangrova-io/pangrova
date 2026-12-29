// SPDX-License-Identifier: Apache-2.0
//! Membership is checked and changed in the same selected ACL generation.
//! A replay still requires current administrative authority, but an old
//! authorization revision may never authorize a fresh write.
use super::*;
use crate::source::read::{membership_lookup, MembershipLookup};
use meta_protocol::{
    command::InstantValue,
    source::tenant::{MembershipAction, MembershipIntent, MembershipOutcome},
};

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &MembershipIntent,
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
    {
        return Ok(None);
    }
    let Some(AclCell::AuthorizationRevision(current)) =
        selected.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(None);
    };
    let Some(AclCell::Tenant(tenant)) =
        selected.acl(AclIdentity::Tenant(subject.tenant.clone()))?
    else {
        return Ok(None);
    };
    if !tenant.active
        || !matches!(membership_lookup(selected, &subject.principal)?,
        MembershipLookup::Unique(admin) if admin.tenant == subject.tenant && matches!(admin.role.as_str(), "OWNER" | "ADMIN"))
    {
        return Ok(None);
    }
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

impl Transition<'_> {
    pub(super) fn tenant_membership(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &MembershipIntent,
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
            return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
        }
        let changes = plan(selected, intent, self.applied.index)?;
        let changed = !changes.is_empty();
        Ok(Mutation {
            changes,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: self.applied.index,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::TenantMembership(MembershipOutcome {
                    changed,
                    authorization_revision: current + u64::from(changed),
                }),
            },
            entered_now: false,
        })
    }
}

fn plan(
    selected: &mut Selected<'_, '_>,
    intent: &MembershipIntent,
    applied: u64,
) -> Result<Vec<Change>, PlanError> {
    let tenant = &intent.actor.tenant;
    let target = &intent.principal;
    let member = membership_lookup(selected, target)?;
    if selected.exhausted {
        return Err(PlanError::Denied);
    }
    let action = intent.action;
    match member {
        MembershipLookup::Ambiguous => return Err(PlanError::Denied),
        MembershipLookup::Unique(m) => {
            if &m.tenant != tenant {
                return Err(PlanError::Denied);
            }
            if action == MembershipAction::Grant {
                return Ok(Vec::new());
            }
            // No administrator, including the last owner, can be removed here.
            if m.role != "MEMBER" {
                return Err(PlanError::Denied);
            }
        }
        MembershipLookup::Absent if action == MembershipAction::Revoke => return Ok(Vec::new()),
        MembershipLookup::Absent => {}
    }
    let next = intent
        .authorization_revision
        .checked_add(1)
        .filter(|v| *v <= i64::MAX as u64)
        .ok_or(PlanError::Rejected(SourceAuthorityRejection::Capacity))?;
    let generation = selected.generation;
    let put = |cell: AclCell| -> Result<Change, PlanError> {
        Ok(Change::Put(
            cell.identity().key(generation).map_err(err)?,
            cell.encode(applied).map_err(err)?,
        ))
    };
    let mut changes = vec![put(AclCell::AuthorizationRevision(next))?];
    let id = AclIdentity::Membership(tenant.clone(), target.clone());
    match action {
        MembershipAction::Revoke => changes.push(Change::Delete(id.key(generation).map_err(err)?)),
        MembershipAction::Grant => {
            if selected.acl(id)?.is_some() {
                return Err(PlanError::Denied);
            }
            // A new principal has an explicit empty roster. Existing role
            // assignments belong to the authorization domain and are not edited.
            if selected
                .acl(AclIdentity::DirectRoles(target.clone()))?
                .is_none()
            {
                changes.push(put(AclCell::DirectRoles(DirectRoleAssignments {
                    principal: target.clone(),
                    roles: Vec::new(),
                }))?);
            }
            if selected.exhausted {
                return Err(PlanError::Denied);
            }
            changes.push(put(AclCell::Membership(TenantMembership {
                tenant: tenant.clone(),
                principal: target.clone(),
                role: "MEMBER".into(),
            }))?);
        }
    }
    Ok(changes)
}

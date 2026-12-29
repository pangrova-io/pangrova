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
                let mut acl = load_acl(selected, &actor.tenant, &actor.principal)?
                    .ok_or(PlanError::Denied)?;
                let external =
                    selected.external_grant(&actor.tenant, change, &intent.owner.execution_id)?;
                if let Some(identity) = external {
                    for role in &mut acl.grants {
                        let local = selected.acl(AclIdentity::Delegations(
                            actor.tenant.clone(),
                            role.role.clone(),
                        ))?;
                        if selected.exhausted {
                            return Err(capacity());
                        }
                        let row = match local {
                            Some(AclCell::Delegations(row)) => Some(row),
                            None => None,
                            _ => return Err(PlanError::Denied),
                        };
                        retain_registration_parents(role, row.as_ref(), identity);
                    }
                }
                let refs = acl.refs();
                let view = acl.view(&refs);
                let parents = change
                    .support(&view, &actor.principal, &actor.tenant)
                    .ok_or(PlanError::Denied)?;
                let mut graph = Graph::new(selected, &actor.tenant, applied);
                let changed = match change.operation {
                    Operation::Grant { option } => graph.grant(
                        change,
                        &actor.principal,
                        &parents,
                        option,
                        cmd.observed_at,
                        external,
                    )?,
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

impl Selected<'_, '_> {
    /// Only a current, exact table GRANT can open the signed external observation.
    /// The name must have still referred to this registration when SQL was admitted.
    fn external_grant(
        &mut self,
        tenant: &str,
        change: &PrivilegeChange,
        query: &str,
    ) -> Result<Option<([u8; 16], [u8; 32])>, PlanError> {
        use meta_protocol::source::{
            acl::TableIdentity,
            external::{Cell, Target},
        };
        if !matches!(change.operation, Operation::Grant { .. })
            || change.object_type != "TABLE"
            || !change
                .privileges
                .iter()
                .any(|p| matches!(p.as_str(), "SELECT" | "ALL"))
        {
            return Ok(None);
        }
        let key = catalog::catalog_current_key(self.generation, &change.catalog).map_err(err)?;
        let Some(CatalogCell::Current(catalog)) = self.catalog(key)? else {
            return Ok(None);
        };
        if catalog.provider != "lance" {
            return Ok(None);
        }
        let target = Target {
            table: TableIdentity {
                tenant: tenant.into(),
                catalog: change.catalog.clone(),
                schema: change.schema.clone().ok_or(PlanError::Denied)?,
                table: change.object.clone().ok_or(PlanError::Denied)?,
            },
            incarnation: catalog.incarnation.clone(),
            revision: catalog.revision,
        };
        let key = target.binding(self.generation).map_err(err)?;
        let Some((revision, SourceCell::External(cell))) = self.table_cell::<SourceCell>(key)?
        else {
            return Ok(None);
        };
        let Cell::Binding(current, id) = *cell else {
            return Err(PlanError::Denied);
        };
        let (admitted, _) = self
            .admission_record(query.as_bytes())?
            .ok_or(PlanError::Denied)?;
        if current != target || revision >= admitted {
            return Err(conflict());
        }
        let original = crate::source::external::bound(self, &id, &target, revision)?;
        if catalog
            .require_lance_source(
                &target.table,
                &target.incarnation,
                target.revision,
                &original.snapshot.dataset_uri,
            )
            .is_err()
        {
            return Err(PlanError::Denied);
        }
        Ok(Some((id, original.digest().map_err(err)?)))
    }
}

/// Restrict table-level delegation before picking the oldest eligible parent.
/// Catalog and schema authority continue to cover new registrations in their scope.
fn retain_registration_parents(
    role: &mut RoleGrants,
    local: Option<&Delegations>,
    identity: ([u8; 16], [u8; 32]),
) {
    role.grants.retain(|grant| {
        grant.object_type != "TABLE"
            || local.and_then(|row| row.external_reads.get(&grant.id)) == Some(&identity)
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registration_parents_preserve_scope_and_require_the_exact_external_original() {
        let mut local = Delegations::new("tenant", "reader");
        let current = ([1; 16], [2; 32]);
        local.external_reads.insert(2, ([3; 16], current.1));
        local.external_reads.insert(3, (current.0, [4; 32]));
        local.external_reads.insert(4, current);
        let make = |id, kind: &str| OriginalGrant {
            id,
            privilege: "SELECT".into(),
            object_type: kind.into(),
            catalog: Some("lake".into()),
            schema: (kind != "CATALOG").then(|| "raw".into()),
            table: (kind == "TABLE").then(|| "events".into()),
            column: None,
            with_grant_option: true,
            cascade_revoke: false,
            granted_by: Some("owner".into()),
            granted_at: InstantValue {
                epoch_second: 1,
                nano: 0,
            },
            parent_grant_id: None,
        };
        let mut role = RoleGrants {
            role: "reader".into(),
            grants: vec![
                make(1, "TABLE"),
                make(2, "TABLE"),
                make(3, "TABLE"),
                make(4, "TABLE"),
                make(5, "SCHEMA"),
                make(6, "CATALOG"),
            ],
        };
        let ids = |r: &RoleGrants| r.grants.iter().map(|g| g.id).collect::<Vec<_>>();
        retain_registration_parents(&mut role, Some(&local), current);
        assert_eq!(ids(&role), [4, 5, 6]);
        retain_registration_parents(&mut role, None, current);
        assert_eq!(ids(&role), [5, 6]);
    }
}

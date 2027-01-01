// SPDX-License-Identifier: Apache-2.0
//! Bind each unpublished schema transition to its own authenticated original DDL.
pub(in crate::source) mod retirement;
use super::*;
use crate::source::table::LogicalRow;
use meta_protocol::{
    command::InstantValue,
    managed::format::{ManagedFormat, NativeNameIndex, PaimonReferenceRevision},
    source::paimon::{AddColumnIntent, CreateIntent, PaimonCell, PaimonDeclaration},
};

struct DeclarationRow(Vec<SourceCell>);
impl LogicalRow for DeclarationRow {
    type Cell = SourceCell;
    fn records(&self) -> Vec<Self::Cell> {
        self.0.clone()
    }
}
/// One conditional row image for the native seed and all of its name/UUID/root reservations.
fn registration_row(declaration: &PaimonDeclaration, schema: &[u8], reference: PaimonReferenceRevision)
    -> io::Result<DeclarationRow> {
    let mut cells = vec![
        PaimonCell::Declaration(Box::new(declaration.clone())),
        PaimonCell::Schema(Box::new(declaration.clone()), schema.to_vec(), reference),
    ];
    cells.extend(NativeNameIndex::for_head(&declaration.identity(), ManagedFormat::Paimon)
        .map_err(err)?.into_iter().map(PaimonCell::Reservation));
    Ok(DeclarationRow(cells.into_iter().map(|cell| SourceCell::Paimon(Box::new(cell))).collect()))
}

/// Spend the destination's own signed read slots with its first binding. A
/// rename never copies the old name's grants or resets a previously claimed slot.
fn claim_read_slots(
    selected: &mut Selected<'_, '_>,
    d: &PaimonDeclaration,
    name: &meta_protocol::source::acl::TableIdentity,
    revision: u64,
    changes: &mut Vec<Change>,
) -> Result<(), PlanError> {
    // Even a different first occupant consumes this signed slot. Reusing the
    // name or changing the schema must not move an old raw read permission.
    use meta_protocol::source::acl::{AclCell, AclIdentity};
    let id = AclIdentity::PaimonRead(name.clone(), d.incarnation.clone());
    if let Some(AclCell::PaimonRead(mut policy)) = selected.acl(id.clone())? {
        if policy.claimed.is_none() {
            policy.claimed = Some((d.uuid, d.schema_sha256));
            changes.push(Change::Put(
                id.key(selected.generation).map_err(err)?,
                AclCell::PaimonRead(policy).encode(revision).map_err(err)?,
            ));
        }
    }
    // The same first-occupant claim binds every signed restricted policy for
    // this exact table/incarnation, so a later table can never inherit one.
    let Some(restricted) = selected.claimable_paimon_restricted_reads(name, &d.incarnation)? else {
        return Err(PlanError::Denied);
    };
    for (restricted_id, mut policy) in restricted {
        if policy.claimed.is_none() {
            policy.claimed = Some((d.uuid, d.schema_sha256));
            changes.push(Change::Put(
                restricted_id.key(selected.generation).map_err(err)?,
                AclCell::PaimonRestrictedRead(Box::new(policy))
                    .encode(revision)
                    .map_err(err)?,
            ));
        }
    }
    if selected.exhausted {
        return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
    }
    Ok(())
}

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &CreateIntent,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(SourceAuthorization, u64)>> {
    let d = &intent.declaration;
    let input = statement::TableIntent::Create(intent);
    let Some((auth, current, descriptor)) =
        statement::admit_table(selected, input, route, now, provider)?
    else {
        return Ok(None);
    };
    if descriptor.deployment_use == meta_protocol::source::catalog::DeploymentUse::PrivateRetainedMetadata {
        if private_enrollment(selected, intent, &descriptor, current)?.is_none() { return Ok(None); }
    } else if d.identity().require_catalog_projection(ManagedFormat::Paimon, &descriptor).is_err() {
        return Ok(None);
    }
    Ok(Some((auth, current)))
}

/// Valid only after the original foreground DDL issuer, current CREATE privilege and live query journal passed.
fn private_enrollment(selected: &mut Selected<'_, '_>, intent: &CreateIntent,
    descriptor: &meta_protocol::source::catalog::CatalogDescriptor, revision: u64)
    -> io::Result<Option<meta_protocol::source::acl::PrivatePaimonEnrollment>> {
    use meta_protocol::source::{acl::{AclCell, AclIdentity}, catalog::{catalog_revision_key, CatalogCell},
        query::QueryOrigin};
    let d = &intent.declaration;
    let history = catalog_revision_key(selected.generation, &descriptor.name, &descriptor.incarnation,
            descriptor.revision).map_err(err)?;
    let Some(CatalogCell::Revision(historical)) = selected.catalog(history)? else { return Ok(None); };
    if d.identity().require_private_paimon_projection(descriptor, &historical).is_err() { return Ok(None); }
    let id = AclIdentity::PrivatePaimon(d.table.clone(), d.incarnation.clone());
    let Some(AclCell::PrivatePaimon(slot)) = selected.acl(id)? else { return Ok(None); };
    let Some(accepted) = selected.admission(intent.owner.execution_id.as_bytes())? else { return Ok(None); };
    let Some(AclCell::DirectRoles(roles)) = selected.acl(AclIdentity::DirectRoles(intent.actor.principal.clone()))? else { return Ok(None); };
    if !matches!(accepted.origin, QueryOrigin::Ordinary | QueryOrigin::Session { .. })
        || accepted.owner != intent.actor || accepted.query_operation_id != intent.owner.execution_id.as_bytes()
        || slot.table != d.table || slot.incarnation != d.incarnation || slot.catalog_revision != d.catalog_revision
        || slot.principal != intent.actor.principal || slot.authorization_revision != revision
        || slot.roles != roles.roles || roles.principal != slot.principal
        || accepted.raw_request_fingerprint != slot.raw_request || slot.schema_fingerprint != d.fingerprint
        || slot.claimed.is_some_and(|actual| actual != (d.uuid, d.schema_sha256, intent.acceptance_sha256))
        || selected.exhausted
    { return Ok(None); }
    Ok(Some(*slot))
}

pub(in crate::source) fn authorize_add(
    selected: &mut Selected<'_, '_>,
    intent: &AddColumnIntent,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(SourceAuthorization, bool)>> {
    let Some((auth, current, descriptor)) = statement::admit_table(
        selected,
        statement::TableIntent::Add(intent),
        route,
        now,
        provider,
    )?
    else {
        return Ok(None);
    };
    let Some(previous) =
        crate::source::table::declaration::resolve(selected, &descriptor, &intent.table, current)?
    else {
        return Ok(None);
    };
    if intent
        .evolution
        .require_parent(&previous.declaration)
        .is_err()
    {
        return Ok(None);
    }
    Ok(Some((
        auth,
        current == intent.authorization_revision
            && previous.schema_id == 0
            && crate::source::table::declaration::unpublished(
                selected,
                &previous.declaration.uuid,
            )?,
    )))
}

impl Transition<'_> {
    pub(super) fn paimon_add_column(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &AddColumnIntent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let Some((_, may_apply)) =
            authorize_add(selected, intent, &cmd.route, cmd.observed_at, self.provider)?
        else {
            return Err(PlanError::Denied);
        };
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        if !may_apply {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict));
        }
        let row = DeclarationRow(vec![SourceCell::PaimonEvolution(Box::new(
            intent.evolution.clone(),
        ))]);
        let changes = selected
            .plan_row(None, Some(&row), self.applied.index)?
            .ok_or(PlanError::Rejected(SourceAuthorityRejection::Conflict))?;
        Ok(Mutation {
            changes,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: self.applied.index,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::PaimonAddColumn(
                    intent.evolution.commitment().map_err(err)?,
                ),
            },
            entered_now: false,
        })
    }

    pub(super) fn paimon_create(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &CreateIntent,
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
        let d = &intent.declaration;
        // Issue exactly once, after replay selection. The sequence and schema are in the same apply batch.
        let (domain, reference) = self
            .format_domain
            .issue_paimon_reference()
            .map_err(|_| PlanError::Rejected(SourceAuthorityRejection::Capacity))?;
        self.format_domain = domain;
        let row = registration_row(d, &intent.schema_json, reference)?;
        let mut changes = selected
            .plan_row(None, Some(&row), self.applied.index)?
            .ok_or(PlanError::Rejected(SourceAuthorityRejection::Conflict))?;
        // Spend the private operator slot with the original declaration, not after native I/O or on descriptor lookup.
        let catalog_key = meta_protocol::source::catalog::catalog_current_key(selected.generation, &d.table.catalog).map_err(err)?;
        let Some(meta_protocol::source::catalog::CatalogCell::Current(descriptor)) = selected.catalog(catalog_key)? else {
            return Err(PlanError::Denied);
        };
        if descriptor.deployment_use == meta_protocol::source::catalog::DeploymentUse::PrivateRetainedMetadata {
            let Some(mut policy) = private_enrollment(selected, intent, &descriptor, current)? else { return Err(PlanError::Denied); };
            if policy.claimed.is_some() { return Err(PlanError::Rejected(SourceAuthorityRejection::Conflict)); }
            let id = meta_protocol::source::acl::AclIdentity::PrivatePaimon(d.table.clone(), d.incarnation.clone());
            policy.claimed = Some((d.uuid, d.schema_sha256, intent.acceptance_sha256));
            changes.push(Change::Put(id.key(selected.generation).map_err(err)?,
                    meta_protocol::source::acl::AclCell::PrivatePaimon(Box::new(policy)).encode(self.applied.index).map_err(err)?));
        }
        claim_read_slots(selected, d, &d.table, self.applied.index, &mut changes)?;
        Ok(Mutation {
            changes,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: self.applied.index,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::PaimonCreate(d.commitment().map_err(err)?),
            },
            entered_now: false,
        })
    }
}

#[cfg(test)]
mod registration_tests;

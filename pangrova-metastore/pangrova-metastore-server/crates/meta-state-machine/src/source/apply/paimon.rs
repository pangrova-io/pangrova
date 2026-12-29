// SPDX-License-Identifier: Apache-2.0
//! Bind each unpublished schema transition to its own authenticated original DDL.
use super::*;
use crate::source::table::LogicalRow;
use meta_protocol::{
    command::InstantValue,
    managed::format::{ManagedFormat, NativeNameIndex},
    source::{
        catalog::{catalog_current_key, CatalogCell},
        paimon::{AddColumnIntent, CreateIntent, PaimonCell},
    },
};

struct DeclarationRow(Vec<SourceCell>);
impl LogicalRow for DeclarationRow {
    type Cell = SourceCell;
    fn records(&self) -> Vec<Self::Cell> {
        self.0.clone()
    }
}
pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &CreateIntent,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(SourceAuthorization, u64)>> {
    let d = &intent.declaration;
    let input = Admission::Create(intent);
    let Some((auth, current, descriptor)) = admission(selected, input, route, now, provider)?
    else {
        return Ok(None);
    };
    if d.identity()
        .require_catalog_projection(ManagedFormat::Paimon, &descriptor)
        .is_err()
    {
        return Ok(None);
    }
    Ok(Some((auth, current)))
}

pub(in crate::source) fn authorize_add(
    selected: &mut Selected<'_, '_>,
    intent: &AddColumnIntent,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(SourceAuthorization, bool)>> {
    let Some((auth, current, descriptor)) =
        admission(selected, Admission::Add(intent), route, now, provider)?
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
        current == intent.authorization_revision && previous.schema_id == 0,
    )))
}

enum Admission<'a> {
    Create(&'a CreateIntent),
    Add(&'a AddColumnIntent),
}

fn admission(
    selected: &mut Selected<'_, '_>,
    intent: Admission<'_>,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<
    Option<(
        SourceAuthorization,
        u64,
        meta_protocol::source::catalog::CatalogDescriptor,
    )>,
> {
    let (table, owner, actor, acceptance, digest, privilege) = match intent {
        Admission::Create(i) => (
            &i.declaration.table,
            &i.owner,
            &i.actor,
            i.acceptance_sha256,
            i.statement_sha256().ok(),
            "CREATE_TABLE",
        ),
        Admission::Add(i) => (
            &i.table,
            &i.owner,
            &i.actor,
            i.acceptance_sha256,
            i.statement_sha256().ok(),
            "ALTER",
        ),
    };
    if table.schema == meta_protocol::managed::iceberg::VisibleNames::RESERVED
        || meta_protocol::managed::iceberg::VisibleNames::reserved_table(&table.table)
    {
        return Ok(None);
    }
    let query = owner.execution_id.as_bytes();
    let Some(subject) = selected.subject(query)? else {
        return Ok(None);
    };
    if subject.principal != actor.principal
        || subject.tenant != actor.tenant
        || subject.query_operation_id != query
        || digest != Some(subject.statement_sha256)
    {
        return Ok(None);
    }
    let Some(AclCell::AuthorizationRevision(current)) =
        selected.acl(AclIdentity::AuthorizationRevision)?
    else {
        return Ok(None);
    };
    let Some(CatalogCell::Current(descriptor)) =
        selected.catalog(catalog_current_key(selected.generation, &table.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(acl) = load_acl(selected, &subject.tenant, &subject.principal)? else {
        return Ok(None);
    };
    let refs = acl.refs();
    let view = acl.view(&refs);
    let Ok(privileges) = view.scope_privileges(&subject.principal, &subject.tenant) else {
        return Ok(None);
    };
    if !iceberg::covers_tables(&privileges, &table.catalog, Some(&table.schema), privilege) {
        return Ok(None);
    }
    let auth = statement::authorize(
        selected, owner, acceptance, subject, current, route, now, provider,
    )?;
    Ok(auth.map(|auth| (auth, current, descriptor)))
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
        let mut cells = vec![
            PaimonCell::Declaration(Box::new(d.clone())),
            PaimonCell::Schema(Box::new(d.clone()), intent.schema_json.clone(), reference),
        ];
        let indexes =
            NativeNameIndex::for_head(&d.identity(), ManagedFormat::Paimon).map_err(err)?;
        cells.extend(indexes.into_iter().map(PaimonCell::Reservation));
        let row = DeclarationRow(
            cells
                .into_iter()
                .map(|c| SourceCell::Paimon(Box::new(c)))
                .collect(),
        );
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
                outcome: SourceOutcome::PaimonCreate(d.commitment().map_err(err)?),
            },
            entered_now: false,
        })
    }
}

// SPDX-License-Identifier: Apache-2.0
//! Bind only a new schema-zero declaration to the authenticated original DDL.
use super::*;
use crate::source::table::LogicalRow;
use meta_protocol::{
    command::InstantValue,
    managed::format::{ManagedFormat, NativeNameIndex},
    source::{
        catalog::{catalog_current_key, CatalogCell},
        paimon::{CreateIntent, PaimonCell},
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
    let d = &intent.declaration;
    let table = &d.table;
    let Some(CatalogCell::Current(descriptor)) =
        selected.catalog(catalog_current_key(selected.generation, &table.catalog).map_err(err)?)?
    else {
        return Ok(None);
    };
    if d.identity()
        .require_catalog_projection(ManagedFormat::Paimon, &descriptor)
        .is_err()
    {
        return Ok(None);
    }
    let Some(acl) = load_acl(selected, &subject.tenant, &subject.principal)? else {
        return Ok(None);
    };
    let refs = acl.refs();
    let view = acl.view(&refs);
    let Ok(privileges) = view.scope_privileges(&subject.principal, &subject.tenant) else {
        return Ok(None);
    };
    if !iceberg::covers_tables(
        &privileges,
        &table.catalog,
        Some(&table.schema),
        "CREATE_TABLE",
    ) {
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
        let mut cells = vec![
            PaimonCell::Declaration(Box::new(d.clone())),
            PaimonCell::Schema(Box::new(d.clone()), intent.schema_json.clone()),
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

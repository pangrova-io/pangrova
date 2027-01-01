// SPDX-License-Identifier: Apache-2.0
//! Unbind an exact never-published incarnation. Neither a provider DELETE
//! nor a transfer of the original reservations is part of this operation.
use super::*;
use crate::source::table::declaration;
use meta_protocol::source::{catalog::CatalogDescriptor, paimon::retirement::DropEmpty};

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    intent: &DropEmpty,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(SourceAuthorization, CatalogDescriptor)>> {
    let Some((auth, current, descriptor)) = statement::admit_table(
        selected,
        statement::TableIntent::DropEmpty(intent),
        route,
        now,
        provider,
    )?
    else {
        return Ok(None);
    };
    if current != intent.authorization_revision
        || !declaration::drop_scope(&descriptor, &intent.table.tenant)
        || descriptor.incarnation != intent.incarnation
        || descriptor.revision != intent.catalog_revision
        || descriptor.name != intent.table.catalog
    {
        return Ok(None);
    }
    // Replays are authorized against the original request, including after
    // retirement. Only a fresh mutation is allowed to select the current name.
    Ok(Some((auth, descriptor)))
}

fn conflict() -> PlanError {
    PlanError::Rejected(SourceAuthorityRejection::Conflict)
}

impl Transition<'_> {
    pub(in crate::source::apply) fn paimon_drop_empty(
        &mut self,
        selected: &mut Selected<'_, '_>,
        intent: &DropEmpty,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let (_, catalog) = authorize(selected, intent, &cmd.route, cmd.observed_at, self.provider)?
            .ok_or(PlanError::Denied)?;
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let current = declaration::resolve(
            selected,
            &catalog,
            &intent.table,
            intent.authorization_revision,
        )?
        .ok_or_else(conflict)?;
        if current.declaration.uuid != intent.uuid
            || current.declaration_sha256 != intent.declaration_sha256
            || current.schema_revision != intent.schema_revision
            || !declaration::unpublished(selected, &intent.uuid)?
        {
            return Err(conflict());
        }
        // resolve selected the schema, optional evolution and both original
        // reservation keys. Compare all of them and the absent publication at commit.
        let name = PaimonCell::Declaration(current.declaration.clone());
        let retired = PaimonCell::Retired(current.declaration, current.schema_revision);
        let row = |cell| DeclarationRow(vec![SourceCell::Paimon(Box::new(cell))]);
        let changes = selected
            .plan_row(Some(&row(name)), Some(&row(retired)), self.applied.index)?
            .ok_or_else(conflict)?;
        Ok(Mutation {
            changes,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                applied_revision: self.applied.index,
                absolute_deadline: cmd.absolute_deadline,
                outcome: SourceOutcome::PaimonDropEmpty(intent.statement_sha256().map_err(err)?),
            },
            entered_now: false,
        })
    }
}

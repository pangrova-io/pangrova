// SPDX-License-Identifier: Apache-2.0
//! Unbind an exact empty or published incarnation. Neither a provider DELETE
//! nor a transfer of the original reservations is part of this operation.
use super::*;
use crate::source::table::declaration;
use meta_protocol::source::{
    catalog::CatalogDescriptor,
    paimon::retirement::{DropEmpty, DropPublished},
};

#[derive(Clone, Copy)]
pub(in crate::source) enum Retirement<'a> {
    Empty(&'a DropEmpty),
    Published(&'a DropPublished),
}

impl<'a> Retirement<'a> {
    fn target(self) -> &'a DropEmpty {
        match self {
            Self::Empty(i) => i,
            Self::Published(i) => &i.target,
        }
    }
}

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    request: Retirement<'_>,
    route: &MetaScopeRoute,
    now: InstantValue,
    provider: &rustls::crypto::CryptoProvider,
) -> io::Result<Option<(SourceAuthorization, CatalogDescriptor)>> {
    let Some((auth, current, descriptor)) = statement::admit_table(
        selected,
        match request {
            Retirement::Empty(i) => statement::TableIntent::DropEmpty(i),
            Retirement::Published(i) => statement::TableIntent::DropPublished(i),
        },
        route,
        now,
        provider,
    )?
    else {
        return Ok(None);
    };
    let intent = request.target();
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
    pub(in crate::source::apply) fn paimon_retire(
        &mut self,
        selected: &mut Selected<'_, '_>,
        request: Retirement<'_>,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let (_, catalog) = authorize(selected, request, &cmd.route, cmd.observed_at, self.provider)?
            .ok_or(PlanError::Denied)?;
        if let Some(replay) = self.admit_ddl(selected)? {
            return Ok(replay);
        }
        let intent = request.target();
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
        {
            return Err(conflict());
        }
        // The selected schema, reservations, pointer and accepted version are compared at
        // commit. Only the live name and the permanent retirement marker change.
        let name = PaimonCell::Declaration(current.declaration.clone());
        let (retired, outcome) = match request {
            Retirement::Empty(i) => {
                if !declaration::unpublished(selected, &intent.uuid)? {
                    return Err(conflict());
                }
                (
                    PaimonCell::Retired(current.declaration, current.schema_revision),
                    SourceOutcome::PaimonDropEmpty(i.statement_sha256().map_err(err)?),
                )
            }
            Retirement::Published(i) => {
                let head = declaration::drop_head(selected, &current)?.ok_or_else(conflict)?;
                if head != i.head || head.applied >= self.applied.index {
                    return Err(conflict());
                }
                (
                    PaimonCell::RetiredPublished(current.declaration, current.schema_revision, head),
                    SourceOutcome::PaimonDropPublished(i.statement_sha256().map_err(err)?),
                )
            }
        };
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
                outcome,
            },
            entered_now: false,
        })
    }
}

// SPDX-License-Identifier: Apache-2.0
//! Unbind an exact empty or published incarnation. Neither a provider DELETE
//! nor a transfer of the original reservations is part of this operation.
use super::*;
use crate::source::table::declaration;
use meta_protocol::source::{
    catalog::CatalogDescriptor,
    paimon::retirement::{DropEmpty, DropPublished, Rename},
};

#[derive(Clone, Copy)]
pub(in crate::source) enum Retirement<'a> {
    Empty(&'a DropEmpty),
    Published(&'a DropPublished),
    Rename(&'a Rename),
}

impl<'a> Retirement<'a> {
    fn target(self) -> &'a DropEmpty {
        match self {
            Self::Empty(i) => i,
            Self::Published(i) => &i.target,
            Self::Rename(i) => &i.target,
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
            Retirement::Rename(i) => statement::TableIntent::Rename(i),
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
            || current.ddl_digest().map_err(err)? != intent.declaration_sha256
            || current.schema_revision != intent.schema_revision
        {
            return Err(conflict());
        }
        let d = &current.declaration;
        let before = match current.binding_revision {
            None => vec![PaimonCell::Declaration(d.clone())],
            Some(_) => vec![
                PaimonCell::Binding(d.clone(), intent.table.clone()),
                PaimonCell::CurrentName(d.clone(), intent.table.clone()),
            ],
        };
        let mut claims = Vec::new();
        let (after, outcome) = match request {
            Retirement::Rename(i) => {
                match &i.head {
                    None if declaration::unpublished(selected, &intent.uuid)? => {}
                    Some(expected) if expected.applied < self.applied.index
                        && declaration::drop_head(selected, &current)?.as_ref() == Some(expected) => {}
                    _ => return Err(conflict()),
                }
                // Rebinding must never rewrite a schema, native root, old grant or accepted head.
                // A retained name proves history only. It cannot authorize a present-day lookup.
                let to = &i.destination;
                let mut rows = vec![
                    PaimonCell::Binding(d.clone(), to.clone()),
                    PaimonCell::CurrentName(d.clone(), to.clone()),
                ];
                if to != &d.table {
                    let historical = PaimonCell::HistoricalName(d.clone(), to.clone());
                    let key = historical.key(selected.generation).map_err(err)?;
                    match selected.table_cell::<SourceCell>(key)? {
                        Some((at, SourceCell::Paimon(cell)))
                            if at < self.applied.index && *cell == historical => {}
                        None if !selected.exhausted => {
                            claim_read_slots(selected, d, to, self.applied.index, &mut claims)?;
                            rows.push(historical);
                        }
                        _ => return Err(conflict()),
                    }
                }
                (rows, SourceOutcome::PaimonRename(i.statement_sha256().map_err(err)?))
            }
            Retirement::Empty(i) => {
                if !declaration::unpublished(selected, &intent.uuid)? {
                    return Err(conflict());
                }
                (
                    vec![PaimonCell::Retired(current.declaration, current.schema_revision)],
                    SourceOutcome::PaimonDropEmpty(i.statement_sha256().map_err(err)?),
                )
            }
            Retirement::Published(i) => {
                let head = declaration::drop_head(selected, &current)?.ok_or_else(conflict)?;
                if head != i.head || head.applied >= self.applied.index {
                    return Err(conflict());
                }
                (
                    vec![PaimonCell::RetiredPublished(current.declaration, current.schema_revision, head)],
                    SourceOutcome::PaimonDropPublished(i.statement_sha256().map_err(err)?),
                )
            }
        };
        let row = |cells: Vec<PaimonCell>| DeclarationRow(cells.into_iter().map(|cell| SourceCell::Paimon(Box::new(cell))).collect());
        let mut changes = selected
            .plan_row(Some(&row(before)), Some(&row(after)), self.applied.index)?
            .ok_or_else(conflict)?;
        changes.extend(claims);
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

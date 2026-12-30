// SPDX-License-Identifier: Apache-2.0
//! Resolve source and builder in the transaction that publishes the immutable generation.
use super::*;
use meta_protocol::{
    command::InstantValue,
    coordinator::CoordinatorPurpose,
    managed::iceberg::{IcebergInputRequest, IcebergReadPurpose},
    source::indexing::{
        self,
        build::Build,
        publication::{self, Intent, Published},
    },
};

pub(in crate::source) fn authorize(
    selected: &mut Selected<'_, '_>,
    i: &Intent,
    route: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<(SourceAuthorization, Box<Build>)>> {
    let o = &i.owner;
    let Some(until) = selected.coordinator_owner_purpose(
        o.certificate,
        o.enrollment,
        &o.coordinator,
        &o.incarnation,
        route,
        now,
        CoordinatorPurpose::NewQuery,
    )?
    else {
        return Ok(None);
    };
    let g = selected.generation;
    let Some(SourceCell::IndexBuild(b)) = selected.source(i.id.key(g).map_err(err)?)? else {
        return Ok(None);
    };
    if !i.matches(&b) {
        return Ok(None);
    }
    let t = &b.target;
    let Some(binding) = crate::source::table::identity::binding(selected, t, &b.principal, true)?
    else {
        return Ok(None);
    };
    if binding.root_sha256 != b.root || binding.catalog_revision != i.catalog_revision {
        return Ok(None);
    }
    let Some(SourceCell::Index(d)) = selected.source(indexing::key(g, t).map_err(err)?)? else {
        return Ok(None);
    };
    if d.target != *t
        || !b.matches(&d)
        || d.revision != i.directory_revision
        || !d.rows.iter().any(|r| {
            !r.identity.dropped
                && r.identity.index_id == i.id.index
                && r.identity.generation == i.id.generation
                && r.updated == i.expected
                && r.updated <= now
        })
    {
        return Ok(None);
    }
    let request = IcebergInputRequest {
        tenant: t.tenant.clone(),
        principal: b.principal.clone(),
        authorization_revision: i.authorization_revision,
        catalog: t.catalog.clone(),
        catalog_incarnation: t.catalog_incarnation.clone(),
        catalog_revision: i.catalog_revision,
        schema: t.schema.clone(),
        table: t.table.clone(),
        table_uuid: Some(t.table_uuid),
        snapshot: Some(i.snapshot.clone()),
        purpose: IcebergReadPurpose::Select,
    };
    if request.validate().is_err() {
        return Ok(None);
    }
    let Some(input) =
        crate::source::read::select_iceberg_input(selected, &request, now, until, false)?
    else {
        return Ok(None);
    };
    if input.snapshot != i.snapshot
        || !i.matches_table(&input.table)
        || input.table.column_tags.requires_mask()
        || input.policy.row_filter.is_some()
        || b.definition.columns.iter().any(|name| {
            !input
                .policy
                .columns
                .iter()
                .any(|c| c.name == *name && c.readable && c.mask.is_none())
        })
    {
        return Ok(None);
    }
    Ok((!selected.exhausted).then_some((
        SourceAuthorization {
            expires_at: Some(until.min(input.valid_through)),
        },
        b,
    )))
}

impl Transition<'_> {
    pub(super) fn index_publication(
        &mut self,
        selected: &mut Selected<'_, '_>,
        i: &Intent,
    ) -> Result<Mutation, PlanError> {
        let cmd = self.cmd;
        let conflict = || PlanError::Rejected(SourceAuthorityRejection::Conflict);
        let Some((_, build)) = authorize(selected, i, &cmd.route, cmd.observed_at)? else {
            return Err(PlanError::Denied);
        };
        if let Some(old) = self.admit_ddl(selected)? {
            return Ok(old);
        }
        let g = selected.generation;
        let Some((v, _)) = selected.table_cell::<SourceCell>(i.id.key(g).map_err(err)?)? else {
            return Err(conflict());
        };
        if v != i.claim_revision
            || !build
                .claim
                .as_ref()
                .is_some_and(|c| c.owner == i.owner && c.heartbeat <= cmd.observed_at)
        {
            return Err(conflict());
        }
        let revision = self.applied.index;
        let published = Published {
            intent: i.clone(),
            revision,
            at: cmd.observed_at,
        };
        let head = published.head().map_err(err)?;
        let k = published.key(g).map_err(err)?;
        let h = head.key(g).map_err(err)?;
        if selected.source(k.clone())?.is_some() {
            return Err(conflict());
        }
        if let Some(cell) = selected.source(h.clone())? {
            let SourceCell::IndexHead(previous) = cell else {
                return Err(conflict());
            };
            if previous.id.index != i.id.index
                || previous.id.generation >= i.id.generation
                || previous.at > cmd.observed_at
                || previous.revision >= revision
            {
                return Err(conflict());
            }
            let Some(SourceCell::IndexHistory(old)) =
                selected.source(publication::history_key(g, &previous.id).map_err(err)?)?
            else {
                return Err(conflict());
            };
            if old.head().map_err(err)? != previous {
                return Err(conflict());
            }
        }
        if selected.exhausted {
            return Err(PlanError::Rejected(SourceAuthorityRejection::Capacity));
        }
        Ok(Mutation {
            changes: vec![
                Change::Put(
                    k,
                    SourceCell::IndexHistory(Box::new(published))
                        .encode(revision)
                        .map_err(err)?,
                ),
                Change::Put(
                    h,
                    SourceCell::IndexHead(head).encode(revision).map_err(err)?,
                ),
            ],
            entered_now: false,
            receipt: SourceAuthorityReceipt {
                operation_id: cmd.operation_id.clone(),
                intent_sha256: cmd.intent_sha256,
                absolute_deadline: cmd.absolute_deadline,
                applied_revision: revision,
                outcome: SourceOutcome::IndexPublication(i.digest().map_err(err)?),
            },
        })
    }
}

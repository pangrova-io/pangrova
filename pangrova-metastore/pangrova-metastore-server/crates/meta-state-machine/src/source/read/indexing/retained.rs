// SPDX-License-Identifier: Apache-2.0
//! Audit one exact physical generation, never expose it to regular query planning or SHOW.
//! The object protection horizon, when present, is historical provider evidence rather than
//! a claim that the corresponding Iceberg tag or a future GC action still exists.
use super::*;
use indexing::{custody, pin, Retention};
use meta_protocol::managed::iceberg::{
    IcebergInputProvenance, IcebergInputRequest, IcebergReadPurpose,
};

pub(super) fn read(
    selected: &mut Selected<'_, '_>,
    q: &Query,
    t: &ManagedTableTarget,
    now: InstantValue,
    until: InstantValue,
) -> io::Result<Option<Observation>> {
    let g = selected.generation;
    let Some(id) = &q.detail else {
        return Ok(None);
    };
    let Some(binding) = crate::source::table::identity::binding(selected, t, &q.principal, true)?
    else {
        return Ok(None);
    };
    let Some(SourceCell::Index(d)) = selected.source(indexing::key(g, t).map_err(err)?)? else {
        return Ok(None);
    };
    if d.root_sha256 != binding.root_sha256
        || binding.catalog_revision != q.catalog_revision
        || &d.target != t
    {
        return Ok(None);
    }
    let Some(row) = d
        .rows
        .iter()
        .find(|r| r.identity.index_id == id.index && r.identity.generation >= id.generation)
    else {
        return Ok(None);
    };
    let Some(SourceCell::IndexBuild(b)) = selected.source(id.key(g).map_err(err)?)? else {
        return Ok(None);
    };
    if !b.matches(&d)
        || b.id != *id
        || &b.target != t
        || row.principal != q.principal
        || b.principal != q.principal
    {
        return Ok(None);
    }
    let Some(SourceCell::IndexHistory(h)) =
        selected.source(publication::history_key(g, id).map_err(err)?)?
    else {
        return Ok(None);
    };
    let i = &h.intent;
    if i.id != *id
        || i.snapshot != b.definition.snapshot
        || i.kind != b.definition.kind
        || i.catalog_revision != q.catalog_revision
    {
        return Ok(None);
    }
    let Some(SourceCell::IndexHead(head)) =
        selected.source(publication::head_key(g, &id.index).map_err(err)?)?
    else {
        return Ok(None);
    };
    if head.id.index != id.index
        || head.id.generation < id.generation
        || (head.id == *id && h.head().map_err(err)? != head)
    {
        return Ok(None);
    }
    let Some(SourceCell::IndexPin(p)) = selected.source(pin::key(g, id, &i.owner).map_err(err)?)?
    else {
        return Ok(None);
    };
    if p.id != *id
        || p.owner != i.owner
        || p.phase != pin::Phase::Drained
        || p.source.authorization_revision != i.authorization_revision
        || p.source.catalog_revision != i.catalog_revision
        || p.source.directory_revision != i.directory_revision
        || p.source.physical != i.physical
        || p.source
            .logical
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
            != i.source
    {
        return Ok(None);
    }
    for m in &i.files {
        let Some(SourceCell::IndexArtifact(a)) =
            selected.source(custody::key(g, id, &i.owner, m.sequence).map_err(err)?)?
        else {
            return Ok(None);
        };
        if a.id != *id
            || a.owner != i.owner
            || a.sealed.as_ref() != Some(m)
            || a.started.as_ref().and_then(|s| s.original.as_ref()) != m.original.as_ref()
            || (a.started.is_some() != m.original.is_some())
        {
            return Ok(None);
        }
    }
    let reference = selected
        .table_cell::<SourceCell>(indexing::reference::key(g, id, &i.owner, true).map_err(err)?)?;
    let (source_through, reference, valid) = if let Some((tag_cut, cell)) = reference {
        // Do not disclose historic files on the basis of a path, a past success, an expired hold or another principal.
        let SourceCell::IndexReference(v) = cell else {
            return Err(err("wrong retained index reference"));
        };
        let Some(tagged) = v.published else {
            return Ok(None);
        };
        let Some(c) = &p.coverage else {
            return Ok(None);
        };
        if c.through <= now
            || v.id != *id
            || v.owner != i.owner
            || i.authorization_revision != q.authorization_revision
            || v.draft.authorization_revision != q.authorization_revision
            || v.draft.catalog_revision != q.catalog_revision
            || v.draft.snapshot != i.snapshot.snapshot_id
            || h.revision <= tag_cut
            || i.files.iter().any(|m| m.original.is_none())
        {
            return Ok(None);
        }
        let key =
            indexing::reference::pointer::key(g, &t.tenant, &t.table_uuid, tagged).map_err(err)?;
        let Some((anchor_cut, SourceCell::IndexReferenceAnchor(a))) =
            selected.table_cell::<SourceCell>(key)?
        else {
            return Ok(None);
        };
        if a.committed_at != tag_cut
            || anchor_cut != tag_cut
            || a.snapshot != i.snapshot.snapshot_id
            || a.baseline.head_revision != i.snapshot.head_revision
            || a.data_head != i.snapshot.head_sha256
            || a.signed_roster != c.roster
            || !i.matches_table(&a.baseline)
            || !a.commit.matches(&v).map_err(err)?
        {
            return Ok(None);
        }
        let Some((current, policy)) = crate::source::iceberg::index_reference::physical_base(
            selected,
            t,
            &q.principal,
            q.authorization_revision,
            q.catalog_revision,
        )?
        else {
            return Ok(None);
        };
        if b.definition
            .columns
            .iter()
            .any(|name| !policy.columns.iter().any(|c| c.name == *name))
            || selected
                .get(indexing::reference::key(g, id, &i.owner, false).map_err(err)?)?
                .is_some()
        {
            return Ok(None);
        }
        let bytes =
            indexing::reference::audit::locator(&a, &v, &current, &policy.metadata).map_err(err)?;
        (Some(c.through), Some(bytes), until.min(c.through))
    } else {
        let input_request = IcebergInputRequest {
            tenant: t.tenant.clone(),
            principal: q.principal.clone(),
            authorization_revision: q.authorization_revision,
            catalog: t.catalog.clone(),
            catalog_incarnation: t.catalog_incarnation.clone(),
            catalog_revision: q.catalog_revision,
            schema: t.schema.clone(),
            table: t.table.clone(),
            table_uuid: Some(t.table_uuid),
            snapshot: Some(i.snapshot.clone()),
            purpose: IcebergReadPurpose::Select,
        };
        if input_request.validate().is_err() {
            return Ok(None);
        }
        let Some(input) =
            crate::source::read::select_iceberg_input(selected, &input_request, now, until, false)?
        else {
            return Ok(None);
        };
        if input.snapshot != i.snapshot
            || !i.matches_table(&input.table)
            || input.table.column_tags.requires_mask()
            || input.policy.row_filter.is_some()
            || input.policy.columns.is_empty()
            || input
                .policy
                .columns
                .iter()
                .any(|c| !c.readable || c.mask.is_some())
            || b.definition
                .columns
                .iter()
                .any(|f| !input.policy.columns.iter().any(|c| c.name == *f))
        {
            return Ok(None);
        }
        let source_through = match p.coverage.as_ref() {
            Some(c)
                if input.provenance == IcebergInputProvenance::SignedMetadata
                    && !input.policy.members.is_empty()
                    && input.policy.roster_sha256().map_err(err)? == c.roster =>
            {
                Some(c.through)
            }
            Some(_) => return Ok(None),
            None => None,
        };
        (source_through, None, until.min(input.valid_through))
    };
    // Retention is never active evidence. The exact known row is included solely for verification.
    Ok((!selected.exhausted).then_some(Observation {
        reference_base: None,
        reference: None,
        native: None,
        retention: Some(Retention {
            reference,
            dropped: row.identity.dropped,
            current_generation: row.identity.generation,
            source_through,
        }),
        active: vec![],
        publication: Some(*h),
        table_uuid: t.table_uuid,
        revision: d.revision,
        rows: vec![row.clone()],
        valid_through: valid,
    }))
}

// SPDX-License-Identifier: Apache-2.0
//! Only the exact original reader/author and immutable Native result may observe a publication.
//! This pointer is not proof of complete output; its consumer must replay all original Worker receipts.
use super::*;
use meta_protocol::source::{
    generation::{self, Record},
    indexing::native::{Binding, ResultPointer},
};

pub(super) fn read(
    s: &mut Selected<'_, '_>,
    q: &Query,
    t: &ManagedTableTarget,
    root: [u8; 32],
    revision: u64,
    row: &indexing::Entry,
    now: InstantValue,
    expires: InstantValue,
) -> io::Result<Option<Observation>> {
    let g = s.generation;
    if row.identity.dropped || row.principal != q.principal {
        return Ok(None);
    }
    let key = Binding::key_for(
        g,
        &t.tenant,
        &meta_protocol::source::compaction::uuid(&row.identity.index_id),
        &row.identity.generation.to_string(),
    )
    .map_err(err)?;
    let Some((issued, SourceCell::IndexNativeBinding(b))) = s.table_cell::<SourceCell>(key)? else {
        return Ok(None);
    };
    let i = &b.declaration;
    if b.root != root
        || i.target != *t
        || i.principal != q.principal
        || i.catalog_revision != q.catalog_revision
        || i.index_id != row.identity.index_id
        || b.generation() != row.identity.generation
        || b.definition().as_ref() != Some(&row.definition)
        || now >= b.protected_until
        || issued > revision
    {
        return Ok(None);
    }
    let Some(bytes) = crate::source::generation::original(s, &t.tenant, &b.job)? else {
        return Ok(None);
    };
    let original = generation::Submission::decode(&bytes).map_err(err)?;
    if !b.matches(&original).map_err(err)?
        || !crate::source::apply::generation::authorized(s, &original)?
    {
        return Ok(None);
    }
    let key = generation::evidence::publication_key(g, &t.tenant, &b.job).map_err(err)?;
    let Some((published, SourceCell::Generation(done))) = s.table_cell::<SourceCell>(key)? else {
        return Ok(None);
    };
    let Record::Published(p) = &done.record else {
        return Err(err("Native publication record mismatch"));
    };
    if done.binding.tenant != t.tenant
        || done.binding.job != b.job
        || done.binding.digest != b.digest
        || published <= issued
        || p.at > now
        || p.at < row.updated
        || p.at > b.protected_until
        || s.exhausted
    {
        return Ok(None);
    }
    Ok(Some(Observation {
        reference_base:None,reference:None,
        native: Some(ResultPointer {
            id: indexing::build::Id {
                index: i.index_id,
                generation: b.generation(),
            },
            job: b.job.clone(),
            original: b.digest,
            issued,
            published,
            manifest: p.manifest,
            reports: p.reports,
            at: p.at,
        }),
        retention: None,
        active: Vec::new(),
        publication: None,
        table_uuid: t.table_uuid,
        revision,
        rows: vec![row.clone()],
        valid_through: expires.min(b.protected_until),
    }))
}

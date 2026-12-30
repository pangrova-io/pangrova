// SPDX-License-Identifier: Apache-2.0
//! No name, principal or object URI escapes the global discovery page. A reader only
//! learns those after proving a current table lease and the original committed work again.
use super::*;
use meta_protocol::source::indexing::{self, build::Intent, rebuild::Work};
pub(super) fn page(
    selected: &mut Selected<'_, '_>,
    after: Option<[u8; 16]>,
    limit: u32,
) -> io::Result<Vec<u8>> {
    if !(1..=8).contains(&limit) || after == Some([0; 16]) {
        return Err(err("invalid index work page"));
    }
    let prefix = Work::all_prefix(selected.generation).map_err(err)?;
    let mut start = prefix.clone();
    if let Some(id) = after {
        start.extend(id);
    }
    let mut stop = prefix.clone();
    stop.extend([0xff; 17]);
    let page = selected
        .view
        .state_cursor(
            StateFamily::State,
            ScanStart::Exclusive(&start),
            Some(&stop),
        )
        .map_err(err)?
        .next_page(limit as usize, selected.max_bytes)
        .map_err(err)?;
    if page.records.is_empty() && page.has_more {
        return Err(err("index work cursor did not advance"));
    }
    let mut p = Vec::new();
    let mut last = [0; 16];
    for raw in page.records {
        let Some((revision, SourceCell::IndexRebuildWork(work))) =
            selected.table_cell::<SourceCell>(raw.key.clone())?
        else {
            return Err(err("missing committed index work"));
        };
        if !raw.key.starts_with(&prefix)
            || raw.key[prefix.len()..] != work.target.table_uuid
            || last >= work.target.table_uuid
        {
            return Err(err("unordered committed index work"));
        }
        last = work.target.table_uuid;
        let Some(SourceCell::Index(directory)) =
            selected.source(indexing::key(selected.generation, &work.target).map_err(err)?)?
        else {
            return Err(err("missing committed work directory"));
        };
        if !Work::physical(&directory.target, &work.target)
            || directory.root_sha256 != work.directory_root
        {
            return Err(err("wrong committed index work directory"));
        }
        let mut due = Vec::new();
        for id in work.indices {
            let Some(row) = directory
                .rows
                .iter()
                .find(|r| r.identity.index_id == id.index && !r.identity.dropped)
            else {
                continue;
            };
            if row.identity.generation == id.generation {
                if row.definition.snapshot.head_revision < work.committed_head {
                    due.push(id);
                }
                continue;
            }
            if Some(row.identity.generation) != id.generation.checked_add(1)
                || row.definition.snapshot.head_revision != work.committed_head
            {
                continue;
            }
            if row.definition.kind == 2 {
                // The durable generation runner, not the scalar publisher, owns execution now.
                // A missing/different sibling is corruption, not a completed rebuild.
                let key=indexing::native::Binding::key_for(selected.generation,&work.target.tenant,
                    &meta_protocol::source::compaction::uuid(&id.index),&row.identity.generation.to_string()).map_err(err)?;
                let Some((issued,SourceCell::IndexNativeBinding(b)))=selected.table_cell::<SourceCell>(key)? else {
                    return Err(err("missing committed Native generation"));
                };
                if b.generation()!=row.identity.generation || b.root!=work.directory_root || b.definition().as_ref()!=Some(&row.definition)
                    || b.committed.as_ref().is_none_or(|o|o.journal_revision!=revision || o.proposal!=work.proposal ||
                         o.commit_fingerprint!=work.commit_fingerprint || o.writer!=work.owner || o.snapshot.head_revision!=work.committed_head)
                    || issued<=revision {return Err(err("wrong committed Native generation"));}
                let key=meta_protocol::source::generation::row_key(selected.generation,&work.target.tenant,&b.job,0).map_err(err)?;
                if !matches!(selected.table_cell::<SourceCell>(key)?,Some((at,SourceCell::Generation(c))) if issued==at &&
                    c.binding.digest==b.digest && c.binding.tenant==work.target.tenant && c.binding.job==b.job &&
                    matches!(c.record,meta_protocol::source::generation::Record::Part(0,_))){
                    return Err(err("orphan committed Native generation"));}
                continue;
            }
            let k = indexing::publication::head_key(selected.generation, &id.index).map_err(err)?;
            let active = match selected.source(k)? {
                Some(SourceCell::IndexHead(h)) if h.id.index == id.index => {
                    h.id.generation == row.identity.generation
                }
                None => false,
                _ => return Err(err("wrong committed index publication")),
            };
            if !active {
                due.push(id);
            }
        }
        if !due.is_empty() {
            p.extend(last);
            p.extend(revision.to_be_bytes());
            p.extend(work.proposal);
            p.push(due.len() as u8);
            for i in due {
                p.extend(i.index);
                p.extend(i.generation.to_be_bytes());
            }
        }
    }
    if selected.exhausted {
        return Err(err("truncated committed index work"));
    }
    let mut out = vec![1];
    out.extend(if page.has_more { last } else { [0; 16] });
    out.extend(p);
    Ok(out)
}
pub(super) fn holder(
    selected: &mut Selected<'_, '_>,
    route: &MetaScopeRoute,
    certificate: [u8; 32],
    i: &Intent,
    now: InstantValue,
) -> io::Result<Option<Vec<u8>>> {
    if i.owner.certificate != certificate {
        return Ok(None);
    }
    let Some((_, (_, Some(plan)))) =
        crate::source::apply::index_build::authorize(selected, i, route, now)?
    else {
        return Ok(None);
    };
    if !plan.already_issued || plan.refresh_grant {
        return Ok(None);
    }
    let k = indexing::publication::head_key(selected.generation, &i.id.index).map_err(err)?;
    match selected.source(k)? {
        Some(SourceCell::IndexHead(h)) if h.id == plan.build.id => return Ok(None),
        Some(SourceCell::IndexHead(h))
            if h.id.index == i.id.index && h.id.generation < plan.build.id.generation => {}
        None => {}
        _ => return Err(err("wrong committed index publication")),
    }
    if selected.exhausted {
        return Ok(None);
    }
    let t = &plan.build.target;
    let mut out = vec![1];
    out.extend(t.table_uuid);
    out.extend(plan.build.id.index);
    out.extend(plan.build.id.generation.to_be_bytes());
    for text in [
        &t.tenant,
        &t.catalog,
        &t.catalog_incarnation,
        &t.schema,
        &t.table,
        &plan.build.principal,
    ] {
        let size = u16::try_from(text.len()).map_err(err)?;
        out.extend(size.to_be_bytes());
        out.extend(text.as_bytes());
    }
    Ok(Some(out))
}

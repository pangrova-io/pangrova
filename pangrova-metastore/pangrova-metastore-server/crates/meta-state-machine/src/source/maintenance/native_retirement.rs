// SPDX-License-Identifier: Apache-2.0
//! Return original committed evidence, never provider authority. The known target/hashes,
//! original DROP, live private transport, term, present privileges, and both reader
//! families must agree at the same selected cut. Time alone never drains a reader.
use super::*;
use meta_protocol::source::{
    generation::{self as gen, Record},
    indexing::{
        self,
        drop_work::{DropWork, Lookup},
        native::bm25::Graph,
    },
};
pub(super) fn read(
    s: &mut Selected<'_, '_>,
    route: &MetaScopeRoute,
    cert: [u8; 32],
    q: &Lookup,
    now: InstantValue,
) -> io::Result<Option<Vec<u8>>> {
    let g = s.generation;
    let o = &q.owner;
    if o.certificate != cert
        || s.coordinator_owner_purpose(
            cert,
            o.enrollment,
            &o.coordinator,
            &o.incarnation,
            route,
            now,
            CoordinatorPurpose::NewQuery,
        )?
        .is_none()
    {
        return Ok(None);
    }
    let purpose = LeadershipPurpose::TableMaintenance {
        table_id: q.table,
        attempt_id: q.attempt,
    };
    let Some(term) = s.leadership(route, purpose, q.epoch, now)? else {
        return Ok(None);
    };
    if term.holder.identity.coordinator_id != o.coordinator
        || term.holder.identity.incarnation != o.incarnation
        || s.acl(AclIdentity::AuthorizationRevision)? != Some(AclCell::AuthorizationRevision(q.acl))
    {
        return Ok(None);
    }
    let Some((cut, SourceCell::IndexNativeDrop(work))) =
        s.table_cell::<SourceCell>(DropWork::key_for(g, &q.tenant, &q.id).map_err(err)?)?
    else {
        return Ok(None);
    };
    let d = &work.drop;
    if cut != q.dropped
        || work.dropped != cut
        || work.original != q.original
        || d.principal != q.principal
        || d.target.table_uuid != q.table
        || d.target.tenant != q.tenant
        || d.index_id != q.id.index
        || d.generation != q.id.generation
        || work.at > now
    {
        return Ok(None);
    }
    let Some((issued, SourceCell::IndexNativeBinding(b))) =
        s.table_cell::<SourceCell>(DropWork::binding_key(g, d).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(SourceCell::Index(directory)) = s.source(indexing::key(g, &d.target).map_err(err)?)?
    else {
        return Ok(None);
    };
    let Some(table) = crate::source::table::identity::binding(s, &d.target, &q.principal, true)?
    else {
        return Ok(None);
    };
    if issued != work.issued
        || !work.matches(&b, &directory)
        || b.root != table.root_sha256
        || b.declaration.principal != q.principal
        || d.catalog_revision != table.catalog_revision
    {
        return Ok(None);
    }
    for text in [false, true] {
        let prefix =
            gen::native_reader::index_prefix(g, &q.tenant, &q.id.index, q.id.generation, text)
                .map_err(err)?;
        let mut has = false;
        let complete = s.table_range::<SourceCell>(&prefix, 1, |_, page| {
            has |= !page.rows.is_empty();
            Ok(())
        })?;
        if has || !complete || s.exhausted {
            return Ok(None);
        }
    }
    let Some(data) = crate::source::generation::original(s, &q.tenant, &b.job)? else {
        return Ok(None);
    };
    let sub = gen::Submission::decode(&data).map_err(err)?;
    if !b.matches(&sub).map_err(err)? || !crate::source::apply::generation::permits(s, &sub)? {
        return Ok(None);
    }
    // This purpose is restricted to the F45 BM25 cohort. Refuse rather than treating vector,
    // generated values, or any other output/report structure as a text-index artifact.
    let Some(graph) = Graph::parse(&sub) else {
        return Ok(None);
    };
    if q.rank as usize >= graph.pages.len() {
        return Ok(None);
    }
    let Some((published, SourceCell::Generation(row))) = s.table_cell::<SourceCell>(
        gen::evidence::publication_key(g, &q.tenant, &b.job).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let Record::Published(p) = row.record else {
        return Ok(None);
    };
    if row.binding.digest != q.original
        || row.binding.tenant != q.tenant
        || row.binding.job != work.job
        || p.manifest != q.manifest
        || !(issued < published && published < cut)
        || p.at > work.at
    {
        return Ok(None);
    }
    let Some((rank_cut, SourceCell::Generation(v))) = s.table_cell::<SourceCell>(
        gen::evidence::evidence_key(g, &q.tenant, &b.job, q.rank).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let Some((lease_cut, SourceCell::Generation(l))) = s.table_cell::<SourceCell>(
        gen::lease::lease_key(g, &q.tenant, &b.job, q.rank).map_err(err)?,
    )?
    else {
        return Ok(None);
    };
    let (Record::Evidence(e), Record::Leased(lease)) = (v.record, l.record) else {
        return Ok(None);
    };
    if v.binding != row.binding
        || l.binding != row.binding
        || q.rank != e.position
        || q.rank != lease.position
        || rank_cut >= published
        || lease_cut > rank_cut
        || graph.outputs(&sub, q.rank, &e).is_none()
        || s.exhausted
    {
        return Ok(None);
    }
    let Some((completed, report)) = &e.completed else {
        return Ok(None);
    };
    if *completed > p.at {
        return Ok(None);
    }
    // encode the immutable original Worker report. No object key or version was supplied by the caller.
    let mut out = vec![1];
    for n in [work.issued, published, cut] {
        out.extend(n.to_be_bytes());
    }
    out.extend(b.digest);
    out.extend(p.manifest);
    out.extend(p.reports);
    out.extend((graph.pages.len() as u16).to_be_bytes());
    out.extend(q.rank.to_be_bytes());
    let len = u32::try_from(report.len()).map_err(err)?;
    out.extend(len.to_be_bytes());
    out.extend(report);
    Ok(Some(out))
}

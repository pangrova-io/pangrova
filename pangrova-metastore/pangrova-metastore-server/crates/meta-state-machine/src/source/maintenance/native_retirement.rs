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
pub(in crate::source) struct Candidate {
    pub coords: indexing::retire::Coordinates,
    pub total: u16,
    pub rank: u16,
    pub until: InstantValue,
    pub objects: Vec<(u32, [u8; 32])>,
    pub original: gen::Submission,
    report: Vec<u8>,
}
pub(super) fn read(
    s: &mut Selected<'_, '_>,
    route: &MetaScopeRoute,
    cert: [u8; 32],
    q: &Lookup,
    now: InstantValue,
) -> io::Result<Option<Vec<u8>>> {
    let Some(value) = candidate(s, route, cert, q, now)? else {
        return Ok(None);
    };
    let raw = value.wire(s, false)?;
    Ok((!s.exhausted).then_some(raw))
}
impl Candidate {
    fn wire(&self, s: &mut Selected<'_, '_>, audit: bool) -> io::Result<Vec<u8>> {
        use indexing::retire::{Cell, Grade, Position, Progress, Reason};
        let c = &self.coords;
        let mut out = vec![if audit { 4 } else { 2 }];
        for n in [c.issued, c.published, c.drop] {
            out.extend(n.to_be_bytes());
        }
        out.extend(c.original);
        out.extend(c.manifest);
        out.extend(c.transcript);
        out.extend(self.total.to_be_bytes());
        out.extend(self.rank.to_be_bytes());
        out.extend(u32::try_from(self.report.len()).map_err(err)?.to_be_bytes());
        out.extend(&self.report);
        let job = self.original.job.as_bytes();
        if job.is_empty() || job.len() > 1024 {
            return Err(err("invalid original retirement job"));
        }
        out.extend((job.len() as u16).to_be_bytes());
        out.extend(job);
        let g = s.generation;
        let progress = match s.source(Cell::slot_key(g, c, None).map_err(err)?)? {
            Some(SourceCell::IndexNativeRetirement(d)) => match d.row {
                Cell::Progress(p) if p.coordinates == *c && p.total == self.total => p,
                _ => return Err(err("foreign physical retirement progress")),
            },
            None => Progress::initial(c.clone(), self.total).map_err(err)?,
            _ => return Err(err("invalid physical retirement cursor")),
        };
        out.extend(progress.next.rank.to_be_bytes());
        out.push(progress.next.object);
        out.extend(progress.last.to_be_bytes());
        out.push(u8::from(progress.seal.is_some()));
        out.push(self.objects.len() as u8);
        for (ordinal, object) in &self.objects {
            let pos = Position {
                rank: self.rank,
                object: u8::try_from(*ordinal).map_err(err)?,
            };
            out.push(pos.object);
            out.extend(object);
            match s.source(Cell::slot_key(g, c, Some(&pos)).map_err(err)?)? {
                None => out.push(0),
                Some(SourceCell::IndexNativeRetirement(d)) => {
                    let (r, w) = match &d.row {
                        Cell::Reserved(r) => (r, None),
                        Cell::Recorded(v) => (&v.reservation, Some(v)),
                        _ => return Err(err("invalid physical retirement slot")),
                    };
                    if r.coordinates != *c
                        || r.at != pos
                        || r.total != self.total
                        || usize::from(r.width) != self.objects.len()
                        || r.object_sha256 != *object
                    {
                        return Err(err("foreign original retirement receipt"));
                    }
                    out.push(if w.is_some() { 2 } else { 1 });
                    out.extend(r.started.to_be_bytes());
                    out.extend(r.authority);
                    if let Some(v) = w {
                        out.extend(v.witnessed.to_be_bytes());
                        out.push(match v.grade {
                            Grade::AfterDelete => 1,
                            Grade::AlreadyAbsent => 2,
                        });
                        out.push(match v.reason {
                            Reason::NoSuchKey => 1,
                            Reason::NoSuchVersion => 2,
                        });
                        if audit {out.extend(v.at.epoch_second.to_be_bytes());out.extend(v.at.nano.to_be_bytes());}
                    }
                }
                _ => return Err(err("invalid original retirement holder")),
            }
        }
        Ok(out)
    }
}
pub(in crate::source) fn candidate(
    s: &mut Selected<'_, '_>,
    route: &MetaScopeRoute,
    cert: [u8; 32],
    q: &Lookup,
    now: InstantValue,
) -> io::Result<Option<Candidate>> {
    let o = &q.owner;
    if o.certificate != cert {
        return Ok(None);
    }
    let Some(actor_until) = s.coordinator_owner_purpose(
        cert,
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
    original(s,Known{tenant:q.tenant.clone(),principal:q.principal.clone(),id:q.id.clone(),table:q.table,dropped:Some(q.dropped),
        original:q.original,manifest:q.manifest,rank:q.rank},now,term.valid_through.min(actor_until))
}
struct Known {tenant:String,principal:String,id:indexing::build::Id,table:[u8;16],dropped:Option<u64>,original:[u8;32],manifest:[u8;32],rank:u16}
pub(super) fn audit(s:&mut Selected<'_,'_>,route:&MetaScopeRoute,cert:[u8;32],q:&indexing::retire::discovery::Audit,now:InstantValue)
    ->io::Result<Option<Option<Vec<u8>>>>{
    if q.cert!=cert||s.acl(AclIdentity::AuthorizationRevision)?!=Some(AclCell::AuthorizationRevision(q.acl)){return Ok(None);}
    let Some(until)=s.coordinator_owner_purpose(cert,q.enrollment,&q.coordinator,&q.incarnation,route,now,CoordinatorPurpose::ExistingExecutionRead)?
        else{return Ok(None);};
    let Some(c)=original(s,Known{tenant:q.tenant.clone(),principal:q.principal.clone(),id:q.id.clone(),table:q.table,dropped:None,
        original:q.original,manifest:q.manifest,rank:q.rank},now,until)? else{return Ok(None);};
    let k=indexing::retire::Cell::slot_key(s.generation,&c.coords,None).map_err(err)?;
    match s.source(k)? {
        None if !s.exhausted=>return Ok(Some(None)),
        Some(SourceCell::IndexNativeRetirement(v))=>match &v.row {
            indexing::retire::Cell::Progress(p) if p.coordinates==c.coords&&p.total==c.total=>{
                if p.seal.is_none(){return Ok(Some(None));}},
            _=>return Err(err("invalid sealed original Native retirement"))},_=>return Ok(None)
    }
    let raw=c.wire(s,true)?;Ok((!s.exhausted).then_some(Some(raw)))
}
fn original(s:&mut Selected<'_,'_>,q:Known,now:InstantValue,until:InstantValue)->io::Result<Option<Candidate>>{
    let g=s.generation;
    let Some((cut, SourceCell::IndexNativeDrop(work))) =
        s.table_cell::<SourceCell>(DropWork::key_for(g, &q.tenant, &q.id).map_err(err)?)?
    else {
        return Ok(None);
    };
    let d = &work.drop;
    if q.dropped.is_some_and(|v|cut!=v)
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
    let Some(all) = graph.outputs(&sub, q.rank, &e) else {
        return Ok(None);
    };
    let mut objects = all
        .into_iter()
        .map(|o| (o.ordinal, indexing::native::bm25::object_commitment(&o)))
        .collect::<Vec<_>>();
    objects.sort_by_key(|o| o.0);
    if objects.iter().enumerate().any(|(n, o)| n as u32 != o.0) {
        return Ok(None);
    }
    let total = graph.pages.len() as u16;
    let coords = indexing::retire::Coordinates {
        tenant: q.tenant.clone(),
        id: q.id.clone(),
        drop: cut,
        issued,
        published,
        original: b.digest,
        manifest: p.manifest,
        transcript: p.reports,
    };
    Ok(Some(Candidate {
        coords,
        total,
        rank: q.rank,
        until,
        objects,
        original: sub,
        report: report.clone(),
    }))
}

// SPDX-License-Identifier: Apache-2.0
//! Prove each retained exact receipt against its real publication and adjacent predecessor.
//! One hop per slot plus the existing complete snapshot census, never a synthetic tombstone.
use super::*;
use meta_protocol::{
    root::genesis::{RootGenesisCommitment, ROOT_GENESIS_KEY},
    source::{
        generation::{self as gen, Record},
        indexing::{
            self,
            retire::{
                command::{Action, Durable},
                Cell, Coordinates, Position, Recorded,
            },
        },
        policy::{source_scope_policy_key, SourceScopePolicy},
    },
};

impl SourceSnapshotContext<'_, '_> {
    pub(super) fn native_drop_locator(&mut self,loc:&indexing::retire::discovery::Locator,revision:u64)->io::Result<()> {
        let g=self.generation;
        let r=self.optional_record(indexing::drop_work::DropWork::key_for(g,&loc.tenant,&loc.id).map_err(err)?)?
            .ok_or_else(||err("missing original DROP for discovery"))?;
        let SourceRelativeValue::Source(SourceCell::IndexNativeDrop(w))=r.value else{return Err(err("wrong native DROP locator"));};
        if r.revision!=revision||loc.dropped!=revision||w.discovery_scope!=Some(loc.root)||w.original!=loc.original{
            return Err(err("discovery locator is not a same-transaction DROP sibling"));}
        let h=self.optional_record(gen::row_key(g,&loc.tenant,&w.job,0).map_err(err)?)?.ok_or_else(||err("missing discovery original job"))?;
        let SourceRelativeValue::Source(SourceCell::Generation(hc))=h.value else{return Err(err("wrong discovery original header"));};
        let raw=crate::source::generation::verify(g,h.revision,&hc,|k|{Ok(match self.optional_record(k)?{
            Some(row)=>match row.value{SourceRelativeValue::Source(SourceCell::Generation(x))=>Some((row.revision,*x)),_=>return Err(err("wrong discovery job part"))},
            None=>None})})?.ok_or_else(||err("incomplete discovery original job"))?;
        let original=hc.binding.decode(&raw).map_err(err)?;
        if h.revision!=w.issued||indexing::retire::discovery::Locator::original(&w,&original).as_ref()!=Some(loc){
            return Err(err("discovery root does not match original signed job namespace"));}
        Ok(())
    }
    fn native_receipt(&mut self, c: &Coordinates, at: Position) -> io::Result<Recorded> {
        let mut key = Cell::slot_key(self.generation, c, Some(&at)).map_err(err)?;
        let SourceCell::IndexNativeRetirement(r) = self.source(std::mem::take(&mut key))? else {
            return Err(err("missing previous Native reclaim record"));
        };
        let Cell::Recorded(v) = r.row else {
            return Err(err("unfinished previous Native reclaim"));
        };
        if v.reservation.coordinates != *c || v.reservation.at != at {
            return Err(err("wrong original retirement slot"));
        }
        Ok(v)
    }
    pub(super) fn native_retirement(&mut self, v: &Durable, revision: u64) -> io::Result<()> {
        v.validate().map_err(err)?;
        let g = self.generation;
        let c = v.row.coordinates();
        if revision != v.revision() {
            return Err(err("Native retirement changed its mutation cut"));
        }
        let SourceCell::IndexNativeDrop(work) =
            self.source(indexing::drop_work::DropWork::key_for(g, &c.tenant, &c.id).map_err(err)?)?
        else {
            return Err(err("missing original Native DROP"));
        };
        let SourceCell::IndexNativeBinding(b) =
            self.source(indexing::drop_work::DropWork::binding_key(g, &work.drop).map_err(err)?)?
        else {
            return Err(err("missing original generation binding"));
        };
        if c.drop != work.dropped
            || c.issued != work.issued
            || c.original != work.original
            || b.digest != c.original
        {
            return Err(err("retirement changed Native original"));
        }
        let pubrow = self
            .optional_record(gen::evidence::publication_key(g, &c.tenant, &work.job).map_err(err)?)?
            .ok_or_else(|| err("missing original published generation"))?;
        let SourceRelativeValue::Source(SourceCell::Generation(row)) = pubrow.value else {
            return Err(err("wrong generation publication"));
        };
        let Record::Published(p) = &row.record else {
            return Err(err("missing actual generation publication"));
        };
        if pubrow.revision != c.published
            || row.binding.digest != c.original
            || row.binding.tenant != c.tenant
            || row.binding.job != work.job
            || p.manifest != c.manifest
            || p.reports != c.transcript
            || p.at > work.at
        {
            return Err(err("foreign Native publication in retirement"));
        }
        let first = self
            .optional_record(gen::row_key(g, &c.tenant, &work.job, 0).map_err(err)?)?
            .ok_or_else(|| err("missing original job header"))?;
        let SourceRelativeValue::Source(SourceCell::Generation(h)) = first.value else {
            return Err(err("wrong Native job header"));
        };
        let raw = crate::source::generation::verify(g, first.revision, &h, |key| {
            let Some(v) = self.optional_record(key)? else {
                return Ok(None);
            };
            match v.value {
                SourceRelativeValue::Source(SourceCell::Generation(c)) => {
                    Ok(Some((v.revision, *c)))
                }
                _ => Err(err("foreign original job cell")),
            }
        })?
        .ok_or_else(|| err("missing original Native job"))?;
        let sub = h.binding.decode(&raw).map_err(err)?;
        if first.revision != c.issued || !b.matches(&sub).map_err(err)? {
            return Err(err("changed original Native job"));
        }
        let graph = indexing::native::bm25::Graph::parse(&sub)
            .ok_or_else(|| err("retirement not an original BM25 graph"))?;
        let q = &v.executed.action.select;
        let rank = q.rank;
        let Some(row) = self.optional_record(
            gen::evidence::evidence_key(g, &c.tenant, &work.job, rank).map_err(err)?,
        )?
        else {
            return Err(err("missing original native rank"));
        };
        let SourceRelativeValue::Source(SourceCell::Generation(cell)) = row.value else {
            return Err(err("wrong Native rank cell"));
        };
        let Record::Evidence(e) = cell.record else {
            return Err(err("wrong original Native report"));
        };
        let objects = graph
            .outputs(&sub, rank, &e)
            .ok_or_else(|| err("missing original Native physical outputs"))?;
        if row.revision >= c.published
            || cell.binding != h.binding
            || rank as usize >= graph.pages.len()
        {
            return Err(err("wrong Native output rank"));
        }
        let (_, policy) =
            SourceScopePolicy::decode(&self.raw(&source_scope_policy_key(g).map_err(err)?)?)
                .map_err(err)?;
        let marker = RootGenesisCommitment::decode(&crate::preimage::need(
            self.view,
            Family::HardState,
            ROOT_GENESIS_KEY,
        )?)
        .map_err(err)?;
        let first_cut = match &v.row {
            Cell::Recorded(r) => r.reservation.started,
            Cell::Reserved(r) => r.started,
            Cell::Progress(_) => revision,
        };
        if marker.retention_released.as_ref().is_none_or(|r| {
            r.released_at.index >= first_cut || !r.released_at.at_or_before(self.applied_log)
        }) {
            return Err(err("retirement preceded actual root custody release"));
        }
        for ex in std::iter::once(&v.executed).chain(v.started.as_deref()) {
            let a = &ex.action;
            let s = &a.select;
            if s.table != work.drop.target.table_uuid
                || s.principal != work.drop.principal
                || s.rank != rank
                || !a.actor.contains(&sub)
            {
                return Err(err(
                    "foreign retirement deployment, rank, or original subject",
                ));
            }
            a.actor
                .verify(
                    &a.actor.route,
                    &s.owner,
                    ex.at,
                    &c.tenant,
                    &policy,
                    marker.operator_signer_sha256,
                    self.provider,
                )
                .map_err(err)?;
            match a.action {
                Action::Start { ordinal, object }
                | Action::Witness {
                    ordinal, object, ..
                } => {
                    if !objects.iter().any(|o| {
                        o.ordinal == u32::from(ordinal)
                            && indexing::native::bm25::object_commitment(o) == object
                    }) {
                        return Err(err(
                            "retirement changed original qualified physical version",
                        ));
                    }
                }
                Action::Seal if rank as usize + 1 != graph.pages.len() => {
                    return Err(err("retirement skipped final physical rank"))
                }
                _ => {}
            }
        }
        let total = graph.pages.len() as u16;
        match &v.row {
            Cell::Reserved(s) | Cell::Recorded(Recorded { reservation: s, .. }) => {
                if s.width as usize != objects.len() || s.total != total {
                    return Err(err("retirement changed original rank width"));
                }
                let predecessor = if s.at.object > 0 {
                    Some(Position {
                        rank,
                        object: s.at.object - 1,
                    })
                } else if rank > 0 {
                    let first = self.native_receipt(
                        c,
                        Position {
                            rank: rank - 1,
                            object: 0,
                        },
                    )?;
                    Some(Position {
                        rank: rank - 1,
                        object: first.reservation.width - 1,
                    })
                } else {
                    None
                };
                if let Some(prev) = predecessor {
                    if self.native_receipt(c, prev)?.witnessed >= s.started {
                        return Err(err(
                            "Native retirement skipped or reordered a physical object",
                        ));
                    }
                }
            }
            Cell::Progress(p) => {
                if p.total != total {
                    return Err(err("retirement changed generation size"));
                }
                if let Action::Witness { ordinal, .. } = v.executed.action.action {
                    let last = self.native_receipt(
                        c,
                        Position {
                            rank,
                            object: ordinal,
                        },
                    )?;
                    let expected = if ordinal + 1 == last.reservation.width {
                        Position {
                            rank: rank + 1,
                            object: 0,
                        }
                    } else {
                        Position {
                            rank,
                            object: ordinal + 1,
                        }
                    };
                    if last.witnessed != revision || p.next != expected {
                        return Err(err(
                            "Native retirement next cursor is not its last actual receipt",
                        ));
                    }
                } else if p.next.rank != total
                    || self
                        .native_receipt(
                            c,
                            Position {
                                rank,
                                object: objects.len() as u8 - 1,
                            },
                        )?
                        .witnessed
                        >= revision
                {
                    return Err(err("Native retirement sealed before all original receipts"));
                }
            }
        }
        Ok(())
    }
}

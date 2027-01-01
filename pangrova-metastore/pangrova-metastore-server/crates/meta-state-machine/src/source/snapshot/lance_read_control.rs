// SPDX-License-Identifier: Apache-2.0
use super::*;
use meta_protocol::source::{lance::{read_control::{Cell,Grant,Phase},reader},training};
impl SourceSnapshotContext<'_,'_>{
 pub(super) fn check_lance_read_control(&mut self,at:u64,v:&Cell)->io::Result<()>{
    let g=self.generation;let peer=SourceCell::LanceBlobReadControl(Box::new(Cell{original:v.original.clone(),reverse:!v.reverse}));
    if !self.optional_record(peer.key(g).map_err(err)?)?.is_some_and(|r|r.revision==at && matches!(r.value,SourceRelativeValue::Source(c) if c==peer)){
        return Err(err("original Native read ticket lost its exact forward/reverse row"));
    }
    let t=&v.original.ticket;let r=&t.reader;
    match &t.grant{
      Grant::Sql(pin)=>{
        let SourceCell::LanceBlobReader(selected)=self.source(r.key(g).map_err(err)?)? else{return Err(err("Native read has no SQL read pin"))};
        let reader::Cell::Owner(p)=*selected else{return Err(err("wrong SQL pin kind"))};
        if p.intent!=*r || p.digest().map_err(err)?!=*pin{return Err(err("Native read pin belongs to another SQL grant"));}
      }
      Grant::Dataset{key,hold,lease,..}=>{
        let SourceCell::TrainingDataset(dataset)=self.source(key.key(g).map_err(err)?)? else{return Err(err("Native read has no original Dataset"))};
        let training::Cell::Version(row)=*dataset else{return Err(err("not the held Dataset version"))};
        if row.id!=*key || !row.holds.iter().any(|h|h.identity==*hold && h.phase==3 &&
           h.lance.as_ref().is_some_and(|v|v.snapshot==r.version)) || !row.control.reads.iter().any(|l|l.id==r.owner.execution_id &&
           l.identity==*lease && l.principal==r.actor.principal && l.owner==r.owner.owner_id && l.incarnation==r.owner.owner_incarnation &&
           l.fence==r.owner.fence as u64 && (l.status<3 || matches!(v.original.phase,Phase::Joined(_)))){
          return Err(err("Native read belongs to another Dataset lease or source"))}
      }
    }
    Ok(())
 }
}

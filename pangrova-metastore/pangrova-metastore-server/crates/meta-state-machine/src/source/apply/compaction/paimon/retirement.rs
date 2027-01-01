// SPDX-License-Identifier: Apache-2.0
//! A dead writer which never reserved, uploaded or proposed metadata cannot be resumed.
//! Only an independently leased successor can close it FAILED; all stage objects remain retained.
use super::*;
use meta_protocol::source::{compaction::{preparation,paimon::{retirement_key,ABANDONED}},maintenance as history};
use meta_storage::{ScanStart,StateFamily};

impl Transition<'_> {
    pub(super) fn abandon_paimon(&mut self,s:&mut Selected<'_,'_>,owner:&DdlExecutionOwner,cmd:&Command,first:&Page)
        ->Result<Vec<Change>,PlanError>{
        let original=&cmd.record;let id=&original.id;let g=s.generation;let rev=self.applied.index;
        let claim=cmd.claim.ok_or(PlanError::Denied)?;
        let run=s.paimon_retirable_run(id)?.ok_or_else(conflict)?;
        let Some(Cell::Objects(head,_))=s.compaction_cell(id.objects_key(g,None).map_err(err)?)? else{return Err(conflict());};
        if owner.fence<=run.fence() || claim.epoch<=run.epoch || head.id!=*id || head.group.is_some()
            || head.phase!=Phase::Writing || !head.slots.is_empty() || head.fingerprint!=original.fingerprint
            || head.input.snapshot_id!=original.parent_snapshot || first.id!=*id || first.attempts.is_empty()
            || first.settled.is_none(){return Err(conflict());}
        objects::authorize_original_paimon(s,&head,&run)?;
        let Some(Cell::Prefix(prefix))=s.compaction_cell(preparation::key(g,id,true).map_err(err)?)? else{return Err(conflict());};
        if prefix.first!=*id || prefix.plan!=first.plan || prefix.next.is_some() || prefix.issued!=prefix.pages {return Err(conflict());}
        let mut tail=id.clone();tail.ordinal=prefix.last_ordinal;
        let Some(Cell::Page{value:last,..})=s.compaction_cell(tail.key(g,None).map_err(err)?)? else{return Err(conflict());};
        if last.id!=tail || last.plan!=first.plan || last.next.is_some() || last.attempts.is_empty() || last.settled.is_none()
            || last.id.ordinal.checked_add(last.attempts.len() as u64)!=Some(prefix.next_ordinal){return Err(conflict());}
        // A nonzero chunk could arrive before chunk 1. Exclude the entire bounded part namespace.
        let lo=part_key(g,id,0).map_err(err)?;let mut hi=part_key(g,id,86).map_err(err)?;hi.push(0);
        let scan=s.view.state_cursor(StateFamily::State,ScanStart::Inclusive(&lo),Some(&hi)).map_err(err)?
            .next_page(1,s.max_bytes).map_err(err)?;
        if !scan.records.is_empty() || scan.has_more {return Err(conflict());}
        let current=s.compaction_cell(retirement_key(g,id).map_err(err)?)?;
        let index=history::Cell::Worker(id.run,Some(owner.fence));
        let Some(history::Cell::Worker(actual,prior))=s.maintenance_cell(index.key(g).map_err(err)?)? else{return Err(conflict());};
        if actual!=id.run{return Err(conflict());}
        let mut rows=Vec::new();
        let mut details=run.details.clone();
        if details.insert("compaction_recovery".into(),ABANDONED.into()).is_some(){return Err(conflict());}
        details.insert("paimon_compaction_fingerprint".into(),meta_common::hex::encode_lower(&original.fingerprint));
        match (&run.terminal,current,prior) {
            (None,None,None)=>{
                let t=self.cmd.observed_at;
                let micros=t.epoch_second.checked_mul(1_000_000).and_then(|n|n.checked_add(i64::from(t.nano/1000))).ok_or_else(conflict)?;
                let terminal=Terminal{state:2,time:micros,after:String::new(),details};
                rows.extend(super::super::super::maintenance::finish(s,run,&terminal,false)?);
            }
            (Some(done),Some(Cell::Paimon(prior)),Some(token)) if done.state==2 && done.after.is_empty() && done.details==details=>{
                let Evidence::Retired(fence,old)=prior.value else{return Err(conflict());};
                if prior.id!=*id || prior.fingerprint!=original.fingerprint || prior.parent_snapshot!=original.parent_snapshot
                    || fence!=token || !(fence<owner.fence && old.epoch<claim.epoch && old.attempt!=claim.attempt
                        || fence==owner.fence && old==claim) {return Err(conflict());}
            }
            _=>return Err(conflict()),
        }
        rows.push(index);
        let mut changes=source_rows(g,rev,rows.into_iter().map(|c|SourceCell::TableMaintenance(Box::new(c))).collect())?;
        let recorded=Record{value:Evidence::Retired(owner.fence,claim),..original.clone()};
        changes.push(put(g,rev,Cell::Paimon(Box::new(recorded)))?);
        Ok(changes)
    }
}

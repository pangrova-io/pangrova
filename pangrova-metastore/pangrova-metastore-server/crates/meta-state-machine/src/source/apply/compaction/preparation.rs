// SPDX-License-Identifier: Apache-2.0
//! No Worker slot or dispatch may be allocated while the SDK is still discovering its contiguous original prefix.
use super::*;
use meta_protocol::source::compaction::{preparation::{self, Prepared}, objects::Phase, PageId};
use sha2::{Digest, Sha256};

fn first(id:&PageId)->PageId { let mut first=id.clone();first.ordinal=0;first }

fn ledger(selected:&mut Selected<'_,'_>, id:&PageId)
        ->Result<Option<Box<meta_protocol::source::compaction::objects::Ledger>>,PlanError> {
    let key=first(id).objects_key(selected.generation,None).map_err(err)?;
    match selected.compaction_cell(key)? {
        Some(Cell::Objects(row,_)) if row.phase != Phase::Iceberg && !row.phase.lance() => Ok(Some(row)),
        Some(Cell::Objects(..)) => Ok(None),
        None if !selected.exhausted => {
            let run=selected.open_compaction(id)?.ok_or(PlanError::Denied)?;
            // A format-prefixed admitted native cut without its signed ledger may not drop into a generic issue.
            if run.before.starts_with("paimon-publication-v1:") {return Err(PlanError::Denied);}
            Ok(None)
        },
        _=>Err(conflict()),
    }
}

pub(super) fn append(selected:&mut Selected<'_,'_>, page:&Prepared, at:u64)->Result<Vec<Change>,PlanError> {
    let g=selected.generation;
    let head=ledger(selected,&page.id)?.ok_or(PlanError::Denied)?;
    if head.id!=first(&page.id) || head.group.is_some() || head.phase!=Phase::Admitted || !head.slots.is_empty() {
        return Err(conflict());
    }
    objects::authorize_paimon(selected,&head)?;
    let policy=selected.source_policy()?.ok_or(PlanError::Denied)?;
    let frames=&policy.frame_provider;
    let tenant=Sha256::digest(format!("table-maintenance/{}",uuid(&page.id.table)).as_bytes());
    let run=Sha256::digest(uuid(&page.id.run).as_bytes());
    let hex=meta_common::hex::encode_lower;
    let expected=format!("{}/task-window/{}/{}/page/{}.pb",frames.key_prefix,hex(&tenant),hex(&run),hex(&page.original.content_sha256));
    if frames.purpose_mask & meta_protocol::source::input::FrameProviderPolicy::TASK_WINDOW_PURPOSE == 0
        || frames.provider != page.original.provider || frames.scope_sha256 != page.original.scope_sha256
        || page.original.object_key != expected { return Err(PlanError::Denied); }
    let pk=preparation::key(g,&page.id,true).map_err(err)?;
    let tail=match selected.compaction_cell(pk)? {
        Some(Cell::Prefix(p))=>Some(p),None=>None,_=>return Err(conflict()),
    };
    if let Some(actual)=selected.compaction_cell(preparation::key(g,&page.id,false).map_err(err)?)? {
        if actual==Cell::Prepared(Box::new(page.clone())) && tail.is_some() && !selected.exhausted { return Ok(vec![]); }
        return Err(conflict());
    }
    let next=page.advance(tail.as_ref()).ok_or_else(conflict)?;
    if selected.compaction_cell(page.id.key(g,None).map_err(err)?)?.is_some() || selected.exhausted { return Err(conflict()); }
    Ok(vec![put(g,at,Cell::Prepared(Box::new(page.clone())))?,put(g,at,Cell::Prefix(next))?])
}

pub(super) fn issue(selected:&mut Selected<'_,'_>, page:&Page, replay:bool, at:u64)->Result<Vec<Change>,PlanError>{
    let g=selected.generation;
    let Some(head)=ledger(selected,&page.id)? else { return Ok(vec![]); };
    objects::authorize_paimon(selected,&head)?;
    let Some(Cell::Prefix(mut prefix))=selected.compaction_cell(preparation::key(g,&page.id,true).map_err(err)?)?
        else { return Err(conflict()); };
    if prefix.next.is_some() || prefix.plan!=page.plan || prefix.first!=first(&page.id) {return Err(conflict());}
    let pk=preparation::key(g,&page.id,false).map_err(err)?;
    let staged=selected.compaction_cell(pk.clone())?;
    if selected.exhausted {return Err(conflict());}
    if replay {
        return if staged.is_none() && prefix.issued>0 {Ok(vec![])} else {Err(conflict())};
    }
    let Some(Cell::Prepared(original))=staged else {return Err(conflict());};
    if !original.matches(page) || prefix.issued>=prefix.pages {return Err(conflict());}
    prefix.issued+=1;
    if page.next.is_none() != (prefix.issued==prefix.pages) {return Err(conflict());}
    Ok(vec![Change::Delete(pk), put(g,at,Cell::Prefix(prefix))?])
}

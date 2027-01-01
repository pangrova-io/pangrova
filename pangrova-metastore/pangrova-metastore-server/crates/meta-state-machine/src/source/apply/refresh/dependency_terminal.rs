// SPDX-License-Identifier: Apache-2.0
//! The original dependency or interval native writer's elected fragment, not a generic
//! successful SQL window or a caller-provided hash. Its exact original signed
//! approval/roster/dispatch and independently committed report remain in the
//! bounded task window while the original reader still holds the source.
use super::*;
use meta_protocol::{
    managed::format::{ManagedFormatWrite,PrivateNativeRequest,PrivateNativeTerminal},
    source::materialization::{RetainedRole,OriginalSourceProof},
    task::window::{execution_roots_range,task_window_root_key,task_window_slot_key,task_window_slots_range,TaskWindowRoot,TaskWindowSlot},
};
use meta_storage::{ScanStart, StateFamily};

/// Read the only original window and account for its real root/slot selected
/// preimages in the same publication batch. The one-record look-ahead proves
/// neither another writer window nor another output slot was elected.
fn sole(
    selected: &mut Selected<'_, '_>, range:(Vec<u8>,Vec<u8>),
) -> io::Result<Option<(Vec<u8>,Vec<u8>)>> {
    if !selected.has_record_capacity() || selected.bytes>=selected.max_bytes {return Ok(None)}
    let page=selected.view.state_cursor(StateFamily::State,ScanStart::Inclusive(&range.0),Some(&range.1))
        .map_err(err)?.next_page(1,selected.max_bytes-selected.bytes).map_err(err)?;
    let Some(row)=page.records.into_iter().next() else{return Ok(None)};
    if page.has_more {return Ok(None)}
    let key=row.key;
    let Some(raw)=selected.cache_preimage((Family::State,key.clone()),Some(row.value))?.cloned() else{return Ok(None)};
    Ok(Some((key,raw)))
}

pub(super) fn capture(
    selected:&mut Selected<'_, '_>,refresh:&Refresh,request:&PrivateNativeRequest,write:&ManagedFormatWrite,
    route:&MetaScopeRoute,now:InstantValue,provider:&rustls::crypto::CryptoProvider,
)->io::Result<Option<PrivateNativeTerminal>>{
    let req=&refresh.request;
    let g=selected.generation;
    let Some((frozen,Cell::Refresh{original,retained_target_sha256:Some(target_digest),retained_interval_sha256,..}))=
        selected.table_cell::<Cell>(refresh_key(g,&req.owner.execution_id).map_err(err)?)?
        else{return Ok(None)};
    if original.as_ref()!=refresh||request.freeze_revision!=frozen||request.redo_committed_at>selected.applied.index
        ||!request.original.matches_refresh(refresh).map_err(err)?{return Ok(None)}
    let Some((target_at,Cell::RetainedSource(target)))=selected.table_cell::<Cell>(
        super::super::retained::selected_key(g,&req.owner.execution_id,RetainedRole::Target)?)?
        else{return Ok(None)};
    if target.role!=RetainedRole::Target||target.released.is_some()||target_at!=target.held_at.index
        ||target.original_digest().map_err(err)?!=target_digest||!target.matches_refresh(refresh)
        ||target.owner!=req.owner||target.acceptance!=req.acceptance||target.subject!=req.identity.subject
        ||target.incarnation!=req.identity.incarnation{return Ok(None)}
    let hold=target.hold().map_err(err)?;
    if selected.table_cell::<Cell>(hold.key(g).map_err(err)?)?!=Some((target_at,Cell::RetainedHold(Box::new(hold)))){
        return Ok(None)
    }
    let (read_revision,source_cut,preparation)=if let Some(binding)=refresh.dependency.as_ref(){
        let Some((pin,row,_))=super::super::dependency_seed::selected(selected,&refresh.seed(),now)? else{return Ok(None)};
        if row.intent.digest().map_err(err)?!=binding.reader_intent_sha256||target_at!=frozen{return Ok(None)}
        (pin,row.intent.publication_revision,None)
    }else if refresh.interval.is_some(){
        let Some((p,actual,_,_))=super::super::interval_preparation::current(&refresh.seed(),selected,route,now,provider,true)?
            else{return Ok(None)};
        if p.consumed_at.map(|v|v.index)!=Some(frozen)||actual!=*target||retained_interval_sha256!=Some(p.roster_sha256){
            return Ok(None)
        }
        (p.held_at.index,p.original.publication_revision,Some(p))
    }else{
        if target_at!=frozen||target.logical.is_some()||!matches!((&target.proof,target.snapshot),
            (OriginalSourceProof::Native{..},Some(_))|(OriginalSourceProof::Empty{..},None)){return Ok(None)}
        (frozen,frozen,None)
    };
    let Some((key,root_raw))=sole(selected,execution_roots_range(g,&req.owner.execution_id).map_err(err)?)?
        else{return Ok(None)};
    let (revision,root)=TaskWindowRoot::decode(&root_raw).map_err(err)?;
    prior(revision,selected.previous)?;
    if task_window_root_key(g,&root.identity).map_err(err)?!=key{return Ok(None)}
    let Some((key,slot_raw))=sole(selected,task_window_slots_range(g,&root.identity).map_err(err)?)? else{return Ok(None)};
    let (at,slot)=TaskWindowSlot::decode(&slot_raw).map_err(err)?;
    if at!=revision||slot.identity!=root.identity||task_window_slot_key(g,&root.identity,0).map_err(err)?!=key{return Ok(None)}
    let terminal=PrivateNativeTerminal{root:root_raw,slot:slot_raw,original_read_revision:read_revision,
        original_publication_cut:source_cut,retained_target_sha256:target_digest,retained_interval_sha256};
    if terminal.require_source(refresh,&target,preparation.as_ref(),request,write).is_err()||selected.exhausted{return Ok(None)}
    Ok(Some(terminal))
}

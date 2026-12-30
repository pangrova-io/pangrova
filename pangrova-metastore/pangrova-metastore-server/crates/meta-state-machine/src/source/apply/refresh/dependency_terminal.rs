// SPDX-License-Identifier: Apache-2.0
//! The original dependency or interval native writer's elected fragment, not a generic
//! successful SQL window or a caller-provided hash. Its exact original signed
//! approval/roster/dispatch and independently committed report remain in the
//! bounded task window while the original reader still holds the source.
use super::*;
use meta_protocol::{
    managed::format::ManagedFormatJournal,
    source::materialization::{
        dependency_elected_fragments, dependency_window_digests, dependency_writer_binding,
        interval_window_digests,interval_writer_binding,full_window_digests,full_source_sha256,full_writer_binding,
        RetainedRole,OriginalSourceProof,
    },
    task::window::{
        completion_report_digest, execution_roots_range, task_window_root_key,
        task_window_slot_key, task_window_slots_range, TaskWindowAttemptState,
        TaskWindowDrainState, TaskWindowOutcome, TaskWindowRoot, TaskWindowSinkContract,
        TaskWindowSlot, TaskWindowState,
    },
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

pub(super) fn matches(
    selected:&mut Selected<'_, '_>,refresh:&Refresh,journal:&ManagedFormatJournal,
    route:&MetaScopeRoute,now:InstantValue,provider:&rustls::crypto::CryptoProvider,
)->io::Result<bool>{
    let req=&refresh.request;
    let g=selected.generation;
    let Some((frozen,Cell::Refresh{original,retained_target_sha256,..}))=selected.table_cell::<Cell>(refresh_key(g,&req.owner.execution_id).map_err(err)?)?
        else{return Ok(false)};
    if original.as_ref()!=refresh{return Ok(false)}
    let reservation=refresh.operation_id().map_err(err)?.try_into().map_err(|_|err("invalid original refresh operation digest"))?;
    let (expected_source,writer,purpose)=if let Some(binding)=refresh.dependency.as_ref(){
        let Some((pin,row,_))=super::super::dependency_seed::selected(selected,&refresh.seed(),now)? else{return Ok(false)};
        let source=row.intent.digest().map_err(err)?;
        if source!=binding.reader_intent_sha256{return Ok(false)}
        (source,dependency_writer_binding(reservation,journal.write.write_output_binding_sha256,
            journal.write.authorization_receipt_sha256,pin,row.intent.publication_revision).map_err(err)?,1u8)
    }else if refresh.interval.is_some(){
        let Some((preparation,_,_,_))=super::super::interval_preparation::current(&refresh.seed(),selected,route,now,provider,true)?
            else{return Ok(false)};
        if preparation.consumed_at.map(|v|v.index)!=Some(frozen){return Ok(false)}
        (preparation.original.digest().map_err(err)?,
            interval_writer_binding(reservation,journal.write.write_output_binding_sha256,
                journal.write.authorization_receipt_sha256,preparation.held_at.index,
                preparation.original.publication_revision).map_err(err)?,2)
    }else{
        let Some((at,Cell::RetainedSource(row)))=selected.table_cell::<Cell>(super::super::retained::selected_key(g,&req.owner.execution_id,RetainedRole::Target)?)?
            else{return Ok(false)};
        if at!=frozen||row.held_at.index!=frozen||row.released.is_some()||row.role!=RetainedRole::Target
            ||row.logical.is_some()||row.owner!=req.owner||row.acceptance!=req.acceptance
            ||row.subject!=req.identity.subject||row.incarnation!=req.identity.incarnation||!row.matches_refresh(refresh)
            ||retained_target_sha256!=Some(row.original_digest().map_err(err)?){return Ok(false)}
        let empty=match (&row.proof,row.snapshot){
            (OriginalSourceProof::Native{..},Some(_))=>false,
            (OriginalSourceProof::Empty{..},None)=>true,
            _=>return Ok(false),
        };
        let source=full_source_sha256(empty,row.source.table_uuid,row.head_revision,row.snapshot.unwrap_or(0),
            row.head_sha256,row.proof_digest()).map_err(err)?;
        (source,full_writer_binding(empty,reservation,journal.write.write_output_binding_sha256,
            journal.write.authorization_receipt_sha256,source).map_err(err)?,if empty{4}else{3})
    };
    let Some((key,raw))=sole(selected,execution_roots_range(g,&req.owner.execution_id).map_err(err)?)?
        else{return Ok(false)};
    let (revision,root)=TaskWindowRoot::decode(&raw).map_err(err)?;
    prior(revision,selected.previous)?;
    let original=match purpose{
        1=>dependency_window_digests(&root.identity.window_id).map_err(err)?,
        2=>interval_window_digests(&root.identity.window_id).map_err(err)?,
        _=>full_window_digests(&root.identity.window_id).map_err(err)?
            .filter(|(empty,..)|*empty==(purpose==4)).map(|(_,source,writer,approval)|(source,writer,approval)),
    };
    let Some((reader,original_writer,_signed_approval))=original else{return Ok(false)};
    if task_window_root_key(g,&root.identity).map_err(err)?!=key
        || reader!=expected_source
        || writer!=original_writer || root.identity.execution_id!=req.owner.execution_id
        || root.owner_fence.execution_id!=req.owner.execution_id
        || root.owner_fence.owner_id!=req.owner.owner_id || root.owner_fence.owner_incarnation!=req.owner.owner_incarnation
        || root.owner_fence.fencing_token!=req.owner.fence
        || root.identity.attempt_number!=1 || root.opened_revision<=frozen
        || revision<=root.opened_revision || revision>=journal.created.index
        || !journal.created.at_or_before(selected.applied)
        || root.state!=TaskWindowState::Complete || !root.released || root.coverage.bits!=1 || root.confirmed_frontier!=1
        || root.quota.slot_count!=1 || root.quota.reserved_credits!=1 || root.roster.expected_slots!=1
        || root.slots_reserved!=1 || root.credits_used!=0
        || root.roster.manifest.content_sha256!=root.roster.plan_roster_sha256
        || root.roster.manifest.size_bytes<=42 || root.roster.manifest.size_bytes>3110 {
        return Ok(false);
    }
    let Some((key,raw))=sole(selected,task_window_slots_range(g,&root.identity).map_err(err)?)? else{return Ok(false)};
    let (at,slot)=TaskWindowSlot::decode(&raw).map_err(err)?;
    if at!=revision || task_window_slot_key(g,&root.identity,0).map_err(err)?!=key || slot.identity!=root.identity
        ||slot.slot_index!=0||slot.sink!=TaskWindowSinkContract::ExternalWrites{return Ok(false)}
    root.validate_with_slots(std::slice::from_ref(&slot)).map_err(err)?;
    let [attempt]=slot.attempts.as_slice() else{return Ok(false)};
    let (Some(dispatch),Some(terminal))=(&attempt.dispatch,&attempt.terminal) else{return Ok(false)};
    let (Some(fragment),Some(report))=(terminal.native_fragment_sha256,terminal.output_manifest.as_ref()) else{return Ok(false)};
    if attempt.attempt_number!=1 || attempt.attempt_id!=slot.roster_entry_sha256[..16]
        || attempt.state!=TaskWindowAttemptState::Completed || !attempt.credit_released
        || attempt.credit_cost!=1 || attempt.supersedes.is_some() || dispatch.worker.is_none()
        || dispatch.task_id!=slot.task_id || dispatch.plan_roster_sha256!=root.roster.plan_roster_sha256
        || dispatch.worker_incarnation_sha256!=root.roster.participant_set_sha256
        || terminal.outcome!=TaskWindowOutcome::Finished || terminal.drain_state!=TaskWindowDrainState::Drained
        || terminal.winning_attempt_number!=Some(1) || terminal.coverage.bits!=1
        || report.size_bytes<=0 || report.size_bytes>meta_protocol::source::materialization::MAX_DEPENDENCY_REPORT_BYTES as i64
        || report==&root.roster.manifest
        || terminal.report_sha256!=completion_report_digest(&root.identity,0,1,attempt.attempt_id,dispatch.request_checksum,&slot.task_id,terminal).map_err(err)?
        || dependency_elected_fragments(fragment).map_err(err)?!=journal.write.elected_fragments_sha256 {
        return Ok(false);
    }
    Ok(!selected.exhausted)
}

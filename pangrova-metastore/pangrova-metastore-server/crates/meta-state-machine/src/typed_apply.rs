//! Concrete sole typed RenewOwned state transition bridge. Reads only the
//! selected generation from one pinned GroupDb view and stages exact original
//! preimages/changes/receipt in the caller's one state/progress batch.
use std::{collections::BTreeMap,io};
use meta_storage::{AtomicBatch,BatchLimits,Family,ReadView,ScanStart,StateFamily};
use meta_protocol::{
    command_model::{TypedCommand,TypedResponse,RenewalRejection},
    state_model::{self,AnchorState,OwnerIndex,ReceiptBudget,RenewalInput,OperationReceipt},
    storage_model::{max_encoded_envelope_bytes,PersistedLogId},
};
fn err(msg:&'static str)->io::Error{io::Error::new(io::ErrorKind::InvalidData,msg)}
fn ioerr(e:impl std::fmt::Display)->io::Error{io::Error::other(e.to_string())}

#[derive(Clone,Copy)]
pub struct ApplyLimits {
    pub max_anchors:usize,
    pub max_receipt_bytes:usize,
    pub scan_records:usize,
    pub scan_bytes:usize,
}
impl ApplyLimits {
    pub fn validate(self)->io::Result<()> {
        if self.max_anchors==0||self.max_anchors.checked_add(1).is_none()
            ||self.max_receipt_bytes==0||self.scan_records==0||self.scan_bytes==0 {
            return Err(err("invalid local typed apply limits"))
        }
        Ok(())
    }
    pub fn require_committed_budget(self,budget:&ReceiptBudget)->io::Result<()> {
        if usize::try_from(budget.max_roster_anchors).map_err(ioerr)?>self.max_anchors
            ||usize::try_from(budget.max_receipt_payload).map_err(ioerr)?>self.max_receipt_bytes{
            return Err(err("local physical capacity cannot serve committed scope receipt policy"))
        }
        Ok(())
    }

    pub fn require_physical(self,batch:BatchLimits,membership_payload:usize)->io::Result<()> {
        self.validate()?;
        // Conservative upper bound across all original owner preimages and
        // possible changed primary/index writes, plus exact route/clock/
        // receipt and generation/progress/membership compares and writes.
        // Admission checks actual configured physical limit; nothing is
        // allocated here. Oversized local config fails before state claim.
        let n=self.max_anchors.checked_add(1).ok_or_else(||err("owner roster bound overflow"))?;
        let entries=n.checked_mul(4).and_then(|v|v.checked_add(14))
            .ok_or_else(||err("apply operation bound overflow"))?;
        let key=state_model::max_state_key_bytes();
        let value=state_model::max_state_value_bytes().map_err(ioerr)?
            .max(max_encoded_envelope_bytes(self.max_receipt_bytes).map_err(ioerr)?)
            .max(max_encoded_envelope_bytes(membership_payload).map_err(ioerr)?);
        let record=key.checked_add(value).ok_or_else(||err("apply record byte bound overflow"))?;
        let bytes=entries.checked_mul(record).ok_or_else(||err("apply byte bound overflow"))?;
        if !batch.covers(entries,key,value,bytes)
            || self.scan_bytes<record
            || !batch.covers(self.scan_records,key,value,self.scan_bytes){
            return Err(err("configured physical limits do not cover complete typed apply/capacity rejection"))
        }
        Ok(())
    }

}
fn prior(rev:u64,previous:Option<u64>)->io::Result<()> {
    // Explicit isolated initial baseline uses revision 0; no future durable
    // value may be visible beyond the exact current applied metadata boundary.
    if rev>previous.unwrap_or(0){return Err(err("state value revision exceeds selected applied boundary"))}
    Ok(())
}
fn need(view:&ReadView<'_>,family:Family,key:&[u8],message:&'static str)->io::Result<Vec<u8>>{
    view.read(family,key).map_err(ioerr)?.ok_or_else(||err(message))
}
struct Original {
    index_key:Vec<u8>, index:OwnerIndex,
    anchor_key:Vec<u8>, anchor:AnchorState,
}

pub fn stage(view:&ReadView<'_>,generation:u64,command:&TypedCommand,
    applied:PersistedLogId,previous_id:Option<PersistedLogId>,batch:&mut AtomicBatch,limits:ApplyLimits,snapshot_limits:meta_protocol::snapshot_model::SnapshotLimits)->io::Result<TypedResponse>{
    let revision=applied.index;let previous=previous_id.map(|v|v.index);
    limits.validate()?;
    if let TypedCommand::RootRecoveryAnchor(c)=command{return super::root_recovery_anchor_apply::stage(view,generation,previous_id,applied,c,batch,snapshot_limits.membership);}
    if let TypedCommand::CoordinatorMembership(c)=command{return super::coordinator_membership_apply::stage(view,generation,previous_id,applied,c,batch,snapshot_limits.membership);}
    if let TypedCommand::RootScope(c)=command{return super::root_scope_apply::stage(view,generation,previous_id,applied,c,batch,limits,snapshot_limits);}
    if let TypedCommand::RootActor(c)=command{return super::root_actor_apply::stage_root_actor(view,generation,previous_id,revision,c,batch);}
    if let TypedCommand::SnapshotInstallGrant(c)=command{return super::snapshot_admin_apply::stage_grant(view,generation,previous_id,applied,c,batch,snapshot_limits.membership);}
    if let TypedCommand::SnapshotArchiveAdminRole(c)=command{return super::snapshot_admin_apply::stage_role(view,generation,previous_id,applied,c,batch,snapshot_limits.membership);}
    if let TypedCommand::ArchiveControl(c)=command{return super::archive_control_apply::stage_archive_control(view,generation,previous_id,applied,c,batch,limits,snapshot_limits);}
    // The root recovery anchor is owned only by its authenticated typed
    // command. Generic owner-ID renewal cannot bypass this root role gate.
    if let TypedCommand::RenewOwned(c)=command{if c.route.scope_id==meta_protocol::root_directory_model::ROOT_DIRECTORY_SCOPE{return Ok(TypedResponse::Rejected{operation_id:c.intent.operation_id.clone(),intent_sha256:c.intent_sha256,applied_revision:revision,reason:meta_protocol::command_model::RenewalRejection::StaleRoute})}}
    if let Some(response)=super::archive_admission_apply::gate_normal(view,generation,previous,revision,command,batch)?{return Ok(response)}
    match command {
        TypedCommand::ArchiveControl(_)|TypedCommand::RootActor(_)|TypedCommand::RootGenesis(_)|TypedCommand::RootGenesisReady(_)|TypedCommand::RootGenesisRetention(_)|TypedCommand::SnapshotInstallGrant(_)|TypedCommand::SnapshotArchiveAdminRole(_)|TypedCommand::RootScope(_)|TypedCommand::CoordinatorMembership(_)|TypedCommand::RootRecoveryAnchor(_)=>return Err(err("control unexpectedly entered normal planner")),
        TypedCommand::Worker(cmd)=>super::worker_apply::stage_worker(view,generation,cmd,applied,previous_id,batch,
            super::worker_apply::WorkerApplyLimits{max_receipt_payload:limits.max_receipt_bytes}).map(TypedResponse::Worker),
        TypedCommand::RenewOwned(cmd)=>{
            cmd.validate().map_err(ioerr)?;
            let s=&cmd.intent.scope_id;
            let route_key=state_model::route_key(generation,s).map_err(ioerr)?;
            let route_raw=view.read(Family::State,&route_key).map_err(ioerr)?;
            batch.compare(Family::State,&route_key,route_raw.as_deref()).map_err(ioerr)?;
            let Some(route_raw)=route_raw else{
                return state_model::stale_route_response(cmd,revision).map_err(ioerr)
            };
            let (route_rev,route,activation)=state_model::decode_route(&route_raw).map_err(ioerr)?;
            prior(route_rev,previous)?;
            if route.scope_id!=*s{return Err(err("durable route key/scope mismatch"))}
            if route!=cmd.route||activation!=cmd.activation_version{
                return state_model::stale_route_response(cmd,revision).map_err(ioerr)
            }
            let clock_key=state_model::clock_key(generation,s).map_err(ioerr)?;
            let clock_raw=need(view,Family::State,&clock_key,"provisioned route missing original clock floor")?;
            let (clock_rev,clock_floor)=state_model::decode_clock(&clock_raw).map_err(ioerr)?;
            prior(clock_rev,previous)?;
            batch.compare(Family::State,&clock_key,Some(&clock_raw)).map_err(ioerr)?;

            let budget_key=state_model::receipt_budget_key(generation,s).map_err(ioerr)?;
            let budget_raw=need(view,Family::State,&budget_key,"provisioned scope missing committed receipt budget")?;
            let (budget_rev,budget)=ReceiptBudget::decode(&budget_raw).map_err(ioerr)?;
            prior(budget_rev,previous)?;
            limits.require_committed_budget(&budget)?;
            let max_anchors=usize::try_from(budget.max_roster_anchors).map_err(ioerr)?;
            let max_receipt=usize::try_from(budget.max_receipt_payload).map_err(ioerr)?;
            batch.compare(Family::State,&budget_key,Some(&budget_raw)).map_err(ioerr)?;
            let receipt_key=state_model::receipt_key(generation,s,&cmd.intent.operation_id).map_err(ioerr)?;
            let receipt_raw=view.read(Family::Auxiliary,&receipt_key).map_err(ioerr)?;
            batch.compare(Family::Auxiliary,&receipt_key,receipt_raw.as_deref()).map_err(ioerr)?;
            let operation=receipt_raw.as_ref().map(|raw|state_model::decode_operation_receipt(raw,max_receipt,max_anchors))
                .transpose().map_err(ioerr)?;
            if let Some(r)=&operation {
                prior(r.applied_revision().map_err(ioerr)?,previous)?;
                if r.operation_id().map_err(ioerr)?!=cmd.intent.operation_id.as_slice(){return Err(err("shared receipt key mismatch"))}
                if matches!(r,OperationReceipt::Worker(_)|OperationReceipt::RootActor(_)|OperationReceipt::RootScope(_)|OperationReceipt::CoordinatorMembership(_)|OperationReceipt::RootRecoveryAnchor(_)){
                    if r.intent_sha256().map_err(ioerr)?==cmd.intent_sha256{return Err(err("shared receipt type differs for exact intent"))}
                    return Ok(TypedResponse::Rejected{operation_id:cmd.intent.operation_id.clone(),intent_sha256:cmd.intent_sha256,
                        applied_revision:revision,reason:RenewalRejection::Conflict});
                }
            }
            let receipt=match &operation{
                Some(OperationReceipt::Renewal(r))=>Some(r),
                None=>None,
                _=>return Err(err("unexpected shared receipt kind after conflict decision")),
            };

            let mut originals=BTreeMap::new();
            if receipt.is_none(){
                let (start,end)=state_model::owner_index_range(generation,s,&cmd.intent.owner_id,&cmd.intent.owner_incarnation).map_err(ioerr)?;
                let mut cursor=view.state_cursor(StateFamily::Auxiliary,ScanStart::Inclusive(&start),Some(&end)).map_err(ioerr)?;
                let maximum=max_anchors.checked_add(1).ok_or_else(||err("roster bound overflow"))?;
                loop{
                    let remaining=maximum.checked_sub(originals.len()).ok_or_else(||err("roster bound overflow"))?;
                    if remaining==0{break}
                    let page=cursor.next_page(remaining.min(limits.scan_records),limits.scan_bytes).map_err(ioerr)?;
                    if page.records.is_empty()&&page.has_more{return Err(err("owner index cursor made no progress"))}
                    for row in page.records {
                        let id=state_model::decode_owner_index_key(generation,s,&cmd.intent.owner_id,&cmd.intent.owner_incarnation,&row.key).map_err(ioerr)?;
                        let (index_rev,index)=OwnerIndex::decode(&row.value).map_err(ioerr)?;
                        prior(index_rev,previous)?;
                        let anchor_key=state_model::anchor_key(generation,s,&id).map_err(ioerr)?;
                        let anchor_raw=need(view,Family::State,&anchor_key,"owner index missing exact anchor")?;
                        let(anchor_rev,anchor)=AnchorState::decode(&anchor_raw).map_err(ioerr)?;
                        prior(anchor_rev,previous)?;
                        if anchor.anchor.execution_id!=id||anchor.anchor.owner_id!=cmd.intent.owner_id
                            ||anchor.anchor.owner_incarnation!=cmd.intent.owner_incarnation
                            ||index.token!=anchor.anchor.fencing_token||index.version!=anchor.version
                            ||anchor_rev!=index_rev{
                            return Err(err("owner index differs from exact primary anchor"))
                        }
                        // Key framing orders by length prefix: canonical response
                        // order instead explicitly sorts the real decoded IDs.
                        batch.compare(Family::Auxiliary,&row.key,Some(&row.value)).map_err(ioerr)?;
                        batch.compare(Family::State,&anchor_key,Some(&anchor_raw)).map_err(ioerr)?;
                        if originals.insert(id,Original{index_key:row.key,index,anchor_key,anchor}).is_some(){
                            return Err(err("duplicate owner index identity"))
                        }
                    }
                    if !page.has_more{break}
                    if originals.len()==maximum{break}
                }
            }
            let roster=originals.values().map(|v|(v.anchor.clone(),v.index)).collect::<Vec<_>>();
            let plan=state_model::plan_renew_owned(RenewalInput{route:&route,activation_version:activation,
                clock_floor,roster:&roster,existing_receipt:receipt,receipt_budget:&budget},cmd,revision).map_err(ioerr)?;
            for next in &plan.changes {
                let original=originals.get(&next.anchor.execution_id).ok_or_else(||err("planner emitted unrostered primary"))?;
                // Exact old compare preimages already staged; no replacement of
                // identity or original provider/drain/quality fields.
                let mut expected=original.anchor.clone();
                expected.version=expected.version.checked_add(1).ok_or_else(||err("anchor version overflow"))?;
                expected.anchor.expires_at=next.anchor.expires_at;
                if &expected!=next{return Err(err("planner changed immutable anchor fields"))}
                batch.put(Family::State,&original.anchor_key,&next.encode(revision).map_err(ioerr)?).map_err(ioerr)?;
                let new_index=OwnerIndex{token:next.anchor.fencing_token,version:next.version};
                batch.put(Family::Auxiliary,&original.index_key,&new_index.encode(revision).map_err(ioerr)?).map_err(ioerr)?;
            }
            match (&plan.receipt_to_write,plan.new_receipt_budget){
                (Some(new_receipt),Some(next_budget))=>{
                    if receipt_raw.is_some(){return Err(err("planner attempted to overwrite immutable receipt"))}
                    if new_receipt.response!=plan.response||new_receipt.absolute_deadline!=cmd.intent.absolute_deadline
                        ||new_receipt.operation_id().map_err(ioerr)?!=cmd.intent.operation_id.as_slice(){
                        return Err(err("planner receipt differs from original exact operation"))
                    }
                    let value=state_model::encode_receipt(new_receipt,max_receipt).map_err(ioerr)?;
                    let bytes=u64::try_from(receipt_key.len().checked_add(value.len()).ok_or_else(||err("receipt byte overflow"))?).map_err(ioerr)?;
                    if budget.admit(s,new_receipt).map_err(ioerr)?!=Some(next_budget)
                        ||budget.used_bytes.checked_add(bytes)!=Some(next_budget.used_bytes)
                        ||budget.used_count.checked_add(1)!=Some(next_budget.used_count){
                        return Err(err("planner quota differs from exact encoded receipt occupancy"))
                    }
                    batch.put(Family::Auxiliary,&receipt_key,&value).map_err(ioerr)?;
                    batch.put(Family::State,&budget_key,&next_budget.encode(revision).map_err(ioerr)?).map_err(ioerr)?;
                }
                (None,None)=>{
                    if !plan.changes.is_empty(){return Err(err("unadmitted or replayed operation proposed anchor changes"))}
                }
                _=>return Err(err("receipt and occupancy update must be one atomic pair")),
            }
            if let Some(floor)=plan.new_clock_floor{
                batch.put(Family::State,&clock_key,&state_model::encode_clock(floor,revision).map_err(ioerr)?).map_err(ioerr)?;
            }
            Ok(plan.response)
        }
    }
}

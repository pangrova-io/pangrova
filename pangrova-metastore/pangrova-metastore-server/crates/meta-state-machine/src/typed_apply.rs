//! Concrete sole typed RenewOwned state transition bridge. Reads only the
//! selected generation from one pinned GroupDb view and stages exact original
//! preimages/changes/receipt in the caller's one state/progress batch.
use std::io;
use meta_storage::{AtomicBatch,BatchLimits,ReadView,Family};
use meta_protocol::{
    command_model::{TypedCommand,TypedResponse},
    state_model::{self,ReceiptBudget},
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
pub fn stage(view:&ReadView<'_>,generation:u64,command:&TypedCommand,
    applied:PersistedLogId,previous_id:Option<PersistedLogId>,batch:&mut AtomicBatch,limits:ApplyLimits,snapshot_limits:meta_protocol::snapshot_model::SnapshotLimits,entry_limits:meta_protocol::entry_model::EntryLimits,provider:&rustls::crypto::CryptoProvider)->io::Result<TypedResponse>{
    let revision=applied.index;let previous=previous_id.map(|v|v.index);
    limits.validate()?;
    if let TypedCommand::FloorAdvance(c)=command{return super::floor_advance_apply::stage(view,generation,previous_id,applied,c,batch,snapshot_limits);}
    if let TypedCommand::QueryJournal(c)=command{
      if matches!(&c.intent,meta_protocol::query_journal_command::QueryJournalIntent::QualifyProvider{..}){return super::source_authority_apply::query_journal_apply::stage_pending_qualification(view,generation,previous_id,applied,c,batch,snapshot_limits,provider)}
      return super::source_authority_apply::query_journal_apply::stage_query_journal(view,generation,previous_id,applied,c,batch,limits,snapshot_limits,provider);
    }
    if let TypedCommand::ExecutionOwner(c)=command{return super::execution_owner_apply::stage(view,generation,previous_id,applied,c,batch,limits,snapshot_limits);}
    if let TypedCommand::TaskWindow(c)=command{return super::task_window_apply::stage(view,generation,previous_id,applied,c,batch,limits,snapshot_limits);}
    if let TypedCommand::RootRecoveryAnchor(c)=command{return super::root_recovery_anchor_apply::stage(view,generation,previous_id,applied,c,batch,snapshot_limits.membership);}
    if let TypedCommand::CoordinatorMembership(c)=command{return super::coordinator_membership_apply::stage(view,generation,previous_id,applied,c,batch,snapshot_limits.membership,limits.scan_bytes);}
    if let TypedCommand::RootScope(c)=command{return super::root_scope_apply::stage(view,generation,previous_id,applied,c,batch,limits,snapshot_limits,entry_limits);}
    if let TypedCommand::RootActor(c)=command{return super::root_actor_apply::stage_root_actor(view,generation,previous_id,applied,c,batch,snapshot_limits.membership);}
    if let TypedCommand::SnapshotInstallGrant(c)=command{return super::snapshot_admin_apply::stage_grant(view,generation,previous_id,applied,c,batch,snapshot_limits.membership);}
    if let TypedCommand::SnapshotArchiveAdminRole(c)=command{return super::snapshot_admin_apply::stage_role(view,generation,previous_id,applied,c,batch,snapshot_limits.membership);}
    if let TypedCommand::ArchiveControl(c)=command{return super::archive_control_apply::stage_archive_control(view,generation,previous_id,applied,c,batch,limits,snapshot_limits);}
    if let TypedCommand::SourceAuthority(c)=command{if matches!(&c.intent,meta_protocol::source_publication_model::SourceIntent::QualifyCatalogConfig(_)){return super::source_bootstrap_root_apply::stage_catalog_qualification(view,generation,previous_id,applied,c,batch,snapshot_limits,provider)}return super::source_authority_apply::stage_source_authority(view,generation,previous_id,applied,c,batch,limits,snapshot_limits,provider);}
    if let TypedCommand::SourceBootstrap(c)=command{return super::source_bootstrap_root_apply::stage(view,generation,previous_id,applied,c,batch,snapshot_limits,provider);}
    if let TypedCommand::RootEmergency(c)=command{return super::root_emergency_apply::stage(view,generation,previous_id,applied,c,batch,snapshot_limits.membership,provider);}
    if let TypedCommand::RootGroup(meta_protocol::group_provision_model::RootGroupCommand::Root(c))=command{return super::root_group_apply::stage(view,generation,previous_id,applied,c,batch,snapshot_limits,provider);}
    if let TypedCommand::ScopeRecoveryRelease(c)=command{let raw=view.read(Family::HardState,state_model::APPLIED_MEMBERSHIP_KEY).map_err(ioerr)?.ok_or_else(||err("scope release requires exact applied membership"))?;let membership=meta_protocol::storage_model::PersistedStoredMembership::decode(&raw,snapshot_limits.membership).map_err(ioerr)?;return super::scope_recovery_apply::stage(view,generation,c,applied,previous_id,&membership,batch,snapshot_limits,provider);}
    let TypedCommand::Worker(cmd)=command else{return Err(err("control unexpectedly entered normal planner"))};
    let worker_authority=match super::worker_apply::authorize_worker(view,generation,cmd,applied,previous_id,batch,snapshot_limits.membership)?{Ok(v)=>v,Err(r)=>return Ok(TypedResponse::Worker(r))};
    if let Some(response)=super::archive_admission_apply::gate_normal(view,generation,previous,revision,command,batch)?{if let TypedResponse::Worker(receipt)=&response{receipt.require_qualified_pool(worker_authority.qualified_worker_pool_id.as_deref()).map_err(ioerr)?;}return Ok(response)}
    let before=previous_id.ok_or_else(||err("worker recovery horizon before applied baseline"))?;
    if !super::recovery_horizon::require_current(view,generation,before,&cmd.route,cmd.observed_at,snapshot_limits.membership,batch)?{return Ok(TypedResponse::ArchiveUnavailable{operation_id:cmd.intent.operation_id.clone(),intent_sha256:cmd.intent_sha256,applied_revision:revision})}
    super::worker_apply::stage_worker(view,generation,cmd,applied,previous_id,batch,super::worker_apply::WorkerApplyLimits{max_receipt_payload:limits.max_receipt_bytes},worker_authority).map(TypedResponse::Worker)
}

// SPDX-License-Identifier: Apache-2.0
//! The private REDO owner and original frozen refresh must survive together.
//! This is independent of the ordinary writer's snapshot qualification.
use super::*;
use meta_protocol::{
    journal::{acceptance::{QueryJournalRecord,query_acceptance_key},provider::MAX_JOURNAL_EVENT_BYTES},
    managed::{format::{IcebergHead,ManagedFormatHead,ManagedFormatJournal,ManagedFormatJournalPhase,PrivateNativeAdmission,
        private_native_declaration},policy::{SignedNativeProofPolicy,native_proof_policy_key}},
    source::{materialization::{MaterializationCell as Cell,RetainedRole,refresh_key,retained_source_prefix},
        query::{OriginalQueryAdmission,admission_key},subject::{SourceSubjectAttestation,source_subject_key}},
};

impl SourceSnapshotContext<'_, '_>{
    pub(super) fn check_private_native(&mut self,a:&PrivateNativeAdmission,j:&ManagedFormatJournal,revision:u64)->io::Result<()>{
        a.require_journal(j).map_err(err)?;
        if revision!=j.created.index||!j.created.at_or_before(self.applied_log)||!j.current_applied().at_or_before(self.applied_log)
            ||!matches!(j.phase,ManagedFormatJournalPhase::PendingNeverDispatched|ManagedFormatJournalPhase::Staging{..}){
            return Err(err("unexpected private native pending owner phase"))
        }
        let g=self.generation;let write=&j.write;let execution=&write.owner.execution_id;
        if self.optional_record(source::ordinary_native_admission_key(g,execution).map_err(err)?)?.is_some(){
            return Err(err("private native writer cannot borrow ordinary pending owner"))
        }
        let original=self.optional_record(refresh_key(g,execution).map_err(err)?)?.ok_or_else(||err("private native REDO missing its frozen refresh"))?;
        let SourceRelativeValue::Materialization(Cell::Refresh{original:r,retained_target_sha256,retained_interval_sha256,..})=original.value
            else{return Err(err("private native output differs from its original frozen refresh"))};
        if original.revision!=a.request.freeze_revision||!a.request.original.matches_refresh(&r).map_err(err)?
            ||write.identity.table!=r.prepared.table_identity()||write.identity.table_uuid!=r.prepared.table_uuid
            ||write.identity.table_root!=r.prepared.location||write.identity.deployment_incarnation!=r.prepared.catalog_incarnation
            ||write.identity.deployment_revision!=r.prepared.catalog_revision||write.identity.storage_namespace_sha256!=r.metadata.scope_sha256{
            return Err(err("private native output changed identity or frozen revision"))
        }
        let base=ManagedFormatHead::Iceberg(IcebergHead{identity:write.identity.clone(),head_revision:1,
            metadata:r.metadata.clone(),previous_metadata:None,declaration_sha256:private_native_declaration(&r).map_err(err)?,accepted:None});
        write.require_head(&base).map_err(err)?;
        let mut roles=vec![RetainedRole::Target];
        if r.interval.is_some(){roles.extend([RetainedRole::Before,RetainedRole::BasePhysical]);}
        let mut rows=Vec::new();
        for role in roles{
            let mut key=retained_source_prefix(g,execution).map_err(err)?;key.push(role as u8);
            let record=self.optional_record(key)?.ok_or_else(||err("private native writer missing original retained role"))?;
            let SourceRelativeValue::Materialization(Cell::RetainedSource(row))=record.value else{return Err(err("foreign retained role"))};
            if row.role!=role||row.released.is_some()||row.held_at.index!=record.revision
                ||row.owner!=r.request.owner||row.acceptance!=r.request.acceptance
                ||row.subject!=r.request.identity.subject||row.incarnation!=r.request.identity.incarnation
                ||(role==RetainedRole::Target&&!row.matches_refresh(&r)){
                return Err(err("private native original retained role already released"))
            }
            let hold=row.hold().map_err(err)?;
            let reverse=self.optional_record(hold.key(g).map_err(err)?)?.ok_or_else(||err("missing private native retained reverse hold"))?;
            if reverse.revision!=record.revision||!matches!(reverse.value,SourceRelativeValue::Materialization(Cell::RetainedHold(actual)) if *actual==hold){
                return Err(err("private native retained reverse hold differs"))
            }
            rows.push(row);
        }
        if retained_target_sha256!=Some(rows[0].original_digest().map_err(err)?){
            return Err(err("private native frozen target differs"))
        }
        if rows.len()==3 && retained_interval_sha256!=Some(meta_protocol::source::materialization::retained_interval_roster(
            &rows[0],&rows[1],&rows[2]).map_err(err)?){
            return Err(err("private native frozen interval differs"))
        }
        let (pr,policy)=SignedNativeProofPolicy::decode(&self.raw(&native_proof_policy_key(g).map_err(err)?)?).map_err(err)?;
        let SourceCell::NativeFreshOrigin(fresh)=self.source(source::native_fresh_origin_key(g).map_err(err)?)?
            else{return Err(err("private native original proof namespace missing"))};
        if pr>=revision||!fresh.witness.sources.owners.iter().any(|owner|owner.permits(write))
            ||policy.body.namespace(policy.original.clone()).map_err(err)?!=write.proof_namespace
            ||policy.body.writer.certificate_sha256!=write.owner.coordinator_certificate_sha256
            ||policy.body.writer.enrollment_revision!=write.owner.coordinator_enrollment_revision{
            return Err(err("private native pending proof owner differs"))
        }
        let (ar,admission)=OriginalQueryAdmission::decode(&self.raw(&admission_key(g,execution.as_bytes()).map_err(err)?)?).map_err(err)?;
        let (sr,subject)=SourceSubjectAttestation::decode(&self.raw(&source_subject_key(g,execution.as_bytes()).map_err(err)?)?).map_err(err)?;
        if ar>=revision||sr>=revision||admission.owner!=r.request.identity.subject
            ||admission.commitment().map_err(err)?!=write.query_admission_sha256
            ||subject.commitment().map_err(err)?!=write.subject_attestation_sha256
            ||subject.original_query_admission_sha256!=write.query_admission_sha256||subject.query_operation_id!=execution.as_bytes()
            ||subject.principal!=write.principal||subject.tenant!=write.identity.table.tenant
            ||subject.statement_sha256!=r.seed().subject_statement_sha256().map_err(err)?{
            return Err(err("private native SQL original subject differs"))
        }
        let (_,record)=QueryJournalRecord::decode(&self.raw(&query_acceptance_key(g,execution).map_err(err)?)?,
            MAX_JOURNAL_EVENT_BYTES).map_err(err)?;
        record.require_at(self.applied_log).map_err(err)?;record.require_original_admission(&admission).map_err(err)?;
        let QueryJournalRecord::Accepted{custody,..}=record else{return Err(err("private native original REDO owner missing"))};
        let Some(redo)=custody.frames().first() else{return Err(err("private native REDO missing"))};
        let Some((object,transfer))=redo.committed().map_err(err)? else{return Err(err("private native REDO not committed"))};
        if redo.draft.owner!=write.owner||redo.draft.acceptance_sha256!=a.request.original.acceptance
            ||redo.draft.commit_fingerprint!=write.fingerprint||redo.draft.source_intent_sha256.is_some()
            ||object!=a.request.original_redo||transfer.committed_at.index!=a.request.redo_committed_at
            ||!transfer.committed_at.at_or_before(j.created){
            return Err(err("private native original REDO bytes/cut differ"))
        }
        self.native_historical_actor(&policy.body.writer,j.created)?;
        self.native_historical_actor(&policy.body.observer,j.created)?;
        Ok(())
    }
}

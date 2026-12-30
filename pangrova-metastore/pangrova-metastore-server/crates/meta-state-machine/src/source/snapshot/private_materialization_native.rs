// SPDX-License-Identifier: Apache-2.0
//! The private Native journal is joined to its one original SQL REDO, actual
//! terminal task preimages, retained source roles, and (after publication)
//! original immutable Capture. A removed logical reader pin is not newly
//! acquired at restore time; its proven original custody survives.
use super::*;
use meta_protocol::{
    journal::{acceptance::{QueryJournalRecord,query_acceptance_key},provider::MAX_JOURNAL_EVENT_BYTES},
    managed::{format::{IcebergHead,ManagedFormatHead,ManagedFormatJournal,ManagedFormatJournalPhase,
        PrivateNativeAdmission,private_native_declaration},policy::{SignedNativeProofPolicy,native_proof_policy_key}},
    source::{materialization::{MaterializationCell as Cell,RetainedRole,refresh_key,retained_source_prefix,
        capture_key,interval_preparation_key},query::{OriginalQueryAdmission,admission_key},
        subject::{SourceSubjectAttestation,source_subject_key}},
    task::window::{task_window_root_key,task_window_slot_key},
};
use sha2::{Digest,Sha256};

impl SourceSnapshotContext<'_, '_>{
    pub(super) fn check_private_native(&mut self,a:&PrivateNativeAdmission,j:&ManagedFormatJournal,revision:u64)->io::Result<ManagedFormatHead>{
        a.require_journal(j).map_err(err)?;
        if revision!=j.created.index||!j.created.at_or_before(self.applied_log)||!j.current_applied().at_or_before(self.applied_log){
            return Err(err("invalid private native original admission cut"))
        }
        let g=self.generation;let write=&j.write;let execution=&write.owner.execution_id;
        if self.optional_record(source::ordinary_native_admission_key(g,execution).map_err(err)?)?.is_some(){
            return Err(err("private native writer cannot borrow ordinary pending owner"))
        }
        let frozen_key=refresh_key(g,execution).map_err(err)?;
        let generation=Sha256::digest(execution.as_bytes())[..16].try_into().map_err(|_|err("invalid private generation"))?;
        let capture_key=capture_key(g,&generation).map_err(err)?;
        let (r,target_digest,interval_digest,capture)=match &j.phase{
            ManagedFormatJournalPhase::PendingNeverDispatched|ManagedFormatJournalPhase::Staging{..}|ManagedFormatJournalPhase::Prepared(_)=>{
                if self.optional_record(capture_key)?.is_some(){return Err(err("pending native writer already has published capture"))}
                let original=self.optional_record(frozen_key)?.ok_or_else(||err("private native REDO missing its frozen refresh"))?;
                let SourceRelativeValue::Materialization(Cell::Refresh{original:r,retained_target_sha256,retained_interval_sha256,..})=original.value
                    else{return Err(err("private native output differs from its original frozen refresh"))};
                if original.revision!=a.request.freeze_revision{return Err(err("private frozen cut changed"))}
                (*r,retained_target_sha256,retained_interval_sha256,None)
            }
            ManagedFormatJournalPhase::Accepted{accepted_at,..}=>{
                if self.optional_record(frozen_key)?.is_some(){return Err(err("published native refresh is simultaneously pending"))}
                let original=self.optional_record(capture_key)?.ok_or_else(||err("accepted private native lost original capture"))?;
                let SourceRelativeValue::Materialization(Cell::Capture(c))=original.value else{return Err(err("foreign private accepted capture"))};
                if original.revision!=accepted_at.index||c.applied!=*accepted_at||c.commit_fingerprint!=write.fingerprint
                    ||c.redo!=a.request.original_redo||c.table_uuid!=write.identity.table_uuid||c.head_revision!=2
                    ||accepted_at.index<=revision{return Err(err("accepted private capture changed original publication"))}
                (c.refresh.clone(),c.retained_target_sha256,c.retained_interval_sha256,Some(c))
            }
            _=>return Err(err("unsupported private native terminal phase")),
        };
        if !a.request.original.matches_refresh(&r).map_err(err)?
            ||write.identity.table!=r.prepared.table_identity()||write.identity.table_uuid!=r.prepared.table_uuid
            ||write.identity.table_root!=r.prepared.location||write.identity.deployment_incarnation!=r.prepared.catalog_incarnation
            ||write.identity.deployment_revision!=r.prepared.catalog_revision||write.identity.storage_namespace_sha256!=r.metadata.scope_sha256
            ||target_digest!=Some(a.terminal.retained_target_sha256)||interval_digest!=a.terminal.retained_interval_sha256{
            return Err(err("private native output changed its original identity or retained sources"))
        }
        let base=ManagedFormatHead::Iceberg(IcebergHead{identity:write.identity.clone(),head_revision:1,
            metadata:r.metadata.clone(),previous_metadata:None,declaration_sha256:private_native_declaration(&r).map_err(err)?,accepted:None});
        write.require_head(&base).map_err(err)?;
        let native_key=source::source_head_identity_key(g,&write.identity.table,&write.identity.deployment_incarnation).map_err(err)?;
        match &j.phase{
            ManagedFormatJournalPhase::Prepared(preparation)=>{
                preparation.publish(write,&base,None).map_err(err)?;
                if self.optional_record(native_key.clone())?.is_some(){return Err(err("prepared private native already published"))}
            }
            ManagedFormatJournalPhase::Accepted{preparation,head_sha256,published_reference,accepted_at,..}=>{
                if published_reference.is_some(){return Err(err("private Iceberg accepted foreign format reference"))}
                let SourceCell::IcebergHead(head)=self.source(native_key.clone())? else{return Err(err("missing accepted original private NativeHead"))};
                let head=ManagedFormatHead::Iceberg(*head);
                preparation.require_published_head(write,&head,None).map_err(err)?;
                if preparation.publish(write,&base,None).map_err(err)?!=head||head.commitment().map_err(err)?!=*head_sha256{
                    return Err(err("private immutable accepted native head changed"));
                }
                let c=capture.as_ref().ok_or_else(||err("missing immutable original capture"))?;
                let Some(physical)=self.optional_record(c.table_key(g).map_err(err)?)? else{return Err(err("missing private output physical pointer"))};
                let SourceRelativeValue::Source(SourceCell::ManagedIcebergTable(table))=physical.value else{return Err(err("foreign private output physical pointer"))};
                if physical.revision!=accepted_at.index||!c.matches_table(&table){
                    return Err(err("private original native pointer and capture differ"))
                }
            }
            _=>if self.optional_record(native_key.clone())?.is_some(){return Err(err("pending private native already published"))},
        }
        let mut roles=vec![RetainedRole::Target];
        if r.interval.is_some(){roles.extend([RetainedRole::Before,RetainedRole::BasePhysical]);}
        let mut rows=Vec::new();let mut release_revision=None;
        for role in roles{
            let mut key=retained_source_prefix(g,execution).map_err(err)?;key.push(role as u8);
            let record=self.optional_record(key)?.ok_or_else(||err("private native writer missing original retained role"))?;
            let SourceRelativeValue::Materialization(Cell::RetainedSource(row))=record.value else{return Err(err("foreign retained role"))};
            if row.role!=role||row.owner!=r.request.owner||row.acceptance!=r.request.acceptance
                ||row.subject!=r.request.identity.subject||row.incarnation!=r.request.identity.incarnation
                ||(role==RetainedRole::Target&&!row.matches_refresh(&r))||row.held_at.index>a.request.freeze_revision{
                return Err(err("private native retained original identity differs"))
            }
            let hold=row.hold().map_err(err)?;
            let reverse=self.optional_record(hold.key(g).map_err(err)?)?;
            if row.released.is_some(){
                if reverse.is_some()||record.revision<=j.current_applied().index
                    ||capture.as_ref().is_some_and(|c|record.revision<=c.applied.index)
                    ||release_revision.is_some_and(|original|original!=record.revision){
                    return Err(err("private native retained role released before original publication or without coherent cut"))
                }
                release_revision=Some(record.revision);
            }else{
                let Some(reverse)=reverse else{return Err(err("missing private native retained reverse hold"))};
                if row.held_at.index!=record.revision||reverse.revision!=record.revision
                    ||!matches!(reverse.value,SourceRelativeValue::Materialization(Cell::RetainedHold(actual)) if *actual==hold){
                    return Err(err("private native retained reverse hold differs"))
                }
            }
            rows.push(row);
        }
        if target_digest!=Some(rows[0].original_digest().map_err(err)?)||rows.iter().any(|row|row.released!=rows[0].released){
            return Err(err("private native frozen target or release roster differs"))
        }
        let preparation=if rows.len()==3{
            let Some(record)=self.optional_record(interval_preparation_key(g,execution).map_err(err)?)? else{return Err(err("missing consumed original interval"))};
            let SourceRelativeValue::Materialization(Cell::IntervalPreparation(p))=record.value else{return Err(err("foreign interval preparation"))};
            if record.revision!=a.request.freeze_revision||interval_digest!=Some(meta_protocol::source::materialization::retained_interval_roster(
                &rows[0],&rows[1],&rows[2]).map_err(err)?){return Err(err("private native original interval differs"))}
            p.require_roles(&rows[0],&rows[1],&rows[2]).map_err(err)?;
            Some(p)
        }else{None};
        a.terminal.require_source(&r,&rows[0],preparation.as_deref(),&a.request,write).map_err(err)?;
        if let Some(binding)=&r.dependency{
            let [source]=r.request.identity.sources.as_slice() else{return Err(err("private dependency source absent"))};
            let logical=source.logical().ok_or_else(||err("private dependency changed logical identity"))?;
            let key=meta_protocol::source::materialization::reader_key(g,execution,&logical.name).map_err(err)?;
            let pinned=self.optional_record(key)?;
            if release_revision.is_none(){
                let Some(original)=pinned else{return Err(err("active private dependency lost its original reader pin"))};
                let SourceRelativeValue::Materialization(Cell::Reader(reader))=original.value else{return Err(err("foreign private dependency reader"))};
                let meta_protocol::source::materialization::ReaderSelection::Pinned(generation)=&reader.selection
                    else{return Err(err("original private dependency no longer points to a captured generation"))};
                let Some(retained)=rows[0].logical.as_ref() else{return Err(err("private dependency retained logical identity absent"))};
                if original.revision!=a.terminal.original_read_revision||reader.intent.publication_revision!=a.terminal.original_publication_cut
                    ||reader.intent.digest().map_err(err)?!=binding.reader_intent_sha256||reader.intent.owner!=r.request.owner
                    ||reader.intent.acceptance!=r.request.acceptance||generation.generation!=retained.generation
                    ||generation.generation_revision!=retained.generation_revision||generation.table_uuid!=rows[0].source.table_uuid{
                    return Err(err("private dependency original reader pin changed"));
                }
                let hold=reader.hold(original.revision).map_err(err)?.ok_or_else(||err("missing dependency reader hold"))?;
                let Some(reverse)=self.optional_record(hold.key(g).map_err(err)?)? else{return Err(err("missing original dependency reverse pin"))};
                if reverse.revision!=original.revision||!matches!(reverse.value,SourceRelativeValue::Materialization(Cell::ReaderHold(actual)) if *actual==hold){
                    return Err(err("private original dependency reverse pin changed"))
                }
            }else if pinned.is_some(){return Err(err("terminal private dependency still owns its original reader pin"))}
        }

        let (_,root,slot)=a.terminal.window().map_err(err)?;
        // Original task preimages must remain identical whenever the window
        // remains. A missing half is corruption; only a proven terminal
        // retirement below may permit both absent.
        let root_raw=self.optional_raw(&task_window_root_key(g,&root.identity).map_err(err)?)?;
        let slot_raw=self.optional_raw(&task_window_slot_key(g,&slot.identity,slot.slot_index).map_err(err)?)?;
        let absent=match (root_raw,slot_raw){
            (Some(root),Some(slot)) if root==a.terminal.root&&slot==a.terminal.slot=>false,
            (None,None) if release_revision.is_some()=>true,
            _=>return Err(err("private native original terminal window preimages differ")),
        };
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
        let QueryJournalRecord::Accepted{value,custody,write_commit,terminal_proof,..}=record
            else{return Err(err("private native original REDO owner missing"))};
        if value.original_owner!=write.owner||value.subject!=r.request.identity.subject||value.accepted.acceptance_sha256!=a.request.original.acceptance{
            return Err(err("private native original accepted query differs"))
        }
        let Some(redo)=custody.frames().first() else{return Err(err("private native REDO missing"))};
        let Some((object,transfer))=redo.committed().map_err(err)? else{return Err(err("private native REDO not committed"))};
        if redo.draft.owner!=write.owner||redo.draft.acceptance_sha256!=a.request.original.acceptance
            ||redo.draft.commit_fingerprint!=write.fingerprint||redo.draft.source_intent_sha256.is_some()
            ||object!=a.request.original_redo||transfer.committed_at.index!=a.request.redo_committed_at
            ||!transfer.committed_at.at_or_before(j.created){
            return Err(err("private native original REDO bytes/cut differ"))
        }
        if let Some(c)=capture.as_ref(){
            let ManagedFormatJournalPhase::Accepted{preparation,accepted_at,operation_id,intent_sha256,..}=&j.phase
                else{return Err(err("private capture lacks accepted native phase"))};
            let Some(link)=write_commit else{return Err(err("private generation lost original SQL commit link"))};
            let [_,proposal]=custody.frames() else{return Err(err("missing original private SQL proposal"))};
            let Some((original,proof))=proposal.committed().map_err(err)? else{return Err(err("private native SQL proposal uncommitted"))};
            let intent=link.generated_original().map_err(err)?;
            let meta_protocol::managed::iceberg::ManagedIcebergCatalogAction::CommitTable{permit:Some(permit),next_metadata_location,..}=&intent.action
                else{return Err(err("foreign private native SQL proposal"))};
            if original!=c.proposal||proposal.draft.source_intent_sha256!=Some(*intent_sha256)
                ||proposal.draft.commit_fingerprint!=write.fingerprint||proposal.draft.owner!=write.owner
                ||link.operation()!=operation_id.as_slice()||link.committed_at!=*accepted_at||!proof.committed_at.at_or_before(*accepted_at)
                ||permit.native_preparation_sha256!=Some(preparation.commitment(write).map_err(err)?)
                ||permit.owner!=write.owner||permit.commit_fingerprint!=write.fingerprint
                ||Sha256::digest(next_metadata_location.as_bytes()).as_slice()!=c.metadata_location_sha256{
                return Err(err("accepted private original SQL proposal and SDK preparation differ"))
            }
        }else if write_commit.is_some(){
            return Err(err("private native pending already has committed SQL write"))
        }
        if let Some(release)=rows[0].released.as_ref(){
            let Some(proof)=terminal_proof else{return Err(err("released private source lacks terminal proof"))};
            let Some(event)=value.terminal else{return Err(err("released private source lacks terminal event"))};
            let (at,anchor)=meta_protocol::state::AnchorState::decode(&self.raw(
                &meta_protocol::state::authoritative_anchor_key(g,execution).map_err(err)?)?).map_err(err)?;
            if release.execution_id!=*execution||release.terminal_event!=event.event_id||release.terminal_revision!=proof.committed_at.index
                ||release_revision.is_none_or(|r| r<=release.terminal_revision||r!=at)
                ||!anchor.retired||anchor.anchor.execution_id!=*execution||anchor.anchor.owner_id!=write.owner.owner_id
                ||anchor.anchor.owner_incarnation!=write.owner.owner_incarnation||anchor.anchor.fencing_token!=write.owner.fence{
                return Err(err("released private original task owner or terminal cut differs"))
            }
        }else if absent{return Err(err("private original task preimages absent before proven retirement"))}
        self.native_historical_actor(&policy.body.writer,j.created)?;
        self.native_historical_actor(&policy.body.observer,j.created)?;
        Ok(base)
    }
}

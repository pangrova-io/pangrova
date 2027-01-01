// SPDX-License-Identifier: Apache-2.0
//! Original private refresh's sole pending native output REDO; this is not a
//! provider slot capability and never shares ordinary table mutation rights.
use super::*;
use crate::{
    command::read_frame,
    source::{materialization::{Refresh,CANDIDATE_PREFIX,CANDIDATE_SCHEMA},quality::{QualityScope,QualityTarget,WriteQualityQuery}},
    storage::PersistedLogId,
};

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct PrivateNativeQuery{
    pub owner:DdlExecutionOwner,
    pub acceptance:Hash,
    pub reservation:Hash,
    pub fingerprint:Hash,
    pub authorization_revision:u64,
    pub authorization_receipt_sha256:Hash,
    pub elected_fragments_sha256:Hash,
    pub output_binding_sha256:Hash,
}
impl PrivateNativeQuery{
    pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        self.owner.require_query(self.owner.execution_id.as_bytes())?;self.owner.append(p)?;
        for h in [self.acceptance,self.reservation,self.fingerprint,self.authorization_receipt_sha256,
            self.elected_fragments_sha256,self.output_binding_sha256]{nonzero(&h)?;p.extend(h);}
        if self.authorization_revision==0||self.authorization_revision>i64::MAX as u64{return Err(CodecError::Bounds)}
        p.extend(self.authorization_revision.to_be_bytes());Ok(())
    }
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let v=Self{owner:DdlExecutionOwner::read(r)?,acceptance:hash(r)?,reservation:hash(r)?,fingerprint:hash(r)?,
            authorization_receipt_sha256:hash(r)?,elected_fragments_sha256:hash(r)?,output_binding_sha256:hash(r)?,
            authorization_revision:r.u64()?};
        v.append(&mut Vec::new())?;Ok(v)
    }
    pub fn encode(&self)->Result<Vec<u8>,CodecError>{let mut p=vec![1];self.append(&mut p)?;Ok(p)}
    pub fn decode(bytes:&[u8])->Result<Self,CodecError>{
        if bytes.len()>32*1024{return Err(CodecError::Bounds)}
        let mut r=Cursor::new(bytes);if r.u8()?!=1{return Err(CodecError::Kind)}
        let q=Self::read(&mut r)?;if q.encode()?!=bytes{return Err(CodecError::NonCanonical)}Ok(q)
    }
    pub fn matches_refresh(&self,r:&Refresh)->Result<bool,CodecError>{
        self.append(&mut Vec::new())?;
        Ok(self.owner==r.request.owner&&self.acceptance==r.request.acceptance
            &&self.authorization_revision==r.request.revision
            &&self.reservation.as_slice()==r.operation_id()?.as_slice()
            &&r.prepared.head_revision==1&&r.prepared.namespace==CANDIDATE_SCHEMA
            &&r.prepared.table==r.candidate())
    }
    pub fn quality_query(&self,r:&Refresh)->Result<WriteQualityQuery,CodecError>{
        if !self.matches_refresh(r)?{return Err(CodecError::Inconsistent)}
        let t=&r.prepared;
        let q=WriteQualityQuery{scope:QualityScope{target:QualityTarget{
            tenant:t.tenant.clone(),catalog:t.catalog.clone(),catalog_incarnation:t.catalog_incarnation.clone(),
            schema:t.namespace.clone(),table:t.table.clone(),table_uuid:t.table_uuid},principal:r.request.identity.subject.principal.clone(),
            authorization_revision:self.authorization_revision,catalog_revision:t.catalog_revision},
            owner:self.owner.clone(),acceptance_sha256:self.acceptance,commit_fingerprint:self.fingerprint,expected_head_revision:1};
        q.statement_sha256()?;Ok(q)
    }
    pub fn matches_write(&self,w:&ManagedFormatWrite)->Result<bool,CodecError>{
        self.append(&mut Vec::new())?;w.commitment()?;
        let mut candidate=CANDIDATE_PREFIX.to_owned();
        for b in &Sha256::digest(self.owner.execution_id.as_bytes())[..16]{candidate.push_str(&format!("{b:02x}"));}
        Ok(w.format==ManagedFormat::Iceberg&&w.owner==self.owner&&w.fingerprint==self.fingerprint
            &&w.base_head_revision==1&&w.identity.table.schema==CANDIDATE_SCHEMA&&w.identity.table.table==candidate
            &&w.authorization_receipt_sha256==self.authorization_receipt_sha256
            &&w.elected_fragments_sha256==self.elected_fragments_sha256
            &&w.write_output_binding_sha256==self.output_binding_sha256)
    }
    #[allow(clippy::too_many_arguments)]
    pub fn observation(&self,r:&Refresh,head:&IcebergHead,ns:&NativeProofNamespace,subject:Hash,admission:Hash,
        redo:&ImmutableObjectRef,freeze:u64,recorded:u64,event:[u8;16])->Result<Vec<u8>,CodecError>{
        if !self.matches_refresh(r)?||event==[0;16]||freeze==0||recorded<=freeze||recorded>i64::MAX as u64
            ||head.metadata!=r.metadata||head.head_revision!=1{return Err(CodecError::Inconsistent)}
        let mut b=vec![1];b.extend(Sha256::digest(self.encode()?));
        framed(&mut b,&head.identity.native_catalog_namespace_id)?;ns.require_disjoint(&head.identity)?;ns.append(&mut b)?;
        for h in [subject,admission,head.declaration_sha256,head.commitment()?]{nonzero(&h)?;b.extend(h);}
        redo.append(&mut b,crate::journal::provider::MAX_JOURNAL_EVENT_BYTES)?;
        b.extend(freeze.to_be_bytes());b.extend(recorded.to_be_bytes());b.extend(event);Ok(b)
    }
}

/// Selected private SDK candidate proof. Version two shares only the typed
/// original private read RPC; version one's REDO query remains byte-for-byte.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct PrivateNativePreparedQuery {
    pub original:PrivateNativeQuery,
    pub next_uri:String,
    pub metadata:ImmutableObjectRef,
    pub snapshot:u64,
    pub sequence:u64,
    pub membership_sha256:Hash,
}
impl PrivateNativePreparedQuery {
    pub fn encode(&self)->Result<Vec<u8>,CodecError>{
        let (provider,_,key)=canonical_root(&self.next_uri)?;
        if self.snapshot==0||self.snapshot>i64::MAX as u64||self.sequence!=1
            ||self.metadata.provider!=provider||self.metadata.object_key!=key{return Err(CodecError::Inconsistent)}
        let mut out=vec![2];self.original.append(&mut out)?;text(&mut out,&self.next_uri)?;
        self.metadata.append(&mut out,MAX_NATIVE_METADATA_BYTES)?;
        out.extend(self.snapshot.to_be_bytes());out.extend(self.sequence.to_be_bytes());
        nonzero(&self.membership_sha256)?;out.extend(self.membership_sha256);Ok(out)
    }
    pub fn decode(raw:&[u8])->Result<Self,CodecError>{
        if raw.len()>32*1024{return Err(CodecError::Bounds)}
        let mut r=Cursor::new(raw);if r.u8()?!=2{return Err(CodecError::Kind)}
        let value=Self{original:PrivateNativeQuery::read(&mut r)?,next_uri:read_text(&mut r)?,
            metadata:ImmutableObjectRef::read(&mut r,MAX_NATIVE_METADATA_BYTES)?,snapshot:r.u64()?,sequence:r.u64()?,
            membership_sha256:hash(&mut r)?};
        if value.encode()?.as_slice()!=raw{return Err(CodecError::NonCanonical)}Ok(value)
    }
    pub fn prepared_observation(&self,admission:&PrivateNativeAdmission,journal:&ManagedFormatJournal)
        ->Result<Vec<u8>,CodecError>{
        admission.require_journal(journal)?;
        let ManagedFormatJournalPhase::Prepared(prep)=&journal.phase else{return Err(CodecError::Inconsistent)};
        let NativePreparedCandidate::Iceberg{base,next,accepted}=&prep.candidate else{return Err(CodecError::Inconsistent)};
        let write=&journal.write;
        if admission.request.original!=self.original||next!=&self.metadata||base==next||accepted.fingerprint!=write.fingerprint
            ||accepted.parent_fingerprint.is_some()||accepted.snapshot_id!=self.snapshot||accepted.sequence_number!=self.sequence
            ||accepted.membership.root.semantic_root_sha256!=self.membership_sha256
            ||write.identity.object_uri(next,MAX_NATIVE_METADATA_BYTES)?!=self.next_uri{
            return Err(CodecError::Inconsistent)
        }
        let mut out=Sha256::digest(self.encode()?).to_vec();
        out.extend(prep.commitment(write)?);Ok(out)
    }
}

/// Derive the native empty-base declaration from the actual frozen refresh
/// and its exact transferred immutable SDK metadata, never a caller label.
pub fn private_native_declaration(refresh:&Refresh)->Result<Hash,CodecError>{
    let mut bytes=refresh.operation_id()?;
    framed(&mut bytes,&refresh.metadata_reference()?)?;
    bytes.extend(refresh.prepared.table_uuid);
    Ok(digest(b"PANGROVA-META-PRIVATE-MATERIALIZATION-NATIVE-DECLARATION-V17\0",&bytes))
}

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct PrivateNativeObservation{
    pub exact:Vec<u8>,
    pub valid_through:crate::command::InstantValue,
    pub catalog_incarnation:String,
    pub catalog_revision:u64,
}

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct PrivateNativeRequest{
    pub original:PrivateNativeQuery,
    pub original_redo:ImmutableObjectRef,
    pub freeze_revision:u64,
    pub redo_committed_at:u64,
}
impl PrivateNativeRequest{
    pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        self.original.append(p)?;
        self.original_redo.append(p,crate::journal::provider::MAX_JOURNAL_EVENT_BYTES)?;
        if self.freeze_revision==0||self.redo_committed_at<=self.freeze_revision||self.redo_committed_at>i64::MAX as u64{
            return Err(CodecError::Inconsistent)
        }
        p.extend(self.freeze_revision.to_be_bytes());p.extend(self.redo_committed_at.to_be_bytes());Ok(())
    }
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let v=Self{original:PrivateNativeQuery::read(r)?,original_redo:ImmutableObjectRef::read(r,crate::journal::provider::MAX_JOURNAL_EVENT_BYTES)?,
            freeze_revision:r.u64()?,redo_committed_at:r.u64()?};v.append(&mut Vec::new())?;Ok(v)
    }
    pub fn matches(&self,w:&ManagedFormatWrite)->Result<bool,CodecError>{self.append(&mut Vec::new())?;self.original.matches_write(w)}
    pub fn operation(&self,w:&ManagedFormatWrite)->Result<Hash,CodecError>{
        if !self.matches(w)?{return Err(CodecError::Inconsistent)}
        let mut b=w.commitment()?.to_vec();self.append(&mut b)?;
        Ok(digest(b"PANGROVA-META-PRIVATE-MATERIALIZATION-NATIVE-PENDING-REDO-V17\0",&b))
    }
}

/// Exact bounded original TaskWindow preimages copied from the same Raft
/// selection before private admission. These survive the legitimate removal
/// of a drained logical reader pin; neither a report hash alone nor a
/// synthetic successful task can produce this custody.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct PrivateNativeTerminal{
    pub root:Vec<u8>,
    pub slot:Vec<u8>,
    pub original_read_revision:u64,
    pub original_publication_cut:u64,
    pub retained_target_sha256:Hash,
    pub retained_interval_sha256:Option<Hash>,
}
impl PrivateNativeTerminal{
    pub const MAX_PREIMAGE:usize=8192;
    pub fn window(&self)->Result<(u64,crate::task::window::TaskWindowRoot,crate::task::window::TaskWindowSlot),CodecError>{
        use crate::task::window::{TaskWindowRoot,TaskWindowSlot};
        if self.root.is_empty()||self.root.len()>Self::MAX_PREIMAGE||self.slot.is_empty()||self.slot.len()>Self::MAX_PREIMAGE{
            return Err(CodecError::Bounds);
        }
        let (at,root)=TaskWindowRoot::decode(&self.root)?;let (slot_at,slot)=TaskWindowSlot::decode(&self.slot)?;
        if at!=slot_at||root.encode(at)?!=self.root||slot.encode(slot_at)?!=self.slot{return Err(CodecError::NonCanonical)}
        Ok((at,root,slot))
    }
    pub fn require(&self,request:&PrivateNativeRequest,write:&ManagedFormatWrite)->Result<(),CodecError>{
        use crate::{source::materialization as m,task::window::{completion_report_digest,TaskWindowAttemptState,
            TaskWindowDrainState,TaskWindowOutcome,TaskWindowSinkContract,TaskWindowState}};
        nonzero(&self.retained_target_sha256)?;
        if let Some(d)=self.retained_interval_sha256{nonzero(&d)?;}
        let (at,root,slot)=self.window()?;
        let q=&request.original;let id=&root.identity;
        let (source,writer)=if let Some((empty,source,writer,_))=m::dependency_window_digests(&id.window_id)?{
            if self.retained_interval_sha256.is_some()||self.original_read_revision<=self.original_publication_cut
                ||self.original_read_revision>=request.freeze_revision
                ||writer!=m::dependency_writer_binding(empty,q.reservation,q.output_binding_sha256,q.authorization_receipt_sha256,
                    self.original_read_revision,self.original_publication_cut)?{return Err(CodecError::Inconsistent)}
            (source,writer)
        }else if let Some((source,writer,_))=m::interval_window_digests(&id.window_id)?{
            if self.retained_interval_sha256.is_none()||self.original_read_revision<=self.original_publication_cut
                ||self.original_read_revision>=request.freeze_revision
                ||writer!=m::interval_writer_binding(q.reservation,q.output_binding_sha256,q.authorization_receipt_sha256,
                    self.original_read_revision,self.original_publication_cut)?{return Err(CodecError::Inconsistent)}
            (source,writer)
        }else if let Some((empty,source,writer,_))=m::full_window_digests(&id.window_id)?{
            if self.retained_interval_sha256.is_some()||self.original_read_revision!=request.freeze_revision
                ||self.original_publication_cut!=request.freeze_revision
                ||writer!=m::full_writer_binding(empty,q.reservation,q.output_binding_sha256,q.authorization_receipt_sha256,source)?{
                return Err(CodecError::Inconsistent)
            }
            (source,writer)
        }else{return Err(CodecError::Inconsistent)};
        nonzero(&source)?;nonzero(&writer)?;
        if self.original_publication_cut==0||at>=request.redo_committed_at||at<=root.opened_revision||root.opened_revision<=request.freeze_revision
            ||id.execution_id!=q.owner.execution_id||root.owner_fence.execution_id!=q.owner.execution_id
            ||root.owner_fence.owner_id!=q.owner.owner_id||root.owner_fence.owner_incarnation!=q.owner.owner_incarnation
            ||root.owner_fence.fencing_token!=q.owner.fence||id.attempt_number!=1
            ||root.state!=TaskWindowState::Complete||!root.released||root.coverage.bits!=1||root.confirmed_frontier!=1
            ||root.quota.slot_count!=1||root.quota.reserved_credits!=1||root.roster.expected_slots!=1
            ||root.slots_reserved!=1||root.credits_used!=0||root.roster.manifest.content_sha256!=root.roster.plan_roster_sha256
            ||root.roster.manifest.size_bytes<=42||root.roster.manifest.size_bytes>3110
            ||slot.identity!=*id||slot.slot_index!=0||slot.sink!=TaskWindowSinkContract::ExternalWrites{
            return Err(CodecError::Inconsistent)
        }
        root.validate_with_slots(std::slice::from_ref(&slot))?;
        let [attempt]=slot.attempts.as_slice() else{return Err(CodecError::Inconsistent)};
        let (Some(dispatch),Some(terminal))=(&attempt.dispatch,&attempt.terminal) else{return Err(CodecError::Inconsistent)};
        let (Some(fragment),Some(report))=(terminal.native_fragment_sha256,terminal.output_manifest.as_ref()) else{return Err(CodecError::Inconsistent)};
        if attempt.attempt_number!=1||attempt.attempt_id!=slot.roster_entry_sha256[..16]
            ||attempt.state!=TaskWindowAttemptState::Completed||!attempt.credit_released||attempt.credit_cost!=1||attempt.supersedes.is_some()
            ||dispatch.worker.is_none()||dispatch.task_id!=slot.task_id||dispatch.plan_roster_sha256!=root.roster.plan_roster_sha256
            ||dispatch.worker_incarnation_sha256!=root.roster.participant_set_sha256
            ||terminal.outcome!=TaskWindowOutcome::Finished||terminal.drain_state!=TaskWindowDrainState::Drained
            ||terminal.winning_attempt_number!=Some(1)||terminal.coverage.bits!=1
            ||report.size_bytes<=0||report.size_bytes>m::MAX_DEPENDENCY_REPORT_BYTES as i64||report==&root.roster.manifest
            ||terminal.report_sha256!=completion_report_digest(id,0,1,attempt.attempt_id,dispatch.request_checksum,&slot.task_id,terminal)?
            ||m::dependency_elected_fragments(fragment)?!=write.elected_fragments_sha256{
            return Err(CodecError::Inconsistent)
        }
        Ok(())
    }

    pub fn require_source(&self,r:&Refresh,target:&crate::source::materialization::RetainedSourceUse,
        preparation:Option<&crate::source::materialization::IntervalPreparation>,request:&PrivateNativeRequest,write:&ManagedFormatWrite)->Result<(),CodecError>{
        use crate::source::materialization as m;
        self.require(request,write)?;
        if !request.original.matches_refresh(r)?||target.original_digest()?!=self.retained_target_sha256
            ||!target.matches_refresh(r)||target.owner!=r.request.owner||target.acceptance!=r.request.acceptance
            ||target.subject!=r.request.identity.subject||target.incarnation!=r.request.identity.incarnation{
            return Err(CodecError::Inconsistent);
        }
        let (_,root,_)=self.window()?;let id=&root.identity.window_id;let q=&request.original;
        if let Some(dependency)=&r.dependency{
            let Some((empty,source,writer,_))=m::dependency_window_digests(id)? else{return Err(CodecError::Inconsistent)};
            if preparation.is_some()||r.interval.is_some()||self.retained_interval_sha256.is_some()
                ||target.logical.is_none()||source!=dependency.reader_intent_sha256
                ||writer!=m::dependency_writer_binding(empty,q.reservation,q.output_binding_sha256,q.authorization_receipt_sha256,
                    self.original_read_revision,self.original_publication_cut)?{
                return Err(CodecError::Inconsistent)
            }
        }else if r.interval.is_some(){
            let p=preparation.ok_or(CodecError::Inconsistent)?;
            let Some((source,writer,_))=m::interval_window_digests(id)? else{return Err(CodecError::Inconsistent)};
            if p.original.digest()?!=source||!p.original.matches_seed(&r.seed())||p.consumed_at.map(|v|v.index)!=Some(request.freeze_revision)
                ||p.held_at.index!=self.original_read_revision||p.original.publication_revision!=self.original_publication_cut
                ||self.retained_interval_sha256!=Some(p.roster_sha256)
                ||writer!=m::interval_writer_binding(q.reservation,q.output_binding_sha256,q.authorization_receipt_sha256,
                    self.original_read_revision,self.original_publication_cut)?{
                return Err(CodecError::Inconsistent)
            }
        }else{
            let Some((empty,source,writer,_))=m::full_window_digests(id)? else{return Err(CodecError::Inconsistent)};
            let exact=match (&target.proof,target.snapshot){
                (m::OriginalSourceProof::Native{..},Some(_))=>false,
                (m::OriginalSourceProof::Empty{..},None)=>true,
                _=>return Err(CodecError::Inconsistent),
            };
            if preparation.is_some()||target.logical.is_some()||empty!=exact
                ||source!=m::full_source_sha256(empty,target.source.table_uuid,target.head_revision,target.snapshot.unwrap_or(0),target.head_sha256,target.proof_digest())?
                ||writer!=m::full_writer_binding(empty,q.reservation,q.output_binding_sha256,q.authorization_receipt_sha256,source)?{
                return Err(CodecError::Inconsistent)
            }
        }
        Ok(())
    }

    fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        self.window()?;framed(p,&self.root)?;framed(p,&self.slot)?;
        if self.original_read_revision==0||self.original_publication_cut==0{return Err(CodecError::Inconsistent)}
        p.extend(self.original_read_revision.to_be_bytes());p.extend(self.original_publication_cut.to_be_bytes());
        nonzero(&self.retained_target_sha256)?;p.extend(self.retained_target_sha256);
        p.push(u8::from(self.retained_interval_sha256.is_some()));
        if let Some(d)=self.retained_interval_sha256{nonzero(&d)?;p.extend(d)}
        Ok(())
    }
    fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let root=read_frame(r,Self::MAX_PREIMAGE)?;let slot=read_frame(r,Self::MAX_PREIMAGE)?;
        let original_read_revision=r.u64()?;let original_publication_cut=r.u64()?;let retained_target_sha256=hash(r)?;
        let retained_interval_sha256=match r.u8()?{0=>None,1=>Some(hash(r)?),_=>return Err(CodecError::NonCanonical)};
        let v=Self{root,slot,original_read_revision,original_publication_cut,retained_target_sha256,retained_interval_sha256};
        v.append(&mut Vec::new())?;Ok(v)
    }
}

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct PrivateNativeAdmission{
    pub request:PrivateNativeRequest,
    pub original_write:Hash,
    pub created:PersistedLogId,
    pub terminal:PrivateNativeTerminal,
}
impl PrivateNativeAdmission{
    pub(crate) fn append(&self,p:&mut Vec<u8>,revision:u64)->Result<(),CodecError>{
        if self.created.index!=revision||revision<=self.request.redo_committed_at{return Err(CodecError::Inconsistent)}
        self.request.append(p)?;nonzero(&self.original_write)?;p.extend(self.original_write);self.created.append_payload(p);self.terminal.append(p)?;Ok(())
    }
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let v=Self{request:PrivateNativeRequest::read(r)?,original_write:hash(r)?,created:PersistedLogId::read_payload(r)?,terminal:PrivateNativeTerminal::read(r)?};
        v.append(&mut Vec::new(),v.created.index)?;Ok(v)
    }
    pub fn require_journal(&self,j:&ManagedFormatJournal)->Result<(),CodecError>{
        if self.created!=j.created||self.original_write!=j.write.commitment()?||!self.request.matches(&j.write)?{
            return Err(CodecError::Inconsistent)
        }
        self.terminal.require(&self.request,&j.write)

    }
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]
    fn exact_private_capture_query_changes_on_every_original_fence(){
        let q=PrivateNativeQuery{
            owner:DdlExecutionOwner{execution_id:"20260426_000001_00001_abcde".into(),
                owner_id:"coordinator".into(),owner_incarnation:"original".into(),fence:1,
                coordinator_certificate_sha256:[9;32],coordinator_enrollment_revision:2},
            acceptance:[1;32],reservation:[2;32],fingerprint:[3;32],authorization_revision:3,
            authorization_receipt_sha256:[4;32],elected_fragments_sha256:[5;32],output_binding_sha256:[6;32],
        };
        let bytes=q.encode().unwrap();
        assert_eq!(PrivateNativeQuery::decode(&bytes).unwrap(),q);
        let mut trailing=bytes.clone();trailing.push(0);
        assert!(PrivateNativeQuery::decode(&trailing).is_err());
        for mutate in [0,1,2,3,4,5,6]{
            let mut changed=q.clone();
            match mutate{
                0=>changed.owner.fence+=1,1=>changed.acceptance[0]+=1,2=>changed.reservation[0]+=1,
                3=>changed.fingerprint[0]+=1,4=>changed.authorization_receipt_sha256[0]+=1,
                5=>changed.elected_fragments_sha256[0]+=1,_=>changed.output_binding_sha256[0]+=1,
            }
            assert_ne!(Sha256::digest(changed.encode().unwrap()),Sha256::digest(&bytes));
        }
        let mut empty=q.clone();empty.elected_fragments_sha256=[0;32];
        assert!(empty.encode().is_err());
        empty=q;empty.authorization_revision=0;assert!(empty.encode().is_err());
    }
    #[test]
    fn terminal_custody_rejects_changed_original_cut_election_and_preimages(){
        use crate::{command::{InstantValue,MetaScopeRoute},root::directory::EXECUTION_OWNER_SCOPE,
            source::{acl::TableIdentity,materialization as m},task::window::*};
        let owner=DdlExecutionOwner{execution_id:"refresh-terminal".into(),owner_id:"coordinator".into(),owner_incarnation:"original".into(),
            fence:3,coordinator_certificate_sha256:[1;32],coordinator_enrollment_revision:2};
        let fragment=[9;32];
        let q=PrivateNativeQuery{owner:owner.clone(),acceptance:[2;32],reservation:[3;32],fingerprint:[4;32],
            authorization_revision:4,authorization_receipt_sha256:[5;32],elected_fragments_sha256:m::dependency_elected_fragments(fragment).unwrap(),
            output_binding_sha256:[6;32]};
        let obj=|key:&str,digest|ImmutableObjectRef{provider:ObjectProvider::S3,scope_sha256:[7;32],object_key:key.into(),
            version_id:"v1".into(),size_bytes:128,content_sha256:digest};
        let request=PrivateNativeRequest{original:q.clone(),original_redo:obj("journal/redo",[8;32]),freeze_revision:10,redo_committed_at:15};
        let write=ManagedFormatWrite{format:ManagedFormat::Iceberg,identity:ManagedFormatIdentity{
            table:TableIdentity{tenant:"tenant".into(),catalog:"native".into(),schema:CANDIDATE_SCHEMA.into(),table:"candidate".into()},
            deployment_incarnation:"catalog-incarnation".into(),deployment_revision:2,table_uuid:[7;16],table_root:"s3://bucket/data/table".into(),
            storage_namespace_sha256:[8;32],native_catalog_namespace_id:b"native".to_vec()},
            proof_namespace:NativeProofNamespace{root_uri:"s3://control/proofs".into(),provider_scope_sha256:[7;32],exclusive_namespace_sha256:[10;32],
                signed_policy_sha256:[11;32],original_signed_policy:obj(&format!("proofs/native-policy/{}.bin",source::hex(&[11;32])),[12;32])},
            owner:owner.clone(),principal:"writer".into(),fingerprint:q.fingerprint,subject_attestation_sha256:[16;32],query_admission_sha256:[17;32],
            authorization_receipt_sha256:q.authorization_receipt_sha256,declaration_sha256:[18;32],
            elected_fragments_sha256:q.elected_fragments_sha256,write_output_binding_sha256:q.output_binding_sha256,
            base_head_sha256:[19;32],base_head_revision:1};
        let source=m::full_source_sha256(true,[3;16],1,0,[20;32],[21;32]).unwrap();
        let binding=m::full_writer_binding(true,q.reservation,q.output_binding_sha256,q.authorization_receipt_sha256,source).unwrap();
        let identity=TaskWindowIdentity{execution_id:owner.execution_id.clone(),window_id:m::full_window_id(true,source,binding,[22;32]).unwrap(),attempt_number:1};
        let route=MetaScopeRoute{cluster_incarnation:b"cluster".to_vec(),group_id:b"root".to_vec(),scope_id:EXECUTION_OWNER_SCOPE.to_vec(),
            owner_epoch:1,directory_revision:2,authority_epoch:2};
        let root=TaskWindowRoot{identity:identity.clone(),owner_fence:TaskWindowOwnerFence{execution_id:owner.execution_id.clone(),
            owner_id:owner.owner_id.clone(),owner_incarnation:owner.owner_incarnation.clone(),fencing_token:owner.fence},
            quota:TaskWindowQuotaEnvelope{reserved_credits:1,slot_count:1,scope_fence:TaskWindowScopeFence::from_route(&route).unwrap()},
            roster:TaskWindowRosterRoot{plan_roster_sha256:[23;32],participant_set_sha256:[24;32],manifest:obj("journal/roster",[23;32]),expected_slots:1},
            expiry:InstantValue{epoch_second:100,nano:0},state:TaskWindowState::Complete,coverage:TaskWindowCoverage{bits:1},
            confirmed_frontier:1,slots_reserved:1,credits_used:0,released:true,opened_revision:11};
        let dispatch=TaskWindowDispatch{worker:Some(crate::worker::WorkerEndpoint{worker_id:"worker".into(),host:"127.0.0.1".into(),http_port:8080}),
            worker_incarnation_sha256:[24;32],task_id:"task".into(),plan_roster_sha256:[23;32],request_checksum:[25;32]};
        let mut terminal=TaskWindowAttemptTerminal{outcome:TaskWindowOutcome::Finished,drain_state:TaskWindowDrainState::Drained,
            winning_attempt_number:Some(1),coverage:TaskWindowCoverage{bits:1},output_manifest:Some(obj("journal/task-report",[26;32])),
            report_sha256:[27;32],native_fragment_sha256:Some(fragment)};
        let id=[28;16];terminal.report_sha256=completion_report_digest(&identity,0,1,id,dispatch.request_checksum,"task",&terminal).unwrap();
        let slot=TaskWindowSlot{identity,slot_index:0,task_id:"task".into(),sink:TaskWindowSinkContract::ExternalWrites,roster_entry_sha256:[28;32],
            attempts:vec![TaskWindowAttempt{attempt_number:1,attempt_id:id,credit_cost:1,state:TaskWindowAttemptState::Completed,
                credit_released:true,supersedes:None,dispatch:Some(dispatch),terminal:Some(terminal)}]};
        let original=PrivateNativeTerminal{root:root.encode(14).unwrap(),slot:slot.encode(14).unwrap(),
            original_read_revision:10,original_publication_cut:10,retained_target_sha256:[29;32],retained_interval_sha256:None};
        assert!(original.require(&request,&write).is_ok());
        let mut changed=request.clone();changed.redo_committed_at=14;
        assert!(original.require(&changed,&write).is_err());
        let mut wrong=original.clone();wrong.slot.push(0);assert!(wrong.require(&request,&write).is_err());
        let mut wrong=original.clone();wrong.original_publication_cut=9;assert!(wrong.require(&request,&write).is_err());
        let mut wrong=write.clone();wrong.elected_fragments_sha256=[99;32];assert!(original.require(&request,&wrong).is_err());
    }

}

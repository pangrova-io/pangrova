// SPDX-License-Identifier: Apache-2.0
//! A mode-changing ALTER owns a replacement definition candidate, not the
//! readable declaration. Only its later qualified FULL publication may switch
//! that definition and its new physical generation atomically.
use super::*;
use crate::{
    index::Hash,
    object::transfer::OriginalAction,
    source::{input::FrameTransferPhase,session::hash},
    storage::PersistedLogId,
};
use sha2::{Digest,Sha256};
pub(super) const MODE_CHANGE:u8=30;
const MARKER:u8=0x76;
const REPLACEMENT:u8=0x75;

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct ModeChangeFence {
    pub previous_definition_sha256:Hash,
    pub previous_definition_revision:u64,
    pub base_generation:[u8;16],
    pub replacement:bool,
}
impl ModeChangeFence {
    fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        require_hash(&self.previous_definition_sha256)?;
        if self.previous_definition_revision==0||self.base_generation==[0;16]{return Err(CodecError::Inconsistent)}
        p.extend(self.previous_definition_sha256);p.extend(self.previous_definition_revision.to_be_bytes());p.extend(self.base_generation);Ok(())
    }
    fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let value=Self{previous_definition_sha256:hash(r)?,previous_definition_revision:r.u64()?,base_generation:id(r)?,replacement:false};
        value.append(&mut Vec::new())?;Ok(value)
    }
    pub fn matches(&self,row:&Declaration)->bool{
        self.previous_definition_sha256==row.original.content_sha256
            &&row.active.as_ref().is_some_and(|generation|generation.id==self.base_generation)
    }
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct ModeChangeIntent{
    pub fence:ModeChangeFence,
    pub original:Intent,
}
impl ModeChangeIntent{
    pub fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        if self.original.request.epoch<2||self.original.request.initial_lag_ms.is_some()
                ||self.original.request.identity.sources.len()!=1||self.original.request.identity.sources[0].ordinary().is_none()
                ||!matches!(&self.original.action,Action::Define(..))
                ||self.fence.replacement&&self.original.request.identity.dynamic_table{return Err(CodecError::Inconsistent)}
        self.fence.append(p)?;if self.fence.replacement{p.push(REPLACEMENT)}self.original.append(p)
    }
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let mut fence=ModeChangeFence::read(r)?;
        if r.rest.first()==Some(&REPLACEMENT){r.u8()?;fence.replacement=true}
        let value=Self{fence,original:Intent::read(r)?};value.append(&mut Vec::new())?;Ok(value)
    }
    pub fn statement_sha256(&self)->Result<Hash,CodecError>{
        let Action::Define(draft,_)=&self.original.action else{return Err(CodecError::Kind)};
        let mut body=if self.fence.replacement{b"PANGROVA-META-MATERIALIZATION-DEFINITION-REPLACEMENT-V17\0".to_vec()}
            else{b"PANGROVA-META-MATERIALIZATION-MODE-CHANGE-V17\0".to_vec()};
        Self{fence:self.fence.clone(),original:Intent{request:self.original.request.clone(),action:Action::Define(draft.clone(),OriginalAction::Reserve)}}.append(&mut body)?;
        Ok(Sha256::digest(body).into())
    }
    pub fn operation_id(&self)->Result<Vec<u8>,CodecError>{
        let mut body=if self.fence.replacement{b"PANGROVA-META-MATERIALIZATION-DEFINITION-REPLACEMENT-OP-V17\0".to_vec()}
            else{b"PANGROVA-META-MATERIALIZATION-MODE-CHANGE-OP-V17\0".to_vec()};
        framed(&mut body,self.original.request.owner.execution_id.as_bytes())?;
        body.push(self.original.number());Ok(Sha256::digest(body).to_vec())
    }
    pub fn transport_subject(&self)->(crate::root::directory::RootActorRole,Hash,Option<u64>){self.original.transport_subject()}
    pub fn custody_only(&self)->bool{self.original.custody_only()}
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct ModeChangeBinding{
    pub fence:ModeChangeFence,
    pub original_statement_sha256:Hash,
}
pub(super) fn append_binding(p:&mut Vec<u8>,request:&Request,bootstrap:Option<Hash>,interval:Option<&Interval>,
    dependency:Option<&DependencySeedBinding>,mode:Option<&ModeChangeBinding>)->Result<(),CodecError>{
    if let Some(value)=mode{
        if request.epoch<2||bootstrap.is_some()||interval.is_some()||dependency.is_some()
            ||request.identity.sources.len()!=1||request.identity.sources[0].ordinary().is_none()||value.fence.replacement&&request.identity.dynamic_table{return Err(CodecError::Inconsistent)}
        p.push(if value.fence.replacement{REPLACEMENT}else{MARKER});value.fence.append(p)?;require_hash(&value.original_statement_sha256)?;p.extend(value.original_statement_sha256);
    }Ok(())
}
pub(super) fn read_binding(r:&mut Cursor<'_>,request:&Request,bootstrap:Option<Hash>,interval:Option<&Interval>,
    dependency:Option<&DependencySeedBinding>)->Result<Option<ModeChangeBinding>,CodecError>{
    let replacement=match r.rest.first(){Some(&MARKER)=>false,Some(&REPLACEMENT)=>true,_=>return Ok(None)};
    r.u8()?;let mut fence=ModeChangeFence::read(r)?;fence.replacement=replacement;
    let value=ModeChangeBinding{fence,original_statement_sha256:hash(r)?};
    append_binding(&mut Vec::new(),request,bootstrap,interval,dependency,Some(&value))?;Ok(Some(value))
}

pub fn mode_change_key(g:u64,execution:&str)->Result<Vec<u8>,CodecError>{
    if crate::state::execution_owner_scope(execution)?!=crate::root::directory::EXECUTION_OWNER_SCOPE{return Err(CodecError::Inconsistent)}
    let mut result=prefix(g,MODE_CHANGE)?;framed(&mut result,execution.as_bytes())?;Ok(result)
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct ModeChangeRow{
    pub fence:ModeChangeFence,
    pub original_statement_sha256:Hash,
    pub pending:Pending,
    pub previous:Box<Declaration>,
    pub committed:Option<PersistedLogId>,
}
impl ModeChangeRow{
    pub fn key(&self,g:u64)->Result<Vec<u8>,CodecError>{mode_change_key(g,&self.pending.request.owner.execution_id)}
    pub fn binding(&self)->ModeChangeBinding{ModeChangeBinding{fence:self.fence.clone(),original_statement_sha256:self.original_statement_sha256}}
    pub fn matches_intent(&self,intent:&ModeChangeIntent)->bool{
        let Action::Define(draft,_)=&intent.original.action else{return false};
        self.fence==intent.fence&&self.pending.request==intent.original.request&&self.pending.draft==**draft
            &&intent.statement_sha256().ok()==Some(self.original_statement_sha256)
    }
    pub fn matches_seed(&self,seed:&Seed)->bool{
        self.committed.is_some()&&seed.mode_change.as_ref()==Some(&self.binding())&&seed.request==self.pending.request
            &&self.original().is_some_and(|reference|reference.content_sha256==seed.definition_sha256)
    }
    pub fn original(&self)->Option<&ImmutableObjectRef>{
        match &self.pending.phase{FrameTransferPhase::Verified{revision,..}=>Some(revision),_=>None}
    }
    pub fn append(&self,p:&mut Vec<u8>,revision:u64)->Result<(),CodecError>{
        self.fence.append(p)?;require_hash(&self.original_statement_sha256)?;p.extend(self.original_statement_sha256);
        let normalized=ModeChangeIntent{fence:self.fence.clone(),original:Intent{request:self.pending.request.clone(),
            action:Action::Define(Box::new(self.pending.draft.clone()),OriginalAction::Reserve)}};
        if normalized.statement_sha256()?!=self.original_statement_sha256{return Err(CodecError::Inconsistent)}
        self.pending.append(p)?;
        if !self.fence.matches(&self.previous)||self.previous.identity!=self.pending.request.identity
            ||self.previous.suspended||self.previous.epoch.checked_add(1)!=Some(self.pending.request.epoch){return Err(CodecError::Inconsistent)}
        self.previous.append(p)?;
        let latest=self.pending.cuts.verified_cut().or(self.pending.cuts.ack_cut()).or(self.pending.cuts.start_cut()).unwrap_or(self.pending.reserved);
        p.push(u8::from(self.committed.is_some()));
        if let Some(committed)=self.committed{
            if committed.index!=revision||self.original().is_none()||committed.index<=latest.index{return Err(CodecError::Inconsistent)}
            committed.append_payload(p);
        }else if latest.index!=revision{return Err(CodecError::Inconsistent)}
        if self.fence.replacement{p.push(REPLACEMENT)}
        Ok(())
    }
    pub(crate) fn read(r:&mut Cursor<'_>,revision:u64)->Result<Self,CodecError>{
        let mut fence=ModeChangeFence::read(r)?;let original_statement_sha256=hash(r)?;let pending=Pending::read(r)?;let previous=Box::new(Declaration::read(r)?);
        let committed=match r.u8()?{0=>None,1=>Some(PersistedLogId::read_payload(r)?),_=>return Err(CodecError::Kind)};
        if r.rest.first()==Some(&REPLACEMENT){r.u8()?;fence.replacement=true}
        let value=Self{fence,original_statement_sha256,pending,previous,committed};value.append(&mut Vec::new(),revision)?;Ok(value)
    }
}

// SPDX-License-Identifier: Apache-2.0
//! A direct Native call is not a DAG task. Keep one durable, bounded ticket per original reader.
use super::{framed,read_frame,hash,require_hash,CodecError,Cursor,Hash,InstantValue,RootActorRole};
use crate::source::{stage::StageWorker,training::Key};
use sha2::{Digest,Sha256};

#[derive(Clone,Debug,Eq,PartialEq)]
pub enum Grant {
    Sql(Hash),
    Dataset{key:Key,hold:Hash,lease:Hash,name:String,preparing:bool},
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct Ticket {
    pub reader:super::reader::Intent,pub grant:Grant,pub worker:StageWorker,pub epoch:u64,
    pub nonce:[u8;16],pub scope:Hash,pub command:Hash,pub opcode:u8,pub deadline:InstantValue,
}
impl Ticket {
    pub fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        self.reader.append(p)?;
        match &self.grant{
           Grant::Sql(pin)=>{require_hash(pin)?;p.push(1);p.extend(pin);}
           Grant::Dataset{key,hold,lease,name,preparing}=>{
               require_hash(hold)?;require_hash(lease)?;
               if key.tenant!=self.reader.table.tenant || self.reader.purpose!=1 || self.reader.field==0
                   || name.trim()!=name || name.is_empty() || name.len()>256 || name=="*" || name.chars().any(char::is_control)
                   || *preparing && self.opcode==29 {return Err(CodecError::Inconsistent);}
               p.push(2);key.append(p)?;p.extend(hold);p.extend(lease);framed(p,name.as_bytes())?;p.push(u8::from(*preparing));
           }
        }
        if !matches!(self.opcode,28|29|61) || self.nonce==[0;16] || self.epoch==0 || self.epoch>i64::MAX as u64{return Err(CodecError::Bounds);}
        self.worker.append(p)?;p.extend(self.epoch.to_be_bytes());p.extend(self.nonce);require_hash(&self.command)?;
        p.extend(self.command);require_hash(&self.scope)?;p.extend(self.scope);p.push(self.opcode);self.deadline.validate()?;self.deadline.append(p);Ok(())
    }
    fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let reader=super::reader::Intent::read(r)?;
        let grant=match r.u8()? {1=>Grant::Sql(hash(r)?),2=>Grant::Dataset{key:Key::read(r)?,hold:hash(r)?,lease:hash(r)?,
            name:String::from_utf8(read_frame(r,256)?).map_err(|_|CodecError::Utf8)?,
            preparing:match r.u8()?{0=>false,1=>true,_=>return Err(CodecError::Kind)}},_=>return Err(CodecError::Kind)};
        let v=Self{reader,grant,worker:StageWorker::read(r)?,epoch:r.u64()?,nonce:r.take(16)?.try_into().map_err(|_|CodecError::Bounds)?,
            command:hash(r)?,scope:hash(r)?,opcode:r.u8()?,deadline:InstantValue::read(r)?};v.append(&mut Vec::new())?;Ok(v)
    }
    pub fn digest(&self)->Result<Hash,CodecError>{
        let mut p=b"PANGROVA-LANCE-ORIGINAL-BLOB-READ-TICKET-V17\0".to_vec();self.append(&mut p)?;Ok(Sha256::digest(p).into())
    }
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub enum Phase {Issue,Enter,Joined(Hash)}
impl Phase{
    fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{match self{Self::Issue=>p.push(0),Self::Enter=>p.push(1),
       Self::Joined(h)=>{p.push(2);require_hash(h)?;p.extend(h);}}Ok(())}
    fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{match r.u8()?{0=>Ok(Self::Issue),1=>Ok(Self::Enter),2=>Ok(Self::Joined(hash(r)?)),_=>Err(CodecError::Kind)}}
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct Intent{pub ticket:Ticket,pub phase:Phase}
impl Intent{
    pub fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{self.ticket.append(p)?;self.phase.append(p)}
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{Ok(Self{ticket:Ticket::read(r)?,phase:Phase::read(r)?})}
    pub fn digest(&self)->Result<Hash,CodecError>{let mut p=b"PANGROVA-LANCE-ORIGINAL-BLOB-READ-CONTROL-V17\0".to_vec();self.append(&mut p)?;Ok(Sha256::digest(p).into())}
    pub fn operation_id(&self)->Result<Vec<u8>,CodecError>{let mut p=b"PANGROVA-LANCE-BLOB-READ-CONTROL-OP-V17\0".to_vec();
        p.extend(self.ticket.digest()?);p.push(match self.phase{Phase::Issue=>0,Phase::Enter=>1,Phase::Joined(_)=>2});Ok(Sha256::digest(p).to_vec())}
    pub fn transport_subject(&self)->(RootActorRole,Hash,Option<u64>){match self.phase{Phase::Issue=>self.ticket.reader.transport_subject(),
        _=>(RootActorRole::Worker,self.ticket.worker.certificate_sha256,Some(self.ticket.worker.enrollment_revision))}}
}
pub fn owner_key(g:u64,id:&str)->Result<Vec<u8>,CodecError>{
    crate::state::execution_owner_scope(id)?;
    let mut p=crate::state::generation_prefix(g)?;p.extend([super::retention::TAG,7]);
    framed(&mut p,crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE)?;framed(&mut p,id.as_bytes())?;Ok(p)
}
pub fn ticket_key(g:u64,ticket:&Hash)->Result<Vec<u8>,CodecError>{require_hash(ticket)?;
    let mut p=crate::state::generation_prefix(g)?;p.extend([super::retention::TAG,8]);framed(&mut p,crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE)?;p.extend(ticket);Ok(p)}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct Cell{pub original:Intent,pub reverse:bool}
impl Cell{
    pub fn key(&self,g:u64)->Result<Vec<u8>,CodecError>{if self.reverse{ticket_key(g,&self.original.ticket.digest()?)}else{owner_key(g,&self.original.ticket.reader.owner.execution_id)}}
    pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{p.push(u8::from(self.reverse));self.original.append(p)}
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{let reverse=match r.u8()?{0=>false,1=>true,_=>return Err(CodecError::Kind)};
        Ok(Self{reverse,original:Intent::read(r)?})}
}

/// Narrow mTLS selector. No command bodies or authority credentials are replicated by this RPC.
pub struct Advance{pub execution:String,pub ticket:Hash,pub command:Hash,pub scope:Hash,pub opcode:u8,pub phase:Phase,pub deadline:InstantValue}
impl Advance{pub fn validate(&self)->Result<(),CodecError>{
    if crate::state::execution_owner_scope(&self.execution)?!=crate::root::directory::EXECUTION_OWNER_SCOPE
        || !matches!(self.opcode,28|29|61) || matches!(self.phase,Phase::Issue){return Err(CodecError::Inconsistent);}
    require_hash(&self.ticket)?;require_hash(&self.command)?;require_hash(&self.scope)?;self.phase.append(&mut Vec::new())?;self.deadline.validate()
}}

/// Digest of what the Worker actually selected, never the digest of an unverified coordinator assertion.
pub fn native_scope(t:&Ticket,d:&super::Declaration,b:&crate::source::publication::NativeAcceptedRoot,manifest:bool)
    ->Result<Hash,CodecError>{
    let mut p=b"PANGROVA-LANCE-ORIGINAL-BLOB-READ-SCOPE-V17\0".to_vec();p.push(t.opcode);
    for v in [&t.reader.owner.execution_id,&t.reader.owner.owner_id,&t.reader.owner.owner_incarnation,&t.reader.actor.tenant,&t.reader.actor.principal]{
        framed(&mut p,v.as_bytes())?;
    }
    p.extend(t.reader.owner.fence.to_be_bytes());p.extend(t.epoch.to_be_bytes());p.extend(d.source.table_uuid()?);
    p.extend(d.source.stable_scope(&d.schema_sha256)?);p.extend(b.version.to_be_bytes());p.extend(b.membership_id);
    p.extend(b.manifest.content_sha256);p.extend(b.blob_field_id.to_be_bytes());
    if t.opcode!=61{
        let name=super::dataset_blob::blob_name(&d.document).ok_or(CodecError::Inconsistent)?;
        framed(&mut p,name.as_bytes())?;
    }
    p.extend(b.extent_row_root_sha256);p.extend(b.extent_root_sha256);p.extend(b.pack_index_sha256);
    b.extent_pack.append(&mut p,i64::MAX as u64)?;p.push(u8::from(manifest));
    if manifest{b.manifest.append(&mut p,i64::MAX as u64)?;}
    Ok(Sha256::digest(p).into())
}

#[cfg(test)]
mod tests{
    use super::*;
    use crate::{source::{acl::TableIdentity,publication::DdlExecutionOwner,session::SqlOwner},worker::{WorkerIdentity,WorkerFence}};
    fn ticket()->Ticket{
        let reader=super::super::reader::Intent{
            owner:DdlExecutionOwner{execution_id:"q-1".into(),owner_id:"coordinator".into(),owner_incarnation:"instance".into(),fence:1,
                coordinator_certificate_sha256:[1;32],coordinator_enrollment_revision:1},acceptance:[2;32],
            actor:SqlOwner{tenant:"tenant".into(),principal:"user".into()},authorization_revision:1,
            table:TableIdentity{tenant:"tenant".into(),catalog:"lake".into(),schema:"default".into(),table:"s".into()},
            incarnation:"v1".into(),catalog_revision:4,uuid:[3;16],version:5,field:3,purpose:1};
        Ticket{reader,grant:Grant::Sql([4;32]),worker:StageWorker{
            fence:WorkerFence{identity:WorkerIdentity{worker_id:"worker".into(),admission_domain_id:"12345678-1234-1234-8234-123456789abc".into(),
                incarnation_id:"12345678-1234-1234-8234-123456789abd".into()},generation:1,token:1},
            certificate_sha256:[5;32],enrollment_revision:2,registration_revision:3},epoch:9,nonce:[6;16],scope:[8;32],command:[7;32],
            opcode:28,deadline:InstantValue{epoch_second:1_900_000_000,nano:0}}
    }
    #[test]fn scoped_reader_has_one_slot_and_independent_worker_stages(){
        let t=ticket();let a=Intent{ticket:t.clone(),phase:Phase::Issue};
        let b=Intent{ticket:t.clone(),phase:Phase::Enter};let c=Intent{ticket:t.clone(),phase:Phase::Joined([9;32])};
        assert_ne!(a.transport_subject(),b.transport_subject());assert_eq!(b.transport_subject(),c.transport_subject());
        assert_ne!(a.operation_id().unwrap(),b.operation_id().unwrap());assert_ne!(b.operation_id().unwrap(),c.operation_id().unwrap());
        for i in [a,b,c]{
            let x=Cell{original:i.clone(),reverse:false};let y=Cell{original:i,reverse:true};
            assert_ne!(x.key(1).unwrap(),y.key(1).unwrap());assert_eq!(x.key(1).unwrap(),owner_key(1,"q-1").unwrap());
            let mut bytes=Vec::new();x.append(&mut bytes).unwrap();let mut r=Cursor::new(&bytes);
            assert_eq!(Cell::read(&mut r).unwrap(),x);r.finish().unwrap();
        }
        let mut other=t.clone();other.scope=[7;32];assert_ne!(t.digest().unwrap(),other.digest().unwrap());
    }
    #[test]fn preparing_dataset_has_only_proof_and_plan(){
        let mut t=ticket();t.grant=Grant::Dataset{key:Key{tenant:"tenant".into(),catalog:"lake".into(),schema:"default".into(),
            dataset:"training".into(),version:1},hold:[8;32],lease:[9;32],name:"payload".into(),preparing:true};
        for op in [28,61]{t.opcode=op;assert!(t.digest().is_ok());}for op in [29,0,62]{t.opcode=op;assert!(t.digest().is_err());}
    }
}

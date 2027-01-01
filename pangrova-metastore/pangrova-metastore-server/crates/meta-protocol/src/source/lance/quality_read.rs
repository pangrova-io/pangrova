// SPDX-License-Identifier: Apache-2.0
//! A borrowed quality child owns one immutable Lance version for scalar projections. It
//! never inherits an ordinary SQL, protected-row, or original Blob read grant.
use super::*;
use crate::task::window::QualityReadStage;

pub const MAX_PER_PARENT:usize=128;
const OWNER:u8=10;
const VERSION:u8=11;

fn positive(n:u64)->Result<(),CodecError>{
    if n==0 || n>i64::MAX as u64 {Err(CodecError::Bounds)}else{Ok(())}
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct Intent {
    pub parent:DdlExecutionOwner,
    pub acceptance:Hash,
    pub actor:SqlOwner,
    pub authorization_revision:u64,
    pub source:SourceIdentity,
    pub version:u64,
    pub child_execution:String,
    pub child_token:i64,
    pub rule_id:u64,
    pub rule_revision:u64,
    pub stage:QualityReadStage,
    pub expression_sha256:Hash,
    pub write_commit_fingerprint:Option<Hash>,
}
impl Intent {
    fn stage_tag(&self)->u8{match self.stage{QualityReadStage::Counts=>1,QualityReadStage::Samples=>2}}
    pub fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        self.parent.append(p)?;
        require_hash(&self.acceptance)?;p.extend(self.acceptance);
        self.actor.append(p)?;positive(self.authorization_revision)?;p.extend(self.authorization_revision.to_be_bytes());
        self.source.append(p)?;positive(self.version)?;p.extend(self.version.to_be_bytes());
        if self.actor.tenant!=self.source.table.tenant
            || self.child_execution==self.parent.execution_id || self.child_token<=0
            || crate::state::execution_owner_scope(&self.child_execution)?!=crate::root::directory::EXECUTION_OWNER_SCOPE
            || self.rule_id==0 || self.rule_id>self.rule_revision {
            return Err(CodecError::Inconsistent);
        }
        positive(self.rule_revision)?;opaque(self.child_execution.as_bytes())?;
        framed(p,self.child_execution.as_bytes())?;p.extend(self.child_token.to_be_bytes());
        p.extend(self.rule_id.to_be_bytes());p.extend(self.rule_revision.to_be_bytes());p.push(self.stage_tag());
        require_hash(&self.expression_sha256)?;p.extend(self.expression_sha256);
        if let Some(f)=self.write_commit_fingerprint{require_hash(&f)?;p.push(1);p.extend(f);}else{p.push(0);}
        Ok(())
    }
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let i=Self{
            parent:DdlExecutionOwner::read(r)?,acceptance:hash(r)?,actor:SqlOwner::read(r)?,
            authorization_revision:r.u64()?,source:SourceIdentity::read(r)?,version:r.u64()?,
            child_execution:String::from_utf8(read_frame(r,crate::command::MAX_ID_BYTES)?).map_err(|_|CodecError::NonCanonical)?,
            child_token:i64::try_from(r.u64()?).map_err(|_|CodecError::Bounds)?,
            rule_id:r.u64()?,rule_revision:r.u64()?,
            stage:match r.u8()?{1=>QualityReadStage::Counts,2=>QualityReadStage::Samples,_=>return Err(CodecError::NonCanonical)},
            expression_sha256:hash(r)?,
            write_commit_fingerprint:match r.u8()?{0=>None,1=>Some(hash(r)?),_=>return Err(CodecError::NonCanonical)},
        };
        i.append(&mut Vec::new())?;Ok(i)
    }
    pub fn decode(raw:&[u8])->Result<Self,CodecError>{
        let mut r=Cursor::new(raw);let i=Self::read(&mut r)?;r.finish()?;Ok(i)
    }
    pub fn digest(&self)->Result<Hash,CodecError>{
        let mut p=b"PANGROVA-META-LANCE-QUALITY-INPUT-V1\0".to_vec();self.append(&mut p)?;Ok(Sha256::digest(p).into())
    }
    pub fn operation_id(&self)->Result<Vec<u8>,CodecError>{
        self.append(&mut Vec::new())?;
        let mut p=b"PANGROVA-META-LANCE-QUALITY-INPUT-OP-V1\0".to_vec();
        framed(&mut p,self.parent.execution_id.as_bytes())?;
        p.extend(self.rule_id.to_be_bytes());p.push(self.stage_tag());Ok(Sha256::digest(p).to_vec())
    }
    pub fn owner_key(&self,g:u64)->Result<Vec<u8>,CodecError>{
        self.append(&mut Vec::new())?;
        let mut p=owner_prefix(g,&self.parent.execution_id)?;p.extend(self.rule_id.to_be_bytes());p.push(self.stage_tag());Ok(p)
    }
    pub fn version_key(&self,g:u64)->Result<Vec<u8>,CodecError>{
        self.append(&mut Vec::new())?;
        let mut p=version_prefix(g,self.source.table_uuid()?,self.version)?;p.extend(self.operation_id()?);Ok(p)
    }
    pub fn transport_subject(&self)->(RootActorRole,Hash,Option<u64>){
        (RootActorRole::Coordinator,self.parent.coordinator_certificate_sha256,Some(self.parent.coordinator_enrollment_revision))
    }
}
pub fn owner_prefix(g:u64,id:&str)->Result<Vec<u8>,CodecError>{
    if crate::state::execution_owner_scope(id)?!=crate::root::directory::EXECUTION_OWNER_SCOPE{return Err(CodecError::Inconsistent);}
    let mut p=generation_prefix(g)?;p.extend([super::retention::TAG,OWNER]);framed(&mut p,SECURITY_SOURCE_PUBLICATION_SCOPE)?;framed(&mut p,id.as_bytes())?;Ok(p)
}
pub fn version_prefix(g:u64,id:[u8;16],version:u64)->Result<Vec<u8>,CodecError>{
    positive(version)?;if id==[0;16]{return Err(CodecError::Inconsistent);}
    let mut p=generation_prefix(g)?;p.extend([super::retention::TAG,VERSION]);framed(&mut p,SECURITY_SOURCE_PUBLICATION_SCOPE)?;p.extend(id);p.extend(version.to_be_bytes());Ok(p)
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct Task{pub intent:Intent,pub pin_revision:u64,pub pin:Hash,pub plan:Hash,pub roster:Hash}
impl Task {
    pub fn canonical(&self)->Result<Vec<u8>,CodecError>{
        if self.pin_revision==0 || self.pin_revision>i64::MAX as u64{return Err(CodecError::Bounds);}
        let mut b=Vec::new();b.push(self.intent.stage_tag());b.extend(self.intent.expression_sha256);
        let mut i=Vec::new();self.intent.append(&mut i)?;if i.len()>2048{return Err(CodecError::Bounds);}
        framed(&mut b,&i)?;b.extend(self.pin_revision.to_be_bytes());
        for h in [self.pin,self.plan,self.roster]{require_hash(&h)?;b.extend(h);}Ok(b)
    }
    pub fn worker(&self,head:&SourceHead,files:&[crate::object::ImmutableObjectRef])->Result<Vec<u8>,CodecError>{
        let o=head.ordinary.as_ref().ok_or(CodecError::Inconsistent)?;
        if self.intent.source!=head.source || self.intent.version!=head.version || head.accepted.is_some()
            || (files.is_empty() && head.rows!=0) || files.len()>256{return Err(CodecError::Inconsistent);}
        let mut out=b"LQW2".to_vec();framed(&mut out,&self.canonical()?)?;out.extend(head.rows.to_be_bytes());
        o.manifest.append(&mut out,8*1024*1024)?;out.extend((files.len() as u16).to_be_bytes());
        let prefix=head.source.source_object_key("data")?+"/";let mut seen=std::collections::BTreeSet::new();
        for f in files{
            let tail=f.object_key.strip_prefix(&prefix).ok_or(CodecError::Inconsistent)?;
            if !tail.ends_with(".lance") || head.source.source_object_key(&format!("data/{tail}"))?!=f.object_key
                || f.scope_sha256!=head.source.exact_storage_scope_sha256 || f.provider!=head.source.provider()
                || !seen.insert(&f.object_key){return Err(CodecError::Inconsistent);}
            f.append(&mut out,64*1024*1024)?;if out.len()>96*1024{return Err(CodecError::Bounds);}
        }
        Ok(out)
    }
    pub fn blob_worker(&self,head:&SourceHead,history:&[(Hash,Hash,crate::object::ImmutableObjectRef)])->Result<Vec<u8>,CodecError>{
        let root=head.accepted.as_ref().ok_or(CodecError::Inconsistent)?;
        if head.ordinary.is_some() || self.intent.source!=head.source || self.intent.version!=head.version
            || head.rows!=root.rows || head.version!=root.version || head.rows==0 || history.len()>64
            || history.len() as u64!=head.version || !history.last().is_some_and(|(fp,sha,_)|
                *fp==root.membership_id && *sha==root.manifest.content_sha256) {return Err(CodecError::Inconsistent);}
        let mut out=b"LQW3".to_vec();
        framed(&mut out,&self.canonical()?)?;
        out.extend(head.rows.to_be_bytes());
        super::protected_task::append_history(&mut out,&root.manifest,history)?;
        Ok(out)
    }
}

/// Selected exact native object identity. The caller cannot author any of
/// these fields; only the checked original publication's source head can.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct Original {
    pub head_revision:u64,
    pub rows:u64,
    pub declaration:Hash,
    pub schema:Hash,
    pub fingerprint:Hash,
    pub manifest:crate::object::ImmutableObjectRef,
    pub basis: Basis,
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub enum Basis {
    Ordinary { payload:Hash, transaction:crate::object::ImmutableObjectRef },
    /// Commits the whole native closure, including the exact extent pack, schema and member root.
    Blob { commitment:Hash },
}
impl Original {
    pub fn selected(i:&Intent,d:&Declaration,h:&SourceHead)->Result<Self,CodecError>{
        if i.source!=h.source || d.source!=h.source || d.schema_sha256!=h.schema_sha256
            || i.version!=h.version || h.version.checked_add(1)!=Some(h.head_revision) {
            return Err(CodecError::Inconsistent);
        }
        let (fingerprint,manifest,basis)=match (&h.ordinary,&h.accepted) {
            (Some(root),None) if h.source.provider()==root.transaction.provider
                && root.transaction.scope_sha256==h.source.exact_storage_scope_sha256 => (
                    root.fingerprint,&root.manifest,
                    Basis::Ordinary{payload:root.payload_sha256,transaction:root.transaction.clone()}),
            (None,Some(root)) if (1..=64).contains(&h.version) && root.rows==h.rows && root.version==h.version
                && root.schema_sha256==h.schema_sha256 && h.source.dataset_uri.starts_with("s3://") => (
                    root.membership_id,&root.manifest,Basis::Blob{commitment:root.commitment(&h.source)?}),
            _=>return Err(CodecError::Inconsistent),
        };
        if h.source.provider()!=manifest.provider || manifest.scope_sha256!=h.source.exact_storage_scope_sha256
            || manifest.object_key!=h.source.source_object_key(&format!("_pangrova/prepared/{}.manifest",crate::source::publication::hex(&fingerprint)))?{
            return Err(CodecError::Inconsistent);
        }
        let v=Self{head_revision:h.head_revision,rows:h.rows,declaration:d.declaration_sha256,
            schema:h.schema_sha256,fingerprint,manifest:manifest.clone(),basis};
        v.append(&mut Vec::new())?;Ok(v)
    }
    fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        positive(self.head_revision)?;
        // Ordinary revisions are strictly positive. A zero discriminator preserves their
        // existing canonical bytes and digest while giving Blob its own root encoding.
        if matches!(self.basis,Basis::Blob{..}){
            if !(2..=65).contains(&self.head_revision) || self.rows==0
                || self.manifest.provider!=crate::object::ObjectProvider::S3 {
                return Err(CodecError::Inconsistent);
            }
            p.extend(0u64.to_be_bytes());
        }
        p.extend(self.head_revision.to_be_bytes());
        if self.rows>i64::MAX as u64{return Err(CodecError::Bounds);}
        p.extend(self.rows.to_be_bytes());
        let digest=match &self.basis {Basis::Ordinary{payload,..}=>payload,Basis::Blob{commitment}=>commitment};
        for h in [self.declaration,self.schema,self.fingerprint,*digest]{require_hash(&h)?;p.extend(h);}
        self.manifest.append(p,8*1024*1024)?;
        if let Basis::Ordinary{transaction,..}=&self.basis{transaction.append(p,8*1024*1024)?;}
        Ok(())
    }
    fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let first=r.u64()?;
        let head_revision=if first==0{r.u64()?}else{first};
        let rows=r.u64()?;let declaration=hash(r)?;let schema=hash(r)?;let fingerprint=hash(r)?;let digest=hash(r)?;
        let manifest=crate::object::ImmutableObjectRef::read(r,8*1024*1024)?;
        let basis=if first==0{Basis::Blob{commitment:digest}}else{
            Basis::Ordinary{payload:digest,transaction:crate::object::ImmutableObjectRef::read(r,8*1024*1024)?}
        };
        let v=Self{head_revision,rows,declaration,schema,fingerprint,manifest,basis};
        v.append(&mut Vec::new())?;Ok(v)
    }
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct Pin{pub intent:Intent,pub original:Original}
impl Pin {
    pub fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        if self.intent.version.checked_add(1)!=Some(self.original.head_revision){return Err(CodecError::Inconsistent);}
        self.intent.append(p)?;self.original.append(p)
    }
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let v=Self{intent:Intent::read(r)?,original:Original::read(r)?};v.append(&mut Vec::new())?;Ok(v)
    }
    pub fn digest(&self)->Result<Hash,CodecError>{
        let mut p=b"PANGROVA-META-LANCE-QUALITY-INPUT-PIN-V1\0".to_vec();self.append(&mut p)?;Ok(Sha256::digest(p).into())
    }
}
/// A metadata-only initial discovery. The source identity cannot be supplied or
/// guessed by a caller; the selected cut reconstructs it from the rule's table.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct Seed {
    pub parent:DdlExecutionOwner,pub acceptance:Hash,pub actor:SqlOwner,pub authorization_revision:u64,
    pub table:TableIdentity,pub incarnation:String,pub catalog_revision:u64,pub uuid:[u8;16],
    pub child_execution:String,pub child_token:i64,pub rule_id:u64,pub rule_revision:u64,pub stage:QualityReadStage,
    pub expression_sha256:Hash,pub write_commit_fingerprint:Option<Hash>,
}
impl Seed {
    pub fn decode(raw:&[u8])->Result<Self,CodecError>{
        let mut r=Cursor::new(raw);
        let v=Self{parent:DdlExecutionOwner::read(&mut r)?,acceptance:hash(&mut r)?,actor:SqlOwner::read(&mut r)?,
            authorization_revision:r.u64()?,table:TableIdentity::read(&mut r)?,
            incarnation:String::from_utf8(read_frame(&mut r,128)?).map_err(|_|CodecError::NonCanonical)?,
            catalog_revision:r.u64()?,uuid:r.take(16)?.try_into().map_err(|_|CodecError::Truncated)?,
            child_execution:String::from_utf8(read_frame(&mut r,crate::command::MAX_ID_BYTES)?).map_err(|_|CodecError::NonCanonical)?,
            child_token:i64::try_from(r.u64()?).map_err(|_|CodecError::Bounds)?,
            rule_id:r.u64()?,rule_revision:r.u64()?,
            stage:match r.u8()?{1=>QualityReadStage::Counts,2=>QualityReadStage::Samples,_=>return Err(CodecError::NonCanonical)},
            expression_sha256:hash(&mut r)?,
            write_commit_fingerprint:match r.u8()?{0=>None,1=>Some(hash(&mut r)?),_=>return Err(CodecError::NonCanonical)}};
        r.finish()?;
        if v.uuid==[0;16] || v.actor.tenant!=v.table.tenant || v.catalog_revision==0 || v.authorization_revision==0
            || v.rule_id==0 || v.rule_id>v.rule_revision || v.child_token<=0 || v.child_execution==v.parent.execution_id
            || v.incarnation.is_empty() || crate::state::execution_owner_scope(&v.child_execution)?!=crate::root::directory::EXECUTION_OWNER_SCOPE{
            return Err(CodecError::Inconsistent);
        }
        Ok(v)
    }
    pub fn bind(&self,source:SourceIdentity,version:u64)->Result<Intent,CodecError>{
        if self.table!=source.table || self.uuid!=source.table_uuid()? || self.incarnation!=source.deployment_incarnation
            || self.catalog_revision!=source.deployment_revision{return Err(CodecError::Inconsistent);}
        let i=Intent{parent:self.parent.clone(),acceptance:self.acceptance,actor:self.actor.clone(),
            authorization_revision:self.authorization_revision,source,version,child_execution:self.child_execution.clone(),
            child_token:self.child_token,rule_id:self.rule_id,rule_revision:self.rule_revision,stage:self.stage,
            expression_sha256:self.expression_sha256,write_commit_fingerprint:self.write_commit_fingerprint};
        i.append(&mut Vec::new())?;Ok(i)
    }
}
#[derive(Clone,Debug,Eq,PartialEq)]
pub enum Selection{Pinned{intent:Intent,revision:u64,digest:Hash},Preflight(Seed)}

#[derive(Clone,Debug,Eq,PartialEq)]
pub enum Cell{Owner(Pin),Version(Pin)}
impl Cell {
    pub fn key(&self,g:u64)->Result<Vec<u8>,CodecError>{
        match self{Self::Owner(p)=>p.intent.owner_key(g),Self::Version(p)=>p.intent.version_key(g)}
    }
    pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        match self{Self::Owner(v)=>{p.push(1);v.append(p)},Self::Version(v)=>{p.push(2);v.append(p)}}
    }
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        match r.u8()?{1=>Ok(Self::Owner(Pin::read(r)?)),2=>Ok(Self::Version(Pin::read(r)?)),_=>Err(CodecError::Kind)}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object::{ImmutableObjectRef, ObjectProvider};

    fn object(key: &str) -> ImmutableObjectRef {
        ImmutableObjectRef {
            provider: ObjectProvider::S3,
            scope_sha256: [1; 32],
            object_key: key.into(),
            version_id: "original-version".into(),
            size_bytes: 372,
            content_sha256: [2; 32],
        }
    }

    fn original(basis: Basis) -> Original {
        Original {
            head_revision: 2,
            rows: 3,
            declaration: [3; 32],
            schema: [4; 32],
            fingerprint: [5; 32],
            manifest: object("immutable/pages/manifest"),
            basis,
        }
    }

    fn decode(bytes: &[u8]) -> Result<Original, CodecError> {
        let mut r = Cursor::new(bytes);
        let original = Original::read(&mut r)?;
        r.finish()?;
        Ok(original)
    }

    #[test]
    fn quality_original_preserves_ordinary_identity_and_requires_a_distinct_blob_closure() {
        let transaction = object("immutable/pages/transaction");
        let ordinary = original(Basis::Ordinary {
            payload: [6; 32],
            transaction: transaction.clone(),
        });
        let mut expected = 2u64.to_be_bytes().to_vec();
        expected.extend(3u64.to_be_bytes());
        for digest in 3u8..=6 {
            expected.extend([digest; 32]);
        }
        ordinary.manifest.append(&mut expected, 8 * 1024 * 1024).unwrap();
        transaction.append(&mut expected, 8 * 1024 * 1024).unwrap();
        let mut bytes = Vec::new();
        ordinary.append(&mut bytes).unwrap();
        assert_eq!(bytes, expected);
        assert_eq!(decode(&bytes).unwrap(), ordinary);

        let blob = original(Basis::Blob { commitment: [6; 32] });
        bytes.clear();
        blob.append(&mut bytes).unwrap();
        assert_eq!(decode(&bytes).unwrap(), blob);
        assert!(decode(&bytes[8..]).is_err());
        assert!(decode(&bytes[..bytes.len() - 1]).is_err());
        bytes[24 + 96..24 + 128].fill(0);
        assert!(decode(&bytes).is_err());
    }

    #[test]
    fn quality_blob_cannot_exceed_verified_history_or_change_provider() {
        let mut blob = original(Basis::Blob { commitment: [6; 32] });
        blob.head_revision = 65;
        blob.append(&mut Vec::new()).unwrap();
        blob.head_revision = 66;
        assert!(blob.append(&mut Vec::new()).is_err());
        blob.head_revision = 2;
        blob.rows = 0;
        assert!(blob.append(&mut Vec::new()).is_err());
        blob.rows = 1;
        blob.manifest.provider = ObjectProvider::Oss;
        assert!(blob.append(&mut Vec::new()).is_err());
    }
}

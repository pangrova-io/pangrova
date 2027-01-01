// SPDX-License-Identifier: Apache-2.0
//! A table-wide row equality and optional constant mask. These are typed
//! operands, not SQL text, a file-read grant, or a principal-dependent rule.
use super::{boolean, read_string, string, AclIdentity, CodecError, Cursor};
use crate::{
    command::MetaScopeRoute,
    index::Hash,
    root::{directory::{RootActorRole, SECURITY_SOURCE_PUBLICATION_SCOPE}},
    source::{publication::SourceIdentity, session::{hash, require_hash}},
};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BigintOperand {
    pub field_id: u32,
    pub name: String,
    pub constant: i64,
}
impl BigintOperand {
    fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        let mut chars=self.name.bytes();
        if self.field_id>i32::MAX as u32 || self.name.len()>128
            || !chars.next().is_some_and(|c| c.is_ascii_alphabetic() || c==b'_')
            || !chars.all(|c| c.is_ascii_alphanumeric() || c==b'_')
        {return Err(CodecError::Inconsistent);}
        p.extend(self.field_id.to_be_bytes());string(p,&self.name)?;p.extend(self.constant.to_be_bytes());Ok(())
    }
    fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        Ok(Self{field_id:r.u32()?,name:read_string(r)?,constant:r.u64()? as i64})
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LanceProtectedPolicy {
    pub route:MetaScopeRoute,
    pub source:SourceIdentity,
    pub schema_sha256:Hash,
    pub declaration_sha256:Hash,
    /// The operator witnessed this positive native version; it is the CAS parent of installation, not a permanent snapshot grant.
    pub original_version:u64,
    pub original_is_blob:bool,
    pub original_fingerprint:Hash,
    pub original_manifest:Hash,
    pub expected_authorization_revision:u64,
    pub administrator_certificate_sha256:Hash,
    pub administrator_enrollment_revision:u64,
    pub fields:Vec<(u32,String)>,
    pub equals:BigintOperand,
    pub mask:Option<BigintOperand>,
    pub operator_public_key:Hash,
    pub operator_signature:[u8;64],
}
impl LanceProtectedPolicy {
    fn append_body(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        if self.route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE
            || !(1..=i64::MAX as u64).contains(&self.original_version)
            || !(1..i64::MAX as u64).contains(&self.expected_authorization_revision)
            || !(1..=i64::MAX as u64).contains(&self.administrator_enrollment_revision)
            || self.mask.as_ref().is_some_and(|m|m.field_id==self.equals.field_id || m.name.eq_ignore_ascii_case(&self.equals.name))
        {return Err(CodecError::Inconsistent);}
        self.route.append(p)?;self.source.append(p)?;
        for h in [self.schema_sha256,self.declaration_sha256,self.administrator_certificate_sha256,self.operator_public_key] { require_hash(&h)?;p.extend(h); }
        p.extend(self.original_version.to_be_bytes());p.push(u8::from(self.original_is_blob));
        for h in [self.original_fingerprint,self.original_manifest]{require_hash(&h)?;p.extend(h);}
        p.extend(self.expected_authorization_revision.to_be_bytes());
        p.extend(self.administrator_enrollment_revision.to_be_bytes());
        if self.fields.is_empty() || self.fields.len()>256 || !self.fields.windows(2).all(|w|w[0].0<w[1].0) {return Err(CodecError::Bounds);}
        let mut seen=std::collections::BTreeSet::new();
        p.extend((self.fields.len() as u16).to_be_bytes());
        for (id,name) in &self.fields {
            if *id>i32::MAX as u32 || name.is_empty() || name.len()>128 || !seen.insert(name.to_ascii_lowercase()) {return Err(CodecError::Inconsistent);}
            p.extend(id.to_be_bytes());string(p,name)?;
        }
        for operand in std::iter::once(&self.equals).chain(self.mask.iter()){
            if !self.fields.iter().any(|(id,name)|*id==operand.field_id && name==&operand.name){return Err(CodecError::Inconsistent);}
        }
        self.equals.append(p)?;p.push(u8::from(self.mask.is_some()));
        if let Some(m)=&self.mask {m.append(p)?;}
        Ok(())
    }
    pub fn signed_body(&self)->Result<Vec<u8>,CodecError>{
        let mut body=b"PANGROVA-META-LANCE-PROTECTED-SQL-POLICY-V17\0".to_vec();
        self.append_body(&mut body)?;Ok(body)
    }
    #[cfg(feature="bootstrap-signature")]
    pub fn verify(&self,provider:&rustls::crypto::CryptoProvider,trusted:Hash)->Result<(),CodecError>{
        crate::root::bootstrap::verify_operator_signature(provider,&self.operator_public_key,trusted,&self.signed_body()?,&self.operator_signature)
    }
    pub(crate) fn append(&self,p:&mut Vec<u8>)->Result<(),CodecError>{
        let start=p.len();self.append_body(p)?;if p.len()-start+64>24*1024{return Err(CodecError::Bounds);}if self.operator_signature==[0;64] {return Err(CodecError::Inconsistent);}
        p.extend(self.operator_signature);Ok(())
    }
    pub(crate) fn read(r:&mut Cursor<'_>)->Result<Self,CodecError>{
        let route=MetaScopeRoute::read(r)?;let source=SourceIdentity::read(r)?;
        let schema_sha256=hash(r)?;let declaration_sha256=hash(r)?;let administrator_certificate_sha256=hash(r)?;
        let operator_public_key=hash(r)?;let original_version=r.u64()?;let original_is_blob=boolean(r)?;
        let original_fingerprint=hash(r)?;let original_manifest=hash(r)?;let expected_authorization_revision=r.u64()?;let administrator_enrollment_revision=r.u64()?;
        let count=r.u16()? as usize;if !(1..=256).contains(&count){return Err(CodecError::Bounds);}
        let mut fields=Vec::with_capacity(count);for _ in 0..count{fields.push((r.u32()?,read_string(r)?));}
        let equals=BigintOperand::read(r)?;let mask=if boolean(r)?{Some(BigintOperand::read(r)?)}else{None};
        let operator_signature=r.take(64)?.try_into().map_err(|_|CodecError::Truncated)?;
        let value=Self{route,source,original_version,original_is_blob,original_fingerprint,original_manifest,schema_sha256,declaration_sha256,expected_authorization_revision,administrator_certificate_sha256,
            administrator_enrollment_revision,fields,equals,mask,operator_public_key,operator_signature};
        value.append(&mut Vec::new())?;Ok(value)
    }
    pub fn canonical(&self)->Result<Vec<u8>,CodecError>{let mut p=Vec::new();self.append(&mut p)?;Ok(p)}
    pub fn digest(&self)->Result<Hash,CodecError>{Ok(Sha256::digest(self.canonical()?).into())}
    pub fn operation_id(&self)->Result<Vec<u8>,CodecError>{Ok(self.digest()?.to_vec())}
    pub fn identity(&self)->AclIdentity{
        AclIdentity::LanceProtectedRead(self.source.table.clone(),self.source.deployment_incarnation.clone())
    }
    pub fn transport_subject(&self)->(RootActorRole,Hash,Option<u64>){
        (RootActorRole::Administrator,self.administrator_certificate_sha256,Some(self.administrator_enrollment_revision))
    }
}

#[cfg(all(test,feature="bootstrap-signature"))]
mod tests {
    use super::*;
    use super::super::{AclCell,TableIdentity};
    use aws_lc_rs::{rand::SystemRandom,signature::{Ed25519KeyPair,KeyPair}};
    #[test]
    fn root_signature_binds_real_native_parent_typed_operands_and_authorization_cas(){
        let pkcs=Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
        let key=Ed25519KeyPair::from_pkcs8(pkcs.as_ref()).unwrap();
        let physical="00000000-0000-4000-8000-000000000001";
        let source=SourceIdentity{table:TableIdentity{tenant:"tenant".into(),catalog:"lake".into(),schema:"default".into(),table:"events".into()},
            table_id:physical.into(),dataset_uri:format!("s3://bucket/tables/{physical}.lance"),generation:1,
            deployment_incarnation:"install-a".into(),deployment_revision:2,exact_storage_scope_sha256:[1;32]};
        let mut p=LanceProtectedPolicy{route:MetaScopeRoute{cluster_incarnation:b"cluster".to_vec(),group_id:b"group".to_vec(),
            scope_id:SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),owner_epoch:1,directory_revision:2,authority_epoch:3},source,
            schema_sha256:[2;32],declaration_sha256:[3;32],expected_authorization_revision:8,administrator_certificate_sha256:[4;32],
            administrator_enrollment_revision:5,original_version:3,original_is_blob:false,original_fingerprint:[5;32],original_manifest:[6;32],
            fields:vec![(2,"score".into()),(7,"id".into())],equals:BigintOperand{field_id:7,name:"id".into(),constant:44},mask:Some(BigintOperand{field_id:2,name:"score".into(),constant:0}),
            operator_public_key:key.public_key().as_ref().try_into().unwrap(),operator_signature:[0;64]};
        p.operator_signature=key.sign(&p.signed_body().unwrap()).as_ref().try_into().unwrap();
        let pin=Sha256::digest(p.operator_public_key).into();let crypto=rustls::crypto::aws_lc_rs::default_provider();
        p.verify(&crypto,pin).unwrap();assert!(p.verify(&crypto,[1;32]).is_err());
        let cell=AclCell::LanceProtectedRead(Box::new(p.clone()));let raw=cell.encode(9).unwrap();assert_eq!(AclCell::decode(&raw).unwrap(),(9,cell));
        for n in 0..8 {let mut other=p.clone();match n{0=>other.original_version+=1,1=>other.source.generation+=1,
            2=>other.equals.constant=101,3=>other.mask=None,4=>other.expected_authorization_revision+=1,5=>other.original_manifest[0]^=1,
            6=>other.original_is_blob=true,_=>other.route.owner_epoch+=1};assert!(other.verify(&crypto,pin).is_err());}
        let mut bad=p.clone();bad.equals.name="id OR true".into();assert!(bad.canonical().is_err());
        let mut bad=p.clone();bad.mask.as_mut().unwrap().field_id=bad.equals.field_id;assert!(bad.canonical().is_err());
        assert_ne!(p.identity().key(1).unwrap(),AclIdentity::PaimonRead(p.source.table.clone(),p.source.deployment_incarnation.clone()).key(1).unwrap());
    }
}

// SPDX-License-Identifier: Apache-2.0
//! Role-specific private Native interval authority. A signed task cannot
//! substitute a different historical base, target, or preparation.
use super::*;
use crate::index::Hash;
use sha2::{Digest,Sha256};

pub const INTERVAL_WINDOW_PREFIX:&[u8]=b"materialization-interval/v1/";
#[derive(Clone,Debug)]
pub struct IntervalTaskEndpoint{
    pub uuid:[u8;16],pub head_revision:u64,pub snapshot:u64,pub head_sha256:Hash,
    pub membership_sha256:Hash,pub schema:String,pub table:String,
}
impl IntervalTaskEndpoint{
    pub fn matches(&self,row:&RetainedSourceUse)->bool{
        self.uuid==row.source.table_uuid&&self.head_revision==row.head_revision&&Some(self.snapshot)==row.snapshot
            &&self.head_sha256==row.head_sha256&&self.membership_sha256==row.proof_digest()
            &&self.schema==row.source.schema&&self.table==row.source.table
            &&matches!(row.proof,OriginalSourceProof::Native{..})
    }
}
#[derive(Clone,Debug)]
pub struct IntervalTaskSelection{
    pub authorization_revision:u64,pub catalog_revision:u64,pub preparation:Hash,
    pub held_revision:u64,pub publication_revision:u64,pub retained_roster_sha256:Hash,pub interval_sha256:Hash,pub kind:IntervalKind,
    pub base_generation:[u8;16],pub before_snapshot:u64,pub base:IntervalTaskEndpoint,pub target:IntervalTaskEndpoint,
    pub catalog:String,pub catalog_incarnation:String,pub signed_approval_sha256:Hash,pub signed_roster_sha256:Hash,
    pub writer_binding_sha256:Hash,
    /// Exact grouped membership for keyed/CDC; absent for append/partition.
    pub grouped:Option<GroupedMembership>,
}
impl IntervalTaskSelection{
    pub fn valid(&self)->bool{
        self.authorization_revision>0&&self.catalog_revision>0&&self.publication_revision>0&&self.held_revision>self.publication_revision
            &&self.base_generation!=[0;16]&&self.base.uuid!=[0;16]&&self.target.uuid!=[0;16]&&self.base.uuid!=self.target.uuid
            &&self.before_snapshot>0&&self.target.snapshot>0&&self.before_snapshot!=self.target.snapshot&&self.base.snapshot>0
            &&self.base.schema==CANDIDATE_SCHEMA&&self.target.schema!=CANDIDATE_SCHEMA
            &&self.base.table==format!("{}{}",CANDIDATE_PREFIX,hex_id(self.base_generation))
            &&![self.preparation,self.retained_roster_sha256,self.interval_sha256,self.signed_approval_sha256,
                self.signed_roster_sha256,self.writer_binding_sha256,self.base.head_sha256,self.base.membership_sha256,
                self.target.head_sha256,self.target.membership_sha256].contains(&[0;32])
            &&self.base.head_revision>0&&self.target.head_revision>0&&!self.catalog.is_empty()&&!self.catalog_incarnation.is_empty()
            &&self.grouped.is_some()==self.kind.grouped()
    }
    pub fn matches(&self,preparation:&IntervalPreparation,base:&RetainedSourceUse,target:&RetainedSourceUse)->bool{
        self.valid()&&preparation.consumed_at.is_some()&&preparation.original.digest().ok()==Some(self.preparation)
            &&preparation.held_at.index==self.held_revision&&preparation.original.publication_revision==self.publication_revision
            &&preparation.roster_sha256==self.retained_roster_sha256&&preparation.original.base_generation==self.base_generation
            &&preparation.original.before_snapshot==self.before_snapshot&&preparation.original.target_snapshot==self.target.snapshot
            &&preparation.original.kind==self.kind&&preparation.original.grouped==self.grouped
            &&preparation.original.request.revision==self.authorization_revision
            &&preparation.original.request.identity.catalog_revision==self.catalog_revision
            &&preparation.original.request.identity.name.catalog==self.catalog
            &&preparation.original.request.identity.catalog_incarnation==self.catalog_incarnation
            &&self.base.matches(base)&&self.target.matches(target)
    }
}
fn hex_id(id:[u8;16])->String{id.iter().map(|v|format!("{v:02x}")).collect()}

pub fn interval_writer_binding(reservation:Hash,output:Hash,authorization:Hash,held:u64,cut:u64)->Result<Hash,CodecError>{
    for digest in [reservation,output,authorization]{crate::source::session::require_hash(&digest)?;}
    if cut==0||held<=cut{return Err(CodecError::Inconsistent)}
    let mut sha=Sha256::new();sha.update(b"PANGROVA-META-INTERVAL-WRITER-BINDING-V17\0");
    sha.update(reservation);sha.update(output);sha.update(authorization);sha.update(held.to_be_bytes());sha.update(cut.to_be_bytes());
    Ok(sha.finalize().into())
}
pub fn interval_window_id(prep:Hash,binding:Hash,approval:Hash)->Result<Vec<u8>,CodecError>{
    let mut id=INTERVAL_WINDOW_PREFIX.to_vec();
    for d in [prep,binding,approval]{crate::source::session::require_hash(&d)?;id.extend(d);}
    Ok(id)
}
pub fn interval_window_digests(id:&[u8])->Result<Option<(Hash,Hash,Hash)>,CodecError>{
    let Some(suffix)=id.strip_prefix(INTERVAL_WINDOW_PREFIX) else{return Ok(None)};
    if suffix.len()!=96{return Err(CodecError::Bounds)}
    let a=suffix[..32].try_into().map_err(|_|CodecError::Bounds)?;
    let b=suffix[32..64].try_into().map_err(|_|CodecError::Bounds)?;
    let c=suffix[64..].try_into().map_err(|_|CodecError::Bounds)?;
    for d in [a,b,c]{crate::source::session::require_hash(&d)?;}Ok(Some((a,b,c)))
}
pub fn original_materialization_window(id:&[u8])->Result<Option<usize>,CodecError>{
    if interval_window_digests(id)?.is_some(){Ok(Some(2))}
    else if let Some((empty,..))=dependency_window_digests(id)?{Ok(Some(if empty{0}else{1}))}
    else if let Some((empty,..))=full_window_digests(id)? {Ok(Some(if empty{0}else{1}))}else{Ok(None)}
}
pub fn interval_task_roster(seal:Hash,raw:&[u8])->Result<Vec<u8>,CodecError>{
    crate::source::session::require_hash(&seal)?;
    if !raw.starts_with(b"\xffMIV")||raw.len()>3072{return Err(CodecError::Bounds)}
    let mut body=b"MIV1".to_vec();body.extend(seal);crate::command::framed(&mut body,raw)?;Ok(body)
}

/// Bounded private response only after the same consumed preparation's original
/// owner and complete signed task selection were rechecked. It includes all
/// three independent native membership proofs, not just their commitments.
pub fn interval_native_evidence(preparation:&IntervalPreparation,selection:&IntervalTaskSelection,
    target:&RetainedSourceUse,before:&RetainedSourceUse,base:&RetainedSourceUse)->Result<Vec<u8>,CodecError>{
    if !selection.matches(preparation,base,target){return Err(CodecError::Inconsistent)}
    preparation.require_roles(target,before,base)?;
    let mut out=b"MII1".to_vec();
    let body=preparation.original.body()?;
    frame32(&mut out,&body)?;out.extend(preparation.held_at.index.to_be_bytes());
    out.extend(preparation.roster_sha256);out.extend(selection.interval_sha256);
    for row in [target,before,base]{
        let OriginalSourceProof::Native{membership_sha256,canonical}=&row.proof else{return Err(CodecError::Inconsistent)};
        out.push(row.role as u8);out.extend(row.original_digest()?);out.extend(row.source.table_uuid);
        out.extend(row.head_revision.to_be_bytes());out.extend(row.snapshot.ok_or(CodecError::Inconsistent)?.to_be_bytes());
        out.extend(row.head_sha256);
        for text in [&row.source.catalog,&row.source.schema,&row.source.table,&row.root,&row.metadata_uri]{
            frame32(&mut out,text.as_bytes())?;
        }
        frame32(&mut out,&row.metadata_reference()?)?;out.extend(membership_sha256);frame32(&mut out,canonical)?;
    }
    if let Some(grouped)=&selection.grouped{
        out.extend(b"MIG1");
        grouped.append(&mut out)?;
    }
    if out.len()>64*1024{return Err(CodecError::Bounds)}Ok(out)
}
/// Reads one exact grouped-membership section and reports its consumed bytes
/// so a task parser can advance its own slice. Only keyed kinds carry it.
pub fn decode_grouped(input:&[u8])->Result<(GroupedMembership,usize),CodecError>{
    let mut r=Cursor::new(input);let value=GroupedMembership::read(&mut r)?;
    Ok((value,input.len()-r.rest.len()))
}

fn frame32(out:&mut Vec<u8>,value:&[u8])->Result<(),CodecError>{
    if value.is_empty(){return Err(CodecError::Bounds)}
    out.extend(u32::try_from(value.len()).map_err(|_|CodecError::Bounds)?.to_be_bytes());out.extend(value);Ok(())
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]fn own_window_and_signature_never_alias_dependency(){
        let binding=interval_writer_binding([1;32],[2;32],[3;32],8,7).unwrap();
        assert_ne!(binding,dependency_writer_binding(false,[1;32],[2;32],[3;32],8,7).unwrap());
        let raw=b"\xffMIVoriginal";let signature=Sha256::digest(raw).into();
        let id=interval_window_id([4;32],binding,signature).unwrap();
        assert_eq!(original_materialization_window(&id).unwrap(),Some(2));
        assert!(dependency_window_digests(&id).unwrap().is_none());
        assert_eq!(interval_window_digests(&id).unwrap(),Some(([4;32],binding,signature)));
        assert!(interval_window_digests(&id[..id.len()-1]).is_err());
        assert!(interval_task_roster([5;32],b"\xffMDWoriginal").is_err());
        assert!(interval_task_roster([5;32],raw).unwrap().starts_with(b"MIV1"));
    }
    #[test]fn grouped_task_section_is_self_describing_and_bounded(){
        use crate::managed::iceberg::ManagedTableTarget;
        let source=ManagedTableTarget{tenant:"tenant".into(),catalog:"lake".into(),catalog_incarnation:"lake-1".into(),
            schema:"raw".into(),table:"items".into(),table_uuid:[3;16]};
        let fields=vec![GroupedField{id:7,name:"region".into(),scalar:GroupedScalar::String}];
        let keys=vec![vec![None],vec![Some("eu".into())]];
        let membership_sha256=GroupedMembership::digest(IntervalKind::AffectedKey,[0x66;16],17,23,&source,&fields,&keys).unwrap();
        let grouped=GroupedMembership{fields,keys,membership_sha256};
        let mut bytes=Vec::new();grouped.append(&mut bytes).unwrap();
        let (actual,used)=decode_grouped(&bytes).unwrap();
        assert_eq!(used,bytes.len());assert_eq!(actual,grouped);
        let mut trailing=bytes.clone();trailing.extend([9;4]);
        let (_,used)=decode_grouped(&trailing).unwrap();assert_eq!(used,bytes.len());
        assert!(decode_grouped(&[0u8;4]).is_err());
        assert!(decode_grouped(&bytes[..bytes.len()-1]).is_err());
    }
}

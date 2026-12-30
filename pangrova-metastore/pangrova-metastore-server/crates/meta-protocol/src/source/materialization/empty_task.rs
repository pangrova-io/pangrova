// SPDX-License-Identifier: Apache-2.0
//! A native zero-input private writer has no positive source snapshot or split.
use super::{TaskSelection, CodecError, framed, require_hash, identifier};
use crate::{index::Hash, managed::iceberg::{IcebergInput, IcebergInputProvenance, IcebergInputRequest,
    IcebergReadPurpose, IcebergSnapshot},source::publication::DdlExecutionOwner};

#[derive(Clone, Debug)]
pub struct EmptyTaskSelection {
    pub authorization_revision:u64,
    pub catalog_revision:u64,
    pub source_uuid:[u8;16],
    pub head_sha256:Hash,
    pub proof_sha256:Hash,
    pub metadata_sha256:Hash,
    pub catalog:String,
    pub catalog_incarnation:String,
    pub schema:String,
    pub table:String,
    pub output:TaskSelection,
}
impl EmptyTaskSelection {
    pub fn request(&self,tenant:&str,principal:&str,owner:DdlExecutionOwner,acceptance:Hash)
            ->Result<IcebergInputRequest,CodecError>{
        for hash in [self.head_sha256,self.proof_sha256,self.metadata_sha256,self.output.reservation,
                self.output.output,self.output.authorization] {require_hash(&hash)?;}
        if self.source_uuid==self.output.table_uuid || self.output.table_uuid==[0;16] {
            return Err(CodecError::Inconsistent);
        }
        let request=IcebergInputRequest{tenant:tenant.into(),principal:principal.into(),
            authorization_revision:self.authorization_revision,catalog:self.catalog.clone(),
            catalog_incarnation:self.catalog_incarnation.clone(),catalog_revision:self.catalog_revision,
            schema:self.schema.clone(),table:self.table.clone(),table_uuid:Some(self.source_uuid),
            snapshot:Some(IcebergSnapshot{head_revision:1,snapshot_id:0,head_sha256:self.head_sha256}),
            purpose:IcebergReadPurpose::EmptyDeclaration{owner,acceptance_sha256:acceptance}};
        request.validate()?;
        Ok(request)
    }
    pub fn admits(&self,input:&IcebergInput)->bool {
        input.table.table_uuid==self.source_uuid && input.table.head_revision==1 && input.snapshot.snapshot_id==0
            && input.snapshot.head_sha256==self.head_sha256 && input.policy.metadata.content_sha256==self.metadata_sha256
            && input.provenance==IcebergInputProvenance::EmptyDeclaration(self.proof_sha256)
            && input.policy.members.is_empty() && input.policy.row_filter.is_none()
            && input.policy.columns.iter().all(|c|c.readable&&c.mask.is_none())
    }
    /// Made from the actual selected authority, never from the signed request alone.
    pub fn canonical_evidence(&self,input:&IcebergInput)->Result<Vec<u8>,CodecError> {
        if !self.admits(input) || input.policy.columns.is_empty() || input.policy.columns.len()>1024 {
            return Err(CodecError::Inconsistent);
        }
        let mut out=b"MES1".to_vec();
        out.extend(input.table.table_uuid);
        framed(&mut out,input.table.location.as_bytes())?;
        framed(&mut out,input.table.metadata_location.as_bytes())?;
        framed(&mut out,&input.metadata_reference()?)?;
        out.extend(self.head_sha256);
        out.extend(self.proof_sha256);
        out.extend((input.policy.columns.len() as u16).to_be_bytes());
        let mut prior=0;
        for c in &input.policy.columns {
            if c.field_id<=prior {return Err(CodecError::Inconsistent);}
            identifier(&c.name)?;
            prior=c.field_id;
            out.extend(c.field_id.to_be_bytes());
            framed(&mut out,c.name.as_bytes())?;
        }
        if out.len()>64*1024 {return Err(CodecError::Bounds);}
        Ok(out)
    }
}

/// Exact original Native source observation for a positive materialization task.
/// The Worker independently opens this source version and proves its own actual split.
pub fn native_input_evidence(selection:&crate::managed::iceberg::IcebergTaskSelection,input:&IcebergInput)
        ->Result<Vec<u8>,CodecError>{
    let IcebergInputProvenance::NativeMembershipEvidence{digest,canonical,..}=&input.provenance
        else{return Err(CodecError::Inconsistent);};
    if *digest!=selection.roster_sha256 || input.table.table_uuid!=selection.table_uuid
        || input.snapshot!=selection.snapshot || input.snapshot.snapshot_id==0
        || input.policy.row_filter.is_some() || input.table.column_tags.requires_mask()
        || input.policy.columns.is_empty() || input.policy.columns.len()>1024
        || !input.policy.members.is_empty() || input.policy.columns.iter().any(|c|!c.readable||c.mask.is_some()){
        return Err(CodecError::Inconsistent);
    }
    let mut out=b"MNI1".to_vec();
    out.extend(input.table.table_uuid);
    framed(&mut out,input.table.location.as_bytes())?;
    framed(&mut out,input.table.metadata_location.as_bytes())?;
    framed(&mut out,&input.metadata_reference()?)?;
    out.extend(input.snapshot.head_sha256);
    out.extend(input.snapshot.snapshot_id.to_be_bytes());
    out.extend(digest);
    framed(&mut out,canonical)?;
    out.extend((input.policy.columns.len() as u16).to_be_bytes());
    let mut prior=0;
    for c in &input.policy.columns {
        if c.field_id<=prior{return Err(CodecError::Inconsistent);}
        identifier(&c.name)?;
        prior=c.field_id;
        out.extend(c.field_id.to_be_bytes());
        framed(&mut out,c.name.as_bytes())?;
    }
    if out.len()>64*1024{return Err(CodecError::Bounds);}
    Ok(out)
}

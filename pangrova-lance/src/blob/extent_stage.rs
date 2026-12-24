//! Original first extent conversion. The bounded legacy parent is independently
//! reopened before this module is called; only actual verified provider version
//! receipts may contribute to the final member root. Preflight uses no receipt authority.
use object_store::path::Path;
use prost::Message;
use sha2::{Digest, Sha256};

use crate::{
    canonical::pangrova::protocol::v2::{AcceptedSourceSnapshotRef, CatalogExecutionBinding, SourcePublicationReservation, LanceBlobAppendBase,
        LanceBlobExtentFinalizeInput, LanceBlobExtentRoot, LanceBlobStageInventory, LanceReadObjectReceipt,
        lance_blob_stage_inventory::member::Role},
    blob::retained_source::digest32,
    table::managed_reference::{blob_extent_scope, blob_extent_source_scope, ordinary_provider, require_legacy_receipts, require_legacy_snapshot},
    ffi::source_version::valid_version,
    write::write_identity::hex_digest,
};
use super::{
    extent_directory::{self as directory, Identity, Kind, Entry, Payload, Peak, PriorRow, RowLeaf},
    extent_pack_read::AcceptedPack,
    hierarchical_extent::{Extent, Child},
    member_page::{Link, Plan, PriorPage},
    member_root::{self, Member},
    managed_write::PreparedManagedBlob,
};

#[path="extent_successor_pack.rs"]
pub(super) mod extent_successor_pack;

const MAX_PACK: usize = 1024 * 1024;
const MAX_MEMBER: u64 = 64 * 1024 * 1024;
const OLD_MAX_BYTES: u64 = 256 * 1024 * 1024;

fn hash(data: &[u8]) -> [u8;32] { Sha256::digest(data).into() }

#[derive(Clone)]
pub(crate) struct LegacyExtentPrior {
    source: AcceptedSourceSnapshotRef,
    scope: [u8;32],
    field: i32,
    members: Vec<Member>,
    total_bytes: u64,
}
impl LegacyExtentPrior {
    /// The caller still independently reopens the original complete legacy
    /// parent. This explicit original origin roster only binds actual creator
    /// identities supplied by that same accepted source authority.
    pub(crate) fn from_base(base: &LanceBlobAppendBase) -> Result<Self,String> {
        let source=base.snapshot.as_ref().ok_or("Missing original legacy extent parent")?;
        require_legacy_snapshot(source)?;
        let receipts=base.receipts.as_ref().ok_or("Missing original legacy extent receipt cohort")?;
        require_legacy_receipts(receipts)?;
        if base.closure_profile!=0 || base.extent_root.is_some() || base.extent_pack.is_some()
            || base.rows==0 || base.rows>=4096 || receipts.objects.is_empty() || receipts.objects.len()>=256
            || base.legacy_origins.len()!=receipts.objects.len()
            || receipts.complete_data_objects!=receipts.objects.len() as u64 {
            return Err("First extent conversion requires the full bounded original legacy closure".into());
        }
        let field=base.blob_field_id.filter(|v|*v>=0).ok_or("Missing original extent field")?;
        let scope=blob_extent_scope(source)?;
        let mut members=Vec::with_capacity(receipts.objects.len());
        let mut total_bytes=0_u64;
        let mut previous="";
        for (origin,receipt) in base.legacy_origins.iter().zip(&receipts.objects) {
            let (size,_)=exact_receipt(source,receipt)?;
            if origin.relative_path!=receipt.relative_path || origin.relative_path.as_str()<=previous
                || origin.created_version==0 || origin.created_version>source.version
                || origin.created_intent_sha256.len()!=32
                || (origin.created_version==source.version
                    && hex_digest(&origin.created_intent_sha256)!=source.membership_id)
                || (origin.role!=3 && origin.role!=4)
                || (origin.role==3)!=receipt.relative_path.starts_with("data/")
                || (origin.role==4)!=receipt.relative_path.starts_with("_blobs/") {
                return Err("Legacy extent origin differs from the exact accepted creating member".into());
            }
            previous=&origin.relative_path;
            total_bytes=total_bytes.checked_add(size).ok_or("Original extent legacy byte overflow")?;
            members.push(Member{relative_path:receipt.relative_path.clone(),role:origin.role as u8,
                created_version:origin.created_version,created_intent:origin.created_intent_sha256.as_slice()
                    .try_into().map_err(|_|"Invalid original legacy creating intent")?,
                size,receipt:hash(&receipt.encode_to_vec())});
        }
        if total_bytes>OLD_MAX_BYTES {return Err("Original extent legacy closure exceeds its bounded grant".into())}
        Ok(Self{source:source.clone(),scope,field,members,total_bytes})
    }
}

/// Real version-zero allocation; unlike an accepted snapshot it has no manifest receipt or membership.
#[derive(Clone)]
pub(crate) struct CreateExtentAuthority {
    uri: String,
    exact_scope: Vec<u8>,
    scope: [u8;32],
    schema: [u8;32],
}
impl CreateExtentAuthority {
    pub(crate) fn new(catalog:&CatalogExecutionBinding,tenant:&str,uri:&str,exact_scope:&[u8],
            reservation:&SourcePublicationReservation,schema:[u8;32],intent:[u8;32])->Result<Self,String>{
        if uri.contains('%') || reservation.base_snapshot.is_some() || reservation.tenant_id!=tenant
            || reservation.exact_revision_scope_sha256!=exact_scope
            || reservation.manifest_relative_path!=format!("_pangrova/prepared/{}.manifest",hex_digest(&intent)) {
            return Err("Original extent CREATE requires its exact version-zero reservation".into());
        }
        Ok(Self{uri:uri.into(),exact_scope:exact_scope.to_vec(),scope:blob_extent_source_scope(catalog,tenant,
            &reservation.table_id,reservation.table_generation,uri,&schema,exact_scope)?,schema})
    }
    pub(crate) fn stable_scope(&self)->[u8;32]{self.scope}
}

pub(super) fn exact_receipt(source: &AcceptedSourceSnapshotRef, receipt: &LanceReadObjectReceipt)
        -> Result<(u64,[u8;32]),String> {
    exact_receipt_at(&source.dataset_uri,&source.exact_revision_scope_sha256,receipt)
}
fn exact_receipt_at(uri:&str,scope:&[u8],receipt:&LanceReadObjectReceipt)->Result<(u64,[u8;32]),String>{
    let provider=ordinary_provider(uri)?;
    let revision=receipt.revision.as_ref().ok_or("Original extent receipt lacks an exact revision")?;
    if uri.contains('%') {return Err("Noncanonical original extent root".into())}
    let uri=url::Url::parse(uri).map_err(|e|e.to_string())?;
    let key=uri.path().strip_prefix('/').ok_or("Original extent root has no key")?;
    let root=Path::parse(key).map_err(|e|e.to_string())?;
    let relative=Path::parse(&receipt.relative_path).map_err(|e|e.to_string())?;
    let target=Path::from_iter(root.parts().chain(relative.parts()));
    let size=revision.size_bytes.ok_or("Original extent receipt lacks size")?;
    if root.as_ref()!=key || relative.as_ref().is_empty() || relative.as_ref()!=receipt.relative_path
        || revision.provider!=provider as i32 || revision.scope_sha256!=scope
        || revision.object_key!=target.as_ref() || !valid_version(&revision.version_id)
        || size==0 || size>MAX_MEMBER {
        return Err("Original extent receipt differs from exact provider scope/key/version".into());
    }
    Ok((size,digest32(receipt.content_sha256.as_ref())?))
}

enum FirstExtentOrigin { Legacy(LegacyExtentPrior), Create(CreateExtentAuthority) }
impl FirstExtentOrigin {
    fn scope(&self)->[u8;32]{match self{Self::Legacy(v)=>v.scope,Self::Create(v)=>v.scope}}
    fn version(&self)->Result<u64,String>{match self{Self::Legacy(v)=>v.source.version.checked_add(1)
        .ok_or_else(||"Extent version overflow".into()),Self::Create(_)=>Ok(1)}}
    fn receipt_source(&self)->(&str,&[u8]){match self{Self::Legacy(v)=>(&v.source.dataset_uri,&v.source.exact_revision_scope_sha256),
        Self::Create(v)=>(&v.uri,&v.exact_scope)}}
}

/// Canonical original prefix facts are fixed before any provider PUT.
pub(crate) struct FirstExtent {
    origin: FirstExtentOrigin,
    field: i32,
    intent: [u8;32],
    version: u64,
    rows: u64,
    row_root: [u8;32],
    leaves: Vec<RowLeaf>,
    preflight: Option<(u32,u32)>,
}
impl FirstExtent {
    pub(crate) fn new(prior:LegacyExtentPrior,prepared:&PreparedManagedBlob,intent:[u8;32])
            -> Result<Self,String> {
        let version=prior.source.version.checked_add(1).ok_or("Extent version overflow")?;
        let rows=prepared.manifest.next_row_id;
        if prepared.manifest.version!=version || prepared.qualified_blob_field_id()?!=prior.field
            || rows==0 || rows>4096 {
            return Err("First extent conversion must preserve the original complete bounded row domain".into());
        }
        let facts=prepared.extent_rows(prior.field).map_err(|e|e.to_string())?;
        let row_root=prepared.tree_root(prior.field).map_err(|e|e.to_string())?.1;
        Self::from_observed(prior,intent,version,rows,row_root,facts)
    }

    pub(crate) fn from_observed(prior:LegacyExtentPrior,intent:[u8;32],version:u64,rows:u64,
            row_root:[u8;32],facts:Vec<Option<(u64,[u8;32])>>)->Result<Self,String>{
        let field=prior.field;
        Self::from_origin(FirstExtentOrigin::Legacy(prior),field,intent,version,rows,row_root,facts)
    }

    pub(crate) fn create(authority:CreateExtentAuthority,prepared:&PreparedManagedBlob,intent:[u8;32])
            ->Result<Self,String>{
        let field=prepared.qualified_blob_field_id()?;
        if prepared.physical_schema_sha256!=authority.schema {
            return Err("Original extent CREATE physical schema differs from its reservation".into());
        }
        let facts=prepared.extent_rows(field).map_err(|e|e.to_string())?;
        let row_root=prepared.tree_root(field).map_err(|e|e.to_string())?.1;
        Self::from_created(authority,field,intent,prepared.manifest.version,prepared.manifest.next_row_id,row_root,facts)
    }
    pub(crate) fn from_created(authority:CreateExtentAuthority,field:i32,intent:[u8;32],version:u64,rows:u64,
            row_root:[u8;32],facts:Vec<Option<(u64,[u8;32])>>)->Result<Self,String>{
        Self::from_origin(FirstExtentOrigin::Create(authority),field,intent,version,rows,row_root,facts)
    }
    fn from_origin(origin:FirstExtentOrigin,field:i32,intent:[u8;32],version:u64,rows:u64,
            row_root:[u8;32],facts:Vec<Option<(u64,[u8;32])>>)->Result<Self,String>{
        if version!=origin.version()? || field<0 || rows==0 || rows>4096 || facts.len() as u64!=rows {
            return Err("Original extent observed row roster differs".into());
        }
        let leaves=facts.chunks(256).enumerate().map(|(index,chunk)|RowLeaf{
            scope:origin.scope(),field:field as u32,version,first:(index*256) as u64,facts:chunk.to_vec()
        }).collect();
        Ok(Self{origin,field,intent,version,rows,row_root,leaves,preflight:None})
    }

    pub(crate) fn row_root(&self)->[u8;32]{self.row_root}

    /// The full P1 import plus actual new paths must fit before any member PUT.
    pub(crate) fn preflight(&mut self,inventory:&LanceBlobStageInventory,metadata_budget:u64)->Result<(),String>{
        if self.preflight.is_some(){return Err("Original extent preflight is already frozen".into())}
        let metadata=inventory.members.iter().filter(|m|m.role==Role::Manifest as i32||m.role==Role::Transaction as i32)
            .try_fold(0_u64,|sum,m|sum.checked_add(m.size_bytes)).ok_or("Extent metadata overflow")?;
        if metadata.checked_add(MAX_PACK as u64).is_none_or(|v|v>metadata_budget){
            return Err("Original extent metadata cannot reserve the entire bounded pack".into());
        }
        let members=current_members_at(self.origin.receipt_source(),self.version,self.rows,self.intent,self.row_root,inventory,None)?;
        let (_,seal)=self.build(&members)?;
        self.preflight=Some((seal.index_bytes,seal.object_bytes));
        Ok(())
    }

    pub(crate) fn final_pack(&self,inventory:&LanceBlobStageInventory,verified:&LanceBlobExtentFinalizeInput)
            ->Result<(Vec<u8>,LanceBlobExtentRoot),String>{
        if verified.initial_inventory_sha256!=hash(&inventory.encode_to_vec()){
            return Err("Original extent initial inventory digest differs".into());
        }
        let members=current_members_at(self.origin.receipt_source(),self.version,self.rows,self.intent,self.row_root,inventory,Some(verified))?;
        let (bytes,seal)=self.build(&members)?;
        if self.preflight!=Some((seal.index_bytes,seal.object_bytes)){
            return Err("Original actual receipt pack exceeds or differs from its pre-PUT shape".into());
        }
        Ok((bytes,extent_root(seal)))
    }

    fn build(&self,current:&[Member])->Result<(Vec<u8>,directory::Seal),String>{
        let (mut plan,mut link,mut member_count,mut member_bytes)=match &self.origin {
            FirstExtentOrigin::Legacy(prior)=>{
                let (plan,link)=Plan::from_verified_legacy(prior.scope,self.version,self.intent,MAX_PACK,&prior.members)
                    .ok_or("Original legacy exact member pack cannot fit")?;
                (plan,Some(link),prior.members.len() as u64,prior.total_bytes)
            },
            FirstExtentOrigin::Create(authority)=>(Plan::new(authority.scope,self.version,self.intent,MAX_PACK)
                .ok_or("Original empty extent plan cannot fit")?,None,0,0),
        };
        for member in current{
            link=Some(plan.insert(link,member,&[]).ok_or("Original extent delta cannot fit")?);
            member_count=member_count.checked_add(1).ok_or("Extent member count overflow")?;
            member_bytes=member_bytes.checked_add(member.size).ok_or("Extent member byte overflow")?;
        }
        let member_link=link.ok_or("Missing original extent member root")?;
        let (compact_pages,compact_link)=plan.finalize(&member_link).ok_or("Original extent compact page root differs")?;
        let member_root=member_root::commitment_for(self.origin.scope(),self.version,self.intent,member_count,
            member_bytes,member_link.root_digest().ok_or("Invalid original extent member root")?)
            .ok_or("Invalid original extent root commitment")?;
        let identity=Identity{scope:self.origin.scope(),intent:self.intent,field:self.field as u32,
            version:self.version,rows:self.rows,members:member_count,member_bytes,row_root:self.row_root,
            member_root,parent_pack:None};
        let mut payloads=Vec::new();let mut children=Vec::new();let mut leaf_peaks=Vec::new();
        for (ordinal,leaf) in self.leaves.iter().enumerate(){
            let bytes=leaf.encode().ok_or("Invalid original actual extent leaf")?;
            let proof=leaf.semantic().ok_or("Invalid original observed extent leaf root")?;
            let rows=leaf.facts.len() as u64;
            let e=Entry{kind:Kind::RowLeaf,id:ordinal as u16,first:leaf.first,rows,offset:0,
                len:bytes.len().try_into().map_err(|_|"Extent leaf length overflow")?,sha:hash(&bytes),proof};
            children.push(Child{first:e.first,rows:e.rows,version:self.version,bytes:u64::from(e.len),
                receipt:directory::local_row_binding(&identity,&e).ok_or("Invalid same-pack extent row reference")?,
                content:e.sha,proof});
            leaf_peaks.push(Peak{first:e.first,rows:e.rows,digest:proof});
            payloads.push(Payload{kind:e.kind,id:e.id,first:e.first,rows:e.rows,bytes,proof});
        }
        let peaks=directory::frontier_from_leaves(identity.field,self.rows,&leaf_peaks).ok_or("Invalid original extent frontier")?;
        if directory::semantic_row_root(identity.field,self.rows,&peaks)!=Some(self.row_root){
            return Err("Original actual row frontier differs from independent SDK V3 root".into());
        }
        let node=Extent{scope:identity.scope,field:identity.field,version:self.version,level:1,first:0,rows:self.rows,
            children}.encode().ok_or("Invalid original bounded conversion hierarchy")?;
        payloads.push(Payload{kind:Kind::RowNode,id:0,first:0,rows:self.rows,proof:hash(&node),bytes:node});
        for (ordinal,bytes) in compact_pages.into_iter().enumerate(){
            payloads.push(Payload{kind:Kind::MemberPage,id:ordinal as u16,first:0,rows:0,proof:hash(&bytes),bytes});
        }
        directory::build(identity,peaks,0,&compact_link,&payloads,vec![],|_|false,|_|false)
            .ok_or_else(||"Original extent directory exceeds its independently verified bounded pack".into())
    }
}

/// Only independently reopened accepted packs may be carried into a typed APPEND.
/// All present ancestor bytes are bounded before the private COW plan is built.
pub(crate) struct SuccessorExtent {
    source: AcceptedSourceSnapshotRef,
    prior: AcceptedPack,
    ancestors: Vec<AcceptedPack>,
    previous_rows: Vec<PriorRow>,
    member_pages: Vec<PriorPage>,
    member_link: Link,
    intent: [u8;32],
    version: u64,
    rows: u64,
    row_root: [u8;32],
    old_tail: Vec<Option<(u64,[u8;32])>>,
    suffix: Vec<Option<(u64,[u8;32])>>,
    preflight: Option<(u32,u32)>,
}
impl SuccessorExtent {
    pub(crate) fn new(source:AcceptedSourceSnapshotRef,prior:AcceptedPack,ancestors:Vec<AcceptedPack>,
            prepared:&PreparedManagedBlob,intent:[u8;32])->Result<Self,String>{
        if prepared.qualified_blob_field_id()? as u32!=prior.directory().identity.field{
            return Err("Original typed successor field differs".into())
        }
        let facts=prepared.extent_successor().map_err(|e|e.to_string())?;
        Self::from_observed(source,prior,ancestors,intent,prepared.manifest.version,
            prepared.manifest.next_row_id,facts.old_tail.clone(),facts.suffix.clone())
    }

    pub(crate) fn from_observed(source:AcceptedSourceSnapshotRef,prior:AcceptedPack,ancestors:Vec<AcceptedPack>,
            intent:[u8;32],version:u64,rows:u64,old_tail:Vec<Option<(u64,[u8;32])>>,
            suffix:Vec<Option<(u64,[u8;32])>>)->Result<Self,String>{
        let previous=&prior.directory().identity;
        crate::table::managed_reference::validate_extent_snapshot(&source)?;
        if source.version!=previous.version||source.membership_id!=hex_digest(&previous.intent)
            ||blob_extent_scope(&source)?!=previous.scope||source.closure_profile!=2
            ||version!=previous.version.checked_add(1).ok_or("Original typed successor version overflow")?
            ||old_tail.len() as u64!=previous.rows%256||suffix.is_empty()||suffix.len()>4096
            ||rows!=previous.rows.checked_add(suffix.len() as u64).ok_or("Original typed successor row overflow")?
            ||rows>1u64<<32||ancestors.len()>128{
            return Err("Original typed successor differs from its exact accepted parent".into())
        }
        let mut receipts=std::collections::BTreeSet::from([prior.receipt()]);
        let mut versions=std::collections::BTreeSet::from([previous.version]);
        let mut total=prior.pack_bytes();
        for parent in &ancestors{
            let id=&parent.directory().identity;
            if id.scope!=previous.scope||id.field!=previous.field||id.version>=previous.version
                ||id.rows>=previous.rows||!receipts.insert(parent.receipt())||!versions.insert(id.version){
                return Err("Original typed successor ancestor roster differs".into())
            }
            total=total.checked_add(parent.pack_bytes()).ok_or("Original typed successor ancestor bytes overflow")?;
        }
        if total>8*MAX_PACK{return Err("Original typed successor ancestor proof exceeds its bounded grant".into())}
        if prior.next_successor_prior(&ancestors)?.is_some(){
            return Err("Original typed successor requires its exact discovered ancestor pack".into())
        }
        let previous_rows=prior.complete_row_ranges(&ancestors).ok_or("Original typed successor row ancestry incomplete")?;
        let mut member_pages=prior.retained_member_pages().ok_or("Original typed successor member page invalid")?;
        let member_link=prior.retained_member_root(&member_pages).ok_or("Original typed successor member root invalid")?;
        if member_root::commitment_for(previous.scope,previous.version,previous.intent,previous.members,
                previous.member_bytes,member_link.root_digest().ok_or("Original typed parent root invalid")?)
                !=Some(previous.member_root){
            return Err("Original typed successor accepted member commitment differs".into())
        }
        for parent in &ancestors{
            member_pages.extend(parent.retained_member_pages().ok_or("Original ancestor member page invalid")?);
        }
        let row_root=extent_successor_pack::row_root(prior.directory(),&previous_rows,version,rows,&old_tail,&suffix)
            .ok_or("Original independently observed successor row root differs")?;
        Ok(Self{source,prior,ancestors,previous_rows,member_pages,member_link,intent,version,rows,row_root,
            old_tail,suffix,preflight:None})
    }

    pub(crate) fn row_root(&self)->[u8;32]{self.row_root}

    pub(crate) fn preflight(&mut self,inventory:&LanceBlobStageInventory,metadata_budget:u64)->Result<(),String>{
        if self.preflight.is_some(){return Err("Original extent preflight is already frozen".into())}
        let metadata=inventory.members.iter().filter(|m|m.role==Role::Manifest as i32||m.role==Role::Transaction as i32)
            .try_fold(0_u64,|sum,m|sum.checked_add(m.size_bytes)).ok_or("Extent metadata overflow")?;
        if metadata.checked_add(MAX_PACK as u64).is_none_or(|v|v>metadata_budget){
            return Err("Original extent metadata cannot reserve the entire bounded pack".into());
        }
        let members=current_members(&self.source,self.version,self.rows,self.intent,self.row_root,inventory,None)?;
        let (_,seal)=self.build(&members)?;
        self.preflight=Some((seal.index_bytes,seal.object_bytes));
        Ok(())
    }

    pub(crate) fn final_pack(&self,inventory:&LanceBlobStageInventory,verified:&LanceBlobExtentFinalizeInput)
            ->Result<(Vec<u8>,LanceBlobExtentRoot),String>{
        if verified.initial_inventory_sha256!=hash(&inventory.encode_to_vec()){
            return Err("Original extent initial inventory digest differs".into());
        }
        let members=current_members(&self.source,self.version,self.rows,self.intent,self.row_root,inventory,Some(verified))?;
        let (bytes,seal)=self.build(&members)?;
        if self.preflight!=Some((seal.index_bytes,seal.object_bytes)){
            return Err("Original actual receipt pack exceeds or differs from its pre-PUT shape".into());
        }
        Ok((bytes,extent_root(seal)))
    }

    fn build(&self,current:&[Member])->Result<(Vec<u8>,directory::Seal),String>{
        let previous=&self.prior.directory().identity;
        let scope=previous.scope;let field=previous.field;
        let verify_row=|row:&PriorRow|std::iter::once(&self.prior).chain(&self.ancestors)
            .any(|pack|pack.verifies_row_prior(row,scope,field));
        extent_successor_pack::build(self.prior.directory(),self.prior.pack_sha(),&self.previous_rows,
            &self.member_pages,&self.member_link,self.intent,self.version,self.rows,self.row_root,
            &self.old_tail,&self.suffix,current,verify_row)
    }
}

pub(crate) enum ExtentDraft { First(FirstExtent), Successor(SuccessorExtent) }
impl ExtentDraft {
    pub(crate) fn row_root(&self)->[u8;32]{match self{Self::First(v)=>v.row_root(),Self::Successor(v)=>v.row_root()}}
    pub(crate) fn preflight(&mut self,inventory:&LanceBlobStageInventory,budget:u64)->Result<(),String>{
        match self{Self::First(v)=>v.preflight(inventory,budget),Self::Successor(v)=>v.preflight(inventory,budget)}
    }
    pub(crate) fn final_pack(&self,inventory:&LanceBlobStageInventory,verified:&LanceBlobExtentFinalizeInput)
            ->Result<(Vec<u8>,LanceBlobExtentRoot),String>{
        match self{Self::First(v)=>v.final_pack(inventory,verified),Self::Successor(v)=>v.final_pack(inventory,verified)}
    }
}

/// Original same prefix receipt-to-member conversion for first and successor profiles.
fn current_members(source:&AcceptedSourceSnapshotRef,version:u64,rows:u64,intent:[u8;32],row_root:[u8;32],inventory:&LanceBlobStageInventory,verified:Option<&LanceBlobExtentFinalizeInput>)
        -> Result<Vec<Member>,String>{
    current_members_at((&source.dataset_uri,&source.exact_revision_scope_sha256),version,rows,intent,row_root,inventory,verified)
}
fn current_members_at((uri,scope):(&str,&[u8]),version:u64,rows:u64,intent:[u8;32],row_root:[u8;32],inventory:&LanceBlobStageInventory,verified:Option<&LanceBlobExtentFinalizeInput>)
        -> Result<Vec<Member>,String>{
    if inventory.closure_profile!=2 || inventory.version!=version || inventory.rows!=rows
        || inventory.publication_intent_sha256!=intent
        || inventory.producer_extent_row_root_sha256!=row_root || inventory.producer_extent_root.is_some()
        || verified.is_some_and(|v|v.verified_prefix.len()!=inventory.members.len()) {
        return Err("Original extent stage differs from its frozen prefix".into());
    }
    let mut members=Vec::new();
    for (ordinal,fact) in inventory.members.iter().enumerate(){
        let receipt=if let Some(verified)=verified{
            let receipt=&verified.verified_prefix[ordinal];
            let (size,digest)=exact_receipt_at(uri,scope,receipt)?;
            if receipt.relative_path!=fact.relative_path || size!=fact.size_bytes || digest.as_slice()!=fact.sha256{
                return Err("Original verified extent receipt differs from its frozen ordinal".into());
            }
            hash(&receipt.encode_to_vec())
        }else{
            // Fixed-width placeholder for shape accounting only. This
            // digest is never returned, stored or used as an actual receipt.
            hash(fact.relative_path.as_bytes())
        };
        if fact.role==Role::Data as i32 || fact.role==Role::Media as i32{
            members.push(Member{relative_path:fact.relative_path.clone(),role:fact.role as u8,
                created_version:version,created_intent:intent,size:fact.size_bytes,receipt});
        }
    }
    if members.is_empty() || members.len()>256{return Err("Extent delta member count differs".into())}
    Ok(members)
}


fn extent_root(seal:directory::Seal)->LanceBlobExtentRoot{
    let id=seal.identity;
    LanceBlobExtentRoot{format_version:1,source_scope_sha256:id.scope.to_vec(),
            publication_intent_sha256:id.intent.to_vec(),version:id.version,rows:id.rows,
            data_objects:id.members,data_bytes:id.member_bytes,blob_field_id:Some(id.field as i32),
            row_root_sha256:id.row_root.to_vec(),member_root_sha256:id.member_root.to_vec(),
            pack_index_sha256:seal.index_sha.to_vec(),pack_index_bytes:u64::from(seal.index_bytes),
            pack_bytes:u64::from(seal.object_bytes),pack_sha256:seal.object_sha.to_vec(),
            parent_pack_sha256:id.parent_pack.map(|value|value.to_vec()).unwrap_or_default()}
}


/// Same canonical receipt digest as the original Java phase owner.
pub(crate) fn verified_prefix_digest(input:&LanceBlobExtentFinalizeInput)->Result<[u8;32],String>{
    if input.initial_inventory_sha256.len()!=32 || input.verified_prefix.len()<3
        || input.verified_prefix.len()>258 || input.encoded_len()>MAX_PACK{
        return Err("Original verified extent prefix request exceeds its bound".into());
    }
    let mut h=Sha256::new();h.update(b"pangrova.lance.managed-blob.verified-prefix.v1\0");
    h.update(&input.initial_inventory_sha256);h.update((input.verified_prefix.len() as u32).to_be_bytes());
    for receipt in &input.verified_prefix{let bytes=receipt.encode_to_vec();h.update((bytes.len() as u32).to_be_bytes());h.update(bytes)}
    Ok(h.finalize().into())
}

/// Versioned inventory framing preserves the old prefix digest, with one
/// explicitly distinct domain for the terminal pack ordinal.
pub(crate) fn inventory_digest(members:&[crate::canonical::pangrova::protocol::v2::lance_blob_stage_inventory::Member],
        terminal:bool)->Result<[u8;32],String>{
    let mut h=Sha256::new();
    h.update(if terminal {b"pangrova.lance.managed-blob.members.v2\0"} else {b"pangrova.lance.managed-blob.members.v1\0"});
    h.update(u32::try_from(members.len()).map_err(|_|"Extent member count overflow")?.to_be_bytes());
    for m in members{
        if m.sha256.len()!=32 || m.size_bytes==0{return Err("Invalid original extent member".into())}
        h.update((m.role as u32).to_be_bytes());
        h.update(u32::try_from(m.relative_path.len()).map_err(|_|"Extent path overflow")?.to_be_bytes());
        h.update(m.relative_path.as_bytes());h.update(m.size_bytes.to_be_bytes());h.update(&m.sha256);
    }
    Ok(h.finalize().into())
}

/// Recover exactly the frozen initial bytes from an already validated final
/// candidate. No provider read is admitted by this structural operation.
pub(crate) fn recover_initial(value:&LanceBlobStageInventory)->Result<LanceBlobStageInventory,String>{
    let mut initial=value.clone();
    let pack=initial.members.pop().ok_or("Missing original terminal extent pack")?;
    if value.closure_profile!=2 || value.producer_extent_root.is_none()
        || pack.role!=Role::ExtentPack as i32 || pack.size_bytes==0 || pack.size_bytes>MAX_PACK as u64
        || value.original_initial_inventory_sha256.len()!=32 || value.verified_prefix_receipts_sha256.len()!=32
        || value.inventory_sha256!=inventory_digest(&value.members,true)?{
        return Err("Invalid original terminal extent inventory".into());
    }
    initial.producer_extent_root=None;initial.original_initial_inventory_sha256.clear();
    initial.verified_prefix_receipts_sha256.clear();
    initial.total_bytes=initial.total_bytes.checked_sub(pack.size_bytes).ok_or("Extent inventory byte underflow")?;
    initial.inventory_sha256=inventory_digest(&initial.members,false)?.to_vec();
    if hash(&initial.encode_to_vec())!=value.original_initial_inventory_sha256.as_slice(){
        return Err("Terminal extent changed the original initial inventory".into());
    }
    Ok(initial)
}

#[cfg(test)]
mod successor_stage_tests {
    use super::*;
    use crate::canonical::pangrova::protocol::v2::{CatalogExecutionBinding,Checksum,checksum::Algorithm,
        ExactObjectRevisionRef,exact_object_revision_ref::Provider,lance_blob_stage_inventory::Member as WireMember};
    use crate::{storage::exact_object::ExactObject,table::control_metadata::observe};
    use object_store::{memory::InMemory,ObjectStoreExt};
    use std::sync::Arc;

    fn checksum(digest:[u8;32])->Checksum{Checksum{algorithm:Algorithm::Sha256 as i32,digest:digest.to_vec()}}
    fn source(version:u64,intent:[u8;32],profile:i32)->AcceptedSourceSnapshotRef{
        let member=hex_digest(&intent);
        AcceptedSourceSnapshotRef{catalog:Some(CatalogExecutionBinding{catalog_name:"lake".into(),
            catalog_incarnation_id:"incarnation".into(),catalog_revision:3,..Default::default()}),
            table_id:"table".into(),table_generation:9,dataset_uri:"s3://bucket/db/t".into(),version,
            membership_id:member.clone(),manifest_relative_path:format!("_pangrova/prepared/{member}.manifest"),
            tenant_id:"tenant".into(),manifest_sha256:Some(checksum(hash(b"manifest"))),
            physical_schema_sha256:Some(checksum(hash(b"schema"))),size_bytes:64,naming_scheme:"V2".into(),
            accepted_origin_catalog_revision:3,exact_revision_scope_sha256:hash(b"provider scope").to_vec(),
            closure_profile:profile}
    }
    fn fact(i:u64)->Option<(u64,[u8;32])>{if i%3==0{None}else{Some((i,hash(&i.to_be_bytes())))}}
    fn oracle(scope:[u8;32],version:u64,rows:u64)->[u8;32]{
        let facts=(0..rows).map(fact).collect::<Vec<_>>();let leaves=facts.chunks(256).enumerate().map(|(i,c)|{
            let leaf=RowLeaf{scope,field:7,version,first:i as u64*256,facts:c.to_vec()};
            Peak{first:leaf.first,rows:c.len() as u64,digest:leaf.semantic().unwrap()}
        }).collect::<Vec<_>>();let peaks=directory::frontier_from_leaves(7,rows,&leaves).unwrap();
        directory::semantic_row_root(7,rows,&peaks).unwrap()
    }
    fn prefix(version:u64,intent:[u8;32],rows:u64,root:[u8;32])->LanceBlobStageInventory{
        let paths=[(Role::Manifest,format!("_pangrova/prepared/{}.manifest",hex_digest(&intent))),
            (Role::Transaction,format!("_transactions/test-{version}.txn")),
            (Role::Data,format!("data/member-{version}.lance"))];
        let members=paths.into_iter().map(|(role,relative_path)|WireMember{role:role as i32,
            sha256:hash(relative_path.as_bytes()).to_vec(),relative_path,size_bytes:32}).collect::<Vec<_>>();
        LanceBlobStageInventory{version,rows,closure_profile:2,publication_intent_sha256:intent.to_vec(),
            producer_extent_row_root_sha256:root.to_vec(),blob_field_ids:vec![7],
            inventory_sha256:inventory_digest(&members,false).unwrap().to_vec(),total_bytes:96,members,
            ..Default::default()}
    }
    fn receipt(source:&AcceptedSourceSnapshotRef,path:&str,size:u64,digest:[u8;32],version:&str)->LanceReadObjectReceipt{
        LanceReadObjectReceipt{relative_path:path.into(),revision:Some(ExactObjectRevisionRef{
            provider:Provider::S3 as i32,scope_sha256:source.exact_revision_scope_sha256.clone(),
            object_key:format!("db/t/{path}"),version_id:version.into(),size_bytes:Some(size)}),
            content_sha256:Some(checksum(digest))}
    }
    fn verified(source:&AcceptedSourceSnapshotRef,inventory:&LanceBlobStageInventory)->LanceBlobExtentFinalizeInput{
        LanceBlobExtentFinalizeInput{initial_inventory_sha256:hash(&inventory.encode_to_vec()).to_vec(),
            verified_prefix:inventory.members.iter().enumerate().map(|(i,m)|receipt(source,&m.relative_path,
                m.size_bytes,m.sha256.as_slice().try_into().unwrap(),&format!("fixture-{}-{i}",inventory.version))).collect()}
    }
    async fn reopen(source:&AcceptedSourceSnapshotRef,root:&LanceBlobExtentRoot,bytes:&[u8])->AcceptedPack{
        let relative=format!("_pangrova/blob-extents/{}/{}.bin",hex_digest(&root.publication_intent_sha256),
            hex_digest(&root.pack_sha256));
        // Private in-memory bytes with a synthetic S3 receipt: actual original
        // AcceptedPack canonical decoding and exact stream run, no cloud claim.
        let wire=receipt(source,&relative,bytes.len() as u64,hash(bytes),&format!("fixture-pack-{}",root.version));
        let store=Arc::new(InMemory::new());let path=Path::parse(format!("db/t/{relative}")).unwrap();
        store.put(&path,bytes.to_vec().into()).await.unwrap();
        let meta=observe(store.as_ref(),&path,None).await.unwrap();
        let object=ExactObject::new(store,meta,64*1024).unwrap().with_blob_receipt(hash(&wire.encode_to_vec()));
        AcceptedPack::open(source,root,&wire,&object).await.unwrap()
    }
    fn first(rows:u64)->(Vec<u8>,LanceBlobExtentRoot,AcceptedSourceSnapshotRef){
        let old=source(1,[1;32],0);let scope=blob_extent_scope(&old).unwrap();
        let legacy=LegacyExtentPrior{scope,field:7,source:old.clone(),members:vec![Member{
            relative_path:"data/legacy.lance".into(),role:3,created_version:1,created_intent:[1;32],size:32,
            receipt:hash(b"private historical receipt")}],total_bytes:32};
        let row_root=oracle(scope,2,rows);let mut stage=FirstExtent::from_observed(legacy,[2;32],2,rows,row_root,
            (0..rows).map(fact).collect()).unwrap();let inventory=prefix(2,[2;32],rows,row_root);
        stage.preflight(&inventory,(MAX_PACK+128) as u64).unwrap();
        let (bytes,root)=stage.final_pack(&inventory,&verified(&old,&inventory)).unwrap();
        (bytes,root,source(2,[2;32],2))
    }

    #[test]
    fn original_detached_media_requires_both_actual_sparse_members_and_frozen_parent() {
        use crate::canonical::pangrova::protocol::v2::{LanceBlobAppendBase,LanceBlobSelection,
            LanceBlobMemberProof,LanceBlobPlanResult,LanceBlobDescriptor,LanceBlobPlacement,
            OriginalArrowRetainedMediaInput,LancePartitionReadReceipts};
        use crate::blob::member_root::Reference;
        let parent=source(1,[1;32],2);
        let scope=blob_extent_scope(&parent).unwrap();
        let data=receipt(&parent,"data/descriptor.lance",64,hash(b"descriptor"),"data-version");
        let payload=receipt(&parent,"_blobs/detached.bin",128,hash(b"payload"),"payload-version");
        let make_member=|r:&LanceReadObjectReceipt,role|Member{relative_path:r.relative_path.clone(),
            role,created_version:1,created_intent:[1;32],size:r.revision.as_ref().unwrap().size_bytes.unwrap(),
            receipt:hash(&r.encode_to_vec())};
        let reference=Reference::build(scope,1,[1;32],&[make_member(&data,3),make_member(&payload,4)]).unwrap();
        let proof=|r:&LanceReadObjectReceipt,role|LanceBlobMemberProof{relative_path:r.relative_path.clone(),role,
            created_version:1,created_intent_sha256:vec![1;32],
            sparse_proof:reference.prove(&r.relative_path).unwrap().encode().unwrap()};
        let pack_hash=hash(b"pack");
        let pack=receipt(&parent,&format!("_pangrova/blob-extents/{}/{}.bin",parent.membership_id,hex_digest(&pack_hash)),
            128,pack_hash,"pack-version");
        let root=LanceBlobExtentRoot{format_version:1,source_scope_sha256:scope.to_vec(),version:1,rows:1,
            blob_field_id:Some(7),data_objects:2,data_bytes:192,publication_intent_sha256:vec![1;32],
            member_root_sha256:reference.root.commitment().to_vec(),pack_bytes:128,pack_index_bytes:32,
            pack_sha256:pack_hash.to_vec(),pack_index_sha256:hash(b"pack-index").to_vec(),
            row_root_sha256:hash(b"rows").to_vec(),..Default::default()};
        let manifest=receipt(&parent,&parent.manifest_relative_path,parent.size_bytes,hash(b"manifest"),"manifest-version");
        let semantic=hash(b"semantic");
        let base=LanceBlobAppendBase{snapshot:Some(parent.clone()),rows:1,blob_field_id:Some(7),
            semantic_schema_sha256:semantic.to_vec(),closure_profile:2,extent_root:Some(root.clone()),
            extent_pack:Some(pack.clone()),receipts:Some(LancePartitionReadReceipts{manifest:Some(manifest.clone()),
                closure_profile:2,..Default::default()}),..Default::default()};
        let selection=LanceBlobSelection{accepted_snapshot:Some(parent.clone()),manifest:Some(manifest),
            closure_profile:2,extent_role_sha256:vec![9;32],extent_root:Some(root),extent_pack:Some(pack),
            descriptor_objects:vec![data.clone()],member_proofs:vec![proof(&data,3)],field_id:7,field_name:"payload".into(),
            semantic_schema_sha256:Some(checksum(semantic)),stable_row_id:0,object_read_budget_bytes:1024,metadata_budget_bytes:65536,decoded_byte_budget:1024,
            selected_membership_sha256:Some(checksum(crate::table::managed_reference::lance_object_membership_digest(
                &parent.dataset_uri,&parent.exact_revision_scope_sha256,&[data.clone()]).unwrap())),..Default::default()};
        let plan=LanceBlobPlanResult{selection_sha256:Some(checksum(hash(&selection.encode_to_vec()))),
            sdk_joined:true,field_name:"payload".into(),blob_descriptor:Some(LanceBlobDescriptor{
                placement:LanceBlobPlacement::Managed as i32,relative_path:payload.relative_path.clone(),
                length:128,expected_object_bytes:Some(128),..Default::default()}),..Default::default()};
        let media=OriginalArrowRetainedMediaInput{selection:Some(selection),original_plan:Some(plan),
            payload:Some(payload.clone()),payload_member_proof:Some(proof(&payload,4)),range_offset:7,
            range_length:32,range_sha256:Some(checksum(hash(b"range"))),destination_column:"payload".into(),
            execution_id:"execution".into(),source_hold_id:"original-blob-write:execution:generation:0:attempt:retained-media".into(),
            external_reference:false};
        let validate=crate::ffi::blob::require_extent_retained_media;
        assert!(validate(&base,&media).is_ok());
        let mut bad=media.clone();bad.payload_member_proof=None;assert!(validate(&base,&bad).is_err());
        let mut bad=media.clone();bad.payload_member_proof.as_mut().unwrap().role=3;assert!(validate(&base,&bad).is_err());
        let mut bad=media.clone();bad.payload.as_mut().unwrap().revision.as_mut().unwrap().version_id="other".into();
        assert!(validate(&base,&bad).is_err());
        let mut bad=media.clone();bad.payload_member_proof.as_mut().unwrap().sparse_proof[3]^=1;
        assert!(validate(&base,&bad).is_err());
        let mut bad=media.clone();bad.selection.as_mut().unwrap().member_proofs[0].role=4;
        assert!(validate(&base,&bad).is_err());
        let mut bad=media.clone();bad.source_hold_id="wrong".into();assert!(validate(&base,&bad).is_err());
        let mut bad=media.clone();bad.range_offset=127;assert!(validate(&base,&bad).is_err());
        let mut reference=media.clone();reference.external_reference=true;assert!(validate(&base,&reference).is_ok());
        let mut bad=base.clone();bad.closure_profile=0;assert!(validate(&bad,&media).is_err());
        // Inline payload is exactly the original DATA descriptor carrier: no detached field.
        let mut inline=media.clone();
        inline.payload=Some(data.clone());inline.payload_member_proof=None;
        let plan=inline.original_plan.as_mut().unwrap();
        let d=plan.blob_descriptor.as_mut().unwrap();d.placement=LanceBlobPlacement::Inline as i32;
        d.relative_path=data.relative_path.clone();d.length=64;d.expected_object_bytes=Some(64);
        assert!(validate(&base,&inline).is_ok());
        inline.external_reference=true;assert!(validate(&base,&inline).is_err());inline.external_reference=false;
        inline.payload_member_proof=Some(proof(&data,3));assert!(validate(&base,&inline).is_err());
        inline.payload_member_proof=None;inline.payload.as_mut().unwrap().revision.as_mut().unwrap().version_id="wrong".into();
        assert!(validate(&base,&inline).is_err());
    }

    #[test]
    fn direct_create_pack_has_no_parent_and_reopens_as_first_typed_version() {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async{
            let parent=source(1,[1;32],2); let catalog=parent.catalog.as_ref().unwrap();
            let reservation=SourcePublicationReservation{table_id:parent.table_id.clone(),table_generation:parent.table_generation,
                tenant_id:parent.tenant_id.clone(),manifest_relative_path:parent.manifest_relative_path.clone(),
                exact_revision_scope_sha256:parent.exact_revision_scope_sha256.clone(),base_snapshot:None};
            let schema=hash(b"schema");
            let create=||CreateExtentAuthority::new(catalog,&parent.tenant_id,&parent.dataset_uri,
                &parent.exact_revision_scope_sha256,&reservation,schema,[1;32]);
            let authority=create().unwrap();let scope=blob_extent_scope(&parent).unwrap();assert_eq!(authority.scope,scope);
            assert_eq!(hex_digest(&scope),"3826240f978a0b1ae0eb426101f1940c0d44c7e141a1b0629d554980eb042910");
            let mut fake=reservation.clone();fake.base_snapshot=Some(parent.clone());
            assert!(CreateExtentAuthority::new(catalog,&parent.tenant_id,&parent.dataset_uri,
                &parent.exact_revision_scope_sha256,&fake,schema,[1;32]).is_err());
            assert!(CreateExtentAuthority::new(catalog,"other",&parent.dataset_uri,
                &parent.exact_revision_scope_sha256,&reservation,schema,[1;32]).is_err());
            assert!(CreateExtentAuthority::new(catalog,&parent.tenant_id,&parent.dataset_uri,
                &[0;32],&reservation,schema,[1;32]).is_err());
            assert!(CreateExtentAuthority::new(catalog,&parent.tenant_id,&parent.dataset_uri,
                &parent.exact_revision_scope_sha256,&reservation,schema,[9;32]).is_err());
            let rows=256;let row_root=oracle(scope,1,rows);
            assert!(FirstExtent::from_created(create().unwrap(),7,[1;32],2,rows,row_root,(0..rows).map(fact).collect()).is_err());
            let mut draft=FirstExtent::from_created(authority,7,[1;32],1,rows,row_root,(0..rows).map(fact).collect()).unwrap();
            let inventory=prefix(1,[1;32],rows,row_root);
            assert!(draft.preflight(&inventory,64).is_err());draft.preflight(&inventory,(MAX_PACK+128) as u64).unwrap();
            let proof=verified(&parent,&inventory);let mut foreign=proof.clone();foreign.verified_prefix[2].revision.as_mut().unwrap().scope_sha256=[0;32].to_vec();
            assert!(draft.final_pack(&inventory,&foreign).is_err());
            let (bytes,root)=draft.final_pack(&inventory,&proof).unwrap();
            assert_eq!(root.version,1);assert!(root.parent_pack_sha256.is_empty());assert_eq!(root.data_objects,1);assert_eq!(root.data_bytes,32);
            let accepted=reopen(&parent,&root,&bytes).await;
            assert!(accepted.directory().prior.is_empty());assert!(accepted.next_successor_prior(&[]).unwrap().is_none());
            let mut next=SuccessorExtent::from_observed(parent.clone(),accepted,vec![],[2;32],2,257,vec![],vec![fact(256)]).unwrap();
            let inventory=prefix(2,[2;32],257,next.row_root());next.preflight(&inventory,(MAX_PACK+128) as u64).unwrap();
            let (next_bytes,next_root)=next.final_pack(&inventory,&verified(&parent,&inventory)).unwrap();
            assert_eq!(next_root.parent_pack_sha256,root.pack_sha256);assert_eq!(next_root.row_root_sha256,oracle(scope,2,257));
            let next=reopen(&source(2,[2;32],2),&next_root,&next_bytes).await;
            let missing=next.next_successor_prior(&[]).unwrap().unwrap();assert_eq!(missing.version,1);
            let ancestor=reopen(&parent,&root,&bytes).await;assert!(next.next_successor_prior(&[ancestor]).unwrap().is_none());
        });
    }

    #[test]
    fn accepted_pack_reader_and_stage_finalize_exact_256_512_1024_2048_4096_boundaries(){
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async{
            for old_count in [256,512,1024,2048,4096]{
                let (old_bytes,old_root,parent)=first(old_count);let accepted=reopen(&parent,&old_root,&old_bytes).await;
                let mut draft=SuccessorExtent::from_observed(parent.clone(),accepted,vec![],[3;32],3,old_count+1,
                    vec![],vec![fact(old_count)]).unwrap();
                let inventory=prefix(3,[3;32],old_count+1,draft.row_root());
                assert!(draft.preflight(&inventory,64).is_err());
                draft.preflight(&inventory,(MAX_PACK+128) as u64).unwrap();
                let mut bad=verified(&parent,&inventory);bad.verified_prefix[2].revision.as_mut().unwrap().object_key+="-bad";
                assert!(draft.final_pack(&inventory,&bad).is_err());
                let (bytes,root)=draft.final_pack(&inventory,&verified(&parent,&inventory)).unwrap();
                assert_eq!(root.parent_pack_sha256,old_root.pack_sha256);
                assert_eq!(root.row_root_sha256,oracle(blob_extent_scope(&parent).unwrap(),3,old_count+1));
                let actual=reopen(&source(3,[3;32],2),&root,&bytes).await;
                assert_eq!(actual.directory().entries.iter().filter(|e|e.kind==Kind::RowLeaf).count(),1);
            }
        });
    }

    #[test]
    fn accepted_successor_requires_actual_partial_tail_and_required_ancestor_pack(){
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async{
            let (first_bytes,first_root,parent)=first(512);let accepted=reopen(&parent,&first_root,&first_bytes).await;
            let mut draft=SuccessorExtent::from_observed(parent.clone(),accepted,vec![],[3;32],3,513,
                vec![],vec![fact(512)]).unwrap();let inventory=prefix(3,[3;32],513,draft.row_root());
            draft.preflight(&inventory,(MAX_PACK+128) as u64).unwrap();
            let (second_bytes,second_root)=draft.final_pack(&inventory,&verified(&parent,&inventory)).unwrap();
            let second_source=source(3,[3;32],2);
            let second=reopen(&second_source,&second_root,&second_bytes).await;
            let missing=second.next_successor_prior(&[]).unwrap().unwrap();
            let complete=reopen(&parent,&first_root,&first_bytes).await;
            assert_eq!(missing.version,2);assert_eq!(missing.receipt_sha256,complete.receipt());
            assert!(complete.directory().entries.iter().any(|e|e.offset==missing.offset&&e.len==missing.length
                &&e.sha==missing.page_sha256.as_slice()));
            assert!(second.next_successor_prior(std::slice::from_ref(&complete)).unwrap().is_none());
            let (wrong_bytes,wrong_root,wrong_parent)=first(1024);
            let wrong=reopen(&wrong_parent,&wrong_root,&wrong_bytes).await;
            assert!(second.next_successor_prior(&[wrong]).is_err());
            assert!(SuccessorExtent::from_observed(second_source.clone(),second,vec![],[4;32],4,514,
                vec![fact(512)],vec![fact(513)]).is_err());
            let second=reopen(&second_source,&second_root,&second_bytes).await;
            let ancestor=reopen(&parent,&first_root,&first_bytes).await;
            assert!(SuccessorExtent::from_observed(second_source.clone(),second,vec![ancestor],[4;32],4,514,
                vec![None],vec![fact(513)]).is_err());
            let second=reopen(&second_source,&second_root,&second_bytes).await;
            let ancestor=reopen(&parent,&first_root,&first_bytes).await;
            let mut next=SuccessorExtent::from_observed(second_source.clone(),second,vec![ancestor],[4;32],4,514,
                vec![fact(512)],vec![fact(513)]).unwrap();
            let inventory=prefix(4,[4;32],514,next.row_root());next.preflight(&inventory,(MAX_PACK+128) as u64).unwrap();
            let (_,root)=next.final_pack(&inventory,&verified(&second_source,&inventory)).unwrap();
            assert_eq!(root.parent_pack_sha256,second_root.pack_sha256);
            assert_eq!(root.row_root_sha256,oracle(blob_extent_scope(&second_source).unwrap(),4,514));
        });
    }
}

//! Original first extent conversion. The bounded legacy parent is independently
//! reopened before this module is called; only actual verified provider version
//! receipts may contribute to the final member root. Preflight uses no receipt authority.
use object_store::path::Path;
use prost::Message;
use sha2::{Digest, Sha256};

use crate::{
    canonical::pangrova::protocol::v2::{AcceptedSourceSnapshotRef, LanceBlobAppendBase,
        LanceBlobExtentFinalizeInput, LanceBlobExtentRoot, LanceBlobStageInventory, LanceReadObjectReceipt,
        lance_blob_stage_inventory::member::Role},
    blob::retained_source::digest32,
    table::managed_reference::{blob_extent_scope, ordinary_provider, require_legacy_receipts, require_legacy_snapshot},
    ffi::source_version::valid_version,
    write::write_identity::hex_digest,
};
use super::{
    extent_directory::{self as directory, Identity, Kind, Entry, Payload, Peak, RowLeaf},
    hierarchical_extent::{Extent, Child},
    member_page::Plan,
    member_root::{self, Member},
    managed_write::PreparedManagedBlob,
};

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

fn exact_receipt(source: &AcceptedSourceSnapshotRef, receipt: &LanceReadObjectReceipt)
        -> Result<(u64,[u8;32]),String> {
    let provider=ordinary_provider(&source.dataset_uri)?;
    let revision=receipt.revision.as_ref().ok_or("Original extent receipt lacks an exact revision")?;
    let uri=url::Url::parse(&source.dataset_uri).map_err(|e|e.to_string())?;
    if source.dataset_uri.contains('%') {return Err("Noncanonical original extent root".into())}
    let key=uri.path().strip_prefix('/').ok_or("Original extent root has no key")?;
    let root=Path::parse(key).map_err(|e|e.to_string())?;
    let relative=Path::parse(&receipt.relative_path).map_err(|e|e.to_string())?;
    let target=Path::from_iter(root.parts().chain(relative.parts()));
    let size=revision.size_bytes.ok_or("Original extent receipt lacks size")?;
    if root.as_ref()!=key || relative.as_ref().is_empty() || relative.as_ref()!=receipt.relative_path
        || revision.provider!=provider as i32 || revision.scope_sha256!=source.exact_revision_scope_sha256
        || revision.object_key!=target.as_ref() || !valid_version(&revision.version_id)
        || size==0 || size>MAX_MEMBER {
        return Err("Original extent receipt differs from exact provider scope/key/version".into());
    }
    Ok((size,digest32(receipt.content_sha256.as_ref())?))
}

/// Canonical original prefix facts are fixed before any provider PUT.
pub(crate) struct FirstExtent {
    prior: LegacyExtentPrior,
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
        if version!=prior.source.version.checked_add(1).ok_or("Extent version overflow")?
            || rows==0 || rows>4096 || facts.len() as u64!=rows {
            return Err("Original extent observed row roster differs".into());
        }
        let leaves=facts.chunks(256).enumerate().map(|(index,chunk)|RowLeaf{
            scope:prior.scope,field:prior.field as u32,version,first:(index*256) as u64,facts:chunk.to_vec()
        }).collect();
        Ok(Self{prior,intent,version,rows,row_root,leaves,preflight:None})
    }

    pub(crate) fn row_root(&self)->[u8;32]{self.row_root}

    fn current_members(&self,inventory:&LanceBlobStageInventory,verified:Option<&LanceBlobExtentFinalizeInput>)
            -> Result<Vec<Member>,String>{
        if inventory.closure_profile!=2 || inventory.version!=self.version || inventory.rows!=self.rows
            || inventory.publication_intent_sha256!=self.intent
            || inventory.producer_extent_row_root_sha256!=self.row_root || inventory.producer_extent_root.is_some()
            || verified.is_some_and(|v|v.verified_prefix.len()!=inventory.members.len()) {
            return Err("Original extent stage differs from its frozen prefix".into());
        }
        let mut members=Vec::new();
        for (ordinal,fact) in inventory.members.iter().enumerate(){
            let receipt=if let Some(verified)=verified{
                let receipt=&verified.verified_prefix[ordinal];
                let (size,digest)=exact_receipt(&self.prior.source,receipt)?;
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
                    created_version:self.version,created_intent:self.intent,size:fact.size_bytes,receipt});
            }
        }
        if members.is_empty() || members.len()>256{return Err("Extent delta member count differs".into())}
        Ok(members)
    }

    /// The full P1 import plus actual new paths must fit before any member PUT.
    pub(crate) fn preflight(&mut self,inventory:&LanceBlobStageInventory,metadata_budget:u64)->Result<(),String>{
        if self.preflight.is_some(){return Err("Original extent preflight is already frozen".into())}
        let metadata=inventory.members.iter().filter(|m|m.role==Role::Manifest as i32||m.role==Role::Transaction as i32)
            .try_fold(0_u64,|sum,m|sum.checked_add(m.size_bytes)).ok_or("Extent metadata overflow")?;
        if metadata.checked_add(MAX_PACK as u64).is_none_or(|v|v>metadata_budget){
            return Err("Original extent metadata cannot reserve the entire bounded pack".into());
        }
        let members=self.current_members(inventory,None)?;
        let (_,seal)=self.build(&members)?;
        self.preflight=Some((seal.index_bytes,seal.object_bytes));
        Ok(())
    }

    pub(crate) fn final_pack(&self,inventory:&LanceBlobStageInventory,verified:&LanceBlobExtentFinalizeInput)
            ->Result<(Vec<u8>,LanceBlobExtentRoot),String>{
        if verified.initial_inventory_sha256!=hash(&inventory.encode_to_vec()){
            return Err("Original extent initial inventory digest differs".into());
        }
        let members=self.current_members(inventory,Some(verified))?;
        let (bytes,seal)=self.build(&members)?;
        if self.preflight!=Some((seal.index_bytes,seal.object_bytes)){
            return Err("Original actual receipt pack exceeds or differs from its pre-PUT shape".into());
        }
        let id=seal.identity;
        let root=LanceBlobExtentRoot{format_version:1,source_scope_sha256:id.scope.to_vec(),
            publication_intent_sha256:id.intent.to_vec(),version:id.version,rows:id.rows,
            data_objects:id.members,data_bytes:id.member_bytes,blob_field_id:Some(id.field as i32),
            row_root_sha256:id.row_root.to_vec(),member_root_sha256:id.member_root.to_vec(),
            pack_index_sha256:seal.index_sha.to_vec(),pack_index_bytes:u64::from(seal.index_bytes),
            pack_bytes:u64::from(seal.object_bytes),pack_sha256:seal.object_sha.to_vec(),
            parent_pack_sha256:Vec::new()};
        Ok((bytes,root))
    }

    fn build(&self,current:&[Member])->Result<(Vec<u8>,directory::Seal),String>{
        let mut member_bytes=self.prior.total_bytes;
        let mut member_count=self.prior.members.len() as u64;
        let (mut plan,mut member_link)=Plan::from_verified_legacy(self.prior.scope,self.version,self.intent,
            MAX_PACK,&self.prior.members).ok_or("Original legacy exact member pack cannot fit")?;
        for member in current{
            member_link=plan.insert(Some(member_link),member,&[]).ok_or("Original extent delta cannot fit")?;
            member_count=member_count.checked_add(1).ok_or("Extent member count overflow")?;
            member_bytes=member_bytes.checked_add(member.size).ok_or("Extent member byte overflow")?;
        }
        let (compact_pages,compact_link)=plan.finalize(&member_link).ok_or("Original extent compact page root differs")?;
        let member_root=member_root::commitment_for(self.prior.scope,self.version,self.intent,member_count,
            member_bytes,member_link.root_digest().ok_or("Invalid original extent member root")?)
            .ok_or("Invalid original extent root commitment")?;
        let identity=Identity{scope:self.prior.scope,intent:self.intent,field:self.prior.field as u32,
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

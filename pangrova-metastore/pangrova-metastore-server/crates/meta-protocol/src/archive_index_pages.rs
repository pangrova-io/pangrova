//! Canonical immutable physical index pages. Each insertion writes one bounded
//! page containing a leaf and its exact old sibling references. Each reference
//! is a node of a prior immutable object at a strictly smaller tree height.
//! Lookup never enumerates archive history or accesses a provider from Apply.
use super::*;
use crate::authenticated_index::{DEPTH,IndexKey,empty_at,parent_at,same_child,same_subtree};

const MAGIC:&[u8]=b"PANGROVA-RECEIPT-INDEX-PAGE-V1\0";
pub const MAX_PAGE_BYTES:usize=1024*1024;
#[derive(Clone,Copy,Debug)]
pub struct PathReadLimits{pub max_page_reads:usize,pub max_total_bytes:u64}

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct NodeRef{pub object:ImmutableObjectRef,pub height:u16,pub tree_sha256:Hash}
impl NodeRef{
 fn append(&self,p:&mut Vec<u8>,height:usize,limits:ArchiveLimits)->Result<(),CodecError>{
  if self.object.size_bytes>MAX_PAGE_BYTES as i64||usize::from(self.height)!=height||self.tree_sha256==empty_at(DOMAIN,height).map_err(|_|CodecError::Bounds)?{return Err(CodecError::Inconsistent)}
  self.object.append(p,limits.max_object_bytes)?;p.extend(self.height.to_be_bytes());p.extend(self.tree_sha256);Ok(())
 }
 fn read(r:&mut Cursor<'_>,height:usize,limits:ArchiveLimits)->Result<Self,CodecError>{
  let value=Self{object:ImmutableObjectRef::read(r,limits.max_object_bytes)?,height:r.u16()?,tree_sha256:hash(r)?};
  let mut check=Vec::new();value.append(&mut check,height,limits)?;Ok(value)
 }
}

#[derive(Clone,Debug,Eq,PartialEq)]
pub struct ArchivePage{leaf:ArchiveLeaf,siblings:Vec<Option<NodeRef>>}
impl ArchivePage{
 fn key(&self)->Result<IndexKey,CodecError>{operation_key(&self.leaf.scope_id,&self.leaf.operation_id)}
 fn roots(&self,limits:ArchiveLimits)->Result<Vec<Hash>,CodecError>{
  if self.siblings.len()!=DEPTH{return Err(CodecError::Bounds)}
  let key=self.key()?;let mut roots=Vec::with_capacity(DEPTH+1);roots.push(self.leaf.index_leaf(limits)?.digest());
  for (i,sibling) in self.siblings.iter().enumerate(){
   let h=match sibling{Some(v)=>{let mut check=Vec::new();v.append(&mut check,i,limits)?;v.tree_sha256},None=>empty_at(DOMAIN,i).map_err(|_|CodecError::Bounds)?};
   roots.push(parent_at(key,i+1,&roots[i],&h).map_err(|_|CodecError::Inconsistent)?);
  }Ok(roots)
 }
 pub fn encode(&self,limits:ArchiveLimits)->Result<Vec<u8>,CodecError>{
  self.roots(limits)?;let leaf=self.leaf.encode(limits)?;let mut p=Vec::new();p.extend(MAGIC);
  p.extend(u32::try_from(leaf.len()).map_err(|_|CodecError::Bounds)?.to_be_bytes());p.extend(leaf);
  for (h,sibling) in self.siblings.iter().enumerate(){match sibling{None=>p.push(0),Some(v)=>{p.push(1);v.append(&mut p,h,limits)?;}}}
  if p.len()>MAX_PAGE_BYTES||u64::try_from(p.len()).map_err(|_|CodecError::Bounds)?>limits.max_object_bytes{return Err(CodecError::Bounds)}Ok(p)
 }
 pub fn decode(bytes:&[u8],limits:ArchiveLimits)->Result<Self,CodecError>{
  valid_limits(limits)?;if bytes.len()>MAX_PAGE_BYTES||bytes.len() as u64>limits.max_object_bytes{return Err(CodecError::Bounds)}
  let mut r=Cursor::new(bytes);if r.take(MAGIC.len())?!=MAGIC{return Err(CodecError::Schema)}
  let n=usize::try_from(r.u32()?).map_err(|_|CodecError::Bounds)?;if n>limits.max_leaf_bytes{return Err(CodecError::Bounds)}
  let leaf=ArchiveLeaf::decode(r.take(n)?,limits)?;let mut siblings=Vec::with_capacity(DEPTH);
  for h in 0..DEPTH{siblings.push(match r.u8()?{0=>None,1=>Some(NodeRef::read(&mut r,h,limits)?),_=>return Err(CodecError::NonCanonical)});}
  r.finish()?;let value=Self{leaf,siblings};if value.encode(limits)?!=bytes{return Err(CodecError::NonCanonical)}Ok(value)
 }
}

/// Original provider owner must obtain this exact immutable version. This
/// contract is not credentials, permission, or a second provider; callers
/// still require current authority and bounded original verified reads.
pub trait ArchivePageReader{fn read_original(&mut self,object:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>;}

#[derive(Clone,Debug)]
pub struct OriginalPath{root_commitment:Hash,scope:Vec<u8>,operation:Vec<u8>,leaf:Option<ArchiveLeaf>,siblings:Vec<Option<NodeRef>>}
impl OriginalPath{
 /// Strict portable original path evidence. The authenticated actor obtains
 /// it by read_path against exact selected physical root; Apply can verify
 /// logical proof and canonical new page without repeating network I/O.
 pub fn encode(&self,limits:ArchiveLimits)->Result<Vec<u8>,CodecError>{
  opaque(&self.scope)?;opaque(&self.operation)?;if self.siblings.len()!=DEPTH{return Err(CodecError::Bounds)}
  let mut p=Vec::new();p.extend(self.root_commitment);framed(&mut p,&self.scope)?;framed(&mut p,&self.operation)?;
  match &self.leaf{None=>p.push(0),Some(leaf)=>{if leaf.scope_id!=self.scope||leaf.operation_id!=self.operation{return Err(CodecError::Inconsistent)}p.push(1);let raw=leaf.encode(limits)?;p.extend(u32::try_from(raw.len()).map_err(|_|CodecError::Bounds)?.to_be_bytes());p.extend(raw);}}
  for (h,sibling) in self.siblings.iter().enumerate(){match sibling{None=>p.push(0),Some(v)=>{p.push(1);v.append(&mut p,h,limits)?;}}}
  if p.len()>MAX_PAGE_BYTES{return Err(CodecError::Bounds)}Ok(p)
 }
 pub fn decode(bytes:&[u8],limits:ArchiveLimits)->Result<Self,CodecError>{
  valid_limits(limits)?;if bytes.len()>MAX_PAGE_BYTES{return Err(CodecError::Bounds)}let mut r=Cursor::new(bytes);
  let root_commitment=hash(&mut r)?;let scope=read_frame(&mut r,MAX_OP_ID)?;let operation=read_frame(&mut r,MAX_OP_ID)?;
  let leaf=match r.u8()?{0=>None,1=>{let n=usize::try_from(r.u32()?).map_err(|_|CodecError::Bounds)?;if n>limits.max_leaf_bytes{return Err(CodecError::Bounds)}Some(ArchiveLeaf::decode(r.take(n)?,limits)?)},_=>return Err(CodecError::NonCanonical)};
  let mut siblings=Vec::with_capacity(DEPTH);for h in 0..DEPTH{siblings.push(match r.u8()?{0=>None,1=>Some(NodeRef::read(&mut r,h,limits)?),_=>return Err(CodecError::NonCanonical)});}
  r.finish()?;let path=Self{root_commitment,scope,operation,leaf,siblings};if path.encode(limits)?!=bytes{return Err(CodecError::NonCanonical)}Ok(path)
 }
 pub fn proof(&self)->Result<ArchiveLookupProof,CodecError>{
  let mut raw=Vec::with_capacity(DEPTH*32);
  for (h,sibling) in self.siblings.iter().enumerate(){raw.extend(sibling.as_ref().map(|v|Ok(v.tree_sha256)).unwrap_or_else(||empty_at(DOMAIN,h).map_err(|_|CodecError::Bounds))?);}
  Ok(ArchiveLookupProof{expected_root:self.root_commitment,path:Proof::decode(&raw).map_err(|_|CodecError::Bounds)?,leaf:self.leaf.clone()})
 }
}

/// Walk the exact current selected immutable root. Every external reference
/// descends at least one height; at most DEPTH+1 original objects are read.
/// No absent or broken original object is ever interpreted as nonmembership.
pub fn read_path(root:&ArchiveRoot,scope:&[u8],operation:&[u8],reader:&mut impl ArchivePageReader,limits:ArchiveLimits,read_limits:PathReadLimits)->Result<OriginalPath,CodecError>{
 let root_commitment=root.commitment(limits)?;if root.scope_id!=scope{return Err(CodecError::Inconsistent)}
 if read_limits.max_page_reads==0||read_limits.max_page_reads>DEPTH+1||read_limits.max_total_bytes==0
  ||read_limits.max_total_bytes>(DEPTH as u64+1)*MAX_PAGE_BYTES as u64{return Err(CodecError::Bounds)}
 let mut reads=0usize;let mut charged=0u64;
 let target=operation_key(scope,operation)?;let mut siblings=vec![None;DEPTH];let mut leaf=None;
 let mut next=root.index.as_ref().map(|index|NodeRef{object:index.object.clone(),height:DEPTH as u16,tree_sha256:root.tree_sha256});
 while let Some(node)=next.take(){
  let height=usize::from(node.height);if height>DEPTH{return Err(CodecError::Bounds)}
  node.object.validate(limits.max_object_bytes)?;
  let size=u64::try_from(node.object.size_bytes).map_err(|_|CodecError::Bounds)?;
  reads=reads.checked_add(1).ok_or(CodecError::Bounds)?;charged=charged.checked_add(size).ok_or(CodecError::Bounds)?;
  if size>MAX_PAGE_BYTES as u64||reads>read_limits.max_page_reads||charged>read_limits.max_total_bytes{return Err(CodecError::Bounds)}
  let bytes=reader.read_original(&node.object)?;
  if bytes.len() as u64!=node.object.size_bytes as u64||sha(&bytes)!=node.object.content_sha256{return Err(CodecError::Checksum)}
  let page=ArchivePage::decode(&bytes,limits)?;if page.leaf.scope_id!=scope{return Err(CodecError::Inconsistent)}
  let pivot=page.key()?;let roots=page.roots(limits)?;
  if roots[height]!=node.tree_sha256||!same_subtree(target,pivot,height).map_err(|_|CodecError::Inconsistent)?{return Err(CodecError::Inconsistent)}
  let mut h=height;
  while h>0{
   h-=1;
   if same_child(target,pivot,h).map_err(|_|CodecError::Inconsistent)?{siblings[h]=page.siblings[h].clone();}
   else{siblings[h]=Some(NodeRef{object:node.object.clone(),height:h as u16,tree_sha256:roots[h]});next=page.siblings[h].clone();break;}
  }
  if h==0&&same_subtree(target,pivot,0).map_err(|_|CodecError::Inconsistent)?{
   if page.leaf.operation_id!=operation{return Err(CodecError::Inconsistent)}leaf=Some(page.leaf);break;
  }
 }
 let path=OriginalPath{root_commitment,scope:scope.to_vec(),operation:operation.to_vec(),leaf,siblings};
 let proof=path.proof()?;let value=proof.leaf.as_ref().map(|v|v.index_leaf(limits)).transpose()?;
 proof.path.verify(target,value,&root.tree_sha256).map_err(|_|CodecError::Checksum)?;Ok(path)
}

/// Exact next page bytes for the original one-shot physical writer. All old
/// physical sibling references originate in the verified selected path.
pub fn prepare_page(root:&ArchiveRoot,path:&OriginalPath,leaf:&ArchiveLeaf,limits:ArchiveLimits)->Result<Vec<u8>,CodecError>{
 if root.commitment(limits)?!=path.root_commitment||root.scope_id!=path.scope||path.scope!=leaf.scope_id||path.operation!=leaf.operation_id||path.leaf.is_some(){return Err(CodecError::Inconsistent)}
 let proof=path.proof()?;proof.path.verify(operation_key(&path.scope,&path.operation)?,None,&root.tree_sha256).map_err(|_|CodecError::Checksum)?;
 ArchivePage{leaf:leaf.clone(),siblings:path.siblings.clone()}.encode(limits)
}

/// Recheck actual original verified readback bytes and the exact physical
/// reference to the canonical next index page. This is a pure candidate,
/// not provider verification or authorization to retire the hot receipt.
pub fn verify_page_insert(root:&ArchiveRoot,path:&OriginalPath,leaf:&ArchiveLeaf,live_receipt:&[u8],new_index_object:ImmutableObjectRef,verified_page_bytes:&[u8],coverage:ArchiveInsertCoverage,limits:ArchiveLimits)->Result<ArchiveRootCandidate,CodecError>{
 let expected=prepare_page(root,path,leaf,limits)?;
 if expected!=verified_page_bytes||new_index_object.size_bytes as u64!=verified_page_bytes.len() as u64||new_index_object.content_sha256!=sha(verified_page_bytes){return Err(CodecError::Checksum)}
 let page=ArchivePage::decode(verified_page_bytes,limits)?;
 let candidate=candidate_insert(root,&path.proof()?,leaf,live_receipt,new_index_object,coverage,limits)?;
 if page.roots(limits)?[DEPTH]!=candidate.next.tree_sha256{return Err(CodecError::Inconsistent)}Ok(candidate)
}

#[cfg(test)]
mod tests{
 use super::*;
 use crate::{authenticated_index::test_support::Tree,command_model::{TypedResponse,RenewalRejection},state_model::PersistedRenewalReceipt};
 use std::collections::BTreeMap;
 fn reads()->PathReadLimits{PathReadLimits{max_page_reads:DEPTH+1,max_total_bytes:(DEPTH as u64+1)*MAX_PAGE_BYTES as u64}}
 fn limits()->ArchiveLimits{ArchiveLimits{max_object_bytes:1024*1024,max_receipt_payload:32768,max_roster_anchors:16,max_leaf_bytes:8192}}
 fn object(key:&str,bytes:&[u8])->ImmutableObjectRef{ImmutableObjectRef{provider:ObjectProvider::S3,scope_sha256:[1;32],object_key:key.into(),version_id:format!("v-{}",key.replace('/',"-")),size_bytes:bytes.len() as i64,content_sha256:sha(bytes)}}
 fn leaf(op:&[u8])->(ArchiveLeaf,Vec<u8>){
  let receipt=OperationReceipt::Renewal(PersistedRenewalReceipt{response:TypedResponse::Rejected{operation_id:op.to_vec(),intent_sha256:[3;32],applied_revision:8,reason:RenewalRejection::Capacity},absolute_deadline:InstantValue{epoch_second:100,nano:0}});
  let bytes=receipt.encode(limits().max_receipt_payload).unwrap();let leaf=ArchiveLeaf{scope_id:b"scope".to_vec(),operation_id:op.to_vec(),kind:ReceiptKind::RenewOwned,intent_sha256:[3;32],absolute_deadline:receipt.absolute_deadline().unwrap(),applied_revision:8,object:object(&format!("archive/receipt-{}",String::from_utf8_lossy(op)),&bytes),offset:0,length:bytes.len() as u64,receipt_sha256:sha(&bytes)};(leaf,bytes)
 }
 #[derive(Default)]struct Fixture{pages:BTreeMap<String,(ImmutableObjectRef,Vec<u8>)>,reads:usize}
 impl ArchivePageReader for Fixture{fn read_original(&mut self,object:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{self.reads+=1;let (exact,bytes)=self.pages.get(&object.object_key).ok_or(CodecError::Inconsistent)?;if exact!=object{return Err(CodecError::Inconsistent)}Ok(bytes.clone())}}
 fn insert(root:&ArchiveRoot,fixture:&mut Fixture,op:&[u8],i:usize)->ArchiveRoot{
  let (leaf,raw)=leaf(op);let path=read_path(root,b"scope",op,fixture,limits(),reads()).unwrap();assert!(path.leaf.is_none());
  let bytes=prepare_page(root,&path,&leaf,limits()).unwrap();let object=object(&format!("archive/page-{i}"),&bytes);
  let candidate=verify_page_insert(root,&path,&leaf,&raw,object.clone(),&bytes,fixture_coverage(&leaf.object,&object,limits()),limits()).unwrap();
  fixture.pages.insert(object.object_key.clone(),(object,bytes));candidate.next
 }
 #[test]fn persistent_one_page_insert_and_exact_bounded_lookup(){
  let mut fixture=Fixture::default();let mut root=ArchiveRoot::empty(b"scope".to_vec()).unwrap();let mut tree=Tree::new(DOMAIN);
  for i in 0..16{let op=format!("op-{i}");root=insert(&root,&mut fixture,op.as_bytes(),i);
   let(leaf,_)=leaf(op.as_bytes());tree.set(operation_key(b"scope",op.as_bytes()).unwrap(),Some(leaf.index_leaf(limits()).unwrap())).unwrap();assert_eq!(root.tree_sha256,tree.root());}
  assert_eq!(fixture.pages.len(),16);assert_eq!(root.count,16);fixture.reads=0;
  assert!(read_path(&root,b"scope",b"op-0",&mut fixture,limits(),PathReadLimits{max_page_reads:1,max_total_bytes:1}).is_err());assert_eq!(fixture.reads,0);
  for i in 0..16{let op=format!("op-{i}");fixture.reads=0;let path=read_path(&root,b"scope",op.as_bytes(),&mut fixture,limits(),reads()).unwrap();
   let canonical=path.encode(limits()).unwrap();let path=OriginalPath::decode(&canonical,limits()).unwrap();assert_eq!(path.encode(limits()).unwrap(),canonical);
   assert_eq!(path.leaf.as_ref().unwrap().operation_id,op.as_bytes());assert!(fixture.reads<=DEPTH+1);
   let p=path.proof().unwrap();assert!(matches!(lookup(&root,b"scope",op.as_bytes(),ReceiptKind::RenewOwned,[3;32],Some(&p),limits()).unwrap(),LookupDecision::Historical(_)));}
  let absent=read_path(&root,b"scope",b"not-present",&mut fixture,limits(),reads()).unwrap();assert!(absent.leaf.is_none());
  assert_eq!(lookup(&root,b"scope",b"not-present",ReceiptKind::RenewOwned,[3;32],Some(&absent.proof().unwrap()),limits()).unwrap(),LookupDecision::ProvenNonmembership);
 }
 #[test]fn full_reachable_retention_exact_multi_step_and_missing_original_denies(){
  use coverage::{CoverageBudget,CoverageCursor,CoverageStep,OriginalCoverageReader};
  struct Retained{fixture:Fixture,fail_receipt:bool,retention_calls:usize}
  impl ArchivePageReader for Retained{fn read_original(&mut self,o:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{self.fixture.read_original(o)}}
  impl OriginalCoverageReader for Retained{fn fixed_retention(&mut self,o:&ImmutableObjectRef,required:InstantValue)->Result<super::super::safety::FixedRetentionEvidence,CodecError>{
   self.retention_calls+=1;if self.fail_receipt&&o.object_key.starts_with("archive/receipt-"){return Err(CodecError::Inconsistent)}
   let retained=if o.object_key=="archive/page-0"{InstantValue{epoch_second:400,nano:0}}else{InstantValue{epoch_second:500,nano:0}};
   super::super::safety::FixedRetentionEvidence::from_provider_observation(o,InstantValue{epoch_second:210,nano:0},required,retained,limits().max_object_bytes)
  }}
  let mut fixture=Fixture::default();let mut root=ArchiveRoot::empty(b"scope".to_vec()).unwrap();
  for i in 0..16{root=insert(&root,&mut fixture,format!("cover-{i}").as_bytes(),i);}
  assert_eq!(root.min_retained_through,Some(InstantValue{epoch_second:300,nano:0}));
  let mut reader=Retained{fixture,fail_receipt:false,retention_calls:0};let required=InstantValue{epoch_second:350,nano:0};let now=InstantValue{epoch_second:210,nano:0};
  let mut cursor=CoverageCursor::begin(&root,required,limits()).unwrap();let budget=CoverageBudget{max_pages:2,max_page_bytes:2*MAX_PAGE_BYTES as u64,max_retention_calls:4,max_logical_receipt_bytes:2*MAX_PAGE_BYTES as u64};let mut steps=0;
  loop{steps+=1;match cursor.step(&root,&mut reader,now,limits(),budget).unwrap(){CoverageStep::More{cursor:next,usage}=>{assert!(usage.pages_read<=2&&usage.retention_calls<=4);let checkpoint=next.checkpoint_bytes(limits()).unwrap();let reference=object("archive/checkpoint",&checkpoint);cursor=CoverageCursor::restore_selected_checkpoint(&root,&reference,&checkpoint,limits()).unwrap();},CoverageStep::Complete{coverage,usage}=>{assert!(usage.pages_read<=2&&usage.retention_calls<=4);assert_eq!(coverage.exact_count(),16);assert_eq!(coverage.minimum(),InstantValue{epoch_second:400,nano:0});assert_eq!(coverage.expected_root(),root.commitment(limits()).unwrap());let renewed=coverage.candidate_root(&root,limits()).unwrap();assert_eq!(renewed.tree_sha256,root.tree_sha256);assert_eq!(renewed.version,root.version);assert_ne!(renewed.commitment(limits()).unwrap(),root.commitment(limits()).unwrap());break;}}}
  assert!(steps>=8);assert_eq!(reader.retention_calls,32);
  let mut wrong=root.clone();wrong.min_retained_through=Some(InstantValue{epoch_second:301,nano:0});assert!(cursor.step(&wrong,&mut reader,now,limits(),budget).is_err());
  reader.fail_receipt=true;let cursor=CoverageCursor::begin(&root,required,limits()).unwrap();assert!(cursor.step(&root,&mut reader,now,limits(),budget).is_err());
 }
 #[test]fn missing_corrupt_old_page_and_stale_evidence_never_admit(){
  let mut fixture=Fixture::default();let empty=ArchiveRoot::empty(b"scope".to_vec()).unwrap();let stale=read_path(&empty,b"scope",b"new",&mut fixture,limits(),reads()).unwrap();
  let first=insert(&empty,&mut fixture,b"first",0);let second=insert(&first,&mut fixture,b"second",1);
  let (new,raw)=leaf(b"new");assert!(prepare_page(&second,&stale,&new,limits()).is_err());
  let path=read_path(&second,b"scope",b"new",&mut fixture,limits(),reads()).unwrap();let page=prepare_page(&second,&path,&new,limits()).unwrap();let mut wrong=object("archive/new",&page);wrong.content_sha256[0]^=1;
  assert!(verify_page_insert(&second,&path,&new,&raw,wrong.clone(),&page,fixture_coverage(&new.object,&wrong,limits()),limits()).is_err());
  let old=fixture.pages.remove("archive/page-0").unwrap();assert!(read_path(&second,b"scope",b"first",&mut fixture,limits(),reads()).is_err());
  fixture.pages.insert("archive/page-0".into(),old); // exact fixture key only
  let root_object=&second.index.as_ref().unwrap().object;fixture.pages.get_mut(&root_object.object_key).unwrap().1[0]^=1;
  assert!(read_path(&second,b"scope",b"second",&mut fixture,limits(),reads()).is_err());
 }
}

#[path="archive_coverage.rs"]
pub mod coverage;

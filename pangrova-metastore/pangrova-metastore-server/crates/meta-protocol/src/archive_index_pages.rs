//! Archive-specific immutable physical index adapter. All physical NodeRef,
//! page encoding, path traversal, COW and readback use one shared implementation.
//! No retained old page parser or compatibility format.
use super::*;
use crate::authenticated_index::{DEPTH,IndexDomain};
use crate::immutable_index_pages::{self as physical,DomainLeaf,OriginalIndexReader,NodeRef,PathReadLimits,MAX_PAGE_BYTES};
use super::transfer::ArchiveTransferState;

struct ArchiveDomain<'a>{scope:&'a[u8],limits:ArchiveLimits,transfer:Option<&'a ArchiveTransferState>}
impl DomainLeaf for ArchiveDomain<'_>{
 const DOMAIN:IndexDomain=DOMAIN;
 fn max_page_bytes(&self)->usize{usize::try_from(self.limits.max_object_bytes.min(MAX_PAGE_BYTES as u64)).unwrap_or(0)}
 fn permits_empty_pivot(&self)->bool{false}
 fn require_object(&self,object:&ImmutableObjectRef)->Result<(),CodecError>{
  object.validate(self.limits.max_object_bytes)?;
  if let Some(t)=self.transfer{if t.scope_id!=self.scope{return Err(CodecError::Inconsistent)}t.namespace.require_index_ref(&t.cluster_incarnation,&t.scope_id,t.prior_committed_sequence()?,object,self.limits.max_object_bytes)?;}Ok(())
 }
 fn require_identity(&self,identity:&[u8])->Result<(),CodecError>{let(scope,_)=decode_identity(identity)?;if scope!=self.scope{return Err(CodecError::Inconsistent)}Ok(())}
 fn require_body(&self,identity:&[u8],body:&[u8])->Result<(),CodecError>{let(scope,op)=decode_identity(identity)?;
  let leaf=ArchiveLeaf::decode(body,self.limits)?;if scope!=self.scope||leaf.scope_id!=scope||leaf.operation_id!=op||leaf.encode(self.limits)?!=body{return Err(CodecError::Inconsistent)}
  if let Some(t)=self.transfer{t.namespace.require_receipt_ref(&t.cluster_incarnation,&t.scope_id,t.prior_committed_sequence()?,&leaf.object,self.limits.max_object_bytes)?;}Ok(())}
}
fn identity(scope:&[u8],operation:&[u8])->Result<Vec<u8>,CodecError>{opaque(scope)?;opaque(operation)?;let mut p=Vec::new();framed(&mut p,scope)?;framed(&mut p,operation)?;Ok(p)}
fn decode_identity(bytes:&[u8])->Result<(Vec<u8>,Vec<u8>),CodecError>{let mut r=Cursor::new(bytes);let scope=read_frame(&mut r,MAX_OP_ID)?;let op=read_frame(&mut r,MAX_OP_ID)?;r.finish()?;if identity(&scope,&op)?!=bytes{return Err(CodecError::NonCanonical)}Ok((scope,op))}
fn node(root:&ArchiveRoot)->Option<NodeRef>{root.index.as_ref().map(|r|NodeRef{object:r.object.clone(),height:DEPTH as u16,tree_sha256:root.tree_sha256})}

#[derive(Clone,Debug)]
pub struct OriginalPath{root_commitment:Hash,scope:Vec<u8>,operation:Vec<u8>,leaf:Option<ArchiveLeaf>,path:physical::OriginalPath,verified:Proof}
impl OriginalPath{
 fn from_shared(root_commitment:Hash,scope:Vec<u8>,path:physical::OriginalPath,limits:ArchiveLimits)->Result<Self,CodecError>{
  let(actual,operation)=decode_identity(path.identity())?;if actual!=scope{return Err(CodecError::Inconsistent)}
  let domain=ArchiveDomain{scope:&scope,limits,transfer:None};let verified=path.proof(&domain)?;
  let leaf=path.body().map(|v|ArchiveLeaf::decode(v,limits)).transpose()?;
  Ok(Self{root_commitment,scope,operation,leaf,path,verified})
 }
 /// Archive wrapper binds full logical retention root commitment to the one
 /// shared portable physical path. The common path includes exact old root ref.
 pub fn encode(&self,limits:ArchiveLimits)->Result<Vec<u8>,CodecError>{
  let domain=ArchiveDomain{scope:&self.scope,limits,transfer:None};let raw=self.path.encode(&domain)?;
  let mut p=Vec::new();p.extend(self.root_commitment);framed(&mut p,&self.scope)?;
  p.extend(u32::try_from(raw.len()).map_err(|_|CodecError::Bounds)?.to_be_bytes());p.extend(raw);
  if p.len()>MAX_PAGE_BYTES{return Err(CodecError::Bounds)}Ok(p)
 }
 pub fn decode(bytes:&[u8],limits:ArchiveLimits)->Result<Self,CodecError>{
  valid_limits(limits)?;if bytes.len()>MAX_PAGE_BYTES{return Err(CodecError::Bounds)}
  let mut r=Cursor::new(bytes);let root_commitment=hash(&mut r)?;let scope=read_frame(&mut r,MAX_OP_ID)?;
  let n=usize::try_from(r.u32()?).map_err(|_|CodecError::Bounds)?;if n>MAX_PAGE_BYTES{return Err(CodecError::Bounds)}
  let raw=r.take(n)?;r.finish()?;let path=physical::OriginalPath::decode(raw,&ArchiveDomain{scope:&scope,limits,transfer:None})?;
  let out=Self::from_shared(root_commitment,scope,path,limits)?;if out.encode(limits)?!=bytes{return Err(CodecError::NonCanonical)}Ok(out)
 }
 pub fn proof(&self)->Result<ArchiveLookupProof,CodecError>{Ok(ArchiveLookupProof{expected_root:self.root_commitment,path:self.verified.clone(),leaf:self.leaf.clone()})}
 /// Before the original stage accepts a path, prove every old physical node
 /// belongs to the exact committed original archive namespace/sequence. This
 /// cannot substitute for actual provider reads under current role.
 pub fn require_original_namespace(&self,transfer:&ArchiveTransferState,limits:ArchiveLimits)->Result<(),CodecError>{
  if transfer.scope_id!=self.scope{return Err(CodecError::Inconsistent)}
  self.path.proof(&ArchiveDomain{scope:&self.scope,limits,transfer:Some(transfer)})?;Ok(())
 }
}
pub fn read_path(root:&ArchiveRoot,transfer:&ArchiveTransferState,scope:&[u8],operation:&[u8],reader:&mut impl OriginalIndexReader,limits:ArchiveLimits,read_limits:PathReadLimits)->Result<OriginalPath,CodecError>{
 let commitment=root.commitment(limits)?;transfer.encode(0,limits.max_object_bytes)?;
 if root.scope_id!=scope||transfer.scope_id!=scope||root.count>transfer.prior_committed_sequence()?||transfer.active.receipt().is_some_and(|a|a.root_commitment!=commitment){return Err(CodecError::Inconsistent)}
 let domain=ArchiveDomain{scope,limits,transfer:Some(transfer)};
 let path=physical::read_path(&domain,node(root).as_ref(),&identity(scope,operation)?,reader,read_limits)?;
 let path=OriginalPath::from_shared(commitment,scope.to_vec(),path,limits)?;
 if path.operation!=operation{return Err(CodecError::Inconsistent)}Ok(path)
}
fn change(root:&ArchiveRoot,path:&OriginalPath,leaf:&ArchiveLeaf,limits:ArchiveLimits)->Result<physical::PageChange,CodecError>{
 if root.commitment(limits)?!=path.root_commitment||root.scope_id!=path.scope||path.scope!=leaf.scope_id||path.operation!=leaf.operation_id||path.leaf.is_some(){return Err(CodecError::Inconsistent)}
 let domain=ArchiveDomain{scope:&path.scope,limits,transfer:None};let body=leaf.encode(limits)?;
 physical::prepare_change(&domain,node(root).as_ref(),&path.path,None,Some(&body))
}
pub fn prepare_page(root:&ArchiveRoot,path:&OriginalPath,leaf:&ArchiveLeaf,limits:ArchiveLimits)->Result<Vec<u8>,CodecError>{Ok(change(root,path,leaf,limits)?.bytes().ok_or(CodecError::Inconsistent)?.to_vec())}
pub fn verify_page_insert(root:&ArchiveRoot,path:&OriginalPath,leaf:&ArchiveLeaf,live_receipt:&[u8],new_index_object:ImmutableObjectRef,verified_page_bytes:&[u8],coverage:ArchiveInsertCoverage,limits:ArchiveLimits)->Result<ArchiveRootCandidate,CodecError>{
 let change=change(root,path,leaf,limits)?;
 let domain=ArchiveDomain{scope:&path.scope,limits,transfer:None};
 let checked=change.verify_readback(&domain,Some(new_index_object.clone()),Some(verified_page_bytes))?.ok_or(CodecError::Inconsistent)?;
 let candidate=candidate_insert(root,&path.proof()?,leaf,live_receipt,new_index_object,coverage,limits)?;
 if checked.tree_sha256!=candidate.next.tree_sha256{return Err(CodecError::Inconsistent)}Ok(candidate)
}

#[cfg(test)]
mod tests{
 use super::*;
 use crate::{authenticated_index::test_support::Tree,command_model::{TypedResponse,RenewalRejection},state_model::PersistedRenewalReceipt};
 use std::collections::BTreeMap;
 fn reads()->PathReadLimits{PathReadLimits{max_page_reads:DEPTH+1,max_total_bytes:(DEPTH as u64+1)*MAX_PAGE_BYTES as u64}}
 fn limits()->ArchiveLimits{ArchiveLimits{max_object_bytes:1024*1024,max_receipt_payload:32768,max_roster_anchors:16,max_leaf_bytes:8192}}
 fn object(key:&str,bytes:&[u8])->ImmutableObjectRef{ImmutableObjectRef{provider:ObjectProvider::S3,scope_sha256:[1;32],object_key:key.into(),version_id:format!("v-{}",key.replace('/',"-")),size_bytes:bytes.len() as i64,content_sha256:sha(bytes)}}
 fn namespace()->super::super::transfer::ArchiveNamespace{super::super::transfer::ArchiveNamespace{provider:ObjectProvider::S3,scope_sha256:[1;32],key_prefix:"archive".into()}}
 fn transfer(highwater:u64)->ArchiveTransferState{ArchiveTransferState{cluster_incarnation:b"cluster".to_vec(),scope_id:b"scope".to_vec(),namespace:namespace(),highwater,active:crate::receipt_archive_model::transfer::ArchiveActiveTransfer::Idle}}
 fn key(sequence:u64,kind:super::super::transfer::SlotKind)->String{namespace().key(b"cluster",b"scope",sequence,kind).unwrap()}
 fn leaf(op:&[u8],sequence:u64)->(ArchiveLeaf,Vec<u8>){
  let receipt=OperationReceipt::Renewal(PersistedRenewalReceipt{response:TypedResponse::Rejected{operation_id:op.to_vec(),intent_sha256:[3;32],applied_revision:8,reason:RenewalRejection::Capacity},absolute_deadline:InstantValue{epoch_second:100,nano:0}});
  let bytes=receipt.encode(limits().max_receipt_payload).unwrap();let leaf=ArchiveLeaf{scope_id:b"scope".to_vec(),operation_id:op.to_vec(),kind:ReceiptKind::RenewOwned,intent_sha256:[3;32],absolute_deadline:receipt.absolute_deadline().unwrap(),applied_revision:8,object:object(&key(sequence,super::super::transfer::SlotKind::Receipt),&bytes),offset:0,length:bytes.len() as u64,receipt_sha256:sha(&bytes)};(leaf,bytes)
 }
 #[derive(Default)]struct Fixture{pages:BTreeMap<String,(ImmutableObjectRef,Vec<u8>)>,reads:usize}
 impl OriginalIndexReader for Fixture{fn read_original(&mut self,object:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{self.reads+=1;let (exact,bytes)=self.pages.get(&object.object_key).ok_or(CodecError::Inconsistent)?;if exact!=object{return Err(CodecError::Inconsistent)}Ok(bytes.clone())}}
 fn insert(root:&ArchiveRoot,fixture:&mut Fixture,op:&[u8],i:usize)->ArchiveRoot{
  let (leaf,raw)=leaf(op,i as u64+1);let path=read_path(root,&transfer(i as u64),b"scope",op,fixture,limits(),reads()).unwrap();assert!(path.leaf.is_none());
  let bytes=prepare_page(root,&path,&leaf,limits()).unwrap();let object=object(&key(i as u64+1,super::super::transfer::SlotKind::Index),&bytes);
  let candidate=verify_page_insert(root,&path,&leaf,&raw,object.clone(),&bytes,fixture_coverage(&leaf.object,&object,limits()),limits()).unwrap();
  fixture.pages.insert(object.object_key.clone(),(object,bytes));candidate.next
 }
 #[test]fn persistent_one_page_insert_and_exact_bounded_lookup(){
  let mut fixture=Fixture::default();let mut root=ArchiveRoot::empty(b"scope".to_vec()).unwrap();let mut tree=Tree::new(DOMAIN);
  for i in 0..16{let op=format!("op-{i}");root=insert(&root,&mut fixture,op.as_bytes(),i);
   let(leaf,_)=leaf(op.as_bytes(),i as u64+1);tree.set(operation_key(b"scope",op.as_bytes()).unwrap(),Some(leaf.index_leaf(limits()).unwrap())).unwrap();assert_eq!(root.tree_sha256,tree.root());}
  assert_eq!(fixture.pages.len(),16);assert_eq!(root.count,16);fixture.reads=0;
  assert!(read_path(&root,&transfer(16),b"scope",b"op-0",&mut fixture,limits(),PathReadLimits{max_page_reads:1,max_total_bytes:1}).is_err());assert_eq!(fixture.reads,0);
  for i in 0..16{let op=format!("op-{i}");fixture.reads=0;let path=read_path(&root,&transfer(16),b"scope",op.as_bytes(),&mut fixture,limits(),reads()).unwrap();
   let canonical=path.encode(limits()).unwrap();let path=OriginalPath::decode(&canonical,limits()).unwrap();assert_eq!(path.encode(limits()).unwrap(),canonical);
   assert_eq!(path.leaf.as_ref().unwrap().operation_id,op.as_bytes());assert!(fixture.reads<=DEPTH+1);
   let p=path.proof().unwrap();assert!(matches!(lookup(&root,b"scope",op.as_bytes(),ReceiptKind::RenewOwned,[3;32],Some(&p),limits()).unwrap(),LookupDecision::Historical(_)));}
  let absent=read_path(&root,&transfer(16),b"scope",b"not-present",&mut fixture,limits(),reads()).unwrap();assert!(absent.leaf.is_none());
  assert_eq!(lookup(&root,b"scope",b"not-present",ReceiptKind::RenewOwned,[3;32],Some(&absent.proof().unwrap()),limits()).unwrap(),LookupDecision::ProvenNonmembership);
 }
 #[test]fn full_reachable_retention_exact_multi_step_and_missing_original_denies(){
  use coverage::{CoverageBudget,CoverageCursor,CoverageStep,OriginalCoverageReader};
  struct Retained{fixture:Fixture,fail_receipt:bool,retention_calls:usize}
  impl OriginalIndexReader for Retained{fn read_original(&mut self,o:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{self.fixture.read_original(o)}}
  impl OriginalCoverageReader for Retained{fn fixed_retention(&mut self,o:&ImmutableObjectRef,required:InstantValue)->Result<super::super::safety::FixedRetentionEvidence,CodecError>{
   self.retention_calls+=1;if self.fail_receipt&&o.object_key.ends_with("/receipt"){return Err(CodecError::Inconsistent)}
   let retained=if o.object_key==key(1,super::super::transfer::SlotKind::Index){InstantValue{epoch_second:400,nano:0}}else{InstantValue{epoch_second:500,nano:0}};
   super::super::safety::FixedRetentionEvidence::from_provider_observation(o,InstantValue{epoch_second:210,nano:0},required,retained,limits().max_object_bytes)
  }}
  let mut fixture=Fixture::default();let mut root=ArchiveRoot::empty(b"scope".to_vec()).unwrap();
  for i in 0..16{root=insert(&root,&mut fixture,format!("cover-{i}").as_bytes(),i);}
  assert_eq!(root.min_retained_through,Some(InstantValue{epoch_second:300,nano:0}));
  let mut reader=Retained{fixture,fail_receipt:false,retention_calls:0};let required=InstantValue{epoch_second:350,nano:0};let now=InstantValue{epoch_second:210,nano:0};
  let transfer=ArchiveTransferState{cluster_incarnation:b"cluster".to_vec(),scope_id:b"scope".to_vec(),namespace:namespace(),highwater:16,active:crate::receipt_archive_model::transfer::ArchiveActiveTransfer::Idle};
  let mut cursor=CoverageCursor::begin(&root,&transfer,required,limits()).unwrap();let budget=CoverageBudget{max_pages:2,max_page_bytes:2*MAX_PAGE_BYTES as u64,max_retention_calls:4,max_logical_receipt_bytes:2*MAX_PAGE_BYTES as u64};let mut steps=0;
  loop{steps+=1;match cursor.step(&root,&transfer,&mut reader,now,limits(),budget).unwrap(){CoverageStep::More{cursor:next,usage}=>{assert!(usage.pages_read<=2&&usage.retention_calls<=4);let checkpoint=next.checkpoint_bytes(&transfer,limits()).unwrap();let reference=object("archive/checkpoint",&checkpoint);cursor=CoverageCursor::restore_selected_checkpoint(&root,&transfer,&reference,&checkpoint,limits()).unwrap();},CoverageStep::Complete{coverage,usage}=>{assert!(usage.pages_read<=2&&usage.retention_calls<=4);assert_eq!(coverage.exact_count(),16);assert_eq!(coverage.minimum(),InstantValue{epoch_second:400,nano:0});assert_eq!(coverage.expected_root(),root.commitment(limits()).unwrap());let renewed=coverage.candidate_root(&root,&transfer,limits()).unwrap();assert_eq!(renewed.tree_sha256,root.tree_sha256);assert_eq!(renewed.version,root.version);assert_ne!(renewed.commitment(limits()).unwrap(),root.commitment(limits()).unwrap());break;}}}
  assert!(steps>=8);assert_eq!(reader.retention_calls,32);
  let mut changed=transfer.clone();changed.highwater+=1;let prior_reads=reader.fixture.reads;
  assert!(cursor.step(&root,&changed,&mut reader,now,limits(),budget).is_err());assert_eq!(reader.fixture.reads,prior_reads);
  changed=transfer.clone();changed.namespace.scope_sha256=[2;32];assert!(CoverageCursor::begin(&root,&changed,required,limits()).is_err());
  let before_bad=reader.fixture.reads;assert!(read_path(&root,&changed,b"scope",b"new",&mut reader,limits(),reads()).is_err());assert_eq!(reader.fixture.reads,before_bad);
  let selected_path=read_path(&root,&transfer,b"scope",b"new",&mut reader,limits(),reads()).unwrap();selected_path.require_original_namespace(&transfer,limits()).unwrap();assert!(selected_path.require_original_namespace(&changed,limits()).is_err());

  let mut wrong=root.clone();wrong.min_retained_through=Some(InstantValue{epoch_second:301,nano:0});assert!(cursor.step(&wrong,&transfer,&mut reader,now,limits(),budget).is_err());
  reader.fail_receipt=true;let cursor=CoverageCursor::begin(&root,&transfer,required,limits()).unwrap();assert!(cursor.step(&root,&transfer,&mut reader,now,limits(),budget).is_err());
 }
 #[test]fn missing_corrupt_old_page_and_stale_evidence_never_admit(){
  let mut fixture=Fixture::default();let empty=ArchiveRoot::empty(b"scope".to_vec()).unwrap();let stale=read_path(&empty,&transfer(0),b"scope",b"new",&mut fixture,limits(),reads()).unwrap();
  let first=insert(&empty,&mut fixture,b"first",0);let second=insert(&first,&mut fixture,b"second",1);
  let (new,raw)=leaf(b"new",3);assert!(prepare_page(&second,&stale,&new,limits()).is_err());
  let path=read_path(&second,&transfer(2),b"scope",b"new",&mut fixture,limits(),reads()).unwrap();let page=prepare_page(&second,&path,&new,limits()).unwrap();let mut wrong=object("archive/new",&page);wrong.content_sha256[0]^=1;
  assert!(verify_page_insert(&second,&path,&new,&raw,wrong.clone(),&page,fixture_coverage(&new.object,&wrong,limits()),limits()).is_err());
  let old=fixture.pages.remove(&key(1,super::super::transfer::SlotKind::Index)).unwrap();assert!(read_path(&second,&transfer(2),b"scope",b"first",&mut fixture,limits(),reads()).is_err());
  fixture.pages.insert(key(1,super::super::transfer::SlotKind::Index),old); // exact fixture key only
  let root_object=&second.index.as_ref().unwrap().object;fixture.pages.get_mut(&root_object.object_key).unwrap().1[0]^=1;
  assert!(read_path(&second,&transfer(2),b"scope",b"second",&mut fixture,limits(),reads()).is_err());
 }
}

#[path="archive_coverage.rs"]
pub mod coverage;

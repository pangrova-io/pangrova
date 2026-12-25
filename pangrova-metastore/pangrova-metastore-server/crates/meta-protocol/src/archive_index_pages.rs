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
/// Single original selected archive root/transfer relationship validator.
/// Pure structure only; it cannot grant provider access.
impl ArchiveRoot{
 pub fn require_original_transfer(&self,transfer:&ArchiveTransferState,limits:ArchiveLimits)->Result<Hash,CodecError>{
  let commitment=self.commitment(limits)?;transfer.encode(0,limits.max_object_bytes)?;
  if self.scope_id!=transfer.scope_id||self.count>transfer.prior_committed_sequence()?||transfer.active.receipt().is_some_and(|a|a.root_commitment!=commitment){return Err(CodecError::Inconsistent)}Ok(commitment)
 }
}
pub fn read_path(root:&ArchiveRoot,transfer:&ArchiveTransferState,scope:&[u8],operation:&[u8],reader:&mut impl OriginalIndexReader,limits:ArchiveLimits,read_limits:PathReadLimits)->Result<OriginalPath,CodecError>{
 let commitment=root.require_original_transfer(transfer,limits)?;
 if root.scope_id!=scope{return Err(CodecError::Inconsistent)}
 let domain=ArchiveDomain{scope,limits,transfer:Some(transfer)};
 let path=physical::read_path(&domain,node(root).as_ref(),&identity(scope,operation)?,reader,read_limits)?;
 let path=OriginalPath::from_shared(commitment,scope.to_vec(),path,limits)?;
 if path.operation!=operation{return Err(CodecError::Inconsistent)}Ok(path)
}

/// Prior exact physical bytes are witnesses, never provider authority. The
/// server starts from its own currently authorized selected ArchiveRoot and
/// verifies each actual original ancestor before allowing the next exact
/// immutable ref. A caller namespace/key or logical membership alone cannot
/// grant a physical read.
#[derive(Clone,Debug,Eq,PartialEq)]
pub enum ReadNext{Sibling(u16),Receipt}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct ReadAncestor{pub bytes:Vec<u8>,pub next:ReadNext}
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct OriginalReadWitness{pub root_commitment:Hash,pub ancestors:Vec<ReadAncestor>}
#[derive(Clone,Copy,Debug,Eq,PartialEq)]
pub enum OriginalReadUse{Range{offset:u64,length:u64},FixedRetention}
enum ResolvedArchiveRead{Page(NodeRef,Hash),Receipt(ArchiveLeaf)}
#[derive(Clone,Debug,Eq,PartialEq)]pub struct OriginalReadEdge{pub object:ImmutableObjectRef,pub next:ReadNext,pub offset:u64,pub length:u64}
 /// Read a sealed exact portable witness from bounded spool. Only one
 /// original ancestor page is resident at a time; the same parser validates
 /// raw immutable version, parent prefix and strictly decreasing height.
 pub trait WitnessProofSource:Send+Sync{
  fn len(&self)->u64;
  fn is_empty(&self)->bool{self.len()==0}
  fn sha256(&self)->Hash;
  fn open_reader(&self)->Result<Box<dyn std::io::Read+Send>,CodecError>;
 }
 pub trait WitnessProofBuilder:Send{
  fn append(&mut self,bytes:&[u8],next:ReadNext)->Result<(),CodecError>;
  fn source(&self)->Result<Box<dyn WitnessProofSource>,CodecError>;
 }
  pub fn write_witness_header(root:Hash,count:usize,out:&mut impl std::io::Write)->Result<(),CodecError>{
  if root==[0;32]||count>DEPTH+1{return Err(CodecError::Bounds)}
  out.write_all(&root).map_err(|_|CodecError::Inconsistent)?;out.write_all(&u16::try_from(count).map_err(|_|CodecError::Bounds)?.to_be_bytes()).map_err(|_|CodecError::Inconsistent)
 }
 pub fn write_witness_ancestor(bytes:&[u8],next:&ReadNext,out:&mut impl std::io::Write)->Result<u64,CodecError>{
  if bytes.is_empty()||bytes.len()>MAX_PAGE_BYTES{return Err(CodecError::Bounds)}
  let tag=match next{ReadNext::Sibling(h) if usize::from(*h)<DEPTH=>1u8,ReadNext::Sibling(_)=>return Err(CodecError::Bounds),ReadNext::Receipt=>2u8};
  out.write_all(&u32::try_from(bytes.len()).map_err(|_|CodecError::Bounds)?.to_be_bytes()).map_err(|_|CodecError::Inconsistent)?;out.write_all(bytes).map_err(|_|CodecError::Inconsistent)?;out.write_all(&[tag]).map_err(|_|CodecError::Inconsistent)?;
  if let ReadNext::Sibling(h)=next{out.write_all(&h.to_be_bytes()).map_err(|_|CodecError::Inconsistent)?}
  Ok(bytes.len()as u64+if tag==1{7}else{5})
 }
struct WitnessSealReader<'a,R:?Sized>{inner:&'a mut R,remaining:u64,digest:Sha256}
 impl<R:std::io::Read+?Sized> WitnessSealReader<'_,R>{
  fn take(&mut self,bytes:&mut[u8])->Result<(),CodecError>{let len=bytes.len()as u64;self.remaining=self.remaining.checked_sub(len).ok_or(CodecError::Truncated)?;self.inner.read_exact(bytes).map_err(|_|CodecError::Truncated)?;self.digest.update(bytes);Ok(())}
  fn byte(&mut self)->Result<u8,CodecError>{let mut b=[0;1];self.take(&mut b)?;Ok(b[0])}
  fn short(&mut self)->Result<u16,CodecError>{let mut b=[0;2];self.take(&mut b)?;Ok(u16::from_be_bytes(b))}
  fn int(&mut self)->Result<u32,CodecError>{let mut b=[0;4];self.take(&mut b)?;Ok(u32::from_be_bytes(b))}
  fn finish(self,expected:Hash)->Result<(),CodecError>{if self.remaining!=0||<[u8;32]>::from(self.digest.finalize())!=expected{return Err(CodecError::Checksum)}let mut trailing=[0u8;1];if self.inner.read(&mut trailing).map_err(|_|CodecError::Truncated)?!=0{return Err(CodecError::NonCanonical)}Ok(())}
 }
impl OriginalReadWitness{
 fn check_bounds(limits:PathReadLimits)->Result<(),CodecError>{
  if limits.max_page_reads==0||limits.max_page_reads>DEPTH+1||limits.max_total_bytes==0||limits.max_total_bytes>(DEPTH as u64+1)*MAX_PAGE_BYTES as u64{return Err(CodecError::Bounds)}Ok(())
 }
 fn bytes_bound(&self,limits:PathReadLimits)->Result<u64,CodecError>{
  Self::check_bounds(limits)?;
  if self.ancestors.len()>limits.max_page_reads||self.ancestors.len()>DEPTH+1{return Err(CodecError::Bounds)}
  let mut total=0u64;
  for (i,a) in self.ancestors.iter().enumerate(){
   if a.bytes.is_empty()||a.bytes.len()>MAX_PAGE_BYTES||matches!(a.next,ReadNext::Receipt)&&i+1!=self.ancestors.len(){return Err(CodecError::Bounds)}
   total=total.checked_add(a.bytes.len() as u64).ok_or(CodecError::Bounds)?;
   if total>limits.max_total_bytes{return Err(CodecError::Bounds)}
  }Ok(total)
 }
 pub fn encode(&self,limits:PathReadLimits)->Result<Vec<u8>,CodecError>{
  let bytes=self.bytes_bound(limits)?;
  let mut out=Vec::with_capacity(usize::try_from(bytes).map_err(|_|CodecError::Bounds)?.checked_add(34+7*self.ancestors.len()).ok_or(CodecError::Bounds)?);
  write_witness_header(self.root_commitment,self.ancestors.len(),&mut out)?;
  for a in &self.ancestors{write_witness_ancestor(&a.bytes,&a.next,&mut out)?;}
  Ok(out)
 }
 pub fn decode(raw:&[u8],limits:PathReadLimits)->Result<Self,CodecError>{
  Self::check_bounds(limits)?;
  if raw.len() as u64>limits.max_total_bytes.checked_add(34+7*limits.max_page_reads as u64).ok_or(CodecError::Bounds)?{return Err(CodecError::Bounds)}
  let mut r=Cursor::new(raw);let root_commitment=hash(&mut r)?;let n=usize::from(r.u16()?);if n>limits.max_page_reads{return Err(CodecError::Bounds)}
  let mut total=0u64;let mut ancestors=Vec::with_capacity(n);
  for i in 0..n{let len=usize::try_from(r.u32()?).map_err(|_|CodecError::Bounds)?;total=total.checked_add(len as u64).ok_or(CodecError::Bounds)?;
   if len==0||len>MAX_PAGE_BYTES||total>limits.max_total_bytes{return Err(CodecError::Bounds)}
   let bytes=r.take(len)?.to_vec();let next=match r.u8()?{1=>{let h=r.u16()?;if usize::from(h)>=DEPTH{return Err(CodecError::Bounds)}ReadNext::Sibling(h)},2 if i+1==n=>ReadNext::Receipt,_=>return Err(CodecError::NonCanonical)};
   ancestors.push(ReadAncestor{bytes,next});
  }r.finish()?;Ok(Self{root_commitment,ancestors})
 }
 /// Strict no-I/O proof against the exact current root/namespace selected by
 /// the already-authorized host. Receipt reads are limited to the original
 /// exact leaf range; page reads use the entire original authenticated page.
 fn follow(domain:&ArchiveDomain<'_>,current:&NodeRef,prefix:Hash,bytes:&[u8],next:ReadNext,admitted:u64)->Result<ResolvedArchiveRead,CodecError>{
  let verified=physical::verify_subtree_bytes(domain,current,Some(prefix),bytes,admitted)?;
  match next{ReadNext::Sibling(h)=>{let h=usize::from(h);if h>=usize::from(current.height){return Err(CodecError::Inconsistent)}Ok(ResolvedArchiveRead::Page(verified.sibling(h).ok_or(CodecError::Inconsistent)?.clone(),verified.sibling_prefix(h)?))},ReadNext::Receipt=>Ok(ResolvedArchiveRead::Receipt(ArchiveLeaf::decode(verified.body().ok_or(CodecError::Inconsistent)?,domain.limits)?))}
 }
 fn require_resolved_target(resolved:ResolvedArchiveRead,target:&ImmutableObjectRef,usage:OriginalReadUse,limits:ArchiveLimits)->Result<(),CodecError>{
  target.validate(limits.max_object_bytes)?;let (original,offset,length)=match resolved{ResolvedArchiveRead::Page(n,_)=>(n.object.clone(),0,n.object.size_bytes as u64),ResolvedArchiveRead::Receipt(leaf)=>(leaf.object,leaf.offset,leaf.length)};
  if &original!=target||matches!(usage,OriginalReadUse::Range{offset:o,length:l} if (o,l)!=(offset,length)){return Err(CodecError::Inconsistent)}Ok(())
 }
 pub fn maximum_stream_bytes(budget:PathReadLimits)->Result<u64,CodecError>{Self::check_bounds(budget)?;budget.max_total_bytes.checked_add(34+7*budget.max_page_reads as u64).ok_or(CodecError::Bounds)}
 #[allow(clippy::too_many_arguments)]
 pub fn require_target_stream<R:std::io::Read+?Sized>(source:&mut R,exact_len:u64,expected_sha256:Hash,root:&ArchiveRoot,transfer:&ArchiveTransferState,target:&ImmutableObjectRef,usage:OriginalReadUse,limits:ArchiveLimits,budget:PathReadLimits)->Result<(),CodecError>{
  let (resolved,_)=Self::resolve_target_stream(source,exact_len,expected_sha256,root,transfer,limits,budget)?;Self::require_resolved_target(resolved,target,usage,limits)
 }
 fn resolve_target_stream<R:std::io::Read+?Sized>(source:&mut R,exact_len:u64,expected_sha256:Hash,root:&ArchiveRoot,transfer:&ArchiveTransferState,limits:ArchiveLimits,budget:PathReadLimits)->Result<(ResolvedArchiveRead,Option<(NodeRef,Hash)>),CodecError>{
  if exact_len<34||exact_len>Self::maximum_stream_bytes(budget)?||expected_sha256==[0;32]{return Err(CodecError::Bounds)}
  let mut read=WitnessSealReader{inner:source,remaining:exact_len,digest:Sha256::new()};let mut commitment=[0;32];read.take(&mut commitment)?;
  if root.require_original_transfer(transfer,limits)?!=commitment{return Err(CodecError::Inconsistent)}
  let count=usize::from(read.short()?);if count>budget.max_page_reads{return Err(CodecError::Bounds)}
  let domain=ArchiveDomain{scope:&root.scope_id,limits,transfer:Some(transfer)};let mut resolved=ResolvedArchiveRead::Page(node(root).ok_or(CodecError::Inconsistent)?,[0;32]);let mut total=0u64;let mut receipt_parent=None;
  for i in 0..count{
   let len=usize::try_from(read.int()?).map_err(|_|CodecError::Bounds)?;total=total.checked_add(len as u64).ok_or(CodecError::Bounds)?;
   let ResolvedArchiveRead::Page(n,prefix)=resolved else{return Err(CodecError::NonCanonical)};
   if len==0||len>MAX_PAGE_BYTES||total>budget.max_total_bytes||len as u64!=n.object.size_bytes as u64{return Err(CodecError::Bounds)}
   let mut page=vec![0;len];read.take(&mut page)?;
   let next=match read.byte()?{1=>{let h=read.short()?;if usize::from(h)>=DEPTH{return Err(CodecError::Bounds)}ReadNext::Sibling(h)},2 if i+1==count=>ReadNext::Receipt,_=>return Err(CodecError::NonCanonical)};
   if matches!(next,ReadNext::Receipt){receipt_parent=Some((n.clone(),prefix));}
   resolved=Self::follow(&domain,&n,prefix,&page,next,budget.max_total_bytes)?;
  }
  read.finish(expected_sha256)?;Ok((resolved,receipt_parent))
 }
 pub fn require_source(source:&dyn WitnessProofSource,root:&ArchiveRoot,transfer:&ArchiveTransferState,target:&ImmutableObjectRef,usage:OriginalReadUse,limits:ArchiveLimits,budget:PathReadLimits)->Result<(),CodecError>{
  let len=source.len();let hash=source.sha256();if len<34||len>Self::maximum_stream_bytes(budget)?{return Err(CodecError::Bounds)}
  Self::require_target_stream(source.open_reader()?.as_mut(),len,hash,root,transfer,target,usage,limits,budget)
 }
 /// Current original terminal receipt index preparation/retirement only.
 /// The same sealed parser resolves exact reachable pages; require each
 /// final page's authenticated prefix to match the selected operation key.
 /// Receipt bytes and FixedRetention are not part of this purpose.
 pub fn require_index_operation_source(source:&dyn WitnessProofSource,root:&ArchiveRoot,transfer:&ArchiveTransferState,operation:&[u8],target:&ImmutableObjectRef,usage:OriginalReadUse,limits:ArchiveLimits,budget:PathReadLimits)->Result<(),CodecError>{
  let key=operation_key(&root.scope_id,operation)?.path();
  let(resolved,_)=Self::resolve_target_stream(source.open_reader()?.as_mut(),source.len(),source.sha256(),root,transfer,limits,budget)?;
  let ResolvedArchiveRead::Page(n,prefix)=&resolved else{return Err(CodecError::Inconsistent)};
  let bits=DEPTH.checked_sub(usize::from(n.height)).ok_or(CodecError::Bounds)?;
  if (0..bits).any(|i|prefix[i/8]&(0x80>>(i%8))!=key[i/8]&(0x80>>(i%8)))||!matches!(usage,OriginalReadUse::Range{offset:0,length} if length==n.object.size_bytes as u64){return Err(CodecError::Inconsistent)}
  Self::require_resolved_target(resolved,target,usage,limits)
 }
 /// Current authenticated original operation admission only. A reachable
 /// index page must lie on that precise operation path. A receipt read
 /// additionally matches the leaf scope/kind/stable intent and exact
 /// immutable original byte range; no unrelated body or retention stat.
 pub fn require_receipt_admission_source(source:&dyn WitnessProofSource,root:&ArchiveRoot,transfer:&ArchiveTransferState,operation:&[u8],kind:ReceiptKind,intent_sha256:Hash,target:&ImmutableObjectRef,usage:OriginalReadUse,limits:ArchiveLimits,budget:PathReadLimits)->Result<(),CodecError>{
  Self::require_receipt_admission_source_bound(source,root,transfer,operation,kind,Some(intent_sha256),target,usage,limits,budget)
 }
 /// Historical read proof for one exact operation/kind leaf. The leaf's own
 /// canonical intent digest remains covered by the authenticated leaf and
 /// receipt bytes; no unrelated body or retention stat is permitted.
 pub fn require_historical_receipt_source(source:&dyn WitnessProofSource,root:&ArchiveRoot,transfer:&ArchiveTransferState,operation:&[u8],kind:ReceiptKind,target:&ImmutableObjectRef,usage:OriginalReadUse,limits:ArchiveLimits,budget:PathReadLimits)->Result<(),CodecError>{
  Self::require_receipt_admission_source_bound(source,root,transfer,operation,kind,None,target,usage,limits,budget)
 }
 fn require_receipt_admission_source_bound(source:&dyn WitnessProofSource,root:&ArchiveRoot,transfer:&ArchiveTransferState,operation:&[u8],kind:ReceiptKind,intent_sha256:Option<Hash>,target:&ImmutableObjectRef,usage:OriginalReadUse,limits:ArchiveLimits,budget:PathReadLimits)->Result<(),CodecError>{
  kind.require_scope(&root.scope_id)?;
  if intent_sha256.is_some_and(|digest|digest==[0;32]){return Err(CodecError::Inconsistent)}
  let key=operation_key(&root.scope_id,operation)?.path();
  let(resolved,_)=Self::resolve_target_stream(source.open_reader()?.as_mut(),source.len(),source.sha256(),root,transfer,limits,budget)?;
  match &resolved{
   ResolvedArchiveRead::Page(n,prefix)=>{
    let bits=DEPTH.checked_sub(usize::from(n.height)).ok_or(CodecError::Bounds)?;
    if (0..bits).any(|i|prefix[i/8]&(0x80>>(i%8))!=key[i/8]&(0x80>>(i%8)))||!matches!(usage,OriginalReadUse::Range{offset:0,length} if length==n.object.size_bytes as u64){return Err(CodecError::Inconsistent)}
   },
   ResolvedArchiveRead::Receipt(leaf)=>{
    if leaf.scope_id!=root.scope_id||leaf.operation_id!=operation||leaf.kind!=kind||intent_sha256.is_some_and(|digest|leaf.intent_sha256!=digest)||!matches!(usage,OriginalReadUse::Range{offset,length} if offset==leaf.offset&&length==leaf.length){return Err(CodecError::Inconsistent)}
   },
  }
  Self::require_resolved_target(resolved,target,usage,limits)
 }
 /// Exact current coverage frontier only. Ancestor pages may be read to
 /// reconstruct the one selected path; retention and receipt targets must
 /// be the actual pending page/pivot, not another reachable subtree.
 fn require_pending_source(source:&dyn WitnessProofSource,root:&ArchiveRoot,transfer:&ArchiveTransferState,pending:&NodeRef,pending_prefix:Hash,target:&ImmutableObjectRef,usage:OriginalReadUse,limits:ArchiveLimits,budget:PathReadLimits)->Result<(),CodecError>{
  let(resolved,parent)=Self::resolve_target_stream(source.open_reader()?.as_mut(),source.len(),source.sha256(),root,transfer,limits,budget)?;
  match &resolved{
   ResolvedArchiveRead::Page(n,prefix)=>{
    let h=usize::from(n.height);let wanted=usize::from(pending.height);
    if h<wanted||(0..DEPTH-h).any(|i|prefix[i/8]&(0x80>>(i%8))!=pending_prefix[i/8]&(0x80>>(i%8)))||h==wanted&&(n!=pending||*prefix!=pending_prefix)||matches!(usage,OriginalReadUse::FixedRetention)&&(n!=pending||*prefix!=pending_prefix){return Err(CodecError::Inconsistent)}
   }
   ResolvedArchiveRead::Receipt(_)=>if parent.as_ref()!=Some(&(pending.clone(),pending_prefix)){return Err(CodecError::Inconsistent)},
  }
  Self::require_resolved_target(resolved,target,usage,limits)
 }
 fn resolve_target(&self,root:&ArchiveRoot,transfer:&ArchiveTransferState,limits:ArchiveLimits,budget:PathReadLimits)->Result<ResolvedArchiveRead,CodecError>{
  self.bytes_bound(budget)?;
  if root.require_original_transfer(transfer,limits)?!=self.root_commitment{return Err(CodecError::Inconsistent)}
  let domain=ArchiveDomain{scope:&root.scope_id,limits,transfer:Some(transfer)};let mut current=node(root).ok_or(CodecError::Inconsistent)?;let mut prefix=[0;32];
  for a in &self.ancestors{
   match Self::follow(&domain,&current,prefix,&a.bytes,a.next.clone(),budget.max_total_bytes)?{ResolvedArchiveRead::Page(n,p)=>{current=n;prefix=p},resolved@ResolvedArchiveRead::Receipt(_)=>return Ok(resolved)}
  }domain.require_object(&current.object)?;Ok(ResolvedArchiveRead::Page(current,prefix))
 }
 pub fn require_target(&self,root:&ArchiveRoot,transfer:&ArchiveTransferState,target:&ImmutableObjectRef,usage:OriginalReadUse,limits:ArchiveLimits,budget:PathReadLimits)->Result<(),CodecError>{
  Self::require_resolved_target(self.resolve_target(root,transfer,limits,budget)?,target,usage,limits)
 }
 /// Derive only candidate proof edges from a just-read exact page. The client
 /// may keep bounded parent links/raw bytes as untrusted proof material; the
 /// real provider independently verifies the complete witness on every read.
 /// No clone of ancestor path per sibling and no local authorization cache.
 pub fn discover_edges(&self,root:&ArchiveRoot,transfer:&ArchiveTransferState,page:&ImmutableObjectRef,bytes:&[u8],limits:ArchiveLimits,budget:PathReadLimits)->Result<Vec<OriginalReadEdge>,CodecError>{
  let ResolvedArchiveRead::Page(node,prefix)=self.resolve_target(root,transfer,limits,budget)?else{return Err(CodecError::Inconsistent)};if node.object!=*page{return Err(CodecError::Inconsistent)}
  if self.bytes_bound(budget)?.checked_add(bytes.len() as u64).is_none_or(|n|n>budget.max_total_bytes){return Err(CodecError::Bounds)}
  let domain=ArchiveDomain{scope:&root.scope_id,limits,transfer:Some(transfer)};let verified=physical::verify_subtree_bytes(&domain,&node,Some(prefix),bytes,budget.max_total_bytes)?;let leaf=ArchiveLeaf::decode(verified.body().ok_or(CodecError::Inconsistent)?,limits)?;
  let mut edges=Vec::new();for h in 0..usize::from(node.height){if let Some(n)=verified.sibling(h){edges.push(OriginalReadEdge{object:n.object.clone(),next:ReadNext::Sibling(h as u16),offset:0,length:n.object.size_bytes as u64});}}edges.push(OriginalReadEdge{object:leaf.object,next:ReadNext::Receipt,offset:leaf.offset,length:leaf.length});Ok(edges)
 }

}


/// Concrete service must authenticate the current original business actor
/// and reselect the exact archive root/namespace before each provider read.
/// The portable witness is only reachability evidence; never authority.
pub trait WitnessedArchiveReader {
 fn new_witness(&mut self,root_commitment:Hash,budget:PathReadLimits)->Result<Box<dyn WitnessProofBuilder>,CodecError>;
 fn read_exact(&mut self,object:&ImmutableObjectRef,usage:OriginalReadUse,witness:&dyn WitnessProofSource)->Result<Vec<u8>,CodecError>;
}
struct WitnessTraversal<'a,R>{
 root:&'a ArchiveRoot,transfer:&'a ArchiveTransferState,limits:ArchiveLimits,budget:PathReadLimits,
 provider:&'a mut R,witness:Box<dyn WitnessProofBuilder>,last:Option<(NodeRef,Hash,Vec<u8>)>,
 pages:usize,charged:u64,
}
impl<'a,R:WitnessedArchiveReader> WitnessTraversal<'a,R>{
 fn new(root:&'a ArchiveRoot,transfer:&'a ArchiveTransferState,limits:ArchiveLimits,budget:PathReadLimits,provider:&'a mut R)->Result<Self,CodecError>{OriginalReadWitness::check_bounds(budget)?;let witness=provider.new_witness(root.commitment(limits)?,budget)?;Ok(Self{root,transfer,limits,budget,provider,witness,last:None,pages:0,charged:0})}
 fn append_last(&mut self,next:ReadNext)->Result<ResolvedArchiveRead,CodecError>{
  let(node,prefix,bytes)=self.last.take().ok_or(CodecError::Inconsistent)?;
  let domain=ArchiveDomain{scope:&self.root.scope_id,limits:self.limits,transfer:Some(self.transfer)};
  let resolved=OriginalReadWitness::follow(&domain,&node,prefix,&bytes,next.clone(),self.budget.max_total_bytes)?;
  self.witness.append(&bytes,next)?;Ok(resolved)
 }
 fn read_leaf(&mut self,leaf:&ArchiveLeaf)->Result<Vec<u8>,CodecError>{
  let resolved=self.append_last(ReadNext::Receipt)?;let usage=OriginalReadUse::Range{offset:leaf.offset,length:leaf.length};
  OriginalReadWitness::require_resolved_target(resolved,&leaf.object,usage,self.limits)?;leaf.encode(self.limits)?;
  let source=self.witness.source()?;OriginalReadWitness::require_source(source.as_ref(),self.root,self.transfer,&leaf.object,usage,self.limits,self.budget)?;
  let bytes=self.provider.read_exact(&leaf.object,usage,source.as_ref())?;
  leaf.verify_receipt_bytes(&bytes,self.limits)?;Ok(bytes)
 }
}
impl<R:WitnessedArchiveReader> OriginalIndexReader for WitnessTraversal<'_,R>{
 fn read_original(&mut self,_:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{Err(CodecError::Inconsistent)}
 fn read_subtree(&mut self,n:&NodeRef,expected_prefix:Option<Hash>)->Result<Vec<u8>,CodecError>{
  let length=u64::try_from(n.object.size_bytes).map_err(|_|CodecError::Bounds)?;let pages=self.pages.checked_add(1).ok_or(CodecError::Bounds)?;let charged=self.charged.checked_add(length).ok_or(CodecError::Bounds)?;
  if pages>self.budget.max_page_reads||charged>self.budget.max_total_bytes{return Err(CodecError::Bounds)}
  let resolved=if pages==1{if self.last.is_some(){return Err(CodecError::Inconsistent)}ResolvedArchiveRead::Page(node(self.root).ok_or(CodecError::Inconsistent)?,[0;32])}else{self.append_last(ReadNext::Sibling(n.height))?};
  let ResolvedArchiveRead::Page(selected,prefix)=resolved else{return Err(CodecError::Inconsistent)};
  if selected!=*n||expected_prefix.is_some_and(|p|p!=prefix){return Err(CodecError::Inconsistent)}
  let usage=OriginalReadUse::Range{offset:0,length};let source=self.witness.source()?;OriginalReadWitness::require_source(source.as_ref(),self.root,self.transfer,&n.object,usage,self.limits,self.budget)?;
  let bytes=self.provider.read_exact(&n.object,usage,source.as_ref())?;physical::verify_subtree_bytes(&ArchiveDomain{scope:&self.root.scope_id,limits:self.limits,transfer:Some(self.transfer)},n,Some(prefix),&bytes,length)?;
  self.pages=pages;self.charged=charged;self.last=Some((n.clone(),prefix,bytes.clone()));Ok(bytes)
 }
}
// Test-only exact in-memory fixture builder. Production must provide the
// sealed bounded spool through the actual authenticated provider session.
#[cfg(test)]pub(crate) struct FixtureWitnessBuilder{witness:OriginalReadWitness,budget:PathReadLimits}
#[cfg(test)]impl FixtureWitnessBuilder{pub(crate) fn new(root_commitment:Hash,budget:PathReadLimits)->Box<dyn WitnessProofBuilder>{Box::new(Self{witness:OriginalReadWitness{root_commitment,ancestors:Vec::new()},budget})}}
#[cfg(test)]impl WitnessProofBuilder for FixtureWitnessBuilder{
 fn append(&mut self,bytes:&[u8],next:ReadNext)->Result<(),CodecError>{self.witness.ancestors.push(ReadAncestor{bytes:bytes.to_vec(),next});self.witness.bytes_bound(self.budget)?;Ok(())}
 fn source(&self)->Result<Box<dyn WitnessProofSource>,CodecError>{Ok(Box::new(FixtureWitnessSource(self.witness.encode(self.budget)?)))}
}
#[cfg(test)]struct FixtureWitnessSource(Vec<u8>);
#[cfg(test)]impl WitnessProofSource for FixtureWitnessSource{
 fn len(&self)->u64{self.0.len() as u64}fn sha256(&self)->Hash{sha(&self.0)}fn open_reader(&self)->Result<Box<dyn std::io::Read+Send>,CodecError>{Ok(Box::new(std::io::Cursor::new(self.0.clone())))}
}
/// Same original immutable path parser for terminal receipt retirement or
/// replay. Caller must have selected the actual current scope with ReadIndex
/// and current original authority and recheck the same root before mutation.
pub fn read_original_path<R:WitnessedArchiveReader>(root:&ArchiveRoot,transfer:&ArchiveTransferState,scope:&[u8],operation:&[u8],reader:&mut R,limits:ArchiveLimits,budget:PathReadLimits)->Result<OriginalPath,CodecError>{
 let mut traversal=WitnessTraversal::new(root,transfer,limits,budget,reader)?;
 read_path(root,transfer,scope,operation,&mut traversal,limits,budget)
}
/// Exact hot-miss proof construction: no provider I/O on a proven empty root,
/// authenticated path absence only, conflicting old digest without unrelated
/// receipt read, and actual original immutable exact-range bytes on replay.
/// Any missing/stale/short/corrupt external page or receipt remains error.
pub fn read_admission_evidence<R:WitnessedArchiveReader>(root:&ArchiveRoot,transfer:&ArchiveTransferState,scope:&[u8],operation:&[u8],kind:ReceiptKind,intent_sha256:Hash,reader:&mut R,limits:ArchiveLimits,budget:PathReadLimits)->Result<retention::ArchiveAdmissionEvidence,CodecError>{
 kind.require_scope(scope)?;
 let mut traversal=WitnessTraversal::new(root,transfer,limits,budget,reader)?;
 let proof=read_path(root,transfer,scope,operation,&mut traversal,limits,budget)?.proof()?;
 let archived_receipt_bytes=match lookup(root,scope,operation,kind,intent_sha256,Some(&proof),limits)?{
  LookupDecision::Unavailable=>return Err(CodecError::Inconsistent),
  LookupDecision::ProvenNonmembership|LookupDecision::Conflict=>None,
  LookupDecision::Historical(leaf)=>Some(traversal.read_leaf(&leaf)?),
 };
 retention::ArchiveAdmissionEvidence::from_proof(&retention::ArchiveAdmissionProof{membership:proof,archived_receipt_bytes},limits)
}
/// Exact historical receipt proof construction for one exact selected
/// operation. The path must resolve to that operation; a historical leaf read
/// verifies and returns its complete original canonical receipt bytes. Any
/// missing/stale/short/corrupt external page or receipt remains error.
pub fn read_historical_admission_evidence<R:WitnessedArchiveReader>(root:&ArchiveRoot,transfer:&ArchiveTransferState,scope:&[u8],operation:&[u8],kind:ReceiptKind,reader:&mut R,limits:ArchiveLimits,budget:PathReadLimits)->Result<retention::ArchiveAdmissionEvidence,CodecError>{
 kind.require_scope(scope)?;
 let mut traversal=WitnessTraversal::new(root,transfer,limits,budget,reader)?;
 let proof=read_path(root,transfer,scope,operation,&mut traversal,limits,budget)?.proof()?;
 let archived_receipt_bytes=match &proof.leaf{
  None=>None,
  Some(leaf)=>{
   if leaf.scope_id!=root.scope_id||leaf.operation_id!=operation||leaf.kind!=kind{return Err(CodecError::Inconsistent)}
   Some(traversal.read_leaf(leaf)?)
  }
 };
 retention::ArchiveAdmissionEvidence::from_proof(&retention::ArchiveAdmissionProof{membership:proof,archived_receipt_bytes},limits)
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
 use crate::{authenticated_index::test_support::Tree};
 use std::collections::BTreeMap;
 fn reads()->PathReadLimits{PathReadLimits{max_page_reads:DEPTH+1,max_total_bytes:(DEPTH as u64+1)*MAX_PAGE_BYTES as u64}}
 fn limits()->ArchiveLimits{ArchiveLimits{max_object_bytes:1024*1024,max_receipt_payload:32768,max_roster_anchors:16,max_leaf_bytes:8192}}
 fn object(key:&str,bytes:&[u8])->ImmutableObjectRef{ImmutableObjectRef{provider:ObjectProvider::S3,scope_sha256:[1;32],object_key:key.into(),version_id:format!("v-{}",key.replace('/',"-")),size_bytes:bytes.len() as i64,content_sha256:sha(bytes)}}
 fn namespace()->super::super::transfer::ArchiveNamespace{super::super::transfer::ArchiveNamespace{provider:ObjectProvider::S3,scope_sha256:[1;32],key_prefix:"archive".into()}}
 fn transfer(highwater:u64)->ArchiveTransferState{ArchiveTransferState{cluster_incarnation:b"cluster".to_vec(),scope_id:crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec(),namespace:namespace(),highwater,active:crate::receipt_archive_model::transfer::ArchiveActiveTransfer::Idle}}
 fn key(sequence:u64,kind:super::super::transfer::SlotKind)->String{namespace().key(b"cluster",crate::root_directory_model::EXECUTION_OWNER_SCOPE,sequence,kind).unwrap()}
 fn leaf(op:&[u8],sequence:u64)->(ArchiveLeaf,Vec<u8>){
  let receipt=crate::execution_owner_model::fixture_bulk_capacity(op.to_vec(),[3;32],8,InstantValue{epoch_second:100,nano:0});
  let bytes=receipt.encode(limits().max_receipt_payload).unwrap();let leaf=ArchiveLeaf{scope_id:crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec(),operation_id:op.to_vec(),kind:ReceiptKind::ExecutionOwner,intent_sha256:[3;32],absolute_deadline:receipt.absolute_deadline().unwrap(),applied_revision:8,object:object(&key(sequence,super::super::transfer::SlotKind::Receipt),&bytes),offset:0,length:bytes.len() as u64,receipt_sha256:sha(&bytes)};(leaf,bytes)
 }
 #[derive(Default)]struct Fixture{pages:BTreeMap<String,(ImmutableObjectRef,Vec<u8>)>,reads:usize}
 impl OriginalIndexReader for Fixture{fn read_original(&mut self,object:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{self.reads+=1;let (exact,bytes)=self.pages.get(&object.object_key).ok_or(CodecError::Inconsistent)?;if exact!=object{return Err(CodecError::Inconsistent)}Ok(bytes.clone())}}
 fn insert(root:&ArchiveRoot,fixture:&mut Fixture,op:&[u8],i:usize)->ArchiveRoot{
  let (leaf,raw)=leaf(op,i as u64+1);let path=read_path(root,&transfer(i as u64),crate::root_directory_model::EXECUTION_OWNER_SCOPE,op,fixture,limits(),reads()).unwrap();assert!(path.leaf.is_none());
  let bytes=prepare_page(root,&path,&leaf,limits()).unwrap();let object=object(&key(i as u64+1,super::super::transfer::SlotKind::Index),&bytes);
  let candidate=verify_page_insert(root,&path,&leaf,&raw,object.clone(),&bytes,fixture_coverage(&leaf.object,&object,limits()),limits()).unwrap();
  fixture.pages.insert(object.object_key.clone(),(object,bytes));candidate.next
 }
 #[test]fn persistent_one_page_insert_and_exact_bounded_lookup(){
  let mut fixture=Fixture::default();let mut root=ArchiveRoot::empty(crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec()).unwrap();let mut tree=Tree::new(DOMAIN);
  for i in 0..16{let op=format!("op-{i}");root=insert(&root,&mut fixture,op.as_bytes(),i);
   let(leaf,_)=leaf(op.as_bytes(),i as u64+1);tree.set(operation_key(crate::root_directory_model::EXECUTION_OWNER_SCOPE,op.as_bytes()).unwrap(),Some(leaf.index_leaf(limits()).unwrap())).unwrap();assert_eq!(root.tree_sha256,tree.root());}
  assert_eq!(fixture.pages.len(),16);assert_eq!(root.count,16);fixture.reads=0;
  assert!(read_path(&root,&transfer(16),crate::root_directory_model::EXECUTION_OWNER_SCOPE,b"op-0",&mut fixture,limits(),PathReadLimits{max_page_reads:1,max_total_bytes:1}).is_err());assert_eq!(fixture.reads,0);
  for i in 0..16{let op=format!("op-{i}");fixture.reads=0;let path=read_path(&root,&transfer(16),crate::root_directory_model::EXECUTION_OWNER_SCOPE,op.as_bytes(),&mut fixture,limits(),reads()).unwrap();
   let canonical=path.encode(limits()).unwrap();let path=OriginalPath::decode(&canonical,limits()).unwrap();assert_eq!(path.encode(limits()).unwrap(),canonical);
   assert_eq!(path.leaf.as_ref().unwrap().operation_id,op.as_bytes());assert!(fixture.reads<=DEPTH+1);
   let p=path.proof().unwrap();assert!(matches!(lookup(&root,crate::root_directory_model::EXECUTION_OWNER_SCOPE,op.as_bytes(),ReceiptKind::ExecutionOwner,[3;32],Some(&p),limits()).unwrap(),LookupDecision::Historical(_)));}
  let absent=read_path(&root,&transfer(16),crate::root_directory_model::EXECUTION_OWNER_SCOPE,b"not-present",&mut fixture,limits(),reads()).unwrap();assert!(absent.leaf.is_none());
  assert_eq!(lookup(&root,crate::root_directory_model::EXECUTION_OWNER_SCOPE,b"not-present",ReceiptKind::ExecutionOwner,[3;32],Some(&absent.proof().unwrap()),limits()).unwrap(),LookupDecision::ProvenNonmembership);
 }
 #[test]fn full_reachable_retention_exact_multi_step_and_missing_original_denies(){
  use coverage::{CoverageBudget,CoverageCursor,CoverageStep,OriginalCoverageReader};
  struct Retained{fixture:Fixture,receipts:BTreeMap<String,Vec<u8>>,fail_receipt:bool,retention_calls:usize}
  impl OriginalIndexReader for Retained{fn read_original(&mut self,o:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{self.fixture.read_original(o)}}
  impl WitnessedArchiveReader for Retained{fn new_witness(&mut self,r:Hash,b:PathReadLimits)->Result<Box<dyn WitnessProofBuilder>,CodecError>{Ok(FixtureWitnessBuilder::new(r,b))}fn read_exact(&mut self,o:&ImmutableObjectRef,usage:OriginalReadUse,_:&dyn WitnessProofSource)->Result<Vec<u8>,CodecError>{if !matches!(usage,OriginalReadUse::Range{offset:0,length} if length==o.size_bytes as u64){return Err(CodecError::Inconsistent)}if let Some(v)=self.receipts.get(&o.object_key){if sha(v)!=o.content_sha256{return Err(CodecError::Checksum)}Ok(v.clone())}else{self.read_original(o)}}}
  impl OriginalCoverageReader for Retained{fn fixed_retention_witnessed(&mut self,o:&ImmutableObjectRef,required:InstantValue,_:&dyn WitnessProofSource)->Result<super::super::safety::FixedRetentionEvidence,CodecError>{
   self.retention_calls+=1;if self.fail_receipt&&o.object_key.ends_with("/receipt"){return Err(CodecError::Inconsistent)}
   let retained=if o.object_key==key(1,super::super::transfer::SlotKind::Index){InstantValue{epoch_second:400,nano:0}}else{InstantValue{epoch_second:500,nano:0}};
   super::super::safety::FixedRetentionEvidence::from_provider_observation(o,InstantValue{epoch_second:210,nano:0},required,retained,limits().max_object_bytes)
  }fn read_known_custody(&mut self,_:&super::super::captured_roster::CapturedArchiveScope,_:u64,_:super::super::transfer::SlotKind,_:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{Err(CodecError::Inconsistent)}fn fixed_retention_known_custody(&mut self,_:&super::super::captured_roster::CapturedArchiveScope,_:u64,_:super::super::transfer::SlotKind,_:&ImmutableObjectRef,_:InstantValue)->Result<super::super::safety::FixedRetentionEvidence,CodecError>{Err(CodecError::Inconsistent)}}
  let mut fixture=Fixture::default();let mut root=ArchiveRoot::empty(crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec()).unwrap();
  for i in 0..16{root=insert(&root,&mut fixture,format!("cover-{i}").as_bytes(),i);}
  assert_eq!(root.min_retained_through,Some(InstantValue{epoch_second:300,nano:0}));
  let receipts=(0..16).map(|i|{let(l,raw)=leaf(format!("cover-{i}").as_bytes(),i+1);(l.object.object_key,raw)}).collect();let mut reader=Retained{fixture,receipts,fail_receipt:false,retention_calls:0};let required=InstantValue{epoch_second:350,nano:0};let now=InstantValue{epoch_second:210,nano:0};
  let transfer=ArchiveTransferState{cluster_incarnation:b"cluster".to_vec(),scope_id:crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec(),namespace:namespace(),highwater:16,active:crate::receipt_archive_model::transfer::ArchiveActiveTransfer::Idle};
  let mut cursor=CoverageCursor::begin(&root,&transfer,required,limits()).unwrap();let budget=CoverageBudget{max_pages:DEPTH+1,max_page_bytes:(DEPTH as u64+1)*MAX_PAGE_BYTES as u64,max_retention_calls:4,max_logical_receipt_bytes:2*MAX_PAGE_BYTES as u64};let mut steps=0;
  loop{steps+=1;match cursor.step(&root,&transfer,&mut reader,now,limits(),budget,&mut||Ok(now)).unwrap(){CoverageStep::More{cursor:next,usage}=>{assert!(usage.pages_read<=DEPTH+1&&usage.retention_calls<=4);let checkpoint=next.checkpoint_bytes(&transfer,limits()).unwrap();let reference=object("archive/checkpoint",&checkpoint);cursor=CoverageCursor::restore_selected_checkpoint(&root,&transfer,&reference,&checkpoint,limits()).unwrap();},CoverageStep::Complete{coverage,usage}=>{assert!(usage.pages_read<=DEPTH+1&&usage.retention_calls<=4);assert_eq!(coverage.exact_count(),16);assert_eq!(coverage.minimum(),InstantValue{epoch_second:400,nano:0});assert_eq!(coverage.expected_root(),root.commitment(limits()).unwrap());let renewed=coverage.candidate_root(&root,&transfer,limits()).unwrap();assert_eq!(renewed.tree_sha256,root.tree_sha256);assert_eq!(renewed.version,root.version);assert_ne!(renewed.commitment(limits()).unwrap(),root.commitment(limits()).unwrap());break;}}}
  assert!(steps>=8);assert_eq!(reader.retention_calls,32);
  let mut changed=transfer.clone();changed.highwater+=1;let prior_reads=reader.fixture.reads;
  assert!(cursor.step(&root,&changed,&mut reader,now,limits(),budget,&mut||Ok(now)).is_err());assert_eq!(reader.fixture.reads,prior_reads);
  changed=transfer.clone();changed.namespace.scope_sha256=[2;32];assert!(CoverageCursor::begin(&root,&changed,required,limits()).is_err());
  let before_bad=reader.fixture.reads;assert!(read_path(&root,&changed,crate::root_directory_model::EXECUTION_OWNER_SCOPE,b"new",&mut reader,limits(),reads()).is_err());assert_eq!(reader.fixture.reads,before_bad);
  let selected_path=read_path(&root,&transfer,crate::root_directory_model::EXECUTION_OWNER_SCOPE,b"new",&mut reader,limits(),reads()).unwrap();selected_path.require_original_namespace(&transfer,limits()).unwrap();assert!(selected_path.require_original_namespace(&changed,limits()).is_err());

  let mut wrong=root.clone();wrong.min_retained_through=Some(InstantValue{epoch_second:301,nano:0});assert!(cursor.step(&wrong,&transfer,&mut reader,now,limits(),budget,&mut||Ok(now)).is_err());
  reader.fail_receipt=true;let cursor=CoverageCursor::begin(&root,&transfer,required,limits()).unwrap();assert!(cursor.step(&root,&transfer,&mut reader,now,limits(),budget,&mut||Ok(now)).is_err());
 }
 #[test]fn durable_coverage_one_page_cas_resume_and_exact_retention_renewal(){
  use coverage::{CoverageIdentity,CoverageProgress,CoveragePageEvidence,DurableCoverage};
  use super::super::{transfer::ProviderIdentity,transfer::{ArchiveAuthority,ArchiveActor},safety::{ArchiveSafetyBarrier,FixedRetentionEvidence}};
  use crate::{command_model::MetaScopeRoute,storage_model::PersistedLogId};
  let t=|epoch_second|InstantValue{epoch_second,nano:0};let id=|index|PersistedLogId{term:1,node_id:1,index};
  let mut fixture=Fixture::default();let mut root=ArchiveRoot::empty(crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec()).unwrap();
  let mut receipts=BTreeMap::new();
  for i in 0..16{let op=format!("durable-{i}");root=insert(&root,&mut fixture,op.as_bytes(),i);let(l,raw)=leaf(op.as_bytes(),i as u64+1);receipts.insert(l.object.object_key.clone(),(l.object,raw));}
  let transfer=transfer(16);let route=MetaScopeRoute{cluster_incarnation:b"cluster".to_vec(),group_id:b"group".to_vec(),scope_id:root.scope_id.clone(),owner_epoch:1,directory_revision:1,authority_epoch:1};
  let actor=ArchiveAuthority{actor:ArchiveActor{execution_id:"execution".into(),owner_id:"owner".into(),owner_incarnation:"inc".into(),fencing_token:1},credential_sha256:[7;32],scoped_role_sha256:[8;32]};
  let provider=ProviderIdentity{certificate_sha256:[9;32],enrollment_revision:1,enrollment_sha256:[10;32],process_sha256:[11;32]};
  let policy=[12;32];let identity=CoverageIdentity::new(route.clone(),&root,&transfer,policy,id(20),t(210),t(350),actor.clone(),provider.clone(),limits()).unwrap();
  let mut progress=CoverageProgress::begin(identity,&root,&transfer,limits()).unwrap();
  assert!(progress.complete(progress.commitment().unwrap(),&route,&root,&transfer,policy,&actor,&provider,id(20),id(21),t(220),limits()).is_err());
  // Walk the exact pending target via the common rooted parser in the same
  // order as production traversal; fixed one-entry checkpoint round trip.
  for i in 0..16u64{
   let assembled=progress.require_selected(&root,&transfer,id(20+i),limits()).unwrap();
   let target=assembled.next_object().unwrap();
   let page_bytes=fixture.pages.get(&target.object_key).unwrap().1.clone();
   let domain=ArchiveDomain{scope:&root.scope_id,limits:limits(),transfer:Some(&transfer)};
   let body=physical::verify_subtree_bytes(&domain,&assembled.next_node().unwrap(),Some(assembled.next_prefix().unwrap()),&page_bytes,MAX_PAGE_BYTES as u64).unwrap();
   let leaf=ArchiveLeaf::decode(body.body().unwrap(),limits()).unwrap();
   let raw=receipts.get(&leaf.object.object_key).unwrap().1.clone();
   let evidence=CoveragePageEvidence{page:page_bytes,receipt:raw,page_retention:FixedRetentionEvidence::from_provider_observation(&target,t(215),t(350),t(400),limits().max_object_bytes).unwrap(),receipt_retention:FixedRetentionEvidence::from_provider_observation(&leaf.object,t(216),t(350),t(410),limits().max_object_bytes).unwrap()};
   let digest=progress.commitment().unwrap();
   assert!(progress.advance([0;32],&route,&root,&transfer,policy,&actor,&provider,id(20+i),id(21+i),t(220),&evidence,limits()).is_err());
   let mut bad=evidence.clone();bad.receipt[0]^=1;assert!(progress.advance(digest,&route,&root,&transfer,policy,&actor,&provider,id(20+i),id(21+i),t(220),&bad,limits()).is_err());
   progress=progress.advance(digest,&route,&root,&transfer,policy,&actor,&provider,id(20+i),id(21+i),t(220),&evidence,limits()).unwrap();
   let barrier=ArchiveSafetyBarrier{scope_id:root.scope_id.clone(),epoch:0,verified:None,coverage:DurableCoverage{progress:Some(progress.clone()),completed:None,last_cancelled:None}};
   let raw=barrier.encode(21+i,limits().max_object_bytes).unwrap();let (_,restored)=ArchiveSafetyBarrier::decode(&raw,limits().max_object_bytes).unwrap();
   let Some(restored)=restored.coverage.progress else{panic!("progress lost")};assert_eq!(restored,progress);progress=restored;
   assert!(raw.len()<=super::super::safety::MAX_BARRIER_BYTES+56);
  }
  let mut complete=progress.complete(progress.commitment().unwrap(),&route,&root,&transfer,policy,&actor,&provider,id(36),id(37),t(220),limits()).unwrap();assert_eq!(complete.count,16);assert_eq!(complete.minimum,t(400));
  let renewed=complete.renew_idle_root(&root,&transfer,limits()).unwrap();assert_eq!(renewed.tree_sha256,root.tree_sha256);assert_eq!(renewed.version,root.version);assert_ne!(renewed.commitment(limits()).unwrap(),root.commitment(limits()).unwrap());
  assert!(complete.require_selected(&route,&root,&transfer,policy,id(37),t(350),t(220),limits()).is_err());
  assert_eq!(complete.require_selected(&route,&renewed,&transfer,policy,id(37),t(350),t(220),limits()).unwrap(),t(400));
  let mut changed=transfer.clone();changed.highwater+=1;assert!(complete.require_selected(&route,&renewed,&changed,policy,id(37),t(350),t(220),limits()).is_err());
  assert!(complete.require_selected(&route,&renewed,&transfer,policy,id(37),t(401),t(220),limits()).is_err());
  let later=CoverageIdentity::new(route.clone(),&renewed,&transfer,policy,id(38),t(221),t(450),actor.clone(),provider.clone(),limits()).unwrap();
  let progress=CoverageProgress::begin(later,&renewed,&transfer,limits()).unwrap();
  let mut barrier=ArchiveSafetyBarrier{scope_id:root.scope_id.clone(),epoch:0,verified:None,coverage:DurableCoverage{completed:Some(complete.clone()),progress:Some(progress.clone()),last_cancelled:None}};
  let encoded=barrier.encode(38,limits().max_object_bytes).unwrap();let(_,decoded)=ArchiveSafetyBarrier::decode(&encoded,limits().max_object_bytes).unwrap();assert_eq!(decoded,barrier);
  assert!(progress.complete(progress.commitment().unwrap(),&route,&renewed,&transfer,policy,&actor,&provider,id(38),id(39),t(222),limits()).is_err());
  assert_eq!(decoded.coverage.completed.as_ref().unwrap().require_selected(&route,&renewed,&transfer,policy,id(38),t(350),t(221),limits()).unwrap(),t(400));
  barrier.coverage.cancel_progress(progress.commitment().unwrap(),id(39),t(222)).unwrap();assert_eq!(barrier.coverage.completed,Some(complete));assert_eq!(barrier.coverage.last_cancelled.as_ref().unwrap().cancelled_at,id(39));

 }
 #[test]fn exact_version_retention_extension_never_reissues_unknown_and_reconciles_observed_state(){
  use coverage::{CoverageIdentity,CoverageProgress,CoveragePageEvidence,DurableCoverage,extension::{CoverageExtensionKind as K,ExtensionObservation as O}};
  use super::super::{transfer::ProviderIdentity,transfer::{ArchiveAuthority,ArchiveActor,RecoveryVerifiedEvidence},safety::{ArchiveSafetyBarrier,FixedRetentionEvidence}};
  use crate::{command_model::MetaScopeRoute,storage_model::PersistedLogId};
  let t=|epoch_second|InstantValue{epoch_second,nano:0};let id=|index|PersistedLogId{term:1,node_id:1,index};
  let mut fixture=Fixture::default();let empty=ArchiveRoot::empty(crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec()).unwrap();let root=insert(&empty,&mut fixture,b"extend",0);let transfer=transfer(1);
  let route=MetaScopeRoute{cluster_incarnation:b"cluster".to_vec(),group_id:b"group".to_vec(),scope_id:root.scope_id.clone(),owner_epoch:1,directory_revision:1,authority_epoch:1};
  let actor=ArchiveAuthority{actor:ArchiveActor{execution_id:"execution".into(),owner_id:"owner".into(),owner_incarnation:"inc".into(),fencing_token:1},credential_sha256:[7;32],scoped_role_sha256:[8;32]};
  let provider=ProviderIdentity{certificate_sha256:[9;32],enrollment_revision:1,enrollment_sha256:[10;32],process_sha256:[11;32]};
  let policy=[12;32];let identity=CoverageIdentity::new(route.clone(),&root,&transfer,policy,id(20),t(210),t(350),actor.clone(),provider.clone(),limits()).unwrap();
  let progress=CoverageProgress::begin(identity,&root,&transfer,limits()).unwrap();let page_ref=root.index.as_ref().unwrap().object.clone();let page_bytes=fixture.pages.get(&page_ref.object_key).unwrap().1.clone();let(leaf,receipt)=leaf(b"extend",1);
  let proof=|o:&ImmutableObjectRef,observed,required,retained|FixedRetentionEvidence::from_provider_observation(o,t(observed),t(required),t(retained),limits().max_object_bytes).unwrap();
  let before=CoveragePageEvidence{page:page_bytes.clone(),receipt:receipt.clone(),page_retention:proof(&page_ref,211,220,300),receipt_retention:proof(&leaf.object,211,220,300)};
  let prepared=progress.prepare_extension(progress.commitment().unwrap(),&route,&root,&transfer,policy,&actor,&provider,id(20),id(21),t(211),&before,limits()).unwrap();assert!(prepared.can_cancel_at(t(211)));
  assert!(prepared.advance(prepared.commitment().unwrap(),&route,&root,&transfer,policy,&actor,&provider,id(21),id(22),t(212),&before,limits()).is_err());
  let p=prepared.start_extension(prepared.commitment().unwrap(),&route,&root,&transfer,policy,&actor,&provider,id(21),id(22),t(212),K::Page,t(250),limits()).unwrap();assert!(!p.can_cancel_at(t(212)));
  assert!(p.start_extension(p.commitment().unwrap(),&route,&root,&transfer,policy,&actor,&provider,id(22),id(23),t(213),K::Page,t(250),limits()).is_err());
  let page_claim=p.extension_claim(K::Page,&provider).unwrap();assert!(p.can_cancel_at(t(250)));assert!(p.admit_extension(p.commitment().unwrap(),&route,&root,&transfer,policy,&actor,&provider,id(22),id(23),t(250),K::Page,id(22),page_claim,limits()).is_err());assert!(p.admit_extension(p.commitment().unwrap(),&route,&root,&transfer,policy,&actor,&provider,id(22),id(23),t(213),K::Page,id(22),[20;32],limits()).is_err());let p=p.admit_extension(p.commitment().unwrap(),&route,&root,&transfer,policy,&actor,&provider,id(22),id(23),t(213),K::Page,id(22),page_claim,limits()).unwrap();assert!(!p.can_cancel_at(t(250)));
  assert!(p.admit_extension(p.commitment().unwrap(),&route,&root,&transfer,policy,&actor,&provider,id(23),id(24),t(214),K::Page,id(22),page_claim,limits()).is_err());
  let p=p.start_extension(p.commitment().unwrap(),&route,&root,&transfer,policy,&actor,&provider,id(23),id(24),t(214),K::Receipt,t(250),limits()).unwrap();
  let receipt_claim=p.extension_claim(K::Receipt,&provider).unwrap();assert!(p.admit_extension(p.commitment().unwrap(),&route,&root,&transfer,policy,&actor,&provider,id(24),id(25),t(215),K::Receipt,id(24),page_claim,limits()).is_err());let p=p.admit_extension(p.commitment().unwrap(),&route,&root,&transfer,policy,&actor,&provider,id(24),id(25),t(215),K::Receipt,id(24),receipt_claim,limits()).unwrap();
  let final_page=proof(&page_ref,216,350,400);let final_receipt=proof(&leaf.object,260,350,410);
  let witnessed=|o:&ImmutableObjectRef,e:FixedRetentionEvidence|RecoveryVerifiedEvidence{original:o.clone(),observed_sha256:o.content_sha256,retention:e};
  let p=p.observe_extension(p.commitment().unwrap(),&route,&root,&transfer,policy,&actor,&provider,id(25),id(26),t(216),K::Page,page_claim,O::OriginalAckReadback,witnessed(&page_ref,final_page.clone()),limits()).unwrap();
  // A valid checksummed envelope cannot invent a late direct original ACK.
  let before_bad=ArchiveSafetyBarrier{scope_id:root.scope_id.clone(),epoch:0,verified:None,coverage:DurableCoverage{progress:Some(p.clone()),completed:None,last_cancelled:None}};
  let valid=before_bad.encode(26,limits().max_object_bytes).unwrap();let(revision,feature,raw)=crate::storage_model::decode(crate::storage_model::Kind::ArchiveSafetyBarrier,&valid,super::super::retention::FEATURE_ARCHIVE,super::super::safety::MAX_BARRIER_BYTES).unwrap();
  let mut raw=raw.to_vec();let mut exact=Vec::new();final_page.append(&mut exact).unwrap();let pos=raw.windows(exact.len()).position(|w|w==exact).unwrap();raw[pos+32..pos+40].copy_from_slice(&250i64.to_be_bytes());
  let malformed=crate::storage_model::encode(crate::storage_model::Kind::ArchiveSafetyBarrier,revision,feature,&raw,super::super::safety::MAX_BARRIER_BYTES).unwrap();
  assert!(ArchiveSafetyBarrier::decode(&malformed,limits().max_object_bytes).is_err());

  let mut foreign=leaf.object.clone();foreign.version_id="foreign".into();assert!(p.observe_extension(p.commitment().unwrap(),&route,&root,&transfer,policy,&actor,&provider,id(26),id(27),t(260),K::Receipt,receipt_claim,O::ReconciledReadOnly,witnessed(&foreign,proof(&foreign,260,350,410)),limits()).is_err());
  assert!(p.observe_extension(p.commitment().unwrap(),&route,&root,&transfer,policy,&actor,&provider,id(26),id(27),t(260),K::Receipt,receipt_claim,O::OriginalAckReadback,witnessed(&leaf.object,final_receipt.clone()),limits()).is_err());
  let p=p.observe_extension(p.commitment().unwrap(),&route,&root,&transfer,policy,&actor,&provider,id(26),id(27),t(260),K::Receipt,receipt_claim,O::ReconciledReadOnly,witnessed(&leaf.object,final_receipt.clone()),limits()).unwrap();assert!(p.can_cancel_at(t(260)));
  let barrier=ArchiveSafetyBarrier{scope_id:root.scope_id.clone(),epoch:0,verified:None,coverage:DurableCoverage{progress:Some(p.clone()),completed:None,last_cancelled:None}};let bytes=barrier.encode(27,limits().max_object_bytes).unwrap();assert_eq!(ArchiveSafetyBarrier::decode(&bytes,limits().max_object_bytes).unwrap().1,barrier);
  let after=CoveragePageEvidence{page:page_bytes,receipt,page_retention:final_page,receipt_retention:final_receipt};
  let p=p.advance(p.commitment().unwrap(),&route,&root,&transfer,policy,&actor,&provider,id(27),id(28),t(261),&after,limits()).unwrap();assert!(p.extension.is_none());
  let complete=p.complete(p.commitment().unwrap(),&route,&root,&transfer,policy,&actor,&provider,id(28),id(29),t(261),limits()).unwrap();assert_eq!(complete.minimum,t(400));assert_eq!(complete.count,1);
 }
 #[test]fn captured_page_witness_produces_only_exact_typed_child_or_receipt_edges(){
  let mut fixture=Fixture::default();let mut root=ArchiveRoot::empty(crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec()).unwrap();for i in 0..8{root=insert(&root,&mut fixture,format!("proof-{i}").as_bytes(),i);}
  let transfer=transfer(8);let node=node(&root).unwrap();let raw=fixture.read_original(&node.object).unwrap();let bounds=PathReadLimits{max_page_reads:DEPTH+1,max_total_bytes:2*1024*1024};let direct=OriginalReadWitness{root_commitment:root.commitment(limits()).unwrap(),ancestors:vec![]};
  let edges=direct.discover_edges(&root,&transfer,&node.object,&raw,limits(),bounds).unwrap();assert!(edges.iter().any(|e|e.next==ReadNext::Receipt));
  for edge in edges{let proof=OriginalReadWitness{root_commitment:direct.root_commitment,ancestors:vec![ReadAncestor{bytes:raw.clone(),next:edge.next.clone()}]};proof.require_target(&root,&transfer,&edge.object,OriginalReadUse::Range{offset:edge.offset,length:edge.length},limits(),bounds).unwrap();let mut wrong=edge.object.clone();wrong.version_id="different".into();assert!(proof.require_target(&root,&transfer,&wrong,OriginalReadUse::FixedRetention,limits(),bounds).is_err());}
  // A current receipt-index path purpose is narrower than a general
  // captured witness: exact reachable page along the selected operation
  // key only, no receipt bytes, partial range or retention stat.
  let direct_source=FixtureWitnessSource(direct.encode(bounds).unwrap());
  let root_usage=OriginalReadUse::Range{offset:0,length:node.object.size_bytes as u64};
  OriginalReadWitness::require_index_operation_source(&direct_source,&root,&transfer,b"new", &node.object,root_usage,limits(),bounds).unwrap();
  assert!(OriginalReadWitness::require_index_operation_source(&direct_source,&root,&transfer,b"new",&node.object,OriginalReadUse::FixedRetention,limits(),bounds).is_err());
  assert!(OriginalReadWitness::require_index_operation_source(&direct_source,&root,&transfer,b"new",&node.object,OriginalReadUse::Range{offset:0,length:1},limits(),bounds).is_err());
  let mut sibling_checked=false;
  let domain=ArchiveDomain{scope:&root.scope_id,limits:limits(),transfer:Some(&transfer)};
  for edge in direct.discover_edges(&root,&transfer,&node.object,&raw,limits(),bounds).unwrap(){
   let proof=OriginalReadWitness{root_commitment:direct.root_commitment,ancestors:vec![ReadAncestor{bytes:raw.clone(),next:edge.next.clone()}]};
   let source=FixtureWitnessSource(proof.encode(bounds).unwrap());
   let usage=OriginalReadUse::Range{offset:edge.offset,length:edge.length};
   match OriginalReadWitness::follow(&domain,&node,[0;32],&raw,edge.next,bounds.max_total_bytes).unwrap(){
    ResolvedArchiveRead::Receipt(leaf)=>{
     assert!(OriginalReadWitness::require_index_operation_source(&source,&root,&transfer,b"new",&edge.object,usage,limits(),bounds).is_err());
     OriginalReadWitness::require_receipt_admission_source(&source,&root,&transfer,&leaf.operation_id,leaf.kind,leaf.intent_sha256,&edge.object,usage,limits(),bounds).unwrap();
     assert!(OriginalReadWitness::require_receipt_admission_source(&source,&root,&transfer,b"foreign",leaf.kind,leaf.intent_sha256,&edge.object,usage,limits(),bounds).is_err());
     assert!(OriginalReadWitness::require_receipt_admission_source(&source,&root,&transfer,&leaf.operation_id,leaf.kind,[99;32],&edge.object,usage,limits(),bounds).is_err());
     assert!(OriginalReadWitness::require_receipt_admission_source(&source,&root,&transfer,&leaf.operation_id,leaf.kind,leaf.intent_sha256,&edge.object,OriginalReadUse::FixedRetention,limits(),bounds).is_err());
     OriginalReadWitness::require_historical_receipt_source(&source,&root,&transfer,&leaf.operation_id,leaf.kind,&edge.object,usage,limits(),bounds).unwrap();
     assert!(OriginalReadWitness::require_historical_receipt_source(&source,&root,&transfer,b"foreign",leaf.kind,&edge.object,usage,limits(),bounds).is_err());
     assert!(OriginalReadWitness::require_historical_receipt_source(&source,&root,&transfer,&leaf.operation_id,leaf.kind,&edge.object,OriginalReadUse::FixedRetention,limits(),bounds).is_err());
    },
    ResolvedArchiveRead::Page(child,prefix)=>{
     let bits=DEPTH-usize::from(child.height);let matches=|op:&[u8]|{let key=operation_key(&root.scope_id,op).unwrap().path();(0..bits).all(|i|prefix[i/8]&(0x80>>(i%8))==key[i/8]&(0x80>>(i%8)))};
     let operations=(0..8).map(|i|format!("proof-{i}")).collect::<Vec<_>>();
     let good=operations.iter().find(|op|matches(op.as_bytes())).unwrap();
     let bad=operations.iter().find(|op|!matches(op.as_bytes())).unwrap();
     OriginalReadWitness::require_index_operation_source(&source,&root,&transfer,good.as_bytes(),&edge.object,usage,limits(),bounds).unwrap();
     assert!(OriginalReadWitness::require_index_operation_source(&source,&root,&transfer,bad.as_bytes(),&edge.object,usage,limits(),bounds).is_err());
     OriginalReadWitness::require_receipt_admission_source(&source,&root,&transfer,good.as_bytes(),ReceiptKind::ExecutionOwner,[3;32],&edge.object,usage,limits(),bounds).unwrap();
     assert!(OriginalReadWitness::require_receipt_admission_source(&source,&root,&transfer,bad.as_bytes(),ReceiptKind::ExecutionOwner,[3;32],&edge.object,usage,limits(),bounds).is_err());
     sibling_checked=true;
    },
   }
  }
  assert!(sibling_checked);
  // Stream the same canonical physical proof over tiny fragments; never
  // request/materialize the complete ancestor stream.
  struct Fragments{bytes:std::io::Cursor<Vec<u8>>,max_request:usize}
  impl std::io::Read for Fragments{fn read(&mut self,out:&mut[u8])->std::io::Result<usize>{self.max_request=self.max_request.max(out.len());let n=out.len().min(7);std::io::Read::read(&mut self.bytes,&mut out[..n])}}
  let edge=direct.discover_edges(&root,&transfer,&node.object,&raw,limits(),bounds).unwrap().into_iter().find(|e|e.next==ReadNext::Receipt).unwrap();
  let proof=OriginalReadWitness{root_commitment:direct.root_commitment,ancestors:vec![ReadAncestor{bytes:raw.clone(),next:edge.next}]};let canonical=proof.encode(bounds).unwrap();let expected=sha(&canonical);let usage=OriginalReadUse::Range{offset:edge.offset,length:edge.length};
  let mut stream=Fragments{bytes:std::io::Cursor::new(canonical.clone()),max_request:0};OriginalReadWitness::require_target_stream(&mut stream,canonical.len()as u64,expected,&root,&transfer,&edge.object,usage,limits(),bounds).unwrap();assert!(stream.max_request<=MAX_PAGE_BYTES);
  let mut trailing=canonical.clone();trailing.push(0);assert!(OriginalReadWitness::require_target_stream(&mut trailing.as_slice(),canonical.len()as u64,expected,&root,&transfer,&edge.object,usage,limits(),bounds).is_err());
  assert!(OriginalReadWitness::require_target_stream(&mut &canonical[..canonical.len()-1],canonical.len() as u64,expected,&root,&transfer,&edge.object,usage,limits(),bounds).is_err());
  let mut altered=canonical.clone();altered[38]^=1;assert!(OriginalReadWitness::require_target_stream(&mut altered.as_slice(),altered.len()as u64,sha(&altered),&root,&transfer,&edge.object,usage,limits(),bounds).is_err());
  assert!(OriginalReadWitness::require_target_stream(&mut canonical.as_slice(),canonical.len()as u64,[99;32],&root,&transfer,&edge.object,usage,limits(),bounds).is_err());
  let mut corrupt=raw;corrupt[0]^=1;assert!(direct.discover_edges(&root,&transfer,&node.object,&corrupt,limits(),bounds).is_err());
 }

 #[test]fn witnessed_actual_multi_page_hot_miss_receipt_range_and_fail_closed(){
  struct Provider<'a>{root:&'a ArchiveRoot,transfer:&'a ArchiveTransferState,objects:&'a BTreeMap<String,(ImmutableObjectRef,Vec<u8>)>,pages:usize,receipts:usize,corrupt_receipt:bool,deny:bool}
  impl WitnessedArchiveReader for Provider<'_>{
   fn new_witness(&mut self,r:Hash,b:PathReadLimits)->Result<Box<dyn WitnessProofBuilder>,CodecError>{Ok(FixtureWitnessBuilder::new(r,b))}
   fn read_exact(&mut self,object:&ImmutableObjectRef,usage:OriginalReadUse,witness:&dyn WitnessProofSource)->Result<Vec<u8>,CodecError>{
    if self.deny{return Err(CodecError::Inconsistent)}
    OriginalReadWitness::require_source(witness,self.root,self.transfer,object,usage,limits(),reads())?;
    let OriginalReadUse::Range{offset,length}=usage else{return Err(CodecError::Inconsistent)};
    let(exact,bytes)=self.objects.get(&object.object_key).ok_or(CodecError::Inconsistent)?;
    if exact!=object||sha(bytes)!=object.content_sha256{return Err(CodecError::Checksum)}
    let start=usize::try_from(offset).map_err(|_|CodecError::Bounds)?;let end=start.checked_add(usize::try_from(length).map_err(|_|CodecError::Bounds)?).ok_or(CodecError::Bounds)?;
    let mut out=bytes.get(start..end).ok_or(CodecError::Bounds)?.to_vec();
    if object.object_key.ends_with("/receipt"){self.receipts+=1;if self.corrupt_receipt{out[0]^=1;}}else{self.pages+=1;}
    Ok(out)
   }
  }
  let scope=crate::root_directory_model::EXECUTION_OWNER_SCOPE;let mut fixture=Fixture::default();let mut root=ArchiveRoot::empty(scope.to_vec()).unwrap();
  let zero=transfer(0);let mut nothing=Provider{root:&root,transfer:&zero,objects:&fixture.pages,pages:0,receipts:0,corrupt_receipt:false,deny:true};
  let proof=read_admission_evidence(&root,&zero,scope,b"empty",ReceiptKind::ExecutionOwner,[3;32],&mut nothing,limits(),reads()).unwrap();
  assert_eq!(retention::resolve_admission(&root,scope,b"empty",ReceiptKind::ExecutionOwner,[3;32],None,Some(&proof.decode_for_policy(limits()).unwrap()),limits()).unwrap(),retention::AdmissionDecision::ProvenNewOperation);
  for i in 0..16usize{
   let op=format!("witness-{i}");
   let(mut leaf,raw)=leaf(op.as_bytes(),i as u64+1);
   let mut chunk=b"immutable prefix".to_vec();leaf.offset=chunk.len()as u64;chunk.extend(&raw);chunk.extend(b"immutable suffix");
   leaf.object=object(&key(i as u64+1,super::super::transfer::SlotKind::Receipt),&chunk);
   let path=read_path(&root,&transfer(i as u64),scope,op.as_bytes(),&mut fixture,limits(),reads()).unwrap();
   let page=prepare_page(&root,&path,&leaf,limits()).unwrap();let index=object(&key(i as u64+1,super::super::transfer::SlotKind::Index),&page);
   root=verify_page_insert(&root,&path,&leaf,&raw,index.clone(),&page,fixture_coverage(&leaf.object,&index,limits()),limits()).unwrap().next;
   fixture.pages.insert(index.object_key.clone(),(index,page));fixture.pages.insert(leaf.object.object_key.clone(),(leaf.object,chunk));
  }
  let t=transfer(16);let mut p=Provider{root:&root,transfer:&t,objects:&fixture.pages,pages:0,receipts:0,corrupt_receipt:false,deny:false};
  let e=read_admission_evidence(&root,&t,scope,b"witness-0",ReceiptKind::ExecutionOwner,[3;32],&mut p,limits(),reads()).unwrap();
  assert!(p.pages>1);assert_eq!(p.receipts,1);
  let decision=retention::resolve_admission(&root,scope,b"witness-0",ReceiptKind::ExecutionOwner,[3;32],None,Some(&e.decode_for_policy(limits()).unwrap()),limits()).unwrap();
  assert!(matches!(decision,retention::AdmissionDecision::ExactReplay(r) if r.operation_id().unwrap()==b"witness-0"));
  let e=read_admission_evidence(&root,&t,scope,b"witness-0",ReceiptKind::ExecutionOwner,[4;32],&mut p,limits(),reads()).unwrap();
  assert_eq!(p.receipts,1);assert_eq!(retention::resolve_admission(&root,scope,b"witness-0",ReceiptKind::ExecutionOwner,[4;32],None,Some(&e.decode_for_policy(limits()).unwrap()),limits()).unwrap(),retention::AdmissionDecision::Conflict);
  let e=read_admission_evidence(&root,&t,scope,b"new-operation",ReceiptKind::ExecutionOwner,[3;32],&mut p,limits(),reads()).unwrap();
  assert_eq!(retention::resolve_admission(&root,scope,b"new-operation",ReceiptKind::ExecutionOwner,[3;32],None,Some(&e.decode_for_policy(limits()).unwrap()),limits()).unwrap(),retention::AdmissionDecision::ProvenNewOperation);assert_eq!(p.receipts,1);
  assert!(read_original_path(&root,&t,scope,b"new-operation",&mut p,limits(),reads()).unwrap().leaf.is_none());
  let count=p.pages;assert!(read_admission_evidence(&root,&t,scope,b"witness-0",ReceiptKind::ExecutionOwner,[3;32],&mut p,limits(),PathReadLimits{max_page_reads:1,max_total_bytes:1}).is_err());assert_eq!(p.pages,count);
  p.corrupt_receipt=true;assert!(read_admission_evidence(&root,&t,scope,b"witness-0",ReceiptKind::ExecutionOwner,[3;32],&mut p,limits(),reads()).is_err());
  p.deny=true;assert!(read_admission_evidence(&root,&t,scope,b"new-operation",ReceiptKind::ExecutionOwner,[3;32],&mut p,limits(),reads()).is_err());
  drop(p);let removed=fixture.pages.remove(&key(1,super::super::transfer::SlotKind::Receipt)).unwrap();
  let mut p=Provider{root:&root,transfer:&t,objects:&fixture.pages,pages:0,receipts:0,corrupt_receipt:false,deny:false};
  assert!(read_admission_evidence(&root,&t,scope,b"witness-0",ReceiptKind::ExecutionOwner,[3;32],&mut p,limits(),reads()).is_err());drop(p);
  fixture.pages.insert(removed.0.object_key.clone(),removed);
  let mut historical_provider=Provider{root:&root,transfer:&t,objects:&fixture.pages,pages:0,receipts:0,corrupt_receipt:false,deny:false};
  let historical=read_historical_admission_evidence(&root,&t,scope,b"witness-0",ReceiptKind::ExecutionOwner,&mut historical_provider,limits(),reads()).unwrap();
  assert_eq!(historical_provider.receipts,1);
  let historical_proof=historical.decode_for_policy(limits()).unwrap();
  assert!(matches!(retention::resolve_historical_admission(&root,scope,b"witness-0",ReceiptKind::ExecutionOwner,Some(&historical_proof),limits()).unwrap(),retention::AdmissionDecision::ExactReplay(r) if r.operation_id().unwrap()==b"witness-0"));
  assert_eq!(retention::resolve_admission(&root,scope,b"witness-0",ReceiptKind::ExecutionOwner,[4;32],None,Some(&historical_proof),limits()).unwrap(),retention::AdmissionDecision::Conflict);
  let missing=read_historical_admission_evidence(&root,&t,scope,b"new-operation",ReceiptKind::ExecutionOwner,&mut historical_provider,limits(),reads()).unwrap();
  assert_eq!(retention::resolve_historical_admission(&root,scope,b"new-operation",ReceiptKind::ExecutionOwner,Some(&missing.decode_for_policy(limits()).unwrap()),limits()).unwrap(),retention::AdmissionDecision::NotAdmittedUnavailable);
  let mut stale=root.clone();stale.min_retained_through=Some(InstantValue{epoch_second:301,nano:0});
  assert_eq!(retention::resolve_historical_admission(&stale,scope,b"witness-0",ReceiptKind::ExecutionOwner,Some(&historical_proof),limits()).unwrap(),retention::AdmissionDecision::NotAdmittedUnavailable);
  let mut stale_provider=Provider{root:&stale,transfer:&t,objects:&fixture.pages,pages:0,receipts:0,corrupt_receipt:false,deny:false};
  assert!(read_historical_admission_evidence(&root,&t,scope,b"witness-0",ReceiptKind::ExecutionOwner,&mut stale_provider,limits(),reads()).is_err());assert_eq!(stale_provider.pages,0);
 }
 #[test]fn missing_corrupt_old_page_and_stale_evidence_never_admit(){
  let mut fixture=Fixture::default();let empty=ArchiveRoot::empty(crate::root_directory_model::EXECUTION_OWNER_SCOPE.to_vec()).unwrap();let stale=read_path(&empty,&transfer(0),crate::root_directory_model::EXECUTION_OWNER_SCOPE,b"new",&mut fixture,limits(),reads()).unwrap();
  let first=insert(&empty,&mut fixture,b"first",0);let second=insert(&first,&mut fixture,b"second",1);
  let (new,raw)=leaf(b"new",3);assert!(prepare_page(&second,&stale,&new,limits()).is_err());
  let path=read_path(&second,&transfer(2),crate::root_directory_model::EXECUTION_OWNER_SCOPE,b"new",&mut fixture,limits(),reads()).unwrap();let page=prepare_page(&second,&path,&new,limits()).unwrap();let mut wrong=object("archive/new",&page);wrong.content_sha256[0]^=1;
  assert!(verify_page_insert(&second,&path,&new,&raw,wrong.clone(),&page,fixture_coverage(&new.object,&wrong,limits()),limits()).is_err());
  let old=fixture.pages.remove(&key(1,super::super::transfer::SlotKind::Index)).unwrap();assert!(read_path(&second,&transfer(2),crate::root_directory_model::EXECUTION_OWNER_SCOPE,b"first",&mut fixture,limits(),reads()).is_err());
  fixture.pages.insert(key(1,super::super::transfer::SlotKind::Index),old); // exact fixture key only
  let root_object=&second.index.as_ref().unwrap().object;fixture.pages.get_mut(&root_object.object_key).unwrap().1[0]^=1;
  assert!(read_path(&second,&transfer(2),crate::root_directory_model::EXECUTION_OWNER_SCOPE,b"second",&mut fixture,limits(),reads()).is_err());
 }
}

#[path="archive_coverage.rs"]
pub mod coverage;

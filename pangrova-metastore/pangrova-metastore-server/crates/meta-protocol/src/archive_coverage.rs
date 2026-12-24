//! Bounded external reachable archive compliance-retention traversal. One
//! exact selected root; cursor stacks disjoint binary subtrees, never scans
//! historical insert log or stores individual leaves in Meta. Actual original
//! provider retention/immutable bytes must be verified for every reachable
//! page and receipt object. Interrupted scans yield only progress, not coverage.
use super::*;
use crate::authenticated_index::sibling_prefix;
use super::super::safety::FixedRetentionEvidence;

pub trait OriginalCoverageReader:WitnessedArchiveReader{
 /// The original authorized provider actor must use exact immutable revision
 /// fixed COMPLIANCE API, with actual I/O budget and current role check.
 fn fixed_retention_witnessed(&mut self,object:&ImmutableObjectRef,required:InstantValue,witness:&dyn WitnessProofSource)->Result<FixedRetentionEvidence,CodecError>;
 fn read_known_custody(&mut self,scope:&super::super::captured_roster::CapturedArchiveScope,sequence:u64,kind:super::super::transfer::SlotKind,object:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>;
 fn fixed_retention_known_custody(&mut self,scope:&super::super::captured_roster::CapturedArchiveScope,sequence:u64,kind:super::super::transfer::SlotKind,object:&ImmutableObjectRef,required:InstantValue)->Result<FixedRetentionEvidence,CodecError>;
}
#[derive(Clone,Debug,Eq,PartialEq)]struct Pending{node:NodeRef,prefix:Hash}
#[derive(Clone,Debug)]pub struct CoverageCursor{
 root_commitment:Hash,transfer_commitment:Hash,scope:Vec<u8>,expected_count:u64,required:InstantValue,
 pending:Vec<Pending>,seen:u64,minimum:Option<InstantValue>,captured_custody:bool,
}
#[derive(Clone,Copy,Debug)]pub struct CoverageBudget{pub max_pages:usize,pub max_page_bytes:u64,pub max_retention_calls:usize,pub max_logical_receipt_bytes:u64}
#[derive(Clone,Copy,Debug,Default)]pub struct CoverageUsage{pub pages_read:usize,pub page_bytes:u64,pub retention_calls:usize,pub logical_receipt_bytes:u64}
#[derive(Clone,Debug)]pub struct VerifiedCoverage{expected_root:Hash,expected_transfer:Hash,exact_count:u64,minimum:InstantValue,required:InstantValue}
impl VerifiedCoverage{
 pub fn expected_root(&self)->Hash{self.expected_root}
 pub fn exact_count(&self)->u64{self.exact_count}
 pub fn minimum(&self)->InstantValue{self.minimum}
 /// Coverage renewal does not change logical root/version/count or index
 /// object. It changes the exact current root commitment, invalidating old
 /// admission evidence. The one original actor must commit this CAS with
 /// the actual verified retention/hold/backup barrier; no separate pointer.
 pub fn candidate_root(&self,current:&ArchiveRoot,transfer:&ArchiveTransferState,limits:ArchiveLimits)->Result<ArchiveRoot,CodecError>{
  if coverage_transfer(current,transfer,limits,false)?!=self.expected_transfer||current.commitment(limits)?!=self.expected_root||current.count!=self.exact_count||current.count==0||self.minimum<self.required||current.min_retained_through.is_none_or(|prior|self.minimum<prior){return Err(CodecError::Inconsistent)}
  let mut next=current.clone();next.min_retained_through=Some(self.minimum);next.commitment(limits)?;Ok(next)
 }
}
#[derive(Clone,Debug)]pub enum CoverageStep{More{cursor:CoverageCursor,usage:CoverageUsage},Complete{coverage:VerifiedCoverage,usage:CoverageUsage}}
// Exact stable selected transfer state (not a lease or caller authority).
// Coverage cannot be carried across a new/UNKNOWN transfer, a provider route
// change, highwater change or a changed original scope.
fn coverage_transfer(root:&ArchiveRoot,transfer:&ArchiveTransferState,limits:ArchiveLimits,captured_custody:bool)->Result<Hash,CodecError>{
 let valid=if captured_custody{use super::super::transfer::SlotPhase;transfer.active.receipt().is_some_and(|a|a.root_commitment==root.commitment(limits).unwrap_or([0;32])&&!matches!(a.receipt.phase,SlotPhase::Started(_))&&a.index.as_ref().is_none_or(|s|!matches!(s.phase,SlotPhase::Started(_))))}else{transfer.active.is_idle()};
 if !valid||transfer.scope_id!=root.scope_id||transfer.prior_committed_sequence()?<root.count{return Err(CodecError::Inconsistent)}
 if let Some(index)=&root.index{transfer.namespace.require_index_ref(&transfer.cluster_incarnation,&transfer.scope_id,transfer.prior_committed_sequence()?,&index.object,limits.max_object_bytes)?;}
 Ok(sha(&transfer.encode(0,limits.max_object_bytes)?))
}
impl CoverageCursor{
 pub fn begin(root:&ArchiveRoot,transfer:&ArchiveTransferState,required:InstantValue,limits:ArchiveLimits)->Result<Self,CodecError>{
  Self::begin_inner(root,transfer,required,limits,false)
 }
 pub fn begin_captured(scope:&super::super::captured_roster::CapturedArchiveScope,required:InstantValue)->Result<Self,CodecError>{let active=scope.mode==super::super::captured_roster::CapturedArchiveMode::KnownReceiptCustody;if active{scope.known_custody_objects()?;}Self::begin_inner(&scope.root,&scope.transfer,required,scope.limits,active)}
 fn begin_inner(root:&ArchiveRoot,transfer:&ArchiveTransferState,required:InstantValue,limits:ArchiveLimits,captured_custody:bool)->Result<Self,CodecError>{
  required.validate()?;let root_commitment=root.commitment(limits)?;let transfer_commitment=coverage_transfer(root,transfer,limits,captured_custody)?;
  let pending=match &root.index{None=>Vec::new(),Some(index)=>vec![Pending{node:NodeRef{object:index.object.clone(),height:DEPTH as u16,tree_sha256:root.tree_sha256},prefix:[0;32]}]};
  if root.count==0{return Err(CodecError::Inconsistent)} // explicit empty root needs no external coverage renewal
  Ok(Self{root_commitment,transfer_commitment,scope:root.scope_id.clone(),expected_count:root.count,required,pending,seen:0,minimum:None,captured_custody})
 }
 /// Canonical bounded external checkpoint bytes. Current Meta may persist
 /// one immutable exact checkpoint object reference, not one row per leaf.
 /// Restoration requires the original actor's exact *selected* durable
 /// checkpoint reference and independently verified immutable object bytes.
 pub fn checkpoint_bytes(&self,transfer:&ArchiveTransferState,limits:ArchiveLimits)->Result<Vec<u8>,CodecError>{
  if self.captured_custody||!transfer.active.is_idle()||transfer.scope_id!=self.scope||sha(&transfer.encode(0,limits.max_object_bytes)?)!=self.transfer_commitment{return Err(CodecError::Inconsistent)}
  // The DFS stack contains one pending sibling at each distinct remaining
  // height; its canonical prefixes are pairwise disjoint and lower stack
  // entries precede smaller subtrees. A malformed cursor cannot overlap or
  // claim arbitrary exhausted coverage merely because bytes checksum.
  if self.pending.windows(2).any(|w|w[0].node.height<=w[1].node.height)
    ||self.pending.iter().enumerate().any(|(i,a)|self.pending[i+1..].iter().any(|b|{
     let common=DEPTH-usize::from(a.node.height.max(b.node.height));
     (0..common).all(|n|(a.prefix[n/8]&(0x80>>(n%8)))==(b.prefix[n/8]&(0x80>>(n%8))))
    }))||self.seen.checked_add(self.pending.len() as u64).is_none_or(|n|n>self.expected_count)
    ||(self.pending.is_empty()!=(self.seen==self.expected_count)){return Err(CodecError::Inconsistent)}
  if self.pending.len()>DEPTH+1||self.seen>self.expected_count||self.expected_count==0||self.required.validate().is_err()||((self.seen==0)!=self.minimum.is_none()){return Err(CodecError::Inconsistent)}
  let mut p=b"PANGROVA-ARCHIVE-COVERAGE-CHECKPOINT-V1\0".to_vec();p.extend(self.root_commitment);p.extend(self.transfer_commitment);framed(&mut p,&self.scope)?;p.extend(self.expected_count.to_be_bytes());self.required.append(&mut p);p.extend(self.seen.to_be_bytes());
  match self.minimum{None=>p.push(0),Some(t)=>{t.validate()?;if t<self.required{return Err(CodecError::Inconsistent)}p.push(1);t.append(&mut p);}}
  p.extend(u16::try_from(self.pending.len()).map_err(|_|CodecError::Bounds)?.to_be_bytes());for pending in &self.pending{pending.node.append(&mut p,&ArchiveDomain{scope:&self.scope,limits,transfer:Some(transfer)},usize::from(pending.node.height))?;p.extend(pending.prefix);}
  if p.len()>2*MAX_PAGE_BYTES{return Err(CodecError::Bounds)}Ok(p)
 }
 /// Physical exact checkpoint verification only. No receipt of arbitrary
 /// bytes may certify work: caller must hold the original selected checkpoint
 /// ref and root from its authenticated durable retention actor.
 pub fn restore_selected_checkpoint(current:&ArchiveRoot,transfer:&ArchiveTransferState,object:&ImmutableObjectRef,bytes:&[u8],limits:ArchiveLimits)->Result<Self,CodecError>{
  const MAGIC:&[u8]=b"PANGROVA-ARCHIVE-COVERAGE-CHECKPOINT-V1\0";
  object.validate(limits.max_object_bytes)?;if object.size_bytes as u64!=bytes.len() as u64||sha(bytes)!=object.content_sha256||bytes.len()>2*MAX_PAGE_BYTES||!bytes.starts_with(MAGIC){return Err(CodecError::Checksum)}let mut r=Cursor::new(&bytes[MAGIC.len()..]);
  let root_commitment=hash(&mut r)?;let transfer_commitment=hash(&mut r)?;let scope=read_frame(&mut r,MAX_OP_ID)?;let expected_count=r.u64()?;let required=InstantValue::read(&mut r)?;let seen=r.u64()?;let minimum=match r.u8()?{0=>None,1=>Some(InstantValue::read(&mut r)?),_=>return Err(CodecError::NonCanonical)};
  let count=usize::from(r.u16()?);if count>DEPTH+1{return Err(CodecError::Bounds)}let mut pending=Vec::with_capacity(count);
  for _ in 0..count{let node=NodeRef::read_any_height(&mut r,&ArchiveDomain{scope:&scope,limits,transfer:Some(transfer)})?;let height=node.height;let prefix=hash(&mut r)?;for bit in DEPTH-usize::from(height)..DEPTH{if prefix[bit/8]&(0x80>>(bit%8))!=0{return Err(CodecError::NonCanonical)}}pending.push(Pending{node,prefix});}
  r.finish()?;let cursor=Self{root_commitment,transfer_commitment,scope,expected_count,required,pending,seen,minimum,captured_custody:false};
  if cursor.seen==0{
   let index=current.index.as_ref().ok_or(CodecError::Inconsistent)?;
   if cursor.pending.len()!=1||cursor.pending[0].node.object!=index.object||cursor.pending[0].node.height!=DEPTH as u16||cursor.pending[0].node.tree_sha256!=current.tree_sha256||cursor.pending[0].prefix!=[0;32]{return Err(CodecError::Inconsistent)}
  }
  if cursor.transfer_commitment!=coverage_transfer(current,transfer,limits,false)?||cursor.root_commitment!=current.commitment(limits)?||cursor.scope!=current.scope_id||cursor.expected_count!=current.count||cursor.checkpoint_bytes(transfer,limits)?!=bytes{return Err(CodecError::Inconsistent)}Ok(cursor)
 }
 fn charge(bytes:u64,max:u64,used:&mut u64)->Result<(),CodecError>{*used=used.checked_add(bytes).ok_or(CodecError::Bounds)?;if *used>max{return Err(CodecError::Bounds)}Ok(())}
 fn observe(&mut self,object:&ImmutableObjectRef,reader:&mut impl OriginalCoverageReader,witness:&dyn WitnessProofSource,clock:&mut InstantValue,initial:InstantValue,limits:ArchiveLimits,sample:&mut impl FnMut()->Result<InstantValue,CodecError>)->Result<(),CodecError>{
  let evidence=reader.fixed_retention_witnessed(object,self.required,witness)?;let now=sample()?;now.validate()?;if now.nano%1000!=0||now<*clock||now>=self.required||evidence.observed_at<initial{return Err(CodecError::Inconsistent)}evidence.require(object,self.required,now,limits.max_object_bytes)?;*clock=now;
  self.minimum=Some(self.minimum.map_or(evidence.retained_through,|m|m.min(evidence.retained_through)));Ok(())
 }
 /// A checkpoint stores only the bounded exact pending subtree frontier.
 /// Reconstruct its original physical witness from the selected root after
 /// resume. All original ancestor reads count against global I/O budget;
 /// immutable proof bytes may be shared within this one step only.
 fn read_witnessed_page(current:&ArchiveRoot,transfer:&ArchiveTransferState,reader:&mut impl OriginalCoverageReader,target:&Pending,limits:ArchiveLimits,budget:CoverageBudget,usage:&mut CoverageUsage)->Result<(physical::VerifiedSubtree,Box<dyn WitnessProofBuilder>,Vec<u8>),CodecError>{
  let witness_budget=PathReadLimits{max_page_reads:DEPTH+1,max_total_bytes:(DEPTH as u64+1)*MAX_PAGE_BYTES as u64};
  let mut witness=reader.new_witness(current.commitment(limits)?,witness_budget)?;
  let mut n=node(current).ok_or(CodecError::Inconsistent)?;let mut prefix=[0;32];let domain=ArchiveDomain{scope:&current.scope_id,limits,transfer:Some(transfer)};
  loop{
   let size=u64::try_from(n.object.size_bytes).map_err(|_|CodecError::Bounds)?;let read_use=OriginalReadUse::Range{offset:0,length:size};
   if usage.pages_read>=budget.max_pages||usage.page_bytes.checked_add(size).is_none_or(|v|v>budget.max_page_bytes){return Err(CodecError::Bounds)}
   Self::charge(size,budget.max_page_bytes,&mut usage.page_bytes)?;usage.pages_read+=1;
   let proof=witness.source()?;OriginalReadWitness::require_source(proof.as_ref(),current,transfer,&n.object,read_use,limits,witness_budget)?;
   let bytes=reader.read_exact(&n.object,read_use,proof.as_ref())?;if bytes.len()as u64!=size{return Err(CodecError::Checksum)}
   let page=physical::verify_subtree_bytes(&domain,&n,Some(prefix),&bytes,size)?;
   if n==target.node&&prefix==target.prefix{return Ok((page,witness,bytes))}
   let contains=|candidate:Hash,h:usize|h>=usize::from(target.node.height)&&(0..DEPTH-h).all(|i|candidate[i/8]&(0x80>>(i%8))==target.prefix[i/8]&(0x80>>(i%8)));
   let mut chosen=None;for h in 0..usize::from(n.height){if let Some(child)=page.sibling(h){let child_prefix=page.sibling_prefix(h)?;if contains(child_prefix,h){if chosen.replace((h,child.clone(),child_prefix)).is_some(){return Err(CodecError::Inconsistent)}}}}
   let(h,child,child_prefix)=chosen.ok_or(CodecError::Inconsistent)?;witness.append(&bytes,ReadNext::Sibling(h as u16))?;n=child;prefix=child_prefix;
  }
 }
 /// Every continuation binds the same current committed root/horizon. The
 /// original actor must retain the exact previous checkpoint; arbitrary
 /// client material cannot construct or skip cursor work. Returns complete
 /// only after all binary subtrees are exhausted and exact leaf count matches.
 pub fn step(&self,current:&ArchiveRoot,transfer:&ArchiveTransferState,reader:&mut impl OriginalCoverageReader,clock:InstantValue,limits:ArchiveLimits,budget:CoverageBudget,sample:&mut impl FnMut()->Result<InstantValue,CodecError>)->Result<CoverageStep,CodecError>{
  if self.transfer_commitment!=coverage_transfer(current,transfer,limits,self.captured_custody)?||self.root_commitment!=current.commitment(limits)?||self.scope!=current.scope_id||self.expected_count!=current.count||self.required<=clock||budget.max_pages==0||budget.max_page_bytes==0||budget.max_retention_calls<2||budget.max_logical_receipt_bytes==0{return Err(CodecError::Inconsistent)}
  let mut work=self.clone();let mut usage=CoverageUsage::default();let mut latest=clock;
  while usage.pages_read<budget.max_pages&&usage.retention_calls.checked_add(2).is_some_and(|n|n<=budget.max_retention_calls){
   let Some(pending)=work.pending.last().cloned() else{break};let h=usize::from(pending.node.height);
   if h>DEPTH||pending.node.object.size_bytes<=0||pending.node.object.size_bytes>MAX_PAGE_BYTES as i64{return Err(CodecError::Bounds)}
   let (page,mut witness,page_bytes)=match Self::read_witnessed_page(current,transfer,reader,&pending,limits,budget,&mut usage){Ok(v)=>v,Err(CodecError::Bounds) if work.seen>self.seen=>break,Err(e)=>return Err(e)};
   let key=page.key();let leaf=ArchiveLeaf::decode(page.body().ok_or(CodecError::Inconsistent)?,limits)?;
   transfer.namespace.require_receipt_ref(&transfer.cluster_incarnation,&transfer.scope_id,transfer.prior_committed_sequence()?,&leaf.object,limits.max_object_bytes)?;
   // Reading retention assertions does not read whole receipt bytes; charge
   // exact admitted original logical receipt length for each reachable leaf
   // conservatively and include it in the caller's explicit bounded budget.
   let receipt_size=u64::try_from(leaf.object.size_bytes).map_err(|_|CodecError::Bounds)?;
   if usage.logical_receipt_bytes.checked_add(receipt_size).is_none_or(|n|n>budget.max_logical_receipt_bytes){if usage.retention_calls==0{return Err(CodecError::Bounds)}break;}
   Self::charge(receipt_size,budget.max_logical_receipt_bytes,&mut usage.logical_receipt_bytes)?;
   let page_source=witness.source()?;
   work.observe(&pending.node.object,reader,page_source.as_ref(),&mut latest,clock,limits,sample)?;usage.retention_calls+=1;
   drop(page_source);witness.append(&page_bytes,ReadNext::Receipt)?;let receipt_source=witness.source()?;
   let read_use=OriginalReadUse::Range{offset:leaf.offset,length:leaf.length};
   OriginalReadWitness::require_source(receipt_source.as_ref(),current,transfer,&leaf.object,read_use,limits,PathReadLimits{max_page_reads:DEPTH+1,max_total_bytes:(DEPTH as u64+1)*MAX_PAGE_BYTES as u64})?;
   let raw=reader.read_exact(&leaf.object,read_use,receipt_source.as_ref())?;leaf.verify_receipt_bytes(&raw,limits)?;
   work.observe(&leaf.object,reader,receipt_source.as_ref(),&mut latest,clock,limits,sample)?;usage.retention_calls+=1;
   work.pending.pop();work.seen=work.seen.checked_add(1).ok_or(CodecError::Bounds)?;if work.seen>work.expected_count{return Err(CodecError::Inconsistent)}
   // Largest first, smallest processed first. Binary pending frontier is
   // bounded by DEPTH+1; disjoint sibling prefixes exclude duplicate paths.
   for i in (0..h).rev(){if let Some(node)=page.sibling(i){work.pending.push(Pending{node:node.clone(),prefix:sibling_prefix(key,i).map_err(|_|CodecError::Inconsistent)?});}}
   if work.pending.len()>DEPTH+1{return Err(CodecError::Inconsistent)}
  }
  if !work.pending.is_empty(){return Ok(CoverageStep::More{cursor:work,usage})}
  let minimum=work.minimum.ok_or(CodecError::Inconsistent)?;if work.seen!=work.expected_count||minimum<work.required{return Err(CodecError::Inconsistent)}
  Ok(CoverageStep::Complete{coverage:VerifiedCoverage{expected_root:work.root_commitment,expected_transfer:work.transfer_commitment,exact_count:work.seen,minimum,required:work.required},usage})
 }
}

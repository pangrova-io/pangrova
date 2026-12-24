//! One owned Raft snapshot artifact and its explicit private provenance.
//! The physical storage crate remains format-neutral. An incoming artifact
//! is not an installable snapshot until the original archive owner has
//! verified its complete canonical hot/immutable-root closure.
use std::io;
use meta_protocol::{receipt_archive_model::snapshot_proof::{AuthorizedSnapshotArchiveReader,VerifiedSnapshotArchive,SnapshotArchiveBudget,verify_hot_archive_disjoint},immutable_index_pages::OriginalIndexReader,immutable_root_ref::ImmutableObjectRef,snapshot_model::{SnapshotLimits,SnapshotManifest},state_model::GroupPlacementIdentity,storage_model::{CodecError,PersistedLogId},command_model::{MetaScopeRoute,InstantValue},receipt_archive_model::{ArchiveRoot,transfer::ArchiveActor}};
use meta_storage::{GroupDb,SnapshotData as PhysicalSnapshot,SnapshotTransferSource};
use crate::peer::VerifiedPeer;
fn err(s:impl std::fmt::Display)->io::Error{io::Error::other(s.to_string())}
/// This identity only names a current original locally persisted grant.
/// It is never a bearer credential, raw KV key, or permission assertion.
#[derive(Clone,Debug,Eq,PartialEq)]
pub struct SnapshotGrantIdentity{pub route:MetaScopeRoute,pub actor:ArchiveActor,pub credential_sha256:[u8;32],pub revision:u64,pub sha256:[u8;32]}
/// One session obtained from the fixed host authority, never the RPC caller.
/// The actual owner must use original immutable provider/version reads and
/// independently authenticated current role checks for the exact target.
pub trait SnapshotArchiveSession:AuthorizedSnapshotArchiveReader+Send{
 fn local_grants(&mut self)->io::Result<Vec<SnapshotGrantIdentity>>;
 /// Trusted server clock of the independently authenticated role session.
 fn current_clock(&mut self)->io::Result<InstantValue>;
}
/// The concrete host supplies the sole original provider/actor integration.
/// No default implementation, no per-request override and no "allow all".
pub trait SnapshotArchiveAuthority:Send+Sync{
 fn open(&self,target:&GroupPlacementIdentity,peer:&VerifiedPeer,manifest:&SnapshotManifest)->io::Result<Box<dyn SnapshotArchiveSession>>;
}
struct Session(Box<dyn SnapshotArchiveSession>);
impl OriginalIndexReader for Session{
 fn read_original(&mut self,object:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{self.0.read_original(object)}
}
impl AuthorizedSnapshotArchiveReader for Session{
 fn require_current_scope(&mut self,route:&MetaScopeRoute,root:&ArchiveRoot,manifest:[u8;32],applied:PersistedLogId)->Result<(),CodecError>{self.0.require_current_scope(route,root,manifest,applied)}
}
pub(super) struct FinalGrantCheck{pub(super) grants:Vec<SnapshotGrantIdentity>,pub(super) observed_at:InstantValue,session:Session}
impl FinalGrantCheck{
 pub(super) fn require_live(&mut self,minimum:Option<InstantValue>)->io::Result<()>{let now=self.session.0.current_clock()?;now.validate().map_err(err)?;if now.nano%1000!=0||now<self.observed_at||minimum.is_some_and(|d|now>=d){return Err(err("snapshot original grant expired or clock regressed before selector commit"))}self.observed_at=now;Ok(())}
}
pub(super) struct IncomingProof{proof:VerifiedSnapshotArchive,session:Session,grants:Vec<SnapshotGrantIdentity>,last_observed:Option<InstantValue>}
impl IncomingProof{
 pub(super) fn precheck(&mut self)->io::Result<(&[SnapshotGrantIdentity],InstantValue)>{
  if self.session.0.local_grants()?!=self.grants{return Err(err("snapshot original grant changed before staging"))}
  let now=self.session.0.current_clock()?;now.validate().map_err(err)?;if now.nano%1000!=0||self.last_observed.is_some_and(|t|now<t){return Err(err("snapshot grant precheck clock regressed"))}self.last_observed=Some(now);Ok((&self.grants,now))
 }
 /// Consume exact one-use provider proof at the actual selector boundary.
 /// The owner must independently stage exact persisted grant preimages in
 /// the same atomic selector batch; this method cannot authorize a grant.
 pub(super) fn consume(mut self,manifest:&[u8],limits:SnapshotLimits)->io::Result<FinalGrantCheck>{
  let current=self.session.0.local_grants()?;
  if current!=self.grants{return Err(err("snapshot install original authorization grant changed"))}
  self.proof.consume_for_selector(manifest,limits,&mut self.session).map_err(err)?;
  if self.session.0.local_grants()?!=self.grants{return Err(err("snapshot install grant changed during final role check"))}
  let now=self.session.0.current_clock()?;now.validate().map_err(err)?;if now.nano%1000!=0||self.last_observed.is_some_and(|t|now<t){return Err(err("snapshot install actor clock not canonical or regressed"))}
  Ok(FinalGrantCheck{grants:self.grants,observed_at:now,session:self.session})
 }
}
pub(super) enum Provenance{
 LocalCaptured(GroupDb),
 Incoming(IncomingProof),
 // Explicit isolated test fixture creation only. Never accepted via peer
 // transport or a product initializer; complete canonical closure still runs.
 #[cfg(test)]
 Fixture(GroupDb),
}
pub struct SnapshotData{physical:PhysicalSnapshot,provenance:Provenance}
impl SnapshotData{
 pub(super) fn local(physical:PhysicalSnapshot,owner:GroupDb)->Self{Self{physical,provenance:Provenance::LocalCaptured(owner)}}
 #[cfg(test)]
 pub(super) fn fixture(physical:PhysicalSnapshot,owner:GroupDb)->Self{Self{physical,provenance:Provenance::Fixture(owner)}}
 pub(super) fn incoming(mut physical:PhysicalSnapshot,target:&GroupPlacementIdentity,peer:&VerifiedPeer,authority:&dyn SnapshotArchiveAuthority,limits:SnapshotLimits,max_receipt:usize,max_anchors:usize,budget:SnapshotArchiveBudget)->io::Result<Self>{
  let raw=physical.manifest().to_vec();let manifest=SnapshotManifest::decode(&raw,limits).map_err(err)?;
  manifest.require_scope(&target.cluster_incarnation,&target.group_id).map_err(err)?;
  let mut session=Session(authority.open(target,peer,&manifest)?);
  let proof=verify_hot_archive_disjoint(physical.read_handle()?,&raw,&target.cluster_incarnation,&target.group_id,limits,max_receipt,max_anchors,budget,&mut session)?;
  let grants=session.0.local_grants()?;
  if grants.iter().any(|g|g.revision==0)||grants.windows(2).any(|w|w[0].route.scope_id>=w[1].route.scope_id){return Err(err("invalid exact snapshot authorization grant roster"))}
  proof.require_route_roster(grants.iter().map(|g|&g.route)).map_err(err)?;
  Ok(Self{physical,provenance:Provenance::Incoming(IncomingProof{proof,session,grants,last_observed:None})})
 }
 pub(super) fn into_parts(self)->(PhysicalSnapshot,Provenance){(self.physical,self.provenance)}
 pub fn prepare_transfer(self,max_bytes:u64,chunk:usize)->io::Result<SnapshotTransferSource>{
  match self.provenance{
   Provenance::LocalCaptured(_)=>SnapshotTransferSource::prepare(self.physical,max_bytes,chunk),
   _=>Err(err("only original selected local snapshot may be replicated")),
  }
 }
 pub(crate) fn manifest(&self)->&[u8]{self.physical.manifest()}
 #[cfg(test)]
 pub(crate) fn require_qualification_source(&self,placement:&GroupPlacementIdentity)->io::Result<()>{
  let Provenance::LocalCaptured(owner)=&self.provenance else{return Err(err("official transfer fixture requires actual selected original source"))};
  owner.require_identity(&crate::state_machine::physical_identity(placement)?).map_err(err)
 }
 #[cfg(test)]
 pub(crate) fn read_handle(&mut self)->io::Result<&mut std::fs::File>{self.physical.read_handle()}
}

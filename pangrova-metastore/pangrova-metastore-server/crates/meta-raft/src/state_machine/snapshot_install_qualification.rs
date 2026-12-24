//! Test-only original provider role fixture. It cannot open nonempty archive
//! objects or grant an arbitrary target; production persisted grant CAS remains
//! the actual state-machine implementation.
use super::{SnapshotArchiveAuthority,SnapshotArchiveSession,SnapshotGrantIdentity};
use crate::peer::VerifiedPeer;
use meta_protocol::{command_model::{MetaScopeRoute,InstantValue},immutable_index_pages::OriginalIndexReader,immutable_root_ref::ImmutableObjectRef,receipt_archive_model::{ArchiveRoot,snapshot_proof::AuthorizedSnapshotArchiveReader},snapshot_model::SnapshotManifest,state_model::GroupPlacementIdentity,storage_model::{CodecError,PersistedLogId}};
use std::io;
pub(crate) struct DenySnapshotAuthority;
impl SnapshotArchiveAuthority for DenySnapshotAuthority{
 fn open(&self,_:&GroupPlacementIdentity,_:&VerifiedPeer,_:&SnapshotManifest)->io::Result<Box<dyn SnapshotArchiveSession>>{Err(io::Error::other("fixture has no original snapshot install grant"))}
}
pub(crate) struct FixtureSnapshotAuthority{pub target:GroupPlacementIdentity,pub identities:Vec<SnapshotGrantIdentity>,pub clock:InstantValue,pub expire_on_sample:Option<(u64,InstantValue)>}
struct FixtureSession{identities:Vec<SnapshotGrantIdentity>,clock:InstantValue,expire_on_sample:Option<(u64,InstantValue)>,samples:u64}
impl SnapshotArchiveAuthority for FixtureSnapshotAuthority{
 fn open(&self,target:&GroupPlacementIdentity,peer:&VerifiedPeer,manifest:&SnapshotManifest)->io::Result<Box<dyn SnapshotArchiveSession>>{
  if target!=&self.target||peer.placement.cluster_incarnation!=target.cluster_incarnation||peer.placement.group_id!=target.group_id||peer.placement.node_id==target.node_id||manifest.cluster_incarnation!=target.cluster_incarnation||manifest.group_id!=target.group_id{return Err(io::Error::other("fixture authenticated snapshot target mismatch"))}
  Ok(Box::new(FixtureSession{identities:self.identities.clone(),clock:self.clock,expire_on_sample:self.expire_on_sample,samples:0}))
 }
}
impl OriginalIndexReader for FixtureSession{fn read_original(&mut self,_:&ImmutableObjectRef)->Result<Vec<u8>,CodecError>{Err(CodecError::Inconsistent)}}
impl AuthorizedSnapshotArchiveReader for FixtureSession{
 fn require_current_scope(&mut self,route:&MetaScopeRoute,root:&ArchiveRoot,_:[u8;32],_:PersistedLogId)->Result<(),CodecError>{
  if !self.identities.iter().any(|i|i.route==*route)||root.scope_id!=route.scope_id||root.count!=0{return Err(CodecError::Inconsistent)}Ok(())
 }
}
impl SnapshotArchiveSession for FixtureSession{
 fn local_grants(&mut self)->io::Result<Vec<SnapshotGrantIdentity>>{Ok(self.identities.clone())}
 fn current_clock(&mut self)->io::Result<InstantValue>{self.samples+=1;Ok(self.expire_on_sample.filter(|(n,_)|self.samples>=*n).map_or(self.clock,|(_,t)|t))}
}

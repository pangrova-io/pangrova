//! Test-only original provider role fixture. It cannot open nonempty archive
//! objects or grant an arbitrary target; production persisted grant CAS remains
//! the actual state-machine implementation.
use super::{SnapshotArchiveAuthority,SnapshotArchiveSession,SnapshotGrantIdentity};
use crate::peer::VerifiedPeer;
use meta_protocol::{command_model::{MetaScopeRoute,InstantValue},receipt_archive_model::index_pages::{WitnessedArchiveReader,OriginalReadUse,WitnessProofBuilder,WitnessProofSource},immutable_root_ref::ImmutableObjectRef,receipt_archive_model::{ArchiveRoot,snapshot_proof::AuthorizedSnapshotArchiveReader},snapshot_model::SnapshotManifest,state_model::GroupPlacementIdentity,storage_model::{CodecError,PersistedLogId}};
use std::{io,sync::{Arc,Mutex,OnceLock}};
fn provider_fixture_permits()->Arc<tokio::sync::Semaphore>{static POOL:OnceLock<Arc<tokio::sync::Semaphore>>=OnceLock::new();POOL.get_or_init(||Arc::new(tokio::sync::Semaphore::new(2))).clone()}
pub(crate) struct DenySnapshotAuthority;
impl SnapshotArchiveAuthority for DenySnapshotAuthority{
 fn provider_io_permits(&self)->Arc<tokio::sync::Semaphore>{provider_fixture_permits()}
 fn open_root_recovery(&self,_:&GroupPlacementIdentity,_:&VerifiedPeer,_:&SnapshotManifest,_:super::read_deadline::ReadDeadline)->io::Result<Box<dyn super::RootRecoveryArchiveSession>>{Err(io::Error::other("controlled snapshot fixture has no original recovery provider"))}
 fn open_floor_recovery(&self,_:&GroupPlacementIdentity,_:&super::LocalRootRecoveryIdentity,_:&meta_protocol::group_recovery_floor::GroupRecoveryFloor,_:super::read_deadline::ReadDeadline)->io::Result<Box<dyn super::RootRecoveryArchiveSession>>{Err(io::Error::other("controlled snapshot fixture has no original floor recovery provider"))}


 fn open(&self,_:&GroupPlacementIdentity,_:&VerifiedPeer,_:&SnapshotManifest,_:super::read_deadline::ReadDeadline)->io::Result<Box<dyn SnapshotArchiveSession>>{Err(io::Error::other("fixture has no original snapshot install grant"))}
}
pub(crate) struct FixtureSnapshotAuthority{pub target:GroupPlacementIdentity,pub identities:Vec<SnapshotGrantIdentity>,pub clock:InstantValue,pub expire_on_sample:Option<(u64,InstantValue)>}
struct FixtureSession{identities:Vec<SnapshotGrantIdentity>,clock:Arc<FixtureLocalClock>}
struct FixtureLocalClock{clock:InstantValue,expire_on_sample:Option<(u64,InstantValue)>,samples:Mutex<u64>}
impl super::TrustedReadClock for FixtureLocalClock{
 fn now(&self)->io::Result<InstantValue>{let mut samples=self.samples.lock().map_err(|_|io::Error::other("fixture clock poisoned"))?;*samples=samples.checked_add(1).ok_or_else(||io::Error::other("fixture clock overflow"))?;
  Ok(self.expire_on_sample.filter(|(n,_)|*samples>=*n).map_or(self.clock,|(_,t)|t))}
}
impl SnapshotArchiveAuthority for FixtureSnapshotAuthority{
 fn provider_io_permits(&self)->Arc<tokio::sync::Semaphore>{provider_fixture_permits()}
 fn open_root_recovery(&self,_:&GroupPlacementIdentity,_:&VerifiedPeer,_:&SnapshotManifest,_:super::read_deadline::ReadDeadline)->io::Result<Box<dyn super::RootRecoveryArchiveSession>>{Err(io::Error::other("controlled snapshot fixture has no original recovery provider"))}
 fn open_floor_recovery(&self,_:&GroupPlacementIdentity,_:&super::LocalRootRecoveryIdentity,_:&meta_protocol::group_recovery_floor::GroupRecoveryFloor,_:super::read_deadline::ReadDeadline)->io::Result<Box<dyn super::RootRecoveryArchiveSession>>{Err(io::Error::other("controlled snapshot fixture has no original floor recovery provider"))}


 fn open(&self,target:&GroupPlacementIdentity,peer:&VerifiedPeer,manifest:&SnapshotManifest,_:super::read_deadline::ReadDeadline)->io::Result<Box<dyn SnapshotArchiveSession>>{
  if target!=&self.target||peer.placement.cluster_incarnation!=target.cluster_incarnation||peer.placement.group_id!=target.group_id||peer.placement.node_id==target.node_id||manifest.cluster_incarnation!=target.cluster_incarnation||manifest.group_id!=target.group_id{return Err(io::Error::other("fixture authenticated snapshot target mismatch"))}
  Ok(Box::new(FixtureSession{identities:self.identities.clone(),clock:Arc::new(FixtureLocalClock{clock:self.clock,expire_on_sample:self.expire_on_sample,samples:Mutex::new(0)})}))
 }
}
impl WitnessedArchiveReader for FixtureSession{fn new_witness(&mut self,_:[u8;32],_:meta_protocol::immutable_index_pages::PathReadLimits)->Result<Box<dyn WitnessProofBuilder>,CodecError>{Err(CodecError::Inconsistent)}fn read_exact(&mut self,_:&ImmutableObjectRef,_:OriginalReadUse,_:&dyn WitnessProofSource)->Result<Vec<u8>,CodecError>{Err(CodecError::Inconsistent)}}
impl AuthorizedSnapshotArchiveReader for FixtureSession{
 fn require_current_scope(&mut self,route:&MetaScopeRoute,root:&ArchiveRoot,_:[u8;32],_:PersistedLogId)->Result<(),CodecError>{
  if !self.identities.iter().any(|i|i.route==*route)||root.scope_id!=route.scope_id||root.count!=0{return Err(CodecError::Inconsistent)}Ok(())
 }
}
impl SnapshotArchiveSession for FixtureSession{
 fn local_grants(&mut self)->io::Result<Vec<SnapshotGrantIdentity>>{Ok(self.identities.clone())}
 fn current_clock(&mut self)->io::Result<InstantValue>{super::TrustedReadClock::now(self.clock.as_ref())}
 fn local_clock(&self)->Arc<dyn super::TrustedReadClock>{self.clock.clone()}
}

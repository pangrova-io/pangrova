use crate::{config::PeerTlsMaterial,runtime::{self,Tls}};
use std::{io,sync::Arc,time::Duration};
use meta_protocol::snapshot_model::SnapshotLimits;
use meta_raft::{node::{RunningGroup,GroupRecoveryRuntime},state_machine::{TrustedReadClock,LocalRootRecoveryIdentity,SnapshotArchiveAuthority}};
use meta_service::{backup_archive_authority::RootArchiveAuthority,backup_provider_client::{BackupProviderClient,RootProviderResolver},peer::network::RootRecoveryPeerClient,
 root_backup_supervisor::RootBackupSupervisor};
use rustls::crypto::CryptoProvider;
use tokio::{runtime::Handle,sync::Semaphore};
pub(crate) struct ProviderConfig{pub https:String,pub dns:String,pub certificate:[u8;32],pub admin:PeerTlsMaterial,pub spool:Arc<meta_service::witness_spool::WitnessSpoolPool>}
pub(crate) struct RootProviderAssembly{
 authority:Arc<RootArchiveAuthority<RootProviderResolver>>,admin:Tls,peer_identity:tonic::transport::Identity,
 https:String,dns:String,certificate:[u8;32],local:LocalRootRecoveryIdentity,clock:Arc<dyn TrustedReadClock>,crypto:Arc<CryptoProvider>,
 limits:SnapshotLimits,connect:Duration,recovery:Duration,ack:Duration,spool:Arc<meta_service::witness_spool::WitnessSpoolPool>,
}
impl RootProviderAssembly{
 #[allow(clippy::too_many_arguments)]
 pub fn new(config:ProviderConfig,peer:&Tls,process:&[u8],limits:SnapshotLimits,clock:Arc<dyn TrustedReadClock>,crypto:Arc<CryptoProvider>,
 connect:Duration,recovery:Duration,ack:Duration,workers:usize)->io::Result<Self>{
  let admin=runtime::trust(config.admin)?;
  if admin.leaf==peer.leaf||admin.leaf==config.certificate||peer.leaf==config.certificate{return Err(io::Error::other("backup actor, voter and provider must be distinct exact TLS identities"))}
  let local=LocalRootRecoveryIdentity{process_incarnation:process.to_vec(),certificate_sha256:peer.leaf};
  let authority=Arc::new(RootArchiveAuthority::new(local.clone(),limits,clock.clone(),Arc::new(Semaphore::new(workers)),Handle::current(),config.spool.clone())?);
  Ok(Self{authority,admin,peer_identity:peer.identity.clone(),https:config.https,dns:config.dns,certificate:config.certificate,local,clock,crypto,limits,connect,recovery,ack,spool:config.spool})
 }
 pub fn context(&self,placement:meta_protocol::state_model::GroupPlacementIdentity)->GroupRecoveryRuntime{
  GroupRecoveryRuntime{placement,clock:self.clock.clone(),crypto:self.crypto.clone(),authority:self.authority.clone(),local:self.local.clone(),recovery_timeout:self.recovery}
 }
 pub fn authority(&self)->Arc<dyn SnapshotArchiveAuthority>{self.authority.clone()}
 pub fn local(&self)->LocalRootRecoveryIdentity{self.local.clone()}
 pub fn bind(&self,root:Arc<RunningGroup>,network:Arc<dyn RootRecoveryPeerClient>)->io::Result<RootBackupSupervisor<RootProviderResolver>>{
  let make=|identity|BackupProviderClient::new(self.https.clone(),self.dns.clone(),identity,self.admin.roots.clone(),self.crypto.clone(),
    RootProviderResolver::new(root.clone(),network.clone(),self.certificate,self.clock.clone())?,self.clock.clone(),self.connect,self.limits.max_stream_bytes);
  let read=make(self.peer_identity.clone())?;let upload=make(self.admin.identity.clone())?;
  self.authority.bind(root.clone(),read.clone())?;
  RootBackupSupervisor::new(root,upload,read,network,self.authority(),self.local.clone(),self.clock.clone(),self.limits,self.ack,self.recovery,self.certificate,self.spool.clone())
 }
 pub fn witness_spool(&self)->Arc<meta_service::witness_spool::WitnessSpoolPool>{self.spool.clone()}
 pub fn admin_certificate(&self)->[u8;32]{self.admin.leaf}
}

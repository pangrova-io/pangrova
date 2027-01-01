use super::{trust, Tls};
use crate::config::ProviderConfig;
use meta_protocol::snapshot::SnapshotLimits;
use meta_raft::{
    node::{GroupRecoveryRuntime, RunningGroup},
    replica::{LocalRootRecoveryIdentity, PeerArchiveAuthority, TrustedReadClock},
};
use meta_service::{
    backup::{
        BackupProviderClient, RootArchiveAuthority, RootBackupSupervisor, RootProviderResolver,
    },
    peer::RootRecoveryPeerClient,
    task::TaskGroup,
    transport::ClientIdentity,
};
use rustls::crypto::CryptoProvider;
use std::{io, sync::Arc, time::Duration};
use tokio::{runtime::Handle, sync::Semaphore};
pub(super) struct RootProviderAssembly {
    authority: Arc<RootArchiveAuthority>,
    admin: Tls,
    peer_identity: ClientIdentity,
    https: String,
    dns: String,
    certificate: [u8; 32],
    local: LocalRootRecoveryIdentity,
    clock: Arc<dyn TrustedReadClock>,
    crypto: Arc<CryptoProvider>,
    limits: SnapshotLimits,
    connect: Duration,
    recovery: Duration,
    ack: Duration,
    spool: Arc<meta_service::backup::WitnessSpoolPool>,
    tasks: TaskGroup,
}
impl RootProviderAssembly {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: ProviderConfig,
        peer: &Tls,
        process: &[u8],
        limits: SnapshotLimits,
        clock: Arc<dyn TrustedReadClock>,
        crypto: Arc<CryptoProvider>,
        connect: Duration,
        recovery: Duration,
        ack: Duration,
        workers: usize,
        tasks: TaskGroup,
    ) -> io::Result<Self> {
        let admin = trust(config.admin)?;
        if admin.leaf == peer.leaf
            || admin.leaf == config.certificate
            || peer.leaf == config.certificate
        {
            return Err(io::Error::other(
                "backup actor, voter and provider must be distinct exact TLS identities",
            ));
        }
        let local = LocalRootRecoveryIdentity {
            process_incarnation: process.to_vec(),
            certificate_sha256: peer.leaf,
        };
        let authority = Arc::new(RootArchiveAuthority::new(
            local.clone(),
            limits,
            clock.clone(),
            Arc::new(Semaphore::new(workers)),
            Handle::current(),
            config.spool.clone(),
        )?);
        let peer_identity = ClientIdentity::new(
            peer.identity.clone(),
            peer.chain.clone(),
            peer.roots.clone(),
            crypto.clone(),
        )?;
        Ok(Self {
            authority,
            admin,
            peer_identity,
            https: config.https,
            dns: config.dns,
            certificate: config.certificate,
            local,
            clock,
            crypto,
            limits,
            connect,
            recovery,
            ack,
            spool: config.spool,
            tasks,
        })
    }
    pub fn tasks(&self) -> TaskGroup {
        self.tasks.clone()
    }
    pub fn context(
        &self,
        placement: meta_protocol::state::GroupPlacementIdentity,
    ) -> GroupRecoveryRuntime {
        GroupRecoveryRuntime {
            placement,
            clock: self.clock.clone(),
            crypto: self.crypto.clone(),
            authority: self.authority.clone(),
            local: self.local.clone(),
            recovery_timeout: self.recovery,
        }
    }
    pub fn peer_authority(&self) -> Arc<dyn PeerArchiveAuthority> {
        self.authority.clone()
    }
    pub fn local(&self) -> LocalRootRecoveryIdentity {
        self.local.clone()
    }
    pub fn bind(
        &self,
        root: Arc<RunningGroup>,
        network: Arc<dyn RootRecoveryPeerClient>,
    ) -> io::Result<RootBackupSupervisor> {
        let resolver = Arc::new(RootProviderResolver::new(
            &root,
            network,
            self.certificate,
            self.clock.clone(),
        )?);
        let make = |identity| {
            BackupProviderClient::new_with_tasks(
                self.https.clone(),
                self.dns.clone(),
                identity,
                self.admin.roots.clone(),
                self.crypto.clone(),
                resolver.clone(),
                self.connect,
                self.limits.max_stream_bytes,
                self.tasks.clone(),
            )
        };
        let admin = ClientIdentity::new(
            self.admin.identity.clone(),
            self.admin.chain.clone(),
            self.admin.roots.clone(),
            self.crypto.clone(),
        )?;
        let read = make(self.peer_identity.clone())?;
        let upload = make(admin)?;
        self.authority.bind(read.clone())?;
        RootBackupSupervisor::new(
            root,
            upload,
            read,
            self.authority.clone(),
            self.local.clone(),
            self.limits,
            self.ack,
            self.recovery,
            self.spool.clone(),
        )
    }
    pub fn witness_spool(&self) -> Arc<meta_service::backup::WitnessSpoolPool> {
        self.spool.clone()
    }
    pub fn admin_certificate(&self) -> [u8; 32] {
        self.admin.leaf
    }
}

//! Narrow hand-off for the non-published `meta-qualification` crate. Product
//! configuration keeps its private TLS keys, storage internals and validation
//! intact; qualification receives only the selected group limits and the
//! production peer connection factory built from the same validated host.
use crate::{
    authority::LocalRootAuthority,
    config::ValidatedHost,
    runtime::{self, Tls},
};
use meta_protocol::{rpc as wire, state::GroupPlacementIdentity};
use meta_raft::{
    log_store::CanonicalLogCodec,
    node::{GroupStorageConfig, PeerTransportLimits},
    peer::PeerFrameGuard,
};
use meta_service::{
    peer::{PeerConnection, PeerNetworkFactory},
    transport::ClientIdentity,
};
use openraft::{impls::BasicNode, RaftNetworkFactory};
use std::{io, sync::Arc, time::Duration};
use tokio::sync::Semaphore;

/// Validated peer group limits used by ordinary reopen probes.
pub struct QualificationPeerGroup {
    pub placement: GroupPlacementIdentity,
    pub storage: GroupStorageConfig,
    pub raft: Arc<openraft::Config>,
}

/// Exact validated host peer identity and limits after ordinary startup.
pub struct QualificationPeerHost {
    tls: Tls,
    group: QualificationPeerGroup,
    connect: Duration,
}

impl QualificationPeerHost {
    pub fn from_validated(settings: ValidatedHost) -> io::Result<Self> {
        let ValidatedHost {
            tls,
            groups,
            connect,
            ..
        } = settings;
        let tls = runtime::trust(tls)?;
        let group = groups
            .into_iter()
            .next()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "missing peer group"))?;
        Ok(Self {
            tls,
            group: QualificationPeerGroup {
                placement: group.placement,
                storage: group.storage,
                raft: group.raft,
            },
            connect,
        })
    }

    pub fn group(&self) -> &QualificationPeerGroup {
        &self.group
    }

    /// Build the same bound production peer client as the reopened voter.
    pub async fn connect(
        &self,
        authority: Arc<LocalRootAuthority>,
        target: u64,
        address: &str,
    ) -> io::Result<PeerConnection<Arc<LocalRootAuthority>>> {
        let storage = self.group.storage;
        let guard = PeerFrameGuard::new(
            storage.horizon,
            CanonicalLogCodec::new(storage.entry),
            storage.log,
            &self.group.raft,
        )?;
        // This client only sends empty heartbeats. Keep the envelope at one
        // entry even when the signed host permits larger batches.
        let limits =
            PeerTransportLimits {
                entry: storage.entry,
                snapshot: storage.snapshot,
                max_append_entries: 1,
                max_append_bytes: storage.entry.max_encoded_entry_bytes().map_err(|error| {
                    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
                })? + 8,
                max_chunk_bytes: self
                    .group
                    .raft
                    .snapshot_max_chunk_size
                    .try_into()
                    .map_err(|_| io::Error::other("snapshot chunk size overflow"))?,
                grpc_message_bytes: wire::protobuf::MAX_WIRE_BYTES,
            };
        let crypto = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let identity = ClientIdentity::new(
            self.tls.identity.clone(),
            self.tls.chain.clone(),
            self.tls.roots.clone(),
            crypto.clone(),
        )?;
        let mut network = PeerNetworkFactory::new(
            self.group.placement.clone(),
            authority,
            self.tls.roots.clone(),
            crypto,
            identity,
            guard,
            limits,
            self.connect,
            Arc::new(Semaphore::new(1)),
        )?;
        Ok(network.new_client(target, &BasicNode::new(address)).await)
    }
}

/// Qualification-only hand-off for bounded test operations that remain
/// crate-internal product APIs.
pub async fn propose_genesis(
    host: &mut runtime::BootstrappingHost,
) -> io::Result<meta_protocol::command::TypedResponse> {
    host.propose_genesis().await
}

/// Observe whether the original root group owner is still alive.
pub fn root_weak_owner(
    host: &runtime::BootstrappingHost,
) -> std::sync::Weak<meta_raft::node::RunningGroup> {
    host.weak_owner_for_test()
}

/// Wait on a pending target with the caller's exact bounded read deadline.
pub async fn await_target_activated_until(
    target: &runtime::PendingTargetHost,
    deadline: meta_raft::replica::ReadDeadline,
) -> io::Result<meta_service::peer::VerifiedActivePlacement> {
    target.await_activated_until(deadline).await
}

/// Observe the bounded activation state of a pending target.
pub fn target_ready(target: &runtime::PendingTargetHost) -> bool {
    target.ready_for_test()
}

/// Observe whether the pending target group owner is still alive.
pub fn target_weak_owner(
    target: &runtime::PendingTargetHost,
) -> Option<std::sync::Weak<meta_raft::node::RunningGroup>> {
    target.weak_owner_for_test()
}

/// Share the configured provider I/O budget without exposing host internals.
pub fn provider_budget(host: &runtime::RunningUserHost) -> Arc<Semaphore> {
    host.provider_budget()
}

/// Run bounded recovery qualification without replacing the administrator.
pub async fn qualify_recovery_credential(
    host: &runtime::RunningUserHost,
    credential: [u8; 32],
    deadline: meta_raft::replica::ReadDeadline,
) -> io::Result<meta_service::backup::RootBackupRunResult> {
    host.qualify_recovery_credential(credential, deadline).await
}

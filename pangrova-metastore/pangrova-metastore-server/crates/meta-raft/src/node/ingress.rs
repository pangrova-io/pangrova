//! Verified peer RPC entry points and per-group wire bounds.
use super::{err, RunningGroup};
#[cfg(test)]
use crate::ActualRaft;
use crate::{
    codec::MetaConfig,
    peer::{PeerAuthorizer, PeerFrameGuard},
    replica::{PeerArchiveAuthority, SnapshotData, SnapshotReceive, SnapshotReceiver},
};
use meta_protocol::{
    snapshot::SnapshotLimits, state::GroupPlacementIdentity, storage::entry::EntryLimits,
};
use std::{io, sync::Arc, time::Duration};
pub struct PeerIngress<A> {
    pub(super) group: Arc<RunningGroup>,
    pub(super) authority: A,
    pub(super) archive_authority: Arc<dyn PeerArchiveAuthority>,
}
#[derive(Clone, Copy)]
pub struct PeerTransportLimits {
    pub entry: EntryLimits,
    pub snapshot: SnapshotLimits,
    pub max_append_entries: usize,
    pub max_append_bytes: usize,
    pub max_chunk_bytes: usize,
    pub grpc_message_bytes: usize,
}

/// One validated, bounded private snapshot stream for the exact receiver.
pub struct PeerSnapshotReceive {
    inner: SnapshotReceive,
    vote: openraft::type_config::alias::VoteOf<MetaConfig>,
    meta: openraft::type_config::alias::SnapshotMetaOf<MetaConfig>,
    peer: crate::peer::VerifiedPeer,
    deadline: crate::replica::read::deadline::SnapshotStreamDeadline,
}
impl PeerSnapshotReceive {
    pub async fn write_chunk(mut self, offset: u64, bytes: Vec<u8>) -> io::Result<Self> {
        self.inner = self.inner.chunk(offset, bytes, &mut self.deadline).await?;
        self.deadline.check()?;
        Ok(self)
    }
}

impl PeerTransportLimits {
    pub(super) fn from_owners(
        guard: PeerFrameGuard,
        receiver: &SnapshotReceiver,
    ) -> io::Result<Self> {
        let (entry, max_append_entries, max_append_bytes) = guard.transport_bounds();
        let (snapshot, max_chunk) = receiver.transport_bounds();
        let max_chunk_bytes = usize::try_from(max_chunk).map_err(err)?;
        // Canonical entry payload budget plus bounded protobuf framing/route.
        let append_wire = max_append_entries
            .checked_mul(32)
            .and_then(|n| n.checked_add(max_append_bytes))
            .and_then(|n| n.checked_add(1024))
            .ok_or_else(|| io::Error::other("peer append message bound overflow"))?;
        let manifest_bytes =
            meta_protocol::storage::max_encoded_envelope_bytes(snapshot.max_manifest_bytes)
                .map_err(err)?;
        let member_bytes = meta_protocol::storage::max_encoded_envelope_bytes(
            snapshot.membership.max_payload_bytes,
        )
        .map_err(err)?;
        let snapshot_wire = manifest_bytes
            .checked_add(member_bytes)
            .and_then(|n| n.checked_add(1024))
            .ok_or_else(|| io::Error::other("peer snapshot header bound overflow"))?;
        let chunk_wire = max_chunk_bytes
            .checked_add(32)
            .ok_or_else(|| io::Error::other("peer chunk wire bound overflow"))?;
        Ok(PeerTransportLimits {
            entry,
            snapshot,
            max_append_entries,
            max_append_bytes,
            max_chunk_bytes,
            grpc_message_bytes: append_wire.max(snapshot_wire).max(chunk_wire),
        })
    }
}

impl<A: PeerAuthorizer> PeerIngress<A> {
    /// Actual TLS-authenticated same root voter recovery evidence. This is not
    /// a user query or a remote quorum observation. Host local TLS identity
    /// and absolute deadline are fixed by the original authenticated service.
    pub async fn root_recovery_ack(
        &self,
        context: &A::Context,
        local: crate::replica::LocalRootRecoveryIdentity,
        completed_at: meta_protocol::storage::PersistedLogId,
        backup_commitment: [u8; 32],
        manifest: Vec<u8>,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
        deadline: crate::replica::ReadDeadline,
    ) -> io::Result<meta_protocol::root::genesis::RootGenesisRecoveryAck> {
        let peer = tokio::time::timeout_at(
            deadline.end,
            self.authority.authorize(context, &self.group.placement),
        )
        .await
        .map_err(err)??;
        let backup = crate::replica::read_completed_root_backup(
            &self.group.raft,
            self.group.placement.clone(),
            local.clone(),
            peer.clone(),
            completed_at,
            backup_commitment,
            self.group.limits.snapshot,
            clock.clone(),
            deadline,
        )
        .await?;
        let ack = crate::replica::qualify_root_recovery(
            &self.group.raft,
            self.group.placement.clone(),
            local,
            peer.clone(),
            backup,
            manifest,
            self.archive_authority.clone(),
            self.group.limits.snapshot,
            clock.clone(),
            deadline,
        )
        .await?;
        if tokio::time::timeout_at(
            deadline.end,
            self.authority.authorize(context, &self.group.placement),
        )
        .await
        .map_err(err)??
            != peer
        {
            return Err(io::Error::other("root recovery requester identity changed"));
        }
        let now = clock.now()?;
        if now.nano % 1000 != 0
            || now >= ack.expires
            || deadline.check(now, Some(ack.observed)).is_err()
        {
            return Err(io::Error::other(
                "root recovery local grant expired before peer response",
            ));
        }
        Ok(ack.ack)
    }

    /// Same strict actual voter and immutable provider qualification for a
    /// committed pending scope roster. Not an alternate root-ready proof.
    pub async fn scope_recovery_ack(
        &self,
        context: &A::Context,
        local: crate::replica::LocalRootRecoveryIdentity,
        completed_at: meta_protocol::storage::PersistedLogId,
        backup_commitment: [u8; 32],
        manifest: Vec<u8>,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
        deadline: crate::replica::ReadDeadline,
    ) -> io::Result<meta_protocol::scope::recovery::release::ScopeRecoveryVoterAck> {
        let peer = tokio::time::timeout_at(
            deadline.end,
            self.authority.authorize(context, &self.group.placement),
        )
        .await
        .map_err(err)??;
        let backup = crate::replica::read_completed_root_backup(
            &self.group.raft,
            self.group.placement.clone(),
            local.clone(),
            peer.clone(),
            completed_at,
            backup_commitment,
            self.group.limits.snapshot,
            clock.clone(),
            deadline,
        )
        .await?;
        let ack = crate::replica::qualify_scope_recovery(
            &self.group.raft,
            self.group.placement.clone(),
            local,
            peer.clone(),
            backup,
            manifest,
            self.archive_authority.clone(),
            self.group.limits.snapshot,
            clock.clone(),
            deadline,
        )
        .await?;
        if tokio::time::timeout_at(
            deadline.end,
            self.authority.authorize(context, &self.group.placement),
        )
        .await
        .map_err(err)??
            != peer
        {
            return Err(err("scope recovery requester identity changed"));
        }
        let now = clock.now()?;
        if now.nano % 1000 != 0
            || now >= ack.expires
            || deadline.check(now, Some(ack.observed)).is_err()
        {
            return Err(err(
                "scope recovery local grant expired before peer response",
            ));
        }
        Ok(ack.ack)
    }

    /// Current authenticated root peer only, actual fresh root ReadIndex.
    pub async fn backup_provider_role(
        &self,
        context: &A::Context,
        cert: [u8; 32],
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> io::Result<(
        meta_protocol::storage::PersistedLogId,
        meta_protocol::receipt::archive::transfer::ProviderIdentity,
    )> {
        let peer = tokio::time::timeout_at(
            deadline.end,
            self.authority.authorize(context, &self.group.placement),
        )
        .await
        .map_err(err)??;
        if peer.role != crate::peer::PeerRole::Voter {
            return Err(io::Error::other("original root voter role required"));
        }
        let result = self
            .group
            .current_backup_provider(cert, deadline, clock.clone())
            .await?;
        if tokio::time::timeout_at(
            deadline.end,
            self.authority.authorize(context, &self.group.placement),
        )
        .await
        .map_err(err)??
            != peer
        {
            return Err(io::Error::other("provider role current requester changed"));
        }
        deadline
            .check(clock.now()?, None)
            .map_err(|_| io::Error::other("backup provider role deadline"))?;
        Ok(result)
    }

    /// Dedicated remote nonroot authority read. This is not the same-group
    /// peer RPC authorizer: the one actual current root selected directory
    /// checks the requester's original enrolled placement and TLS identity.
    pub async fn directory_placement(
        &self,
        requester: GroupPlacementIdentity,
        process: Vec<u8>,
        certificate: [u8; 32],
        local: crate::replica::LocalRootRecoveryIdentity,
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> Result<crate::replica::DirectoryPlacementObservation, crate::replica::ReadFailure> {
        crate::replica::read_authorized_directory_placement(
            &self.group.raft,
            requester,
            process,
            certificate,
            self.group.placement.clone(),
            local.process_incarnation,
            local.certificate_sha256,
            crate::replica::DirectoryPlacementMode::Current,
            deadline,
            clock,
        )
        .await
    }
    pub async fn pending_directory_placement(
        &self,
        requester: GroupPlacementIdentity,
        process: Vec<u8>,
        certificate: [u8; 32],
        local: crate::replica::LocalRootRecoveryIdentity,
        root_created: meta_protocol::storage::PersistedLogId,
        manifest_sha256: [u8; 32],
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> Result<crate::replica::DirectoryPlacementObservation, crate::replica::ReadFailure> {
        crate::replica::read_authorized_directory_placement(
            &self.group.raft,
            requester,
            process,
            certificate,
            self.group.placement.clone(),
            local.process_incarnation,
            local.certificate_sha256,
            crate::replica::DirectoryPlacementMode::Pending {
                root_created,
                manifest_sha256,
            },
            deadline,
            clock,
        )
        .await
    }

    pub async fn group_bootstrap_applied(
        &self,
        verified: meta_protocol::group::provision::VerifiedPendingGroupBootstrap,
        local: crate::replica::LocalRootRecoveryIdentity,
    ) -> io::Result<meta_protocol::group::provision::GroupBootstrapAck> {
        crate::replica::local_group_bootstrap_ack(
            &self.group.raft,
            self.group.placement.clone(),
            verified,
            local,
        )
        .await
    }
    pub fn transport_limits(&self) -> io::Result<PeerTransportLimits> {
        Ok(self.group.limits)
    }
    /// The peer transport may request only the original root applied
    /// witness. Actual caller authority must be current before and after
    /// selected durable read; this cannot grant user permissions.
    pub async fn root_genesis_applied(
        &self,
        context: &A::Context,
        signed: [u8; 32],
        genesis: [u8; 32],
        membership: [u8; 32],
        id: meta_protocol::storage::PersistedLogId,
    ) -> io::Result<(
        meta_protocol::root::genesis::RootGenesisAppliedAck,
        meta_protocol::storage::PersistedLogId,
    )> {
        let peer = self
            .authority
            .authorize(context, &self.group.placement)
            .await?;
        if peer.role != crate::peer::PeerRole::Voter || peer.membership_log_id.index != 0 {
            return Err(io::Error::other("original root voter authority required"));
        }
        let ack = crate::replica::local_root_genesis_ack(
            &self.group.raft,
            &self.group.placement,
            signed,
            genesis,
            membership,
            id,
        )
        .await?;
        if self
            .authority
            .authorize(context, &self.group.placement)
            .await?
            != peer
        {
            return Err(io::Error::other(
                "root voter authority changed during applied witness",
            ));
        }
        Ok((ack, peer.membership_log_id))
    }
    pub async fn append(
        &self,
        context: &A::Context,
        request: openraft::raft::AppendEntriesRequest<MetaConfig>,
    ) -> io::Result<openraft::raft::AppendResult<MetaConfig>> {
        let peer = self
            .authority
            .authorize(context, &self.group.placement)
            .await?;
        self.group
            .guard
            .append(&self.group.placement, &peer, &request)?;
        self.group.require_initial_append(&request)?;
        self.group.raft.append_entries(request).await.map_err(err)
    }
    pub async fn vote(
        &self,
        context: &A::Context,
        request: openraft::raft::VoteRequest<MetaConfig>,
    ) -> io::Result<openraft::raft::VoteResponse<MetaConfig>> {
        let peer = self
            .authority
            .authorize(context, &self.group.placement)
            .await?;
        self.group
            .guard
            .vote(&self.group.placement, &peer, &request)?;
        self.group.raft.vote(request).await.map_err(err)
    }
    pub async fn pre_vote(
        &self,
        context: &A::Context,
        request: openraft::raft::VoteRequest<MetaConfig>,
    ) -> io::Result<openraft::raft::VoteResponse<MetaConfig>> {
        let peer = self
            .authority
            .authorize(context, &self.group.placement)
            .await?;
        self.group
            .guard
            .vote(&self.group.placement, &peer, &request)?;
        self.group.raft.pre_vote(request).await.map_err(err)
    }
    /// Authorize exact header before any network staging allocation. The
    /// service must bound gRPC message sizes and absolute stream deadline.
    pub async fn begin_snapshot(
        &self,
        context: &A::Context,
        vote: openraft::type_config::alias::VoteOf<MetaConfig>,
        meta: openraft::type_config::alias::SnapshotMetaOf<MetaConfig>,
        manifest: Vec<u8>,
        bytes: u64,
        sha: [u8; 32],
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> io::Result<PeerSnapshotReceive> {
        let mut deadline =
            crate::replica::read::deadline::SnapshotStreamDeadline::new(deadline, clock);
        let peer = deadline
            .wait(
                self.authority.authorize(context, &self.group.placement),
                "snapshot initial peer authorization deadline",
            )
            .await?;
        self.group
            .guard
            .snapshot(&self.group.placement, &peer, &vote, &meta)?;
        self.group
            .state
            .require_snapshot_ingress(self.group.receiver.db_for_startup(), &mut deadline)
            .await?;
        let inner = self
            .group
            .receiver
            .begin(&meta, manifest, bytes, sha, &mut deadline)
            .await?;
        deadline.check()?;
        Ok(PeerSnapshotReceive {
            inner,
            vote,
            meta,
            peer,
            deadline,
        })
    }
    pub async fn finish_snapshot(
        &self,
        context: &A::Context,
        mut receive: PeerSnapshotReceive,
    ) -> io::Result<openraft::raft::SnapshotResponse<MetaConfig>> {
        if !self.group.receiver.same_owner(receive.inner.receiver()) {
            return Err(io::Error::other(
                "snapshot stream belongs to another physical receiver",
            ));
        }
        let finalization = &mut receive.deadline;
        let peer = finalization
            .wait(
                self.authority.authorize(context, &self.group.placement),
                "snapshot finalization peer deadline",
            )
            .await?;
        if peer != receive.peer {
            return Err(io::Error::other(
                "snapshot source authority changed during transfer",
            ));
        }
        self.group
            .guard
            .snapshot(&self.group.placement, &peer, &receive.vote, &receive.meta)?;
        let mut data = receive
            .inner
            .finish(
                self.group.placement.clone(),
                peer.clone(),
                self.archive_authority.clone(),
                finalization,
            )
            .await?;
        finalization.check()?;
        // Revalidate actual current authority after disk verification as well.
        let current = finalization
            .wait(
                self.authority.authorize(context, &self.group.placement),
                "snapshot finalization peer deadline",
            )
            .await?;
        if current != peer {
            return Err(io::Error::other(
                "snapshot source authority changed after verification",
            ));
        }
        finalization.check()?;
        data.advance_stream_deadline(finalization)?;
        self.group
            .raft
            .install_full_snapshot(
                receive.vote,
                openraft::type_config::alias::SnapshotOf::<MetaConfig, SnapshotData> {
                    meta: receive.meta,
                    snapshot: data,
                },
            )
            .await
            .map_err(err)
    }
    pub async fn wait_for_recovery(&self, timeout: Duration) -> io::Result<()> {
        self.group.wait_for_recovery(timeout).await
    }
    pub async fn shutdown(&self) -> io::Result<()> {
        self.group.shutdown().await
    }
    #[cfg(test)]
    pub(crate) fn qualification_raft(&self) -> ActualRaft {
        self.group.qualification_raft()
    }
    #[cfg(test)]
    pub(crate) fn qualification_group(&self) -> Arc<RunningGroup> {
        self.group.clone()
    }
    #[cfg(test)]
    pub(crate) async fn qualification_hold_proposal_gate(
        &self,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        self.group.proposal_gate.clone().lock_owned().await
    }
    #[cfg(test)]
    pub(crate) async fn qualification_capacity(&self) -> io::Result<(u64, u64, u64, u64)> {
        self.group
            .log_read
            .observed_retention_capacity()
            .await?
            .ok_or_else(|| err("actual signed capacity absent"))
    }
    #[cfg(test)]
    pub(crate) async fn qualification_receipt_capacity(
        &self,
        command: meta_protocol::command::TypedCommand,
        deadline: crate::replica::ReadDeadline,
    ) -> io::Result<()> {
        let credit = self
            .group
            .state
            .receipt_capacity_credit(
                self.group.receiver.db_for_startup(),
                command.clone(),
                deadline,
            )
            .await?;
        let capacity = self
            .group
            .log_read
            .root_control_capacity(&command, credit)
            .await?
            .ok_or_else(|| err("actual signed receipt capacity absent"))?;
        if capacity.receipt_fence().is_none() {
            return Err(err(
                "actual receipt transition lacks exact conditional fence",
            ));
        }
        capacity.require(
            self.group
                .limits
                .entry
                .max_encoded_entry_bytes()
                .map_err(err)?,
            false,
        )
    }
    #[cfg(test)]
    pub(crate) fn qualification_peer_queue<B: PeerAuthorizer>(
        &self,
        authority: B,
    ) -> PeerIngress<B> {
        self.group
            .bind_peer_authority(authority, self.archive_authority.clone())
    }
}

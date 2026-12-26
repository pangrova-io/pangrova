//! Capabilities consumed by the three archive paths. The host injects one
//! provider instance. Holding a permit alone never authorizes an object read.
use super::{
    read_deadline::ReadDeadline, LocalRootRecoveryIdentity, ReceiptAdmissionObservationClock,
    ReceiptAdmissionSelection, RootRecoveryArchiveSession, SnapshotArchiveSession,
};
use crate::peer::VerifiedPeer;
use meta_protocol::{
    group_recovery_floor::GroupRecoveryFloor,
    receipt_archive_model::index_pages::WitnessedArchiveReader, snapshot_model::SnapshotManifest,
    state_model::GroupPlacementIdentity,
};
use std::{io, sync::Arc};
use tokio::sync::Semaphore;

/// All consumers share this bounded provider pool. Reverse ReadIndex calls
/// must still be able to use the separate Raft and host pools.
pub trait ProviderIoBudget: Send + Sync {
    fn provider_io_permits(&self) -> Arc<Semaphore>;
}

/// Only a current cold miss on the same owner, selection cut and clock.
pub trait ReceiptAdmissionAuthority: ProviderIoBudget {
    fn open_receipt_admission(
        &self,
        target: &GroupPlacementIdentity,
        selected: ReceiptAdmissionSelection,
        deadline: ReadDeadline,
        clock: Arc<ReceiptAdmissionObservationClock>,
    ) -> io::Result<Box<dyn WitnessedArchiveReader + Send>>;
}

/// Authorize only the snapshot submitted by this verified peer.
pub trait SnapshotInstallAuthority: ProviderIoBudget {
    fn open_snapshot_install(
        &self,
        target: &GroupPlacementIdentity,
        peer: &VerifiedPeer,
        manifest: &SnapshotManifest,
        deadline: ReadDeadline,
    ) -> io::Result<Box<dyn SnapshotArchiveSession>>;
}

/// Recovery reads use an exact immutable version. An incoming snapshot
/// session cannot be substituted for either recovery operation.
pub trait RootRecoveryAuthority: ProviderIoBudget {
    fn open_root_recovery(
        &self,
        target: &GroupPlacementIdentity,
        peer: &VerifiedPeer,
        manifest: &SnapshotManifest,
        deadline: ReadDeadline,
    ) -> io::Result<Box<dyn RootRecoveryArchiveSession>>;

    fn open_floor_recovery(
        &self,
        target: &GroupPlacementIdentity,
        local: &LocalRootRecoveryIdentity,
        floor: &GroupRecoveryFloor,
        deadline: ReadDeadline,
    ) -> io::Result<Box<dyn RootRecoveryArchiveSession>>;
}

/// The peer listener handles incoming snapshots and recovery attestations.
pub trait PeerArchiveAuthority: SnapshotInstallAuthority + RootRecoveryAuthority {}
impl<T: SnapshotInstallAuthority + RootRecoveryAuthority> PeerArchiveAuthority for T {}

/// The live group hydrates its floor and checks cold receipt admission.
/// It has no capability to accept an incoming snapshot.
pub trait GroupArchiveAuthority: RootRecoveryAuthority + ReceiptAdmissionAuthority {}
impl<T: RootRecoveryAuthority + ReceiptAdmissionAuthority> GroupArchiveAuthority for T {}

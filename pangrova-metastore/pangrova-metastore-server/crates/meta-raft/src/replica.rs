//! One OpenRaft replica owns the applied position, linearizable reads,
//! physical commits and snapshot installation. Deterministic decisions
//! belong to meta-state-machine, which stages changes in the same batch.
mod apply;
pub(crate) mod archive {
    pub(crate) mod admission;
    pub(super) mod authority;
    pub(crate) mod coverage;
    pub(crate) mod provider;
    #[cfg(test)]
    mod tests;
}
mod authority {
    pub(super) mod selection;
    pub(super) mod snapshot;
}
pub(crate) mod coordinator {
    pub(crate) mod catalog;
    pub(crate) mod membership;
}
pub(crate) mod directory {
    pub(crate) mod readiness;
    pub(crate) mod route;
}
pub(crate) mod execution {
    pub(super) mod anchor;
    pub(crate) mod owner;
    pub(super) mod snapshot;
    #[cfg(test)]
    pub(crate) mod tests;
}
pub(crate) mod query {
    pub(crate) mod journal;
    pub(super) mod snapshot;
}
pub(crate) mod root {
    pub(crate) mod backup;
    pub(super) mod capture;
    pub(crate) mod control;
    pub(crate) mod emergency;
    pub(crate) mod group;
    pub(crate) mod maintenance;
    #[cfg(test)]
    pub(crate) mod recovery;
    #[cfg(not(test))]
    pub(super) mod recovery;
    pub(crate) mod scope;
    pub(crate) mod snapshot_slot;
}
pub(crate) mod source {
    pub(crate) mod authority;
    pub(crate) mod bootstrap;
    pub(crate) mod generation;
    pub(crate) mod compaction;
    pub(crate) mod maintenance;
    pub(crate) mod ai_model;
    pub(crate) mod embedding;
    pub(crate) mod file;
    pub(crate) mod security_audit;
    pub(crate) mod training;
    pub(crate) mod feature;
    pub(super) mod snapshot;
    pub(crate) mod stream;
    #[cfg(test)]
    mod tests {
        mod archive;
        mod catalog_acl;
        mod iceberg;
    }
}
pub mod shuffle;
pub(crate) mod task {
    #[cfg(test)]
    pub(super) mod tests;
    pub(crate) mod window;
}
pub(crate) mod worker {
    pub(crate) mod mutation;
    pub(crate) mod peer;
    pub(crate) mod registry;
    pub(crate) mod telemetry;
    #[cfg(test)]
    pub(super) mod tests;
    pub(super) mod view;
}
pub(crate) mod read;
pub(crate) mod snapshot;

pub use archive::authority::{
    GroupArchiveAuthority, PeerArchiveAuthority, ProviderIoBudget, ReceiptAdmissionAuthority,
    RootRecoveryAuthority, SnapshotInstallAuthority,
};
pub use meta_state_machine::ApplyLimits;
pub(crate) use read::LocalReplicaReader;
#[cfg(test)]
pub(crate) use snapshot::qualification_grant_batch_bytes;
pub(crate) use snapshot::{physical_identity, SnapshotReceive, SnapshotReceiver};
pub use snapshot::{
    RootBackupPlan, RootRecoveryCapture, SnapshotAdvertisementSource, SnapshotArchiveSession,
    SnapshotBuilder, SnapshotData, SnapshotGrantIdentity, SnapshotRuntimeLimits,
};

pub use execution::anchor::{AnchorOutcome, AnchorRequest};
pub use query::journal::{
    DeliveryQuery, DeliveryRead, JournalAcceptanceRead, JournalClaimIdentity, JournalReadCut,
    JournalTransferReadPurpose, QueryAuditListing, QueryAuditPage,
    QueryJournalAcceptanceObservation, QueryJournalAcceptanceReadIntent,
    QueryJournalAcceptanceSelector, QueryJournalAcceptedFrameIdentity,
    QueryJournalAcceptedFrameObservation, QueryJournalOriginal, QueryJournalTransferObservation,
    QueryJournalTransferReadIntent, SelectedJournalClaim, SelectedQueryJournalAcceptance,
};
pub use read::deadline::{
    DeadlineFailure, ReadDeadline, RecoveryMaintenanceWindow, RECOVERY_MAINTENANCE_POLL_MILLIS,
};
pub use read::{
    check_publication, install_read_diagnostics, OperationClock, ReadDiagnostic, ReadFailure,
    ReadPublication, TrustedReadClock,
};

pub(crate) use authority::selection::{
    local_root_genesis_ack, read_authorized_current_anchor, read_directory_group,
    read_directory_scope,
};

pub(crate) use root::recovery::{qualify_root_recovery, qualify_scope_recovery};
pub use root::recovery::{
    LocalRootRecoveryIdentity, RootBackupSessionFacts, RootRecoveryArchiveSession,
    RootRecoveryBackupReader,
};

pub use root::control::RootControlOperationStatus;
pub(crate) use root::recovery::read_completed_root_backup;

pub(crate) use root::recovery::root_backup_session_cut;

pub use root::capture::RootBackupRecoveryStatus;
pub(crate) use root::capture::{capture_ready_root, recovery_status};

#[derive(Clone, Debug)]
pub struct RootBackupActionResult {
    pub id: meta_protocol::storage::PersistedLogId,
    pub outcome: meta_protocol::receipt::archive::control::ArchiveControlOutcome,
}

pub use authority::selection::DirectoryPlacementObservation;
pub(crate) use authority::selection::{
    local_group_bootstrap_ack, read_authorized_directory_placement, DirectoryPlacementMode,
};

pub use coordinator::catalog::{
    CatalogBaselineCapture, CatalogBaselineRecord, CatalogCacheActor,
    CatalogConfigPolicyObservation, CatalogInvalidationCapture,
};
pub use coordinator::membership::{
    CoordinatorOperationStatus, CurrentCoordinatorEndpoint, CurrentCoordinatorEnrollment,
};
pub use execution::owner::{ExecutionOperationStatus, ExecutionOwnership, LeadershipObservation};
pub use meta_state_machine::source::{
    CatalogAclCheck, EffectiveCatalogAcl, FileAclCheck, FileAclObject, WorkerExecutionProofIntent,
};
pub use root::group::{PendingRootGroupActivation, RootGroupObservation, RootGroupStatus};
pub use source::authority::worker::{SignedReadTaskApproval, WorkerExecutionAuthorityObservation};
pub use source::authority::{
    CatalogAclReadObservation, CurrentSourceActorObservation, OriginalSqlSessionRead,
    SelectedSqlSessionObservation, SourceAuthorityOriginal, SourceAuthorityStatus,
    SourceSelectedObservation, TenantMembershipObservation, TenantMembershipRead,
};
pub use source::bootstrap::{CatalogConfigQualificationOriginal, SourceBootstrapStatus};
pub use source::file::SelectedFileRegistryObservation;
pub use task::window::TaskWindowOperationStatus;
pub use worker::mutation::WorkerOperationStatus;
pub use worker::peer::{
    WorkerPeerIdentityObservation, WorkerPrivatePeerRequest, WorkerTelemetryRequest,
};
pub use worker::registry::{
    WorkerAuthorizedPoint, WorkerAuthorizedWatch, WorkerListRequest, WorkerListSession,
    WorkerPointAuthorization, WorkerPointRequest, WorkerReadActorIdentity, WorkerRegistryPage,
    WorkerWatchRequest,
};
pub use worker::telemetry::{WorkerTelemetryReadAuthorization, WorkerTelemetryReadMember};
pub use worker::view::{
    WorkerListLimits, WorkerObservation, WorkerPage, WorkerPoint, WorkerReadRevision,
    WorkerWatchPage,
};

pub use root::scope::{RootScopeRecoveryState, RootScopeStatus};
pub use root::snapshot_slot::{
    RootSnapshotPendingAttempt, RootSnapshotSlot, RootSnapshotSlotObservation,
    RootSnapshotSlotVersion, RootSnapshotVersionDetails,
};

pub use directory::route::ResolvedScopeRoute;

pub use archive::admission::{
    ReceiptAdmissionPreflight, ReceiptAdmissionRangeClaim, ReceiptAdmissionRequest,
    ReceiptAdmissionResult, ReceiptAdmissionSelection,
};

use crate::codec::MetaConfig;
use futures_util::Stream;
use openraft::{
    storage::{EntryResponder, RaftStateMachine},
    type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf},
    OptionalSend,
};
use std::{io, sync::Arc};

/// The applied side of one OpenRaft group. Snapshot installation and
/// application share a single serialized physical owner.
pub struct RaftReplica {
    core: apply::ApplyCore,
    snapshots: Arc<snapshot::SnapshotOwner>,
}

impl RaftStateMachine<MetaConfig> for RaftReplica {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = SnapshotBuilder;
    async fn applied_state(
        &mut self,
    ) -> io::Result<(Option<LogIdOf<MetaConfig>>, StoredMembershipOf<MetaConfig>)> {
        self.core.applied_state().await
    }
    // Keep the one actual ApplyCore stream future off the upstream
    // caller's suspended stack. No extra task, stream buffering or owner;
    // each durable response is still sent by the same core.
    #[inline(never)]
    fn apply<Strm>(
        &mut self,
        entries: Strm,
    ) -> impl std::future::Future<Output = io::Result<()>> + Send
    where
        Strm: Stream<Item = Result<EntryResponder<MetaConfig>, io::Error>> + Unpin + OptionalSend,
    {
        // A non-async producer constructs the box before returning. Using
        // async { Box::pin(...).await } would retain its construction
        // temporary in the enclosing caller's poll stack.
        Box::pin(self.core.apply(entries))
    }
    async fn try_create_snapshot_builder(&mut self, force: bool) -> Option<Self::SnapshotBuilder> {
        match self.builder().await {
            Ok(builder) => builder,
            // Actual provider/floor currently unavailable must not create a
            // fake selected snapshot. Keep logs retained until legitimate
            // recovery qualification; a forced request returns exact error.
            Err(error) => force.then(|| self.failed_snapshot(error)),
        }
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        match self.builder().await {
            Ok(Some(builder)) => builder,
            Ok(None) => self.failed_snapshot(io::Error::new(
                io::ErrorKind::InvalidData,
                "actual group recovery floor not qualified for snapshot selection",
            )),
            Err(error) => self.failed_snapshot(error),
        }
    }
    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<MetaConfig>,
        data: Self::SnapshotData,
    ) -> io::Result<()> {
        let owner = self.snapshots.clone();
        let meta = meta.clone();
        self.core
            .run(move |inner| owner.install(inner, &meta, data))
            .await
    }
    async fn get_current_snapshot(
        &mut self,
    ) -> io::Result<Option<SnapshotOf<MetaConfig, Self::SnapshotData>>> {
        let owner = self.snapshots.clone();
        self.core
            .run(move |inner| owner.selected_snapshot(inner))
            .await
    }
}

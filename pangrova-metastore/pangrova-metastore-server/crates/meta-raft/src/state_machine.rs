mod apply;
pub(crate) mod archive {
    pub(crate) mod admission;
    pub(super) mod authority;
    pub(crate) mod coverage;
    pub(crate) mod provider;
    #[cfg(test)]
    mod scope_tests;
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
pub mod query {
    pub mod journal;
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
    pub(crate) mod file;
    pub(super) mod snapshot;
    #[cfg(test)]
    mod tests {
        mod archive;
        mod catalog_acl;
        mod iceberg;
    }
}
pub(crate) mod task {
    #[cfg(test)]
    pub(super) mod tests;
    pub(crate) mod window;
}
pub(crate) mod worker {
    pub(crate) mod mutation;
    pub(crate) mod peer;
    pub(super) mod projection;
    pub(crate) mod registry;
    pub(crate) mod telemetry;
    #[cfg(test)]
    pub(super) mod tests;
}
pub mod read;
pub(crate) mod snapshot;

pub use archive::authority::{
    GroupArchiveAuthority, PeerArchiveAuthority, ProviderIoBudget, ReceiptAdmissionAuthority,
    RootRecoveryAuthority, SnapshotInstallAuthority,
};
pub use meta_state_machine::ApplyLimits;
pub(crate) use read::StartupStateReader;
#[cfg(test)]
pub(crate) use snapshot::qualification_grant_batch_bytes;
pub(crate) use snapshot::{physical_identity, SnapshotReceive, SnapshotReceiver};
pub use snapshot::{
    RootBackupPlan, RootRecoveryCapture, SnapshotAdvertisementSource, SnapshotArchiveSession,
    SnapshotBuilder, SnapshotData, SnapshotGrantIdentity, SnapshotRuntimeLimits, StateMachine,
};

pub use execution::anchor::{AnchorOutcome, AnchorRequest};
pub use read::{
    check_publication, install_read_diagnostics, OperationClock, ReadDiagnostic, ReadFailure,
    ReadPublication, TrustedReadClock,
};

pub(crate) use authority::selection::{
    local_root_genesis_ack, local_root_peer_descriptor, read_authorized_current_anchor,
    read_directory_group, read_directory_scope,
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
pub use coordinator::membership::{CoordinatorOperationStatus, CurrentCoordinatorEnrollment};
pub use execution::owner::{ExecutionOperationStatus, ExecutionOwnership};
pub use meta_state_machine::source::{
    CatalogAclCheck, EffectiveCatalogAcl, FileAclCheck, FileAclObject, WorkerExecutionProofIntent,
};
pub use root::group::{PendingRootGroupActivation, RootGroupObservation, RootGroupStatus};
pub use source::authority::worker::WorkerExecutionAuthorityObservation;
pub use source::authority::{
    CatalogAclReadObservation, CurrentSourceActorObservation, OriginalSqlSessionRead,
    SelectedSqlSessionObservation, SourceAuthorityOriginal, SourceAuthorityStatus,
    SourceSelectedObservation,
};
pub use source::bootstrap::{CatalogConfigQualificationOriginal, SourceBootstrapStatus};
pub use source::file::SelectedFileRegistryObservation;
pub use task::window::TaskWindowOperationStatus;
pub use worker::mutation::WorkerOperationStatus;
pub use worker::peer::{
    WorkerPeerIdentityObservation, WorkerPrivatePeerRequest, WorkerTelemetryRequest,
};
pub use worker::projection::{
    WorkerListLimits, WorkerObservation, WorkerPage, WorkerPoint, WorkerReadRevision,
    WorkerWatchPage,
};
pub use worker::registry::{
    WorkerAuthorizedPoint, WorkerAuthorizedWatch, WorkerListRequest, WorkerListSession,
    WorkerPointAuthorization, WorkerPointRequest, WorkerReadActorIdentity, WorkerRegistryPage,
    WorkerWatchRequest,
};
pub use worker::telemetry::{WorkerTelemetryReadAuthorization, WorkerTelemetryReadMember};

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

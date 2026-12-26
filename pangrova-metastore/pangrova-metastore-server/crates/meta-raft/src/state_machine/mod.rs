mod apply_core;
mod snapshot_lifecycle;
mod archive_authority;
pub use archive_authority::{
    GroupArchiveAuthority, PeerArchiveAuthority, ProviderIoBudget, ReceiptAdmissionAuthority,
    RootRecoveryAuthority, SnapshotInstallAuthority,
};
mod snapshot_install_data;
pub use snapshot_install_data::{SnapshotAdvertisementSource,SnapshotData,SnapshotArchiveSession,SnapshotGrantIdentity};
pub use snapshot_lifecycle::{StateMachine,SnapshotBuilder,SnapshotRuntimeLimits};
#[cfg(test)]
pub(crate) use snapshot_lifecycle::qualification_grant_batch_bytes;
pub use meta_state_machine::ApplyLimits;
pub(crate) use snapshot_lifecycle::{physical_identity,StartupStateReader,SnapshotReceiver,SnapshotReceive};

#[cfg(test)]
mod native_qualification;

#[cfg(test)]
mod task_window_native;

#[cfg(test)]
mod read_index_qualification;
pub mod read_deadline;
mod read;
mod current_anchor_read;
pub use read::{ReadPublication,check_publication,install_read_diagnostics,ReadDiagnostic,ReadFailure,TrustedReadClock};
pub use current_anchor_read::{AnchorRequest,AnchorOutcome};

#[cfg(test)]
mod worker_state_native_qualification;

mod worker_read;

mod authority_read;
pub(crate) mod target_readiness;
pub(crate) use authority_read::{read_authorized_current_anchor,local_root_peer_descriptor,local_root_genesis_ack,read_directory_group,read_directory_scope};

mod authority_snapshot;
mod execution_owner_snapshot;
mod query_journal_snapshot;
mod source_generation_snapshot;

#[cfg(test)]
pub(crate) mod snapshot_install_qualification;

#[cfg(test)]
pub(crate) mod snapshot_admin_qualification;

mod root_recovery_local;
pub use root_recovery_local::{RootRecoveryArchiveSession,RootRecoveryBackupReader,LocalRootRecoveryIdentity,RootBackupSessionFacts};
pub(crate) use root_recovery_local::{qualify_root_recovery,qualify_scope_recovery};

pub(crate) mod root_control_read;
pub(crate) mod root_backup_read;

pub use root_control_read::RootControlOperationStatus;
pub(crate) use root_recovery_local::read_completed_root_backup;

pub(crate) use root_recovery_local::root_backup_session_cut;

mod root_recovery_capture;
pub(crate) mod root_emergency_read;
pub(crate) mod floor_maintenance_read;
pub(crate) use root_recovery_capture::{capture_ready_root,recovery_status};
pub use root_recovery_capture::RootBackupRecoveryStatus;
pub use snapshot_lifecycle::{RootBackupPlan,RootRecoveryCapture};

#[derive(Clone,Debug)]
pub struct RootBackupActionResult{pub id:meta_protocol::storage_model::PersistedLogId,pub outcome:meta_protocol::receipt::archive::control::ArchiveControlOutcome}

pub use authority_read::DirectoryPlacementObservation;
pub(crate) use authority_read::{DirectoryPlacementMode,read_authorized_directory_placement,local_group_bootstrap_ack};

#[cfg(test)]
pub(crate) mod execution_domain_native;

#[cfg(test)]
pub(crate) use root_recovery_local::tests as root_native_fixture;

pub(crate) mod worker_registry_read;
pub(crate) mod worker_telemetry_read;
pub(crate) mod worker_peer_read;
pub use worker_registry_read::{WorkerReadActorIdentity,WorkerPointRequest,WorkerPointAuthorization,WorkerAuthorizedPoint,WorkerListRequest,WorkerListSession,WorkerRegistryPage,WorkerWatchRequest,WorkerAuthorizedWatch};
pub use worker_peer_read::{WorkerTelemetryRequest,WorkerPrivatePeerRequest,WorkerPeerIdentityObservation};
pub use worker_telemetry_read::{WorkerTelemetryReadAuthorization,WorkerTelemetryReadMember};
pub use worker_read::{WorkerReadRevision,WorkerPoint,WorkerObservation,WorkerListLimits,WorkerPage,WorkerWatchPage};
pub(crate) mod worker_mutation_read;
pub use worker_mutation_read::WorkerOperationStatus;
pub(crate) mod coordinator_membership_read;
pub use coordinator_membership_read::{CurrentCoordinatorEnrollment,CoordinatorOperationStatus};
pub(crate) mod coordinator_catalog_read;
pub use coordinator_catalog_read::{CatalogCacheActor,CatalogBaselineCapture,CatalogBaselineRecord,CatalogInvalidationCapture,CatalogConfigPolicyObservation};
pub(crate) mod execution_owner_read;
pub(crate) mod task_window_read;
pub use execution_owner_read::{ExecutionOperationStatus,ExecutionOwnership};
pub use task_window_read::TaskWindowOperationStatus;
pub(crate) mod root_scope_read;
pub(crate) mod root_snapshot_slot_read;
pub(crate) mod root_group_read;
pub use root_group_read::{RootGroupStatus,RootGroupObservation,PendingRootGroupActivation};
pub(crate) mod source_bootstrap_read;
pub use source_bootstrap_read::{SourceBootstrapStatus,CatalogConfigQualificationOriginal};
pub mod query_journal_read;
pub(crate) mod source_authority_read;
pub(crate) mod source_file_read;
pub use source_file_read::SelectedFileRegistryObservation;
pub use source_authority_read::worker_execution_authority_raft::WorkerExecutionAuthorityObservation;
pub use meta_state_machine::{WorkerExecutionProofIntent,CatalogAclCheck,EffectiveCatalogAcl,FileAclCheck,FileAclObject};
pub use source_authority_read::{SourceAuthorityOriginal,SourceAuthorityStatus,SourceSelectedObservation,CurrentSourceActorObservation,OriginalSqlSessionRead,SelectedSqlSessionObservation,CatalogAclReadObservation};

pub use root_scope_read::{RootScopeStatus,RootScopeRecoveryState};
pub use root_snapshot_slot_read::{RootSnapshotPendingAttempt,RootSnapshotSlot,RootSnapshotSlotObservation,RootSnapshotSlotVersion,RootSnapshotVersionDetails};

#[cfg(test)] mod archive_positive_native_qualification;
#[cfg(test)] mod scoped_archive_qualification;
#[cfg(test)] mod source_archive_qualification;
#[cfg(test)] mod source_catalog_acl_qualification;
#[cfg(test)] mod managed_iceberg_catalog_qualification;

pub(crate) mod directory_route_read;
pub use directory_route_read::ResolvedScopeRoute;

pub(crate) mod coverage_extension_read;

pub(crate) mod receipt_archive_provider_read;

pub(crate) mod receipt_admission_read;
pub use receipt_admission_read::{ReceiptAdmissionRequest,ReceiptAdmissionSelection,ReceiptAdmissionResult,ReceiptAdmissionRangeClaim,ReceiptAdmissionPreflight,ReceiptAdmissionObservationClock};

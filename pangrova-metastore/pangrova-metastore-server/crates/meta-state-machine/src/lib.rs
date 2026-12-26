//! Single deterministic committed domain transition and closure owner.
//! No Raft, network, clock generation or independent storage commit.
mod typed_apply;
mod worker_apply;
mod worker_snapshot;

pub use typed_apply::{ApplyLimits,stage};
pub use worker_apply::WorkerApplyLimits;
pub use worker_snapshot::{WorkerSnapshotProof,require_member,require_retired_relationship};

mod archive_admission_apply;
mod archive_apply;
mod archive_control_apply;
pub use archive_control_apply::{select_coverage_extension,select_coverage_extension_after_admit,select_coverage_current_read,select_coverage_maintenance,SelectedCoverageMaintenance,CoverageExtensionPurpose,SelectedCoverageExtension,SelectedCoverageRead};
mod watch_stage;
pub use archive_admission_apply::{decide_selected,OperationIdentity,select_current_archive_read,SelectedArchiveRead};

mod root_actor_apply;

pub mod root_genesis_apply;

mod snapshot_admin_apply;
pub use snapshot_admin_apply::{require_current_admin,require_current_scoped_admin,require_qualified_recovery_admin,AdminPreimages};

mod root_backup_apply;
pub mod scope_recovery_roster_apply;
pub use root_backup_apply::{require_capture_grants,require_floor_read_grants};
mod root_admin_apply;
mod root_scope_apply;

mod coordinator_membership_apply;

mod root_recovery_anchor_apply;
pub mod scope_recovery_apply;

pub mod execution_owner_apply;

pub mod task_window_apply;

pub mod source_authority_apply;
mod file_registry;
pub use file_registry::read_file_registry;
pub use source_authority_apply::worker_execution_authority_read::{WorkerExecutionProofIntent,SelectedWorkerExecutionProof,read_worker_execution_authority};
pub use source_authority_apply::{qualify_source_transport,prepare_original_task_selection,read_catalog_config_transfer,read_source_query_admission,read_source_sql_session,read_source_sql_open_receipt,read_catalog_acl,read_managed_iceberg_catalog,read_file_acl,CatalogAclCheck,EffectiveCatalogAcl};
pub use meta_protocol::source_acl_model::{FileAclCheck,FileAclObject};

pub mod source_bootstrap_apply;

pub mod source_scope_activation;

pub mod source_snapshot;

pub mod source_bootstrap_root_apply;

pub mod root_group_apply;

pub mod root_emergency_apply;

pub mod catalog_baseline_scan;

pub mod catalog_invalidation_scan;

pub use execution_owner_apply::{require_execution_policy,require_bulk_renewal_policy};
pub use worker_apply::verify_inventory;

mod recovery_horizon;
pub use recovery_horizon::{source_custody_completion,requires_live_ordinary_floor};

mod floor_advance_apply;
pub use floor_advance_apply::{read_floor_advance_roster,read_floor_scope_routes,SelectedFloorAdvanceRoster};

pub use archive_control_apply::{require_original_provider_slot_custody,require_current_archive_maintenance,preview_receipt_archive_control};
pub use source_authority_apply::query_journal_apply::{qualify_query_journal_transport,read_query_journal_acceptance,read_query_journal_accepted_frame,read_current_query_journal_provider_actor,QueryJournalAcceptedFrameIdentity,QueryJournalAcceptedFrameObservation,read_query_journal_transfer,qualify_query_journal_start,QueryJournalAcceptanceReadIntent,QueryJournalAcceptanceObservation,SelectedQueryJournalAcceptance,JournalTransferReadPurpose,QueryJournalTransferReadIntent,QueryJournalTransferObservation};

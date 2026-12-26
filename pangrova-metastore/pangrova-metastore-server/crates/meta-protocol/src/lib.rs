mod codec;
pub mod storage_model;
pub mod command_model;
pub mod entry_model;
pub mod state_model;
pub mod snapshot_model;
pub mod worker_model;
pub mod worker_telemetry_model;
pub mod coordinator_model;
pub mod root_directory_model;

#[cfg(feature="capability-ingress")]
pub mod original_v2 { include!(concat!(env!("OUT_DIR"), "/original_v2.rs")); }
#[cfg(feature="capability-ingress")]
pub mod capability_inventory;
#[cfg(feature="rpc")]
pub mod rpc;
pub mod authenticated_index;
pub mod receipt_archive_model;
pub mod immutable_root_ref;
pub mod watch_model;

pub mod root_actor_command;

pub mod root_genesis;

pub mod immutable_index_pages;
pub mod snapshot_install_grant;
pub mod snapshot_admin_role;

pub mod bootstrap_model;
#[cfg(all(test,feature="bootstrap-signature"))] mod bootstrap_signature_qualification;

pub mod root_scope_model;
pub mod root_recovery_anchor;

pub mod group_recovery_floor;

pub mod execution_owner_model;

pub mod source_acl_model;

pub mod source_bootstrap_receipt;

pub mod source_catalog_model;

pub mod source_domain_budget;

pub mod source_input_frame;

pub mod source_prepare_model;

pub mod source_publication_model;
pub mod managed_iceberg_catalog;
pub mod managed_format_model;
pub mod managed_format_slots;
pub mod managed_format_policy;
pub mod native_global_name_custody;
pub mod native_origin_policy;

pub mod source_qualification_model;

pub mod source_scope_policy;
pub mod source_transport_model;

pub mod source_sql_session_model;

pub mod source_stage_model;
pub mod source_file_model;

pub mod source_stage_state;

pub mod source_subject_model;

pub mod source_task_model;

pub mod task_window_model;

pub mod coordinator_cache_baseline;

pub mod scope_recovery_slots;

pub mod scope_recovery_roster;

pub mod scope_recovery_release;

pub mod root_emergency;

pub mod group_provision_model;

pub mod source_bootstrap_import;

pub mod source_bootstrap_command;

pub mod floor_advance;

pub mod local_scope_roster;

pub mod query_journal_acceptance;
pub mod query_journal_provider;
pub mod query_journal_command;

pub mod original_transfer_cuts;

pub mod receipt_admission_intent;

#[cfg(test)]
mod source_java_publication_qualification;

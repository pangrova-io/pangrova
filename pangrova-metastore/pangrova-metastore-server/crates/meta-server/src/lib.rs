//! One product host assembly. All physical groups use the real recovered
//! owner; network role authority is supplied by the committed directory.
mod config_model;
pub mod config;
pub mod runtime;

pub mod bootstrap_input;

pub mod current_root_authority;

pub mod system_clock;
mod root_provider_assembly;

pub mod remote_root_authority;

mod user_admission;

#[cfg(test)]
#[path = "../../testing/pki.rs"]
mod pki;

#[cfg(test)]
#[path = "../../testing/backup.rs"]
mod backup_test;

#[cfg(test)]
mod qualification;

#[cfg(test)] mod signed_cluster_qualification;
#[cfg(test)] mod registry_membership_qualification;
#[cfg(test)] mod remote_host_qualification;
#[cfg(test)] mod root_backup_recovery_qualification;
#[cfg(test)] mod clock_uncertainty_qualification;
#[cfg(test)] mod budget_admission_qualification;

pub mod root_emergency_operator;
pub mod observability;
pub mod readiness_probe;
pub mod genesis_bundle;

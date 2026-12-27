use super::*;

mod completed;
mod provider;

#[test]
fn actual_root_backup_provider_reverse_authority_and_restart_recovery() {
    run_qualification("meta-root-backup-recovery-qualification", provider::run);
}

#[test]
fn actual_root_backup_completed_state_restart_before_release() {
    run_qualification(
        "meta-root-backup-completed-restart-qualification",
        completed::run,
    );
}

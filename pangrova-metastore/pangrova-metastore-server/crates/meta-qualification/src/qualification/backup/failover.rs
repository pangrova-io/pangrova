use super::*;

mod ack_abandon;
mod quorum;
mod snapshot;

fn snapshot_artifact_path(dir: &Path, storage_name: &str, manifest_sha: &[u8; 32]) -> PathBuf {
    dir.join(storage_name)
        .join("group-zero")
        .join("meta-snapshots")
        .join(format!("snapshot-{}.bin", hex(manifest_sha)))
}

#[test]
fn actual_three_voter_root_backup_recovery_failover_and_quorum_denial() {
    run_qualification(
        "meta-three-voter-root-backup-recovery-qualification",
        quorum::run,
    );
}

#[test]
fn actual_three_voter_root_backup_failover_before_ack_abandons_and_recaptures() {
    run_qualification(
        "meta-three-voter-root-backup-before-ack-qualification",
        ack_abandon::run,
    );
}

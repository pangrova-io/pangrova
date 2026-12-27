use super::*;

pub(super) async fn wait_root_leader(
    groups: &[Option<Arc<RunningGroup>>],
    admin_leaf: [u8; 32],
    clock: Arc<dyn TrustedReadClock>,
) -> usize {
    let end = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        for (node, slot) in groups.iter().enumerate() {
            let Some(group) = slot else { continue };
            if group.is_local_leader().await {
                let now = clock.now().unwrap();
                let deadline = ReadDeadline::start(now, shift(now, 2)).unwrap();
                if group
                    .root_backup_recovery_status(admin_leaf, clock.clone(), deadline)
                    .await
                    .is_ok()
                {
                    return node;
                }
            }
        }
        assert!(
            tokio::time::Instant::now() < end,
            "actual signed root leader election deadline"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub(super) async fn wait_group_status<F>(
    group: &RunningGroup,
    admin_leaf: [u8; 32],
    clock: Arc<dyn TrustedReadClock>,
    matches: F,
    label: &str,
) -> RootBackupRecoveryStatus
where
    F: Fn(&RootBackupRecoveryStatus) -> bool,
{
    let end = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let now = clock.now().unwrap();
        let deadline = ReadDeadline::start(now, shift(now, 2)).unwrap();
        if let Ok(status) = group
            .root_backup_recovery_status(admin_leaf, clock.clone(), deadline)
            .await
        {
            if matches(&status) {
                return status;
            }
        }
        assert!(
            tokio::time::Instant::now() < end,
            "root backup durable status transition deadline: {label}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub(super) fn recovery_deadline(clock: &dyn TrustedReadClock) -> ReadDeadline {
    let now = clock.now().unwrap();
    ReadDeadline::start_recovery(now, shift(now, 140), Duration::from_secs(140)).unwrap()
}

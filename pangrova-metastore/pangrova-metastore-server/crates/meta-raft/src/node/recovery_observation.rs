//! Task-scoped observations of the actual root recovery status owner. Only
//! host qualifications enable this feature. No credentials or proof bytes
//! leave the operation, and concurrent roots cannot share an observation.
use crate::state_machine::RootBackupRecoveryStatus;
use std::{cell::RefCell, future::Future, io};

tokio::task_local! {
    static READS: RefCell<Vec<&'static str>>;
}

pub async fn observe<F: Future>(operation: F) -> (F::Output, Vec<&'static str>) {
    READS
        .scope(RefCell::new(Vec::new()), async move {
            let result = operation.await;
            (result, READS.with(RefCell::take))
        })
        .await
}

pub(super) fn record(result: &io::Result<RootBackupRecoveryStatus>) {
    let _ = READS.try_with(|reads| {
        reads.borrow_mut().push(match result {
            Ok(RootBackupRecoveryStatus::Idle) => "Idle",
            Ok(RootBackupRecoveryStatus::Active(_)) => "Active",
            Ok(RootBackupRecoveryStatus::Completed { .. }) => "Completed",
            Ok(RootBackupRecoveryStatus::Released(_)) => "Released",
            Err(_) => "Failed",
        });
    });
}

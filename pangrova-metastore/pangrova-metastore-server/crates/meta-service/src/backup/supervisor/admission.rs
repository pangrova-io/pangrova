use std::io;
/// Local orchestration admission only. Never shared with the actual Raft
/// proposal or reverse provider ReadIndex gate, and no provider I/O permit
/// is borrowed solely by holding it.
#[derive(Default)]
pub(super) struct RootMaintenanceAdmission(tokio::sync::Mutex<()>);
impl RootMaintenanceAdmission {
    pub(super) fn enter(&self) -> io::Result<tokio::sync::MutexGuard<'_, ()>> {
        self.0
            .try_lock()
            .map_err(|_| io::Error::other("local root recovery already running"))
    }
}

#[cfg(test)]
mod continuity_tests {
    use super::*;
    use std::sync::Arc;
    #[tokio::test]
    async fn actual_local_recovery_workflow_overlap_and_cancellation_release_admission() {
        let admission = Arc::new(RootMaintenanceAdmission::default());
        let owner = admission.clone();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let job = tokio::spawn(async move {
            let _guard = owner.enter().unwrap();
            tx.send(()).unwrap();
            std::future::pending::<()>().await
        });
        rx.await.unwrap();
        assert!(admission.enter().is_err());
        job.abort();
        assert!(job.await.unwrap_err().is_cancelled());
        let guard = admission.enter().unwrap();
        assert!(admission.enter().is_err());
        drop(guard);
        assert!(admission.enter().is_ok());
    }
}

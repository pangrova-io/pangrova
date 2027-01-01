//! Read pinned Worker pages, point observations and watch continuations.
use crate::node::RunningGroup;
use std::sync::Arc;

impl RunningGroup {
    pub async fn read_worker_point(
        &self,
        root: &RunningGroup,
        coordinator: &RunningGroup,
        request: crate::replica::WorkerPointRequest,
        certificate: [u8; 32],
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> Result<crate::replica::WorkerAuthorizedPoint, crate::replica::ReadFailure> {
        crate::replica::worker::registry::read_worker_point(
            &root.raft,
            &coordinator.raft,
            &self.raft,
            request,
            certificate,
            deadline,
            clock,
        )
        .await
    }
    pub async fn open_worker_list(
        &self,
        root: &RunningGroup,
        coordinator: &RunningGroup,
        request: crate::replica::WorkerListRequest,
        certificate: [u8; 32],
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) -> Result<crate::replica::WorkerListSession, crate::replica::ReadFailure> {
        crate::replica::worker::registry::open_worker_list(
            &root.raft,
            &coordinator.raft,
            &self.raft,
            request,
            certificate,
            deadline,
            clock,
            permit,
        )
        .await
    }
    pub async fn next_worker_list(
        &self,
        root: &RunningGroup,
        coordinator: &RunningGroup,
        certificate: [u8; 32],
        session: &mut crate::replica::WorkerListSession,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> Result<crate::replica::WorkerRegistryPage, crate::replica::ReadFailure> {
        if session.route().group_id != self.placement.group_id {
            return Err(crate::replica::ReadFailure::StaleRoute);
        }
        crate::replica::worker::registry::next_worker_list(
            &root.raft,
            &coordinator.raft,
            &self.raft,
            certificate,
            session,
            clock,
        )
        .await
    }
    pub async fn read_worker_watch(
        &self,
        root: &RunningGroup,
        coordinator: &RunningGroup,
        request: crate::replica::WorkerWatchRequest,
        certificate: [u8; 32],
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
        verify_cursor: impl FnOnce(&crate::replica::WorkerReadActorIdentity) -> bool,
    ) -> Result<crate::replica::WorkerAuthorizedWatch, crate::replica::ReadFailure> {
        crate::replica::worker::registry::read_worker_watch(
            &root.raft,
            &coordinator.raft,
            &self.raft,
            request,
            certificate,
            deadline,
            clock,
            verify_cursor,
        )
        .await
    }
}

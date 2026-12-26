//! Verify a private worker peer against the live root, Coordinator and Worker groups.
use crate::node::RunningGroup;
use std::sync::Arc;
impl RunningGroup {
    pub async fn verify_worker_private(
        &self,
        root: &RunningGroup,
        coordinator: &RunningGroup,
        request: crate::replica::WorkerPrivatePeerRequest,
        certificate: [u8; 32],
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> Result<crate::replica::WorkerPeerIdentityObservation, crate::replica::ReadFailure> {
        crate::replica::worker::peer::verify_worker_private(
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
}

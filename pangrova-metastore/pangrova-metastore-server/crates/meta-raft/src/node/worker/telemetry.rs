//! Authorize Worker telemetry and route soft samples to the live group.
use crate::node::RunningGroup;
use std::sync::Arc;

impl RunningGroup {
    pub async fn verify_worker_telemetry(
        &self,
        root: &RunningGroup,
        coordinator: &RunningGroup,
        request: crate::replica::WorkerTelemetryRequest,
        certificate: [u8; 32],
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> Result<crate::replica::WorkerPeerIdentityObservation, crate::replica::ReadFailure> {
        crate::replica::worker::peer::verify_worker_telemetry(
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
    pub async fn report_worker_soft_telemetry(
        &self,
        root: &RunningGroup,
        route: meta_protocol::command::MetaScopeRoute,
        worker_id: String,
        expected: meta_protocol::worker::WorkerFence,
        certificate: [u8; 32],
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> Result<
        meta_protocol::worker::telemetry::WorkerSoftTelemetryStamp,
        crate::replica::ReadFailure,
    > {
        crate::replica::worker::telemetry::report_worker_soft_telemetry(
            &root.raft,
            &self.raft,
            route,
            worker_id,
            expected,
            certificate,
            deadline,
            clock,
        )
        .await
    }
    pub async fn read_worker_soft_telemetry(
        &self,
        root: &RunningGroup,
        coordinator: &RunningGroup,
        route: meta_protocol::command::MetaScopeRoute,
        worker_id: String,
        certificate: [u8; 32],
        deadline: crate::replica::ReadDeadline,
        clock: Arc<dyn crate::replica::TrustedReadClock>,
    ) -> Result<crate::replica::WorkerTelemetryReadAuthorization, crate::replica::ReadFailure> {
        crate::replica::worker::telemetry::read_worker_soft_telemetry(
            &root.raft,
            &coordinator.raft,
            &self.raft,
            route,
            worker_id,
            certificate,
            deadline,
            clock,
        )
        .await
    }
}

use crate::node::RunningGroup;
use crate::replica::{
    coordinator::catalog, read::deadline::ReadDeadline, CatalogBaselineCapture, CatalogCacheActor,
    CatalogConfigPolicyObservation, CatalogInvalidationCapture, ReadFailure, ReadPublication,
    TrustedReadClock,
};
use meta_protocol::{
    command::MetaScopeRoute,
    coordinator::cache::{CoordinatorCacheBaseline, CoordinatorInvalidationProgress},
    coordinator::CoordinatorFence,
};
use std::sync::Arc;
impl RunningGroup {
    pub async fn read_catalog_config_policy(
        &self,
        registry: MetaScopeRoute,
        expected: CoordinatorFence,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<(CatalogConfigPolicyObservation, ReadPublication), ReadFailure> {
        catalog::read_config_policy(&self.raft, registry, expected, certificate, deadline, clock)
            .await
    }
    pub async fn capture_catalog_baseline(
        &self,
        registry: MetaScopeRoute,
        expected: CoordinatorFence,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
        max_records: u64,
        max_bytes: u64,
        memory: Arc<tokio::sync::OwnedSemaphorePermit>,
    ) -> Result<CatalogBaselineCapture, ReadFailure> {
        catalog::capture_baseline(
            &self.raft,
            registry,
            expected,
            certificate,
            deadline,
            clock,
            max_records,
            max_bytes,
            memory,
        )
        .await
    }
    pub async fn recheck_catalog_baseline(
        &self,
        registry: MetaScopeRoute,
        expected: CoordinatorFence,
        certificate: [u8; 32],
        baseline: CoordinatorCacheBaseline,
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<Option<(CatalogCacheActor, ReadPublication)>, ReadFailure> {
        catalog::recheck_baseline(
            &self.raft,
            registry,
            expected,
            certificate,
            baseline,
            deadline,
            clock,
        )
        .await
    }
    pub async fn capture_catalog_invalidation(
        &self,
        registry: MetaScopeRoute,
        expected: CoordinatorFence,
        certificate: [u8; 32],
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
        max_response_bytes: usize,
        memory: Arc<tokio::sync::OwnedSemaphorePermit>,
    ) -> Result<CatalogInvalidationCapture, ReadFailure> {
        catalog::capture_invalidation(
            &self.raft,
            registry,
            expected,
            certificate,
            deadline,
            clock,
            max_response_bytes,
            memory,
        )
        .await
    }
    pub async fn recheck_catalog_invalidation(
        &self,
        registry: MetaScopeRoute,
        expected: CoordinatorFence,
        certificate: [u8; 32],
        progress: CoordinatorInvalidationProgress,
        deadline: ReadDeadline,
        clock: Arc<dyn TrustedReadClock>,
    ) -> Result<Option<(CatalogCacheActor, ReadPublication)>, ReadFailure> {
        catalog::recheck_invalidation(
            &self.raft,
            registry,
            expected,
            certificate,
            progress,
            deadline,
            clock,
        )
        .await
    }
}

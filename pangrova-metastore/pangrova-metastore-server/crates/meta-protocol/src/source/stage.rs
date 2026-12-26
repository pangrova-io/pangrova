//! Original source-specific native Lance P2 stage lifecycle (command29 domain
//! candidate), preserving the original bounded inventory, one-shot object
//! transfers, producer physical retirement and distinct independent observer.
//! No provider IO in deterministic apply, no signed role inferred from a
//! caller/soft Worker telemetry, no accepted per-member metadata roster.

mod codec;
pub mod inventory;
pub mod observation;
pub mod state;
#[cfg(all(test, feature = "capability-ingress"))]
mod tests;
#[cfg(feature = "capability-ingress")]
pub mod transition;
use crate::{
    authenticated_index::Hash,
    command_model::{InstantValue, MetaScopeRoute},
    root_directory_model::{
        RootActorEnrollment, RootActorRole, ROOT_DIRECTORY_SCOPE, SECURITY_SOURCE_PUBLICATION_SCOPE,
    },
    source_prepare_model::OriginalPublicationAllocation,
    storage_model::CodecError,
    worker_model::{WorkerFence, WorkerLifecycle, WorkerMember, WORKER_REGISTRY_SCOPE},
};
use sha2::{Digest, Sha256};

pub const MAX_PREFIX: usize = 258;
pub const MAX_DELTA_DATA_OBJECTS: u64 = 256;
pub const MAX_OBJECT_BYTES: u64 = 64 * 1024 * 1024;
pub const MAX_PACK_BYTES: u64 = 1024 * 1024;
const MAX_DELTA_BYTES: u64 = 256 * 1024 * 1024;
const MAX_ROWS: u64 = 1 << 32;

fn nonzero(h: &Hash) -> Result<(), CodecError> {
    if h == &[0; 32] {
        Err(CodecError::Inconsistent)
    } else {
        Ok(())
    }
}

fn u32_len(len: usize) -> Result<[u8; 4], CodecError> {
    Ok(u32::try_from(len)
        .map_err(|_| CodecError::Bounds)?
        .to_be_bytes())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StageWorker {
    pub fence: WorkerFence,
    pub certificate_sha256: Hash,
    pub enrollment_revision: u64,
    pub registration_revision: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SignedSourceQualification {
    pub stable_scope_sha256: Hash,
    pub acceptance_sha256: Hash,
    pub inventory_sha256: Hash,
    pub retirement_enabled: bool,
    pub frame_provider: crate::source_input_frame::FrameProviderPolicy,
    /// Separate trusted original metadata-provider authorization receipt; Native ABI/signature alone is not a frame-write grant.
    pub frame_authority_sha256: Hash,
}

/// The actual selected source release assertion must already have passed the
/// original trusted signature/ABI49 acceptance check. It is a separate
/// positive requirement from the current Worker authority; not caller input.
pub struct CurrentStageWorker<'a> {
    pub source_route: &'a MetaScopeRoute,
    pub root_route: &'a MetaScopeRoute,
    pub worker_registry_route: &'a MetaScopeRoute,
    pub selected_enrollment: &'a RootActorEnrollment,
    pub enrollment_revision: u64,
    pub selected_worker: &'a WorkerMember,
    pub selected_signed_source_release: &'a SignedSourceQualification,
    pub current_at: InstantValue,
}

impl CurrentStageWorker<'_> {
    pub fn require(
        &self,
        expected: &StageWorker,
        allocation: &OriginalPublicationAllocation,
        issuing: bool,
    ) -> Result<(), CodecError> {
        self.require_stable(
            expected,
            allocation
                .source
                .stable_scope(&allocation.base_schema_sha256)?,
            issuing,
        )
    }

    pub fn require_stable(
        &self,
        expected: &StageWorker,
        stable_scope: Hash,
        issuing: bool,
    ) -> Result<(), CodecError> {
        self.source_route.validate()?;
        self.root_route.validate()?;
        self.worker_registry_route.validate()?;
        self.current_at.validate()?;
        expected.fence.validate()?;
        let enrollment = self.selected_enrollment;
        let member = self.selected_worker;
        let release = self.selected_signed_source_release;
        enrollment.encode(self.enrollment_revision)?;
        for h in [
            &expected.certificate_sha256,
            &release.stable_scope_sha256,
            &release.acceptance_sha256,
            &release.inventory_sha256,
        ] {
            nonzero(h)?;
        }
        let id = &expected.fence.identity;
        let inventory: Hash = Sha256::digest(&member.registration.capability_inventory).into();
        if self.source_route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE
            || self.root_route.scope_id != ROOT_DIRECTORY_SCOPE
            || self.worker_registry_route.scope_id != WORKER_REGISTRY_SCOPE
            || self.root_route.group_id != self.source_route.group_id
            || self.worker_registry_route.group_id != self.source_route.group_id
            || self.root_route.cluster_incarnation != self.source_route.cluster_incarnation
            || self.worker_registry_route.cluster_incarnation
                != self.source_route.cluster_incarnation
            || !enrollment.active
            || enrollment.role != RootActorRole::Worker
            || enrollment.cluster_incarnation != self.source_route.cluster_incarnation
            || enrollment.root_authority_epoch != self.root_route.authority_epoch
            || enrollment.registry_authority_epoch != self.worker_registry_route.authority_epoch
            || enrollment.certificate_sha256 != expected.certificate_sha256
            || self.enrollment_revision != expected.enrollment_revision
            || enrollment.logical_id != id.worker_id
            || enrollment.process_incarnation != id.incarnation_id
            || enrollment.worker_admission_domain_id.as_ref() != Some(&id.admission_domain_id)
            || enrollment.allowed_scopes.as_slice() != [WORKER_REGISTRY_SCOPE.to_vec()]
            || member.fence != expected.fence
            || member.registration.identity != *id
            || member.registration_revision != expected.registration_revision
            || member.registered_at > self.current_at
            || member.expires_at <= self.current_at
            || (issuing && member.lifecycle != WorkerLifecycle::Ready)
            || !matches!(
                member.lifecycle,
                WorkerLifecycle::Ready | WorkerLifecycle::Draining
            )
            || member.registration.copy_tls_port == 0
            || inventory != release.inventory_sha256
            || !release.retirement_enabled
            || release.stable_scope_sha256 != stable_scope
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

fn uuid_text(bytes: [u8; 16]) -> String {
    let h = meta_common::hex::encode_lower(&bytes);
    format!(
        "{}-{}-{}-{}-{}",
        &h[..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..]
    )
}

/// Same original deterministic Java LanceBlobExtentQualification.transaction.
pub fn original_worker_transaction(
    a: &OriginalPublicationAllocation,
    timestamp_nanos: u64,
    worker: &StageWorker,
) -> Result<[u8; 16], CodecError> {
    worker.fence.validate()?;
    if timestamp_nanos == 0 || timestamp_nanos > i64::MAX as u64 {
        return Err(CodecError::Bounds);
    }
    let mut h = Sha256::new();
    h.update(b"pangrova.lance.blob.extent.worker.v1\0");
    h.update(a.fingerprint);
    h.update(u32_len(a.execution_id.len())?);
    h.update(a.execution_id.as_bytes());
    h.update(timestamp_nanos.to_be_bytes());
    h.update(worker.fence.identity.admission_domain_id.as_bytes());
    h.update(worker.fence.identity.incarnation_id.as_bytes());
    let full = h.finalize();
    let mut id: [u8; 16] = full[..16].try_into().map_err(|_| CodecError::Truncated)?;
    id[6] = (id[6] & 0x0f) | 0x80;
    id[8] = (id[8] & 0x3f) | 0x80;
    Ok(id)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OriginalStageIssue {
    pub allocation_sha256: Hash,
    pub producer: StageWorker,
    pub signed_release_sha256: Hash,
    pub invocation_id: String,
    pub request_sha256: Hash,
    pub transaction_uuid: [u8; 16],
    pub timestamp_nanos: u64,
    pub stage_bytes: u64,
    pub metadata_bytes: u64,
}

impl OriginalStageIssue {
    pub fn require(
        &self,
        a: &OriginalPublicationAllocation,
        current: &CurrentStageWorker<'_>,
    ) -> Result<(), CodecError> {
        self.require_grant(a, current, true)
    }

    pub fn require_grant(
        &self,
        a: &OriginalPublicationAllocation,
        current: &CurrentStageWorker<'_>,
        issuing: bool,
    ) -> Result<(), CodecError> {
        current.require(&self.producer, a, issuing)?;
        nonzero(&self.request_sha256)?;
        if self.allocation_sha256 != a.commitment()?
            || self.signed_release_sha256
                != current.selected_signed_source_release.acceptance_sha256
            || self.invocation_id.is_empty()
            || self.invocation_id.len() > 128
            || self.transaction_uuid
                != original_worker_transaction(a, self.timestamp_nanos, &self.producer)?
            || self.stage_bytes == 0
            || self.stage_bytes > MAX_DELTA_BYTES
            || self.metadata_bytes < 64 * 1024
            || self.metadata_bytes > 8 * 1024 * 1024
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }
}

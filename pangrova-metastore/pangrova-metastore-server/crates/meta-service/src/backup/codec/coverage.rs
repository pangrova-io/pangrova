//! Coverage extension identity is shared by the provider and the authority.
use super::*;
use meta_protocol::command_model::InstantValue;
use meta_protocol::receipt::archive::{
    index::coverage::extension::{CoverageExtensionKind, ExtensionAdmission},
    safety::FixedRetentionEvidence,
};
use meta_raft::node::{CoverageExtensionReconcileClaim, CoverageExtensionStartClaim};
fn coverage_instant(value: Option<wire::AnchorInstant>) -> Result<InstantValue, Status> {
    time(required(value, "exact coverage instant")?)
}
pub(in crate::backup) fn coverage_start(
    value: Option<wire::MetaCoverageExtensionStart>,
) -> Result<CoverageExtensionStartClaim, Status> {
    let v = required(value, "original coverage extension START")?;
    let original = reference(v.original)?;
    let before = FixedRetentionEvidence::from_provider_observation(
        &original,
        coverage_instant(v.prior_observed_at)?,
        coverage_instant(v.prior_required_through)?,
        coverage_instant(v.prior_retained_through)?,
        8 * 1024 * 1024,
    )
    .map_err(|_| invalid())?;
    let c = CoverageExtensionStartClaim {
        route: route(required(v.scope_route, "exact scoped route")?)?,
        progress: hash(v.expected_progress_sha256)?,
        kind: match v.slot {
            1 => CoverageExtensionKind::Page,
            2 => CoverageExtensionKind::Receipt,
            _ => return Err(invalid()),
        },
        original,
        owner: owner(v.original_owner)?,
        started: log(v.started_at)?,
        absolute_deadline: coverage_instant(v.absolute_deadline)?,
        before,
        required: coverage_instant(v.required_through)?,
    };
    c.validate().map_err(|_| invalid())?;
    Ok(c)
}
pub(in crate::backup) fn coverage_admission(
    value: Option<wire::MetaCoverageExtensionAdmission>,
) -> Result<ExtensionAdmission, Status> {
    let v = required(value, "exact prior extension admission")?;
    let a = admission(v.provider_admission)?;
    Ok(ExtensionAdmission {
        started: a.start_log,
        admitted: a.admitted_log,
        deadline: coverage_instant(v.original_absolute_deadline)?,
        provider: a.provider,
        prior_progress_sha256: hash(v.prior_progress_sha256)?,
        claim: a.claim_id,
    })
}
pub(in crate::backup) fn wire_coverage_admission(
    v: ExtensionAdmission,
) -> wire::MetaCoverageExtensionAdmission {
    wire::MetaCoverageExtensionAdmission {
        provider_admission: Some(wire_admission(ProviderAdmission {
            start_log: v.started,
            admitted_log: v.admitted,
            claim_id: v.claim,
            provider: v.provider,
        })),
        prior_progress_sha256: v.prior_progress_sha256.to_vec(),
        original_absolute_deadline: Some(wire_time(v.deadline)),
    }
}
pub(in crate::backup) fn coverage_reconcile(
    value: wire::MetaCoverageExtensionReconcile,
) -> Result<CoverageExtensionReconcileClaim, Status> {
    let c = CoverageExtensionReconcileClaim {
        original_start: coverage_start(value.original_start)?,
        original_admission: coverage_admission(value.original_admission)?,
        progress: hash(value.expected_current_progress_sha256)?,
        owner: owner(value.current_owner)?,
        absolute_deadline: coverage_instant(value.absolute_deadline)?,
    };
    c.validate().map_err(|_| invalid())?;
    Ok(c)
}
pub(in crate::backup) fn coverage_witness_claim(
    read: &wire::MetaBackupReadClaim,
    length: u64,
    digest: [u8; 32],
) -> Result<meta_raft::node::CoverageWitnessClaim, Status> {
    use wire::meta_backup_read_claim::CapturedArchiveMember as M;
    let Some(M::CoverageCurrentWitness(v)) = &read.captured_archive_member else {
        return Err(invalid());
    };
    if !read.canonical_snapshot_manifest_sha256.is_empty() {
        return Err(invalid());
    }
    let offset = required(read.offset, "exact original range offset")?;
    let range = required(read.length, "exact original range length")?;
    let claim = meta_raft::node::CoverageWitnessClaim {
        root_route: route(required(read.route.clone(), "root route")?)?,
        scope_route: route(required(v.scope_route.clone(), "current coverage scope")?)?,
        progress: hash(v.expected_progress_sha256.clone())?,
        owner: owner(v.current_owner.clone())?,
        original: reference(read.original.clone())?,
        absolute_deadline: coverage_instant(read.absolute_deadline)?,
        offset,
        length: range,
        usage: read_use(v.usage, offset, range)?,
        required_through: coverage_instant(read.required_through)?,
        witness_length: length,
        witness_sha256: digest,
    };
    claim.validate().map_err(|_| invalid())?;
    Ok(claim)
}

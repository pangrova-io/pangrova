//! Shared wire conversions for the server, reverse provider calls and recovery.
//! No admission decisions or provider I/O belong in this module.
use crate::codec::{require_sha256_bytes, required, route, time, wire_log, wire_route, wire_time};
use meta_protocol::{
    immutable_root_ref::{ImmutableObjectRef, ImmutableObjectTarget, ObjectProvider},
    receipt::archive::{
        index::{OriginalReadUse, WitnessProofSource},
        transfer::SlotKind,
        transfer::{
            ArchiveActor, ArchiveAuthority, OriginalProviderSlotKind, ProviderAdmission,
            ProviderIdentity,
        },
    },
    rpc as wire,
    storage_model::PersistedLogId,
};
use meta_raft::node::{
    BackupAuthorityClaim, BackupRangeClaim, BackupRangeSelection, BackupSlotClaim,
    BackupStartedClaim, BackupVerifyClaim,
};
use std::sync::Arc;
use tonic::Status;
pub(super) mod coverage;
pub(super) mod receipt;
pub(super) fn read_use(kind: i32, offset: u64, length: u64) -> Result<OriginalReadUse, Status> {
    match kind {
        1 if length > 0 => Ok(OriginalReadUse::Range { offset, length }),
        2 if offset == 0 && length == 0 => Ok(OriginalReadUse::FixedRetention),
        _ => Err(invalid()),
    }
}
fn range_selection(
    v: &wire::MetaBackupReadClaim,
    witness: Option<Arc<dyn WitnessProofSource>>,
) -> Result<BackupRangeSelection, Status> {
    use wire::meta_backup_read_claim::CapturedArchiveMember as M;
    let offset = required(v.offset, "offset")?;
    let length = required(v.length, "length")?;
    Ok(match &v.captured_archive_member {
        None if length > 0 && witness.is_none() => BackupRangeSelection::BackupObject,
        Some(M::CapturedWitness(w)) => BackupRangeSelection::CapturedWitness {
            scope_route: route(required(w.scope_route.clone(), "captured scope route")?)?,
            witness: required(witness, "sealed captured witness")?,
            usage: read_use(w.usage, offset, length)?,
        },
        Some(M::CapturedCustody(w)) if witness.is_none() => BackupRangeSelection::CapturedCustody {
            scope_route: route(required(w.scope_route.clone(), "captured scope route")?)?,
            sequence: required(w.transfer_sequence, "transfer sequence")?,
            kind: match w.slot {
                1 => SlotKind::Receipt,
                2 => SlotKind::Index,
                _ => return Err(invalid()),
            },
            usage: read_use(w.usage, offset, length)?,
        },
        _ => return Err(invalid()),
    })
}
pub(super) fn receipt_index_claim(
    v: &wire::MetaBackupReadClaim,
    witness_length: u64,
    witness_sha256: [u8; 32],
) -> Result<meta_raft::node::ReceiptIndexPathClaim, Status> {
    use wire::meta_backup_read_claim::CapturedArchiveMember as M;
    let Some(M::ReceiptIndexPathWitness(w)) = &v.captured_archive_member else {
        return Err(invalid());
    };
    if !v.canonical_snapshot_manifest_sha256.is_empty()
        || w.archive_operation_id.is_empty()
        || w.archive_operation_id.len() > 128
    {
        return Err(invalid());
    }
    Ok(meta_raft::node::ReceiptIndexPathClaim {
        root_route: route(required(v.route.clone(), "root route")?)?,
        scope_route: route(required(
            w.scope_route.clone(),
            "current receipt scope route",
        )?)?,
        sequence: required(w.transfer_sequence, "exact transfer sequence")?,
        operation: w.archive_operation_id.clone(),
        owner: owner(w.current_owner.clone())?,
        root_commitment: hash(w.root_commitment_sha256.clone())?,
        expected_applied: log(w.expected_applied.clone())?,
        original: reference(v.original.clone())?,
        absolute_deadline: time(required(v.absolute_deadline, "deadline")?)?,
        required_through: time(required(v.required_through, "retention horizon")?)?,
        offset: required(v.offset, "index page offset")?,
        length: required(v.length, "index page length")?,
        witness_length,
        witness_sha256,
    })
}
pub(super) fn invalid() -> Status {
    Status::invalid_argument("incomplete or noncanonical original backup authority request")
}
pub(super) fn hash(bytes: Vec<u8>) -> Result<[u8; 32], Status> {
    let v = require_sha256_bytes(bytes).map_err(|_| invalid())?;
    if v == [0; 32] {
        return Err(invalid());
    }
    Ok(v)
}
fn log(v: Option<wire::RaftLogId>) -> Result<PersistedLogId, Status> {
    crate::codec::log(required(v, "backup full LogId")?)
}
fn target(v: Option<wire::MetaBackupObjectTarget>) -> Result<ImmutableObjectTarget, Status> {
    let v = required(v, "original target presence")?;
    let t = ImmutableObjectTarget {
        provider: match v.provider {
            1 => ObjectProvider::S3,
            2 => ObjectProvider::Oss,
            _ => return Err(invalid()),
        },
        scope_sha256: hash(v.provider_scope_sha256)?,
        object_key: v.object_key,
        size_bytes: required(v.size_bytes, "target size")?,
        content_sha256: hash(v.content_sha256)?,
    };
    t.validate(i64::MAX as u64).map_err(|_| invalid())?;
    Ok(t)
}
pub(crate) fn reference(
    v: Option<wire::MetaBackupObjectRevision>,
) -> Result<ImmutableObjectRef, Status> {
    let v = required(v, "original version present")?;
    let t = target(v.target)?;
    let r = ImmutableObjectRef {
        provider: t.provider,
        scope_sha256: t.scope_sha256,
        object_key: t.object_key,
        version_id: v.version_id,
        size_bytes: t.size_bytes,
        content_sha256: t.content_sha256,
    };
    r.validate(i64::MAX as u64).map_err(|_| invalid())?;
    Ok(r)
}
fn owner(v: Option<wire::MetaBackupOwner>) -> Result<ArchiveAuthority, Status> {
    let v = required(v, "original owner")?;
    let actor = ArchiveActor {
        execution_id: v.execution_id,
        owner_id: v.owner_id,
        owner_incarnation: v.owner_incarnation,
        fencing_token: required(v.fencing_token, "positive fencing token")?,
    };
    if actor.fencing_token <= 0
        || actor.execution_id.is_empty()
        || actor.owner_id.is_empty()
        || actor.owner_incarnation.is_empty()
    {
        return Err(invalid());
    }
    Ok(ArchiveAuthority {
        actor,
        credential_sha256: hash(v.certificate_sha256)?,
        scoped_role_sha256: hash(v.scoped_role_sha256)?,
    })
}
fn slot(v: Option<wire::MetaBackupSlotClaim>) -> Result<BackupSlotClaim, Status> {
    let v = required(v, "slot claim")?;
    let kind = match v.slot {
        1 => OriginalProviderSlotKind::BackupManifest,
        2 => OriginalProviderSlotKind::BackupContent,
        3 => OriginalProviderSlotKind::Receipt,
        4 => OriginalProviderSlotKind::Index,
        _ => return Err(invalid()),
    };
    let archive_operation_id = if kind.archive_kind().is_some() {
        if v.archive_operation_id.is_empty() || v.archive_operation_id.len() > 128 {
            return Err(invalid());
        }
        Some(v.archive_operation_id)
    } else {
        if !v.archive_operation_id.is_empty() {
            return Err(invalid());
        }
        None
    };
    Ok(BackupSlotClaim {
        route: route(required(v.route, "route")?)?,
        sequence: required(v.sequence, "sequence")?,
        kind,
        archive_operation_id,
        target: target(v.target)?,
        owner: owner(v.owner)?,
        absolute_deadline: time(required(v.absolute_deadline, "deadline")?)?,
        required_through: time(required(
            v.required_through,
            "requested fixed protection horizon",
        )?)?,
    })
}
pub(super) fn started(
    v: Option<wire::MetaBackupStartedClaim>,
) -> Result<BackupStartedClaim, Status> {
    let v = required(v, "original START claim")?;
    Ok(BackupStartedClaim {
        slot: slot(v.claim)?,
        started_at: log(v.started_at)?,
    })
}
pub(super) fn admission(
    v: Option<wire::MetaBackupProviderAdmission>,
) -> Result<ProviderAdmission, Status> {
    let v = required(v, "provider admission")?;
    Ok(ProviderAdmission {
        start_log: log(v.started_at)?,
        admitted_log: log(v.admitted_at)?,
        claim_id: hash(v.claim_id)?,
        provider: ProviderIdentity {
            certificate_sha256: hash(v.provider_certificate_sha256)?,
            enrollment_revision: required(
                v.provider_enrollment_revision,
                "provider enrollment revision",
            )?,
            enrollment_sha256: hash(v.provider_enrollment_sha256)?,
            process_sha256: hash(v.permanent_process_sha256)?,
        },
    })
}
pub(super) fn wire_admission(v: ProviderAdmission) -> wire::MetaBackupProviderAdmission {
    wire::MetaBackupProviderAdmission {
        started_at: Some(wire_log(v.start_log)),
        admitted_at: Some(wire_log(v.admitted_log)),
        claim_id: v.claim_id.to_vec(),
        provider_certificate_sha256: v.provider.certificate_sha256.to_vec(),
        provider_enrollment_revision: Some(v.provider.enrollment_revision),
        provider_enrollment_sha256: v.provider.enrollment_sha256.to_vec(),
        permanent_process_sha256: v.provider.process_sha256.to_vec(),
    }
}
pub(super) fn read_claim(
    v: wire::MetaBackupAuthorityRequest,
    witness: Option<Arc<dyn WitnessProofSource>>,
) -> Result<BackupAuthorityClaim, Status> {
    use wire::meta_backup_authority_request::Operation as W;
    Ok(match required(v.operation, "backup original operation")? {
        W::Preflight(v) => BackupAuthorityClaim::Preflight {
            slot: slot(v.claim)?,
            expected_applied: log(v.expected_applied)?,
        },
        W::PreviewPut(v) => BackupAuthorityClaim::Preview(started(Some(v))?),
        W::Verify(v) => BackupAuthorityClaim::Verify(BackupVerifyClaim {
            started: started(v.started)?,
            acknowledged_at: log(v.acknowledged_at)?,
            original: reference(v.original)?,
            required_through: time(required(v.required_through, "fixed retention horizon")?)?,
            admission: admission(v.admission)?,
            current_owner: owner(v.current_owner)?,
            absolute_deadline: time(required(
                v.absolute_deadline,
                "current verification deadline",
            )?)?,
        }),
        W::Read(v) => BackupAuthorityClaim::Read(BackupRangeClaim {
            selection: range_selection(&v, witness)?,
            route: route(required(v.route, "route")?)?,
            manifest_sha256: hash(v.canonical_snapshot_manifest_sha256)?,
            original: reference(v.original)?,
            absolute_deadline: time(required(v.absolute_deadline, "deadline")?)?,
            offset: required(v.offset, "offset")?,
            length: required(v.length, "length")?,
            required_through: time(required(v.required_through, "retention horizon")?)?,
        }),
    })
}
pub(super) fn wire_ref(v: &ImmutableObjectRef) -> wire::MetaBackupObjectRevision {
    wire::MetaBackupObjectRevision {
        target: Some(wire::MetaBackupObjectTarget {
            provider: match v.provider {
                ObjectProvider::S3 => 1,
                ObjectProvider::Oss => 2,
            },
            provider_scope_sha256: v.scope_sha256.to_vec(),
            object_key: v.object_key.clone(),
            size_bytes: Some(v.size_bytes),
            content_sha256: v.content_sha256.to_vec(),
        }),
        version_id: v.version_id.clone(),
    }
}
pub(super) fn wire_owner(v: &ArchiveAuthority) -> wire::MetaBackupOwner {
    wire::MetaBackupOwner {
        execution_id: v.actor.execution_id.clone(),
        owner_id: v.actor.owner_id.clone(),
        owner_incarnation: v.actor.owner_incarnation.clone(),
        fencing_token: Some(v.actor.fencing_token),
        certificate_sha256: v.credential_sha256.to_vec(),
        scoped_role_sha256: v.scoped_role_sha256.to_vec(),
    }
}
pub(super) fn wire_slot(v: &BackupSlotClaim) -> wire::MetaBackupSlotClaim {
    wire::MetaBackupSlotClaim {
        route: Some(wire_route(v.route.clone())),
        sequence: Some(v.sequence),
        slot: match v.kind {
            OriginalProviderSlotKind::BackupManifest => 1,
            OriginalProviderSlotKind::BackupContent => 2,
            OriginalProviderSlotKind::Receipt => 3,
            OriginalProviderSlotKind::Index => 4,
        },
        archive_operation_id: v.archive_operation_id.clone().unwrap_or_default(),
        target: Some(wire::MetaBackupObjectTarget {
            provider: match v.target.provider {
                ObjectProvider::S3 => 1,
                ObjectProvider::Oss => 2,
            },
            provider_scope_sha256: v.target.scope_sha256.to_vec(),
            object_key: v.target.object_key.clone(),
            size_bytes: Some(v.target.size_bytes),
            content_sha256: v.target.content_sha256.to_vec(),
        }),
        owner: Some(wire_owner(&v.owner)),
        absolute_deadline: Some(wire_time(v.absolute_deadline)),
        required_through: Some(wire_time(v.required_through)),
    }
}

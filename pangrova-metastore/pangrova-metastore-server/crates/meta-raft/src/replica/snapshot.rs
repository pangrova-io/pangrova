//! Same-DB inactive generation snapshot lifecycle. The log store
//! retains the same GroupDb Arc; only the canonical state selector moves.
//! No in-place active state overwrite and no alternate DB.
mod backup;
mod capture;
#[cfg(test)]
pub(crate) mod fixture;
mod generation;
mod ingress;
mod install;
mod lifecycle;
mod limits;
mod scan;
mod selector;
#[cfg(test)]
mod tests;
mod validation;

pub use backup::{RootBackupPlan, RootRecoveryCapture};
pub use capture::SnapshotBuilder;
pub(crate) use ingress::{SnapshotReceive, SnapshotReceiver};
pub use install::{
    SnapshotAdvertisementSource, SnapshotArchiveSession, SnapshotData, SnapshotGrantIdentity,
};

pub(crate) use lifecycle::physical_identity;
pub(super) use limits::archive_proof_budget;
pub use limits::SnapshotRuntimeLimits;
#[cfg(test)]
pub(crate) use limits::{qualification_grant_batch_bytes, qualification_min_scan_bytes};

use crate::{
    codec::{decode_stored_membership, log_to_library, MetaConfig},
    replica::apply::{ApplyCore, Inner},
};
use meta_protocol::{
    snapshot::{read_snapshot, SnapshotFamily, SnapshotLimits, SnapshotManifest},
    state::{
        self, GroupPlacementIdentity, RelativeValue, SnapshotTypedCheck, ValidatedRelativeRecord,
    },
    storage::CodecError,
    watch::WatchRelativeValue,
};
use meta_state_machine::{
    plan, ApplyError, ApplyInput, ApplyLimits, PlanContext, PlanOutput, Planned,
    SnapshotGrantInput, SnapshotPlanContext, SnapshotPlanOutcome, SnapshotSelectInput,
};
use meta_storage::{ArtifactStore, Family, ReadView};
use openraft::type_config::alias::SnapshotMetaOf;
use std::{io, sync::Arc};

fn err(s: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, s)
}

fn ioerr(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

pub(super) struct SnapshotOwner {
    crypto: Arc<rustls::crypto::CryptoProvider>,
    artifacts: ArtifactStore,
    cluster: Vec<u8>,
    group: Vec<u8>,
    placement: GroupPlacementIdentity,
    grant_scope_capacity: usize,
    limits: SnapshotLimits,
    runtime: SnapshotRuntimeLimits,
}

use super::RaftReplica;

pub(super) fn snapshot_planned(
    planned: Planned,
) -> io::Result<(SnapshotPlanOutcome, Option<meta_storage::AtomicBatch>)> {
    let (output, batch) = planned.into_parts();
    match output {
        PlanOutput::Snapshot(outcome) => Ok((outcome, batch)),
        PlanOutput::Response(_) => Err(err("snapshot planner returned apply output")),
    }
}

pub(super) fn grant_inputs(grants: &[SnapshotGrantIdentity]) -> Vec<SnapshotGrantInput> {
    grants
        .iter()
        .map(|grant| SnapshotGrantInput {
            route: grant.route.clone(),
            actor: grant.actor.clone(),
            credential_sha256: grant.credential_sha256,
            revision: grant.revision,
            sha256: grant.sha256,
        })
        .collect()
}

impl SnapshotOwner {
    fn snapshot_plan_context(&self, inner: &Inner) -> SnapshotPlanContext {
        SnapshotPlanContext {
            limits: self.limits,
            grant_scope_capacity: self.grant_scope_capacity,
            stage_records: self.runtime.stage_records,
            stage_bytes: self.runtime.stage_bytes,
            gc_records: self.runtime.gc_records,
            gc_bytes: self.runtime.gc_bytes,
            max_inactive_records: self.runtime.max_inactive_records,
            max_inactive_bytes: self.runtime.max_inactive_bytes,
            scan_limits: inner.apply_limits,
        }
    }

    pub(super) fn run_snapshot_plan_raw(
        &self,
        view: &ReadView<'_>,
        inner: &Inner,
        input: SnapshotSelectInput<'_>,
    ) -> Result<Planned, ApplyError> {
        let snapshot = self.snapshot_plan_context(inner);
        let ctx = PlanContext {
            batch: inner.limits,
            provider: None,
            placement: Some(&self.placement),
            snapshot: Some(&snapshot),
        };
        plan(ApplyInput::SnapshotSelect(input), view, &ctx)
    }

    pub(super) fn run_snapshot_plan(
        &self,
        view: &ReadView<'_>,
        inner: &Inner,
        input: SnapshotSelectInput<'_>,
    ) -> io::Result<Planned> {
        self.run_snapshot_plan_raw(view, inner, input)
            .map_err(ApplyError::into_io)
    }

    /// Plan an input whose corrupt-state failures must quarantine the physical
    /// owner (generation allocation, retirement and local publication).
    pub(super) fn run_snapshot_plan_quarantining(
        &self,
        view: &ReadView<'_>,
        inner: &Inner,
        input: SnapshotSelectInput<'_>,
    ) -> io::Result<Planned> {
        self.run_snapshot_plan_raw(view, inner, input)
            .map_err(|error| {
                if error.quarantines() {
                    inner.db.quarantine();
                }
                error.into_io()
            })
    }
    fn relative(&self, generation: u64, key: &[u8]) -> io::Result<Vec<u8>> {
        let prefix = state::generation_prefix(generation).map_err(ioerr)?;
        let relative = key
            .strip_prefix(prefix.as_slice())
            .ok_or_else(|| err("state cursor outside selected generation"))?;
        Ok(relative.to_vec())
    }

    fn typed(
        &self,
        manifest: &SnapshotManifest,
        family: SnapshotFamily,
        key: &[u8],
        value: &[u8],
        apply: ApplyLimits,
    ) -> Result<ValidatedRelativeRecord, CodecError> {
        let rec = state::validate_relative_record(
            family == SnapshotFamily::Auxiliary,
            key,
            value,
            apply.max_receipt_bytes,
            apply.max_anchors,
        )?;
        if manifest
            .last_applied
            .is_none_or(|id| rec.revision > id.index)
        {
            return Err(CodecError::Inconsistent);
        }
        match rec.value.snapshot_policy().typed_check {
            SnapshotTypedCheck::None => {}
            SnapshotTypedCheck::Watch => {
                let RelativeValue::Watch(w) = &rec.value else {
                    return Err(CodecError::Inconsistent);
                };
                let id = manifest.last_applied.ok_or(CodecError::Inconsistent)?;
                match &w.value {
                    WatchRelativeValue::Event(e) => {
                        if !e.position.log.at_or_before(id) {
                            return Err(CodecError::Inconsistent);
                        }
                    }
                    WatchRelativeValue::Watermark(m) => m.require_applied(id)?,
                }
            }
            SnapshotTypedCheck::SnapshotInstallGrant => {
                let RelativeValue::SnapshotInstallGrant(cell) = &rec.value else {
                    return Err(CodecError::Inconsistent);
                };
                if manifest
                    .last_applied
                    .is_none_or(|id| !cell.revision.at_or_before(id))
                {
                    return Err(CodecError::Inconsistent);
                }
                for v in cell
                    .current
                    .iter()
                    .chain(cell.pending.iter())
                    .chain(cell.ordinary.iter())
                {
                    let grant = &v.record;
                    if grant.target.cluster_incarnation != self.cluster
                        || grant.target.group_id != self.group
                    {
                        return Err(CodecError::Inconsistent);
                    }
                }
            }
            SnapshotTypedCheck::DirectoryGenesisHistory => {
                let RelativeValue::Directory(directory) = &rec.value else {
                    return Err(CodecError::Inconsistent);
                };
                if let meta_protocol::root::directory::DirectoryRelativeValue::GenesisHistory(
                    history,
                ) = &directory.value
                {
                    history
                        .require_applied(manifest.last_applied.ok_or(CodecError::Inconsistent)?)?;
                } else {
                    return Err(CodecError::Inconsistent);
                }
            }
            SnapshotTypedCheck::SnapshotArchiveAdminRole => {
                let RelativeValue::SnapshotArchiveAdminRole(cell) = &rec.value else {
                    return Err(CodecError::Inconsistent);
                };
                if manifest
                    .last_applied
                    .is_none_or(|id| !cell.revision.at_or_before(id))
                {
                    return Err(CodecError::Inconsistent);
                }
            }
            SnapshotTypedCheck::Route => {
                let RelativeValue::Route { binding, .. } = &rec.value else {
                    return Err(CodecError::Inconsistent);
                };
                if binding.cluster_incarnation != self.cluster || binding.group_id != self.group {
                    return Err(CodecError::Inconsistent);
                }
            }
        }
        Ok(rec)
    }

    fn get(view: &ReadView<'_>, family: Family, key: &[u8]) -> io::Result<Vec<u8>> {
        view.read(family, key)
            .map_err(ioerr)?
            .ok_or_else(|| err("snapshot generation missing exact referenced record"))
    }

    fn validate_artifact<R: io::Read>(
        &self,
        source: R,
        manifest_bytes: &[u8],
        apply: ApplyLimits,
    ) -> io::Result<SnapshotManifest> {
        let m = SnapshotManifest::decode(manifest_bytes, self.limits).map_err(ioerr)?;
        read_snapshot(
            source,
            &m,
            &self.cluster,
            &self.group,
            self.limits,
            |f, k, v| self.typed(&m, f, k, v, apply).map(|r| r.required_features),
            |_, _, _| Ok(()),
        )?;
        Ok(m)
    }

    fn library_meta(&self, m: &SnapshotManifest) -> io::Result<SnapshotMetaOf<MetaConfig>> {
        let membership = m.membership.encode(self.limits.membership).map_err(ioerr)?;
        Ok(SnapshotMetaOf::<MetaConfig> {
            last_log_id: m.last_applied.map(log_to_library),
            last_membership: decode_stored_membership(&membership, self.limits.membership)
                .map_err(ioerr)?,
        })
    }
}

impl RaftReplica {
    pub(super) fn current_read_core(&self) -> ApplyCore {
        self.core.clone()
    }
    pub(super) fn current_group_identity(&self) -> (Vec<u8>, Vec<u8>) {
        (self.snapshots.cluster.clone(), self.snapshots.group.clone())
    }
}

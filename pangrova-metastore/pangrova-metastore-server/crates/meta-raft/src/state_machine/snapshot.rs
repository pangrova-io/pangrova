//! Same-DB inactive generation snapshot lifecycle. The existing log adapter
//! retains the same GroupDb Arc; only the canonical state selector moves.
//! No in-place active state overwrite and no alternate DB.
#[cfg(test)]
pub(crate) mod admin_fixture;
mod backup;
mod capture;
#[cfg(test)]
mod fixture;
mod generation;
mod ingress;
mod install;
#[cfg(test)]
pub(crate) mod install_fixture;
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
    state_machine::apply::ApplyCore,
};
use meta_protocol::{
    snapshot::{read_snapshot, SnapshotFamily, SnapshotLimits, SnapshotManifest},
    state::{self, GroupPlacementIdentity, RelativeValue, ValidatedRelativeRecord},
    storage::CodecError,
    watch::WatchRelativeValue,
};
use meta_state_machine::ApplyLimits;
use meta_storage::{ArtifactStore, Family, ReadView};
use openraft::type_config::alias::SnapshotMetaOf;
use std::{io, sync::Arc};

fn err(s: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, s)
}

fn ioerr(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

struct SnapshotOwner {
    crypto: Arc<rustls::crypto::CryptoProvider>,
    artifacts: ArtifactStore,
    cluster: Vec<u8>,
    group: Vec<u8>,
    placement: GroupPlacementIdentity,
    grant_scope_capacity: usize,
    limits: SnapshotLimits,
    runtime: SnapshotRuntimeLimits,
}

pub struct StateMachine {
    core: ApplyCore,
    snapshots: Arc<SnapshotOwner>,
}

impl SnapshotOwner {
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
        if let RelativeValue::Watch(w) = &rec.value {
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
        if let RelativeValue::SnapshotInstallGrant(cell) = &rec.value {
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
        if let RelativeValue::Directory(directory) = &rec.value {
            if let meta_protocol::root::directory::DirectoryRelativeValue::GenesisHistory(
                history,
            ) = &directory.value
            {
                history.require_applied(manifest.last_applied.ok_or(CodecError::Inconsistent)?)?;
            }
        }
        if let RelativeValue::SnapshotArchiveAdminRole(cell) = &rec.value {
            if manifest
                .last_applied
                .is_none_or(|id| !cell.revision.at_or_before(id))
            {
                return Err(CodecError::Inconsistent);
            }
        }
        if let RelativeValue::Route { binding, .. } = &rec.value {
            if binding.cluster_incarnation != self.cluster || binding.group_id != self.group {
                return Err(CodecError::Inconsistent);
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

impl StateMachine {
    pub(super) fn current_read_core(&self) -> ApplyCore {
        self.core.clone()
    }
    pub(super) fn current_group_identity(&self) -> (Vec<u8>, Vec<u8>) {
        (self.snapshots.cluster.clone(), self.snapshots.group.clone())
    }
}

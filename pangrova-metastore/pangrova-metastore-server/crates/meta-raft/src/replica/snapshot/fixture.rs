//! Test-only capture and inspection through the production scanner.
pub(crate) mod admin;
pub(crate) mod install;
use super::{err, ioerr, SnapshotData, RaftReplica};
use crate::codec::{log_from_library, stored_from_library, MetaConfig};
use meta_protocol::{
    snapshot::{
        read_snapshot, SnapshotContent, SnapshotFamily, SnapshotManifest, SnapshotWriter,
    },
    state::GroupPlacementIdentity,
};
use openraft::type_config::alias::{LogIdOf, SnapshotOf, StoredMembershipOf};
use std::{io, sync::Arc};

impl RaftReplica {
    pub(crate) async fn fixture_snapshot(
        &self,
        last_applied: Option<LogIdOf<MetaConfig>>,
        membership: StoredMembershipOf<MetaConfig>,
        records: Vec<(SnapshotFamily, Vec<u8>, Vec<u8>)>,
    ) -> io::Result<SnapshotOf<MetaConfig, SnapshotData>> {
        let owner = self.snapshots.clone();
        self.core
            .run(move |inner| {
                let mut manifest = SnapshotManifest {
                    cluster_incarnation: owner.cluster.clone(),
                    group_id: owner.group.clone(),
                    last_applied: last_applied.as_ref().map(log_from_library),
                    membership: stored_from_library(&membership),
                    content: SnapshotContent {
                        records: 0,
                        bytes: 0,
                        sha256: [0; 32],
                        required_features: 0,
                    },
                };
                let mut stage = owner.artifacts.new_stage(owner.limits.max_stream_bytes)?;
                let mut writer = SnapshotWriter::new(stage.writer(), owner.limits);
                for (family, key, value) in records {
                    writer.push(family, &key, &value, &mut |f, k, v| {
                        owner
                            .typed(&manifest, f, k, v, inner.apply_limits)
                            .map(|r| r.required_features)
                    })?;
                }
                let (_, content) = writer.finish()?;
                manifest.content = content;
                let meta = owner.library_meta(&manifest)?;
                let data = owner.artifacts.seal(
                    stage,
                    manifest.encode(owner.limits).map_err(ioerr)?,
                    owner.limits.max_stream_bytes,
                    |file, m| {
                        owner
                            .validate_artifact(file, m, inner.apply_limits)
                            .map(|_| ())
                    },
                )?;
                Ok(SnapshotOf::<MetaConfig, SnapshotData> {
                    meta,
                    snapshot: SnapshotData::fixture(data, inner.db.clone()),
                })
            })
            .await
    }
    pub(crate) fn qualification_crypto(&self) -> Arc<rustls::crypto::CryptoProvider> {
        self.snapshots.crypto.clone()
    }
    pub(crate) fn qualification_placement(&self) -> GroupPlacementIdentity {
        self.snapshots.placement.clone()
    }
    pub(crate) async fn qualification_records(
        &self,
    ) -> io::Result<Vec<(SnapshotFamily, Vec<u8>, Vec<u8>)>> {
        let owner = self.snapshots.clone();
        self.core
            .run(move |inner| {
                // The complete source/owner fixtures are explicitly bounded at the same 64 MiB
                // physical stream and uniqueness capacity; this test-only scanner still
                // enforces the selected product snapshot limits and typed scan.
                if owner.limits.max_stream_bytes
                    > crate::replica::execution::tests::FULL_EXECUTION_FIXTURE_SNAPSHOT_BYTES
                {
                    return Err(err("fixture snapshot byte bound"));
                }
                let view = inner.db.read_view().map_err(ioerr)?;
                let selected = inner.selected(&view)?;
                let mut manifest = SnapshotManifest {
                    cluster_incarnation: owner.cluster.clone(),
                    group_id: owner.group.clone(),
                    last_applied: selected.applied.0.as_ref().map(log_from_library),
                    membership: stored_from_library(&selected.applied.1),
                    content: SnapshotContent {
                        records: 0,
                        bytes: 0,
                        sha256: [0; 32],
                        required_features: 0,
                    },
                };
                let (bytes, content) = owner.scan(
                    &view,
                    selected.generation,
                    &manifest,
                    inner.apply_limits,
                    Vec::new(),
                    false,
                )?;
                manifest.content = content;
                let mut records = Vec::new();
                read_snapshot(
                    bytes.as_slice(),
                    &manifest,
                    &owner.cluster,
                    &owner.group,
                    owner.limits,
                    |f, k, v| {
                        owner
                            .typed(&manifest, f, k, v, inner.apply_limits)
                            .map(|r| r.required_features)
                    },
                    |f, k, v| {
                        records.push((f, k.to_vec(), v.to_vec()));
                        Ok(())
                    },
                )?;
                Ok(records)
            })
            .await
    }
}

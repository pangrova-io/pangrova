//! Create, reopen and arm the single state owner against its exact storage identity.
use super::{
    err, ioerr, limits::require_configuration, SnapshotOwner, SnapshotRuntimeLimits, StateMachine,
};
use crate::{
    codec::{log_from_library, stored_from_library, MetaConfig},
    recovery_floor::GroupRecoveryRuntime,
    state_machine::apply::ApplyCore,
};
use meta_protocol::{
    snapshot::{SnapshotContent, SnapshotLimits, SnapshotManifest},
    state::{
        self, GroupPlacementIdentity, ACTIVE_GENERATION_KEY, APPLIED_MEMBERSHIP_KEY,
        GENERATION_HIGH_WATER_KEY, LAST_APPLIED_KEY, SNAPSHOT_SELECTION_KEY,
    },
    storage::STORAGE_FORMAT,
};
use meta_state_machine::ApplyLimits;
use meta_storage::{
    ArtifactStore, AtomicBatch, CommitOutcome, Family, GroupDb, GroupDirectory, StorageIdentity,
};
use openraft::type_config::alias::StoredMembershipOf;
use std::{io, sync::Arc};
use tokio::sync::Semaphore;

enum NewGroupMarker {
    Root(meta_protocol::root::genesis::RootGenesisCommitment),
    Target(meta_protocol::group::provision::GroupBootstrapMarker),
    #[cfg(test)]
    Diagnostic,
}

pub(crate) fn physical_identity(placement: &GroupPlacementIdentity) -> io::Result<StorageIdentity> {
    let bytes = placement.encode().map_err(ioerr)?;
    let bound = bytes
        .len()
        .checked_add(STORAGE_FORMAT.len())
        .ok_or_else(|| err("placement identity size overflow"))?;
    StorageIdentity::new(&bytes, STORAGE_FORMAT, bound).map_err(ioerr)
}

impl StateMachine {
    pub(crate) async fn arm_live(
        &self,
        expected: GroupDb,
        horizon: crate::live_horizon::LiveHorizon,
        recovery: GroupRecoveryRuntime,
    ) -> io::Result<()> {
        let owner = self.snapshots.clone();
        self.core
            .run(move |inner| {
                if !inner.db.same_instance(&expected) {
                    return Err(err("state and log owners differ"));
                }
                let view = inner.db.read_view().map_err(ioerr)?;
                let selected = inner.selected(&view)?;
                if let Some(id) = selected.applied.0.as_ref() {
                    horizon.check_id(id)?;
                }
                if let Some(id) = selected.applied.1.log_id().as_ref() {
                    horizon.check_id(id)?;
                }
                drop(view);
                if let Some(snapshot) = owner.selected_snapshot(inner)? {
                    if let Some(id) = snapshot.meta.last_log_id.as_ref() {
                        horizon.check_id(id)?;
                    }
                    if let Some(id) = snapshot.meta.last_membership.log_id().as_ref() {
                        horizon.check_id(id)?;
                    }
                }
                if recovery.placement != owner.placement
                    || recovery.recovery_timeout.is_zero()
                    || !Arc::ptr_eq(&owner.crypto, &recovery.crypto)
                {
                    return Err(err(
                        "live state recovery context differs from actual placement",
                    ));
                }
                inner
                    .live_recovery
                    .set(recovery)
                    .map_err(|_| err("live state recovery context already armed"))?;
                inner
                    .live
                    .set(horizon)
                    .map_err(|_| err("live Raft state horizon already armed"))
            })
            .await
    }
    pub async fn claim(
        db: GroupDb,
        batch: meta_storage::BatchLimits,
        entry: meta_protocol::storage::entry::EntryLimits,
        apply: ApplyLimits,
        snapshot: SnapshotLimits,
        runtime: SnapshotRuntimeLimits,
        permits: Arc<Semaphore>,
        placement: &GroupPlacementIdentity,
        crypto: Arc<rustls::crypto::CryptoProvider>,
    ) -> io::Result<Self> {
        let identity = physical_identity(placement)?;
        db.require_identity(&identity).map_err(ioerr)?;
        let grant_scope_capacity = require_configuration(batch, entry, apply, snapshot, runtime)?;
        let snapshots = Arc::new(SnapshotOwner {
            crypto: crypto.clone(),
            artifacts: ArtifactStore::open(&db, runtime.artifact_files, runtime.artifact_bytes)?,
            cluster: placement.cluster_incarnation.clone(),
            group: placement.group_id.clone(),
            placement: placement.clone(),
            grant_scope_capacity,
            limits: snapshot,
            runtime,
        });
        let core = ApplyCore::claim(
            db,
            batch,
            entry,
            apply,
            snapshot,
            permits,
            placement.clone(),
            crypto.clone(),
        )?;
        let owner = snapshots.clone();
        core.run(move |inner| {
            let view = inner.db.read_view().map_err(ioerr)?;
            let selected = inner.selected(&view)?;
            let high = state::decode_active_generation(&SnapshotOwner::get(
                &view,
                Family::HardState,
                GENERATION_HIGH_WATER_KEY,
            )?)
            .map_err(ioerr)?;
            if high < selected.generation {
                return inner.corrupt("generation high water precedes active generation");
            }
            let active_manifest = SnapshotManifest {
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
            owner
                .namespace_check(&view, inner.apply_limits)
                .map_err(|e| {
                    inner.db.quarantine();
                    e
                })?;
            owner
                .scan(
                    &view,
                    selected.generation,
                    &active_manifest,
                    inner.apply_limits,
                    io::sink(),
                    true,
                )
                .map_err(|e| {
                    inner.db.quarantine();
                    e
                })?;
            drop(view);
            if let Some(snapshot) = owner.selected_snapshot(inner).map_err(|e| {
                inner.db.quarantine();
                e
            })? {
                let active = selected.applied.0;
                if let Some(id) = snapshot.meta.last_log_id {
                    if active.is_none_or(|a| {
                        id.index() > a.index() || (id.index() == a.index() && id != a)
                    }) {
                        return inner.corrupt("selected snapshot exceeds active applied boundary");
                    }
                }
            }
            Ok(())
        })
        .await?;
        Ok(Self { core, snapshots })
    }

    /// The only production fresh-root path requires the exact verified
    /// signed initial enrollment. The pending commitment and initial local
    /// generation are published atomically before any Raft task runs.
    pub(crate) async fn create_new_root(
        directory: &GroupDirectory,
        placement: &GroupPlacementIdentity,
        batch: meta_storage::BatchLimits,
        entry: meta_protocol::storage::entry::EntryLimits,
        apply: ApplyLimits,
        snapshot: SnapshotLimits,
        runtime: SnapshotRuntimeLimits,
        permits: Arc<Semaphore>,
        verified: &meta_protocol::root::bootstrap::VerifiedRootBootstrap,
        actual_leaf: [u8; 32],
        actual_process_incarnation: &[u8],
        now: meta_protocol::command::InstantValue,
        crypto: Arc<rustls::crypto::CryptoProvider>,
    ) -> io::Result<(GroupDb, Self)> {
        use meta_protocol::root::genesis::RootGenesisCommitment;
        verified.require_current(now).map_err(ioerr)?;
        verified
            .require_process(placement, actual_leaf, actual_process_incarnation)
            .map_err(ioerr)?;
        if entry.supported_features & meta_protocol::root::directory::FEATURE_ROOT_DIRECTORY
            == 0
        {
            return Err(err("fresh root requires original committed root feature"));
        }
        let expected = verified
            .manifest()
            .expected_membership(entry.membership)
            .map_err(ioerr)?;
        let initial_membership_sha256 =
            meta_common::digest::sha256(&expected.encode(entry.membership).map_err(ioerr)?);
        let marker = RootGenesisCommitment {
            operator_signer_sha256: verified.signer_sha256(),
            signed_manifest_sha256: verified.body_sha256(),
            root_genesis_sha256: verified.manifest().root_genesis_sha256,
            initial_membership_sha256,
            unreleased_max_log_entries: verified.manifest().unreleased_max_log_entries,
            unreleased_max_log_bytes: verified.manifest().unreleased_max_log_bytes,
            committed_at: None,
            ready: None,
            retention_released: None,
        };
        Self::create_with_marker(
            directory,
            placement,
            batch,
            entry,
            apply,
            snapshot,
            runtime,
            permits,
            NewGroupMarker::Root(marker),
            crypto,
        )
        .await
    }

    /// Test-only true physical fixture, not a production unsigned creation
    /// path. Other production groups require their own exact root placement/
    /// verified transfer authorization before they can be created.
    #[cfg(test)]
    pub(crate) async fn create_new(
        directory: &GroupDirectory,
        placement: &GroupPlacementIdentity,
        batch: meta_storage::BatchLimits,
        entry: meta_protocol::storage::entry::EntryLimits,
        apply: ApplyLimits,
        snapshot: SnapshotLimits,
        runtime: SnapshotRuntimeLimits,
        permits: Arc<Semaphore>,
        crypto: Arc<rustls::crypto::CryptoProvider>,
    ) -> io::Result<(GroupDb, Self)> {
        Self::create_with_marker(
            directory,
            placement,
            batch,
            entry,
            apply,
            snapshot,
            runtime,
            permits,
            NewGroupMarker::Diagnostic,
            crypto,
        )
        .await
    }

    /// Fresh nonroot physical creation only with the independently qualified
    /// current root pending witness and exact original enrolled voter.
    pub(crate) async fn create_new_target(
        directory: &GroupDirectory,
        placement: &GroupPlacementIdentity,
        batch: meta_storage::BatchLimits,
        entry: meta_protocol::storage::entry::EntryLimits,
        apply: ApplyLimits,
        snapshot: SnapshotLimits,
        runtime: SnapshotRuntimeLimits,
        permits: Arc<Semaphore>,
        verified: &meta_protocol::group::provision::VerifiedPendingGroupBootstrap,
        actual_leaf: [u8; 32],
        actual_process_incarnation: &[u8],
        now: meta_protocol::command::InstantValue,
        crypto: Arc<rustls::crypto::CryptoProvider>,
    ) -> io::Result<(GroupDb, Self)> {
        let p = verified.pending();
        let marker = verified.marker();
        let body = marker.body().map_err(ioerr)?;
        let manifest = &p.original.manifest;
        let node = manifest
            .descriptor
            .require_peer(placement.node_id, placement.storage_generation, actual_leaf)
            .map_err(ioerr)?;
        let not_before = p
            .refreshed
            .as_ref()
            .map_or(manifest.not_before, |(_, r)| r.not_before);
        if now < not_before
            || now >= p.expires_at()
            || node.placement != *placement
            || !node.voter
            || node.process_incarnation != actual_process_incarnation
            || body.target_group_id != placement.group_id
            || body.root_route.cluster_incarnation != placement.cluster_incarnation
            || marker.committed_at.is_some()
            || body.max_group_records > snapshot.max_records
            || body.max_group_bytes > snapshot.max_stream_bytes
            || body.capability_set & !entry.supported_features != 0
            || body.capability_set & !snapshot.supported_features != 0
        {
            return Err(err(
                "fresh target must match exact current original signed physical qualification",
            ));
        }
        marker
            .require_initial_membership(
                &manifest
                    .expected_membership(entry.membership)
                    .map_err(ioerr)?,
                entry.membership,
            )
            .map_err(ioerr)?;
        Self::create_with_marker(
            directory,
            placement,
            batch,
            entry,
            apply,
            snapshot,
            runtime,
            permits,
            NewGroupMarker::Target(marker.clone()),
            crypto,
        )
        .await
    }
    async fn create_with_marker(
        directory: &GroupDirectory,
        placement: &GroupPlacementIdentity,
        batch: meta_storage::BatchLimits,
        entry: meta_protocol::storage::entry::EntryLimits,
        apply: ApplyLimits,
        snapshot: SnapshotLimits,
        runtime: SnapshotRuntimeLimits,
        permits: Arc<Semaphore>,
        marker: NewGroupMarker,
        crypto: Arc<rustls::crypto::CryptoProvider>,
    ) -> io::Result<(GroupDb, Self)> {
        use meta_protocol::root::genesis::ROOT_GENESIS_KEY;
        // Exclusive creation only. A crash before atomic provisioning leaves
        // an invalid unopened DB, never an automatic repair or empty fallback.
        require_configuration(batch, entry, apply, snapshot, runtime)?;
        let identity = physical_identity(placement)?;
        let generation = state::encode_active_generation(1).map_err(ioerr)?;
        let initial = stored_from_library(&StoredMembershipOf::<MetaConfig>::default())
            .encode(entry.membership)
            .map_err(ioerr)?;
        let mut provision = AtomicBatch::new(batch);
        for key in [
            ACTIVE_GENERATION_KEY,
            GENERATION_HIGH_WATER_KEY,
            LAST_APPLIED_KEY,
            APPLIED_MEMBERSHIP_KEY,
            SNAPSHOT_SELECTION_KEY,
            ROOT_GENESIS_KEY,
            meta_protocol::group::provision::GROUP_BOOTSTRAP_KEY,
        ] {
            provision
                .compare(Family::HardState, key, None)
                .map_err(ioerr)?;
        }
        provision
            .put(Family::HardState, ACTIVE_GENERATION_KEY, &generation)
            .map_err(ioerr)?;
        provision
            .put(Family::HardState, GENERATION_HIGH_WATER_KEY, &generation)
            .map_err(ioerr)?;
        provision
            .put(Family::HardState, APPLIED_MEMBERSHIP_KEY, &initial)
            .map_err(ioerr)?;
        match marker {
            NewGroupMarker::Root(marker) => provision
                .put(
                    Family::HardState,
                    ROOT_GENESIS_KEY,
                    &marker.encode().map_err(ioerr)?,
                )
                .map_err(ioerr)?,
            NewGroupMarker::Target(marker) => provision
                .put(
                    Family::HardState,
                    meta_protocol::group::provision::GROUP_BOOTSTRAP_KEY,
                    &marker.encode().map_err(ioerr)?,
                )
                .map_err(ioerr)?,
            #[cfg(test)]
            NewGroupMarker::Diagnostic => (),
        }
        let owned = directory.clone();
        let permit = permits.clone().acquire_owned().await.map_err(ioerr)?;
        let db = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let db = GroupDb::create_new(&owned, &identity, batch).map_err(ioerr)?;
            if db.commit(provision).map_err(ioerr)? != CommitOutcome::Applied {
                db.quarantine();
                return Err(err("new group bootstrap metadata unexpectedly exists"));
            }
            Ok(db)
        })
        .await
        .map_err(ioerr)??;
        let sm = Self::claim(
            db.clone(),
            batch,
            entry,
            apply,
            snapshot,
            runtime,
            permits,
            placement,
            crypto,
        )
        .await?;
        Ok((db, sm))
    }
}

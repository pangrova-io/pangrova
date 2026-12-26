//! Receive and seal a peer artifact before it enters the Raft installation queue.
use super::{archive_proof_budget, err, ioerr, SnapshotData, SnapshotOwner, StateMachine};
use crate::{
    codec::MetaConfig,
    state_machine::{
        apply::ApplyCore, read::deadline::SnapshotStreamDeadline, SnapshotInstallAuthority,
    },
};
use meta_protocol::snapshot::{SnapshotLimits, SnapshotManifest};
use meta_state_machine::ApplyLimits;
use meta_storage::{GroupDb, StagingFile};
use openraft::type_config::alias::SnapshotMetaOf;
use std::{io, sync::Arc};
use tokio::sync::Semaphore;

/// The one actual local private artifact owner. Network input staging never
/// holds the Raft state-machine gate and cannot select a state generation.
#[derive(Clone)]
pub(crate) struct SnapshotReceiver {
    owner: Arc<SnapshotOwner>,
    core: ApplyCore,
    db: GroupDb,
    apply: ApplyLimits,
    permits: Arc<Semaphore>,
    max_chunk: u64,
}

pub(crate) struct SnapshotReceive {
    receiver: SnapshotReceiver,
    stage: StagingFile,
    manifest: Vec<u8>,
    bytes: u64,
    received: u64,
    expected_sha: [u8; 32],
    digest: sha2::Sha256,
}

struct HashRead<R> {
    reader: R,
    digest: sha2::Sha256,
}

impl<R: io::Read> io::Read for HashRead<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        use sha2::Digest;
        let n = self.reader.read(buf)?;
        self.digest.update(&buf[..n]);
        Ok(n)
    }
}

impl SnapshotReceiver {
    pub(crate) fn db_for_startup(&self) -> GroupDb {
        self.db.clone()
    }
    #[cfg(test)]
    pub(crate) fn qualification_storage_permits(&self) -> Arc<Semaphore> {
        self.permits.clone()
    }
    pub(crate) fn transport_bounds(&self) -> (SnapshotLimits, u64) {
        (self.owner.limits, self.max_chunk)
    }
    pub(crate) fn same_owner(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.owner, &other.owner) && self.db.same_instance(&other.db)
    }
    async fn allocate(
        &self,
        bytes: u64,
        deadline: &mut SnapshotStreamDeadline,
    ) -> io::Result<StagingFile> {
        let db = self.db.clone();
        let owner = self.owner.clone();
        let permit = deadline.acquire(self.permits.clone()).await?;
        let mut worker = (*deadline).clone();
        let (stage, observed) = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let stage = (|| {
                worker.check()?;
                db.check_healthy().map_err(ioerr)?;
                owner.artifacts.collect_abandoned_stages()?;
                owner.artifacts.new_stage(bytes)
            })();
            // StorageFull has a single selected-aware GC recovery path.
            // Retain the last clock sample even on that recoverable error.
            (worker.check().and(stage), worker)
        })
        .await
        .map_err(ioerr)?;
        *deadline = observed;
        deadline.check()?;
        stage
    }
    pub(crate) async fn begin(
        &self,
        expected: &SnapshotMetaOf<MetaConfig>,
        manifest: Vec<u8>,
        bytes: u64,
        sha: [u8; 32],
        deadline: &mut SnapshotStreamDeadline,
    ) -> io::Result<SnapshotReceive> {
        use sha2::Digest;
        deadline.check()?;
        let owner = self.owner.clone();
        let decoded = SnapshotManifest::decode(&manifest, owner.limits).map_err(ioerr)?;
        if decoded.cluster_incarnation != owner.cluster
            || decoded.group_id != owner.group
            || decoded.content.bytes != bytes
            || owner.library_meta(&decoded)? != *expected
        {
            return Err(err(
                "peer snapshot header differs from exact canonical manifest and scope",
            ));
        }
        if bytes > owner.limits.max_stream_bytes {
            return Err(err("peer snapshot exceeds exact artifact bound"));
        }
        let stage = match self.allocate(bytes, deadline).await {
            Ok(stage) => stage,
            Err(e) if e.kind() == io::ErrorKind::StorageFull => {
                // A complete but unselected sealed transfer can be abandoned
                // after network cancellation. Only the original selected-aware
                // state owner may collect immutable artifacts. Do this once
                // under its gate on actual quota pressure, never on every RPC.
                let selected_owner = self.owner.clone();
                self.core
                    .run_snapshot_stream(deadline, move |inner| {
                        selected_owner.collect_artifacts(inner)
                    })
                    .await?;
                self.allocate(bytes, deadline).await?
            }
            Err(e) => return Err(e),
        };
        deadline.check()?;
        Ok(SnapshotReceive {
            receiver: self.clone(),
            stage,
            manifest,
            bytes,
            received: 0,
            expected_sha: sha,
            digest: sha2::Sha256::new(),
        })
    }
}

impl SnapshotReceive {
    pub(crate) async fn chunk(
        mut self,
        offset: u64,
        data: Vec<u8>,
        deadline: &mut SnapshotStreamDeadline,
    ) -> io::Result<Self> {
        use sha2::Digest;
        use std::io::Write;
        deadline.check()?;
        let count = u64::try_from(data.len()).map_err(ioerr)?;
        if count == 0
            || count > self.receiver.max_chunk
            || offset != self.received
            || self
                .received
                .checked_add(count)
                .is_none_or(|v| v > self.bytes)
        {
            return Err(err(
                "peer snapshot chunk violates exact offset or byte bound",
            ));
        }
        let permit = deadline.acquire(self.receiver.permits.clone()).await?;
        let mut worker = (*deadline).clone();
        let (next, observed) = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            worker.check()?;
            self.receiver.db.check_healthy().map_err(ioerr)?;
            self.stage.writer().write_all(&data)?;
            self.digest.update(&data);
            self.received += count;
            worker.check()?;
            Ok::<_, io::Error>((self, worker))
        })
        .await
        .map_err(ioerr)??;
        *deadline = observed;
        deadline.check()?;
        Ok(next)
    }
    pub(crate) fn receiver(&self) -> &SnapshotReceiver {
        &self.receiver
    }
    pub(crate) async fn finish(
        self,
        target: meta_protocol::state::GroupPlacementIdentity,
        peer: crate::peer::VerifiedPeer,
        authority: Arc<dyn SnapshotInstallAuthority>,
        finalization: &mut SnapshotStreamDeadline,
    ) -> io::Result<SnapshotData> {
        use sha2::Digest;
        if self.received != self.bytes
            || <[u8; 32]>::from(self.digest.finalize()) != self.expected_sha
        {
            return Err(err(
                "peer snapshot incomplete or raw artifact digest mismatch",
            ));
        }
        let permit = finalization.acquire(self.receiver.permits.clone()).await?;
        // The blocking operation owns its permit and stage until physical
        // completion; do not time out the join and start another operation.
        let mut worker = (*finalization).clone();
        let (sealed, receiver, owner, observed) = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            worker.check()?;
            let receiver = self.receiver;
            receiver.db.check_healthy().map_err(ioerr)?;
            let owner = receiver.owner.clone();
            let sealed = owner.artifacts.seal(
                self.stage,
                self.manifest,
                owner.limits.max_stream_bytes,
                |file, manifest| {
                    // Raw transport digest != canonical domain-separated content
                    // digest. Verify both against actual disk bytes in one scan.
                    let mut reader = HashRead {
                        reader: file,
                        digest: sha2::Sha256::new(),
                    };
                    owner.validate_artifact(&mut reader, manifest, receiver.apply)?;
                    if <[u8; 32]>::from(reader.digest.finalize()) != self.expected_sha {
                        return Err(err("sealed raw snapshot artifact digest mismatch"));
                    }
                    Ok(())
                },
            )?;
            worker.check()?;
            Ok::<_, io::Error>((sealed, receiver, owner, worker))
        })
        .await
        .map_err(ioerr)??;
        *finalization = observed;
        // External provider verification cannot hold a consensus storage
        // permit while reverse root ReadIndex itself needs that pool.
        finalization.check()?;
        let provider_permit = finalization
            .acquire(authority.provider_io_permits())
            .await?;
        let limits = owner.limits;
        let deadline = finalization.deadline();
        let mut worker = (*finalization).clone();
        let (data, observed) = tokio::task::spawn_blocking(move || {
            let _permit = provider_permit;
            worker.check()?;
            let budget = archive_proof_budget(owner.limits, owner.grant_scope_capacity)?;
            let data = SnapshotData::incoming(
                sealed,
                &target,
                &peer,
                authority.as_ref(),
                owner.limits,
                receiver.apply.max_receipt_bytes,
                receiver.apply.max_anchors,
                budget,
                deadline,
            )?;
            worker.check()?;
            Ok::<_, io::Error>((data, worker))
        })
        .await
        .map_err(ioerr)??;
        *finalization = observed;
        // This completes all remote proof and current authority before
        // PeerIngress invokes actual Raft::install_full_snapshot, never
        // inside the upstream serialized state worker callback.
        finalization.check()?;
        data.qualify_for_install(limits, finalization).await
    }
}

impl StateMachine {
    pub(crate) async fn snapshot_receiver(&self, max_chunk: u64) -> io::Result<SnapshotReceiver> {
        if max_chunk == 0 || max_chunk > self.snapshots.limits.max_stream_bytes {
            return Err(err("invalid live snapshot chunk limit"));
        }
        let (db, apply) = self
            .core
            .run(|inner| Ok((inner.db.clone(), inner.apply_limits)))
            .await?;
        Ok(SnapshotReceiver {
            owner: self.snapshots.clone(),
            core: self.core.clone(),
            db,
            apply,
            permits: self.core.host_permits(),
            max_chunk,
        })
    }
}

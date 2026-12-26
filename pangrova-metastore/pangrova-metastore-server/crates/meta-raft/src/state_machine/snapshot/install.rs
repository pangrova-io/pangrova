//! One owned Raft snapshot artifact and its explicit private provenance.
//! The physical storage crate remains format-neutral. An incoming artifact
//! is not an installable snapshot until the original archive owner has
//! verified its complete canonical hot/immutable-root closure.
use crate::{
    peer::VerifiedPeer,
    state_machine::{
        read::deadline::{ReadDeadline, SnapshotStreamDeadline},
        SnapshotInstallAuthority, TrustedReadClock,
    },
};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    object::ImmutableObjectRef,
    receipt::archive::index::{
        OriginalReadUse, WitnessProofBuilder, WitnessProofSource, WitnessedArchiveReader,
    },
    receipt::archive::snapshot::{
        verify_hot_archive_disjoint, AuthorizedSnapshotArchiveReader, SnapshotArchiveBudget,
        VerifiedSnapshotArchive,
    },
    receipt::archive::{transfer::ArchiveActor, ArchiveRoot},
    snapshot::{SnapshotLimits, SnapshotManifest},
    state::GroupPlacementIdentity,
    storage::{CodecError, PersistedLogId},
};
use meta_storage::{GroupDb, SnapshotData as PhysicalSnapshot, SnapshotTransferSource};
use std::{io, sync::Arc};

fn err(s: impl std::fmt::Display) -> io::Error {
    io::Error::other(s.to_string())
}

/// This identity only names a current original locally persisted grant.
/// It is never a bearer credential, raw KV key, or permission assertion.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotGrantIdentity {
    pub route: MetaScopeRoute,
    pub actor: ArchiveActor,
    pub credential_sha256: [u8; 32],
    pub revision: u64,
    pub sha256: [u8; 32],
}

/// One session obtained from the fixed host authority, never the RPC caller.
/// The actual owner must use original immutable provider/version reads and
/// independently authenticated current role checks for the exact target.
pub trait SnapshotArchiveSession: AuthorizedSnapshotArchiveReader + Send {
    fn local_grants(&mut self) -> io::Result<Vec<SnapshotGrantIdentity>>;
    /// Trusted server clock of the independently authenticated role session.
    fn current_clock(&mut self) -> io::Result<InstantValue>;
    /// Pure local trusted clock, shared with actual host/state. This is the
    /// ONLY capability retained under the physical selector gate.
    fn local_clock(&self) -> Arc<dyn TrustedReadClock>;
}

struct Session(Box<dyn SnapshotArchiveSession>);
impl WitnessedArchiveReader for Session {
    fn new_witness(
        &mut self,
        root: [u8; 32],
        budget: meta_protocol::index::pages::PathReadLimits,
    ) -> Result<Box<dyn WitnessProofBuilder>, CodecError> {
        self.0.new_witness(root, budget)
    }
    fn read_exact(
        &mut self,
        object: &ImmutableObjectRef,
        usage: OriginalReadUse,
        witness: &dyn WitnessProofSource,
    ) -> Result<Vec<u8>, CodecError> {
        self.0.read_exact(object, usage, witness)
    }
}

impl AuthorizedSnapshotArchiveReader for Session {
    fn require_current_scope(
        &mut self,
        route: &MetaScopeRoute,
        root: &ArchiveRoot,
        manifest: [u8; 32],
        applied: PersistedLogId,
    ) -> Result<(), CodecError> {
        self.0.require_current_scope(route, root, manifest, applied)
    }
}

pub(super) struct FinalGrantCheck {
    pub(super) grants: Vec<SnapshotGrantIdentity>,
    pub(super) observed_at: InstantValue,
    clock: Arc<dyn TrustedReadClock>,
    deadline: ReadDeadline,
    stream: SnapshotStreamDeadline,
}

impl FinalGrantCheck {
    pub(super) fn require_live(&mut self, minimum: Option<InstantValue>) -> io::Result<()> {
        self.stream.check()?;
        let now = self.clock.now()?;
        now.validate().map_err(err)?;
        if now.nano % 1000 != 0
            || self.deadline.check(now, Some(self.observed_at)).is_err()
            || minimum.is_some_and(|d| now >= d)
        {
            return Err(err(
                "snapshot original grant expired or clock regressed before selector commit",
            ));
        }
        self.observed_at = now;
        self.stream.check()
    }
}

pub(super) struct IncomingProof {
    proof: VerifiedSnapshotArchive,
    session: Session,
    grants: Vec<SnapshotGrantIdentity>,
    last_observed: Option<InstantValue>,
    permits: Arc<tokio::sync::Semaphore>,
    deadline: ReadDeadline,
}

impl IncomingProof {
    pub(super) fn precheck(&mut self) -> io::Result<(&[SnapshotGrantIdentity], InstantValue)> {
        if self.session.0.local_grants()? != self.grants {
            return Err(err("snapshot original grant changed before staging"));
        }
        let now = self.session.0.current_clock()?;
        now.validate().map_err(err)?;
        if now.nano % 1000 != 0 || self.deadline.check(now, self.last_observed).is_err() {
            return Err(err("snapshot grant precheck clock regressed"));
        }
        self.last_observed = Some(now);
        Ok((&self.grants, now))
    }
    /// Consume the exact one-use provider proof OUTSIDE the state/write gate.
    /// The selector subsequently compares exact original local grants/role and
    /// checks only the same local clock under the original pre-WAL gate.
    pub(super) fn consume(
        mut self,
        manifest: &[u8],
        limits: SnapshotLimits,
        stream: SnapshotStreamDeadline,
    ) -> io::Result<FinalGrantCheck> {
        let current = self.session.0.local_grants()?;
        if current != self.grants {
            return Err(err("snapshot install original authorization grant changed"));
        }
        self.proof
            .consume_for_selector(manifest, limits, &mut self.session)
            .map_err(err)?;
        if self.session.0.local_grants()? != self.grants {
            return Err(err(
                "snapshot install grant changed during final role check",
            ));
        }
        let now = self.session.0.current_clock()?;
        now.validate().map_err(err)?;
        if now.nano % 1000 != 0 || self.deadline.check(now, self.last_observed).is_err() {
            return Err(err(
                "snapshot install actor clock not canonical or regressed",
            ));
        }
        let clock = self.session.0.local_clock();
        Ok(FinalGrantCheck {
            grants: self.grants,
            observed_at: now,
            clock,
            deadline: self.deadline,
            stream,
        })
    }
}

pub(super) enum Provenance {
    LocalCaptured(GroupDb),
    IncomingPending(IncomingProof),
    Incoming(FinalGrantCheck),
    // Explicit isolated test fixture creation only. Never accepted via peer
    // transport or a product initializer; complete canonical closure still runs.
    #[cfg(test)]
    Fixture(GroupDb),
}

/// Exact current local role for ordinary peer advertisements. Historical
/// local selected metadata is retained independently for Raft restart.
#[derive(Clone)]
struct SnapshotAdvertisement {
    owner: GroupDb,
    placement: GroupPlacementIdentity,
    limits: SnapshotLimits,
    clock: Arc<dyn TrustedReadClock>,
}

impl SnapshotAdvertisement {
    fn require_current(&self, manifest: &[u8]) -> io::Result<()> {
        use crate::recovery_floor::{self, Gate};
        use meta_storage::Family;
        let view = self.owner.read_view().map_err(err)?;
        if view
            .read(
                Family::HardState,
                meta_protocol::state::SNAPSHOT_SELECTION_KEY,
            )
            .map_err(err)?
            .as_deref()
            != Some(manifest)
        {
            return Err(err(
                "only current exact locally selected snapshot may be replicated",
            ));
        }
        let Gate::Proven(cut) =
            recovery_floor::selected(&view, Some(&self.placement), self.limits.membership)?
        else {
            return Err(err("current physical snapshot recovery floor unavailable"));
        };
        cut.require_time(self.clock.now()?)?;
        if !cut.permits_publish(cut.floor.floor()) {
            return Err(err("current physical snapshot advertisement held"));
        }
        cut.floor
            .backup
            .require_selected_manifest(manifest, self.limits)
            .map_err(err)
    }
}

/// Bounded original physical transfer with current authority checked before
/// every header/chunk/EOF. No new file, storage owner or provider path.
pub struct SnapshotAdvertisementSource {
    source: SnapshotTransferSource,
    authority: SnapshotAdvertisement,
}

impl SnapshotAdvertisementSource {
    pub fn manifest(&self) -> &[u8] {
        self.source.manifest()
    }
    pub fn artifact_bytes(&self) -> u64 {
        self.source.artifact_bytes()
    }
    pub fn artifact_sha256(&self) -> [u8; 32] {
        self.source.artifact_sha256()
    }
    pub fn require_current(&self) -> io::Result<()> {
        self.authority.require_current(self.source.manifest())
    }
    pub fn next_chunk(&mut self) -> io::Result<Option<(u64, Vec<u8>)>> {
        self.require_current()?;
        let out = self.source.next_chunk()?;
        self.require_current()?;
        Ok(out)
    }
}

pub struct SnapshotData {
    physical: PhysicalSnapshot,
    provenance: Provenance,
    advertisement: Option<SnapshotAdvertisement>,
}

impl SnapshotData {
    pub(super) fn local(
        physical: PhysicalSnapshot,
        owner: GroupDb,
        context: Option<&crate::recovery_floor::GroupRecoveryRuntime>,
        limits: SnapshotLimits,
    ) -> Self {
        let advertisement = context.map(|c| SnapshotAdvertisement {
            owner: owner.clone(),
            placement: c.placement.clone(),
            limits,
            clock: c.clock.clone(),
        });
        Self {
            physical,
            provenance: Provenance::LocalCaptured(owner),
            advertisement,
        }
    }
    #[cfg(test)]
    pub(super) fn fixture(physical: PhysicalSnapshot, owner: GroupDb) -> Self {
        Self {
            physical,
            provenance: Provenance::Fixture(owner),
            advertisement: None,
        }
    }
    pub(super) fn incoming(
        mut physical: PhysicalSnapshot,
        target: &GroupPlacementIdentity,
        peer: &VerifiedPeer,
        authority: &dyn SnapshotInstallAuthority,
        limits: SnapshotLimits,
        max_receipt: usize,
        max_anchors: usize,
        budget: SnapshotArchiveBudget,
        deadline: ReadDeadline,
    ) -> io::Result<Self> {
        let raw = physical.manifest().to_vec();
        let manifest = SnapshotManifest::decode(&raw, limits).map_err(err)?;
        manifest
            .require_scope(&target.cluster_incarnation, &target.group_id)
            .map_err(err)?;
        let mut session =
            Session(authority.open_snapshot_install(target, peer, &manifest, deadline)?);
        let proof = verify_hot_archive_disjoint(
            physical.read_handle()?,
            &raw,
            &target.cluster_incarnation,
            &target.group_id,
            limits,
            max_receipt,
            max_anchors,
            budget,
            &mut session,
        )?;
        let grants = session.0.local_grants()?;
        if grants.iter().any(|g| g.revision == 0)
            || grants
                .windows(2)
                .any(|w| w[0].route.scope_id >= w[1].route.scope_id)
        {
            return Err(err("invalid exact snapshot authorization grant roster"));
        }
        proof
            .require_route_roster(grants.iter().map(|g| &g.route))
            .map_err(err)?;
        Ok(Self {
            physical,
            provenance: Provenance::IncomingPending(IncomingProof {
                proof,
                session,
                grants,
                last_observed: None,
                permits: authority.provider_io_permits(),
                deadline,
            }),
            advertisement: None,
        })
    }
    pub(super) async fn qualify_for_install(
        self,
        limits: SnapshotLimits,
        finalization: &mut SnapshotStreamDeadline,
    ) -> io::Result<Self> {
        let Self {
            physical,
            provenance,
            advertisement,
        } = self;
        let Provenance::IncomingPending(mut pending) = provenance else {
            return Ok(Self {
                physical,
                provenance,
                advertisement,
            });
        };
        let permit = finalization.acquire(pending.permits.clone()).await?;
        let mut worker = (*finalization).clone();
        let (verified, observed) = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            worker.check()?;
            pending.precheck()?;
            let mut final_check = pending.consume(physical.manifest(), limits, worker.clone())?;
            // Session is dropped here; final selected state gate has no provider
            // client, network/ReadIndex callback or remote mutable capability.
            worker.check()?;
            final_check.stream.advance_from(&worker)?;
            Ok::<_, io::Error>((
                Self {
                    physical,
                    provenance: Provenance::Incoming(final_check),
                    advertisement: None,
                },
                worker,
            ))
        })
        .await
        .map_err(err)??;
        *finalization = observed;
        finalization.check()?;
        let mut verified = verified;
        verified.advance_stream_deadline(finalization)?;
        Ok(verified)
    }
    /// After the final peer authorization this exact lifetime travels through
    /// the Raft install queue to the physical pre-WAL grant callback.
    pub(crate) fn advance_stream_deadline(
        &mut self,
        stream: &SnapshotStreamDeadline,
    ) -> io::Result<()> {
        let Provenance::Incoming(check) = &mut self.provenance else {
            return Err(err("snapshot stream missing final original grant proof"));
        };
        check.stream.advance_from(stream)
    }
    pub(super) fn into_parts(self) -> (PhysicalSnapshot, Provenance) {
        (self.physical, self.provenance)
    }
    pub fn prepare_transfer(
        self,
        max_bytes: u64,
        chunk: usize,
    ) -> io::Result<SnapshotAdvertisementSource> {
        let Provenance::LocalCaptured(_) = self.provenance else {
            return Err(err(
                "only original selected local snapshot may be replicated",
            ));
        };
        let authority = self
            .advertisement
            .ok_or_else(|| err("ordinary peer snapshot requires actual live recovery authority"))?;
        authority.require_current(self.physical.manifest())?;
        let source = SnapshotTransferSource::prepare(self.physical, max_bytes, chunk)?;
        authority.require_current(source.manifest())?;
        Ok(SnapshotAdvertisementSource { source, authority })
    }
    pub(crate) fn manifest(&self) -> &[u8] {
        self.physical.manifest()
    }
    #[cfg(test)]
    pub(crate) fn require_qualification_source(
        &self,
        placement: &GroupPlacementIdentity,
    ) -> io::Result<()> {
        let Provenance::LocalCaptured(owner) = &self.provenance else {
            return Err(err(
                "official transfer fixture requires actual selected original source",
            ));
        };
        owner
            .require_identity(&crate::state_machine::physical_identity(placement)?)
            .map_err(err)
    }
    #[cfg(test)]
    pub(crate) fn prepare_qualification_transfer(
        self,
        placement: &GroupPlacementIdentity,
        max_bytes: u64,
        chunk: usize,
    ) -> io::Result<SnapshotTransferSource> {
        self.require_qualification_source(placement)?;
        SnapshotTransferSource::prepare(self.physical, max_bytes, chunk)
    }
    #[cfg(test)]
    pub(crate) fn read_handle(&mut self) -> io::Result<&mut std::fs::File> {
        self.physical.read_handle()
    }
}

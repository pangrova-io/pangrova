//! Test-only original provider role fixture. It cannot open nonempty archive
//! objects or grant an arbitrary target; production persisted grant CAS remains
//! the actual state-machine implementation.
use crate::peer::VerifiedPeer;
use crate::replica::{
    ProviderIoBudget, ReceiptAdmissionAuthority, RootRecoveryAuthority, SnapshotArchiveSession,
    SnapshotGrantIdentity, SnapshotInstallAuthority,
};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    object::ImmutableObjectRef,
    receipt::archive::index::{
        OriginalReadUse, WitnessProofBuilder, WitnessProofSource, WitnessedArchiveReader,
    },
    receipt::archive::{snapshot::AuthorizedSnapshotArchiveReader, ArchiveRoot},
    snapshot::SnapshotManifest,
    state::GroupPlacementIdentity,
    storage::{CodecError, PersistedLogId},
};
use std::{
    io,
    sync::{Arc, Mutex, OnceLock},
};
fn provider_fixture_permits() -> Arc<tokio::sync::Semaphore> {
    static POOL: OnceLock<Arc<tokio::sync::Semaphore>> = OnceLock::new();
    POOL.get_or_init(|| Arc::new(tokio::sync::Semaphore::new(2)))
        .clone()
}
pub(crate) struct DenySnapshotAuthority;
impl ProviderIoBudget for DenySnapshotAuthority {
    fn provider_io_permits(&self) -> Arc<tokio::sync::Semaphore> {
        provider_fixture_permits()
    }
}
impl ReceiptAdmissionAuthority for DenySnapshotAuthority {
    fn open_receipt_admission(
        &self,
        _: &meta_protocol::state::GroupPlacementIdentity,
        _: crate::replica::ReceiptAdmissionSelection,
        _: crate::replica::read::deadline::ReadDeadline,
        _: std::sync::Arc<crate::replica::OperationClock>,
    ) -> std::io::Result<
        Box<dyn meta_protocol::receipt::archive::index::WitnessedArchiveReader + Send>,
    > {
        Err(std::io::Error::other(
            "fixture has no current original cold receipt provider",
        ))
    }
}
impl SnapshotInstallAuthority for DenySnapshotAuthority {
    fn open_snapshot_install(
        &self,
        _: &GroupPlacementIdentity,
        _: &VerifiedPeer,
        _: &SnapshotManifest,
        _: crate::replica::read::deadline::ReadDeadline,
    ) -> io::Result<Box<dyn SnapshotArchiveSession>> {
        Err(io::Error::other(
            "fixture has no original snapshot install grant",
        ))
    }
}
impl RootRecoveryAuthority for DenySnapshotAuthority {
    fn open_root_recovery(
        &self,
        _: &GroupPlacementIdentity,
        _: &VerifiedPeer,
        _: &SnapshotManifest,
        _: crate::replica::read::deadline::ReadDeadline,
    ) -> io::Result<Box<dyn crate::replica::RootRecoveryArchiveSession>> {
        Err(io::Error::other(
            "controlled snapshot fixture has no original recovery provider",
        ))
    }
    fn open_floor_recovery(
        &self,
        _: &GroupPlacementIdentity,
        _: &crate::replica::LocalRootRecoveryIdentity,
        _: &meta_protocol::group::floor::GroupRecoveryFloor,
        _: crate::replica::read::deadline::ReadDeadline,
    ) -> io::Result<Box<dyn crate::replica::RootRecoveryArchiveSession>> {
        Err(io::Error::other(
            "controlled snapshot fixture has no original floor recovery provider",
        ))
    }
}
pub(crate) struct FixtureSnapshotAuthority {
    pub target: GroupPlacementIdentity,
    pub identities: Vec<SnapshotGrantIdentity>,
    pub clock: InstantValue,
    pub expire_on_sample: Option<(u64, InstantValue)>,
}
struct FixtureSession {
    identities: Vec<SnapshotGrantIdentity>,
    clock: Arc<FixtureLocalClock>,
    applied: Option<PersistedLogId>,
    manifest_sha256: Option<[u8; 32]>,
    selected_empty_root: Option<[u8; 32]>,
}
/// Canonical no-ancestor proof only for the actual selected empty archive.
/// The original verifier still computes and checks nonmembership. No
/// immutable object read, no arbitrary page proof and no provider grant.
struct EmptyFixtureWitness(Vec<u8>);
impl WitnessProofBuilder for EmptyFixtureWitness {
    fn append(
        &mut self,
        _: &[u8],
        _: meta_protocol::receipt::archive::index::ReadNext,
    ) -> Result<(), CodecError> {
        Err(CodecError::Inconsistent)
    }
    fn source(&self) -> Result<Box<dyn WitnessProofSource>, CodecError> {
        Ok(Box::new(EmptyFixtureWitnessSource(self.0.clone())))
    }
}
struct EmptyFixtureWitnessSource(Vec<u8>);
impl WitnessProofSource for EmptyFixtureWitnessSource {
    fn len(&self) -> u64 {
        self.0.len() as u64
    }
    fn sha256(&self) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        Sha256::digest(&self.0).into()
    }
    fn open_reader(&self) -> Result<Box<dyn io::Read + Send>, CodecError> {
        Ok(Box::new(io::Cursor::new(self.0.clone())))
    }
}
struct FixtureLocalClock {
    clock: InstantValue,
    expire_on_sample: Option<(u64, InstantValue)>,
    samples: Mutex<u64>,
}
impl crate::replica::TrustedReadClock for FixtureLocalClock {
    fn now(&self) -> io::Result<InstantValue> {
        let mut samples = self
            .samples
            .lock()
            .map_err(|_| io::Error::other("fixture clock poisoned"))?;
        *samples = samples
            .checked_add(1)
            .ok_or_else(|| io::Error::other("fixture clock overflow"))?;
        Ok(self
            .expire_on_sample
            .filter(|(n, _)| *samples >= *n)
            .map_or(self.clock, |(_, t)| t))
    }
}
impl ProviderIoBudget for FixtureSnapshotAuthority {
    fn provider_io_permits(&self) -> Arc<tokio::sync::Semaphore> {
        provider_fixture_permits()
    }
}
impl SnapshotInstallAuthority for FixtureSnapshotAuthority {
    fn open_snapshot_install(
        &self,
        target: &GroupPlacementIdentity,
        peer: &VerifiedPeer,
        manifest: &SnapshotManifest,
        _: crate::replica::read::deadline::ReadDeadline,
    ) -> io::Result<Box<dyn SnapshotArchiveSession>> {
        if target != &self.target
            || peer.placement.cluster_incarnation != target.cluster_incarnation
            || peer.placement.group_id != target.group_id
            || peer.placement.node_id == target.node_id
            || manifest.cluster_incarnation != target.cluster_incarnation
            || manifest.group_id != target.group_id
        {
            return Err(io::Error::other(
                "fixture authenticated snapshot target mismatch",
            ));
        }
        Ok(Box::new(FixtureSession {
            identities: self.identities.clone(),
            clock: Arc::new(FixtureLocalClock {
                clock: self.clock,
                expire_on_sample: self.expire_on_sample,
                samples: Mutex::new(0),
            }),
            applied: manifest.last_applied,
            manifest_sha256: None,
            selected_empty_root: None,
        }))
    }
}
impl WitnessedArchiveReader for FixtureSession {
    fn new_witness(
        &mut self,
        root: [u8; 32],
        budget: meta_protocol::index::pages::PathReadLimits,
    ) -> Result<Box<dyn WitnessProofBuilder>, CodecError> {
        if self.selected_empty_root != Some(root) {
            return Err(CodecError::Inconsistent);
        }
        let proof = meta_protocol::receipt::archive::index::OriginalReadWitness {
            root_commitment: root,
            ancestors: Vec::new(),
        }
        .encode(budget)?;
        if proof.len() != 34 {
            return Err(CodecError::Inconsistent);
        }
        Ok(Box::new(EmptyFixtureWitness(proof)))
    }
    fn read_exact(
        &mut self,
        _: &ImmutableObjectRef,
        _: OriginalReadUse,
        _: &dyn WitnessProofSource,
    ) -> Result<Vec<u8>, CodecError> {
        Err(CodecError::Inconsistent)
    }
}
impl AuthorizedSnapshotArchiveReader for FixtureSession {
    fn require_current_scope(
        &mut self,
        route: &MetaScopeRoute,
        root: &ArchiveRoot,
        manifest: [u8; 32],
        applied: PersistedLogId,
    ) -> Result<(), CodecError> {
        self.selected_empty_root = None;
        if !self.identities.iter().any(|i| i.route == *route)
            || *root != ArchiveRoot::empty(route.scope_id.clone())?
            || self.applied != Some(applied)
            || manifest == [0; 32]
            || self.manifest_sha256.is_some_and(|old| old != manifest)
        {
            return Err(CodecError::Inconsistent);
        }
        // A canonical empty payload has no variable object/leaf/receipt data;
        // any valid positive limits produce the same exact root commitment.
        let empty_limits = meta_protocol::receipt::archive::ArchiveLimits {
            max_object_bytes: 1,
            max_receipt_payload: 1,
            max_roster_anchors: 1,
            max_leaf_bytes: 1,
        };
        self.manifest_sha256 = Some(manifest);
        self.selected_empty_root = Some(root.commitment(empty_limits)?);
        Ok(())
    }
}
impl SnapshotArchiveSession for FixtureSession {
    fn local_grants(&mut self) -> io::Result<Vec<SnapshotGrantIdentity>> {
        Ok(self.identities.clone())
    }
    fn current_clock(&mut self) -> io::Result<InstantValue> {
        crate::replica::TrustedReadClock::now(self.clock.as_ref())
    }
    fn local_clock(&self) -> Arc<dyn crate::replica::TrustedReadClock> {
        self.clock.clone()
    }
}

// Structural fixture test only; the genuine signed stream independently
// checks the selected physical lease/grants before any selector commit.
#[test]
fn fixture_empty_witness_denies_foreign_root_nonempty_and_object_read() {
    use meta_protocol::{
        index::pages::PathReadLimits,
        object::ObjectProvider,
        receipt::archive::{
            index::{OriginalReadWitness, ReadNext},
            transfer::ArchiveActor,
            ArchiveLimits,
        },
    };
    let route = MetaScopeRoute {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: b"group".to_vec(),
        scope_id: b"scope".to_vec(),
        owner_epoch: 1,
        directory_revision: 1,
        authority_epoch: 1,
    };
    let applied = PersistedLogId {
        term: 1,
        node_id: 1,
        index: 3,
    };
    let clock = InstantValue {
        epoch_second: 1000,
        nano: 0,
    };
    let id = SnapshotGrantIdentity {
        route: route.clone(),
        actor: ArchiveActor {
            execution_id: "root".into(),
            owner_id: "owner".into(),
            owner_incarnation: "process".into(),
            fencing_token: 1,
        },
        credential_sha256: [7; 32],
        revision: 2,
        sha256: [8; 32],
    };
    let mut fixture = FixtureSession {
        identities: vec![id],
        clock: Arc::new(FixtureLocalClock {
            clock,
            expire_on_sample: None,
            samples: Mutex::new(0),
        }),
        applied: Some(applied),
        manifest_sha256: None,
        selected_empty_root: None,
    };
    let root = ArchiveRoot::empty(route.scope_id.clone()).unwrap();
    let limits = ArchiveLimits {
        max_object_bytes: 1048576,
        max_receipt_payload: 32768,
        max_roster_anchors: 8,
        max_leaf_bytes: 1024,
    };
    let digest = root.commitment(limits).unwrap();
    let bound = PathReadLimits {
        max_page_reads: 1,
        max_total_bytes: 1024,
    };
    assert!(fixture.new_witness(digest, bound).is_err());
    fixture
        .require_current_scope(&route, &root, [9; 32], applied)
        .unwrap();
    assert!(fixture.new_witness([10; 32], bound).is_err());
    let mut builder = fixture.new_witness(digest, bound).unwrap();
    assert!(builder.append(b"x", ReadNext::Receipt).is_err());
    let sealed = builder.source().unwrap();
    assert_eq!(sealed.len(), 34);
    let mut raw = Vec::new();
    use std::io::Read;
    sealed.open_reader().unwrap().read_to_end(&mut raw).unwrap();
    let parsed = OriginalReadWitness::decode(&raw, bound).unwrap();
    assert_eq!(parsed.root_commitment, digest);
    assert!(parsed.ancestors.is_empty());
    let object = ImmutableObjectRef {
        provider: ObjectProvider::S3,
        scope_sha256: [11; 32],
        object_key: "rejected".into(),
        version_id: "version".into(),
        size_bytes: 1,
        content_sha256: [12; 32],
    };
    assert!(fixture
        .read_exact(
            &object,
            OriginalReadUse::Range {
                offset: 0,
                length: 1
            },
            sealed.as_ref()
        )
        .is_err());
    let mut foreign = root.clone();
    foreign.count = 1;
    assert!(fixture
        .require_current_scope(&route, &foreign, [9; 32], applied)
        .is_err());
    assert!(fixture.new_witness(digest, bound).is_err());
    assert!(fixture
        .require_current_scope(&route, &root, [10; 32], applied)
        .is_err());
    assert!(fixture
        .require_current_scope(
            &route,
            &root,
            [9; 32],
            PersistedLogId {
                index: 4,
                ..applied
            }
        )
        .is_err());
}

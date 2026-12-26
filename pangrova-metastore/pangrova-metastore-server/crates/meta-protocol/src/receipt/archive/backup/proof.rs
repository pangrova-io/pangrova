//! Original backup proof for archive safety watermark. Exact selected native
//! SnapshotManifest and raw immutable snapshot content are distinct digests.
//! Verify the complete original typed stream using the existing snapshot
//! codec while hashing physical bytes; neither a manifest-only object nor a
//! provider version alone constitutes backup coverage.
use super::super::safety::FixedRetentionEvidence;
use super::super::*;
use crate::{
    snapshot::{read_snapshot, SnapshotFamily, SnapshotLimits, SnapshotManifest},
    storage::PersistedLogId,
};
use std::io::{self, Read};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedBackupCoverage {
    cluster: Vec<u8>,
    group: Vec<u8>,
    applied: PersistedLogId,
    manifest_digest: Hash,
    canonical_stream_digest: Hash,
    manifest: ImmutableObjectRef,
    manifest_retention: FixedRetentionEvidence,
    content: ImmutableObjectRef,
    content_retention: FixedRetentionEvidence,
}
struct HashingReader<R> {
    inner: R,
    digest: Sha256,
    bytes: u64,
    max: u64,
}
impl<R: Read> Read for HashingReader<R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(out)?;
        self.bytes = self.bytes.checked_add(n as u64).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "backup byte count overflow")
        })?;
        if self.bytes > self.max {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "backup stream exceeded exact admitted byte limit",
            ));
        }
        self.digest.update(&out[..n]);
        Ok(n)
    }
}
impl VerifiedBackupCoverage {
    /// Actual original selected manifest bytes must come from the same current
    /// state-machine snapshot authority. Both provider objects are independently
    /// verified exact immutable versions and fixed COMPLIANCE retention.
    /// The reader must open the exact content ref, not latest or a guessed URI.
    pub fn verify<R: Read>(
        selected_manifest: &[u8],
        expected_cluster: &[u8],
        expected_group: &[u8],
        manifest_ref: ImmutableObjectRef,
        manifest_retention: FixedRetentionEvidence,
        original_manifest_bytes: &[u8],
        content: ImmutableObjectRef,
        content_retention: FixedRetentionEvidence,
        original_content: R,
        required: InstantValue,
        clock: InstantValue,
        snapshot_limits: SnapshotLimits,
        max_receipt: usize,
        max_anchors: usize,
    ) -> io::Result<Self> {
        let err = |e: CodecError| io::Error::new(io::ErrorKind::InvalidData, e);
        let manifest = SnapshotManifest::decode(selected_manifest, snapshot_limits).map_err(err)?;
        manifest
            .require_scope(expected_cluster, expected_group)
            .map_err(err)?;
        let applied = manifest
            .last_applied
            .ok_or_else(|| err(CodecError::Inconsistent))?;
        let manifest_bound = u64::try_from(
            storage::max_encoded_envelope_bytes(snapshot_limits.max_manifest_bytes).map_err(err)?,
        )
        .map_err(|_| err(CodecError::Bounds))?;
        manifest_retention
            .require(&manifest_ref, required, clock, manifest_bound)
            .map_err(err)?;
        content_retention
            .require(&content, required, clock, snapshot_limits.max_stream_bytes)
            .map_err(err)?;
        if original_manifest_bytes != selected_manifest
            || manifest_ref.size_bytes as u64 != selected_manifest.len() as u64
            || manifest_ref.content_sha256 != sha(selected_manifest)
            || content.size_bytes as u64 != manifest.content.bytes
        {
            return Err(err(CodecError::Checksum));
        }
        let mut reader = HashingReader {
            inner: original_content,
            digest: Sha256::new(),
            bytes: 0,
            max: manifest.content.bytes,
        };
        read_snapshot(
            &mut reader,
            &manifest,
            expected_cluster,
            expected_group,
            snapshot_limits,
            |family, key, value| {
                crate::state::validate_relative_record(
                    family == SnapshotFamily::Auxiliary,
                    key,
                    value,
                    max_receipt,
                    max_anchors,
                )
                .map(|r| r.required_features)
            },
            |_, _, _| Ok(()),
        )?;
        let raw: Hash = reader.digest.finalize().into();
        if reader.bytes != manifest.content.bytes || raw != content.content_sha256 {
            return Err(err(CodecError::Checksum));
        }
        let verified = Self {
            cluster: expected_cluster.to_vec(),
            group: expected_group.to_vec(),
            applied,
            manifest_digest: sha(selected_manifest),
            canonical_stream_digest: manifest.content.sha256,
            manifest: manifest_ref,
            manifest_retention,
            content,
            content_retention,
        };
        verified
            .require(
                expected_cluster,
                expected_group,
                applied.index,
                required,
                clock,
            )
            .map_err(err)?;
        Ok(verified)
    }
    pub fn applied(&self) -> PersistedLogId {
        self.applied
    }
    /// Exact immutable original provider references; no lookup or current
    /// authority is inferred from these data. Requalification opens only these.
    pub fn original_refs(&self) -> (&ImmutableObjectRef, &ImmutableObjectRef) {
        (&self.manifest, &self.content)
    }
    pub fn original_retention(&self) -> (&FixedRetentionEvidence, &FixedRetentionEvidence) {
        (&self.manifest_retention, &self.content_retention)
    }
    pub fn minimum_retained_through(&self) -> InstantValue {
        self.manifest_retention
            .retained_through
            .min(self.content_retention.retained_through)
    }
    /// Digest of the one complete canonical retained backup proof.
    pub fn commitment(&self) -> Result<Hash, CodecError> {
        let mut p = b"PANGROVA-META-VERIFIED-BACKUP-COVERAGE-V1\0".to_vec();
        self.append(&mut p)?;
        Ok(sha(&p))
    }

    pub fn required_horizon(&self) -> InstantValue {
        self.manifest_retention
            .required_through
            .min(self.content_retention.required_through)
    }
    pub fn require_selected_manifest(
        &self,
        selected: &[u8],
        limits: SnapshotLimits,
    ) -> Result<(), CodecError> {
        let m = SnapshotManifest::decode(selected, limits)?;
        m.require_scope(&self.cluster, &self.group)?;
        if m.last_applied != Some(self.applied)
            || m.content.sha256 != self.canonical_stream_digest
            || m.content.bytes != self.content.size_bytes as u64
            || sha(selected) != self.manifest_digest
            || self.manifest.size_bytes as u64 != selected.len() as u64
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }

    pub fn require(
        &self,
        cluster: &[u8],
        group: &[u8],
        minimum_revision: u64,
        required: InstantValue,
        clock: InstantValue,
    ) -> Result<(), CodecError> {
        opaque(&self.cluster)?;
        opaque(&self.group)?;
        if self.cluster != cluster
            || self.group != group
            || self.applied.index < minimum_revision
            || self.manifest.content_sha256 != self.manifest_digest
        {
            return Err(CodecError::Inconsistent);
        }
        self.manifest_retention
            .require(&self.manifest, required, clock, i64::MAX as u64)?;
        self.content_retention
            .require(&self.content, required, clock, i64::MAX as u64)?;
        Ok(())
    }
    pub(crate) fn append(&self, p: &mut Vec<u8>) -> Result<(), CodecError> {
        opaque(&self.cluster)?;
        opaque(&self.group)?;
        framed(p, &self.cluster)?;
        framed(p, &self.group)?;
        self.applied.append_payload(p);
        p.extend(self.manifest_digest);
        p.extend(self.canonical_stream_digest);
        self.manifest.append(p, i64::MAX as u64)?;
        self.manifest_retention.append(p)?;
        self.content.append(p, i64::MAX as u64)?;
        self.content_retention.append(p)?;
        self.require(
            &self.cluster,
            &self.group,
            self.applied.index,
            self.manifest_retention
                .required_through
                .max(self.content_retention.required_through),
            self.manifest_retention
                .observed_at
                .max(self.content_retention.observed_at),
        )?;
        Ok(())
    }
    pub(crate) fn read(r: &mut Cursor<'_>) -> Result<Self, CodecError> {
        let v = Self {
            cluster: read_frame(r, MAX_OP_ID)?,
            group: read_frame(r, MAX_OP_ID)?,
            applied: PersistedLogId::read_payload(r)?,
            manifest_digest: hash(r)?,
            canonical_stream_digest: hash(r)?,
            manifest: ImmutableObjectRef::read(r, i64::MAX as u64)?,
            manifest_retention: FixedRetentionEvidence::read(r)?,
            content: ImmutableObjectRef::read(r, i64::MAX as u64)?,
            content_retention: FixedRetentionEvidence::read(r)?,
        };
        let mut p = Vec::new();
        v.append(&mut p)?;
        Ok(v)
    }
}

#[cfg(test)]
pub(crate) fn fixture_backup(
    cluster: &[u8],
    group: &[u8],
    revision: u64,
    clock: InstantValue,
    required: InstantValue,
) -> VerifiedBackupCoverage {
    use crate::{
        command::MetaScopeRoute,
        object::ObjectProvider,
        snapshot::SnapshotWriter,
        storage::{MembershipLimits, PersistedMembership, PersistedStoredMembership},
    };
    let limits = SnapshotLimits {
        membership: MembershipLimits {
            max_configs: 2,
            max_voters_per_config: 4,
            max_nodes: 4,
            max_endpoint_bytes: 128,
            max_payload_bytes: 4096,
        },
        supported_features: super::super::retention::FEATURE_ARCHIVE,
        max_manifest_bytes: 8192,
        max_records: 16,
        max_stream_bytes: 65536,
        max_key_bytes: 2048,
        max_value_bytes: 8192,
    };
    // Pure canonical stream fixture only. Real Native snapshot qualification
    // exercises full original state and actual provider tests are separate.
    let route = MetaScopeRoute {
        cluster_incarnation: cluster.to_vec(),
        group_id: group.to_vec(),
        scope_id: b"backup-fixture".to_vec(),
        owner_epoch: 1,
        directory_revision: 1,
        authority_epoch: 1,
    };
    let key = crate::state::route_key(1, &route.scope_id).unwrap();
    let value = crate::state::encode_route(&route, 1, revision).unwrap();
    let mut writer = SnapshotWriter::new(Vec::new(), limits);
    writer
        .push(
            SnapshotFamily::State,
            &key[9..],
            &value,
            &mut |family, k, v| {
                crate::state::validate_relative_record(
                    family == SnapshotFamily::Auxiliary,
                    k,
                    v,
                    32768,
                    16,
                )
                .map(|r| r.required_features)
            },
        )
        .unwrap();
    let (content_bytes, content) = writer.finish().unwrap();
    let manifest = SnapshotManifest {
        cluster_incarnation: cluster.to_vec(),
        group_id: group.to_vec(),
        last_applied: Some(PersistedLogId {
            term: 1,
            node_id: 1,
            index: revision,
        }),
        membership: PersistedStoredMembership {
            log_id: None,
            membership: PersistedMembership {
                configs: vec![],
                nodes: vec![],
            },
        },
        content,
    };
    let manifest_bytes = manifest.encode(limits).unwrap();
    let object = |key: &str, bytes: &[u8]| ImmutableObjectRef {
        provider: ObjectProvider::S3,
        scope_sha256: [5; 32],
        object_key: key.into(),
        version_id: "fixture-exact".into(),
        size_bytes: bytes.len() as i64,
        content_sha256: sha(bytes),
    };
    let m = object("fixture/manifest", &manifest_bytes);
    let c = object("fixture/content", &content_bytes);
    let mr = FixedRetentionEvidence::from_provider_observation(
        &m,
        clock,
        required,
        required,
        i64::MAX as u64,
    )
    .unwrap();
    let cr = FixedRetentionEvidence::from_provider_observation(
        &c,
        clock,
        required,
        required,
        i64::MAX as u64,
    )
    .unwrap();
    VerifiedBackupCoverage::verify(
        &manifest_bytes,
        cluster,
        group,
        m,
        mr,
        &manifest_bytes,
        c,
        cr,
        content_bytes.as_slice(),
        required,
        clock,
        limits,
        32768,
        16,
    )
    .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_backup_proof_full_log_identity_and_separate_raw_canonical_hash() {
        let clock = InstantValue {
            epoch_second: 100,
            nano: 0,
        };
        let required = InstantValue {
            epoch_second: 200,
            nano: 0,
        };
        let proof = fixture_backup(b"cluster", b"group", 7, clock, required);
        assert_eq!(
            proof.applied(),
            PersistedLogId {
                term: 1,
                node_id: 1,
                index: 7
            }
        );
        assert_ne!(proof.content.content_sha256, proof.canonical_stream_digest);
        let mut bytes = Vec::new();
        proof.append(&mut bytes).unwrap();
        let mut r = Cursor::new(&bytes);
        assert_eq!(VerifiedBackupCoverage::read(&mut r).unwrap(), proof);
        r.finish().unwrap();
        assert!(proof
            .require(b"other", b"group", 7, required, clock)
            .is_err());
        assert!(proof
            .require(b"cluster", b"group", 8, required, clock)
            .is_err());
    }
}
